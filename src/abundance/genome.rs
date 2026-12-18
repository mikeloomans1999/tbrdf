// -----------------------------------------------------------------------------
// PARSER: GENOME ABUNDANCES
// -----------------------------------------------------------------------------

use crossbeam_channel::{bounded, Receiver, Sender};
use flate2::write::GzEncoder;
use flate2::Compression;
use rayon::prelude::*;
use std::fs::File;
use std::io::{BufRead, BufWriter, Read, Write};
use std::time::Instant;
use crate::io::*;
use crate::rdf::*;

pub(crate) fn parse_genome_abundances(
    input_path: &str,
    output_path: &str,
    abundance_type: &str,
    _ram_gb: f64,
    verbose: bool,
) -> std::io::Result<()> {
    let start_time = Instant::now();
    let unit_label = if abundance_type == "relabund" {
        "proportion"
    } else {
        "abundance_proportion"
    };

    let mut reader = open_reader(input_path)?;
    let mut header_line = String::new();
    reader.read_line(&mut header_line)?;
    let sample_cols: Vec<String> = header_line
        .trim()
        .split('\t')
        .skip(1)
        .map(String::from)
        .collect();

    if verbose {
        println!(
            "Parsing genome abundances ({}) from: {}",
            abundance_type, input_path
        );
        println!(
            "Detected {} samples. Using pipelined byte-chunked processing.",
            sample_cols.len()
        );
    }

    let is_gzipped = output_path.ends_with(".gz");
    let (chunk_tx, chunk_rx): (Sender<Vec<u8>>, Receiver<Vec<u8>>) = bounded(32);

    // Use rayon scope for structured concurrency
    let total_count = rayon::scope(|s| {
        let (ttl_tx, ttl_rx): (Sender<(usize, Vec<u8>)>, Receiver<(usize, Vec<u8>)>) = bounded(64);

        // Writer thread
        let output_path_str = output_path.to_string();
        let writer_handle = std::thread::spawn(move || -> std::io::Result<usize> {
            let file = File::create(&output_path_str)?;
            let mut out: Box<dyn Write> = if is_gzipped {
                Box::new(GzEncoder::new(BufWriter::with_capacity(1024 * 1024, file), Compression::fast()))
            } else {
                Box::new(BufWriter::with_capacity(1024 * 1024, file))
            };
            
            write_ttl_header(&mut out)?;

            let mut count = 0;
            while let Ok((num_records, chunk_bytes)) = ttl_rx.recv() {
                out.write_all(&chunk_bytes)?;
                count += num_records;
            }
            out.flush()?;
            Ok(count)
        });

        // Reader and Workers
        s.spawn(|_| {
            let samples_shared = &sample_cols;
            let abundance_type_shared = abundance_type;
            let unit_label_shared = unit_label;

            chunk_rx.into_iter().par_bridge().for_each(|chunk| {
                let mut data = Vec::with_capacity(chunk.len() * 2);
                let mut genome_uri = Vec::with_capacity(64);
                let mut linkset_uri = Vec::with_capacity(128);
                let mut sample_uri = Vec::with_capacity(64);
                let mut meas_uri = Vec::with_capacity(128);
                let mut local_ttl = String::with_capacity(1024);

                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .delimiter(b'\t')
                    .from_reader(&chunk[..]);

                let mut num_records = 0;
                for result in rdr.records() {
                    let rec = match result {
                        Ok(r) => r,
                        Err(_) => continue,
                    };
                    num_records += 1;
                    local_ttl.clear();
                    let bin_id = &rec[0];
                    
                    genome_uri.clear();
                    genome_uri.extend_from_slice(b"Genome/");
                    clean_uri_bytes_to_buf(bin_id.as_bytes(), &mut genome_uri);
                    
                    linkset_uri.clear();
                    linkset_uri.extend_from_slice(&genome_uri);
                    linkset_uri.extend_from_slice(b"/AnnotationLinkSet/GenomeAbundance_");
                    linkset_uri.extend_from_slice(abundance_type_shared.as_bytes());

                    use std::fmt::Write;
                    let genome_uri_str = String::from_utf8_lossy(&genome_uri);
                    let linkset_uri_str = String::from_utf8_lossy(&linkset_uri);

                    let _ = write!(local_ttl, "<{}> a gbol:AnnotationLinkSet ;\n    rdfs:label \"Genome Abundance ({})\" .\n<{}> gbol:annotations <{}> .\n\n",
                                   linkset_uri_str, abundance_type_shared, genome_uri_str, linkset_uri_str);

                    for i in 1..rec.len() {
                        if i - 1 >= samples_shared.len() { continue; }
                        if let Ok(value) = fast_float::parse::<f64, _>(&rec[i]) {
                            if value > 0.0 {
                                let sample_col = &samples_shared[i - 1];
                                sample_uri.clear();
                                sample_uri.extend_from_slice(b"Sample/");
                                clean_uri_bytes_to_buf(sample_col.as_bytes(), &mut sample_uri);
                                
                                meas_uri.clear();
                                meas_uri.extend_from_slice(&genome_uri);
                                meas_uri.extend_from_slice(b"/GenomeAbundance/");
                                clean_uri_bytes_to_buf(sample_col.as_bytes(), &mut meas_uri);

                                let sample_uri_str = String::from_utf8_lossy(&sample_uri);
                                let meas_uri_str = String::from_utf8_lossy(&meas_uri);

                                let _ = write!(local_ttl, "<{}> a sio:SIO_000015 ;\n    rdfs:label \"{} in {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:double ;\n    sio:SIO_000221 \"{}\" ;\n    gbol:sample <{}> .\n<{}> gbol:hasAnnotation <{}> .\n\n",
                                               meas_uri_str, escape_ttl(bin_id), escape_ttl(sample_col), value, unit_label_shared, sample_uri_str, linkset_uri_str, meas_uri_str);
                            }
                        }
                    }
                    data.extend_from_slice(local_ttl.as_bytes());
                }

                let _ = ttl_tx.send((num_records, data));
            });
            drop(ttl_tx);
        });

        let mut leftover = Vec::new();
        let mut eof = false;
        let chunk_size = 8 * 1024 * 1024;
        while !eof {
            let mut buf = vec![0u8; chunk_size];
            let n = reader.read(&mut buf)?;
            if n == 0 { eof = true; }
            let mut block = leftover;
            block.extend_from_slice(&buf[..n]);
            let last_nl = block.iter().rposition(|&b| b == b'\n');
            let (to_process, next_leftover) = if let Some(pos) = last_nl {
                let (a, b) = block.split_at(pos + 1);
                (a.to_vec(), b.to_vec())
            } else if eof {
                (block, Vec::new())
            } else {
                (Vec::new(), block)
            };
            if !to_process.is_empty() {
                chunk_tx.send(to_process).ok();
            }
            leftover = next_leftover;
        }
        drop(chunk_tx);
        
        writer_handle.join().map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "Writer thread panicked"))?
    })?;

    if verbose {
        println!(
            "Finished {} genomes in {:?}",
            total_count,
            start_time.elapsed()
        );
    }
    Ok(())
}
