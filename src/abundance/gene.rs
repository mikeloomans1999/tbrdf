// -----------------------------------------------------------------------------
// PARSER: GENE ABUNDANCES
// -----------------------------------------------------------------------------

use crossbeam_channel::{bounded, Receiver, Sender};
use ahash::{AHashMap as HashMap, AHashSet as HashSet};
use flate2::write::GzEncoder;
use flate2::Compression;
use rayon::prelude::*;
use std::fs::File;
use std::io::{BufRead, BufWriter, Read, Write};
use std::time::Instant;
use crate::io::*;
use crate::rdf::*;

pub(crate) fn parse_gene_abundances(
    input_path: &str,
    output_path: &str,
    abundance_type: &str,
    _ram_gb: f64,
    verbose: bool,
) -> std::io::Result<()> {
    let start_time = Instant::now();
    let unit_label = if abundance_type == "TPM" {
        "TPM"
    } else {
        "counts"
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
            "Parsing gene abundances ({}) from: {}",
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
        let (ttl_tx, ttl_rx): (Sender<(Vec<String>, Vec<u8>)>, Receiver<(Vec<String>, Vec<u8>)>) = bounded(64);

        // Writer thread
        let output_path_str = output_path.to_string();
        let abundance_type_str = abundance_type.to_string();
        let writer_handle = std::thread::spawn(move || -> std::io::Result<usize> {
            let file = File::create(&output_path_str)?;
            let mut out: Box<dyn Write> = if is_gzipped {
                Box::new(GzEncoder::new(BufWriter::with_capacity(1024 * 1024, file), Compression::fast()))
            } else {
                Box::new(BufWriter::with_capacity(1024 * 1024, file))
            };
            
            write_ttl_header(&mut out)?;

            let mut seen_loci = HashSet::new();
            let mut count = 0;
            while let Ok((loci, chunk_bytes)) = ttl_rx.recv() {
                let mut metadata_ttl = String::new();
                for locus in loci {
                    if seen_loci.insert(locus.clone()) {
                        let mut locus_uri = String::from("Locus/");
                        clean_uri_to_buf(&locus, &mut locus_uri);
                        
                        let mut linkset_uri = locus_uri.clone();
                        linkset_uri.push_str("/AnnotationLinkSet/GeneAbundance_");
                        linkset_uri.push_str(&abundance_type_str);

                        use std::fmt::Write;
                        let _ = write!(metadata_ttl, "<{}> a gbol:AnnotationLinkSet ;\n    rdfs:label \"Gene Abundance ({}) for locus {}\" ;\n    gbol:annotations <{}> .\n<{}> gbol:annotations <{}> .\n\n",
                                              linkset_uri, abundance_type_str, escape_ttl(&locus), locus_uri, locus_uri, linkset_uri);
                    }
                    count += 1;
                }
                if !metadata_ttl.is_empty() {
                    out.write_all(metadata_ttl.as_bytes())?;
                }
                out.write_all(&chunk_bytes)?;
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
                let mut loci = Vec::new();
                let mut locus_cache: HashMap<Vec<u8>, String> = HashMap::default();
                let mut data = Vec::with_capacity(chunk.len() * 2);
                let mut locus_uri = Vec::with_capacity(64);
                let mut gene_uri = Vec::with_capacity(128);
                let mut linkset_uri = Vec::with_capacity(128);
                let mut sample_uri = Vec::with_capacity(64);
                let mut meas_uri = Vec::with_capacity(128);

                for line in chunk.split(|&b| b == b'\n') {
                    if line.is_empty() { continue; }
                    let mut parts = line.split(|&b| b == b'\t');
                    let gene_id = parts.next().unwrap_or(b"");
                    let locus_tag = gene_id.split(|&b| b == b'_').next().unwrap_or(gene_id);
                    
                    let locus_str = locus_cache.entry(locus_tag.to_vec()).or_insert_with(|| String::from_utf8_lossy(locus_tag).to_string()).clone();
                    loci.push(locus_str);
                    
                    locus_uri.clear();
                    locus_uri.extend_from_slice(b"Locus/");
                    clean_uri_bytes_to_buf(locus_tag, &mut locus_uri);
                    
                    gene_uri.clear();
                    gene_uri.extend_from_slice(&locus_uri);
                    gene_uri.extend_from_slice(b"/Gene/");
                    clean_uri_bytes_to_buf(gene_id, &mut gene_uri);

                    linkset_uri.clear();
                    linkset_uri.extend_from_slice(&locus_uri);
                    linkset_uri.extend_from_slice(b"/AnnotationLinkSet/GeneAbundance_");
                    linkset_uri.extend_from_slice(abundance_type_shared.as_bytes());

                    data.push(b'<');
                    data.extend_from_slice(&gene_uri);
                    data.extend_from_slice(b"> a gbol:Gene ;\n    rdfs:label \"");
                    escape_ttl_bytes_to_buf(gene_id, &mut data);
                    data.extend_from_slice(b"\" ;\n    gbol:locus \"");
                    escape_ttl_bytes_to_buf(locus_tag, &mut data);
                    data.extend_from_slice(b"\" ;\n    gbol:hasAnnotation <");
                    data.extend_from_slice(&linkset_uri);
                    data.extend_from_slice(b"> .\n<");
                    data.extend_from_slice(&linkset_uri);
                    data.extend_from_slice(b"> gbol:annotations <");
                    data.extend_from_slice(&gene_uri);
                    data.extend_from_slice(b"> .\n");

                    let mut i = 1;
                    while let Some(val_bytes) = parts.next() {
                        if i - 1 < samples_shared.len() {
                            if let Ok(val_str) = std::str::from_utf8(val_bytes) {
                                if let Ok(value) = fast_float::parse::<f64, _>(val_str) {
                                    if value > 0.0 {
                                        let sample_col = &samples_shared[i - 1];
                                        sample_uri.clear();
                                        sample_uri.extend_from_slice(b"Sample/");
                                        clean_uri_bytes_to_buf(sample_col.as_bytes(), &mut sample_uri);
                                        
                                        meas_uri.clear();
                                        meas_uri.extend_from_slice(&gene_uri);
                                        meas_uri.extend_from_slice(b"/Measurement/");
                                        clean_uri_bytes_to_buf(sample_col.as_bytes(), &mut meas_uri);

                                        data.push(b'<');
                                        data.extend_from_slice(&meas_uri);
                                        data.extend_from_slice(b"> a sio:SIO_000015 ;\n    rdfs:label \"");
                                        escape_ttl_bytes_to_buf(sample_col.as_bytes(), &mut data);
                                        data.push(b' ');
                                        data.extend_from_slice(abundance_type_shared.as_bytes());
                                        data.extend_from_slice(b"\" ;\n    sio:SIO_000300 \"");
                                        data.extend_from_slice(val_str.as_bytes());
                                        data.extend_from_slice(b"\"^^xsd:double ;\n    sio:SIO_000221 \"");
                                        data.extend_from_slice(unit_label_shared.as_bytes());
                                        data.extend_from_slice(b"\" ;\n    gbol:sample <");
                                        data.extend_from_slice(&sample_uri);
                                        data.extend_from_slice(b"> ;\n    sio:SIO_000216 <");
                                        data.extend_from_slice(&gene_uri);
                                        data.extend_from_slice(b"> .\n");
                                    }
                                }
                            }
                        }
                        i += 1;
                    }
                }
                let _ = ttl_tx.send((loci, data));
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
            "Finished {} genes in {:?}",
            total_count,
            start_time.elapsed()
        );
    }
    Ok(())
}
