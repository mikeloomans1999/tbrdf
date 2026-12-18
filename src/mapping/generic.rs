// -----------------------------------------------------------------------------
// GENERIC MAPPER
// -----------------------------------------------------------------------------

use crossbeam_channel::{bounded, Receiver, Sender};
use flate2::write::GzEncoder;
use flate2::Compression;
use rayon::prelude::*;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufRead, BufWriter, Read, Write};
use std::sync::Arc;
use std::time::Instant;
use crate::io::*;
use crate::rdf::*;
use super::{MappingConfig, parse_template, resolve_template_fast};

pub(crate) fn parse_matrix_generic(
    input_path: &str,
    output_path: &str,
    config: MappingConfig,
    verbose: bool,
) -> std::io::Result<()> {
    let start_time = Instant::now();

    let mut reader = open_reader(input_path)?;
    let mut header_line = String::new();
    reader.read_line(&mut header_line)?;
    let sample_cols: Vec<String> = header_line
        .trim()
        .split('\t')
        .map(String::from)
        .collect();

    if verbose {
        println!("Generic mapping: {}", config.name);
        println!("Input: {}", input_path);
    }

    // Pre-parse all templates once
    let sub_uri_parts = Arc::new(parse_template(&config.subject.uri_template));
    let label_template_parts = Arc::new(config.subject.label_template.as_ref().map(|lt| parse_template(lt)));
    let property_templates = Arc::new(config.subject.properties.iter().map(|p| parse_template(&p.value_template)).collect::<Vec<_>>());
    
    let static_subject_templates = Arc::new(config.static_triples.as_ref().map(|statics| {
        statics.iter().map(|s| parse_template(&s.subject)).collect::<Vec<_>>()
    }).unwrap_or_default());
    let static_object_templates = Arc::new(config.static_triples.as_ref().map(|statics| {
        statics.iter().map(|s| parse_template(&s.object)).collect::<Vec<_>>()
    }).unwrap_or_default());
    
    let matrix_linkset_template = Arc::new(config.matrix.as_ref().and_then(|m| m.linkset.as_ref().map(|ls| parse_template(&ls.uri_template))));
    let matrix_meas_template = Arc::new(config.matrix.as_ref().map(|m| parse_template(&m.measurement_uri_template)));

    let is_gzipped = output_path.ends_with(".gz");
    let (chunk_tx, chunk_rx): (Sender<Vec<u8>>, Receiver<Vec<u8>>) = bounded(32);
    let (ttl_tx, ttl_rx): (Sender<(usize, Vec<u8>)>, Receiver<(usize, Vec<u8>)>) = bounded(64);

    let config_arc = Arc::new(config);
    let samples_arc = Arc::new(sample_cols);

    let output_path_str = output_path.to_string();
    let config_for_writer = config_arc.clone();
    
    rayon::scope(|s| {
        // Writer thread
        s.spawn(move |_| {
            let file = match File::create(&output_path_str) {
                Ok(f) => f,
                Err(_) => return,
            };
            let mut out: Box<dyn Write> = if is_gzipped {
                Box::new(GzEncoder::new(BufWriter::with_capacity(32 * 1024 * 1024, file), Compression::fast()))
            } else {
                Box::new(BufWriter::with_capacity(32 * 1024 * 1024, file))
            };

            let _ = write_ttl_header_with_prefixes(&mut out, &config_for_writer.prefixes);

            while let Ok((_, chunk_bytes)) = ttl_rx.recv() {
                let _ = out.write_all(&chunk_bytes);
            }
            let _ = out.flush();
        });

        // Worker logic using par_bridge
        s.spawn(move |_| {
            chunk_rx.into_iter().par_bridge().for_each(|chunk| {
                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .delimiter(b'\t')
                    .from_reader(&chunk[..]);

                let mut total_records = 0;
                let mut chunk_ttl = Vec::with_capacity(chunk.len() * 2);

                for result in rdr.records() {
                    let rec = match result {
                        Ok(r) => r,
                        Err(_) => continue,
                    };
                    total_records += 1;
                    
                    let mut local_ttl = String::with_capacity(1024);

                    // Subject
                    let mut subject_uri = String::new();
                    resolve_template_fast(&sub_uri_parts, &rec, None, None, true, &mut subject_uri);
                    
                    for t in &config_arc.subject.types {
                        local_ttl.push('<');
                        local_ttl.push_str(&subject_uri);
                        local_ttl.push_str("> a ");
                        local_ttl.push_str(t);
                        local_ttl.push_str(" .\n");
                    }
                    if let Some(lt_parts) = &*label_template_parts {
                        let mut label = String::new();
                        resolve_template_fast(lt_parts, &rec, Some(&subject_uri), None, false, &mut label);
                        local_ttl.push('<');
                        local_ttl.push_str(&subject_uri);
                        local_ttl.push_str("> rdfs:label \"");
                        escape_ttl_to_buf(&label, &mut local_ttl);
                        local_ttl.push_str("\" .\n");
                    }
                    for (i, prop) in config_arc.subject.properties.iter().enumerate() {
                        let mut val = String::new();
                        resolve_template_fast(&property_templates[i], &rec, Some(&subject_uri), None, prop.is_uri, &mut val);
                        if prop.is_uri {
                            local_ttl.push('<');
                            local_ttl.push_str(&subject_uri);
                            local_ttl.push_str("> ");
                            local_ttl.push_str(&prop.predicate);
                            local_ttl.push_str(" <");
                            local_ttl.push_str(&val);
                            local_ttl.push_str("> .\n");
                        } else {
                            local_ttl.push('<');
                            local_ttl.push_str(&subject_uri);
                            local_ttl.push_str("> ");
                            local_ttl.push_str(&prop.predicate);
                            local_ttl.push_str(" \"");
                            escape_ttl_to_buf(&val, &mut local_ttl);
                            if let Some(dt) = &prop.datatype {
                                local_ttl.push_str("\"^^xsd:");
                                local_ttl.push_str(dt);
                                local_ttl.push_str(" .\n");
                            } else {
                                local_ttl.push_str("\" .\n");
                            }
                        }
                    }

                    // Static triples
                    if let Some(statics) = &config_arc.static_triples {
                        for (i, s) in statics.iter().enumerate() {
                            let mut sub = String::new();
                            resolve_template_fast(&static_subject_templates[i], &rec, Some(&subject_uri), None, true, &mut sub);
                            let mut obj = String::new();
                            resolve_template_fast(&static_object_templates[i], &rec, Some(&subject_uri), None, s.is_uri, &mut obj);
                            
                            local_ttl.push('<');
                            local_ttl.push_str(&sub);
                            local_ttl.push_str("> ");
                            local_ttl.push_str(&s.predicate);
                            if s.is_uri {
                                local_ttl.push_str(" <");
                                local_ttl.push_str(&obj);
                                local_ttl.push_str("> .\n");
                            } else {
                                local_ttl.push_str(" \"");
                                escape_ttl_to_buf(&obj, &mut local_ttl);
                                local_ttl.push_str("\" .\n");
                            }
                        }
                    }

                    // Matrix data
                    if let (Some(matrix), Some(meas_template)) = (&config_arc.matrix, &*matrix_meas_template) {
                        let mut linkset_uri = String::new();
                        let mut has_linkset = false;
                        if let (Some(ls), Some(ls_template)) = (&matrix.linkset, &*matrix_linkset_template) {
                            resolve_template_fast(ls_template, &rec, Some(&subject_uri), None, true, &mut linkset_uri);
                            local_ttl.push('<');
                            local_ttl.push_str(&linkset_uri);
                            local_ttl.push_str("> a ");
                            local_ttl.push_str(&ls.type_uri);
                            local_ttl.push_str(" .\n");
                            
                            local_ttl.push('<');
                            local_ttl.push_str(&subject_uri);
                            local_ttl.push_str("> ");
                            local_ttl.push_str(&ls.property_to_subject);
                            local_ttl.push_str(" <");
                            local_ttl.push_str(&linkset_uri);
                            local_ttl.push_str("> .\n");
                            has_linkset = true;
                        }

                        for i in matrix.sample_cols_start..rec.len() {
                            if i >= samples_arc.len() { continue; }
                            if let Ok(val) = fast_float::parse::<f64, _>(&rec[i]) {
                                if val > 0.0 {
                                    let sample_id = &samples_arc[i];
                                    let mut sample_uri = String::from(&matrix.sample_uri_prefix);
                                    clean_uri_to_buf(sample_id, &mut sample_uri);
                                    
                                    let mut meas_uri = String::new();
                                    resolve_template_fast(meas_template, &rec, Some(&subject_uri), Some(sample_id), true, &mut meas_uri);

                                    local_ttl.push('<');
                                    local_ttl.push_str(&meas_uri);
                                    local_ttl.push_str("> a ");
                                    local_ttl.push_str(&matrix.measurement_type);
                                    local_ttl.push_str(" ;\n    ");
                                    local_ttl.push_str(&matrix.value_predicate);
                                    local_ttl.push_str(" \"");
                                    let _ = write!(local_ttl, "{}", val);
                                    local_ttl.push_str("\"^^xsd:double ;\n    gbol:sample <");
                                    local_ttl.push_str(&sample_uri);
                                    local_ttl.push_str("> ;\n    sio:SIO_000216 <");
                                    local_ttl.push_str(&subject_uri);
                                    local_ttl.push_str("> .\n");
                                    
                                    if let (Some(up), Some(uv)) = (&matrix.unit_predicate, &matrix.unit_value) {
                                        local_ttl.push('<');
                                        local_ttl.push_str(&meas_uri);
                                        local_ttl.push_str("> ");
                                        local_ttl.push_str(up);
                                        local_ttl.push_str(" \"");
                                        local_ttl.push_str(uv);
                                        local_ttl.push_str("\" .\n");
                                    }

                                    if has_linkset {
                                        local_ttl.push('<');
                                        local_ttl.push_str(&linkset_uri);
                                        local_ttl.push_str("> gbol:hasAnnotation <");
                                        local_ttl.push_str(&meas_uri);
                                        local_ttl.push_str("> .\n");
                                    }
                                }
                            }
                        }
                    }
                    chunk_ttl.extend_from_slice(local_ttl.as_bytes());
                }
                let _ = ttl_tx.send((total_records, chunk_ttl));
            });
            drop(ttl_tx);
        });

        // Reader loop
        let mut leftover = Vec::new();
        let mut eof = false;
        let chunk_size = 8 * 1024 * 1024;
        while !eof {
            let mut buf = vec![0u8; chunk_size];
            let n = reader.read(&mut buf).unwrap_or(0);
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
                let _ = chunk_tx.send(to_process);
            }
            leftover = next_leftover;
        }
        drop(chunk_tx);
    });

    if verbose {
        println!(
            "Finished generic mapping in {:.2?}",
            start_time.elapsed()
        );
    }

    Ok(())
}
