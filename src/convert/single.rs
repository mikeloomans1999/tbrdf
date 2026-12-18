use ahash::AHashMap as HashMap;
use rayon::prelude::*;
use rio_api::formatter::TriplesFormatter;
use rio_api::model::Triple;
use rio_api::parser::{QuadsParser, TriplesParser};
use rio_turtle::{NQuadsParser, NTriplesParser, TurtleParser};
use rio_xml::{RdfXmlFormatter, RdfXmlParser};
use std::io::{BufRead, Read, Write};
use std::sync::Arc;
use std::time::Instant;
use crate::io::*;
use crate::rdf::*;
use super::sorted::*;
use super::detect_format;


pub(super) fn convert_single_file(
    input_path: &str,
    output_path: &str,
    from_fmt: Option<String>,
    to_fmt: Option<String>,
    graph_uri: Option<String>,
    silent: bool,
) -> std::io::Result<()> {
    let start_time = Instant::now();
    let from_format = detect_format(input_path, &from_fmt)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("Could not detect input format for {}", input_path)))?;
    let to_format = detect_format(output_path, &to_fmt)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("Could not detect output format for {}", output_path)))?;

    if to_format == RdfFormat::NQuads && graph_uri.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "N-Quads output requires a graph URI via --graph",
        ));
    }

    if !silent {
        println!("Converting: {:?} -> {:?}", from_format, to_format);
    }

    let reader = open_reader(input_path)?;
    let writer = open_writer(output_path)?;

    match to_format {
        RdfFormat::Turtle | RdfFormat::N3 => {
            process_to_turtle_sorted(input_path, from_format, writer, silent)?;
        }
        RdfFormat::RdfXml => {
            let mut formatter = RdfXmlFormatter::new(writer)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
            process_conversion(reader, from_format, &mut formatter, silent)?;
            formatter
                .finish()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        }
        RdfFormat::NTriples => {
            let prefixes: HashMap<String, String> =
                if matches!(from_format, RdfFormat::Turtle | RdfFormat::N3) {
                    let mut r = open_reader(input_path)?;
                    // Read first 1MB to extract prefixes without loading whole file
                    let mut head = vec![0u8; 1024 * 1024];
                    let n = r.read(&mut head)?;
                    let content = String::from_utf8_lossy(&head[..n]);
                    let mut extracted = extract_prefixes_from_turtle(&content);
                    if extracted.is_empty() {
                        for (prefix, iri) in DEFAULT_PREFIXES {
                            extracted.insert(prefix.to_string(), iri.to_string());
                        }
                    }
                    extracted
                } else if matches!(from_format, RdfFormat::NTriples | RdfFormat::NQuads) {
                    let mut r = open_reader(input_path)?;
                    let mut head = vec![0u8; 1024 * 1024];
                    let n = r.read(&mut head)?;
                    let content = String::from_utf8_lossy(&head[..n]);
                    extract_prefixes_from_ntriples_comments(&content)
                } else {
                    HashMap::new()
                };

            let mut w = writer;
            if !prefixes.is_empty() {
                write_prefix_comments(&mut w, &prefixes)?;
                w.write_all(b"\n")?;
            }

            match from_format {
                RdfFormat::NTriples | RdfFormat::NQuads => {
                    let mut reader = open_reader(input_path)?;
                    let mut leftover = Vec::new();
                    let mut eof = false;

                    while !eof || !leftover.is_empty() {
                        let mut chunk = vec![0u8; 32 * 1024 * 1024];
                        let n = reader.read(&mut chunk)?;
                        if n == 0 { eof = true; }

                        let mut block = leftover;
                        block.extend_from_slice(&chunk[..n]);

                        let last_nl = block.iter().rposition(|&b| b == b'\n');
                        let (to_process, next_leftover) = if let Some(pos) = last_nl {
                            let (a, b) = block.split_at(pos + 1);
                            (a, b.to_vec())
                        } else if eof {
                            (&block[..], Vec::new())
                        } else {
                            (Default::default(), block)
                        };

                        if !to_process.is_empty() {
                            if from_format == RdfFormat::NTriples {
                                let triples = parse_ntriples_parallel(to_process);
                                let formatted = format_triples_parallel(&triples, &HashMap::new(), None);
                                w.write_all(formatted.as_bytes())?;
                            } else {
                                let quads = parse_nquads_parallel(to_process);
                                let chunk_triples: Vec<OwnedTriple> = quads.into_par_iter().map(|q| OwnedTriple {
                                    subject: q.subject,
                                    predicate: q.predicate,
                                    object: q.object,
                                }).collect();
                                let formatted = format_triples_parallel(&chunk_triples, &HashMap::new(), None);
                                w.write_all(formatted.as_bytes())?;
                            }
                        }
                        leftover = next_leftover;
                        if eof && leftover.is_empty() { break; }
                    }
                }
                _ => {
                    let r = open_reader(input_path)?;
                    let triples = parse_other_to_triples(r, from_format, silent);
                    let formatted = format_triples_parallel(&triples, &HashMap::new(), None);
                    w.write_all(formatted.as_bytes())?;
                }
            }
        }
        RdfFormat::NQuads => {
            let prefixes: HashMap<String, String> =
                if matches!(from_format, RdfFormat::Turtle | RdfFormat::N3) {
                    let mut r = open_reader(input_path)?;
                    let mut head = vec![0u8; 1024 * 1024];
                    let n = r.read(&mut head)?;
                    let content = String::from_utf8_lossy(&head[..n]);
                    let mut extracted = extract_prefixes_from_turtle(&content);
                    if extracted.is_empty() {
                        for (prefix, iri) in DEFAULT_PREFIXES {
                            extracted.insert(prefix.to_string(), iri.to_string());
                        }
                    }
                    extracted
                } else if matches!(from_format, RdfFormat::NTriples | RdfFormat::NQuads) {
                    let mut r = open_reader(input_path)?;
                    let mut head = vec![0u8; 1024 * 1024];
                    let n = r.read(&mut head)?;
                    let content = String::from_utf8_lossy(&head[..n]);
                    extract_prefixes_from_ntriples_comments(&content)
                } else {
                    HashMap::new()
                };

            let mut w = writer;
            if !prefixes.is_empty() {
                write_prefix_comments(&mut w, &prefixes)?;
                w.write_all(b"\n")?;
            }

            let graph_node = graph_uri.as_ref().map(|u| OwnedSubject::NamedNode(Arc::from(u.as_str())));

            match from_format {
                RdfFormat::NTriples | RdfFormat::NQuads => {
                    let mut reader = open_reader(input_path)?;
                    let mut leftover = Vec::new();
                    let mut eof = false;

                    while !eof || !leftover.is_empty() {
                        let mut chunk = vec![0u8; 32 * 1024 * 1024];
                        let n = reader.read(&mut chunk)?;
                        if n == 0 { eof = true; }

                        let mut block = leftover;
                        block.extend_from_slice(&chunk[..n]);

                        let last_nl = block.iter().rposition(|&b| b == b'\n');
                        let (to_process, next_leftover) = if let Some(pos) = last_nl {
                            let (a, b) = block.split_at(pos + 1);
                            (a, b.to_vec())
                        } else if eof {
                            (&block[..], Vec::new())
                        } else {
                            (Default::default(), block)
                        };

                        if !to_process.is_empty() {
                            if from_format == RdfFormat::NQuads {
                                let quads = parse_nquads_parallel(to_process);
                                let formatted = format_quads_parallel(&quads, &HashMap::new(), None);
                                w.write_all(formatted.as_bytes())?;
                            } else {
                                let triples = parse_ntriples_parallel(to_process);
                                let chunk_quads: Vec<OwnedQuad> = triples.into_par_iter().map(|t| OwnedQuad {
                                    subject: t.subject,
                                    predicate: t.predicate,
                                    object: t.object,
                                    graph_name: graph_node.clone(),
                                }).collect();
                                let formatted = format_quads_parallel(&chunk_quads, &HashMap::new(), None);
                                w.write_all(formatted.as_bytes())?;
                            }
                        }
                        leftover = next_leftover;
                        if eof && leftover.is_empty() { break; }
                    }
                }
                _ => {
                    let r = open_reader(input_path)?;
                    let triples = parse_other_to_triples(r, from_format, silent);
                    let quads: Vec<OwnedQuad> = triples.into_par_iter().map(|t| OwnedQuad {
                        subject: t.subject,
                        predicate: t.predicate,
                        object: t.object,
                        graph_name: graph_node.clone(),
                    }).collect();
                    let formatted = format_quads_parallel(&quads, &HashMap::new(), None);
                    w.write_all(formatted.as_bytes())?;
                }
            }
        }
        RdfFormat::JsonLd => {
            unimplemented!(
                "JSON-LD serialization is not yet supported in this high-performance mode."
            );
        }
    }

    if !silent {
        println!("Conversion finished in {:?}", start_time.elapsed());
    }
    Ok(())
}

fn process_conversion<F: TriplesFormatter>(
    reader: Box<dyn BufRead>,
    from_format: RdfFormat,
    formatter: &mut F,
    silent: bool,
) -> std::io::Result<()> {
    let mut count = 0;
    match from_format {
        RdfFormat::Turtle | RdfFormat::N3 | RdfFormat::RdfXml | RdfFormat::JsonLd => {
            // For complex formats, we use serial parsing for correctness
            match from_format {
                RdfFormat::Turtle | RdfFormat::N3 => {
                    let mut parser = TurtleParser::new(reader, None);
                    parser
                        .parse_all(&mut |t| {
                            count += 1;
                            if count % 1_000_000 == 0 && !silent {
                                println!("  ... processed {} million triples", count / 1_000_000);
                            }
                            formatter.format(&t).map_err(|e| {
                                rio_turtle::TurtleError::from(std::io::Error::new(
                                    std::io::ErrorKind::Other,
                                    e.to_string(),
                                ))
                            })
                        })
                        .map_err(|e| {
                            std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
                        })?;
                }
                RdfFormat::RdfXml => {
                    let mut parser = RdfXmlParser::new(reader, None);
                    parser
                        .parse_all(&mut |t| {
                            count += 1;
                            if count % 1_000_000 == 0 && !silent {
                                println!("  ... processed {} million triples", count / 1_000_000);
                            }
                            formatter.format(&t).map_err(|e| {
                                rio_xml::RdfXmlError::from(std::io::Error::new(
                                    std::io::ErrorKind::Other,
                                    e.to_string(),
                                ))
                            })
                        })
                        .map_err(|e| {
                            std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
                        })?;
                }
                _ => unimplemented!("Parsing for this format is not yet supported in this mode."),
            }
        }
        RdfFormat::NTriples => {
            // For NTriples, we can use a simpler but faster approach if we want high CPU usage,
            // but for correctness and "Keep it simple", serial is best and already very fast.
            let mut parser = NTriplesParser::new(reader);
            parser
                .parse_all(&mut |t| {
                    count += 1;
                    if count % 1_000_000 == 0 && !silent {
                        println!("  ... processed {} million triples", count / 1_000_000);
                    }
                    formatter.format(&t).map_err(|e| {
                        rio_turtle::TurtleError::from(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            e.to_string(),
                        ))
                    })
                })
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
        }
        RdfFormat::NQuads => {
            let mut parser = NQuadsParser::new(reader);
            parser
                .parse_all(&mut |q| {
                    count += 1;
                    if count % 1_000_000 == 0 && !silent {
                        println!("  ... processed {} million triples", count / 1_000_000);
                    }
                    let t = Triple {
                        subject: q.subject,
                        predicate: q.predicate,
                        object: q.object,
                    };
                    formatter.format(&t).map_err(|e| {
                        rio_turtle::TurtleError::from(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            e.to_string(),
                        ))
                    })
                })
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
        }
    }
    if !silent && count >= 1_000_000 {
        println!("  Total: {} triples processed.", count);
    }
    Ok(())
}
