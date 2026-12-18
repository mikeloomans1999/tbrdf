use ahash::AHashMap as HashMap;
use rayon::prelude::*;
use std::io::{Read, Write};
use crate::io::*;
use crate::rdf::*;


pub(super) fn process_to_turtle_sorted(
    input_path: &str,
    from_format: RdfFormat,
    mut writer: Box<dyn Write>,
    silent: bool,
) -> std::io::Result<()> {
    let mut prefixes: HashMap<String, String> = match from_format {
        RdfFormat::Turtle | RdfFormat::N3 => {
            let mut r = open_reader(input_path)?;
            // Only read enough to get prefixes
            let mut head = vec![0u8; 1024 * 1024];
            let n = r.read(&mut head)?;
            extract_prefixes_from_turtle(&String::from_utf8_lossy(&head[..n]))
        }
        RdfFormat::NTriples | RdfFormat::NQuads => {
            let mut r = open_reader(input_path)?;
            let mut head = vec![0u8; 1024 * 1024];
            let n = r.read(&mut head)?;
            let from_comments = extract_prefixes_from_ntriples_comments(&String::from_utf8_lossy(&head[..n]));
            if !from_comments.is_empty() {
                from_comments
            } else {
                DEFAULT_PREFIXES
                    .iter()
                    .map(|(p, i)| (p.to_string(), i.to_string()))
                    .collect()
            }
        }
        _ => DEFAULT_PREFIXES
            .iter()
            .map(|(p, i)| (p.to_string(), i.to_string()))
            .collect(),
    };

    // For N-Quads, convert to triples by stripping graph context
    let triples: Vec<OwnedTriple> = match from_format {
        RdfFormat::NTriples | RdfFormat::NQuads => {
            let mut reader = open_reader(input_path)?;
            let mut all_triples = Vec::new();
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
                        all_triples.extend(parse_ntriples_parallel(to_process));
                    } else {
                        let quads = parse_nquads_parallel(to_process);
                        let chunk_triples: Vec<OwnedTriple> = quads.into_par_iter().map(|q| OwnedTriple {
                            subject: q.subject,
                            predicate: q.predicate,
                            object: q.object,
                        }).collect();
                        all_triples.extend(chunk_triples);
                    }
                }
                leftover = next_leftover;
                if eof && leftover.is_empty() { break; }
            }
            all_triples
        }
        _ => {
            let r = open_reader(input_path)?;
            parse_other_to_triples(r, from_format, silent)
        }
    };

    if !silent {
        println!("  Parsed {} triples.", triples.len());
    }

    // Only discover new prefixes if we don't already have a comprehensive set
    // This preserves exact prefixes during round-trip conversions
    if !matches!(from_format, RdfFormat::NTriples) {
        discover_prefixes_from_triples(&triples, &mut prefixes);
    }

    write_ttl_header_with_prefixes(&mut writer, &prefixes)?;

    if triples.is_empty() {
        return Ok(());
    }

    let pm = PrefixMap::new(&prefixes, Some(BASE_URI));
    let mut triples = triples;
    
    if !silent {
        println!("  Sorting triples...");
    }
    triples.par_sort();

    if !silent {
        println!("  Writing Turtle...");
    }

    let mut current_subj = &triples[0].subject;
    let mut current_pred = &triples[0].predicate;

    // Use a larger buffer for writing to reduce syscalls
    let mut out = writer;
    let mut line_buf = String::with_capacity(1024);

    format_owned_subject_to_buf(current_subj, &pm, &mut line_buf);
    
    let pred_is_type = &**current_pred == "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
    line_buf.push(' ');
    if pred_is_type {
        line_buf.push('a');
    } else {
        pm.format_iri_to_buf(current_pred, &mut line_buf);
    }
    line_buf.push(' ');
    format_term_turtle_to_buf(&triples[0].object, &pm, &mut line_buf);
    out.write_all(line_buf.as_bytes())?;
    line_buf.clear();

    for i in 1..triples.len() {
        let t = &triples[i];
        if t.subject != *current_subj {
            out.write_all(b" .\n")?;
            current_subj = &t.subject;
            current_pred = &t.predicate;
            format_owned_subject_to_buf(current_subj, &pm, &mut line_buf);
            let pred_is_type = &**current_pred == "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
            line_buf.push(' ');
            if pred_is_type {
                line_buf.push('a');
            } else {
                pm.format_iri_to_buf(current_pred, &mut line_buf);
            }
            line_buf.push(' ');
            format_term_turtle_to_buf(&t.object, &pm, &mut line_buf);
            out.write_all(line_buf.as_bytes())?;
            line_buf.clear();
        } else if t.predicate != *current_pred {
            out.write_all(b" ;\n    ")?;
            current_pred = &t.predicate;
            let pred_is_type = &**current_pred == "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
            if pred_is_type {
                line_buf.push('a');
            } else {
                pm.format_iri_to_buf(current_pred, &mut line_buf);
            }
            line_buf.push(' ');
            format_term_turtle_to_buf(&t.object, &pm, &mut line_buf);
            out.write_all(line_buf.as_bytes())?;
            line_buf.clear();
        } else {
            out.write_all(b",\n        ")?;
            format_term_turtle_to_buf(&t.object, &pm, &mut line_buf);
            out.write_all(line_buf.as_bytes())?;
            line_buf.clear();
        }
    }
    out.write_all(b" .\n")?;

    out.flush()?;
    Ok(())
}
