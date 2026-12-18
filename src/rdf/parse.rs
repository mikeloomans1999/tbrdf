// -----------------------------------------------------------------------------
// PARSING
// -----------------------------------------------------------------------------

use rayon::prelude::*;
use rio_api::parser::{QuadsParser, TriplesParser};
use rio_turtle::{NQuadsParser, NTriplesParser, TurtleParser};
use rio_xml::RdfXmlParser;
use std::io::{BufRead, Cursor};
use super::terms::*;
use super::RdfFormat;

pub(crate) fn parse_ntriples_parallel(data: &[u8]) -> Vec<OwnedTriple> {
    let num_threads = rayon::current_num_threads().max(1);

    // Lower threshold for parallel processing to 500KB for better CPU utilization
    if data.len() < 500_000 || num_threads == 1 {
        return parse_ntriples_serial(data);
    }

    let mut boundaries: Vec<usize> = vec![0];
    let chunk_target = data.len() / num_threads;
    let mut pos = 0;
    for _ in 1..num_threads {
        let target = pos + chunk_target;
        if target >= data.len() {
            break;
        }
        if let Some(offset) = data[target..].iter().position(|&b| b == b'\n') {
            pos = target + offset + 1;
            boundaries.push(pos);
        } else {
            break;
        }
    }
    boundaries.push(data.len());

    // Only use parallel if we have meaningful chunks
    if boundaries.len() < 3 {
        return parse_ntriples_serial(data);
    }

    let results: Vec<Vec<OwnedTriple>> = (0..boundaries.len() - 1)
        .into_par_iter()
        .map(|i| {
            let start = boundaries[i];
            let end = boundaries[i + 1];
            let cursor = Cursor::new(&data[start..end]);
            let mut parser = NTriplesParser::new(cursor);
            let mut triples = Vec::with_capacity((end - start) / 100); // Pre-allocate based on chunk size
            let _: Result<(), rio_turtle::TurtleError> = parser.parse_all(&mut |t| {
                triples.push(to_owned_triple(&t));
                Ok(())
            });
            triples
        })
        .collect();

    results.into_iter().flatten().collect()
}

pub(crate) fn parse_nquads_parallel(data: &[u8]) -> Vec<OwnedQuad> {
    let num_threads = rayon::current_num_threads().max(1);

    if data.len() < 500_000 || num_threads == 1 {
        return parse_nquads_serial(data);
    }

    let mut boundaries: Vec<usize> = vec![0];
    let chunk_target = data.len() / num_threads;
    let mut pos = 0;
    for _ in 1..num_threads {
        let target = pos + chunk_target;
        if target >= data.len() {
            break;
        }
        if let Some(offset) = data[target..].iter().position(|&b| b == b'\n') {
            pos = target + offset + 1;
            boundaries.push(pos);
        } else {
            break;
        }
    }
    boundaries.push(data.len());

    if boundaries.len() < 3 {
        return parse_nquads_serial(data);
    }

    let results: Vec<Vec<OwnedQuad>> = (0..boundaries.len() - 1)
        .into_par_iter()
        .map(|i| {
            let start = boundaries[i];
            let end = boundaries[i + 1];
            let cursor = Cursor::new(&data[start..end]);
            let mut parser = NQuadsParser::new(cursor);
            let mut quads = Vec::with_capacity((end - start) / 120);
            let _: Result<(), rio_turtle::TurtleError> = parser.parse_all(&mut |q| {
                quads.push(to_owned_quad(&q));
                Ok(())
            });
            quads
        })
        .collect();

    results.into_iter().flatten().collect()
}

fn parse_nquads_serial(data: &[u8]) -> Vec<OwnedQuad> {
    let cursor = Cursor::new(data);
    let mut parser = NQuadsParser::new(cursor);
    let mut quads = Vec::new();
    let _: Result<(), rio_turtle::TurtleError> = parser.parse_all(&mut |q| {
        quads.push(to_owned_quad(&q));
        Ok(())
    });
    quads
}

fn parse_ntriples_serial(data: &[u8]) -> Vec<OwnedTriple> {
    let cursor = Cursor::new(data);
    let mut parser = NTriplesParser::new(cursor);
    let mut triples = Vec::new();
    let _: Result<(), rio_turtle::TurtleError> = parser.parse_all(&mut |t| {
        triples.push(to_owned_triple(&t));
        Ok(())
    });
    triples
}

pub(crate) fn parse_other_to_triples(
    reader: Box<dyn BufRead>,
    from_format: RdfFormat,
    silent: bool,
) -> Vec<OwnedTriple> {
    let mut triples = Vec::new();
    let mut count = 0;
    let mut push = |t: &rio_api::model::Triple| {
        count += 1;
        if count % 1_000_000 == 0 && !silent {
            println!("  ... parsed {} million triples", count / 1_000_000);
        }
        triples.push(to_owned_triple(t));
    };
    match from_format {
        RdfFormat::Turtle | RdfFormat::N3 => {
            let mut parser = TurtleParser::new(reader, None);
            let _: Result<(), rio_turtle::TurtleError> = parser.parse_all(&mut |t| {
                push(&t);
                Ok(())
            });
        }
        RdfFormat::RdfXml => {
            let mut parser = RdfXmlParser::new(reader, None);
            let _: Result<(), rio_xml::RdfXmlError> = parser.parse_all(&mut |t| {
                push(&t);
                Ok(())
            });
        }
        _ => {}
    }
    if !silent && count >= 1_000_000 {
        println!("  Total: {} triples parsed.", count);
    }
    triples
}
