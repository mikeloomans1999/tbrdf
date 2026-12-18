// -----------------------------------------------------------------------------
// FORMAT CONVERSION
// -----------------------------------------------------------------------------

use rayon::prelude::*;
use std::path::Path;
use walkdir::WalkDir;
use crate::rdf::*;

mod single;
mod sorted;

use single::*;

fn detect_format(path: &str, override_format: &Option<String>) -> Option<RdfFormat> {
    if let Some(f) = override_format {
        return match f.to_lowercase().as_str() {
            "ttl" | "turtle" => Some(RdfFormat::Turtle),
            "rdf" | "rdfxml" | "xml" => Some(RdfFormat::RdfXml),
            "nt" | "ntriples" => Some(RdfFormat::NTriples),
            "nq" | "nquads" => Some(RdfFormat::NQuads),
            "n3" => Some(RdfFormat::N3),
            "jsonld" => Some(RdfFormat::JsonLd),
            _ => None,
        };
    }
    let filename = Path::new(path).file_name()?.to_str()?.to_lowercase();
    if filename.ends_with(".ttl") || filename.ends_with(".ttl.gz") {
        return Some(RdfFormat::Turtle);
    }
    if filename.ends_with(".nt") || filename.ends_with(".nt.gz") {
        return Some(RdfFormat::NTriples);
    }
    if filename.ends_with(".nq") || filename.ends_with(".nq.gz") {
        return Some(RdfFormat::NQuads);
    }
    if filename.ends_with(".rdf")
        || filename.ends_with(".rdf.gz")
        || filename.ends_with(".xml")
        || filename.ends_with(".xml.gz")
    {
        return Some(RdfFormat::RdfXml);
    }
    if filename.ends_with(".n3") || filename.ends_with(".n3.gz") {
        return Some(RdfFormat::N3);
    }
    if filename.ends_with(".jsonld") || filename.ends_with(".jsonld.gz") {
        return Some(RdfFormat::JsonLd);
    }
    None
}

pub(crate) fn convert_rdf(
    input_path: &str,
    output_path: &str,
    from_fmt: Option<String>,
    to_fmt: Option<String>,
    graph_uri: Option<String>,
    verbose: bool,
) -> std::io::Result<()> {
    let input = Path::new(input_path);
    let output = Path::new(output_path);

    if input.is_dir() {
        if !output.exists() {
            std::fs::create_dir_all(output)?;
        }

        // Fail-fast check for N-Quads output requirements before starting parallel processing
        let target_is_nquads = if let Some(ref to) = to_fmt {
            to.to_lowercase() == "nq" || to.to_lowercase() == "nquads"
        } else {
            // If no target format specified, check if output path or sub-files might be N-Quads
            // (In directory mode, we usually rely on --to if we want a specific target extension)
            output.extension().map_or(false, |ext| ext == "nq")
        };

        if target_is_nquads && graph_uri.is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "N-Quads output requires a graph URI via --graph (checked before processing directory)",
            ));
        }

        if verbose {
            println!("Processing directory: {}", input_path);
        }

        WalkDir::new(input)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_type().is_file())
            .par_bridge()
            .for_each(|entry| {
                let relative_path = entry.path().strip_prefix(input).unwrap();
                let mut target_path = output.join(relative_path);

                // Adjust extension if target format is specified
                if let Some(ref to) = to_fmt {
                    target_path.set_extension(to);
                }

                if let Some(parent) = target_path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }

                if let Err(e) = convert_single_file(
                    entry.path().to_str().unwrap(),
                    target_path.to_str().unwrap(),
                    from_fmt.clone(),
                    to_fmt.clone(),
                    graph_uri.clone(),
                    !verbose,
                ) {
                    if verbose {
                        eprintln!("Error converting {:?}: {}", entry.path(), e);
                    }
                }
            });
        if verbose {
            println!("Directory processing complete.");
        }
        Ok(())
    } else {
        convert_single_file(input_path, output_path, from_fmt, to_fmt, graph_uri, !verbose)
    }
}
