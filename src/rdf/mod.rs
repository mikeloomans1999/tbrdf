// -----------------------------------------------------------------------------
// RDF HELPERS
// -----------------------------------------------------------------------------

use ahash::AHashMap as HashMap;
use std::io::Write;

mod format;
mod parse;
mod prefixes;
mod terms;

pub(crate) use format::*;
pub(crate) use parse::*;
pub(crate) use prefixes::*;
pub(crate) use terms::*;

pub(crate) const BASE_URI: &str = "http://gbol.life/0.1/";

// Default prefixes to use when no prefixes are discovered from input
pub(crate) const DEFAULT_PREFIXES: &[(&str, &str)] = &[
    ("gbol", "http://gbol.life/0.1/"),
    ("prov", "http://www.w3.org/ns/prov#"),
    ("rdfs", "http://www.w3.org/2000/01/rdf-schema#"),
    ("rdf", "http://www.w3.org/1999/02/22-rdf-syntax-ns#"),
    ("xsd", "http://www.w3.org/2001/XMLSchema#"),
    ("dc", "http://purl.org/dc/terms/"),
    ("sio", "http://semanticscience.org/resource/"),
    ("obi", "http://purl.obolibrary.org/obo/OBI_"),
    ("iao", "http://purl.obolibrary.org/obo/IAO_"),
    ("isa", "http://purl.org/isaterms/"),
    ("void", "http://rdfs.org/ns/void#"),
    ("owl", "http://www.w3.org/2002/07/owl#"),
    ("foaf", "http://xmlns.com/foaf/0.1/"),
    ("go", "http://gbol.life/0.1/db/go/GO:"),
    ("ipr", "http://gbol.life/0.1/db/interproscan/"),
    ("protein", "http://gbol.life/0.1/protein/"),
    ("metacyc", "http://gbol.life/0.1/db/metacyc/"),
];

pub(crate) fn write_ttl_header_with_prefixes(
    out: &mut impl Write,
    prefixes: &HashMap<String, String>,
) -> std::io::Result<()> {
    out.write_all(format!("@base <{}> .\n", BASE_URI).as_bytes())?;
    // Write prefixes in sorted order for consistency
    let mut prefix_vec: Vec<_> = prefixes.iter().collect();
    prefix_vec.sort_by(|a, b| a.0.cmp(b.0));

    for (prefix, iri) in prefix_vec {
        out.write_all(format!("@prefix {}: <{}> .\n", prefix, iri).as_bytes())?;
    }
    out.write_all(b"\n")?;
    Ok(())
}

pub(crate) fn write_ttl_header(out: &mut impl Write) -> std::io::Result<()> {
    let prefixes: HashMap<String, String> = DEFAULT_PREFIXES
        .iter()
        .map(|(p, i)| (p.to_string(), i.to_string()))
        .collect();
    write_ttl_header_with_prefixes(out, &prefixes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RdfFormat {
    Turtle,
    RdfXml,
    NTriples,
    NQuads,
    N3,
    JsonLd,
}
