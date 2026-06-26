use clap::{Parser, Subcommand};
use crossbeam_channel::{bounded, Receiver, Sender};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use rayon::prelude::*;
use rio_api::formatter::TriplesFormatter;
use rio_api::model::Triple;
use rio_api::parser::{QuadsParser, TriplesParser};
use rio_turtle::{NQuadsParser, NTriplesParser, TurtleParser};
use rio_xml::{RdfXmlFormatter, RdfXmlParser};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;
use walkdir::WalkDir;

const BASE_URI: &str = "http://gbol.life/0.1/";

// Default prefixes to use when no prefixes are discovered from input
const DEFAULT_PREFIXES: &[(&str, &str)] = &[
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

// -----------------------------------------------------------------------------
// CLI DEFINITION
// -----------------------------------------------------------------------------

#[derive(Parser)]
#[command(name = "tbrdf")]
#[command(about = "High-performance Read Mapping to RDF/TTL Converter", long_about = None)]
struct Cli {
    /// Maximum RAM to use in Gigabytes (approximate)
    #[arg(long, global = true, default_value_t = 4.0)]
    ram_gb: f64,

    /// Number of CPU cores/threads to use (default: 0 = all)
    #[arg(long, global = true, default_value_t = 0)]
    threads: usize,

    /// Show verbose output
    #[arg(short, long, global = true, default_value_t = false)]
    verbose: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Parse gene abundances TSV
    GeneAbundances {
        #[arg(short, long)]
        input: String,
        #[arg(short, long)]
        output: String,
        #[arg(short, long, default_value = "MG")]
        abundance_type: String,
    },
    /// Parse genome abundances TSV
    GenomeAbundances {
        #[arg(short, long)]
        input: String,
        #[arg(short, long)]
        output: String,
        #[arg(short, long, default_value = "abund")]
        abundance_type: String,
    },
    /// Parse mapping rates and stats
    MappingRates {
        #[arg(long)]
        maprate: String,
        #[arg(long)]
        mapstats: String,
        #[arg(short, long)]
        output: String,
    },
    /// Process all read mapping files in a directory
    All {
        #[arg(short, long)]
        data_dir: String,
        #[arg(short, long)]
        output_dir: String,
    },
    /// Convert between RDF formats.
    /// Supported formats: Turtle (ttl), RDF/XML (rdf, xml), N-Triples (nt), N3 (n3), JSON-LD (jsonld), N-Quads (nq).
    Convert {
        /// Input file or directory
        #[arg(short, long)]
        input: String,
        /// Output file or directory
        #[arg(short, long)]
        output: String,
        /// Source format (ttl, rdf, nt, n3, jsonld, nq). Auto-detected by extension if omitted.
        #[arg(short, long)]
        from: Option<String>,
        /// Target format (ttl, rdf, nt, n3, jsonld, nq). Auto-detected by extension if omitted.
        #[arg(short, long)]
        to: Option<String>,
        /// Graph URI for N-Quads output
        #[arg(short, long)]
        graph: Option<String>,
    },
}

// -----------------------------------------------------------------------------
// HELPER FUNCTIONS
// -----------------------------------------------------------------------------

fn write_ttl_header_with_prefixes(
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

fn write_ttl_header(out: &mut impl Write) -> std::io::Result<()> {
    let prefixes: HashMap<String, String> = DEFAULT_PREFIXES
        .iter()
        .map(|(p, i)| (p.to_string(), i.to_string()))
        .collect();
    write_ttl_header_with_prefixes(out, &prefixes)
}

#[derive(Clone, Debug)]
enum OwnedSubject {
    NamedNode(String),
    BlankNode(String),
    Triple(Box<OwnedTriple>),
}

#[derive(Clone, Debug)]
enum OwnedTerm {
    NamedNode(String),
    BlankNode(String),
    Literal {
        value: String,
        lang: Option<String>,
        datatype: Option<String>,
    },
    Triple(Box<OwnedTriple>),
}

#[derive(Clone, Debug)]
struct OwnedTriple {
    subject: OwnedSubject,
    predicate: String,
    object: OwnedTerm,
}

#[derive(Clone, Debug)]
struct OwnedQuad {
    subject: OwnedSubject,
    predicate: String,
    object: OwnedTerm,
    graph_name: Option<OwnedSubject>,
}

fn to_owned_triple(t: &rio_api::model::Triple) -> OwnedTriple {
    OwnedTriple {
        subject: to_owned_subject(&t.subject),
        predicate: t.predicate.iri.to_string(),
        object: to_owned_term(&t.object),
    }
}

fn to_owned_quad(q: &rio_api::model::Quad) -> OwnedQuad {
    OwnedQuad {
        subject: to_owned_subject(&q.subject),
        predicate: q.predicate.iri.to_string(),
        object: to_owned_term(&q.object),
        graph_name: q.graph_name.as_ref().map(|g| match g {
            rio_api::model::GraphName::NamedNode(nn) => OwnedSubject::NamedNode(nn.iri.to_string()),
            rio_api::model::GraphName::BlankNode(bn) => OwnedSubject::BlankNode(bn.id.to_string()),
        }),
    }
}

fn to_owned_subject(s: &rio_api::model::Subject) -> OwnedSubject {
    use rio_api::model::Subject;
    match s {
        Subject::NamedNode(nn) => OwnedSubject::NamedNode(nn.iri.to_string()),
        Subject::BlankNode(bn) => OwnedSubject::BlankNode(bn.id.to_string()),
        Subject::Triple(t) => OwnedSubject::Triple(Box::new(to_owned_triple(t))),
    }
}

fn to_owned_term(t: &rio_api::model::Term) -> OwnedTerm {
    use rio_api::model::Term;
    match t {
        Term::NamedNode(nn) => OwnedTerm::NamedNode(nn.iri.to_string()),
        Term::BlankNode(bn) => OwnedTerm::BlankNode(bn.id.to_string()),
        Term::Literal(lit) => {
            use rio_api::model::Literal;
            match lit {
                Literal::Simple { value } => OwnedTerm::Literal {
                    value: value.to_string(),
                    lang: None,
                    datatype: None,
                },
                Literal::LanguageTaggedString { value, language } => OwnedTerm::Literal {
                    value: value.to_string(),
                    lang: Some(language.to_string()),
                    datatype: None,
                },
                Literal::Typed { value, datatype } => OwnedTerm::Literal {
                    value: value.to_string(),
                    lang: None,
                    datatype: Some(datatype.iri.to_string()),
                },
            }
        }
        Term::Triple(t) => OwnedTerm::Triple(Box::new(to_owned_triple(t))),
    }
}

fn format_owned_subject_with_prefixes(
    subj: &OwnedSubject,
    prefixes: &HashMap<String, String>,
    base_uri: Option<&str>,
) -> String {
    match subj {
        OwnedSubject::NamedNode(iri) => format_iri_with_prefixes(iri, prefixes, base_uri),
        OwnedSubject::BlankNode(id) => format!("_:{}", id),
        OwnedSubject::Triple(t) => format!(
            "<< {} {} {} >>",
            format_owned_subject_with_prefixes(&t.subject, prefixes, base_uri),
            format_iri_with_prefixes(&t.predicate, prefixes, base_uri),
            format_owned_term_with_prefixes(&t.object, prefixes, base_uri)
        ),
    }
}

fn format_owned_term_with_prefixes(
    term: &OwnedTerm,
    prefixes: &HashMap<String, String>,
    base_uri: Option<&str>,
) -> String {
    match term {
        OwnedTerm::NamedNode(iri) => format_iri_with_prefixes(iri, prefixes, base_uri),
        OwnedTerm::BlankNode(id) => format!("_:{}", id),
        OwnedTerm::Literal {
            value,
            lang,
            datatype,
        } => {
            if let Some(l) = lang {
                format!("\"{}\"@{}", escape_ttl(value), l)
            } else if let Some(dt) = datatype {
                format!(
                    "\"{}\"^^{}",
                    escape_ttl(value),
                    format_iri_with_prefixes(dt, prefixes, base_uri)
                )
            } else {
                format!("\"{}\"", escape_ttl(value))
            }
        }
        OwnedTerm::Triple(t) => format!(
            "<< {} {} {} >>",
            format_owned_subject_with_prefixes(&t.subject, prefixes, base_uri),
            format_iri_with_prefixes(&t.predicate, prefixes, base_uri),
            format_owned_term_with_prefixes(&t.object, prefixes, base_uri)
        ),
    }
}

/// Extract prefixes from Turtle file content
fn extract_prefixes_from_turtle(content: &str) -> HashMap<String, String> {
    let mut prefixes = HashMap::new();

    // Parse prefix declarations from the content first (preserve original order and exact prefixes)
    for line in content.lines() {
        let line = line.trim();
        if line.starts_with("@prefix") {
            // Match patterns like: @prefix prefix: <iri> .
            if let Some(rest) = line.strip_prefix("@prefix") {
                let rest = rest.trim();
                // Split by whitespace but handle multiple spaces correctly
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if parts.len() >= 2 {
                    let prefix_part = parts[0].trim_end_matches(':');
                    let iri_part = parts[1].trim_start_matches('<').trim_end_matches('>');
                    if !prefix_part.is_empty() && !iri_part.is_empty() {
                        prefixes.insert(prefix_part.to_string(), iri_part.to_string());
                    }
                }
            }
        }
    }

    prefixes
}

fn format_iri_with_prefixes(
    iri: &str,
    prefixes: &HashMap<String, String>,
    base_uri: Option<&str>,
) -> String {
    if let Some(base) = base_uri {
        if iri.starts_with(base) {
            return format!("<{}>", &iri[base.len()..]);
        }
    }
    let mut candidates: Vec<_> = prefixes.iter().collect();
    candidates.sort_by(|a, b| {
        let len_a = a.1.len();
        let len_b = b.1.len();
        if len_a != len_b {
            len_b.cmp(&len_a)
        } else {
            a.0.cmp(b.0)
        }
    });
    for (prefix, prefix_iri) in candidates {
        if iri.starts_with(prefix_iri) {
            let local = &iri[prefix_iri.len()..];
            if !local.is_empty()
                && local
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
            {
                return format!("{}:{}", prefix, local);
            }
        }
    }
    format!("<{}>", iri)
}

fn escape_ttl(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn write_prefix_comments(
    writer: &mut impl Write,
    prefixes: &HashMap<String, String>,
) -> std::io::Result<()> {
    let mut sorted: Vec<_> = prefixes.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    for (prefix, iri) in sorted {
        write!(writer, "# @prefix {}: <{}> .\n", prefix, iri)?;
    }
    Ok(())
}

fn extract_prefixes_from_ntriples_comments(content: &str) -> HashMap<String, String> {
    let mut prefixes = HashMap::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("# @prefix") {
            if let Some(rest) = trimmed.strip_prefix("# @prefix") {
                let rest = rest.trim();
                let parts: Vec<&str> = rest.splitn(3, char::is_whitespace).collect();
                if parts.len() >= 2 {
                    let prefix_part = parts[0].trim_end_matches(':');
                    let iri_part = parts[1].trim_start_matches('<').trim_end_matches('>');
                    if !prefix_part.is_empty() && !iri_part.is_empty() {
                        prefixes.insert(prefix_part.to_string(), iri_part.to_string());
                    }
                }
            }
        } else if !trimmed.starts_with('#') && !trimmed.is_empty() {
            break;
        }
    }
    prefixes
}

fn discover_prefixes_from_triples(triples: &[OwnedTriple], prefixes: &mut HashMap<String, String>) {
    let mut ns_counts: HashMap<String, usize> = HashMap::new();
    for triple in triples {
        if let OwnedSubject::NamedNode(iri) = &triple.subject {
            count_ns(iri, &mut ns_counts);
        }
        count_ns(&triple.predicate, &mut ns_counts);
        match &triple.object {
            OwnedTerm::NamedNode(iri) => count_ns(iri, &mut ns_counts),
            OwnedTerm::Literal {
                datatype: Some(dt), ..
            } => count_ns(dt, &mut ns_counts),
            _ => {}
        }
    }
    for (ns, count) in &ns_counts {
        if *count < 2 {
            continue;
        }
        let covered = prefixes.values().any(|v| ns.starts_with(v.as_str()));
        if covered {
            continue;
        }
        let name = derive_prefix_name(ns);
        if !name.is_empty() && !prefixes.contains_key(&name) {
            prefixes.insert(name, ns.clone());
        }
    }
}

fn count_ns(iri: &str, counts: &mut HashMap<String, usize>) {
    let segments: Vec<&str> = iri.split('#').chain(iri.split('/')).collect();
    for segment in segments {
        if segment.is_empty() || segment.contains('.') || segment.contains('-') {
            continue;
        }
        let ns = format!("{}#", segment);
        *counts.entry(ns).or_insert(0) += 1;
        let path_ns = format!("{}/", segment);
        *counts.entry(path_ns).or_insert(0) += 1;
    }
}

fn derive_prefix_name(ns: &str) -> String {
    let ns = ns.trim_end_matches('/');
    if let Some(pos) = ns.rfind('/') {
        let name: String = ns[pos + 1..]
            .chars()
            .filter(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        if !name.is_empty() && !name.contains('.') {
            return name;
        }
    }
    String::new()
}

fn format_term_turtle(
    term: &OwnedTerm,
    prefixes: &HashMap<String, String>,
    base_uri: Option<&str>,
) -> String {
    match term {
        OwnedTerm::NamedNode(iri) => format_iri_with_prefixes(iri, prefixes, base_uri),
        OwnedTerm::BlankNode(id) => format!("_:{}", id),
        OwnedTerm::Literal {
            value,
            lang,
            datatype,
        } => {
            if let Some(l) = lang {
                format!("\"{}\"@{}", escape_ttl(value), l)
            } else if let Some(dt) = datatype {
                if dt == "http://www.w3.org/2001/XMLSchema#integer" && value.parse::<i64>().is_ok()
                {
                    return value.clone();
                }
                if dt == "http://www.w3.org/2001/XMLSchema#boolean"
                    && (value == "true" || value == "false")
                {
                    return value.clone();
                }
                if dt == "http://www.w3.org/2001/XMLSchema#decimal"
                    && value.contains('.')
                    && value.parse::<f64>().is_ok()
                {
                    return value.clone();
                }
                if dt == "http://www.w3.org/2001/XMLSchema#double"
                    && (value.contains('E') || value.contains('e'))
                {
                    return value.clone();
                }
                format!(
                    "\"{}\"^^{}",
                    escape_ttl(value),
                    format_iri_with_prefixes(dt, prefixes, base_uri)
                )
            } else {
                format!("\"{}\"", escape_ttl(value))
            }
        }
        OwnedTerm::Triple(t) => format!(
            "<< {} {} {} >>",
            format_owned_subject_with_prefixes(&t.subject, prefixes, base_uri),
            format_iri_with_prefixes(&t.predicate, prefixes, base_uri),
            format_term_turtle(&t.object, prefixes, base_uri)
        ),
    }
}

fn parse_ntriples_parallel(data: &[u8]) -> Vec<OwnedTriple> {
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

fn parse_nquads_parallel(data: &[u8]) -> Vec<OwnedQuad> {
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

fn parse_other_to_triples(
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

fn format_triples_parallel(
    triples: &[OwnedTriple],
    prefixes: &HashMap<String, String>,
    base_uri: Option<&str>,
) -> String {
    triples
        .par_chunks(5000)
        .map(|chunk| {
            let mut buf = String::with_capacity(chunk.len() * 150);
            for t in chunk {
                buf.push_str(&format_owned_subject_with_prefixes(
                    &t.subject, prefixes, base_uri,
                ));
                buf.push(' ');
                buf.push_str(&format_iri_with_prefixes(&t.predicate, prefixes, base_uri));
                buf.push(' ');
                buf.push_str(&format_owned_term_with_prefixes(&t.object, prefixes, base_uri));
                buf.push_str(" .\n");
            }
            buf
        })
        .collect::<Vec<String>>()
        .join("")
}

fn format_quads_parallel(
    quads: &[OwnedQuad],
    prefixes: &HashMap<String, String>,
    base_uri: Option<&str>,
) -> String {
    quads
        .par_chunks(5000)
        .map(|chunk| {
            let mut buf = String::with_capacity(chunk.len() * 180);
            for q in chunk {
                buf.push_str(&format_owned_subject_with_prefixes(
                    &q.subject, prefixes, base_uri,
                ));
                buf.push(' ');
                buf.push_str(&format_iri_with_prefixes(&q.predicate, prefixes, base_uri));
                buf.push(' ');
                buf.push_str(&format_owned_term_with_prefixes(&q.object, prefixes, base_uri));
                buf.push(' ');
                if let Some(g) = &q.graph_name {
                    buf.push_str(&format_owned_subject_with_prefixes(g, prefixes, base_uri));
                    buf.push(' ');
                }
                buf.push_str(".\n");
            }
            buf
        })
        .collect::<Vec<String>>()
        .join("")
}

fn clean_uri(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn open_reader(path: &str) -> std::io::Result<Box<dyn BufRead>> {
    let file = File::open(path)?;
    let capacity = 32 * 1024 * 1024; // 32MB buffer for better I/O throughput
    if path.ends_with(".gz") {
        Ok(Box::new(BufReader::with_capacity(
            capacity,
            GzDecoder::new(file),
        )))
    } else {
        Ok(Box::new(BufReader::with_capacity(capacity, file)))
    }
}

fn open_writer(path: &str) -> std::io::Result<Box<dyn Write>> {
    let file = File::create(path)?;
    let capacity = 32 * 1024 * 1024; // 32MB buffer for better I/O throughput
    let buffered = BufWriter::with_capacity(capacity, file);
    if path.ends_with(".gz") {
        Ok(Box::new(GzEncoder::new(buffered, Compression::fast())))
    } else {
        Ok(Box::new(buffered))
    }
}

// -----------------------------------------------------------------------------
// PARSER: GENE ABUNDANCES
// -----------------------------------------------------------------------------

fn parse_gene_abundances(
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
    // (Ordered list of locus tags in this chunk, Data bytes (pre-compressed if gzipped))
    let (ttl_tx, ttl_rx): (Sender<(Vec<String>, Vec<u8>)>, Receiver<(Vec<String>, Vec<u8>)>) = bounded(64);

    let samples_shared = sample_cols.clone();
    let abundance_type_shared = abundance_type.to_string();
    let unit_label_shared = unit_label.to_string();

    // worker threads
    let mut worker_handles = Vec::new();
    let num_workers = rayon::current_num_threads().max(1);
    for _ in 0..num_workers {
        let chunk_rx = chunk_rx.clone();
        let ttl_tx = ttl_tx.clone();
        let samples_shared = samples_shared.clone();
        let abundance_type_shared = abundance_type_shared.clone();
        let unit_label_shared = unit_label_shared.clone();

        worker_handles.push(std::thread::spawn(move || {
            while let Ok(chunk) = chunk_rx.recv() {
                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .delimiter(b'\t')
                    .from_reader(&chunk[..]);

                let records: Vec<_> = rdr.records().filter_map(Result::ok).collect();
                
                let results: Vec<(String, String)> = records.par_iter().map(|rec| {
                    let mut local_ttl = String::with_capacity(512);
                    let gene_id = &rec[0];
                    let locus_tag = gene_id.split('_').next().unwrap_or(gene_id).to_string();

                    let locus_uri = format!("Locus/{}", clean_uri(&locus_tag));
                    let linkset_uri = format!(
                        "{}/AnnotationLinkSet/GeneAbundance_{}",
                        locus_uri, abundance_type_shared
                    );
                    let gene_uri = format!("{}/Gene/{}", locus_uri, clean_uri(gene_id));

                    use std::fmt::Write;
                    let _ = write!(
                        local_ttl,
                        "<{}> a gbol:Gene ;\n    rdfs:label \"{}\" ;\n    gbol:locus \"{}\" ;\n    gbol:hasAnnotation <{}> .\n",
                        gene_uri,
                        escape_ttl(gene_id),
                        escape_ttl(&locus_tag),
                        linkset_uri
                    );
                    let _ = write!(local_ttl, "<{}> gbol:annotations <{}> .\n", linkset_uri, gene_uri);

                    for i in 1..rec.len() {
                        if i - 1 >= samples_shared.len() { continue; }
                        if let Ok(value) = rec[i].parse::<f64>() {
                            if value > 0.0 {
                                let sample_col = &samples_shared[i - 1];
                                let sample_uri = format!("Sample/{}", clean_uri(sample_col));
                                let meas_uri =
                                    format!("{}/Measurement/{}", gene_uri, clean_uri(sample_col));

                                let _ = write!(local_ttl, "<{}> a sio:SIO_000015 ;\n    rdfs:label \"{} {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:double ;\n    sio:SIO_000221 \"{}\" ;\n    gbol:sample <{}> ;\n    sio:SIO_000216 <{}> .\n",
                                               meas_uri, escape_ttl(sample_col), abundance_type_shared, value, unit_label_shared, sample_uri, gene_uri);
                            }
                        }
                    }
                    (locus_tag, local_ttl)
                }).collect();

                let mut chunk_data = String::with_capacity(results.len() * 512);
                let mut chunk_loci = Vec::with_capacity(results.len());
                for (locus, ttl) in results {
                    chunk_loci.push(locus);
                    chunk_data.push_str(&ttl);
                }

                let final_bytes = if is_gzipped {
                    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                    encoder.write_all(chunk_data.as_bytes()).unwrap();
                    encoder.finish().unwrap()
                } else {
                    chunk_data.into_bytes()
                };

                let _ = ttl_tx.send((chunk_loci, final_bytes));
            }
        }));
    }

    let output_path_str = output_path.to_string();
    let abundance_type_str = abundance_type.to_string();
    let writer_handle = std::thread::spawn(move || -> std::io::Result<usize> {
        let file = File::create(&output_path_str)?;
        let mut out = BufWriter::with_capacity(1024 * 1024, file);
        
        // Write header
        if is_gzipped {
             let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
             write_ttl_header(&mut encoder)?;
             out.write_all(&encoder.finish()?)?;
        } else {
             write_ttl_header(&mut out)?;
        }

        let mut seen_loci = HashSet::new();
        let mut count = 0;
        while let Ok((loci, chunk_bytes)) = ttl_rx.recv() {
            let mut metadata_ttl = String::new();
            for locus in loci {
                if seen_loci.insert(locus.clone()) {
                    let locus_uri = format!("Locus/{}", clean_uri(&locus));
                    let linkset_uri = format!(
                        "{}/AnnotationLinkSet/GeneAbundance_{}",
                        locus_uri, abundance_type_str
                    );
                    use std::fmt::Write;
                    let _ = write!(metadata_ttl, "<{}> a gbol:AnnotationLinkSet ;\n    rdfs:label \"Gene Abundance ({}) for locus {}\" ;\n    gbol:annotations <{}> .\n<{}> gbol:annotations <{}> .\n\n",
                                          linkset_uri, abundance_type_str, escape_ttl(&locus), locus_uri, locus_uri, linkset_uri);
                }
                count += 1;
            }
            if !metadata_ttl.is_empty() {
                if is_gzipped {
                    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                    encoder.write_all(metadata_ttl.as_bytes())?;
                    out.write_all(&encoder.finish()?)?;
                } else {
                    out.write_all(metadata_ttl.as_bytes())?;
                }
            }
            out.write_all(&chunk_bytes)?;
        }
        out.flush()?;
        Ok(count)
    });

    let mut leftover = Vec::new();
    let mut eof = false;
    let chunk_size = 8 * 1024 * 1024; // 8MB chunks for smoother flow
    while !eof {
        let mut buf = vec![0u8; chunk_size];
        let n = reader.read(&mut buf)?;
        if n == 0 {
            eof = true;
        }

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
            chunk_tx
                .send(to_process)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
        }
        leftover = next_leftover;
    }

    drop(chunk_tx);
    for h in worker_handles {
        let _ = h.join();
    }
    drop(ttl_tx);
    let total_count = writer_handle
        .join()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "Writer thread panicked"))??;

    if verbose {
        println!(
            "Finished {} genes in {:?}",
            total_count,
            start_time.elapsed()
        );
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// PARSER: GENOME ABUNDANCES
// -----------------------------------------------------------------------------

fn parse_genome_abundances(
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
    let (ttl_tx, ttl_rx): (Sender<(usize, Vec<u8>)>, Receiver<(usize, Vec<u8>)>) = bounded(64);

    let samples_shared = sample_cols.clone();
    let abundance_type_shared = abundance_type.to_string();
    let unit_label_shared = unit_label.to_string();

    // worker threads
    let mut worker_handles = Vec::new();
    let num_workers = rayon::current_num_threads().max(1);
    for _ in 0..num_workers {
        let chunk_rx = chunk_rx.clone();
        let ttl_tx = ttl_tx.clone();
        let samples_shared = samples_shared.clone();
        let abundance_type_shared = abundance_type_shared.clone();
        let unit_label_shared = unit_label_shared.clone();

        worker_handles.push(std::thread::spawn(move || {
            while let Ok(chunk) = chunk_rx.recv() {
                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .delimiter(b'\t')
                    .from_reader(&chunk[..]);

                let records: Vec<_> = rdr.records().filter_map(Result::ok).collect();
                let num_records = records.len();
                
                let results: Vec<String> = records.par_iter().map(|rec| {
                    let mut local_ttl = String::with_capacity(512);
                    let bin_id = &rec[0];
                    let genome_uri = format!("Genome/{}", clean_uri(bin_id));
                    let linkset_uri = format!(
                        "{}/AnnotationLinkSet/GenomeAbundance_{}",
                        genome_uri, abundance_type_shared
                    );

                    use std::fmt::Write;
                    let _ = write!(local_ttl, "<{}> a gbol:AnnotationLinkSet ;\n    rdfs:label \"Genome Abundance ({})\" .\n<{}> gbol:annotations <{}> .\n\n",
                                   linkset_uri, abundance_type_shared, genome_uri, linkset_uri);

                    for i in 1..rec.len() {
                        if i - 1 >= samples_shared.len() { continue; }
                        if let Ok(value) = rec[i].parse::<f64>() {
                            if value > 0.0 {
                                let sample_col = &samples_shared[i - 1];
                                let sample_uri =
                                    format!("Sample/{}", clean_uri(sample_col));
                                let meas_uri = format!(
                                    "{}/GenomeAbundance/{}",
                                    genome_uri,
                                    clean_uri(sample_col)
                                );

                                let _ = write!(local_ttl, "<{}> a sio:SIO_000015 ;\n    rdfs:label \"{} in {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:double ;\n    sio:SIO_000221 \"{}\" ;\n    gbol:sample <{}> .\n<{}> gbol:hasAnnotation <{}> .\n\n",
                                               meas_uri, escape_ttl(bin_id), escape_ttl(sample_col), value, unit_label_shared, sample_uri, linkset_uri, meas_uri);
                            }
                        }
                    }
                    local_ttl
                }).collect();

                let mut chunk_data = String::with_capacity(results.len() * 512);
                for ttl in results {
                    chunk_data.push_str(&ttl);
                }

                let final_bytes = if is_gzipped {
                    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                    encoder.write_all(chunk_data.as_bytes()).unwrap();
                    encoder.finish().unwrap()
                } else {
                    chunk_data.into_bytes()
                };

                let _ = ttl_tx.send((num_records, final_bytes));
            }
        }));
    }

    let output_path_str = output_path.to_string();
    let writer_handle = std::thread::spawn(move || -> std::io::Result<usize> {
        let file = File::create(&output_path_str)?;
        let mut out = BufWriter::with_capacity(1024 * 1024, file);
        
        // Write header
        if is_gzipped {
             let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
             write_ttl_header(&mut encoder)?;
             out.write_all(&encoder.finish()?)?;
        } else {
             write_ttl_header(&mut out)?;
        }

        let mut count = 0;
        while let Ok((num_records, chunk_bytes)) = ttl_rx.recv() {
            out.write_all(&chunk_bytes)?;
            count += num_records;
        }
        out.flush()?;
        Ok(count)
    });

    let mut leftover = Vec::new();
    let mut eof = false;
    let chunk_size = 8 * 1024 * 1024; // 8MB chunks for smoother flow
    while !eof {
        let mut buf = vec![0u8; chunk_size];
        let n = reader.read(&mut buf)?;
        if n == 0 {
            eof = true;
        }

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
            chunk_tx
                .send(to_process)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
        }
        leftover = next_leftover;
    }

    drop(chunk_tx);
    for h in worker_handles {
        let _ = h.join();
    }
    drop(ttl_tx);
    let total_count = writer_handle
        .join()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "Writer thread panicked"))??;

    if verbose {
        println!(
            "Finished {} genomes in {:?}",
            total_count,
            start_time.elapsed()
        );
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// PARSER: MAPPING RATES
// -----------------------------------------------------------------------------

struct MappingStats {
    rate: Option<f64>,
    reads: Option<u64>,
}

fn parse_mapping_rates(
    maprate_path: &str,
    mapstats_path: &str,
    output_path: &str,
    verbose: bool,
) -> std::io::Result<()> {
    if verbose {
        println!("Parsing mapping rates from: {}", maprate_path);
    }
    let mut stats_map: HashMap<String, MappingStats> = HashMap::new();

    if Path::new(maprate_path).exists() {
        for line in open_reader(maprate_path)?.lines().flatten() {
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() >= 2 {
                let sample_id = parts[0].trim().to_string();
                if let Ok(rate) = parts[1].trim().parse::<f64>() {
                    stats_map.insert(
                        sample_id,
                        MappingStats {
                            rate: Some(rate),
                            reads: None,
                        },
                    );
                }
            }
        }
    }

    if Path::new(mapstats_path).exists() {
        for line in open_reader(mapstats_path)?.lines().flatten() {
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() >= 2 {
                let sample_id = parts[0].trim().to_string();
                let count_str = parts[1].split('(').next().unwrap_or("").trim();
                if let Ok(reads) = count_str.parse::<u64>() {
                    let entry = stats_map.entry(sample_id).or_insert(MappingStats {
                        rate: None,
                        reads: None,
                    });
                    entry.reads = Some(reads);
                }
            }
        }
    }

    let mut out = open_writer(output_path)?;
    write_ttl_header(&mut out)?;

    let assay_uri = "Assay/MetagenomicReadMapping".to_string();
    out.write_all(format!("<{}> a isa:Assay ;\n    rdfs:label \"Metagenomic Read Mapping\" ;\n    dc:description \"Read mapping of metagenomic sequences against MAG catalogue (p97 identity)\" ;\n    isa:hasAssayType <http://purl.obolibrary.org/obo/OBI_0000070> ;\n    isa:technologyType \"DNA sequencing\" ;\n    isa:measurementType \"metagenome read mapping\" .\n\n", assay_uri).as_bytes())?;

    for (short_id, stats) in stats_map.iter() {
        let parts: Vec<&str> = short_id.split('_').collect();
        let full_sample_id = if parts.len() == 2 {
            format!("metaG.{}.{}", parts[0], parts[1])
        } else {
            format!("metaG.{}", short_id)
        };

        let sample_uri = format!("Sample/{}", clean_uri(&full_sample_id));
        out.write_all(format!("<{}> a gbol:Sample ;\n    rdfs:label \"{}\" ;\n    dc:identifier \"{}\" ;\n    isa:performedBy <{}> .\n\n",
                              sample_uri, escape_ttl(&full_sample_id), escape_ttl(&full_sample_id), assay_uri).as_bytes())?;

        if let Some(rate) = stats.rate {
            let rate_uri = format!("{}/Measurement/MappingRate", sample_uri);
            out.write_all(format!("<{}> a sio:SIO_000015 , obi:0000070 ;\n    rdfs:label \"Mapping rate for {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:double ;\n    sio:SIO_000221 \"percent\" ;\n    dc:description \"Proportion of reads mapped to MAG catalogue at 97% identity\" ;\n    sio:SIO_000216 <{}> .\n\n",
                                  rate_uri, escape_ttl(&full_sample_id), rate, sample_uri).as_bytes())?;
        }

        if let Some(reads) = stats.reads {
            let count_uri = format!("{}/Measurement/MappedReads", sample_uri);
            out.write_all(format!("<{}> a sio:SIO_000015 ;\n    rdfs:label \"Mapped reads for {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:integer ;\n    sio:SIO_000221 \"reads\" ;\n    sio:SIO_000216 <{}> .\n\n",
                                  count_uri, escape_ttl(&full_sample_id), reads, sample_uri).as_bytes())?;
        }
    }

    if verbose {
        println!(
            "Mapping rates: {} samples -> {}",
            stats_map.len(),
            output_path
        );
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// RUN ALL PIPELINE
// -----------------------------------------------------------------------------

fn process_all(data_dir: &str, output_dir: &str, ram_gb: f64, verbose: bool) -> std::io::Result<()> {
    std::fs::create_dir_all(output_dir)?;

    let mut rm_dir: Option<PathBuf> = None;
    for entry in WalkDir::new(data_dir).into_iter().filter_map(|e| e.ok()) {
        if entry.file_type().is_dir() && entry.file_name() == "read_mapping" {
            rm_dir = Some(entry.path().to_path_buf());
            break;
        }
    }

    let rm_dir = match rm_dir {
        Some(d) => d,
        None => {
            if verbose {
                println!("Warning: No read_mapping directory found in {}", data_dir);
            }
            return Ok(());
        }
    };

    let find_p = |filename: &str| {
        let path = rm_dir.join(filename);
        if path.exists() {
            Some(path.to_string_lossy().to_string())
        } else {
            let gz_path = rm_dir.join(format!("{}.gz", filename));
            if gz_path.exists() {
                Some(gz_path.to_string_lossy().to_string())
            } else {
                None
            }
        }
    };
    let o = |filename: &str| {
        Path::new(output_dir)
            .join(filename)
            .to_string_lossy()
            .to_string()
    };

    if let Some(path) = find_p("gene_abundances.p97.MG.tsv") {
        parse_gene_abundances(&path, &o("gene_abundances_MG.ttl.gz"), "MG", ram_gb, verbose)?;
    }
    if let Some(path) = find_p("gene_abundances.p97.TPM.tsv") {
        parse_gene_abundances(&path, &o("gene_abundances_TPM.ttl.gz"), "TPM", ram_gb, verbose)?;
    }
    if let Some(path) = find_p("genome_abundances.p97.abund.prop.tsv") {
        parse_genome_abundances(&path, &o("genome_abundances_abund.ttl.gz"), "abund", ram_gb, verbose)?;
    }
    if let Some(path) = find_p("genome_abundances.p97.relabund.prop.tsv") {
        parse_genome_abundances(
            &path,
            &o("genome_abundances_relabund.ttl.gz"),
            "relabund",
            ram_gb,
            verbose,
        )?;
    }

    let maprate = find_p("mapping.p97.maprate.txt");
    let mapstats = find_p("mapping.p97.mapstats.txt");
    if let (Some(r), Some(s)) = (maprate, mapstats) {
        parse_mapping_rates(&r, &s, &o("mapping_rates.ttl.gz"), verbose)?;
    }

    if verbose {
        println!("All processing complete.");
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// MAIN ENTRY
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RdfFormat {
    Turtle,
    RdfXml,
    NTriples,
    NQuads,
    N3,
    JsonLd,
}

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


fn convert_rdf(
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

fn convert_single_file(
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

            let graph_node = graph_uri.as_ref().map(|u| OwnedSubject::NamedNode(u.clone()));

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

fn process_to_turtle_sorted(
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
    if matches!(from_format, RdfFormat::NTriples) {
        // For NTriples -> Turtle conversion, only use prefixes from comments
        // Don't discover new prefixes to maintain round-trip fidelity
    } else {
        discover_prefixes_from_triples(&triples, &mut prefixes);
    }

    write_ttl_header_with_prefixes(&mut writer, &prefixes)?;

    // Group triples by subject for parallel processing
    let mut subject_groups: HashMap<String, Vec<(String, OwnedTerm)>> = HashMap::new();

    for triple in &triples {
        let subj_key = format_owned_subject_with_prefixes(&triple.subject, &prefixes, Some(BASE_URI));
        let pred_str = if triple.predicate == "http://www.w3.org/1999/02/22-rdf-syntax-ns#type" {
            "a".to_string()
        } else {
            format_iri_with_prefixes(&triple.predicate, &prefixes, Some(BASE_URI))
        };
        let obj_term = triple.object.clone();
        subject_groups
            .entry(subj_key)
            .or_default()
            .push((pred_str, obj_term));
    }

    // Convert to vector for parallel processing while preserving order
    let seen_order: Vec<String> = subject_groups.keys().cloned().collect();

    // Process subjects in parallel chunks for better CPU utilization and smoother flow
    let chunk_size = 500; // Smaller chunks to avoid long CPU spikes

    if !seen_order.is_empty() {
        let formatted_chunks: Vec<String> = seen_order
            .par_chunks(chunk_size)
            .map(|chunk| {
                let mut buf = String::new();
                for (idx, subj) in chunk.iter().enumerate() {
                    if idx > 0 {
                        buf.push('\n');
                    }

                    let pairs = subject_groups.get(subj).unwrap();

                    let mut grouped: Vec<(String, Vec<OwnedTerm>)> = Vec::new();
                    for (pred, obj) in pairs {
                        if let Some(last) = grouped.last_mut() {
                            if last.0 == *pred {
                                last.1.push(obj.clone());
                                continue;
                            }
                        }
                        grouped.push((pred.clone(), vec![obj.clone()]));
                    }

                    buf.push_str(subj);
                    for (pred_idx, (pred, objs)) in grouped.iter().enumerate() {
                        if pred_idx == 0 {
                            buf.push(' ');
                            buf.push_str(pred);
                        } else {
                            buf.push_str(" ;\n    ");
                            buf.push_str(pred);
                        }
                        for (obj_idx, obj) in objs.iter().enumerate() {
                            let obj_str = format_term_turtle(obj, &prefixes, Some(BASE_URI));
                            if obj_idx == 0 {
                                buf.push(' ');
                                buf.push_str(&obj_str);
                            } else {
                                buf.push_str(",\n        ");
                                buf.push_str(&obj_str);
                            }
                        }
                    }
                    buf.push_str(" .\n");
                }
                buf
            })
            .collect();

        for (idx, chunk_str) in formatted_chunks.iter().enumerate() {
            if idx > 0 {
                writer.write_all(b"\n")?;
            }
            writer.write_all(chunk_str.as_bytes())?;
        }
    }

    writer.flush()?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    // Configure global thread pool
    let threads = if cli.threads > 0 { cli.threads } else { num_cpus::get() };
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build_global()
        .ok(); // Ignore error if already initialized

    if cli.verbose && cli.threads > 0 {
        println!("Rayon thread pool initialized with {} cores.", threads);
    }

    match &cli.command {
        Commands::GeneAbundances {
            input,
            output,
            abundance_type,
        } => {
            parse_gene_abundances(input, output, abundance_type, cli.ram_gb, cli.verbose)?;
        }
        Commands::GenomeAbundances {
            input,
            output,
            abundance_type,
        } => {
            parse_genome_abundances(input, output, abundance_type, cli.ram_gb, cli.verbose)?;
        }
        Commands::MappingRates {
            maprate,
            mapstats,
            output,
        } => {
            parse_mapping_rates(maprate, mapstats, output, cli.verbose)?;
        }
        Commands::All {
            data_dir,
            output_dir,
        } => {
            process_all(data_dir, output_dir, cli.ram_gb, cli.verbose)?;
        }
        Commands::Convert {
            input,
            output,
            from,
            to,
            graph,
        } => {
            convert_rdf(input, output, from.clone(), to.clone(), graph.clone(), cli.verbose)?;
        }
    }

    Ok(())
}
