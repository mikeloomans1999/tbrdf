use clap::{Parser, Subcommand};
use crossbeam_channel::{bounded, Receiver, Sender};
use ahash::{AHashMap as HashMap, AHashSet as HashSet};
use flate2::write::GzEncoder;
use flate2::Compression;
use flate2::read::GzDecoder;
use mimalloc::MiMalloc;
use rayon::prelude::*;
use rio_api::formatter::TriplesFormatter;
use rio_api::model::Triple;
use rio_api::parser::{QuadsParser, TriplesParser};
use rio_turtle::{NQuadsParser, NTriplesParser, TurtleParser};
use rio_xml::{RdfXmlFormatter, RdfXmlParser};
use serde::{Deserialize, Serialize};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use walkdir::WalkDir;

mod shapes;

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
#[command(name = "tbrdf", version)]
#[command(about = "High-performance Read Mapping to RDF/TTL Converter", long_about = None)]
struct Cli {
    /// Maximum RAM to use in Gigabytes (approximate); extract-shapes keeps to it and sorts value
    /// records that do not fit into runs on disk
    #[arg(long, global = true, default_value_t = 4.0)]
    ram_gb: f64,

    /// Number of CPU cores/threads to use (default: 2)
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
    /// Generic TSV/CSV to RDF mapper using a configuration file
    Map {
        #[arg(short, long)]
        input: String,
        #[arg(short, long)]
        output: String,
        #[arg(short, long)]
        config: String,
    },
    /// Generate a starter mapping configuration from a TSV file
    GenerateConfig {
        #[arg(short, long)]
        input: String,
        #[arg(short, long, default_value = "mapping.json")]
        output: String,
        /// Use a predefined template (gene-abundances, genome-abundances)
        #[arg(short, long)]
        template: Option<String>,
    },
    /// Extract SHACL shapes and a ShEx schema from RDF N-Triples or N-Quads files
    ExtractShapes {
        /// Input N-Triples or N-Quads file(s), plain or gzipped; a graph label is dropped
        #[arg(short, long, num_args = 1.., required = true)]
        input: Vec<String>,
        /// Directory for the output files
        #[arg(short, long, default_value = ".")]
        output_dir: String,
        /// Base name of the output files (default: the name of the first input file)
        #[arg(long)]
        name: Option<String>,
        /// Output format: shacl, shex or both
        #[arg(long, default_value = "both")]
        format: String,
        /// Also write pruned shapes that keep value types with a confidence above CONFIDENCE:SUPPORT
        #[arg(long, value_parser = parse_prune)]
        prune: Option<(f64, u64)>,
        /// Where to emit sh:maxCount 1, a `?` in ShEx: all = where every node of the class has at most
        /// one value, any = where one node of the class has at most one value (QSE's rule)
        #[arg(long, default_value = "all")]
        max_count_rule: String,
        /// Predicate that gives a node its class
        #[arg(long, default_value = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type")]
        type_predicate: String,
        /// Namespace of the shape IRIs
        #[arg(long, default_value = "http://shaclshapes.org/")]
        shape_namespace: String,
        /// Where the value records go when they exceed the RAM budget (--ram-gb): sorted runs that
        /// are merged at the end and removed (default: the output directory)
        #[arg(long)]
        scratch_dir: Option<String>,
    },
}

/// Parses --prune CONFIDENCE:SUPPORT
fn parse_prune(value: &str) -> Result<(f64, u64), String> {
    let (confidence, support) = value
        .split_once(':')
        .ok_or_else(|| format!("expected CONFIDENCE:SUPPORT, for example 0.1:100, not {value}"))?;
    let confidence = confidence
        .parse::<f64>()
        .map_err(|_| format!("bad confidence in {value}"))?;
    let support = support
        .parse::<u64>()
        .map_err(|_| format!("bad support in {value}"))?;
    Ok((confidence, support))
}

// -----------------------------------------------------------------------------
// MAPPING CONFIGURATION
// -----------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Clone)]
struct MappingConfig {
    pub name: String,
    pub base_uri: Option<String>,
    pub prefixes: HashMap<String, String>,
    pub subject: SubjectConfig,
    pub matrix: Option<MatrixConfig>,
    pub static_triples: Option<Vec<StaticTriple>>,
}

#[derive(Serialize, Deserialize, Clone)]
struct SubjectConfig {
    pub uri_template: String,
    pub types: Vec<String>,
    pub label_template: Option<String>,
    pub properties: Vec<PropertyMapping>,
}

#[derive(Serialize, Deserialize, Clone)]
struct PropertyMapping {
    pub predicate: String,
    pub value_template: String,
    pub is_uri: bool,
    pub datatype: Option<String>,
}

#[derive(Serialize, Deserialize, Clone)]
struct MatrixConfig {
    pub sample_cols_start: usize,
    pub sample_uri_prefix: String,
    pub measurement_type: String,
    pub measurement_uri_template: String, // e.g., "{subject_uri}/Measurement/{sample_id}"
    pub value_predicate: String,
    pub unit_predicate: Option<String>,
    pub unit_value: Option<String>,
    pub linkset: Option<LinkSetConfig>,
}

#[derive(Serialize, Deserialize, Clone)]
struct LinkSetConfig {
    pub type_uri: String,
    pub uri_template: String, // e.g., "{subject_uri}/LinkSet"
    pub property_to_subject: String, // e.g., "gbol:annotations"
}

#[derive(Serialize, Deserialize, Clone)]
struct StaticTriple {
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub is_uri: bool,
}

#[derive(Clone)]
enum TemplatePart {
    Static(String),
    Col(usize),
    SubjectUri,
    SampleId,
}

fn parse_template(template: &str) -> Vec<TemplatePart> {
    let mut parts = Vec::new();
    let mut start = 0;
    while let Some(open_rel) = template[start..].find('{') {
        let open = start + open_rel;
        if open > start {
            parts.push(TemplatePart::Static(template[start..open].to_string()));
        }
        if let Some(close_rel) = template[open..].find('}') {
            let close = open + close_rel;
            let placeholder = &template[open + 1..close];
            match placeholder {
                "subject_uri" => parts.push(TemplatePart::SubjectUri),
                "sample_id" => parts.push(TemplatePart::SampleId),
                _ if placeholder.starts_with("col") => {
                    if let Ok(idx) = placeholder[3..].parse::<usize>() {
                        parts.push(TemplatePart::Col(idx));
                    } else {
                        parts.push(TemplatePart::Static(template[open..close + 1].to_string()));
                    }
                }
                _ => parts.push(TemplatePart::Static(template[open..close + 1].to_string())),
            }
            start = close + 1;
        } else {
            parts.push(TemplatePart::Static("{".to_string()));
            start = open + 1;
        }
    }
    if start < template.len() {
        parts.push(TemplatePart::Static(template[start..].to_string()));
    }
    parts
}

fn resolve_template_fast(
    parts: &[TemplatePart],
    record: &csv::StringRecord,
    subject_uri: Option<&str>,
    sample_id: Option<&str>,
    is_uri: bool,
    buf: &mut String,
) {
    for part in parts {
        match part {
            TemplatePart::Static(s) => buf.push_str(s),
            TemplatePart::Col(idx) => {
                if let Some(val) = record.get(*idx) {
                    if is_uri {
                        clean_uri_to_buf(val, buf);
                    } else {
                        buf.push_str(val);
                    }
                }
            }
            TemplatePart::SubjectUri => {
                if let Some(s) = subject_uri {
                    buf.push_str(s);
                }
            }
            TemplatePart::SampleId => {
                if let Some(s) = sample_id {
                    if is_uri {
                        clean_uri_to_buf(s, buf);
                    } else {
                        buf.push_str(s);
                    }
                }
            }
        }
    }
}

// -----------------------------------------------------------------------------
// GENERIC MAPPER
// -----------------------------------------------------------------------------

fn parse_matrix_generic(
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

fn generate_config(input_path: &str, output_path: &str, template: Option<String>) -> std::io::Result<()> {
    let mut prefixes = HashMap::new();
    for (p, u) in DEFAULT_PREFIXES {
        prefixes.insert(p.to_string(), u.to_string());
    }

    let config = if let Some(t) = template {
        match t.as_str() {
            "gene-abundances" => MappingConfig {
                name: "Gene Abundances".to_string(),
                base_uri: Some(BASE_URI.to_string()),
                prefixes,
                subject: SubjectConfig {
                    uri_template: "Locus/{col0}/Gene/{col0}".to_string(),
                    types: vec!["gbol:Gene".to_string()],
                    label_template: Some("{col0}".to_string()),
                    properties: vec![
                        PropertyMapping {
                            predicate: "gbol:locus".to_string(),
                            value_template: "{col0}".to_string(),
                            is_uri: false,
                            datatype: None,
                        }
                    ],
                },
                matrix: Some(MatrixConfig {
                    sample_cols_start: 1,
                    sample_uri_prefix: "Sample/".to_string(),
                    measurement_type: "sio:SIO_000015".to_string(),
                    measurement_uri_template: "Locus/{col0}/Gene/{col0}/Measurement/{sample_id}".to_string(),
                    value_predicate: "sio:SIO_000300".to_string(),
                    unit_predicate: Some("sio:SIO_000221".to_string()),
                    unit_value: Some("counts".to_string()),
                    linkset: Some(LinkSetConfig {
                        type_uri: "gbol:AnnotationLinkSet".to_string(),
                        uri_template: "Locus/{col0}/AnnotationLinkSet/GeneAbundance".to_string(),
                        property_to_subject: "gbol:hasAnnotation".to_string(),
                    }),
                }),
                static_triples: None,
            },
            "genome-abundances" => MappingConfig {
                name: "Genome Abundances".to_string(),
                base_uri: Some(BASE_URI.to_string()),
                prefixes,
                subject: SubjectConfig {
                    uri_template: "Genome/{col0}".to_string(),
                    types: vec!["gbol:Genome".to_string()],
                    label_template: Some("Genome {col0}".to_string()),
                    properties: vec![],
                },
                matrix: Some(MatrixConfig {
                    sample_cols_start: 1,
                    sample_uri_prefix: "Sample/".to_string(),
                    measurement_type: "sio:SIO_000015".to_string(),
                    measurement_uri_template: "Genome/{col0}/GenomeAbundance/{sample_id}".to_string(),
                    value_predicate: "sio:SIO_000300".to_string(),
                    unit_predicate: Some("sio:SIO_000221".to_string()),
                    unit_value: Some("abund".to_string()),
                    linkset: Some(LinkSetConfig {
                        type_uri: "gbol:AnnotationLinkSet".to_string(),
                        uri_template: "Genome/{col0}/AnnotationLinkSet/GenomeAbundance".to_string(),
                        property_to_subject: "gbol:annotations".to_string(),
                    }),
                }),
                static_triples: None,
            },
            _ => {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("Unknown template: {}", t)));
            }
        }
    } else {
        // Generic template based on input inspection
        let mut reader = open_reader(input_path)?;
        let mut header = String::new();
        reader.read_line(&mut header)?;
        let cols: Vec<&str> = header.trim().split('\t').collect();
        
        MappingConfig {
            name: "Generic Mapper".to_string(),
            base_uri: Some(BASE_URI.to_string()),
            prefixes,
            subject: SubjectConfig {
                uri_template: "Item/{col0}".to_string(),
                types: vec!["gbol:Feature".to_string()],
                label_template: Some("{col0}".to_string()),
                properties: vec![],
            },
            matrix: if cols.len() > 1 {
                Some(MatrixConfig {
                    sample_cols_start: 1,
                    sample_uri_prefix: "Sample/".to_string(),
                    measurement_type: "sio:SIO_000015".to_string(),
                    measurement_uri_template: "Item/{col0}/Measurement/{sample_id}".to_string(),
                    value_predicate: "sio:SIO_000300".to_string(),
                    unit_predicate: Some("sio:SIO_000221".to_string()),
                    unit_value: Some("value".to_string()),
                    linkset: None,
                })
            } else {
                None
            },
            static_triples: None,
        }
    };

    let file = File::create(output_path)?;
    serde_json::to_writer_pretty(file, &config)?;
    println!("Configuration generated: {}", output_path);
    Ok(())
}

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

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum OwnedSubject {
    NamedNode(Arc<str>),
    BlankNode(Arc<str>),
    Triple(Box<OwnedTriple>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum OwnedTerm {
    NamedNode(Arc<str>),
    BlankNode(Arc<str>),
    Literal {
        value: Arc<str>,
        lang: Option<Arc<str>>,
        datatype: Option<Arc<str>>,
    },
    Triple(Box<OwnedTriple>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct OwnedTriple {
    subject: OwnedSubject,
    predicate: Arc<str>,
    object: OwnedTerm,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct OwnedQuad {
    subject: OwnedSubject,
    predicate: Arc<str>,
    object: OwnedTerm,
    graph_name: Option<OwnedSubject>,
}

fn to_owned_triple(t: &rio_api::model::Triple) -> OwnedTriple {
    OwnedTriple {
        subject: to_owned_subject(&t.subject),
        predicate: Arc::from(t.predicate.iri),
        object: to_owned_term(&t.object),
    }
}

fn to_owned_quad(q: &rio_api::model::Quad) -> OwnedQuad {
    OwnedQuad {
        subject: to_owned_subject(&q.subject),
        predicate: Arc::from(q.predicate.iri),
        object: to_owned_term(&q.object),
        graph_name: q.graph_name.as_ref().map(|g| match g {
            rio_api::model::GraphName::NamedNode(nn) => OwnedSubject::NamedNode(Arc::from(nn.iri)),
            rio_api::model::GraphName::BlankNode(bn) => OwnedSubject::BlankNode(Arc::from(bn.id)),
        }),
    }
}

fn to_owned_subject(s: &rio_api::model::Subject) -> OwnedSubject {
    use rio_api::model::Subject;
    match s {
        Subject::NamedNode(nn) => OwnedSubject::NamedNode(Arc::from(nn.iri)),
        Subject::BlankNode(bn) => OwnedSubject::BlankNode(Arc::from(bn.id)),
        Subject::Triple(t) => OwnedSubject::Triple(Box::new(to_owned_triple(t))),
    }
}

fn to_owned_term(t: &rio_api::model::Term) -> OwnedTerm {
    use rio_api::model::Term;
    match t {
        Term::NamedNode(nn) => OwnedTerm::NamedNode(Arc::from(nn.iri)),
        Term::BlankNode(bn) => OwnedTerm::BlankNode(Arc::from(bn.id)),
        Term::Literal(lit) => {
            use rio_api::model::Literal;
            match lit {
                Literal::Simple { value } => OwnedTerm::Literal {
                    value: Arc::from(*value),
                    lang: None,
                    datatype: None,
                },
                Literal::LanguageTaggedString { value, language } => OwnedTerm::Literal {
                    value: Arc::from(*value),
                    lang: Some(Arc::from(*language)),
                    datatype: None,
                },
                Literal::Typed { value, datatype } => OwnedTerm::Literal {
                    value: Arc::from(*value),
                    lang: None,
                    datatype: Some(Arc::from(datatype.iri)),
                },
            }
        }
        Term::Triple(t) => OwnedTerm::Triple(Box::new(to_owned_triple(t))),
    }
}

fn format_owned_subject_to_buf(
    subj: &OwnedSubject,
    pm: &PrefixMap,
    buf: &mut String,
) {
    match subj {
        OwnedSubject::NamedNode(iri) => pm.format_iri_to_buf(iri, buf),
        OwnedSubject::BlankNode(id) => {
            buf.push_str("_:");
            buf.push_str(id);
        }
        OwnedSubject::Triple(t) => {
            buf.push_str("<< ");
            format_owned_subject_to_buf(&t.subject, pm, buf);
            buf.push(' ');
            pm.format_iri_to_buf(&t.predicate, buf);
            buf.push(' ');
            format_term_turtle_to_buf(&t.object, pm, buf);
            buf.push_str(" >>");
        }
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

struct PrefixMap<'a> {
    sorted: Vec<(&'a str, &'a str)>,
    map: HashMap<&'a str, &'a str>,
    base_uri: Option<&'a str>,
}

impl<'a> PrefixMap<'a> {
    fn new(map: &'a HashMap<String, String>, base_uri: Option<&'a str>) -> Self {
        let mut sorted: Vec<(&str, &str)> = map
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let mut p_map = HashMap::with_capacity(sorted.len());
        for (k, v) in &sorted {
            p_map.insert(*v, *k);
        }
        sorted.sort_by(|a, b| {
            let len_a = a.1.len();
            let len_b = b.1.len();
            if len_a != len_b {
                len_b.cmp(&len_a)
            } else {
                a.0.cmp(b.0)
            }
        });
        Self { sorted, map: p_map, base_uri }
    }

    fn format_iri_to_buf(&self, iri: &str, buf: &mut String) {
        if let Some(base) = self.base_uri {
            if iri.starts_with(base) {
                buf.push('<');
                buf.push_str(&iri[base.len()..]);
                buf.push('>');
                return;
            }
        }
        
        // Fast path for exact namespace match
        if let Some(pos) = iri.rfind('#').or_else(|| iri.rfind('/')) {
            let ns = &iri[..pos + 1];
            if let Some(prefix) = self.map.get(ns) {
                let local = &iri[pos + 1..];
                if !local.is_empty() && local.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
                    buf.push_str(prefix);
                    buf.push(':');
                    buf.push_str(local);
                    return;
                }
            }
        }

        for (prefix, prefix_iri) in &self.sorted {
            if iri.starts_with(*prefix_iri) {
                let local = &iri[prefix_iri.len()..];
                if !local.is_empty()
                    && local.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                {
                    buf.push_str(prefix);
                    buf.push(':');
                    buf.push_str(local);
                    return;
                }
            }
        }
        buf.push('<');
        buf.push_str(iri);
        buf.push('>');
    }
}


fn escape_ttl_to_buf(value: &str, buf: &mut String) {
    let mut last = 0;
    for (i, c) in value.char_indices() {
        let escaped = match c {
            '\\' => Some("\\\\"),
            '"' => Some("\\\""),
            '\n' => Some("\\n"),
            '\r' => Some("\\r"),
            '\t' => Some("\\t"),
            _ => None,
        };
        if let Some(s) = escaped {
            buf.push_str(&value[last..i]);
            buf.push_str(s);
            last = i + c.len_utf8();
        }
    }
    buf.push_str(&value[last..]);
}

fn escape_ttl(value: &str) -> String {
    let mut buf = String::with_capacity(value.len());
    escape_ttl_to_buf(value, &mut buf);
    buf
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
    let sample_size = 10000;
    let step = (triples.len() / sample_size).max(1);
    
    for triple in triples.iter().step_by(step).take(sample_size) {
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
    if let Some(pos) = iri.rfind('#').or_else(|| iri.rfind('/')) {
        let ns = &iri[..pos + 1];
        if ns.len() > 10 { // Avoid too short namespaces
            *counts.entry(ns.to_string()).or_insert(0) += 1;
        }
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

fn format_term_turtle_to_buf(
    term: &OwnedTerm,
    pm: &PrefixMap,
    buf: &mut String,
) {
    match term {
        OwnedTerm::NamedNode(iri) => pm.format_iri_to_buf(iri, buf),
        OwnedTerm::BlankNode(id) => {
            buf.push_str("_:");
            buf.push_str(id);
        }
        OwnedTerm::Literal {
            value,
            lang,
            datatype,
        } => {
            if let Some(l) = lang {
                buf.push('"');
                escape_ttl_to_buf(value, buf);
                buf.push_str("\"@");
                buf.push_str(l);
            } else if let Some(dt) = datatype {
                if &**dt == "http://www.w3.org/2001/XMLSchema#integer" && value.parse::<i64>().is_ok()
                {
                    buf.push_str(value);
                    return;
                }
                if &**dt == "http://www.w3.org/2001/XMLSchema#boolean"
                    && (&**value == "true" || &**value == "false")
                {
                    buf.push_str(value);
                    return;
                }
                if &**dt == "http://www.w3.org/2001/XMLSchema#decimal"
                    && value.contains('.')
                    && fast_float::parse::<f64, _>(value.as_bytes()).is_ok()
                {
                    buf.push_str(value);
                    return;
                }
                if &**dt == "http://www.w3.org/2001/XMLSchema#double"
                    && (value.contains('E') || value.contains('e'))
                {
                    buf.push_str(value);
                    return;
                }
                buf.push('"');
                escape_ttl_to_buf(value, buf);
                buf.push_str("\"^^");
                pm.format_iri_to_buf(dt, buf);
            } else {
                buf.push('"');
                escape_ttl_to_buf(value, buf);
                buf.push('"');
            }
        }
        OwnedTerm::Triple(t) => {
            buf.push_str("<< ");
            format_owned_subject_to_buf(&t.subject, pm, buf);
            buf.push(' ');
            pm.format_iri_to_buf(&t.predicate, buf);
            buf.push(' ');
            format_term_turtle_to_buf(&t.object, pm, buf);
            buf.push_str(" >>");
        }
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
    let pm = PrefixMap::new(prefixes, base_uri);
    triples
        .par_chunks(5000)
        .map(|chunk| {
            let mut buf = String::with_capacity(chunk.len() * 150);
            for t in chunk {
                format_owned_subject_to_buf(&t.subject, &pm, &mut buf);
                buf.push(' ');
                pm.format_iri_to_buf(&t.predicate, &mut buf);
                buf.push(' ');
                format_term_turtle_to_buf(&t.object, &pm, &mut buf);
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
    let pm = PrefixMap::new(prefixes, base_uri);
    quads
        .par_chunks(5000)
        .map(|chunk| {
            let mut buf = String::with_capacity(chunk.len() * 180);
            for q in chunk {
                format_owned_subject_to_buf(&q.subject, &pm, &mut buf);
                buf.push(' ');
                pm.format_iri_to_buf(&q.predicate, &mut buf);
                buf.push(' ');
                format_term_turtle_to_buf(&q.object, &pm, &mut buf);
                buf.push(' ');
                if let Some(g) = &q.graph_name {
                    format_owned_subject_to_buf(g, &pm, &mut buf);
                    buf.push(' ');
                }
                buf.push_str(".\n");
            }
            buf
        })
        .collect::<Vec<String>>()
        .join("")
}

fn clean_uri_to_buf(value: &str, buf: &mut String) {
    for &b in value.as_bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'.' {
            buf.push(b as char);
        } else {
            buf.push('_');
        }
    }
}

fn clean_uri_bytes_to_buf(value: &[u8], buf: &mut Vec<u8>) {
    for &b in value {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'.' {
            buf.push(b);
        } else {
            buf.push(b'_');
        }
    }
}

fn escape_ttl_bytes_to_buf(value: &[u8], buf: &mut Vec<u8>) {
    for &b in value {
        match b {
            b'\\' => buf.extend_from_slice(b"\\\\"),
            b'"' => buf.extend_from_slice(b"\\\""),
            b'\n' => buf.extend_from_slice(b"\\n"),
            b'\r' => buf.extend_from_slice(b"\\r"),
            b'\t' => buf.extend_from_slice(b"\\t"),
            _ => buf.push(b),
        }
    }
}

fn clean_uri(value: &str) -> String {
    let mut res = String::with_capacity(value.len());
    clean_uri_to_buf(value, &mut res);
    res
}

fn open_reader(path: &str) -> std::io::Result<Box<dyn BufRead + Send>> {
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

fn open_writer(path: &str) -> std::io::Result<Box<dyn Write + Send>> {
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
                if let Ok(rate) = fast_float::parse::<f64, _>(parts[1].trim()) {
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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    // Configure global thread pool
    let threads = if cli.threads > 0 { cli.threads } else { 2 };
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
        Commands::Map {
            input,
            output,
            config,
        } => {
            let config_file = File::open(config)?;
            let config_data: MappingConfig = serde_json::from_reader(config_file)?;
            parse_matrix_generic(input, output, config_data, cli.verbose)?;
        }
        Commands::GenerateConfig {
            input,
            output,
            template,
        } => {
            generate_config(input, output, template.clone())?;
        }
        Commands::ExtractShapes {
            input,
            output_dir,
            name,
            format,
            prune,
            max_count_rule,
            type_predicate,
            shape_namespace,
            scratch_dir,
        } => {
            shapes::extract_shapes(&shapes::ExtractOptions {
                inputs: input.clone(),
                output_dir: output_dir.clone(),
                name: name.clone(),
                ram_gb: cli.ram_gb,
                scratch_dir: scratch_dir.clone(),
                format: format.clone(),
                prune: *prune,
                max_count_rule: max_count_rule.clone(),
                type_predicate: type_predicate.clone(),
                shape_namespace: shape_namespace.clone(),
                verbose: cli.verbose,
            })?;
        }
    }

    Ok(())
}
