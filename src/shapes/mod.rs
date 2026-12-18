// -----------------------------------------------------------------------------
// SHAPE EXTRACTION
// -----------------------------------------------------------------------------
// Port of the exact, file-based extraction of QSE (Rabbani, Lissandrini and Hose, "QSE: Quality
// Shapes Extraction", https://github.com/dkw-aau/qse, MIT licence). A node's classes come from the
// type predicate, and every <class, property, value type> gets a support (how many nodes of the
// class have such a value) and a confidence (support / nodes of the class). The result is written
// as SHACL, as ShEx, or both.
//
// QSE keeps a property map for every typed node and keys it by the node's full IRI, about 1.5 KB
// per node. Here a typed node is a hash-table slot keyed by a 128-bit hash of its term (no string
// is kept) plus one class id, and the second pass appends fixed 16-byte records that are sorted
// and counted in one scan. The records of one value end up next to each other, so a triple that
// occurs in several input files counts once, as in the graph that they form together.
//
// Every file is read twice, by several readers at once: the first pass collects the classes, the
// second the records. A run keeps within the RAM given with --ram-gb: records that do not fit
// beside the table of the nodes with a class are sorted into runs on disk and merged for the
// count, so that an input of any size takes the same memory, apart from that table.

use std::io::{self};
use std::path::Path;
use std::time::Instant;

mod terms;
mod count;
mod runs;
mod read;
mod model;
mod output;
#[cfg(test)]
mod tests;

use terms::*;
use count::*;
use runs::*;
use output::*;

const RDF_LANGSTRING: &[u8] = b"http://www.w3.org/1999/02/22-rdf-syntax-ns#langString";
const XSD_STRING: &[u8] = b"http://www.w3.org/2001/XMLSchema#string";
/// QSE's name for the type of a node without a class, and the same for a blank node
const UNDEFINED_TYPE: &[u8] = b"http://shaclshapes.org/object-type/undefined";
const BLANK_TYPE: &[u8] = b"http://shaclshapes.org/object-type/blankNode";
const SUPPORT: &str = "http://shaclshapes.org/support";
const CONFIDENCE: &str = "http://shaclshapes.org/confidence";

/// Prefixes of the output; a name is derived for every other namespace
const PREFIXES: &[(&str, &str)] = &[
    ("rdf", "http://www.w3.org/1999/02/22-rdf-syntax-ns#"),
    ("rdfs", "http://www.w3.org/2000/01/rdf-schema#"),
    ("xsd", "http://www.w3.org/2001/XMLSchema#"),
    ("sh", "http://www.w3.org/ns/shacl#"),
    ("gbol", "http://gbol.life/0.1/"),
    ("mp", "http://metapigs.wur.nl/ontology/"),
    ("fair", "http://fairbydesign.nl/ontology/"),
    ("jerm", "http://jermontology.org/ontology/JERMOntology#"),
    ("ppeo", "http://purl.org/ppeo/PPEO.owl#"),
    ("schema", "http://schema.org/"),
    ("sio", "http://semanticscience.org/resource/"),
    ("obo", "http://purl.obolibrary.org/obo/"),
    ("prov", "http://www.w3.org/ns/prov#"),
    ("isa", "http://purl.org/isaterms/"),
    ("dct", "http://purl.org/dc/terms/"),
    ("void", "http://rdfs.org/ns/void#"),
    ("foaf", "http://xmlns.com/foaf/0.1/"),
    ("bibo", "http://purl.org/ontology/bibo/"),
];

/// Bytes of input in a block
const CHUNK_BYTES: usize = 16 * 1024 * 1024;
/// Top bit of the value of a record on a literal, a blank node or a node without a class, which
/// is identified by a hash; the value on a node with a class is its node id, which is smaller
const HASHED: u64 = 1 << 63;
/// Bits at the end of a hashed value for the id of its datatype, or of the kind "without a class"
/// or "blank node"
const TYPE_BITS: u32 = 20;
const TYPE_MASK: u64 = (1 << TYPE_BITS) - 1;
/// The version of this crate, named in the output
const VERSION: &str = env!("CARGO_PKG_VERSION");
/// Bytes of a record in a run on disk
const RECORD_BYTES: usize = 16;
/// Bytes written to a run at a time, and the most that are read from one at a time
const RUN_BUFFER: usize = 4 << 20;
/// Bytes that the buffers of all the runs take together while they are merged
const MERGE_BYTES: usize = 64 << 20;
/// Records that stay in memory whatever --ram-gb says, for when the table of the nodes with a
/// class fills the RAM given on its own: 256 MiB worth, as very little makes for very many runs
const MIN_RECORD_BUDGET: usize = 1 << 24;
/// What the vector of the second pass holds at least once it has its size, within the budget:
/// 1 GiB worth
const MIN_VECTOR_RECORDS: usize = 1 << 26;
/// Runs merged at once while the records on disk are counted. More runs than that are merged in
/// rounds, as a process may have a limit on the files it has open
const MAX_OPEN_RUNS: usize = 256;

// ----- // OPTIONS // -----

pub struct ExtractOptions {
    /// N-Triples or N-Quads files, plain or gzipped; a graph label is dropped, and every file is
    /// read twice
    pub inputs: Vec<String>,
    pub output_dir: String,
    /// GiB of RAM for the whole run; value records that do not fit beside the table of the nodes
    /// with a class go into runs on disk
    pub ram_gb: f64,
    /// Where the runs go; the output directory when None
    pub scratch_dir: Option<String>,
    /// Base name of the output files; the name of the first input file by default
    pub name: Option<String>,
    /// shacl, shex or both
    pub format: String,
    /// Also write pruned shapes that keep value types with a confidence and a support above these
    pub prune: Option<(f64, u64)>,
    /// all or any, see MaxCountRule
    pub max_count_rule: String,
    /// Predicate that gives a node its class
    pub type_predicate: String,
    /// Namespace of the shape IRIs
    pub shape_namespace: String,
    pub verbose: bool,
}

#[derive(Clone, Copy)]
enum Format {
    Shacl,
    Shex,
    Both,
}

impl Format {
    fn parse(value: &str) -> io::Result<Self> {
        match value {
            "shacl" => Ok(Format::Shacl),
            "shex" => Ok(Format::Shex),
            "both" => Ok(Format::Both),
            _ => Err(invalid("--format must be shacl, shex or both")),
        }
    }

    fn shacl(&self) -> bool {
        !matches!(self, Format::Shex)
    }

    fn shex(&self) -> bool {
        !matches!(self, Format::Shacl)
    }
}

/// Where a property gets sh:maxCount 1, or a single value in ShEx
#[derive(Clone, Copy)]
enum MaxCountRule {
    /// Where every node of the class that has the property has at most one value
    All,
    /// QSE's rule: already where one node has at most one value
    Any,
}

impl MaxCountRule {
    fn parse(value: &str) -> io::Result<Self> {
        match value {
            "all" => Ok(MaxCountRule::All),
            "any" => Ok(MaxCountRule::Any),
            _ => Err(invalid("--max-count-rule must be all or any")),
        }
    }
}

pub fn extract_shapes(opts: &ExtractOptions) -> io::Result<()> {
    let start = Instant::now();
    let format = Format::parse(&opts.format)?;
    let rule = MaxCountRule::parse(&opts.max_count_rule)?;
    if opts.inputs.is_empty() {
        return Err(invalid("no input files"));
    }
    if opts.prune.is_some_and(|(confidence, _)| !(0.0..=1.0).contains(&confidence)) {
        return Err(invalid("--prune needs a confidence between 0 and 1"));
    }
    let name = opts.name.clone().unwrap_or_else(|| dataset_name(&opts.inputs[0]));

    let mut extraction = Extraction::new(opts.type_predicate.trim_matches(['<', '>']).as_bytes());
    let phase = Instant::now();
    let threads = rayon::current_num_threads().max(1);
    let type_predicate = opts.type_predicate.trim_matches(['<', '>']).to_string();
    if opts.verbose {
        println!("tbrdf {VERSION}");
    }
    // Every thread reads in the first pass, whose blocks are only scanned; in the second, where
    // they are parsed, half read and half parse
    let mut scratch = Scratch { given: opts.scratch_dir.as_deref(), output_dir: &opts.output_dir, name: &name, ram_gb: opts.ram_gb, taken: 0 };
    let read = (|| {
        extraction.read_types(&opts.inputs, threads, &open_blocks)?;
        if opts.verbose {
            println!("{} nodes with a class in {} classes", extraction.typed.len(), extraction.typed.classes());
        }
        if extraction.typed.len() == 0 {
            println!("Note: no triple gives a node a class with <{type_predicate}>; there is nothing to build shapes from.");
        }
        let taken = extraction.memory_taken();
        scratch.taken = taken;
        let budget = extraction.budget_records(opts.ram_gb);
        locked(&mut extraction.records).set_budget(budget);
        if opts.verbose {
            println!(
                "The nodes with a class take {:.2} GB of RAM; up to {} value records ({:.2} GB) stay in memory within the {} GB of --ram-gb",
                taken as f64 / f64::from(1u32 << 30),
                budget,
                (budget * RECORD_BYTES) as f64 / f64::from(1u32 << 30),
                opts.ram_gb
            );
        }
        extraction.read_constraints(&opts.inputs, (threads / 2).max(1), &open_blocks, &scratch)
    })();
    if read.is_err() {
        extraction.discard_runs();
    }
    read?;
    if extraction.malformed > 0 {
        println!("Warning: {} lines are not N-Triples or N-Quads and were skipped", extraction.malformed);
    }
    if extraction.quads > 0 {
        println!("Note: {} lines carried a graph label, which was dropped", extraction.quads);
    }
    if extraction.malformed > extraction.triples {
        // An input in another format would give an empty schema and a success
        return Err(invalid(
            format!("{} lines were skipped and only {} read: the input is not N-Triples or N-Quads, so nothing is written", extraction.malformed, extraction.triples).as_str(),
        ));
    }
    let predicates = extraction.predicates.len();
    let runs = locked(&extraction.records).runs.len();
    let shapes = extraction.finish(&opts.shape_namespace)?;
    if opts.verbose {
        println!(
            "{} triples, {} predicates, {} value records, {} of them distinct; {} shapes built after {:.1} s",
            shapes.triples,
            predicates,
            shapes.records,
            shapes.distinct,
            shapes.shapes.len(),
            phase.elapsed().as_secs_f64()
        );
        if runs > 0 {
            println!("{runs} runs of value records were sorted on disk and merged");
        }
    }
    std::fs::create_dir_all(&opts.output_dir)?;
    let out_dir = Path::new(&opts.output_dir);
    let path = |file: String| out_dir.join(file);
    let pruned = opts.prune.map(|(confidence, support)| {
        let note = if support == 1 {
            format!(" Pruned: only value types with a confidence above {confidence} are listed.")
        } else {
            format!(
                " Pruned: only value types with a confidence above {confidence} and a support above {support} \
                 are listed, and classes with at most {support} nodes are left out."
            )
        };
        (format!("_c{confidence}_s{support}"), shapes.pruned(confidence, support), note)
    });

    write_output(&path(format!("{name}_classFrequency.csv")), |out| {
        write_class_frequency(out, &shapes)
    })?;
    if format.shacl() {
        write_output(&path(format!("{name}_shapes.ttl")), |out| {
            write_shacl(out, &shapes, rule, "")
        })?;
        if let Some((suffix, pruned, note)) = &pruned {
            write_output(&path(format!("{name}_shapes{suffix}.ttl")), |out| {
                write_shacl(out, pruned, rule, note)
            })?;
        }
    }
    if format.shex() {
        write_output(&path(format!("{name}_shapes.shex")), |out| {
            write_shex(out, &shapes, rule, "")
        })?;
        if let Some((suffix, pruned, note)) = &pruned {
            write_output(&path(format!("{name}_shapes{suffix}.shex")), |out| {
                write_shex(out, pruned, rule, note)
            })?;
        }
    }
    if opts.verbose {
        println!("Shapes written to {} after {:.1} s", out_dir.display(), start.elapsed().as_secs_f64());
    }
    Ok(())
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

/// Name of a data set in the output files: the file name without ".nt" and ".gz"
fn dataset_name(path: &str) -> String {
    let stem = Path::new(path)
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_else(|| "shapes".to_string());
    stem.strip_suffix(".nt").unwrap_or(&stem).to_string()
}
