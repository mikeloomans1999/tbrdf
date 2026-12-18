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

use ahash::{AHashMap, RandomState};
use crossbeam_channel::{bounded, SendTimeoutError, Sender};
use flate2::read::GzDecoder;
use memchr::{memchr, memchr_iter, memrchr};
use rayon::prelude::*;
use std::cmp::Reverse;
use std::collections::hash_map;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, TryLockError};
use std::time::{Duration, Instant};

use crate::open_writer;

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

// ----- // N-TRIPLES TERMS // -----

/// What identifies a term: the IRI, the label of a blank node, or the datatype of a literal
#[derive(Clone, Copy, Debug)]
enum Term<'a> {
    Iri(&'a [u8]),
    Blank(&'a [u8]),
    Datatype(Datatype<'a>),
}

#[derive(Clone, Copy, Debug)]
enum Datatype<'a> {
    Iri(&'a [u8]),
    /// A literal with a language tag, whose datatype is rdf:langString
    Lang,
    /// A literal without a datatype, which is xsd:string
    Plain,
}

/// Splits an N-Triples line, or an N-Quads line whose graph label is dropped, into subject,
/// predicate, object and the bytes of the object, which identify a literal; empty, comment and
/// malformed lines give None
fn parse_line(line: &[u8]) -> Option<(Term<'_>, &[u8], Term<'_>, &[u8])> {
    let (subject, predicate, object, object_bytes, _) = parse_quad(line)?;
    Some((subject, predicate, object, object_bytes))
}

/// `parse_line`, and whether the line had a graph label
fn parse_quad(line: &[u8]) -> Option<(Term<'_>, &[u8], Term<'_>, &[u8], bool)> {
    let line = skip_blank(line);
    let (subject, rest) = parse_term(line)?;
    let (predicate, rest) = parse_iri(skip_blank(rest))?;
    let start = skip_blank(rest);
    let (object, rest) = parse_term(start)?;
    let end = line.len() - rest.len();
    let object_bytes = &line[end - (start.len() - rest.len())..end];
    // What follows the object is the final dot or a comment, in N-Quads after a graph label;
    // anything else belongs to another format
    let tail = skip_blank(rest);
    let after_graph = if tail.first() == Some(&b'<') || tail.starts_with(b"_:") {
        let (_, rest) = parse_term(tail)?;
        rest
    } else {
        tail
    };
    let labelled = after_graph.len() != tail.len();
    let tail = skip_blank(after_graph);
    if !(tail.is_empty() || tail[0] == b'.' || tail[0] == b'#') {
        return None;
    }
    Some((subject, predicate, object, object_bytes, labelled))
}

fn skip_blank(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    &bytes[start..]
}

fn parse_iri(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    if bytes.first() != Some(&b'<') {
        return None;
    }
    let end = memchr(b'>', &bytes[1..])? + 1;
    Some((&bytes[1..end], &bytes[end + 1..]))
}

fn parse_term(bytes: &[u8]) -> Option<(Term<'_>, &[u8])> {
    match bytes.first()? {
        b'<' => {
            let (iri, rest) = parse_iri(bytes)?;
            Some((Term::Iri(iri), rest))
        }
        b'_' if bytes.get(1) == Some(&b':') => {
            let rest = &bytes[2..];
            let end = rest
                .iter()
                .position(|b| b.is_ascii_whitespace())
                .unwrap_or(rest.len());
            Some((Term::Blank(&rest[..end]), &rest[end..]))
        }
        b'"' => parse_literal(bytes),
        _ => None,
    }
}

/// Only the datatype of a literal is needed, not its value
fn parse_literal(bytes: &[u8]) -> Option<(Term<'_>, &[u8])> {
    let mut end = 1;
    while end < bytes.len() {
        match bytes[end] {
            b'\\' => end += 2,
            b'"' => break,
            _ => end += 1,
        }
    }
    let rest = bytes.get(end + 1..)?; // None when the closing quote is missing
    if let Some(tag) = rest.strip_prefix(b"@") {
        // A language tag ends at the first whitespace
        let stop = tag.iter().position(|b| b.is_ascii_whitespace()).unwrap_or(tag.len());
        Some((Term::Datatype(Datatype::Lang), &tag[stop..]))
    } else if let Some(datatype) = rest.strip_prefix(b"^^") {
        let (datatype, rest) = parse_iri(datatype)?;
        Some((Term::Datatype(Datatype::Iri(datatype)), rest))
    } else {
        Some((Term::Datatype(Datatype::Plain), rest))
    }
}

fn node_label(term: Term<'_>) -> &[u8] {
    match term {
        Term::Iri(label) | Term::Blank(label) => label,
        Term::Datatype(_) => unreachable!("a literal is not a node"),
    }
}

/// Whether the predicate of a line begins with `prefix`: one look at what follows the subject
fn starts_with_predicate(line: &[u8], prefix: &[u8]) -> bool {
    let line = skip_blank(line);
    let rest = match line.first() {
        Some(b'<') => memchr(b'>', line).map(|end| &line[end + 1..]),
        Some(b'_') => line.iter().position(|b| b.is_ascii_whitespace()).map(|end| &line[end..]),
        _ => None,
    };
    rest.and_then(|rest| skip_blank(rest).strip_prefix(prefix)).is_some()
}

fn is_ignorable(line: &[u8]) -> bool {
    let line = skip_blank(line);
    line.is_empty() || line[0] == b'#'
}

/// A file as a source of whole blocks, also when gzipped: a plain file is read without a buffer
/// in between
fn open_blocks(path: &str) -> io::Result<Box<dyn Read + Send>> {
    let file = File::open(path)?;
    if path.ends_with(".gz") {
        Ok(Box::new(GzDecoder::new(file)))
    } else {
        Ok(Box::new(file))
    }
}

/// A reader as blocks of about `size` bytes that end on a line break, in one reused buffer
struct Blocks<R> {
    reader: R,
    buf: Vec<u8>,
    /// Bytes of the buffer that hold input
    filled: usize,
    /// End of the block: the start of the line that the next block completes
    tail: usize,
    done: bool,
}

impl<R: Read> Blocks<R> {
    fn new(reader: R, size: usize) -> Self {
        Blocks { reader, buf: vec![0; size.max(1)], filled: 0, tail: 0, done: false }
    }

    /// The next block, which ends on a line break or at the end of the input; None at the end
    fn next_block(&mut self) -> io::Result<Option<&[u8]>> {
        if self.done {
            return Ok(None);
        }
        // The line that the last block did not complete moves to the front
        self.buf.copy_within(self.tail..self.filled, 0);
        let mut len = self.filled - self.tail;
        self.tail = 0;
        self.filled = 0;
        loop {
            if len == self.buf.len() {
                if memrchr(b'\n', &self.buf).is_some() {
                    break;
                }
                self.buf.resize(self.buf.len() * 2, 0); // a line longer than the buffer
            }
            match self.reader.read(&mut self.buf[len..]) {
                Ok(0) => {
                    self.done = true;
                    break;
                }
                Ok(n) => len += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        self.filled = len;
        if len == 0 {
            return Ok(None);
        }
        self.tail = if self.done {
            len
        } else {
            memrchr(b'\n', &self.buf[..len]).map_or(len, |i| i + 1)
        };
        Ok(Some(&self.buf[..self.tail]))
    }
}

/// The lines of a block, without their line breaks
struct Lines<'a> {
    bytes: &'a [u8],
    start: usize,
}

impl<'a> Lines<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Lines { bytes, start: 0 }
    }
}

impl<'a> Iterator for Lines<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.start >= self.bytes.len() {
            return None;
        }
        let rest = &self.bytes[self.start..];
        let end = memchr(b'\n', rest).unwrap_or(rest.len());
        let line = &rest[..end];
        self.start += end + 1;
        Some(line)
    }
}

/// Yields a reader's content in blocks of about `size` bytes that end on a line break
fn chunks<R: Read + Send>(reader: &mut R, size: usize) -> impl Iterator<Item = io::Result<Vec<u8>>> + use<'_, R> {
    let mut blocks = Blocks::new(reader, size);
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        match blocks.next_block() {
            Ok(Some(block)) => Some(Ok(block.to_vec())),
            Ok(None) => {
                done = true;
                None
            }
            Err(e) => {
                done = true;
                Some(Err(e))
            }
        }
    })
}

// ----- // COUNTING // -----

/// Maps byte strings to dense ids
struct Interner {
    ids: AHashMap<Box<[u8]>, u32>,
    names: Vec<Box<[u8]>>,
}

impl Interner {
    fn new() -> Self {
        Interner { ids: AHashMap::new(), names: Vec::new() }
    }

    fn len(&self) -> usize {
        self.names.len()
    }

    fn get(&self, name: &[u8]) -> Option<u32> {
        self.ids.get(name).copied()
    }

    fn intern(&mut self, name: &[u8]) -> u32 {
        if let Some(id) = self.ids.get(name) {
            return *id;
        }
        let id = self.names.len() as u32;
        self.names.push(name.into());
        self.ids.insert(name.into(), id);
        id
    }

    fn name(&self, id: u32) -> &[u8] {
        &self.names[id as usize]
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TypeKind {
    Class,
    Datatype,
    Undefined,
    Blank,
}

/// Class of a node that has several
const MANY: u32 = u32::MAX;

/// The nodes with a class: a hash-table slot keyed by a 128-bit hash of the node's term and one
/// class id each
struct TypedNodes {
    index: AHashMap<NodeKey, u32>,
    /// Node id -> its only class, or MANY
    classes: Vec<u32>,
    /// Node id -> the classes of the nodes that have several
    many: AHashMap<u32, Vec<u32>>,
    /// Class id -> number of nodes of the class
    class_nodes: Vec<u64>,
}

impl TypedNodes {
    fn new() -> Self {
        TypedNodes { index: AHashMap::new(), classes: Vec::new(), many: AHashMap::new(), class_nodes: Vec::new() }
    }

    fn len(&self) -> usize {
        self.classes.len()
    }

    /// Bytes of the table, about: its slots with their control bytes, and the class of every node
    fn table_bytes(&self) -> usize {
        // A slot holds a 128-bit key and a 32-bit id in 24 bytes, one byte in eight is control, and
        // a node with several classes has a list of them besides
        self.index.capacity() * 8 / 7 * 25 + self.classes.len() * 4 + self.many.len() * 64
    }

    fn classes(&self) -> usize {
        self.class_nodes.iter().filter(|nodes| **nodes > 0).count()
    }

    fn class_nodes(&self, class: u32) -> u64 {
        self.class_nodes.get(class as usize).copied().unwrap_or(0)
    }

    fn get(&self, node: NodeKey) -> Option<u32> {
        self.index.get(&node).copied()
    }

    fn classes_of(&self, node: u32) -> &[u32] {
        if self.classes[node as usize] == MANY {
            &self.many[&node]
        } else {
            std::slice::from_ref(&self.classes[node as usize])
        }
    }

    fn add(&mut self, node: NodeKey, class: u32) {
        let next = self.classes.len() as u32;
        let id = match self.index.entry(node) {
            hash_map::Entry::Occupied(entry) => *entry.get(),
            hash_map::Entry::Vacant(entry) => {
                entry.insert(next);
                self.classes.push(class);
                self.count(class);
                return;
            }
        };
        let known = self.classes[id as usize];
        if known == class {
            return; // the same type triple twice
        }
        if known == MANY {
            let classes = self.many.get_mut(&id).expect("node with several classes");
            if classes.contains(&class) {
                return;
            }
            classes.push(class);
        } else {
            self.classes[id as usize] = MANY;
            self.many.insert(id, vec![known, class]);
        }
        self.count(class);
    }

    fn count(&mut self, class: u32) {
        if self.class_nodes.len() <= class as usize {
            self.class_nodes.resize(class as usize + 1, 0);
        }
        self.class_nodes[class as usize] += 1;
    }
}

/// Two seeds make two independent hashes: nodes collide only when both 64-bit hashes do
static NODE_HASH_A: RandomState = RandomState::with_seeds(
    0x243f_6a88_85a3_08d3,
    0x1319_8a2e_0370_7344,
    0xa409_3822_299f_31d0,
    0x082e_fa98_ec4e_6c89,
);
static NODE_HASH_B: RandomState = RandomState::with_seeds(
    0x4528_21e6_38d0_1377,
    0xbe54_66cf_34e9_0c6c,
    0xc0ac_29b7_c97c_50dd,
    0x3f84_d5b5_b547_0917,
);

/// The two hashes of a node, as a pair rather than a u128: with the node id a slot of the node
/// table then takes 24 bytes instead of 32
type NodeKey = (u64, u64);

fn node_hash(term: Term) -> NodeKey {
    let key = match term {
        Term::Iri(label) => (0u8, label),
        Term::Blank(label) => (1u8, label),
        Term::Datatype(_) => unreachable!("a literal is not a node"),
    };
    (NODE_HASH_A.hash_one(key), NODE_HASH_B.hash_one(key))
}

/// One value of a node: the node, the property and what identifies the value, sorted on all three
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Record {
    node: u32,
    prop: u32,
    value: u64,
}

impl Record {
    fn new(node: u32, prop: u32, value: Value) -> Self {
        let value = match value {
            // A node with a class is known by its id, which tells its classes
            Value::Node(id) => id as u64,
            Value::Hashed { kind, hash } => {
                assert!(kind as u64 <= TYPE_MASK, "{TYPE_BITS} bits hold the ids of classes and datatypes");
                HASHED | ((hash << TYPE_BITS) & (HASHED - 1)) | kind as u64
            }
        };
        Record { node, prop, value }
    }

    fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&self.node.to_le_bytes())?;
        out.write_all(&self.prop.to_le_bytes())?;
        out.write_all(&self.value.to_le_bytes())
    }

    fn from_bytes(bytes: &[u8]) -> Record {
        Record {
            node: u32::from_le_bytes(bytes[0..4].try_into().expect("four bytes")),
            prop: u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes")),
            value: u64::from_le_bytes(bytes[8..16].try_into().expect("eight bytes")),
        }
    }
}

/// What a record knows of its value
#[derive(Clone, Copy)]
enum Value {
    Node(u32),
    /// A literal, a blank node or a node without a class: a hash of its bytes and the id of its
    /// datatype or kind
    Hashed { kind: u32, hash: u64 },
}

/// The classes and datatypes of values with the kind of each, and the two that are no IRI: a
/// node without a class and a blank node
struct Types {
    interner: Interner,
    kinds: Vec<TypeKind>,
    undefined: u32,
    blank: u32,
}

impl Types {
    fn new() -> Self {
        let mut types = Types { interner: Interner::new(), kinds: Vec::new(), undefined: 0, blank: 0 };
        types.undefined = types.add(UNDEFINED_TYPE, TypeKind::Undefined);
        types.blank = types.add(BLANK_TYPE, TypeKind::Blank);
        types
    }

    fn add(&mut self, name: &[u8], kind: TypeKind) -> u32 {
        if let Some(id) = self.interner.get(name) {
            return id;
        }
        let id = self.interner.intern(name);
        self.kinds.push(kind);
        id
    }

    fn len(&self) -> usize {
        self.interner.len()
    }

    fn name(&self, id: u32) -> &[u8] {
        self.interner.name(id)
    }

    fn kind(&self, id: u32) -> TypeKind {
        self.kinds[id as usize]
    }
}

struct Extraction {
    type_predicate: Box<[u8]>,
    predicates: Interner,
    types: Types,
    typed: TypedNodes,
    records: Mutex<RecordSink>,
    /// Lines of all inputs: no more records than that
    lines: u64,
    /// When the vector of records gets its size
    sizing: Sizing,
    triples: u64,
    /// Lines that are not N-Triples or N-Quads
    malformed: u64,
    /// Lines with a graph label, which was dropped
    quads: u64,
}

impl Extraction {
    fn new(type_predicate: &[u8]) -> Self {
        Extraction {
            type_predicate: type_predicate.into(),
            predicates: Interner::new(),
            types: Types::new(),
            typed: TypedNodes::new(),
            records: Mutex::new(RecordSink::default()),
            lines: 0,
            sizing: Sizing::new(),
            triples: 0,
            malformed: 0,
            quads: 0,
        }
    }

    /// The records that fit in `ram_gb` GiB once the nodes with a class have their table and the
    /// blocks their buffers
    fn budget_records(&self, ram_gb: f64) -> usize {
        budget_from((ram_gb * f64::from(1u32 << 30)) as usize, self.memory_taken())
    }

    /// The memory in use after the first pass: what the process has in RAM, or the table of the
    /// nodes with a class estimated, whichever is more
    fn memory_taken(&self) -> usize {
        resident_bytes().max(self.typed.table_bytes())
    }

    /// First pass: the classes of every node and the number of lines. Only the lines whose
    /// predicate is the type predicate are parsed; the others are told by what follows their
    /// subject. The blocks are scanned on the rayon threads, which share the table of classes.
    fn read_types(&mut self, inputs: &[String], readers: usize, open: &Opener<'_>) -> io::Result<()> {
        let type_predicate = format!("<{}>", String::from_utf8_lossy(&self.type_predicate)).into_bytes();
        let wanted = &*self.type_predicate;
        let typed = Mutex::new(&mut self.typed);
        let types = Mutex::new(&mut self.types);
        let lines = AtomicU64::new(0);
        read_blocks(inputs, readers, open, Seen::new, |class_ids, chunk| {
            lines.fetch_add(count_lines(&chunk) as u64, Ordering::Relaxed);
            for line in Lines::new(&chunk) {
                if !starts_with_predicate(line, &type_predicate) {
                    continue;
                }
                // A longer predicate with the same start is not the type predicate
                if let Some((subject, predicate, object, _)) = parse_line(line) {
                    if predicate == wanted && !matches!(object, Term::Datatype(_)) {
                        let name = node_label(object);
                        let class = match class_ids.get(name) {
                            Some(id) => *id,
                            None => {
                                let id = locked(&types).add(name, TypeKind::Class);
                                class_ids.insert(name.into(), id);
                                id
                            }
                        };
                        locked(&typed).add(node_hash(subject), class);
                    }
                }
            }
            io::Result::Ok(())
        })?;
        self.lines += lines.into_inner();
        Ok(())
    }

    /// Second pass: one record per value of every node with a class, and the id of every predicate
    /// and datatype. The blocks are parsed on the rayon threads; they share the node table, which
    /// is read-only, and grow the other tables only for what no thread has seen yet. Once enough
    /// lines show what share of them becomes a record, the record vector gets its size in one go,
    /// within the budget of the sink; what does not fit in it goes into runs on disk.
    fn read_constraints(&mut self, inputs: &[String], readers: usize, open: &Opener<'_>, scratch: &Scratch<'_>) -> io::Result<()> {
        let (undefined, blank) = (self.types.undefined, self.types.blank);
        let predicates = Mutex::new(&mut self.predicates);
        let types = Mutex::new(&mut self.types);
        let typed = &self.typed;
        let records = &self.records;
        let sizing = &self.sizing;
        // One run is written at a time: a thread that would write one while another does waits for its turn
        let writing = Mutex::new(());
        let (triples, malformed, quads) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
        let lines = self.lines;
        read_blocks(inputs, readers, open, || (Seen::new(), Seen::new()), |(predicate_ids, datatype_ids), chunk| {
            let mut local = Vec::new();
            let (parsed, skipped, labelled) = scan_chunk(
                &chunk,
                &Scan { typed, undefined, blank },
                predicate_ids,
                datatype_ids,
                &predicates,
                &types,
                &mut local,
            );
            triples.fetch_add(parsed, Ordering::Relaxed);
            malformed.fetch_add(skipped, Ordering::Relaxed);
            quads.fetch_add(labelled, Ordering::Relaxed);
            // The lock on the records is held only to add to them and to take a run out: the run
            // is sorted and written without it, so that the other threads go on parsing
            let (mut held, turn, wait) = {
                let mut sink = locked(records);
                sizing.count(&mut sink, &local, parsed + skipped, lines);
                let (held, due) = sink.take(&local);
                let (mut turn, mut wait) = (None, false);
                if due {
                    match writing.try_lock() {
                        Ok(guard) => turn = Some(guard),
                        Err(TryLockError::Poisoned(error)) => turn = Some(error.into_inner()),
                        // Another thread is writing a run: the parse goes on unless the records
                        // would outgrow the budget or the chunk has no room
                        Err(TryLockError::WouldBlock) => wait = held || sink.crowded(),
                    }
                }
                (held, turn, wait)
            };
            let mut turn = turn;
            if wait {
                turn = Some(locked(&writing));
            }
            if let Some(_turn) = turn {
                // Another thread may have written a run while this one waited for its turn: then
                // a chunk that waits goes in, and no run is due
                let due = {
                    let mut sink = locked(records);
                    if held {
                        let (still, _) = sink.take(&local);
                        held = still;
                        still
                    } else {
                        sink.full()
                    }
                };
                if due {
                    write_run(records, scratch)?;
                }
            }
            if held {
                locked(records).push(&local);
            }
            io::Result::Ok(())
        })?;
        self.triples += triples.into_inner();
        self.malformed += malformed.into_inner();
        self.quads += quads.into_inner();
        Ok(())
    }

    /// Removes the runs on disk when the extraction fails
    fn discard_runs(&mut self) {
        locked(&mut self.records).discard();
    }

    /// Sorts the records and builds a node shape per class
    fn finish(mut self, namespace: &str) -> io::Result<Shapes> {
        let mut sink = std::mem::take(&mut self.records).into_inner().unwrap_or_else(|e| e.into_inner());
        let counted = if sink.runs.is_empty() {
            sink.pending.par_sort_unstable();
            let mut records = sink.pending.iter().copied().map(Ok);
            self.count(&mut records)
        } else {
            let result = (|| {
                // The records left in memory are the last run; the runs are then counted in the
                // order of the sort
                sink.pending.par_sort_unstable();
                let dir = sink.dir.clone().expect("the directory of the runs");
                if !sink.pending.is_empty() {
                    let path = dir.join(format!("run{}", sink.runs.len()));
                    write_records(&mut sink.pending.iter().copied().map(Ok), &path)?;
                    sink.runs.push(path);
                }
                let mut merged = Merge::open(&sink.runs, &dir)?;
                self.count(&mut merged)
            })();
            sink.discard();
            result
        };
        drop(sink);
        let (counted, record_count, distinct) = counted?;
        let local = |id: u32| local_name(self.types.name(id));
        let mut class_ids: Vec<u32> = (0..self.types.len() as u32)
            .filter(|id| self.typed.class_nodes(*id) > 0)
            .collect();
        class_ids.sort_by(|a, b| self.types.name(*a).cmp(self.types.name(*b)));
        // A local name of two namespaces gives "SampleShape" and "SampleShape_2", with "Sample_2" in its property shapes
        let class_names = unique_names(class_ids.iter().map(|id| local(*id)));
        let shape_names = unique_names(class_ids.iter().map(|id| format!("{}Shape", local(*id))));
        let type_prop = self.predicates.get(&self.type_predicate);

        let mut by_class: AHashMap<u32, Vec<(u32, Counted)>> = AHashMap::new();
        for ((class, prop), counted) in counted {
            by_class.entry(class).or_default().push((prop, counted));
        }

        let mut shapes = Vec::with_capacity(class_ids.len());
        for ((class, class_name), shape_name) in class_ids.iter().zip(&class_names).zip(&shape_names) {
            let class_iri = text(self.types.name(*class));
            let instances = self.typed.class_nodes(*class);
            let mut props = by_class.remove(class).unwrap_or_default();
            props.sort_by(|a, b| self.predicates.name(a.0).cmp(self.predicates.name(b.0)));
            let prop_names = unique_names(
                props
                    .iter()
                    .map(|(prop, _)| if Some(*prop) == type_prop { "instanceType".to_string() } else { local_name(self.predicates.name(*prop)) }),
            );

            let mut property_shapes = Vec::with_capacity(props.len());
            for ((prop, counted), prop_name) in props.into_iter().zip(&prop_names) {
                let is_type = Some(prop) == type_prop;
                let types = if is_type {
                    // The value of a type triple is the class of the shape, whatever else it is an instance of
                    vec![ValueType { support: instances, kind: ValueKind::Class(class_iri.clone()) }]
                } else {
                    let mut types: Vec<ValueType> = counted
                        .support
                        .into_iter()
                        .map(|(kind, support)| ValueType { support, kind: self.value_kind(kind) })
                        .collect();
                    types.sort_by(|a, b| {
                        a.kind.is_unnamed().cmp(&b.kind.is_unnamed()).then_with(|| a.kind.name().cmp(b.kind.name()))
                    });
                    types
                };
                property_shapes.push(PropShape {
                    predicate: text(self.predicates.name(prop)),
                    label: format!("{namespace}{prop_name}{class_name}ShapeProperty"),
                    is_type,
                    nodes: counted.nodes,
                    single: counted.single,
                    types,
                });
            }
            shapes.push(NodeShape {
                class: class_iri,
                instances,
                label: format!("{namespace}{shape_name}"),
                props: property_shapes,
            });
        }

        Ok(Shapes {
            triples: self.triples,
            typed_nodes: self.typed.len(),
            classes: class_ids.len(),
            records: record_count,
            distinct,
            shapes,
        })
    }

    /// Counts records sorted by node, property and value: for every class and property the nodes
    /// that have it, those with one value at most, and the support of every value type. Gives the
    /// number of records and that of the distinct values
    fn count(&self, records: &mut dyn Iterator<Item = io::Result<Record>>) -> io::Result<(AHashMap<(u32, u32), Counted>, u64, u64)> {
        let mut counted: AHashMap<(u32, u32), Counted> = AHashMap::new();
        let mut kinds: Vec<u32> = Vec::new();
        let (mut total, mut distinct) = (0u64, 0u64);
        let mut pending = records.next().transpose()?;
        while let Some(first) = pending {
            // Sorted by node and property, the records of one node and property are next to each
            // other, and so are those of one value: a triple that occurs in several input files
            // counts once
            kinds.clear();
            let (mut values, mut previous) = (0u64, None);
            let mut value = first.value;
            loop {
                total += 1;
                if previous != Some(value) {
                    previous = Some(value);
                    values += 1;
                    if value & HASHED == 0 {
                        kinds.extend_from_slice(self.typed.classes_of(value as u32));
                    } else {
                        kinds.push((value & TYPE_MASK) as u32);
                    }
                }
                pending = records.next().transpose()?;
                match pending {
                    Some(next) if next.node == first.node && next.prop == first.prop => value = next.value,
                    _ => break,
                }
            }
            // The support of a type is the number of nodes with a value of it, not that of values
            kinds.sort_unstable();
            kinds.dedup();
            for class in self.typed.classes_of(first.node) {
                let counted = counted.entry((*class, first.prop)).or_default();
                counted.nodes += 1;
                counted.single += (values <= 1) as u64;
                for kind in &kinds {
                    bump(&mut counted.support, *kind);
                }
            }
            distinct += values;
        }
        Ok((counted, total, distinct))
    }

    fn value_kind(&self, kind: u32) -> ValueKind {
        match self.types.kind(kind) {
            TypeKind::Class => ValueKind::Class(text(self.types.name(kind))),
            TypeKind::Datatype => ValueKind::Datatype(text(self.types.name(kind))),
            TypeKind::Undefined => ValueKind::Undefined,
            TypeKind::Blank => ValueKind::Blank,
        }
    }
}

/// The value behind a mutex, also when a thread panicked while holding it
fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

// ----- // RECORDS IN RUNS // -----

/// What one class and one property have counted
#[derive(Default)]
struct Counted {
    /// Nodes with the property
    nodes: u64,
    /// Of which with at most one value
    single: u64,
    /// Value type -> nodes with such a value, sorted by type
    support: Vec<(u32, u64)>,
}

/// The records of the second pass. They stay in memory up to a budget: when half of it is
/// reached, those records are sorted into a run on disk while the other half fills up again
#[derive(Default)]
struct RecordSink {
    /// The records not sorted yet
    pending: Vec<Record>,
    /// The budget in records, and the number of them in memory at which they become a run
    budget: usize,
    flush_at: usize,
    /// The capacity of the pending records once enough lines have shown how many they are: all of
    /// them, within the budget. The vector is not grown beyond it, as growing a vector of that
    /// size takes its old and its new memory at once: a run is written first. None until then
    limit: Option<usize>,
    /// Records of the run that is being written, which still count against the budget
    in_flight: usize,
    /// The sorted runs on disk, in the order written
    runs: Vec<PathBuf>,
    /// Their directory, made when the first one is written
    dir: Option<PathBuf>,
    /// The vector that held the last run, empty again and with its memory: the next pending
    /// records go into it, so that the memory of the runs is used again rather than got anew
    spare: Vec<Vec<Record>>,
}

impl RecordSink {
    fn set_budget(&mut self, budget: usize) {
        self.budget = budget.max(2);
        self.flush_at = self.budget / 2;
    }

    fn push(&mut self, local: &[Record]) {
        // A vector that is full doubles, which near the budget would take twice the memory: room
        // is made in steps of an eighth of the budget instead, from a million records to 32
        // million, and up to the limit. A chunk larger than the limit on its own gets that much
        let full = self.pending.len() + local.len();
        if full > self.pending.capacity() {
            let step = (self.budget / 8).clamp(1 << 20, 1 << 25);
            let wanted = full.max(self.pending.len() + step).min(self.limit.map_or(full, |limit| limit.max(full)));
            self.pending.reserve_exact(wanted - self.pending.len());
        }
        self.pending.extend_from_slice(local);
    }

    /// Whether a chunk of records still fits in the pending vector; always so before its size
    /// is known
    fn room_for(&self, local: &[Record]) -> bool {
        self.limit.is_none_or(|_| self.pending.len() + local.len() <= self.pending.capacity())
    }

    /// Adds a chunk of records, unless it does not fit once the vector has its size: then it
    /// waits for a run to make room. A chunk too large for the vector on its own still goes in
    /// when the vector is empty. Gives whether the chunk waits, and whether the records are due
    /// for a run
    fn take(&mut self, local: &[Record]) -> (bool, bool) {
        let held = !self.room_for(local) && !self.pending.is_empty();
        if !held {
            self.push(local);
        }
        (held, held || self.full())
    }

    /// Gives the pending records their size at once: the room given, within the budget, and never
    /// under an eighth of it nor under less than MIN_VECTOR_RECORDS, as the first lines may say
    /// little about the others and a small vector makes for many small runs. From here on no
    /// vector of them is larger than that
    fn size(&mut self, room: usize) {
        self.limit = Some(room.clamp((self.budget / 8).min(MIN_VECTOR_RECORDS), self.budget));
        self.pending.reserve_exact(self.limit.unwrap().saturating_sub(self.pending.len()));
    }

    fn full(&self) -> bool {
        self.flush_at > 0 && self.pending.len() >= self.flush_at
    }

    /// Whether, with a run being written, the records in memory and that run are at the budget
    fn crowded(&self) -> bool {
        self.pending.len() + self.in_flight >= self.budget
    }

    fn discard(&mut self) {
        if let Some(dir) = self.dir.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Where the runs of records go when they do not fit in the budget
struct Scratch<'a> {
    /// The directory given with --scratch-dir; the output directory by default
    given: Option<&'a str>,
    output_dir: &'a str,
    name: &'a str,
    ram_gb: f64,
    /// The memory in use after the first pass, which the RAM given has to share with the records
    taken: usize,
}

impl Scratch<'_> {
    /// The directory of the runs, under the one given or the output directory; the name of the
    /// output and the id of the process tell runs apart
    fn dir(&self) -> io::Result<PathBuf> {
        let dir = Path::new(self.given.unwrap_or(self.output_dir)).join(format!("{}.{}-runs", self.name, std::process::id()));
        std::fs::create_dir_all(&dir).map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", dir.display())))?;
        Ok(dir)
    }
}

/// Sorts the records in memory into a run on disk. Called with the turn to write runs and without
/// the lock on the records, so that the other threads go on parsing while the sort takes the idle
/// ones
fn write_run(records: &Mutex<RecordSink>, scratch: &Scratch<'_>) -> io::Result<()> {
    let (mut run, first, index) = {
        let mut sink = locked(records);
        let spare = sink.spare.pop().unwrap_or_else(|| {
            // A vector that is new has the capacity of the records at once rather than grown
            let mut fresh = Vec::new();
            if let Some(limit) = sink.limit {
                fresh.reserve_exact(limit);
            }
            fresh
        });
        let run = std::mem::replace(&mut sink.pending, spare);
        sink.in_flight = run.len();
        let first = sink.runs.is_empty();
        (run, first, sink.runs.len())
    };
    run.par_sort_unstable();
    let dir = {
        let mut sink = locked(records);
        match &sink.dir {
            Some(dir) => dir.clone(),
            None => sink_dir(&mut sink, scratch)?,
        }
    };
    let path = dir.join(format!("run{index}"));
    if first {
        let budget = locked(records).budget;
        if budget <= MIN_RECORD_BUDGET {
            // It is the table of the nodes with a class that takes the RAM given, not the records
            println!(
                "The nodes with a class take {:.1} GB of the {} GB of --ram-gb: the value records are sorted into runs in {} and merged at the end",
                scratch.taken as f64 / f64::from(1u32 << 30),
                scratch.ram_gb,
                dir.display()
            );
        } else {
            println!(
                "More value records than --ram-gb's {} GB leaves room for: they are sorted into runs in {} and merged at the end",
                scratch.ram_gb,
                dir.display()
            );
        }
    }
    write_records(&mut run.iter().copied().map(Ok), &path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("writing a run of value records to {}: {error}; give more with --ram-gb or another directory with --scratch-dir", path.display()),
        )
    })?;
    run.clear();
    let mut sink = locked(records);
    sink.runs.push(path);
    sink.spare.push(run);
    sink.in_flight = 0;
    Ok(())
}

/// The directory of the runs, made when the first one is written
fn sink_dir(sink: &mut RecordSink, scratch: &Scratch<'_>) -> io::Result<PathBuf> {
    let dir = scratch.dir()?;
    sink.dir = Some(dir.clone());
    Ok(dir)
}

/// Writes sorted records as a run: 16 bytes each
fn write_records(records: &mut dyn Iterator<Item = io::Result<Record>>, path: &Path) -> io::Result<()> {
    let mut out = BufWriter::with_capacity(RUN_BUFFER, File::create(path)?);
    for record in records {
        record?.write_to(&mut out)?;
    }
    out.flush()
}

/// The smallest record still unread of a run, with the run it comes from
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Head {
    record: Record,
    run: usize,
}

/// A sorted run on disk
struct Run {
    reader: BufReader<File>,
    /// The bytes read at a time
    buffer: usize,
    raw: Vec<u8>,
    pos: usize,
}

impl Run {
    /// `buffer` bytes are read at a time; the buffers of all the runs together take MERGE_BYTES
    fn open(path: &Path, buffer: usize) -> io::Result<Run> {
        let file = File::open(path).map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))?;
        Ok(Run { reader: BufReader::with_capacity(buffer, file), buffer, raw: Vec::new(), pos: 0 })
    }

    fn pop(&mut self) -> io::Result<Option<Record>> {
        if self.pos == self.raw.len() {
            // A buffer ends on a record: its size is a multiple of the size of one
            self.raw.clear();
            self.reader.by_ref().take(self.buffer as u64).read_to_end(&mut self.raw)?;
            if self.raw.len() % RECORD_BYTES != 0 {
                return Err(invalid("a run of value records does not end on a record"));
            }
            self.pos = 0;
            if self.raw.is_empty() {
                return Ok(None);
            }
        }
        let record = Record::from_bytes(&self.raw[self.pos..self.pos + RECORD_BYTES]);
        self.pos += RECORD_BYTES;
        Ok(Some(record))
    }
}

/// The records of the runs on disk, in the order of the sort
struct Merge {
    runs: Vec<Run>,
    heads: BinaryHeap<Reverse<Head>>,
}

impl Merge {
    /// The records of the runs on disk in `dir`, in the order of the sort
    fn open(paths: &[PathBuf], dir: &Path) -> io::Result<Merge> {
        Merge::in_rounds(paths, dir, MAX_OPEN_RUNS)
    }

    /// More runs than `at_once` are merged in rounds: in each, that many of them become one run
    /// in `dir`
    fn in_rounds(paths: &[PathBuf], dir: &Path, at_once: usize) -> io::Result<Merge> {
        let at_once = at_once.max(2);
        let mut paths: Vec<PathBuf> = paths.to_vec();
        let mut round = 0;
        while paths.len() > at_once {
            paths = {
                let (first, rest) = paths.split_at(at_once);
                let path = dir.join(format!("merged{round}"));
                let mut merged = Merge::open_runs(first)?;
                write_records(&mut merged, &path)?;
                Some(path).into_iter().chain(rest.iter().cloned()).collect()
            };
            round += 1;
        }
        Merge::open_runs(&paths)
    }

    fn open_runs(paths: &[PathBuf]) -> io::Result<Merge> {
        // From 16 KiB to RUN_BUFFER each, in whole records, so that many runs take little memory
        let buffer = (MERGE_BYTES / paths.len().max(1)).clamp(16 << 10, RUN_BUFFER) / RECORD_BYTES * RECORD_BYTES;
        let mut merge = Merge { runs: Vec::with_capacity(paths.len()), heads: BinaryHeap::new() };
        for (run, path) in paths.iter().enumerate() {
            let mut source = Run::open(path, buffer)?;
            if let Some(record) = source.pop()? {
                merge.heads.push(Reverse(Head { record, run }));
            }
            merge.runs.push(source);
        }
        Ok(merge)
    }
}

impl Iterator for Merge {
    type Item = io::Result<Record>;

    fn next(&mut self) -> Option<io::Result<Record>> {
        let Reverse(head) = self.heads.pop()?;
        Some(match self.runs[head.run].pop() {
            Ok(Some(record)) => {
                self.heads.push(Reverse(Head { record, run: head.run }));
                Ok(head.record)
            }
            Ok(None) => Ok(head.record),
            Err(error) => Err(error),
        })
    }
}

// ----- // READING // -----

/// Opens an input as blocks
type Opener<'a> = dyn Fn(&str) -> io::Result<Box<dyn Read + Send>> + Sync + 'a;

/// The lines of a block, the last of which may have no line break
fn count_lines(block: &[u8]) -> usize {
    memchr_iter(b'\n', block).count() + usize::from(block.last() != Some(&b'\n'))
}

/// Bytes besides the records and the node table that a pass takes: the blocks on their way from
/// the readers to the parsing threads
fn read_overhead() -> usize {
    (48 << 20) * rayon::current_num_threads().max(1) + (64 << 20)
}

/// The memory that this process has in RAM on Linux, in bytes; 0 where the OS does not say
fn resident_bytes() -> usize {
    // /proc/self/status has a line "VmRSS: <kibibytes> kB"
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
            Some(line.split_whitespace().nth(1)?.parse::<usize>().ok()? * 1024)
        })
        .unwrap_or(0)
}

/// Records that may stay in memory out of `ram` bytes once `taken` bytes are in use: in whole
/// records, and never less than MIN_RECORD_BUDGET
fn budget_from(ram: usize, taken: usize) -> usize {
    (ram.saturating_sub(taken).saturating_sub(read_overhead()) / RECORD_BYTES).max(MIN_RECORD_BUDGET)
}

/// Sends a file as blocks that end on a line break. A reader whose blocks nobody takes any more
/// ends instead of waiting for room for ever
fn send_blocks(input: &str, reader: io::Result<Box<dyn Read + Send>>, send: &Sender<Vec<u8>>, stop: &AtomicBool) -> io::Result<()> {
    let mut reader = reader.map_err(|error| io::Error::new(error.kind(), format!("{input}: {error}")))?;
    for chunk in chunks(&mut reader, CHUNK_BYTES) {
        let mut item = chunk?;
        loop {
            match send.send_timeout(item, Duration::from_secs(1)) {
                Ok(()) => break,
                // The parse is over, well or not
                Err(SendTimeoutError::Disconnected(_)) => return Ok(()),
                Err(SendTimeoutError::Timeout(back)) => {
                    if stop.load(Ordering::Relaxed) {
                        return Ok(());
                    }
                    item = back;
                }
            }
        }
    }
    Ok(())
}

/// Reads the inputs with several readers at once and hands their blocks to `parse` on the rayon
/// threads, each with the state that `make` gives it. At most `readers` files are open at a time
/// and a few blocks are on their way, so a slow parse holds the readers back. The first error of
/// reading is returned, also when the parse went on after it
fn read_blocks<P, Make, Parse>(inputs: &[String], readers: usize, open: &Opener<'_>, make: Make, parse: Parse) -> io::Result<()>
where
    Make: Fn() -> P + Sync + Send,
    P: Send,
    Parse: Fn(&mut P, Vec<u8>) -> io::Result<()> + Sync + Send,
{
    let next = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    let failed: Mutex<Option<io::Error>> = Mutex::new(None);
    let (send, receive) = bounded::<Vec<u8>>(4);
    std::thread::scope(|scope| {
        let (next, stop, failed) = (&next, &stop, &failed);
        for _ in 0..readers.max(1).min(inputs.len()) {
            let send = send.clone();
            scope.spawn(move || loop {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                let Some(input) = inputs.get(next.fetch_add(1, Ordering::Relaxed)) else {
                    return;
                };
                if let Err(error) = send_blocks(input, open(input), &send, &stop) {
                    let mut failed = locked(&failed);
                    if failed.is_none() {
                        *failed = Some(error);
                    }
                    stop.store(true, Ordering::Relaxed);
                    return;
                }
            });
        }
        drop(send); // the readers have their own senders: the channel ends when they are done
        let parsed = receive.into_iter().par_bridge().map_init(make, parse).try_for_each(|result| result);
        stop.store(true, Ordering::Relaxed); // no reader waits for room after a failed parse
        if let Some(error) = locked(&failed).take() {
            return Err(error);
        }
        parsed
    })
}

/// Lines to have read before the record vector gets its size
const SIZING_LINES: u64 = 4_000_000;

/// When the vector of records gets its size: of the lines of the second pass read so far
struct Sizing {
    /// Lines to have read before the record vector gets its size
    from: u64,
    seen: AtomicU64,
    sized: AtomicBool,
}

impl Sizing {
    fn new() -> Self {
        Sizing { from: SIZING_LINES, seen: AtomicU64::new(0), sized: AtomicBool::new(false) }
    }

    /// Counts the lines of a chunk. Once enough lines have shown how many records there are, the
    /// vector of the records gets its size, and is not grown again from then on
    fn count(&self, sink: &mut RecordSink, local: &[Record], lines: u64, total: u64) {
        if !self.sized.load(Ordering::Relaxed) {
            let read = self.seen.fetch_add(lines, Ordering::Relaxed) + lines;
            if read >= self.from && !self.sized.swap(true, Ordering::Relaxed) {
                sink.size(room_for(sink.pending.len() + local.len(), read, total));
            }
        }
    }
}

/// How many records to make room for once `seen` lines have given `records` of them: their share
/// of all lines, with a margin. The share of the first lines is not that of all of them, and a
/// vector that is too small costs a run on disk; one that is too large costs nothing, as the
/// memory is taken only when records go into it. Growing by doubling would end with up to twice
/// the memory of the records.
fn room_for(records: usize, seen: u64, lines: u64) -> usize {
    let share = records as f64 / seen.max(1) as f64;
    ((share * 1.25 + 0.001) * lines as f64) as usize
}

/// The ids a parsing thread has seen: the shared tables are asked only for the others
type Seen = AHashMap<Box<[u8]>, u32>;

/// What the parsing tasks of the second pass share
struct Scan<'a> {
    typed: &'a TypedNodes,
    undefined: u32,
    blank: u32,
}

/// Second pass over one chunk: a record per triple of a node with a class. Gives the number of
/// triples, of skipped lines and of those with a graph label.
fn scan_chunk(
    chunk: &[u8],
    scan: &Scan,
    predicate_ids: &mut Seen,
    datatype_ids: &mut Seen,
    predicates: &Mutex<&mut Interner>,
    types: &Mutex<&mut Types>,
    out: &mut Vec<Record>,
) -> (u64, u64, u64) {
    let (mut triples, mut malformed, mut labelled) = (0, 0, 0);
    for line in Lines::new(chunk) {
        let Some((subject, predicate, object, object_bytes, graph)) = parse_quad(line) else {
            malformed += !is_ignorable(line) as u64;
            continue;
        };
        triples += 1;
        labelled += graph as u64;
        // Nodes without a class have no shape
        let Some(node) = scan.typed.get(node_hash(subject)) else {
            continue;
        };
        let prop = match predicate_ids.get(predicate) {
            Some(id) => *id,
            None => {
                let id = locked(predicates).intern(predicate);
                predicate_ids.insert(predicate.into(), id);
                id
            }
        };
        // The classes of an object with a class are the value types; a blank node is a value of
        // its own kind whatever its classes are
        let value = match object {
            Term::Datatype(datatype) => {
                Value::Hashed { kind: datatype_id(datatype, datatype_ids, types), hash: NODE_HASH_A.hash_one(object_bytes) }
            }
            Term::Blank(_) => Value::Hashed { kind: scan.blank, hash: NODE_HASH_A.hash_one(object_bytes) },
            Term::Iri(_) => {
                let hash = node_hash(object);
                match scan.typed.get(hash) {
                    Some(id) => Value::Node(id),
                    None => Value::Hashed { kind: scan.undefined, hash: hash.0 },
                }
            }
        };
        out.push(Record::new(node, prop, value));
    }
    (triples, malformed, labelled)
}

/// The id of the datatype of a literal
fn datatype_id(datatype: Datatype, seen: &mut Seen, types: &Mutex<&mut Types>) -> u32 {
    let name = match datatype {
        Datatype::Iri(name) => name,
        Datatype::Lang => RDF_LANGSTRING,
        Datatype::Plain => XSD_STRING,
    };
    if let Some(id) = seen.get(name) {
        return *id;
    }
    let id = locked(types).add(name, TypeKind::Datatype);
    seen.insert(name.into(), id);
    id
}

fn bump(support: &mut Vec<(u32, u64)>, kind: u32) {
    match support.binary_search_by_key(&kind, |entry| entry.0) {
        Ok(i) => support[i].1 += 1,
        Err(i) => support.insert(i, (kind, 1)),
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The part of an IRI after the last "/", "#" or ":", fit for a shape name
fn local_name(iri: &[u8]) -> String {
    let start = iri.iter().rposition(|b| matches!(b, b'/' | b'#' | b':')).map(|i| i + 1).unwrap_or(0);
    let local: String = text(&iri[start..])
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.' { c } else { '_' })
        .collect();
    if local.is_empty() { "Class".to_string() } else { local }
}

/// Names in order; a name that occurs more than once gets "_2", "_3", ... from its second use on
fn unique_names(names: impl Iterator<Item = String>) -> Vec<String> {
    let mut seen: AHashMap<String, u32> = AHashMap::new();
    names
        .map(|name| {
            let times = seen.entry(name.clone()).or_default();
            *times += 1;
            if *times == 1 {
                name
            } else {
                format!("{name}_{times}")
            }
        })
        .collect()
}

// ----- // SHAPES // -----

/// The type of a value: the datatype of a literal, the class of a node, a node without a class,
/// or a blank node
#[derive(Clone, Debug, PartialEq, Eq)]
enum ValueKind {
    Datatype(String),
    Class(String),
    Undefined,
    Blank,
}

impl ValueKind {
    fn name(&self) -> &str {
        match self {
            ValueKind::Datatype(iri) | ValueKind::Class(iri) => iri,
            ValueKind::Undefined | ValueKind::Blank => "",
        }
    }

    fn is_unnamed(&self) -> bool {
        matches!(self, ValueKind::Undefined | ValueKind::Blank)
    }
}

#[derive(Clone, Debug)]
struct ValueType {
    /// Nodes of the class with a value of the type
    support: u64,
    kind: ValueKind,
}

impl ValueType {
    fn confidence(&self, instances: u64) -> f64 {
        self.support as f64 / instances as f64
    }
}

#[derive(Clone, Debug)]
struct PropShape {
    predicate: String,
    label: String,
    /// Whether this is the type predicate, written as sh:in without a cardinality
    is_type: bool,
    /// Nodes of the class with the property
    nodes: u64,
    /// Of which with at most one value
    single: u64,
    types: Vec<ValueType>,
}

impl PropShape {
    fn min_count(&self, instances: u64) -> bool {
        self.types.iter().any(|t| t.support == instances)
    }

    fn max_count(&self, rule: MaxCountRule) -> bool {
        match rule {
            MaxCountRule::All => self.single == self.nodes,
            MaxCountRule::Any => self.single > 0,
        }
    }
}

#[derive(Clone, Debug)]
struct NodeShape {
    class: String,
    /// Nodes of the class
    instances: u64,
    label: String,
    props: Vec<PropShape>,
}

/// The extracted shapes: a node shape per class
#[derive(Clone, Debug)]
struct Shapes {
    triples: u64,
    typed_nodes: usize,
    classes: usize,
    records: u64,
    /// Value records that are distinct: a triple that occurs again is one value
    distinct: u64,
    shapes: Vec<NodeShape>,
}

impl Shapes {
    /// QSE's pruning: classes with enough nodes, and the value types with a confidence above
    /// `confidence` and a support above `support`. The type predicate is always kept.
    fn pruned(&self, confidence: f64, support: u64) -> Shapes {
        let enough = |value: u64| if support == 1 { value >= support } else { value > support };
        let mut shapes = Vec::new();
        for shape in &self.shapes {
            if !enough(shape.instances) {
                continue;
            }
            let mut props = Vec::new();
            for prop in &shape.props {
                let types: Vec<ValueType> = prop
                    .types
                    .iter()
                    .filter(|t| prop.is_type || (t.confidence(shape.instances) > confidence && enough(t.support)))
                    .cloned()
                    .collect();
                if !types.is_empty() {
                    props.push(PropShape { types, ..prop.clone() });
                }
            }
            shapes.push(NodeShape { props, ..shape.clone() });
        }
        Shapes { shapes, ..self.clone() }
    }

    /// Every class, predicate and datatype in the shapes
    fn iris(&self) -> impl Iterator<Item = &str> {
        self.shapes.iter().flat_map(|shape| {
            std::iter::once(shape.class.as_str()).chain(shape.props.iter().flat_map(|prop| {
                std::iter::once(prop.predicate.as_str())
                    .chain(prop.types.iter().map(|t| t.kind.name()).filter(|name| !name.is_empty()))
            }))
        })
    }
}

// ----- // OUTPUT // -----

fn write_output(path: &Path, contents: impl FnOnce(&mut Box<dyn Write + Send>) -> io::Result<()>) -> io::Result<()> {
    let mut out = open_writer(&path.to_string_lossy())?;
    contents(&mut out)?;
    out.flush()
}

fn write_class_frequency(out: &mut impl Write, shapes: &Shapes) -> io::Result<()> {
    writeln!(out, "Class,Frequency")?;
    for shape in &shapes.shapes {
        writeln!(out, "{},{}", shape.class, shape.instances)?;
    }
    Ok(())
}

/// The prefixes `required`, one for every namespace of the shapes, with a derived name where the
/// table has none
fn collect_prefixes(shapes: &Shapes, required: &[&str]) -> AHashMap<String, String> {
    let mut prefixes: AHashMap<String, String> = required
        .iter()
        .map(|prefix| {
            let ns = PREFIXES.iter().find(|(name, _)| name == prefix).expect("prefix of the table").1;
            (prefix.to_string(), ns.to_string())
        })
        .collect();
    let mut namespaces: AHashMap<String, usize> = AHashMap::new();
    for iri in shapes.iris() {
        crate::count_ns(iri, &mut namespaces);
    }
    for ns in namespaces.keys() {
        if let Some((prefix, known)) = PREFIXES.iter().find(|(_, known)| ns.starts_with(known)) {
            prefixes.entry(prefix.to_string()).or_insert_with(|| known.to_string());
            continue;
        }
        let name = crate::derive_prefix_name(ns);
        if !name.is_empty() && !prefixes.contains_key(&name) {
            prefixes.insert(name, ns.clone());
        }
    }
    prefixes
}

fn iri(pm: &crate::PrefixMap, iri: &str) -> String {
    let mut buf = String::new();
    pm.format_iri_to_buf(iri, &mut buf);
    buf
}

fn write_prefixes(out: &mut impl Write, prefixes: &AHashMap<String, String>, keyword: &str) -> io::Result<()> {
    let mut sorted: Vec<(&String, &String)> = prefixes.iter().collect();
    sorted.sort();
    for (prefix, ns) in sorted {
        writeln!(out, "{keyword} {prefix}: <{ns}>{}", if keyword == "@prefix" { " ." } else { "" })?;
    }
    Ok(())
}

/// Adds a statement to a subject block; the statements are separated by " ;" and indented
fn statement(block: &mut String, text: &str) {
    block.push_str(" ;\n    ");
    block.push_str(text);
}

fn write_shacl(out: &mut impl Write, shapes: &Shapes, rule: MaxCountRule, note: &str) -> io::Result<()> {
    let prefixes = collect_prefixes(shapes, &["rdf", "sh", "xsd"]);
    let pm = crate::PrefixMap::new(&prefixes, None);
    let shape_of: AHashMap<&str, &str> = shapes.shapes.iter().map(|shape| (shape.class.as_str(), shape.label.as_str())).collect();

    writeln!(out, "# SHACL shapes extracted with tbrdf {VERSION} extract-shapes{note}")?;
    writeln!(
        out,
        "# {} triples; {} nodes with a class in {} classes.",
        shapes.triples, shapes.typed_nodes, shapes.classes
    )?;
    writeln!(out, "# <{SUPPORT}> is the number of nodes of the class with a value of the type and")?;
    writeln!(out, "# <{CONFIDENCE}> the share of the nodes of the class that it is.")?;
    match rule {
        MaxCountRule::All => writeln!(out, "# sh:maxCount 1 is used where every node of the class has at most one value.")?,
        MaxCountRule::Any => writeln!(out, "# sh:maxCount 1 is used where one node of the class has at most one value.")?,
    }
    write_prefixes(out, &prefixes, "@prefix")?;

    for shape in &shapes.shapes {
        let mut block = format!("{} a sh:NodeShape", iri(&pm, &shape.label));
        statement(&mut block, &format!("sh:targetClass {}", iri(&pm, &shape.class)));
        statement(&mut block, &format!("<{SUPPORT}> {}", shape.instances));
        if !shape.props.is_empty() {
            let labels: Vec<String> = shape.props.iter().map(|prop| iri(&pm, &prop.label)).collect();
            statement(&mut block, &format!("sh:property {}", labels.join(" ,\n        ")));
        }
        writeln!(out, "\n{block} .")?;

        for prop in &shape.props {
            let annotations = |t: &ValueType| {
                format!("<{SUPPORT}> {} ; <{CONFIDENCE}> \"{:.4}\"^^xsd:double", t.support, t.confidence(shape.instances))
            };
            let mut block = format!("{} a sh:PropertyShape", iri(&pm, &prop.label));
            statement(&mut block, &format!("sh:path {}", iri(&pm, &prop.predicate)));
            match prop.types.as_slice() {
                // The value of a type triple is the class of the shape
                _ if prop.is_type => {
                    statement(&mut block, &format!("sh:in ( {} )", iri(&pm, &shape.class)));
                    statement(&mut block, &format!("<{SUPPORT}> {}", prop.types[0].support));
                    statement(&mut block, &format!("<{CONFIDENCE}> \"{:.4}\"^^xsd:double", prop.types[0].confidence(shape.instances)));
                }
                [] => {}
                [one] => {
                    for term in value_statements(&one.kind, &pm, &shape_of) {
                        statement(&mut block, &term);
                    }
                    statement(&mut block, &format!("<{SUPPORT}> {}", one.support));
                    statement(&mut block, &format!("<{CONFIDENCE}> \"{:.4}\"^^xsd:double", one.confidence(shape.instances)));
                }
                many => {
                    let members: Vec<String> = many
                        .iter()
                        .map(|t| {
                            format!("{} ; {}", value_statements(&t.kind, &pm, &shape_of).join(" ; "), annotations(t))
                        })
                        .collect();
                    statement(&mut block, &format!("sh:or (\n        [ {} ]\n    )", members.join(" ]\n        [ ")));
                }
            }
            if !prop.is_type {
                if prop.min_count(shape.instances) {
                    statement(&mut block, "sh:minCount 1");
                }
                if prop.max_count(rule) {
                    statement(&mut block, "sh:maxCount 1");
                }
            }
            writeln!(out, "\n{block} .")?;
        }
    }
    Ok(())
}

/// The sh:class, sh:datatype or sh:nodeKind of a value type, with sh:node where the class has a shape
fn value_statements(kind: &ValueKind, pm: &crate::PrefixMap, shape_of: &AHashMap<&str, &str>) -> Vec<String> {
    match kind {
        ValueKind::Datatype(datatype) => {
            vec![format!("sh:datatype {}", iri(pm, datatype)), "sh:nodeKind sh:Literal".to_string()]
        }
        ValueKind::Class(class) => {
            let mut terms = vec![format!("sh:class {}", iri(pm, class)), "sh:nodeKind sh:IRI".to_string()];
            if let Some(label) = shape_of.get(class.as_str()) {
                terms.push(format!("sh:node {}", iri(pm, label)));
            }
            terms
        }
        ValueKind::Undefined => vec!["sh:nodeKind sh:IRI".to_string()],
        ValueKind::Blank => vec!["sh:nodeKind sh:BlankNode".to_string()],
    }
}

/// The value expression of one value type in ShExC
fn value_expression(kind: &ValueKind, pm: &crate::PrefixMap, shape_of: &AHashMap<&str, &str>) -> String {
    match kind {
        ValueKind::Datatype(datatype) => iri(pm, datatype),
        ValueKind::Class(class) => match shape_of.get(class.as_str()) {
            // A class set in brackets: pyshexc does not accept "IRI [ <class> ]"
            Some(label) => format!("IRI@{}", iri(pm, label)),
            None => format!("[ {} ]", iri(pm, class)),
        },
        ValueKind::Undefined => "IRI".to_string(),
        ValueKind::Blank => "BNODE".to_string(),
    }
}

/// The value expression of all the value types of a property when one triple constraint can hold
/// them: an OR of shape references, or of datatypes. A datatype list in brackets would be a set of
/// allowed values to pyshex. None when the types are not all of one kind, or a class occurs next
/// to a node without one or to a blank node: those need a group of alternatives on one predicate,
/// which pyshex matches by trying every split of the values and never finishes on a node with
/// thousands.
fn shared_expression(types: &[ValueType], pm: &crate::PrefixMap, shape_of: &AHashMap<&str, &str>) -> Option<String> {
    let is_datatype = |kind: &ValueKind| matches!(kind, ValueKind::Datatype(_));
    let is_class = |kind: &ValueKind| matches!(kind, ValueKind::Class(_));
    if !(types.iter().all(|t| is_datatype(&t.kind)) || types.iter().all(|t| is_class(&t.kind))) {
        return None;
    }
    let alternatives = types
        .iter()
        .map(|t| -> Option<String> {
            match &t.kind {
                ValueKind::Datatype(datatype) => Some(iri(pm, datatype)),
                ValueKind::Class(class) => Some(format!("@{}", iri(pm, shape_of.get(class.as_str())?))),
                _ => unreachable!("only datatypes or only classes"),
            }
        })
        .collect::<Option<Vec<_>>>()?;
    Some(format!("( {} )", alternatives.join(" OR ")))
}

fn write_shex(out: &mut impl Write, shapes: &Shapes, rule: MaxCountRule, note: &str) -> io::Result<()> {
    let prefixes = collect_prefixes(shapes, &["rdf"]);
    let pm = crate::PrefixMap::new(&prefixes, None);
    let shape_of: AHashMap<&str, &str> = shapes.shapes.iter().map(|shape| (shape.class.as_str(), shape.label.as_str())).collect();

    writeln!(out, "# ShEx schema extracted with tbrdf {VERSION} extract-shapes{note}")?;
    writeln!(out, "# {} triples; {} nodes with a class in {} shapes.", shapes.triples, shapes.typed_nodes, shapes.shapes.len())?;
    if note.is_empty() {
        writeln!(out, "# Every property and value type of the data is listed, so every node of it conforms.")?;
    }
    writeln!(out, "# EXTRA rdf:type lets a node have classes besides the one of its shape.")?;
    writeln!(out, "# Cardinality: none = exactly one, ? = 0..1, + = one or more, * = zero or more.")?;
    writeln!(out, "# A property's comment gives how many of the shape's nodes have it and, per value type, how many have such a value.")?;
    write_prefixes(out, &prefixes, "PREFIX")?;

    for shape in &shapes.shapes {
        writeln!(out, "\n{} EXTRA rdf:type {{", iri(&pm, &shape.label))?;
        for prop in &shape.props {
            let path = iri(&pm, &prop.predicate);
            let mut constraint = if prop.is_type {
                format!("rdf:type [ {} ]", iri(&pm, &shape.class))
            } else if prop.types.len() == 1 {
                format!("{path} {}", value_expression(&prop.types[0].kind, &pm, &shape_of))
            } else if let Some(expression) = shared_expression(&prop.types, &pm, &shape_of) {
                format!("{path} {expression}")
            } else {
                let alternatives: Vec<String> = prop
                    .types
                    .iter()
                    .map(|t| format!("{path} {}", value_expression(&t.kind, &pm, &shape_of)))
                    .collect();
                format!("( {} )", alternatives.join(" | "))
            };
            let min_count = prop.min_count(shape.instances);
            let max_count = prop.max_count(rule);
            if !prop.is_type {
                if let Some(cardinality) = match (min_count, max_count) {
                    (true, true) => None,
                    (true, false) => Some("+"),
                    (false, true) => Some("?"),
                    (false, false) => Some("*"),
                } {
                    constraint.push(' ');
                    constraint.push_str(cardinality);
                }
            }
            // With one value type, its support is the number of nodes with the property; a pruned
            // property may also have values of a type that is not listed
            let single = prop.types.len() == 1;
            let with_property = if single { prop.types[0].support } else { prop.nodes };
            let share = 100.0 * with_property as f64 / shape.instances as f64;
            let mut comment = format!("{with_property} of {} nodes ({share:.1}%)", shape.instances);
            if !single {
                let types: Vec<String> = prop
                    .types
                    .iter()
                    .map(|t| {
                        let name = if t.kind.is_unnamed() {
                            value_expression(&t.kind, &pm, &shape_of)
                        } else {
                            iri(&pm, t.kind.name())
                        };
                        format!("{name} ({})", t.support)
                    })
                    .collect();
                comment.push_str(&format!("; values {}", types.join(", ")));
            }
            writeln!(out, "    {constraint} ;    # {comment}")?;
        }
        writeln!(out, "}}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use std::io::Cursor;

    const TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
    const SHAPES: &str = "http://shaclshapes.org/";
    const PERSON: &str = "http://ex.org/Person";
    const EMPLOYEE: &str = "http://ex.org/Employee";
    const STRING: &str = "http://www.w3.org/2001/XMLSchema#string";

    /// Three people, one of them also an employee, and a name of a node without a class
    const PEOPLE: &str = r#"
<http://ex.org/a> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Person> .
<http://ex.org/a> <http://ex.org/name> "Alice" .
<http://ex.org/a> <http://ex.org/knows> <http://ex.org/b> .
<http://ex.org/a> <http://ex.org/knows> <http://ex.org/c> .
<http://ex.org/b> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Person> .
<http://ex.org/b> <http://ex.org/name> "Bob"@en .
<http://ex.org/b> <http://ex.org/knows> <http://ex.org/x> .
<http://ex.org/c> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Person> .
<http://ex.org/c> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Employee> .
<http://ex.org/c> <http://ex.org/age> "30"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex.org/c> <http://ex.org/name> "C" .
<http://ex.org/d> <http://ex.org/name> "Dan" .
"#;

    fn shapes_of(ntriples: &str) -> Shapes {
        shapes_typed(ntriples, TYPE)
    }

    fn shapes_typed(ntriples: &str, type_predicate: &str) -> Shapes {
        shapes_from(&[ntriples], type_predicate, usize::MAX)
    }

    /// An opener for texts that stand in for files named by their number
    fn opener(texts: Vec<Vec<u8>>) -> impl Fn(&str) -> io::Result<Box<dyn Read + Send>> {
        move |name: &str| -> io::Result<Box<dyn Read + Send>> { Ok(Box::new(Cursor::new(texts[name.parse::<usize>().expect("a number")].clone()))) }
    }

    /// The shapes of texts that stand in for files, with a budget of records that may stay in
    /// memory; the runs on disk are removed at the end
    fn shapes_from(texts: &[&str], type_predicate: &str, budget: usize) -> Shapes {
        let open = opener(texts.iter().map(|text| text.as_bytes().to_vec()).collect());
        let names: Vec<String> = (0..texts.len()).map(|n| n.to_string()).collect();
        let mut extraction = Extraction::new(type_predicate.as_bytes());
        extraction.read_types(&names, 2, &open).unwrap();
        locked(&mut extraction.records).set_budget(budget);
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        let given = std::env::temp_dir().join(format!("tbrdf_shapes_runs_{}_{}", std::process::id(), CALLS.fetch_add(1, Ordering::Relaxed)));
        let given = given.to_string_lossy().into_owned();
        let scratch = Scratch { given: Some(given.as_str()), output_dir: "", name: "test", ram_gb: 4.0, taken: 0 };
        extraction.read_constraints(&names, 2, &open, &scratch).unwrap();
        let shapes = extraction.finish(SHAPES).unwrap();
        let runs = std::path::Path::new(&given).join(format!("test.{}-runs", std::process::id()));
        assert!(!runs.exists(), "the runs are removed at the end");
        let _ = std::fs::remove_dir(&given);
        shapes
    }

    /// The SHACL of shapes as text, to compare two of them
    fn shacl(shapes: &Shapes) -> Vec<u8> {
        let mut out = Vec::new();
        write_shacl(&mut out, shapes, MaxCountRule::All, "").unwrap();
        out
    }

    /// The property shape of a class for a predicate
    fn prop<'a>(shapes: &'a Shapes, class: &str, predicate: &str) -> &'a PropShape {
        &shapes
            .shapes
            .iter()
            .find(|shape| shape.class == class)
            .expect("class")
            .props
            .iter()
            .find(|prop| prop.predicate == predicate)
            .expect("predicate")
    }

    /// The value types of a property with their support
    fn supports(prop: &PropShape) -> Vec<(ValueKind, u64)> {
        prop.types.iter().map(|t| (t.kind.clone(), t.support)).collect()
    }

    fn datatype(iri: &str) -> ValueKind {
        ValueKind::Datatype(iri.to_string())
    }

    fn class(iri: &str) -> ValueKind {
        ValueKind::Class(iri.to_string())
    }

    fn predicates<'a>(shapes: &'a Shapes, class: &str) -> Vec<&'a str> {
        shapes
            .shapes
            .iter()
            .find(|shape| shape.class == class)
            .expect("class")
            .props
            .iter()
            .map(|prop| prop.predicate.as_str())
            .collect()
    }

    /// A parsed line as text, with the bytes of its object in brackets
    fn show(line: &str) -> String {
        let term = |term: Term| match term {
            Term::Iri(iri) => text(iri),
            Term::Blank(label) => format!("_:{}", text(label)),
            Term::Datatype(Datatype::Iri(iri)) => text(iri),
            Term::Datatype(Datatype::Lang) => "rdf:langString".to_string(),
            Term::Datatype(Datatype::Plain) => "xsd:string".to_string(),
        };
        match parse_line(line.as_bytes()) {
            Some((subject, predicate, object, bytes)) => {
                format!("({} {} {})[{}]", term(subject), text(predicate), term(object), text(bytes))
            }
            None => "None".to_string(),
        }
    }

    #[test]
    fn lines() {
        assert_eq!(show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> ."), "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]");
        assert_eq!(show("_:a <http://ex.org/p> _:b ."), "(_:a http://ex.org/p _:b)[_:b]");
        assert_eq!(
            show(r#"<http://ex.org/a> <http://ex.org/p> "30"^^<http://www.w3.org/2001/XMLSchema#integer> ."#),
            "(http://ex.org/a http://ex.org/p http://www.w3.org/2001/XMLSchema#integer)[\"30\"^^<http://www.w3.org/2001/XMLSchema#integer>]"
        );
        assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "Bob"@en ."#), "(http://ex.org/a http://ex.org/p rdf:langString)[\"Bob\"@en]");
        assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "Alice" ."#), "(http://ex.org/a http://ex.org/p xsd:string)[\"Alice\"]");
        // Quotes and backslashes inside a literal
        assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "say \"hi\"" ."#), r#"(http://ex.org/a http://ex.org/p xsd:string)["say \"hi\""]"#);
        assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "C:\\" ."#), r#"(http://ex.org/a http://ex.org/p xsd:string)["C:\\"]"#);
        assert!(show("\t <http://ex.org/a> <http://ex.org/p> <http://ex.org/b> .\r\n").starts_with("(http://ex.org/a"));
        // N-Quads: the graph label is dropped, be it an IRI or a blank node
        assert_eq!(show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> <http://ex.org/g> ."), "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]");
        assert_eq!(show("<http://ex.org/a> <http://ex.org/p> _:b _:g ."), "(http://ex.org/a http://ex.org/p _:b)[_:b]");
        assert_eq!(show("<http://ex.org/a> <http://ex.org/p> \"Alice\" <http://ex.org/g> . # in a graph"), "(http://ex.org/a http://ex.org/p xsd:string)[\"Alice\"]");
        assert_eq!(
            show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> . # comment"),
            "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]"
        );
        for line in ["", "# a comment", "this is not RDF", r#"<http://ex.org/a> <http://ex.org/p> "unterminated ."#, "<http://ex.org/a> <http://ex.org/p> 5 .", r#"<http://ex.org/a> "a literal predicate" <http://ex.org/b> ."#, r#"<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> ; <http://ex.org/q> <http://ex.org/c> ."#,
            r#"<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> "a literal is no graph" ."#,
            "<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> <http://ex.org/g> <http://ex.org/h> ."] {
            assert_eq!(show(line), "None", "{line}");
        }
    }

    #[test]
    fn typed_nodes() {
        let a = node_hash(Term::Iri(b"http://ex.org/a"));
        let mut nodes = TypedNodes::new();
        nodes.add(a, 7);
        nodes.add(a, 7); // the same type triple again
        nodes.add(a, 9);
        nodes.add(node_hash(Term::Blank(b"a")), 9); // not the IRI with the same label
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes.classes(), 2);
        assert_eq!(nodes.classes_of(nodes.get(a).unwrap()), [7, 9]);
        assert_eq!(nodes.class_nodes, [0, 0, 0, 0, 0, 0, 0, 1, 0, 2]);
    }

    #[test]
    fn support_and_cardinality() {
        let shapes = shapes_of(PEOPLE);
        assert_eq!((shapes.triples, shapes.typed_nodes, shapes.classes), (12, 3, 2));
        let classes: Vec<&str> = shapes.shapes.iter().map(|shape| shape.class.as_str()).collect();
        assert_eq!(classes, [EMPLOYEE, PERSON]);
        let person = &shapes.shapes[1];
        assert_eq!((person.label.as_str(), person.instances), ("http://shaclshapes.org/PersonShape", 3));

        let type_ = prop(&shapes, PERSON, TYPE);
        assert!(type_.is_type);
        assert_eq!(type_.label, "http://shaclshapes.org/instanceTypePersonShapeProperty");
        assert_eq!(supports(type_), [(class(PERSON), 3)]);

        let name = prop(&shapes, PERSON, "http://ex.org/name");
        assert_eq!(
            supports(name),
            [(datatype("http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"), 1), (datatype(STRING), 2)]
        );
        assert_eq!((name.nodes, name.single), (3, 3));
        assert!(!name.min_count(3)); // two of the three people have a plain name
        assert!(name.max_count(MaxCountRule::All));

        // a knows two people, b one node without a class
        let knows = prop(&shapes, PERSON, "http://ex.org/knows");
        assert_eq!(supports(knows), [(class(EMPLOYEE), 1), (class(PERSON), 1), (ValueKind::Undefined, 1)]);
        assert_eq!((knows.nodes, knows.single), (2, 1));
        assert!(!knows.min_count(3));
        assert!(!knows.max_count(MaxCountRule::All));
        assert!(knows.max_count(MaxCountRule::Any));

        let age = prop(&shapes, EMPLOYEE, "http://ex.org/age");
        assert_eq!(supports(age), [(datatype("http://www.w3.org/2001/XMLSchema#integer"), 1)]);
        assert!(age.min_count(1) && age.max_count(MaxCountRule::All));
        assert!(!prop(&shapes, PERSON, "http://ex.org/age").min_count(3));
    }

    #[test]
    fn a_value_counts_once_whatever_the_classes_of_its_object() {
        // o1 has one class and o2 three; each occurs twice, as in two input files
        let shapes = shapes_of(&format!(
            r#"<http://ex.org/d> <{TYPE}> <http://ex.org/Dataset> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o2> .
<http://ex.org/o1> <{TYPE}> <http://ex.org/A> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/B> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/A> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/C> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o2> ."#
        ));
        let part = prop(&shapes, "http://ex.org/Dataset", "http://ex.org/part");
        assert_eq!(
            supports(part),
            [(class("http://ex.org/A"), 1), (class("http://ex.org/B"), 1), (class("http://ex.org/C"), 1)]
        );
        assert_eq!((part.nodes, part.single), (1, 0));
    }

    #[test]
    fn a_triple_that_occurs_again_is_the_same_value() {
        let shapes = shapes_of(&format!(
            r#"<http://ex.org/a> <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/name> "A" .
<http://ex.org/a> <http://ex.org/name> "A" .
<http://ex.org/a> <http://ex.org/age> "1" .
<http://ex.org/a> <http://ex.org/age> "2" .
<http://ex.org/a> <{TYPE}> <{PERSON}> ."#
        ));
        assert_eq!(shapes.shapes[0].instances, 1);
        let name = prop(&shapes, PERSON, "http://ex.org/name");
        assert_eq!(supports(name), [(datatype(STRING), 1)]);
        assert_eq!((name.nodes, name.single), (1, 1));
        assert!(name.min_count(1) && name.max_count(MaxCountRule::All));
        let age = prop(&shapes, PERSON, "http://ex.org/age");
        assert_eq!((age.nodes, age.single), (1, 0)); // two literals with one datatype are two values
        assert!(!age.max_count(MaxCountRule::All));
    }

    #[test]
    fn values_are_told_apart_by_their_bytes() {
        let shapes = shapes_of(&format!(
            r#"<http://ex.org/a> <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/name> "A" .
<http://ex.org/a> <http://ex.org/name> "A"@en .
<http://ex.org/a> <http://ex.org/name> "A"^^<{STRING}> .
<http://ex.org/a> <http://ex.org/name> "A"^^<{STRING}> .
<http://ex.org/a> <http://ex.org/doc> <http://ex.org/x> .
<http://ex.org/a> <http://ex.org/doc> <http://ex.org/x> .
<http://ex.org/a> <http://ex.org/doc> <http://ex.org/y> .
_:b <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/doc> _:b .
<http://ex.org/a> <http://ex.org/doc> _:b ."#
        ));
        let name = prop(&shapes, PERSON, "http://ex.org/name");
        assert_eq!(supports(name), [(datatype("http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"), 1), (datatype(STRING), 1)]);
        assert_eq!((name.nodes, name.single), (1, 0)); // "A", "A"@en and "A"^^xsd:string are three values
        let doc = prop(&shapes, PERSON, "http://ex.org/doc");
        // One node: every type of its values has the support 1
        assert_eq!(supports(doc), [(ValueKind::Undefined, 1), (ValueKind::Blank, 1)]);
        assert_eq!((doc.nodes, doc.single), (1, 0)); // x, y and _:b are three values
    }

    #[test]
    fn blank_nodes_and_nodes_without_a_class() {
        let shapes = shapes_of(&format!(
            r#"_:b1 <{TYPE}> <{PERSON}> .
_:b1 <http://ex.org/doc> _:b2 .
<http://ex.org/a> <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/doc> "12:30" .
<http://ex.org/x> <http://ex.org/doc> <http://ex.org/y> ."#
        ));
        let doc = prop(&shapes, PERSON, "http://ex.org/doc");
        // A plain literal with a colon is a literal; the triple of the node without a class is not counted
        assert_eq!(supports(doc), [(datatype(STRING), 1), (ValueKind::Blank, 1)]);
    }

    #[test]
    fn another_type_predicate() {
        let shapes = shapes_typed(
            r#"<http://ex.org/a> <http://ex.org/kind> <http://ex.org/Person> .
<http://ex.org/a> <http://ex.org/name> "A" ."#,
            "http://ex.org/kind",
        );
        assert_eq!(shapes.classes, 1);
        assert!(prop(&shapes, PERSON, "http://ex.org/kind").is_type);
        assert_eq!(supports(prop(&shapes, PERSON, "http://ex.org/name")), [(datatype(STRING), 1)]);
    }

    #[test]
    fn classes_with_the_same_local_name_get_their_own_shape() {
        let shapes = shapes_of(&format!(
            r#"<http://gbol.life/0.1/g> <{TYPE}> <http://gbol.life/0.1/Sample> .
<http://gbol.life/0.1/g> <http://gbol.life/0.1/genome> "x" .
<http://jermontology.org/ontology/JERMOntology#s> <{TYPE}> <http://jermontology.org/ontology/JERMOntology#Sample> ."#
        ));
        let labels: Vec<&str> = shapes.shapes.iter().map(|shape| shape.label.as_str()).collect();
        assert_eq!(labels, ["http://shaclshapes.org/SampleShape", "http://shaclshapes.org/SampleShape_2"]);
        assert_eq!(predicates(&shapes, "http://gbol.life/0.1/Sample"), ["http://gbol.life/0.1/genome", TYPE]);
        assert_eq!(predicates(&shapes, "http://jermontology.org/ontology/JERMOntology#Sample"), [TYPE]);
    }

    #[test]
    fn pruning() {
        let shapes = shapes_of(PEOPLE);
        let common = shapes.pruned(0.5, 1);
        assert_eq!(predicates(&common, PERSON), ["http://ex.org/name", TYPE]);
        assert_eq!(supports(prop(&common, PERSON, "http://ex.org/name")), [(datatype(STRING), 2)]);
        assert_eq!(predicates(&common, EMPLOYEE), ["http://ex.org/age", "http://ex.org/name", TYPE]);

        // A support above 2 leaves the three people only their type, and leaves the employee out
        let large = shapes.pruned(0.0, 2);
        assert_eq!(predicates(&large, PERSON), [TYPE]);
        assert_eq!(large.shapes.len(), 1);
    }

    #[test]
    fn shacl_output() {
        let mut all = Vec::new();
        write_shacl(&mut all, &shapes_of(PEOPLE), MaxCountRule::All, "").unwrap();
        let ttl = String::from_utf8(all).unwrap();
        assert!(ttl.starts_with(&format!(
            "# SHACL shapes extracted with tbrdf {VERSION} extract-shapes\n# 12 triples; 3 nodes with a class in 2 classes.\n"
        )));
        assert!(ttl.contains("@prefix exorg: <http://ex.org/> .\n@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n@prefix sh: <http://www.w3.org/ns/shacl#> .\n@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n"));
        assert!(ttl.contains(
            r#"
<http://shaclshapes.org/PersonShape> a sh:NodeShape ;
    sh:targetClass exorg:Person ;
    <http://shaclshapes.org/support> 3 ;
    sh:property <http://shaclshapes.org/agePersonShapeProperty> ,
        <http://shaclshapes.org/knowsPersonShapeProperty> ,
        <http://shaclshapes.org/namePersonShapeProperty> ,
        <http://shaclshapes.org/instanceTypePersonShapeProperty> .
"#
        ));
        assert!(ttl.contains(
            r#"
<http://shaclshapes.org/ageEmployeeShapeProperty> a sh:PropertyShape ;
    sh:path exorg:age ;
    sh:datatype xsd:integer ;
    sh:nodeKind sh:Literal ;
    <http://shaclshapes.org/support> 1 ;
    <http://shaclshapes.org/confidence> "1.0000"^^xsd:double ;
    sh:minCount 1 ;
    sh:maxCount 1 .
"#
        ));
        assert!(ttl.contains(
            r#"
<http://shaclshapes.org/instanceTypePersonShapeProperty> a sh:PropertyShape ;
    sh:path rdf:type ;
    sh:in ( exorg:Person ) ;
    <http://shaclshapes.org/support> 3 ;
    <http://shaclshapes.org/confidence> "1.0000"^^xsd:double .
"#
        ));
        assert!(ttl.contains(
            r#"sh:or (
        [ sh:datatype rdf:langString ; sh:nodeKind sh:Literal ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]
        [ sh:datatype xsd:string ; sh:nodeKind sh:Literal ; <http://shaclshapes.org/support> 2 ; <http://shaclshapes.org/confidence> "0.6667"^^xsd:double ]
    ) ;
    sh:maxCount 1 ."#
        ));
        assert!(ttl.contains(
            r#"[ sh:class exorg:Employee ; sh:nodeKind sh:IRI ; sh:node <http://shaclshapes.org/EmployeeShape> ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]
        [ sh:class exorg:Person ; sh:nodeKind sh:IRI ; sh:node <http://shaclshapes.org/PersonShape> ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]
        [ sh:nodeKind sh:IRI ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]"#
        ));
        assert_eq!(ttl.matches("\n    sh:maxCount 1").count(), 4);

        // QSE's rule adds knows: one of its two nodes has a single value
        let mut any = Vec::new();
        write_shacl(&mut any, &shapes_of(PEOPLE), MaxCountRule::Any, "").unwrap();
        assert_eq!(String::from_utf8(any).unwrap().matches("\n    sh:maxCount 1").count(), 5);
    }

    #[test]
    fn shex_output() {
        let mut out = Vec::new();
        write_shex(&mut out, &shapes_of(PEOPLE), MaxCountRule::All, "").unwrap();
        let shex = String::from_utf8(out).unwrap();
        assert!(shex.contains(
            r#"PREFIX exorg: <http://ex.org/>
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>

<http://shaclshapes.org/EmployeeShape> EXTRA rdf:type {
    exorg:age xsd:integer ;    # 1 of 1 nodes (100.0%)
    exorg:name xsd:string ;    # 1 of 1 nodes (100.0%)
    rdf:type [ exorg:Employee ] ;    # 1 of 1 nodes (100.0%)
}
"#
        ));
        assert!(shex.contains(
            r#"    exorg:name ( rdf:langString OR xsd:string ) ? ;    # 3 of 3 nodes (100.0%); values rdf:langString (1), xsd:string (2)
"#
        ));
        assert!(shex.contains(
            r#"    ( exorg:knows IRI@<http://shaclshapes.org/EmployeeShape> | exorg:knows IRI@<http://shaclshapes.org/PersonShape> | exorg:knows IRI ) * ;    # 2 of 3 nodes (66.7%); values exorg:Employee (1), exorg:Person (1), IRI (1)
"#
        ));
        assert!(shex.contains(r#"    exorg:age xsd:integer ? ;    # 1 of 3 nodes (33.3%)"#));
    }

    #[test]
    fn several_classes_of_one_property_are_an_or_of_shape_references() {
        let shapes = shapes_of(&format!(
            r#"<http://ex.org/d> <{TYPE}> <http://ex.org/Dataset> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o2> .
<http://ex.org/o1> <{TYPE}> <http://ex.org/A> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/B> .
<http://ex.org/d> <http://ex.org/doc> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/doc> <http://ex.org/x> ."#
        ));
        let mut out = Vec::new();
        write_shex(&mut out, &shapes, MaxCountRule::All, "").unwrap();
        let shex = String::from_utf8(out).unwrap();
        assert!(shex.contains(
            "    exorg:part ( @<http://shaclshapes.org/AShape> OR @<http://shaclshapes.org/BShape> ) + ;"
        ));
        // A class next to a node without one is a group of alternatives
        assert!(shex.contains("    ( exorg:doc IRI@<http://shaclshapes.org/AShape> | exorg:doc IRI ) + ;"));
    }

    #[test]
    fn files_gzip_and_pruning() {
        let dir = std::env::temp_dir().join(format!("tbrdf_shapes_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let plain = dir.join("people.nt");
        std::fs::write(&plain, PEOPLE).unwrap();
        let gz = dir.join("extra.nt.gz");
        let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(format!("<http://ex.org/e> <{TYPE}> <{EMPLOYEE}> .\n").as_bytes()).unwrap();
        std::fs::write(&gz, encoder.finish().unwrap()).unwrap();

        extract_shapes(&ExtractOptions {
            inputs: vec![plain.to_string_lossy().into_owned(), gz.to_string_lossy().into_owned()],
            output_dir: dir.join("out").to_string_lossy().into_owned(),
            name: None,
            format: "both".to_string(),
            prune: Some((0.5, 1)),
            max_count_rule: "all".to_string(),
            type_predicate: TYPE.to_string(),
            shape_namespace: SHAPES.to_string(),
            ram_gb: 4.0,
            scratch_dir: None,
            verbose: false,
        })
        .unwrap();

        let read = |file: &str| std::fs::read_to_string(dir.join("out").join(file)).unwrap();
        // The output files are named after the first input file
        assert_eq!(read("people_classFrequency.csv"), "Class,Frequency\nhttp://ex.org/Employee,2\nhttp://ex.org/Person,3\n");
        assert!(read("people_shapes.ttl").contains("<http://shaclshapes.org/support> 2 ;"));
        assert!(read("people_shapes.shex").contains("    exorg:age xsd:integer ? ;"));
        let pruned = read("people_shapes_c0.5_s1.shex");
        assert!(pruned.starts_with(&format!(
            "# ShEx schema extracted with tbrdf {VERSION} extract-shapes Pruned: only value types with a confidence above 0.5 are listed.\n"
        )));
        assert_eq!(pruned.matches(" EXTRA rdf:type {").count(), 2);
        assert!(read("people_shapes_c0.5_s1.ttl").contains("sh:datatype xsd:string ;\n    sh:nodeKind sh:Literal ;"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn blocks_end_on_line_breaks() {
        let text: Vec<u8> = (0..300).flat_map(|i| format!("{i:04}\n").into_bytes()).collect();
        let mut joined = Vec::new();
        for chunk in chunks(&mut Cursor::new(text.clone()), 7).map(Result::unwrap) {
            assert!(chunk.ends_with(b"\n"));
            assert!(Lines::new(&chunk).all(|line| line.len() == 4));
            joined.extend(chunk);
        }
        assert_eq!(joined, text);
    }

    #[test]
    fn blocks_with_long_lines_and_without_a_final_line_break() {
        let mut text: Vec<u8> = Vec::new();
        for i in 0..50 {
            text.extend_from_slice(format!("short{i}\n{}\n", "x".repeat(10_000 + i)).as_bytes());
        }
        text.extend_from_slice(b"last line without a line break");
        let mut blocks = Blocks::new(Cursor::new(text.clone()), 64);
        let (mut joined, mut lines): (Vec<u8>, Vec<String>) = (Vec::new(), Vec::new());
        while let Some(block) = blocks.next_block().unwrap() {
            assert!(block.ends_with(b"\n") || block.ends_with(b"line break"));
            assert!(block.len() >= 64 || block.len() == 7 || block.len() == 8);
            lines.extend(Lines::new(block).map(|line| String::from_utf8_lossy(line).into_owned()));
            joined.extend_from_slice(block);
        }
        assert_eq!(joined, text);
        assert_eq!(lines.len(), 101);
        assert_eq!(lines[1].len(), 10_000);
        assert_eq!(lines[99].len(), 10_049);
        assert_eq!(lines[100], "last line without a line break");
        assert!(Blocks::new(Cursor::new(Vec::new()), 64).next_block().unwrap().is_none());
    }

    #[test]
    fn files_that_repeat_triples() {
        // The second file repeats a triple of the first and adds one
        let first = format!("<http://ex.org/a> <{TYPE}> <{PERSON}> .\n<http://ex.org/a> <http://ex.org/name> \"A\" .\n");
        let second = format!("<http://ex.org/a> <http://ex.org/name> \"A\" .\n<http://ex.org/a> <http://ex.org/knows> <http://ex.org/b> .\n");
        let shapes = shapes_from(&[&first, &second], TYPE, usize::MAX);
        assert_eq!(shapes.triples, 4);
        assert_eq!(shapes.records, 4);
        let name = prop(&shapes, PERSON, "http://ex.org/name");
        assert_eq!((name.nodes, name.single), (1, 1));
        assert_eq!(supports(name), [(datatype(STRING), 1)]);

        // The same when the records are sorted into runs of a few records each
        let in_runs = shapes_from(&[&first, &second], TYPE, 3);
        assert_eq!((in_runs.records, in_runs.distinct), (4, 3));
        assert_eq!(shacl(&in_runs), shacl(&shapes));
    }

    #[test]
    fn the_record_vector_is_sized_from_the_first_lines() {
        // The share of all lines, with a margin of a quarter
        let room = room_for(996_000, 1_000_000, 40_000_000);
        assert!((49_839_000..=49_841_000).contains(&room), "{room}");
        let room = room_for(2_000_000, 4_000_000, 10_000_000);
        assert!((6_259_900..=6_260_100).contains(&room), "{room}");
        assert!(room_for(0, 4_000_000, 10_000_000) < 10_100);
    }

    #[test]
    fn a_chunk_that_does_not_fit_waits_for_a_run() {
        let zero = Record { node: 0, prop: 0, value: 0 };
        let records = |n: u64| (0..n).map(|value| Record { value, ..zero }).collect::<Vec<Record>>();
        // Counts the lines of a chunk, sizes the vector once, and takes the chunk
        fn add(sizing: &Sizing, sink: &mut RecordSink, local: &[Record], lines: u64, total: u64) -> (bool, bool) {
            sizing.count(sink, local, lines, total);
            sink.take(local)
        }
        let few = records(100);
        let some = records(400);
        // Before the size is known nothing waits: a chunk goes in whatever the vector holds
        let mut sink = RecordSink::default();
        sink.set_budget(1_000);
        assert_eq!(sink.take(&few), (false, false));
        assert_eq!(sink.take(&few), (false, false));
        assert_eq!((sink.pending.len(), sink.limit), (200, None));
        // A budget of 2,000,000 records: a run is due from 1,000,000. Sized for what the first
        // lines show, 400 records of 1,000 lines out of a million: 501,000 records
        let sizing = Sizing { from: 1, ..Sizing::new() };
        let mut sink = RecordSink::default();
        sink.set_budget(2_000_000);
        assert_eq!(add(&sizing, &mut sink, &some, 1_000, 1_000_000), (false, false));
        assert_eq!((sink.limit, sink.pending.capacity(), sink.pending.len()), (Some(501_000), 501_000, 400));
        // Full: the chunk waits, and the records are due for a run. The vector is not grown
        sink.pending.extend(std::iter::repeat_n(zero, 500_600));
        assert_eq!(add(&sizing, &mut sink, &some, 1, 1_000_000), (true, true));
        assert_eq!((sink.pending.len(), sink.pending.capacity()), (501_000, 501_000));
        // After the run the chunk goes in, into a vector of the same size
        sink.pending.clear();
        assert_eq!(add(&sizing, &mut sink, &some, 1, 1_000_000), (false, false));
        assert_eq!((sink.pending.len(), sink.pending.capacity()), (400, 501_000));

        // Little in the first lines, 100 records of 1,000: an eighth of the budget at least
        let sizing = Sizing { from: 1, ..Sizing::new() };
        let mut sink = RecordSink::default();
        sink.set_budget(2_000_000);
        assert_eq!(add(&sizing, &mut sink, &few, 1_000, 1_000_000), (false, false));
        assert_eq!((sink.limit, sink.pending.capacity()), (Some(250_000), 250_000));

        // A budget of 1,000 records: a run is due from half of it, and with every chunk after
        let sizing = Sizing { from: 1, ..Sizing::new() };
        let mut sink = RecordSink::default();
        sink.set_budget(1_000);
        assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, false));
        assert_eq!(sink.pending.capacity(), 1_000);
        for _ in 0..3 {
            assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, false));
        }
        assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, true));
        assert_eq!(sink.pending.len(), 500);
        for _ in 0..5 {
            assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, true));
        }
        assert_eq!((sink.pending.len(), sink.pending.capacity()), (1_000, 1_000));
        // Full: the chunk waits, and the vector is not grown
        assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (true, true));
        assert_eq!((sink.pending.len(), sink.pending.capacity()), (1_000, 1_000));
        // A chunk too large for the vector on its own is not held back when the vector is empty
        sink.pending.clear();
        let large = records(1_100);
        assert_eq!(add(&sizing, &mut sink, &large, 1, 1_000_000), (false, true));
        assert_eq!(sink.pending.len(), 1_100);

        // A large budget and nothing in the first lines: a GiB of records at least
        let sizing = Sizing { from: 1, ..Sizing::new() };
        let mut sink = RecordSink::default();
        sink.set_budget(usize::MAX);
        assert_eq!(add(&sizing, &mut sink, &[], 1_000_000, 2_000_000), (false, false));
        assert_eq!((sink.limit, sink.pending.capacity()), (Some(67_108_864), 67_108_864));
    }

    #[test]
    fn names() {
        assert_eq!(dataset_name("/data/set_20.nt"), "set_20");
        assert_eq!(dataset_name("/data/set_20.nt.gz"), "set_20");
        assert_eq!(dataset_name("/data/catalogue.ttl.gz"), "catalogue.ttl");
        assert_eq!(dataset_name("genome.nt"), "genome");
        assert_eq!(local_name(b"http://gbol.life/0.1/Sample"), "Sample");
        assert_eq!(local_name(b"http://jermontology.org/ontology/JERMOntology#Sample"), "Sample");
        assert_eq!(local_name(b"http://purl.obolibrary.org/obo/BFO_0000051"), "BFO_0000051");
        assert_eq!(local_name(b"http://ex.org/a%20b"), "a_20b");
        assert_eq!(local_name(b"http://ex.org/"), "Class");
        assert_eq!(
            unique_names(["a", "b", "a", "a", "b"].into_iter().map(String::from)),
            ["a", "b", "a_2", "a_3", "b_2"]
        );
    }
    #[test]
    fn n_quads_are_read_without_their_graph_labels() {
        // The same triples, each in a named graph
        let quads = PEOPLE.replace(" .\n", " <http://ex.org/graph> .\n");
        assert_eq!(shacl(&shapes_typed(&quads, TYPE)), shacl(&shapes_typed(PEOPLE, TYPE)));

        let open = opener(vec![quads.as_bytes().to_vec()]);
        let names = vec!["0".to_string()];
        let mut extraction = Extraction::new(TYPE.as_bytes());
        extraction.read_types(&names, 2, &open).unwrap();
        locked(&mut extraction.records).set_budget(usize::MAX);
        let scratch = Scratch { given: None, output_dir: "", name: "test", ram_gb: 4.0, taken: 0 };
        extraction.read_constraints(&names, 2, &open, &scratch).unwrap();
        assert_eq!((extraction.triples, extraction.quads, extraction.malformed), (12, 12, 0));
        assert_eq!(extraction.typed.len(), 3);
    }

    #[test]
    fn many_runs_give_the_shapes_of_the_records_in_memory() {
        // 3,000 people who know two others each; every triple is in both files, as in a graph
        // that spans files
        let mut text = String::new();
        for i in 0..3_000 {
            text.push_str(&format!("<http://ex.org/p{i}> <{TYPE}> <{PERSON}> .\n"));
            text.push_str(&format!("<http://ex.org/p{i}> <http://ex.org/name> \"p{i}\" .\n"));
            text.push_str(&format!("<http://ex.org/p{i}> <http://ex.org/knows> <http://ex.org/p{}> .\n", (i + 1) % 3_000));
            text.push_str(&format!("<http://ex.org/p{i}> <http://ex.org/knows> <http://ex.org/p{}> .\n", (i + 7) % 3_000));
        }
        let in_memory = shapes_from(&[&text, &text], TYPE, usize::MAX);
        let in_runs = shapes_from(&[&text, &text], TYPE, 2_000);
        assert_eq!((in_memory.records, in_memory.distinct), (24_000, 12_000));
        assert_eq!((in_runs.records, in_runs.distinct), (24_000, 12_000));
        assert_eq!(shacl(&in_runs), shacl(&in_memory));
        let knows = prop(&in_runs, PERSON, "http://ex.org/knows");
        assert_eq!((knows.nodes, knows.single), (3_000, 0)); // two values each: the repeats count once
    }

    #[test]
    fn runs_merge_in_the_order_of_the_sort() {
        let dir = std::env::temp_dir().join(format!("tbrdf_shapes_merge_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let records: Vec<Record> = (0..10_000u64).map(|i| Record { node: (i % 37) as u32, prop: (i % 11) as u32, value: i }).collect();
        // Five runs: every fifth record, each sorted
        let paths: Vec<PathBuf> = (0..5).map(|r| dir.join(format!("run{r}"))).collect();
        for (r, path) in paths.iter().enumerate() {
            let mut run: Vec<Record> = (r..records.len()).step_by(5).map(|i| records[i]).collect();
            run.sort_unstable();
            write_records(&mut run.iter().copied().map(Ok), path).unwrap();
        }
        let merged: Vec<Record> = Merge::open(&paths, &dir).unwrap().map(Result::unwrap).collect();
        let mut sorted = records.clone();
        sorted.sort_unstable();
        assert_eq!(merged, sorted);
        // Fewer runs at once than there are: merged in rounds, to the same records
        let merged: Vec<Record> = Merge::in_rounds(&paths, &dir, 2).unwrap().map(Result::unwrap).collect();
        assert_eq!(merged, sorted);
        let made: Vec<String> =
            std::fs::read_dir(&dir).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
        // Five runs, two at a time: (0, 1), (that, 2), (that, 3) are runs on disk before the last merge
        let mut made: Vec<_> = made.into_iter().filter(|name| name.starts_with("merged")).collect();
        made.sort();
        assert_eq!(made, ["merged0", "merged1", "merged2"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn input_in_another_format_is_an_error_and_writes_nothing() {
        let dir = std::env::temp_dir().join(format!("tbrdf_tables_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let table = dir.join("table.tsv");
        std::fs::write(&table, "sample\tread\nS1\t20\n").unwrap();
        let result = extract_shapes(&ExtractOptions {
            inputs: vec![table.to_string_lossy().into_owned()],
            output_dir: dir.join("out").to_string_lossy().into_owned(),
            name: None,
            format: "both".to_string(),
            prune: None,
            max_count_rule: "all".to_string(),
            type_predicate: TYPE.to_string(),
            shape_namespace: SHAPES.to_string(),
            ram_gb: 4.0,
            scratch_dir: None,
            verbose: false,
        });
        let error = result.err().expect("a table is not RDF");
        assert!(error.to_string().contains("nothing is written"), "{error}");
        assert!(!dir.join("out").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_budget_leaves_room_for_the_table_of_classes() {
        let gib = 1u64 << 30;
        // 8 GiB, less the table of the classed nodes and the blocks on their way, in whole records
        let ram = 8 * gib as usize;
        let room = budget_from(ram, 300 << 20);
        assert_eq!(room * RECORD_BYTES, (ram - (300 << 20) - read_overhead()) / RECORD_BYTES * RECORD_BYTES);
        // A table larger than the RAM given still leaves the smallest budget
        assert_eq!(budget_from(gib as usize, gib as usize), MIN_RECORD_BUDGET);
        assert_eq!(budget_from(0, 0), MIN_RECORD_BUDGET);
        // The extraction counts the table, or the memory that the process has when that is more
        let mut extraction = Extraction::new(TYPE.as_bytes());
        let open = opener(vec![PEOPLE.as_bytes().to_vec()]);
        let names = vec!["0".to_string()];
        extraction.read_types(&names, 2, &open).unwrap();
        let taken = resident_bytes().max(extraction.typed.table_bytes());
        let budget = extraction.budget_records(8.0) as isize - budget_from(8 * gib as usize, taken) as isize;
        assert!(budget.unsigned_abs() <= (4 << 20) / RECORD_BYTES, "{budget}");
        assert_eq!(extraction.budget_records(0.0), MIN_RECORD_BUDGET);
    }
}
