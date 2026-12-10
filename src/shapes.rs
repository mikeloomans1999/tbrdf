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

use ahash::{AHashMap, RandomState};
use flate2::read::GzDecoder;
use memchr::{memchr, memchr_iter, memrchr};
use rayon::prelude::*;
use std::collections::hash_map;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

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

// ----- // OPTIONS // -----

pub struct ExtractOptions {
    /// N-Triples files, plain or gzipped; every file is read twice
    pub inputs: Vec<String>,
    pub output_dir: String,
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
    for input in &opts.inputs {
        extraction.read_types(&mut open_blocks(input)?)?;
        if opts.verbose {
            println!("Classes of {input} read after {:.1} s", phase.elapsed().as_secs_f64());
        }
    }
    if opts.verbose {
        println!("{} nodes with a class in {} classes", extraction.typed.len(), extraction.typed.classes());
    }

    for input in &opts.inputs {
        extraction.read_constraints(&mut open_blocks(input)?)?;
        if opts.verbose {
            println!("Values of {input} read after {:.1} s", phase.elapsed().as_secs_f64());
        }
    }
    if extraction.malformed > 0 {
        println!("Warning: {} lines are not N-Triples and were skipped", extraction.malformed);
    }
    let predicates = extraction.predicates.len();
    let shapes = extraction.finish(&opts.shape_namespace);
    if opts.verbose {
        println!(
            "{} triples, {} predicates, {} value records; {} shapes built after {:.1} s",
            shapes.triples,
            predicates,
            shapes.records,
            shapes.shapes.len(),
            phase.elapsed().as_secs_f64()
        );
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

/// Splits an N-Triples line into subject, predicate, object and the bytes of the object, which
/// identify a literal; empty, comment and malformed lines give None
fn parse_line(line: &[u8]) -> Option<(Term<'_>, &[u8], Term<'_>, &[u8])> {
    let line = skip_blank(line);
    let (subject, rest) = parse_term(line)?;
    let (predicate, rest) = parse_iri(skip_blank(rest))?;
    let start = skip_blank(rest);
    let (object, rest) = parse_term(start)?;
    // Anything after the object but the final dot or a comment belongs to another format
    let tail = skip_blank(rest);
    if !(tail.is_empty() || tail[0] == b'.' || tail[0] == b'#') {
        return None;
    }
    let end = line.len() - rest.len();
    let object_bytes = &line[end - (start.len() - rest.len())..end];
    Some((subject, predicate, object, object_bytes))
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
    records: Mutex<Vec<Record>>,
    /// Lines of all inputs: no more records than that
    lines: u64,
    /// Lines read in the second pass so far, and whether the record vector has its size
    seen: u64,
    sized: bool,
    triples: u64,
    malformed: u64,
}

impl Extraction {
    fn new(type_predicate: &[u8]) -> Self {
        Extraction {
            type_predicate: type_predicate.into(),
            predicates: Interner::new(),
            types: Types::new(),
            typed: TypedNodes::new(),
            records: Mutex::new(Vec::new()),
            lines: 0,
            seen: 0,
            sized: false,
            triples: 0,
            malformed: 0,
        }
    }

    /// First pass: the classes of every node and the number of lines. Only the lines whose
    /// predicate is the type predicate are parsed; the others are told by what follows their
    /// subject.
    fn read_types(&mut self, reader: &mut impl Read) -> io::Result<()> {
        let type_predicate = format!("<{}>", String::from_utf8_lossy(&self.type_predicate)).into_bytes();
        let mut blocks = Blocks::new(reader, CHUNK_BYTES);
        while let Some(block) = blocks.next_block()? {
            // The last line of a file may have no line break
            self.lines += memchr_iter(b'\n', block).count() as u64 + u64::from(block.last() != Some(&b'\n'));
            for line in Lines::new(block) {
                if !starts_with_predicate(line, &type_predicate) {
                    continue;
                }
                if let Some((subject, predicate, object, _)) = parse_line(line) {
                    // A longer predicate with the same start is not the type predicate
                    if predicate == &*self.type_predicate && !matches!(object, Term::Datatype(_)) {
                        let class = self.types.add(node_label(object), TypeKind::Class);
                        self.typed.add(node_hash(subject), class);
                    }
                }
            }
        }
        Ok(())
    }

    /// Second pass: one record per value of every node with a class, and the id of every predicate
    /// and datatype. The chunks are parsed on the rayon threads; they share the node table, which
    /// is read-only, and grow the other tables only for what no thread has seen yet. Once enough
    /// lines show what share of them becomes a record, the record vector gets its size in one go.
    fn read_constraints(&mut self, reader: &mut (impl Read + Send)) -> io::Result<()> {
        let (undefined, blank) = (self.types.undefined, self.types.blank);
        let predicates = Mutex::new(&mut self.predicates);
        let types = Mutex::new(&mut self.types);
        let typed = &self.typed;
        let records = &self.records;
        let (triples, malformed) = (AtomicU64::new(0), AtomicU64::new(0));
        let (seen, sized) = (AtomicU64::new(self.seen), AtomicBool::new(self.sized));
        let lines = self.lines;
        chunks(reader, CHUNK_BYTES)
            .par_bridge()
            .map_init(|| (Seen::new(), Seen::new()), |(predicate_ids, datatype_ids), chunk| {
                let mut local = Vec::new();
                let (parsed, skipped) = scan_chunk(
                    &chunk?,
                    &Scan { typed, undefined, blank },
                    predicate_ids,
                    datatype_ids,
                    &predicates,
                    &types,
                    &mut local,
                );
                triples.fetch_add(parsed, Ordering::Relaxed);
                malformed.fetch_add(skipped, Ordering::Relaxed);
                locked(records).extend_from_slice(&local);
                if !sized.load(Ordering::Relaxed) {
                    let read = seen.fetch_add(parsed + skipped, Ordering::Relaxed) + parsed + skipped;
                    if read >= SIZING_LINES && !sized.swap(true, Ordering::Relaxed) {
                        let mut records = locked(records);
                        let room = room_for(records.len(), read, lines).saturating_sub(records.len());
                        records.reserve_exact(room);
                    }
                }
                io::Result::Ok(())
            })
            .try_for_each(|result| result)?;
        self.triples += triples.load(Ordering::Relaxed);
        self.malformed += malformed.load(Ordering::Relaxed);
        self.seen = seen.load(Ordering::Relaxed);
        self.sized = sized.load(Ordering::Relaxed);
        Ok(())
    }

    /// Sorts the records and builds a node shape per class
    fn finish(mut self, namespace: &str) -> Shapes {
        let mut records = std::mem::take(&mut self.records).into_inner().unwrap_or_else(|e| e.into_inner());
        records.par_sort_unstable();

        // Sorted by node and property, the records of one node and property are next to each other,
        // and so are those of one value: a triple that occurs in several input files counts once.
        #[derive(Default)]
        struct Counted {
            /// Nodes with the property
            nodes: u64,
            /// Of which with at most one value
            single: u64,
            /// Value type -> nodes with such a value, sorted by type
            support: Vec<(u32, u64)>,
        }
        let mut counted: AHashMap<(u32, u32), Counted> = AHashMap::new();
        let mut kinds: Vec<u32> = Vec::new();
        let mut i = 0;
        while i < records.len() {
            let first = records[i];
            let start = i;
            i += 1;
            while i < records.len() && records[i].node == first.node && records[i].prop == first.prop {
                i += 1;
            }
            let group = &records[start..i];
            kinds.clear();
            let mut values = 0;
            for (j, record) in group.iter().enumerate() {
                if j > 0 && record.value == group[j - 1].value {
                    continue; // the same value again
                }
                values += 1;
                if record.value & HASHED == 0 {
                    kinds.extend_from_slice(self.typed.classes_of(record.value as u32));
                } else {
                    kinds.push((record.value & TYPE_MASK) as u32);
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
        }
        let record_count = records.len();
        drop(records);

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

        Shapes {
            triples: self.triples,
            typed_nodes: self.typed.len(),
            classes: class_ids.len(),
            records: record_count,
            shapes,
        }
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

/// Lines to have read before the record vector gets its size
const SIZING_LINES: u64 = 4_000_000;

/// How many records to make room for once `seen` lines have given `records` of them: their share
/// of all lines, with a margin. Growing by doubling would end with up to twice the memory of the
/// records unused.
fn room_for(records: usize, seen: u64, lines: u64) -> usize {
    let share = records as f64 / seen.max(1) as f64;
    ((share * 1.02 + 0.001) * lines as f64) as usize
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
/// triples and of skipped lines.
fn scan_chunk(
    chunk: &[u8],
    scan: &Scan,
    predicate_ids: &mut Seen,
    datatype_ids: &mut Seen,
    predicates: &Mutex<&mut Interner>,
    types: &Mutex<&mut Types>,
    out: &mut Vec<Record>,
) -> (u64, u64) {
    let (mut triples, mut malformed) = (0, 0);
    for line in Lines::new(chunk) {
        let Some((subject, predicate, object, object_bytes)) = parse_line(line) else {
            malformed += !is_ignorable(line) as u64;
            continue;
        };
        triples += 1;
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
    (triples, malformed)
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
    records: usize,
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

    writeln!(out, "# SHACL shapes extracted with tbrdf extract-shapes{note}")?;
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

    writeln!(out, "# ShEx schema extracted with tbrdf extract-shapes{note}")?;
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
        let mut extraction = Extraction::new(type_predicate.as_bytes());
        extraction.read_types(&mut Cursor::new(ntriples.as_bytes())).unwrap();
        extraction.read_constraints(&mut Cursor::new(ntriples.as_bytes())).unwrap();
        extraction.finish(SHAPES)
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
        assert_eq!(
            show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> . # comment"),
            "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]"
        );
        for line in ["", "# a comment", "this is not RDF", r#"<http://ex.org/a> <http://ex.org/p> "unterminated ."#, "<http://ex.org/a> <http://ex.org/p> 5 .", r#"<http://ex.org/a> "a literal predicate" <http://ex.org/b> ."#, r#"<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> ; <http://ex.org/q> <http://ex.org/c> ."#] {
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
        assert!(ttl.starts_with(
            "# SHACL shapes extracted with tbrdf extract-shapes\n# 12 triples; 3 nodes with a class in 2 classes.\n"
        ));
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
            verbose: false,
        })
        .unwrap();

        let read = |file: &str| std::fs::read_to_string(dir.join("out").join(file)).unwrap();
        // The output files are named after the first input file
        assert_eq!(read("people_classFrequency.csv"), "Class,Frequency\nhttp://ex.org/Employee,2\nhttp://ex.org/Person,3\n");
        assert!(read("people_shapes.ttl").contains("<http://shaclshapes.org/support> 2 ;"));
        assert!(read("people_shapes.shex").contains("    exorg:age xsd:integer ? ;"));
        let pruned = read("people_shapes_c0.5_s1.shex");
        assert!(pruned.starts_with(
            "# ShEx schema extracted with tbrdf extract-shapes Pruned: only value types with a confidence above 0.5 are listed.\n"
        ));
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
        let mut extraction = Extraction::new(TYPE.as_bytes());
        for file in [&first, &second] {
            extraction.read_types(&mut Cursor::new(file.as_bytes())).unwrap();
        }
        for file in [&first, &second] {
            extraction.read_constraints(&mut Cursor::new(file.as_bytes())).unwrap();
        }
        let shapes = extraction.finish(SHAPES);
        assert_eq!(shapes.triples, 4);
        assert_eq!(shapes.records, 4);
        let name = prop(&shapes, PERSON, "http://ex.org/name");
        assert_eq!((name.nodes, name.single), (1, 1));
        assert_eq!(supports(name), [(datatype(STRING), 1)]);
    }

    #[test]
    fn the_record_vector_is_sized_from_the_first_lines() {
        // The share of all lines, with a margin of a few percent
        let room = room_for(996_000, 1_000_000, 40_000_000);
        assert!((40_676_000..=40_677_000).contains(&room), "{room}");
        let room = room_for(2_000_000, 4_000_000, 10_000_000);
        assert!((5_109_900..=5_110_100).contains(&room), "{room}");
        assert!(room_for(0, 4_000_000, 10_000_000) < 10_100);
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
}
