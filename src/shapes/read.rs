// ----- // READING // -----

use ahash::AHashMap;
use crossbeam_channel::{bounded, SendTimeoutError, Sender};
use memchr::memchr_iter;
use rayon::prelude::*;
use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use super::count::*;
use super::runs::*;
use super::terms::*;
use super::{CHUNK_BYTES, MIN_RECORD_BUDGET, RDF_LANGSTRING, RECORD_BYTES, XSD_STRING};

/// Opens an input as blocks
pub(super) type Opener<'a> = dyn Fn(&str) -> io::Result<Box<dyn Read + Send>> + Sync + 'a;

/// The lines of a block, the last of which may have no line break
pub(super) fn count_lines(block: &[u8]) -> usize {
    memchr_iter(b'\n', block).count() + usize::from(block.last() != Some(&b'\n'))
}

/// Bytes besides the records and the node table that a pass takes: the blocks on their way from
/// the readers to the parsing threads
pub(super) fn read_overhead() -> usize {
    (48 << 20) * rayon::current_num_threads().max(1) + (64 << 20)
}

/// The memory that this process has in RAM on Linux, in bytes; 0 where the OS does not say
pub(super) fn resident_bytes() -> usize {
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
pub(super) fn budget_from(ram: usize, taken: usize) -> usize {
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
pub(super) fn read_blocks<P, Make, Parse>(inputs: &[String], readers: usize, open: &Opener<'_>, make: Make, parse: Parse) -> io::Result<()>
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
pub(super) struct Sizing {
    /// Lines to have read before the record vector gets its size
    pub(super) from: u64,
    pub(super) seen: AtomicU64,
    pub(super) sized: AtomicBool,
}

impl Sizing {
    pub(super) fn new() -> Self {
        Sizing { from: SIZING_LINES, seen: AtomicU64::new(0), sized: AtomicBool::new(false) }
    }

    /// Counts the lines of a chunk. Once enough lines have shown how many records there are, the
    /// vector of the records gets its size, and is not grown again from then on
    pub(super) fn count(&self, sink: &mut RecordSink, local: &[Record], lines: u64, total: u64) {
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
pub(super) fn room_for(records: usize, seen: u64, lines: u64) -> usize {
    let share = records as f64 / seen.max(1) as f64;
    ((share * 1.25 + 0.001) * lines as f64) as usize
}

/// The ids a parsing thread has seen: the shared tables are asked only for the others
pub(super) type Seen = AHashMap<Box<[u8]>, u32>;

/// What the parsing tasks of the second pass share
pub(super) struct Scan<'a> {
    pub(super) typed: &'a TypedNodes,
    pub(super) undefined: u32,
    pub(super) blank: u32,
}

/// Second pass over one chunk: a record per triple of a node with a class. Gives the number of
/// triples, of skipped lines and of those with a graph label.
pub(super) fn scan_chunk(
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

pub(super) fn bump(support: &mut Vec<(u32, u64)>, kind: u32) {
    match support.binary_search_by_key(&kind, |entry| entry.0) {
        Ok(i) => support[i].1 += 1,
        Err(i) => support.insert(i, (kind, 1)),
    }
}

pub(super) fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The part of an IRI after the last "/", "#" or ":", fit for a shape name
pub(super) fn local_name(iri: &[u8]) -> String {
    let start = iri.iter().rposition(|b| matches!(b, b'/' | b'#' | b':')).map(|i| i + 1).unwrap_or(0);
    let local: String = text(&iri[start..])
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.' { c } else { '_' })
        .collect();
    if local.is_empty() { "Class".to_string() } else { local }
}

/// Names in order; a name that occurs more than once gets "_2", "_3", ... from its second use on
pub(super) fn unique_names(names: impl Iterator<Item = String>) -> Vec<String> {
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
