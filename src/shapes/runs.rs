// ----- // RECORDS IN RUNS // -----

use rayon::prelude::*;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use super::count::*;
use super::{MAX_OPEN_RUNS, MERGE_BYTES, MIN_RECORD_BUDGET, MIN_VECTOR_RECORDS, RECORD_BYTES, RUN_BUFFER, invalid};

/// What one class and one property have counted
#[derive(Default)]
pub(super) struct Counted {
    /// Nodes with the property
    pub(super) nodes: u64,
    /// Of which with at most one value
    pub(super) single: u64,
    /// Value type -> nodes with such a value, sorted by type
    pub(super) support: Vec<(u32, u64)>,
}

/// The records of the second pass. They stay in memory up to a budget: when half of it is
/// reached, those records are sorted into a run on disk while the other half fills up again
#[derive(Default)]
pub(super) struct RecordSink {
    /// The records not sorted yet
    pub(super) pending: Vec<Record>,
    /// The budget in records, and the number of them in memory at which they become a run
    budget: usize,
    flush_at: usize,
    /// The capacity of the pending records once enough lines have shown how many they are: all of
    /// them, within the budget. The vector is not grown beyond it, as growing a vector of that
    /// size takes its old and its new memory at once: a run is written first. None until then
    pub(super) limit: Option<usize>,
    /// Records of the run that is being written, which still count against the budget
    in_flight: usize,
    /// The sorted runs on disk, in the order written
    pub(super) runs: Vec<PathBuf>,
    /// Their directory, made when the first one is written
    pub(super) dir: Option<PathBuf>,
    /// The vector that held the last run, empty again and with its memory: the next pending
    /// records go into it, so that the memory of the runs is used again rather than got anew
    spare: Vec<Vec<Record>>,
}

impl RecordSink {
    pub(super) fn set_budget(&mut self, budget: usize) {
        self.budget = budget.max(2);
        self.flush_at = self.budget / 2;
    }

    pub(super) fn push(&mut self, local: &[Record]) {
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
    pub(super) fn take(&mut self, local: &[Record]) -> (bool, bool) {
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
    pub(super) fn size(&mut self, room: usize) {
        self.limit = Some(room.clamp((self.budget / 8).min(MIN_VECTOR_RECORDS), self.budget));
        self.pending.reserve_exact(self.limit.unwrap().saturating_sub(self.pending.len()));
    }

    pub(super) fn full(&self) -> bool {
        self.flush_at > 0 && self.pending.len() >= self.flush_at
    }

    /// Whether, with a run being written, the records in memory and that run are at the budget
    pub(super) fn crowded(&self) -> bool {
        self.pending.len() + self.in_flight >= self.budget
    }

    pub(super) fn discard(&mut self) {
        if let Some(dir) = self.dir.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Where the runs of records go when they do not fit in the budget
pub(super) struct Scratch<'a> {
    /// The directory given with --scratch-dir; the output directory by default
    pub(super) given: Option<&'a str>,
    pub(super) output_dir: &'a str,
    pub(super) name: &'a str,
    pub(super) ram_gb: f64,
    /// The memory in use after the first pass, which the RAM given has to share with the records
    pub(super) taken: usize,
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
pub(super) fn write_run(records: &Mutex<RecordSink>, scratch: &Scratch<'_>) -> io::Result<()> {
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
pub(super) fn write_records(records: &mut dyn Iterator<Item = io::Result<Record>>, path: &Path) -> io::Result<()> {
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
pub(super) struct Merge {
    runs: Vec<Run>,
    heads: BinaryHeap<Reverse<Head>>,
}

impl Merge {
    /// The records of the runs on disk in `dir`, in the order of the sort
    pub(super) fn open(paths: &[PathBuf], dir: &Path) -> io::Result<Merge> {
        Merge::in_rounds(paths, dir, MAX_OPEN_RUNS)
    }

    /// More runs than `at_once` are merged in rounds: in each, that many of them become one run
    /// in `dir`
    pub(super) fn in_rounds(paths: &[PathBuf], dir: &Path, at_once: usize) -> io::Result<Merge> {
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
