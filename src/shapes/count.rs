// ----- // COUNTING // -----

use ahash::{AHashMap, RandomState};
use rayon::prelude::*;
use std::collections::hash_map;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, TryLockError};
use super::model::*;
use super::read::*;
use super::runs::*;
use super::terms::*;
use super::{BLANK_TYPE, HASHED, TYPE_BITS, TYPE_MASK, UNDEFINED_TYPE};

/// Maps byte strings to dense ids
pub(super) struct Interner {
    ids: AHashMap<Box<[u8]>, u32>,
    names: Vec<Box<[u8]>>,
}

impl Interner {
    fn new() -> Self {
        Interner { ids: AHashMap::new(), names: Vec::new() }
    }

    pub(super) fn len(&self) -> usize {
        self.names.len()
    }

    fn get(&self, name: &[u8]) -> Option<u32> {
        self.ids.get(name).copied()
    }

    pub(super) fn intern(&mut self, name: &[u8]) -> u32 {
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
pub(super) enum TypeKind {
    Class,
    Datatype,
    Undefined,
    Blank,
}

/// Class of a node that has several
const MANY: u32 = u32::MAX;

/// The nodes with a class: a hash-table slot keyed by a 128-bit hash of the node's term and one
/// class id each
pub(super) struct TypedNodes {
    index: AHashMap<NodeKey, u32>,
    /// Node id -> its only class, or MANY
    classes: Vec<u32>,
    /// Node id -> the classes of the nodes that have several
    many: AHashMap<u32, Vec<u32>>,
    /// Class id -> number of nodes of the class
    pub(super) class_nodes: Vec<u64>,
}

impl TypedNodes {
    pub(super) fn new() -> Self {
        TypedNodes { index: AHashMap::new(), classes: Vec::new(), many: AHashMap::new(), class_nodes: Vec::new() }
    }

    pub(super) fn len(&self) -> usize {
        self.classes.len()
    }

    /// Bytes of the table, about: its slots with their control bytes, and the class of every node
    pub(super) fn table_bytes(&self) -> usize {
        // A slot holds a 128-bit key and a 32-bit id in 24 bytes, one byte in eight is control, and
        // a node with several classes has a list of them besides
        self.index.capacity() * 8 / 7 * 25 + self.classes.len() * 4 + self.many.len() * 64
    }

    pub(super) fn classes(&self) -> usize {
        self.class_nodes.iter().filter(|nodes| **nodes > 0).count()
    }

    fn class_nodes(&self, class: u32) -> u64 {
        self.class_nodes.get(class as usize).copied().unwrap_or(0)
    }

    pub(super) fn get(&self, node: NodeKey) -> Option<u32> {
        self.index.get(&node).copied()
    }

    pub(super) fn classes_of(&self, node: u32) -> &[u32] {
        if self.classes[node as usize] == MANY {
            &self.many[&node]
        } else {
            std::slice::from_ref(&self.classes[node as usize])
        }
    }

    pub(super) fn add(&mut self, node: NodeKey, class: u32) {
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
pub(super) static NODE_HASH_A: RandomState = RandomState::with_seeds(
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

pub(super) fn node_hash(term: Term) -> NodeKey {
    let key = match term {
        Term::Iri(label) => (0u8, label),
        Term::Blank(label) => (1u8, label),
        Term::Datatype(_) => unreachable!("a literal is not a node"),
    };
    (NODE_HASH_A.hash_one(key), NODE_HASH_B.hash_one(key))
}

/// One value of a node: the node, the property and what identifies the value, sorted on all three
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(super) struct Record {
    pub(super) node: u32,
    pub(super) prop: u32,
    pub(super) value: u64,
}

impl Record {
    pub(super) fn new(node: u32, prop: u32, value: Value) -> Self {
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

    pub(super) fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&self.node.to_le_bytes())?;
        out.write_all(&self.prop.to_le_bytes())?;
        out.write_all(&self.value.to_le_bytes())
    }

    pub(super) fn from_bytes(bytes: &[u8]) -> Record {
        Record {
            node: u32::from_le_bytes(bytes[0..4].try_into().expect("four bytes")),
            prop: u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes")),
            value: u64::from_le_bytes(bytes[8..16].try_into().expect("eight bytes")),
        }
    }
}

/// What a record knows of its value
#[derive(Clone, Copy)]
pub(super) enum Value {
    Node(u32),
    /// A literal, a blank node or a node without a class: a hash of its bytes and the id of its
    /// datatype or kind
    Hashed { kind: u32, hash: u64 },
}

/// The classes and datatypes of values with the kind of each, and the two that are no IRI: a
/// node without a class and a blank node
pub(super) struct Types {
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

    pub(super) fn add(&mut self, name: &[u8], kind: TypeKind) -> u32 {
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

pub(super) struct Extraction {
    type_predicate: Box<[u8]>,
    pub(super) predicates: Interner,
    types: Types,
    pub(super) typed: TypedNodes,
    pub(super) records: Mutex<RecordSink>,
    /// Lines of all inputs: no more records than that
    lines: u64,
    /// When the vector of records gets its size
    sizing: Sizing,
    pub(super) triples: u64,
    /// Lines that are not N-Triples or N-Quads
    pub(super) malformed: u64,
    /// Lines with a graph label, which was dropped
    pub(super) quads: u64,
}

impl Extraction {
    pub(super) fn new(type_predicate: &[u8]) -> Self {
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
    pub(super) fn budget_records(&self, ram_gb: f64) -> usize {
        budget_from((ram_gb * f64::from(1u32 << 30)) as usize, self.memory_taken())
    }

    /// The memory in use after the first pass: what the process has in RAM, or the table of the
    /// nodes with a class estimated, whichever is more
    pub(super) fn memory_taken(&self) -> usize {
        resident_bytes().max(self.typed.table_bytes())
    }

    /// First pass: the classes of every node and the number of lines. Only the lines whose
    /// predicate is the type predicate are parsed; the others are told by what follows their
    /// subject. The blocks are scanned on the rayon threads, which share the table of classes.
    pub(super) fn read_types(&mut self, inputs: &[String], readers: usize, open: &Opener<'_>) -> io::Result<()> {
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
    pub(super) fn read_constraints(&mut self, inputs: &[String], readers: usize, open: &Opener<'_>, scratch: &Scratch<'_>) -> io::Result<()> {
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
    pub(super) fn discard_runs(&mut self) {
        locked(&mut self.records).discard();
    }

    /// Sorts the records and builds a node shape per class
    pub(super) fn finish(mut self, namespace: &str) -> io::Result<Shapes> {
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
pub(super) fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}
