// ----- // N-TRIPLES TERMS // -----

use flate2::read::GzDecoder;
use memchr::{memchr, memrchr};
use std::fs::File;
use std::io::{self, Read};

/// What identifies a term: the IRI, the label of a blank node, or the datatype of a literal
#[derive(Clone, Copy, Debug)]
pub(super) enum Term<'a> {
    Iri(&'a [u8]),
    Blank(&'a [u8]),
    Datatype(Datatype<'a>),
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Datatype<'a> {
    Iri(&'a [u8]),
    /// A literal with a language tag, whose datatype is rdf:langString
    Lang,
    /// A literal without a datatype, which is xsd:string
    Plain,
}

/// Splits an N-Triples line, or an N-Quads line whose graph label is dropped, into subject,
/// predicate, object and the bytes of the object, which identify a literal; empty, comment and
/// malformed lines give None
pub(super) fn parse_line(line: &[u8]) -> Option<(Term<'_>, &[u8], Term<'_>, &[u8])> {
    let (subject, predicate, object, object_bytes, _) = parse_quad(line)?;
    Some((subject, predicate, object, object_bytes))
}

/// `parse_line`, and whether the line had a graph label
pub(super) fn parse_quad(line: &[u8]) -> Option<(Term<'_>, &[u8], Term<'_>, &[u8], bool)> {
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

pub(super) fn node_label(term: Term<'_>) -> &[u8] {
    match term {
        Term::Iri(label) | Term::Blank(label) => label,
        Term::Datatype(_) => unreachable!("a literal is not a node"),
    }
}

/// Whether the predicate of a line begins with `prefix`: one look at what follows the subject
pub(super) fn starts_with_predicate(line: &[u8], prefix: &[u8]) -> bool {
    let line = skip_blank(line);
    let rest = match line.first() {
        Some(b'<') => memchr(b'>', line).map(|end| &line[end + 1..]),
        Some(b'_') => line.iter().position(|b| b.is_ascii_whitespace()).map(|end| &line[end..]),
        _ => None,
    };
    rest.and_then(|rest| skip_blank(rest).strip_prefix(prefix)).is_some()
}

pub(super) fn is_ignorable(line: &[u8]) -> bool {
    let line = skip_blank(line);
    line.is_empty() || line[0] == b'#'
}

/// A file as a source of whole blocks, also when gzipped: a plain file is read without a buffer
/// in between
pub(super) fn open_blocks(path: &str) -> io::Result<Box<dyn Read + Send>> {
    let file = File::open(path)?;
    if path.ends_with(".gz") {
        Ok(Box::new(GzDecoder::new(file)))
    } else {
        Ok(Box::new(file))
    }
}

/// A reader as blocks of about `size` bytes that end on a line break, in one reused buffer
pub(super) struct Blocks<R> {
    reader: R,
    buf: Vec<u8>,
    /// Bytes of the buffer that hold input
    filled: usize,
    /// End of the block: the start of the line that the next block completes
    tail: usize,
    done: bool,
}

impl<R: Read> Blocks<R> {
    pub(super) fn new(reader: R, size: usize) -> Self {
        Blocks { reader, buf: vec![0; size.max(1)], filled: 0, tail: 0, done: false }
    }

    /// The next block, which ends on a line break or at the end of the input; None at the end
    pub(super) fn next_block(&mut self) -> io::Result<Option<&[u8]>> {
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
pub(super) struct Lines<'a> {
    bytes: &'a [u8],
    start: usize,
}

impl<'a> Lines<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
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
pub(super) fn chunks<R: Read + Send>(reader: &mut R, size: usize) -> impl Iterator<Item = io::Result<Vec<u8>>> + use<'_, R> {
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
