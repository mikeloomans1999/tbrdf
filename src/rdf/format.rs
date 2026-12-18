// -----------------------------------------------------------------------------
// FORMATTING
// -----------------------------------------------------------------------------

use ahash::AHashMap as HashMap;
use rayon::prelude::*;
use super::prefixes::*;
use super::terms::*;

pub(crate) fn format_owned_subject_to_buf(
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

pub(crate) fn escape_ttl_to_buf(value: &str, buf: &mut String) {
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

pub(crate) fn escape_ttl(value: &str) -> String {
    let mut buf = String::with_capacity(value.len());
    escape_ttl_to_buf(value, &mut buf);
    buf
}

pub(crate) fn format_term_turtle_to_buf(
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

pub(crate) fn format_triples_parallel(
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

pub(crate) fn format_quads_parallel(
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

pub(crate) fn clean_uri_to_buf(value: &str, buf: &mut String) {
    for &b in value.as_bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'.' {
            buf.push(b as char);
        } else {
            buf.push('_');
        }
    }
}

pub(crate) fn clean_uri_bytes_to_buf(value: &[u8], buf: &mut Vec<u8>) {
    for &b in value {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'.' {
            buf.push(b);
        } else {
            buf.push(b'_');
        }
    }
}

pub(crate) fn escape_ttl_bytes_to_buf(value: &[u8], buf: &mut Vec<u8>) {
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

pub(crate) fn clean_uri(value: &str) -> String {
    let mut res = String::with_capacity(value.len());
    clean_uri_to_buf(value, &mut res);
    res
}
