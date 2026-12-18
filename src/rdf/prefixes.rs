// -----------------------------------------------------------------------------
// PREFIXES
// -----------------------------------------------------------------------------

use ahash::AHashMap as HashMap;
use std::io::Write;
use super::terms::*;

pub(crate) fn extract_prefixes_from_turtle(content: &str) -> HashMap<String, String> {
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

pub(crate) struct PrefixMap<'a> {
    sorted: Vec<(&'a str, &'a str)>,
    map: HashMap<&'a str, &'a str>,
    base_uri: Option<&'a str>,
}

impl<'a> PrefixMap<'a> {
    pub(crate) fn new(map: &'a HashMap<String, String>, base_uri: Option<&'a str>) -> Self {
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

    pub(crate) fn format_iri_to_buf(&self, iri: &str, buf: &mut String) {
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

pub(crate) fn write_prefix_comments(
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

pub(crate) fn extract_prefixes_from_ntriples_comments(content: &str) -> HashMap<String, String> {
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

pub(crate) fn discover_prefixes_from_triples(triples: &[OwnedTriple], prefixes: &mut HashMap<String, String>) {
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

pub(crate) fn count_ns(iri: &str, counts: &mut HashMap<String, usize>) {
    if let Some(pos) = iri.rfind('#').or_else(|| iri.rfind('/')) {
        let ns = &iri[..pos + 1];
        if ns.len() > 10 { // Avoid too short namespaces
            *counts.entry(ns.to_string()).or_insert(0) += 1;
        }
    }
}

pub(crate) fn derive_prefix_name(ns: &str) -> String {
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
