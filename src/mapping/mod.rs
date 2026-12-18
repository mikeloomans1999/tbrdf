// -----------------------------------------------------------------------------
// MAPPING CONFIGURATION
// -----------------------------------------------------------------------------

use ahash::AHashMap as HashMap;
use serde::{Deserialize, Serialize};
use crate::rdf::*;

pub(crate) mod generate;
pub(crate) mod generic;

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct MappingConfig {
    pub name: String,
    pub base_uri: Option<String>,
    pub prefixes: HashMap<String, String>,
    pub subject: SubjectConfig,
    pub matrix: Option<MatrixConfig>,
    pub static_triples: Option<Vec<StaticTriple>>,
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct SubjectConfig {
    pub uri_template: String,
    pub types: Vec<String>,
    pub label_template: Option<String>,
    pub properties: Vec<PropertyMapping>,
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct PropertyMapping {
    pub predicate: String,
    pub value_template: String,
    pub is_uri: bool,
    pub datatype: Option<String>,
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct MatrixConfig {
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
pub(crate) struct LinkSetConfig {
    pub type_uri: String,
    pub uri_template: String, // e.g., "{subject_uri}/LinkSet"
    pub property_to_subject: String, // e.g., "gbol:annotations"
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct StaticTriple {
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
