// -----------------------------------------------------------------------------
// GENERATE CONFIG
// -----------------------------------------------------------------------------

use ahash::AHashMap as HashMap;
use std::fs::File;
use std::io::BufRead;
use crate::io::*;
use crate::rdf::*;
use super::{LinkSetConfig, MappingConfig, MatrixConfig, PropertyMapping, SubjectConfig};

pub(crate) fn generate_config(input_path: &str, output_path: &str, template: Option<String>) -> std::io::Result<()> {
    let mut prefixes = HashMap::new();
    for (p, u) in DEFAULT_PREFIXES {
        prefixes.insert(p.to_string(), u.to_string());
    }

    let config = if let Some(t) = template {
        match t.as_str() {
            "gene-abundances" => MappingConfig {
                name: "Gene Abundances".to_string(),
                base_uri: Some(BASE_URI.to_string()),
                prefixes,
                subject: SubjectConfig {
                    uri_template: "Locus/{col0}/Gene/{col0}".to_string(),
                    types: vec!["gbol:Gene".to_string()],
                    label_template: Some("{col0}".to_string()),
                    properties: vec![
                        PropertyMapping {
                            predicate: "gbol:locus".to_string(),
                            value_template: "{col0}".to_string(),
                            is_uri: false,
                            datatype: None,
                        }
                    ],
                },
                matrix: Some(MatrixConfig {
                    sample_cols_start: 1,
                    sample_uri_prefix: "Sample/".to_string(),
                    measurement_type: "sio:SIO_000015".to_string(),
                    measurement_uri_template: "Locus/{col0}/Gene/{col0}/Measurement/{sample_id}".to_string(),
                    value_predicate: "sio:SIO_000300".to_string(),
                    unit_predicate: Some("sio:SIO_000221".to_string()),
                    unit_value: Some("counts".to_string()),
                    linkset: Some(LinkSetConfig {
                        type_uri: "gbol:AnnotationLinkSet".to_string(),
                        uri_template: "Locus/{col0}/AnnotationLinkSet/GeneAbundance".to_string(),
                        property_to_subject: "gbol:hasAnnotation".to_string(),
                    }),
                }),
                static_triples: None,
            },
            "genome-abundances" => MappingConfig {
                name: "Genome Abundances".to_string(),
                base_uri: Some(BASE_URI.to_string()),
                prefixes,
                subject: SubjectConfig {
                    uri_template: "Genome/{col0}".to_string(),
                    types: vec!["gbol:Genome".to_string()],
                    label_template: Some("Genome {col0}".to_string()),
                    properties: vec![],
                },
                matrix: Some(MatrixConfig {
                    sample_cols_start: 1,
                    sample_uri_prefix: "Sample/".to_string(),
                    measurement_type: "sio:SIO_000015".to_string(),
                    measurement_uri_template: "Genome/{col0}/GenomeAbundance/{sample_id}".to_string(),
                    value_predicate: "sio:SIO_000300".to_string(),
                    unit_predicate: Some("sio:SIO_000221".to_string()),
                    unit_value: Some("abund".to_string()),
                    linkset: Some(LinkSetConfig {
                        type_uri: "gbol:AnnotationLinkSet".to_string(),
                        uri_template: "Genome/{col0}/AnnotationLinkSet/GenomeAbundance".to_string(),
                        property_to_subject: "gbol:annotations".to_string(),
                    }),
                }),
                static_triples: None,
            },
            _ => {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("Unknown template: {}", t)));
            }
        }
    } else {
        // Generic template based on input inspection
        let mut reader = open_reader(input_path)?;
        let mut header = String::new();
        reader.read_line(&mut header)?;
        let cols: Vec<&str> = header.trim().split('\t').collect();
        
        MappingConfig {
            name: "Generic Mapper".to_string(),
            base_uri: Some(BASE_URI.to_string()),
            prefixes,
            subject: SubjectConfig {
                uri_template: "Item/{col0}".to_string(),
                types: vec!["gbol:Feature".to_string()],
                label_template: Some("{col0}".to_string()),
                properties: vec![],
            },
            matrix: if cols.len() > 1 {
                Some(MatrixConfig {
                    sample_cols_start: 1,
                    sample_uri_prefix: "Sample/".to_string(),
                    measurement_type: "sio:SIO_000015".to_string(),
                    measurement_uri_template: "Item/{col0}/Measurement/{sample_id}".to_string(),
                    value_predicate: "sio:SIO_000300".to_string(),
                    unit_predicate: Some("sio:SIO_000221".to_string()),
                    unit_value: Some("value".to_string()),
                    linkset: None,
                })
            } else {
                None
            },
            static_triples: None,
        }
    };

    let file = File::create(output_path)?;
    serde_json::to_writer_pretty(file, &config)?;
    println!("Configuration generated: {}", output_path);
    Ok(())
}
