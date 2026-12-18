// -----------------------------------------------------------------------------
// PARSER: MAPPING RATES
// -----------------------------------------------------------------------------

use ahash::AHashMap as HashMap;
use std::io::{BufRead, Write};
use std::path::Path;
use crate::io::*;
use crate::rdf::*;

struct MappingStats {
    rate: Option<f64>,
    reads: Option<u64>,
}

pub(crate) fn parse_mapping_rates(
    maprate_path: &str,
    mapstats_path: &str,
    output_path: &str,
    verbose: bool,
) -> std::io::Result<()> {
    if verbose {
        println!("Parsing mapping rates from: {}", maprate_path);
    }
    let mut stats_map: HashMap<String, MappingStats> = HashMap::new();

    if Path::new(maprate_path).exists() {
        for line in open_reader(maprate_path)?.lines().flatten() {
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() >= 2 {
                let sample_id = parts[0].trim().to_string();
                if let Ok(rate) = fast_float::parse::<f64, _>(parts[1].trim()) {
                    stats_map.insert(
                        sample_id,
                        MappingStats {
                            rate: Some(rate),
                            reads: None,
                        },
                    );
                }
            }
        }
    }

    if Path::new(mapstats_path).exists() {
        for line in open_reader(mapstats_path)?.lines().flatten() {
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() >= 2 {
                let sample_id = parts[0].trim().to_string();
                let count_str = parts[1].split('(').next().unwrap_or("").trim();
                if let Ok(reads) = count_str.parse::<u64>() {
                    let entry = stats_map.entry(sample_id).or_insert(MappingStats {
                        rate: None,
                        reads: None,
                    });
                    entry.reads = Some(reads);
                }
            }
        }
    }

    let mut out = open_writer(output_path)?;
    write_ttl_header(&mut out)?;

    let assay_uri = "Assay/MetagenomicReadMapping".to_string();
    out.write_all(format!("<{}> a isa:Assay ;\n    rdfs:label \"Metagenomic Read Mapping\" ;\n    dc:description \"Read mapping of metagenomic sequences against MAG catalogue (p97 identity)\" ;\n    isa:hasAssayType <http://purl.obolibrary.org/obo/OBI_0000070> ;\n    isa:technologyType \"DNA sequencing\" ;\n    isa:measurementType \"metagenome read mapping\" .\n\n", assay_uri).as_bytes())?;

    for (short_id, stats) in stats_map.iter() {
        let parts: Vec<&str> = short_id.split('_').collect();
        let full_sample_id = if parts.len() == 2 {
            format!("metaG.{}.{}", parts[0], parts[1])
        } else {
            format!("metaG.{}", short_id)
        };

        let sample_uri = format!("Sample/{}", clean_uri(&full_sample_id));
        out.write_all(format!("<{}> a gbol:Sample ;\n    rdfs:label \"{}\" ;\n    dc:identifier \"{}\" ;\n    isa:performedBy <{}> .\n\n",
                              sample_uri, escape_ttl(&full_sample_id), escape_ttl(&full_sample_id), assay_uri).as_bytes())?;

        if let Some(rate) = stats.rate {
            let rate_uri = format!("{}/Measurement/MappingRate", sample_uri);
            out.write_all(format!("<{}> a sio:SIO_000015 , obi:0000070 ;\n    rdfs:label \"Mapping rate for {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:double ;\n    sio:SIO_000221 \"percent\" ;\n    dc:description \"Proportion of reads mapped to MAG catalogue at 97% identity\" ;\n    sio:SIO_000216 <{}> .\n\n",
                                  rate_uri, escape_ttl(&full_sample_id), rate, sample_uri).as_bytes())?;
        }

        if let Some(reads) = stats.reads {
            let count_uri = format!("{}/Measurement/MappedReads", sample_uri);
            out.write_all(format!("<{}> a sio:SIO_000015 ;\n    rdfs:label \"Mapped reads for {}\" ;\n    sio:SIO_000300 \"{}\"^^xsd:integer ;\n    sio:SIO_000221 \"reads\" ;\n    sio:SIO_000216 <{}> .\n\n",
                                  count_uri, escape_ttl(&full_sample_id), reads, sample_uri).as_bytes())?;
        }
    }

    if verbose {
        println!(
            "Mapping rates: {} samples -> {}",
            stats_map.len(),
            output_path
        );
    }
    Ok(())
}
