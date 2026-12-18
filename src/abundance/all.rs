// -----------------------------------------------------------------------------
// RUN ALL PIPELINE
// -----------------------------------------------------------------------------

use std::path::{Path, PathBuf};
use walkdir::WalkDir;
use super::gene::*;
use super::genome::*;
use super::mapping_rates::*;

pub(crate) fn process_all(data_dir: &str, output_dir: &str, ram_gb: f64, verbose: bool) -> std::io::Result<()> {
    std::fs::create_dir_all(output_dir)?;

    let mut rm_dir: Option<PathBuf> = None;
    for entry in WalkDir::new(data_dir).into_iter().filter_map(|e| e.ok()) {
        if entry.file_type().is_dir() && entry.file_name() == "read_mapping" {
            rm_dir = Some(entry.path().to_path_buf());
            break;
        }
    }

    let rm_dir = match rm_dir {
        Some(d) => d,
        None => {
            if verbose {
                println!("Warning: No read_mapping directory found in {}", data_dir);
            }
            return Ok(());
        }
    };

    let find_p = |filename: &str| {
        let path = rm_dir.join(filename);
        if path.exists() {
            Some(path.to_string_lossy().to_string())
        } else {
            let gz_path = rm_dir.join(format!("{}.gz", filename));
            if gz_path.exists() {
                Some(gz_path.to_string_lossy().to_string())
            } else {
                None
            }
        }
    };
    let o = |filename: &str| {
        Path::new(output_dir)
            .join(filename)
            .to_string_lossy()
            .to_string()
    };

    if let Some(path) = find_p("gene_abundances.p97.MG.tsv") {
        parse_gene_abundances(&path, &o("gene_abundances_MG.ttl.gz"), "MG", ram_gb, verbose)?;
    }
    if let Some(path) = find_p("gene_abundances.p97.TPM.tsv") {
        parse_gene_abundances(&path, &o("gene_abundances_TPM.ttl.gz"), "TPM", ram_gb, verbose)?;
    }
    if let Some(path) = find_p("genome_abundances.p97.abund.prop.tsv") {
        parse_genome_abundances(&path, &o("genome_abundances_abund.ttl.gz"), "abund", ram_gb, verbose)?;
    }
    if let Some(path) = find_p("genome_abundances.p97.relabund.prop.tsv") {
        parse_genome_abundances(
            &path,
            &o("genome_abundances_relabund.ttl.gz"),
            "relabund",
            ram_gb,
            verbose,
        )?;
    }

    let maprate = find_p("mapping.p97.maprate.txt");
    let mapstats = find_p("mapping.p97.mapstats.txt");
    if let (Some(r), Some(s)) = (maprate, mapstats) {
        parse_mapping_rates(&r, &s, &o("mapping_rates.ttl.gz"), verbose)?;
    }

    if verbose {
        println!("All processing complete.");
    }
    Ok(())
}
