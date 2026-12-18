use clap::{Parser, Subcommand};
use std::fs::File;
use mimalloc::MiMalloc;

mod abundance;
mod convert;
mod io;
mod mapping;
mod rdf;
mod shapes;

use abundance::{all::process_all, gene::parse_gene_abundances, genome::parse_genome_abundances, mapping_rates::parse_mapping_rates};
use convert::convert_rdf;
use mapping::{generate::generate_config, generic::parse_matrix_generic, MappingConfig};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

// -----------------------------------------------------------------------------
// CLI DEFINITION
// -----------------------------------------------------------------------------

#[derive(Parser)]
#[command(name = "tbrdf", version)]
#[command(about = "High-performance Read Mapping to RDF/TTL Converter", long_about = None)]
struct Cli {
    /// Maximum RAM to use in Gigabytes (approximate); extract-shapes keeps to it and sorts value
    /// records that do not fit into runs on disk
    #[arg(long, global = true, default_value_t = 4.0)]
    ram_gb: f64,

    /// Number of CPU cores/threads to use (default: 2)
    #[arg(long, global = true, default_value_t = 0)]
    threads: usize,

    /// Show verbose output
    #[arg(short, long, global = true, default_value_t = false)]
    verbose: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Parse gene abundances TSV
    GeneAbundances {
        #[arg(short, long)]
        input: String,
        #[arg(short, long)]
        output: String,
        #[arg(short, long, default_value = "MG")]
        abundance_type: String,
    },
    /// Parse genome abundances TSV
    GenomeAbundances {
        #[arg(short, long)]
        input: String,
        #[arg(short, long)]
        output: String,
        #[arg(short, long, default_value = "abund")]
        abundance_type: String,
    },
    /// Parse mapping rates and stats
    MappingRates {
        #[arg(long)]
        maprate: String,
        #[arg(long)]
        mapstats: String,
        #[arg(short, long)]
        output: String,
    },
    /// Process all read mapping files in a directory
    All {
        #[arg(short, long)]
        data_dir: String,
        #[arg(short, long)]
        output_dir: String,
    },
    /// Convert between RDF formats.
    /// Supported formats: Turtle (ttl), RDF/XML (rdf, xml), N-Triples (nt), N3 (n3), JSON-LD (jsonld), N-Quads (nq).
    Convert {
        /// Input file or directory
        #[arg(short, long)]
        input: String,
        /// Output file or directory
        #[arg(short, long)]
        output: String,
        /// Source format (ttl, rdf, nt, n3, jsonld, nq). Auto-detected by extension if omitted.
        #[arg(short, long)]
        from: Option<String>,
        /// Target format (ttl, rdf, nt, n3, jsonld, nq). Auto-detected by extension if omitted.
        #[arg(short, long)]
        to: Option<String>,
        /// Graph URI for N-Quads output
        #[arg(short, long)]
        graph: Option<String>,
    },
    /// Generic TSV/CSV to RDF mapper using a configuration file
    Map {
        #[arg(short, long)]
        input: String,
        #[arg(short, long)]
        output: String,
        #[arg(short, long)]
        config: String,
    },
    /// Generate a starter mapping configuration from a TSV file
    GenerateConfig {
        #[arg(short, long)]
        input: String,
        #[arg(short, long, default_value = "mapping.json")]
        output: String,
        /// Use a predefined template (gene-abundances, genome-abundances)
        #[arg(short, long)]
        template: Option<String>,
    },
    /// Extract SHACL shapes and a ShEx schema from RDF N-Triples or N-Quads files
    ExtractShapes {
        /// Input N-Triples or N-Quads file(s), plain or gzipped; a graph label is dropped
        #[arg(short, long, num_args = 1.., required = true)]
        input: Vec<String>,
        /// Directory for the output files
        #[arg(short, long, default_value = ".")]
        output_dir: String,
        /// Base name of the output files (default: the name of the first input file)
        #[arg(long)]
        name: Option<String>,
        /// Output format: shacl, shex or both
        #[arg(long, default_value = "both")]
        format: String,
        /// Also write pruned shapes that keep value types with a confidence above CONFIDENCE:SUPPORT
        #[arg(long, value_parser = parse_prune)]
        prune: Option<(f64, u64)>,
        /// Where to emit sh:maxCount 1, a `?` in ShEx: all = where every node of the class has at most
        /// one value, any = where one node of the class has at most one value (QSE's rule)
        #[arg(long, default_value = "all")]
        max_count_rule: String,
        /// Predicate that gives a node its class
        #[arg(long, default_value = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type")]
        type_predicate: String,
        /// Namespace of the shape IRIs
        #[arg(long, default_value = "http://shaclshapes.org/")]
        shape_namespace: String,
        /// Where the value records go when they exceed the RAM budget (--ram-gb): sorted runs that
        /// are merged at the end and removed (default: the output directory)
        #[arg(long)]
        scratch_dir: Option<String>,
    },
}

/// Parses --prune CONFIDENCE:SUPPORT
fn parse_prune(value: &str) -> Result<(f64, u64), String> {
    let (confidence, support) = value
        .split_once(':')
        .ok_or_else(|| format!("expected CONFIDENCE:SUPPORT, for example 0.1:100, not {value}"))?;
    let confidence = confidence
        .parse::<f64>()
        .map_err(|_| format!("bad confidence in {value}"))?;
    let support = support
        .parse::<u64>()
        .map_err(|_| format!("bad support in {value}"))?;
    Ok((confidence, support))
}

// -----------------------------------------------------------------------------
// MAIN ENTRY
// -----------------------------------------------------------------------------

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    // Configure global thread pool
    let threads = if cli.threads > 0 { cli.threads } else { 2 };
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build_global()
        .ok(); // Ignore error if already initialized

    if cli.verbose && cli.threads > 0 {
        println!("Rayon thread pool initialized with {} cores.", threads);
    }

    match &cli.command {
        Commands::GeneAbundances {
            input,
            output,
            abundance_type,
        } => {
            parse_gene_abundances(input, output, abundance_type, cli.ram_gb, cli.verbose)?;
        }
        Commands::GenomeAbundances {
            input,
            output,
            abundance_type,
        } => {
            parse_genome_abundances(input, output, abundance_type, cli.ram_gb, cli.verbose)?;
        }
        Commands::MappingRates {
            maprate,
            mapstats,
            output,
        } => {
            parse_mapping_rates(maprate, mapstats, output, cli.verbose)?;
        }
        Commands::All {
            data_dir,
            output_dir,
        } => {
            process_all(data_dir, output_dir, cli.ram_gb, cli.verbose)?;
        }
        Commands::Convert {
            input,
            output,
            from,
            to,
            graph,
        } => {
            convert_rdf(input, output, from.clone(), to.clone(), graph.clone(), cli.verbose)?;
        }
        Commands::Map {
            input,
            output,
            config,
        } => {
            let config_file = File::open(config)?;
            let config_data: MappingConfig = serde_json::from_reader(config_file)?;
            parse_matrix_generic(input, output, config_data, cli.verbose)?;
        }
        Commands::GenerateConfig {
            input,
            output,
            template,
        } => {
            generate_config(input, output, template.clone())?;
        }
        Commands::ExtractShapes {
            input,
            output_dir,
            name,
            format,
            prune,
            max_count_rule,
            type_predicate,
            shape_namespace,
            scratch_dir,
        } => {
            shapes::extract_shapes(&shapes::ExtractOptions {
                inputs: input.clone(),
                output_dir: output_dir.clone(),
                name: name.clone(),
                ram_gb: cli.ram_gb,
                scratch_dir: scratch_dir.clone(),
                format: format.clone(),
                prune: *prune,
                max_count_rule: max_count_rule.clone(),
                type_predicate: type_predicate.clone(),
                shape_namespace: shape_namespace.clone(),
                verbose: cli.verbose,
            })?;
        }
    }

    Ok(())
}
