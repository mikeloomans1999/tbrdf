# tbrdf

`tbrdf` is a high-performance RDF converter specifically optimized for large-scale genomic data, such as gene and genome abundance matrices. It is designed to be memory-efficient and fast, utilizing parallel processing while respecting system resource constraints.

## Features

- **Fast**: Optimized hot paths using byte-level processing and minimal allocations.
- **Memory efficient**: Stream-based processing handles multi-gigabyte files with low RAM overhead.
- **Parallel processing**: Powered by Rayon for efficient multi-core utilization.
- **Format support**: Generates Turtle (.ttl) and N-Triples (.nt) outputs.
- **Flexible mapping**: Supports both specialized genomic formats and generic TSV-to-RDF mapping via JSON configurations.

## Performance Note

By default, `tbrdf` is configured to use **at most 2 cores** to ensure it remains a good citizen on shared systems, while still providing significant speedups over single-threaded tools. This can be adjusted via the `--threads` flag.

## Installation

Ensure you have [Rust](https://rustup.rs/) installed.

```bash
cargo build --release
```

The binary will be available at `target/release/tbrdf`.

## Usage

### 1. Gene Abundances
Convert a gene abundance TSV file to RDF.
```bash
tbrdf gene-abundances --input data.tsv --output data.nt
```

### 2. Genome Abundances
Convert a genome abundance TSV file to RDF.
```bash
tbrdf genome-abundances --input data.tsv --output data.nt
```

### 3. Generic Conversion
Convert any TSV to RDF using a custom mapping configuration.
```bash
tbrdf generic --input data.tsv --output data.nt --config mapping.json
```

### 4. RDF Format Conversion
Convert between RDF formats (e.g., NTriples to Turtle).
```bash
tbrdf convert --input data.nt --output data.ttl
```

## Mapping Configuration (JSON)

For the `generic` command, you can specify how columns map to RDF subjects, predicates, and objects.

Example `mapping.json`:
```json
{
  "name": "My Mapping",
  "prefixes": {
    "ex": "http://example.org/",
    "xsd": "http://www.w3.org/2001/XMLSchema#"
  },
  "subject": {
    "uri_template": "Entity/{col0}",
    "types": ["ex:Entity"],
    "label_template": "Item {col0}",
    "properties": [
      {
        "predicate": "ex:value",
        "value_template": "{col1}",
        "is_uri": false,
        "datatype": "double"
      }
    ]
  }
}
```

## Benchmarking

A `bench.sh` script is provided to run performance tests and verify core usage.

```bash
./bench.sh
```
