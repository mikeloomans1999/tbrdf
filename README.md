# tbrdf

`tbrdf` is a high-performance RDF converter specifically optimized for large-scale genomic data, such as gene and genome abundance matrices. It is designed to be memory-efficient and fast, utilizing parallel processing while respecting system resource constraints.

## Features

- **Fast**: Optimized hot paths using byte-level processing and minimal allocations.
- **Memory efficient**: Stream-based processing handles multi-gigabyte files with low RAM overhead.
- **Parallel processing**: Powered by Rayon for efficient multi-core utilization.
- **Format support**: Generates Turtle (.ttl) and N-Triples (.nt) outputs.
- **Flexible mapping**: Supports both specialized genomic formats and generic TSV-to-RDF mapping via JSON configurations.
- **Shape extraction**: SHACL shapes and ShEx schemas with support and confidence per value type, from N-Triples.

## Performance Note

By default, `tbrdf` is configured to use **at most 2 cores** to ensure it remains a good citizen on shared systems, while still providing significant speedups over single-threaded tools. This can be adjusted via the `--threads` flag.

## Installation

Ensure you have [Rust](https://rustup.rs/) installed.

```bash
cargo build --release
```

The binary will be available at `target/release/tbrdf`.

## Layout

- `src/main.rs`: the command line.
- `src/io.rs`: opening (gzipped) files.
- `src/rdf/`: RDF terms, parsing, prefixes and formatting.
- `src/convert/`: conversion between RDF formats.
- `src/mapping/`: the JSON mapping configuration and the generic table mapper.
- `src/abundance/`: gene and genome abundances, mapping rates, and `all`.
- `src/shapes/`: SHACL and ShEx shape extraction.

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

### 5. Shape Extraction
Extract SHACL shapes and a ShEx schema from RDF N-Triples files, plain or gzipped. Every class gets a
shape with the properties of its nodes, the datatype or class of their values, and how many nodes of
the class have each. It is a port of the exact extraction of [QSE](https://github.com/dkw-aau/qse):
40 million triples take 19 seconds and 1.2 GB of memory, where QSE needs three to five minutes
and 13 to 26 GB depending on its heap setting.
```bash
tbrdf extract-shapes --input catalogue/*.nt.gz --output-dir shapes/ --prune 0.1:100
```
The input files are read twice and never held in memory, and together they form one graph: a
triple that occurs in several of them counts once. The output directory gets
`<name>_shapes.ttl`, `<name>_shapes.shex` and `<name>_classFrequency.csv`, where `<name>` is the
first input file without `.nt` and `.gz`; `--prune CONFIDENCE:SUPPORT` adds the same shapes without
the value types below both thresholds. `--format shacl` or `--format shex` writes one format.

In the shapes, a property is required (`sh:minCount 1`) where every node of the class has it, and
single-valued (`sh:maxCount 1`) where every node has at most one value. `--max-count-rule any`
switches the latter to QSE's rule, where one node with a single value is enough.

## Acknowledgements

`extract-shapes` implements the exact shape extraction of QSE (Quality Shapes Extraction), with its support and
confidence per value type and its pruning. Please cite the QSE paper when you use it:

> Kashif Rabbani, Matteo Lissandrini and Katja Hose. Extraction of Validating Shapes from Very Large Knowledge
> Graphs. *Proceedings of the VLDB Endowment* 16(5):1023-1032, 2023.
> [doi:10.14778/3579075.3579078](https://doi.org/10.14778/3579075.3579078) ·
> code: [github.com/dkw-aau/qse](https://github.com/dkw-aau/qse) (MIT licence)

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
