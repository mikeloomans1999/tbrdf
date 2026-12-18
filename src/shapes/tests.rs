use super::*;
use super::{count::*, model::*, output::*, read::*, runs::*, terms::*};
use flate2::write::GzEncoder;
use std::io::{Cursor, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
const SHAPES: &str = "http://shaclshapes.org/";
const PERSON: &str = "http://ex.org/Person";
const EMPLOYEE: &str = "http://ex.org/Employee";
const STRING: &str = "http://www.w3.org/2001/XMLSchema#string";

/// Three people, one of them also an employee, and a name of a node without a class
const PEOPLE: &str = r#"
<http://ex.org/a> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Person> .
<http://ex.org/a> <http://ex.org/name> "Alice" .
<http://ex.org/a> <http://ex.org/knows> <http://ex.org/b> .
<http://ex.org/a> <http://ex.org/knows> <http://ex.org/c> .
<http://ex.org/b> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Person> .
<http://ex.org/b> <http://ex.org/name> "Bob"@en .
<http://ex.org/b> <http://ex.org/knows> <http://ex.org/x> .
<http://ex.org/c> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Person> .
<http://ex.org/c> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex.org/Employee> .
<http://ex.org/c> <http://ex.org/age> "30"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex.org/c> <http://ex.org/name> "C" .
<http://ex.org/d> <http://ex.org/name> "Dan" .
"#;

fn shapes_of(ntriples: &str) -> Shapes {
    shapes_typed(ntriples, TYPE)
}

fn shapes_typed(ntriples: &str, type_predicate: &str) -> Shapes {
    shapes_from(&[ntriples], type_predicate, usize::MAX)
}

/// An opener for texts that stand in for files named by their number
fn opener(texts: Vec<Vec<u8>>) -> impl Fn(&str) -> io::Result<Box<dyn Read + Send>> {
    move |name: &str| -> io::Result<Box<dyn Read + Send>> { Ok(Box::new(Cursor::new(texts[name.parse::<usize>().expect("a number")].clone()))) }
}

/// The shapes of texts that stand in for files, with a budget of records that may stay in
/// memory; the runs on disk are removed at the end
fn shapes_from(texts: &[&str], type_predicate: &str, budget: usize) -> Shapes {
    let open = opener(texts.iter().map(|text| text.as_bytes().to_vec()).collect());
    let names: Vec<String> = (0..texts.len()).map(|n| n.to_string()).collect();
    let mut extraction = Extraction::new(type_predicate.as_bytes());
    extraction.read_types(&names, 2, &open).unwrap();
    locked(&mut extraction.records).set_budget(budget);
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let given = std::env::temp_dir().join(format!("tbrdf_shapes_runs_{}_{}", std::process::id(), CALLS.fetch_add(1, Ordering::Relaxed)));
    let given = given.to_string_lossy().into_owned();
    let scratch = Scratch { given: Some(given.as_str()), output_dir: "", name: "test", ram_gb: 4.0, taken: 0 };
    extraction.read_constraints(&names, 2, &open, &scratch).unwrap();
    let shapes = extraction.finish(SHAPES).unwrap();
    let runs = std::path::Path::new(&given).join(format!("test.{}-runs", std::process::id()));
    assert!(!runs.exists(), "the runs are removed at the end");
    let _ = std::fs::remove_dir(&given);
    shapes
}

/// The SHACL of shapes as text, to compare two of them
fn shacl(shapes: &Shapes) -> Vec<u8> {
    let mut out = Vec::new();
    write_shacl(&mut out, shapes, MaxCountRule::All, "").unwrap();
    out
}

/// The property shape of a class for a predicate
fn prop<'a>(shapes: &'a Shapes, class: &str, predicate: &str) -> &'a PropShape {
    &shapes
        .shapes
        .iter()
        .find(|shape| shape.class == class)
        .expect("class")
        .props
        .iter()
        .find(|prop| prop.predicate == predicate)
        .expect("predicate")
}

/// The value types of a property with their support
fn supports(prop: &PropShape) -> Vec<(ValueKind, u64)> {
    prop.types.iter().map(|t| (t.kind.clone(), t.support)).collect()
}

fn datatype(iri: &str) -> ValueKind {
    ValueKind::Datatype(iri.to_string())
}

fn class(iri: &str) -> ValueKind {
    ValueKind::Class(iri.to_string())
}

fn predicates<'a>(shapes: &'a Shapes, class: &str) -> Vec<&'a str> {
    shapes
        .shapes
        .iter()
        .find(|shape| shape.class == class)
        .expect("class")
        .props
        .iter()
        .map(|prop| prop.predicate.as_str())
        .collect()
}

/// A parsed line as text, with the bytes of its object in brackets
fn show(line: &str) -> String {
    let term = |term: Term| match term {
        Term::Iri(iri) => text(iri),
        Term::Blank(label) => format!("_:{}", text(label)),
        Term::Datatype(Datatype::Iri(iri)) => text(iri),
        Term::Datatype(Datatype::Lang) => "rdf:langString".to_string(),
        Term::Datatype(Datatype::Plain) => "xsd:string".to_string(),
    };
    match parse_line(line.as_bytes()) {
        Some((subject, predicate, object, bytes)) => {
            format!("({} {} {})[{}]", term(subject), text(predicate), term(object), text(bytes))
        }
        None => "None".to_string(),
    }
}

#[test]
fn lines() {
    assert_eq!(show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> ."), "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]");
    assert_eq!(show("_:a <http://ex.org/p> _:b ."), "(_:a http://ex.org/p _:b)[_:b]");
    assert_eq!(
        show(r#"<http://ex.org/a> <http://ex.org/p> "30"^^<http://www.w3.org/2001/XMLSchema#integer> ."#),
        "(http://ex.org/a http://ex.org/p http://www.w3.org/2001/XMLSchema#integer)[\"30\"^^<http://www.w3.org/2001/XMLSchema#integer>]"
    );
    assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "Bob"@en ."#), "(http://ex.org/a http://ex.org/p rdf:langString)[\"Bob\"@en]");
    assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "Alice" ."#), "(http://ex.org/a http://ex.org/p xsd:string)[\"Alice\"]");
    // Quotes and backslashes inside a literal
    assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "say \"hi\"" ."#), r#"(http://ex.org/a http://ex.org/p xsd:string)["say \"hi\""]"#);
    assert_eq!(show(r#"<http://ex.org/a> <http://ex.org/p> "C:\\" ."#), r#"(http://ex.org/a http://ex.org/p xsd:string)["C:\\"]"#);
    assert!(show("\t <http://ex.org/a> <http://ex.org/p> <http://ex.org/b> .\r\n").starts_with("(http://ex.org/a"));
    // N-Quads: the graph label is dropped, be it an IRI or a blank node
    assert_eq!(show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> <http://ex.org/g> ."), "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]");
    assert_eq!(show("<http://ex.org/a> <http://ex.org/p> _:b _:g ."), "(http://ex.org/a http://ex.org/p _:b)[_:b]");
    assert_eq!(show("<http://ex.org/a> <http://ex.org/p> \"Alice\" <http://ex.org/g> . # in a graph"), "(http://ex.org/a http://ex.org/p xsd:string)[\"Alice\"]");
    assert_eq!(
        show("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> . # comment"),
        "(http://ex.org/a http://ex.org/p http://ex.org/b)[<http://ex.org/b>]"
    );
    for line in ["", "# a comment", "this is not RDF", r#"<http://ex.org/a> <http://ex.org/p> "unterminated ."#, "<http://ex.org/a> <http://ex.org/p> 5 .", r#"<http://ex.org/a> "a literal predicate" <http://ex.org/b> ."#, r#"<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> ; <http://ex.org/q> <http://ex.org/c> ."#,
        r#"<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> "a literal is no graph" ."#,
        "<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> <http://ex.org/g> <http://ex.org/h> ."] {
        assert_eq!(show(line), "None", "{line}");
    }
}

#[test]
fn typed_nodes() {
    let a = node_hash(Term::Iri(b"http://ex.org/a"));
    let mut nodes = TypedNodes::new();
    nodes.add(a, 7);
    nodes.add(a, 7); // the same type triple again
    nodes.add(a, 9);
    nodes.add(node_hash(Term::Blank(b"a")), 9); // not the IRI with the same label
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes.classes(), 2);
    assert_eq!(nodes.classes_of(nodes.get(a).unwrap()), [7, 9]);
    assert_eq!(nodes.class_nodes, [0, 0, 0, 0, 0, 0, 0, 1, 0, 2]);
}

#[test]
fn support_and_cardinality() {
    let shapes = shapes_of(PEOPLE);
    assert_eq!((shapes.triples, shapes.typed_nodes, shapes.classes), (12, 3, 2));
    let classes: Vec<&str> = shapes.shapes.iter().map(|shape| shape.class.as_str()).collect();
    assert_eq!(classes, [EMPLOYEE, PERSON]);
    let person = &shapes.shapes[1];
    assert_eq!((person.label.as_str(), person.instances), ("http://shaclshapes.org/PersonShape", 3));

    let type_ = prop(&shapes, PERSON, TYPE);
    assert!(type_.is_type);
    assert_eq!(type_.label, "http://shaclshapes.org/instanceTypePersonShapeProperty");
    assert_eq!(supports(type_), [(class(PERSON), 3)]);

    let name = prop(&shapes, PERSON, "http://ex.org/name");
    assert_eq!(
        supports(name),
        [(datatype("http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"), 1), (datatype(STRING), 2)]
    );
    assert_eq!((name.nodes, name.single), (3, 3));
    assert!(!name.min_count(3)); // two of the three people have a plain name
    assert!(name.max_count(MaxCountRule::All));

    // a knows two people, b one node without a class
    let knows = prop(&shapes, PERSON, "http://ex.org/knows");
    assert_eq!(supports(knows), [(class(EMPLOYEE), 1), (class(PERSON), 1), (ValueKind::Undefined, 1)]);
    assert_eq!((knows.nodes, knows.single), (2, 1));
    assert!(!knows.min_count(3));
    assert!(!knows.max_count(MaxCountRule::All));
    assert!(knows.max_count(MaxCountRule::Any));

    let age = prop(&shapes, EMPLOYEE, "http://ex.org/age");
    assert_eq!(supports(age), [(datatype("http://www.w3.org/2001/XMLSchema#integer"), 1)]);
    assert!(age.min_count(1) && age.max_count(MaxCountRule::All));
    assert!(!prop(&shapes, PERSON, "http://ex.org/age").min_count(3));
}

#[test]
fn a_value_counts_once_whatever_the_classes_of_its_object() {
    // o1 has one class and o2 three; each occurs twice, as in two input files
    let shapes = shapes_of(&format!(
        r#"<http://ex.org/d> <{TYPE}> <http://ex.org/Dataset> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o2> .
<http://ex.org/o1> <{TYPE}> <http://ex.org/A> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/B> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/A> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/C> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o2> ."#
    ));
    let part = prop(&shapes, "http://ex.org/Dataset", "http://ex.org/part");
    assert_eq!(
        supports(part),
        [(class("http://ex.org/A"), 1), (class("http://ex.org/B"), 1), (class("http://ex.org/C"), 1)]
    );
    assert_eq!((part.nodes, part.single), (1, 0));
}

#[test]
fn a_triple_that_occurs_again_is_the_same_value() {
    let shapes = shapes_of(&format!(
        r#"<http://ex.org/a> <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/name> "A" .
<http://ex.org/a> <http://ex.org/name> "A" .
<http://ex.org/a> <http://ex.org/age> "1" .
<http://ex.org/a> <http://ex.org/age> "2" .
<http://ex.org/a> <{TYPE}> <{PERSON}> ."#
    ));
    assert_eq!(shapes.shapes[0].instances, 1);
    let name = prop(&shapes, PERSON, "http://ex.org/name");
    assert_eq!(supports(name), [(datatype(STRING), 1)]);
    assert_eq!((name.nodes, name.single), (1, 1));
    assert!(name.min_count(1) && name.max_count(MaxCountRule::All));
    let age = prop(&shapes, PERSON, "http://ex.org/age");
    assert_eq!((age.nodes, age.single), (1, 0)); // two literals with one datatype are two values
    assert!(!age.max_count(MaxCountRule::All));
}

#[test]
fn values_are_told_apart_by_their_bytes() {
    let shapes = shapes_of(&format!(
        r#"<http://ex.org/a> <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/name> "A" .
<http://ex.org/a> <http://ex.org/name> "A"@en .
<http://ex.org/a> <http://ex.org/name> "A"^^<{STRING}> .
<http://ex.org/a> <http://ex.org/name> "A"^^<{STRING}> .
<http://ex.org/a> <http://ex.org/doc> <http://ex.org/x> .
<http://ex.org/a> <http://ex.org/doc> <http://ex.org/x> .
<http://ex.org/a> <http://ex.org/doc> <http://ex.org/y> .
_:b <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/doc> _:b .
<http://ex.org/a> <http://ex.org/doc> _:b ."#
    ));
    let name = prop(&shapes, PERSON, "http://ex.org/name");
    assert_eq!(supports(name), [(datatype("http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"), 1), (datatype(STRING), 1)]);
    assert_eq!((name.nodes, name.single), (1, 0)); // "A", "A"@en and "A"^^xsd:string are three values
    let doc = prop(&shapes, PERSON, "http://ex.org/doc");
    // One node: every type of its values has the support 1
    assert_eq!(supports(doc), [(ValueKind::Undefined, 1), (ValueKind::Blank, 1)]);
    assert_eq!((doc.nodes, doc.single), (1, 0)); // x, y and _:b are three values
}

#[test]
fn blank_nodes_and_nodes_without_a_class() {
    let shapes = shapes_of(&format!(
        r#"_:b1 <{TYPE}> <{PERSON}> .
_:b1 <http://ex.org/doc> _:b2 .
<http://ex.org/a> <{TYPE}> <{PERSON}> .
<http://ex.org/a> <http://ex.org/doc> "12:30" .
<http://ex.org/x> <http://ex.org/doc> <http://ex.org/y> ."#
    ));
    let doc = prop(&shapes, PERSON, "http://ex.org/doc");
    // A plain literal with a colon is a literal; the triple of the node without a class is not counted
    assert_eq!(supports(doc), [(datatype(STRING), 1), (ValueKind::Blank, 1)]);
}

#[test]
fn another_type_predicate() {
    let shapes = shapes_typed(
        r#"<http://ex.org/a> <http://ex.org/kind> <http://ex.org/Person> .
<http://ex.org/a> <http://ex.org/name> "A" ."#,
        "http://ex.org/kind",
    );
    assert_eq!(shapes.classes, 1);
    assert!(prop(&shapes, PERSON, "http://ex.org/kind").is_type);
    assert_eq!(supports(prop(&shapes, PERSON, "http://ex.org/name")), [(datatype(STRING), 1)]);
}

#[test]
fn classes_with_the_same_local_name_get_their_own_shape() {
    let shapes = shapes_of(&format!(
        r#"<http://gbol.life/0.1/g> <{TYPE}> <http://gbol.life/0.1/Sample> .
<http://gbol.life/0.1/g> <http://gbol.life/0.1/genome> "x" .
<http://jermontology.org/ontology/JERMOntology#s> <{TYPE}> <http://jermontology.org/ontology/JERMOntology#Sample> ."#
    ));
    let labels: Vec<&str> = shapes.shapes.iter().map(|shape| shape.label.as_str()).collect();
    assert_eq!(labels, ["http://shaclshapes.org/SampleShape", "http://shaclshapes.org/SampleShape_2"]);
    assert_eq!(predicates(&shapes, "http://gbol.life/0.1/Sample"), ["http://gbol.life/0.1/genome", TYPE]);
    assert_eq!(predicates(&shapes, "http://jermontology.org/ontology/JERMOntology#Sample"), [TYPE]);
}

#[test]
fn pruning() {
    let shapes = shapes_of(PEOPLE);
    let common = shapes.pruned(0.5, 1);
    assert_eq!(predicates(&common, PERSON), ["http://ex.org/name", TYPE]);
    assert_eq!(supports(prop(&common, PERSON, "http://ex.org/name")), [(datatype(STRING), 2)]);
    assert_eq!(predicates(&common, EMPLOYEE), ["http://ex.org/age", "http://ex.org/name", TYPE]);

    // A support above 2 leaves the three people only their type, and leaves the employee out
    let large = shapes.pruned(0.0, 2);
    assert_eq!(predicates(&large, PERSON), [TYPE]);
    assert_eq!(large.shapes.len(), 1);
}

#[test]
fn shacl_output() {
    let mut all = Vec::new();
    write_shacl(&mut all, &shapes_of(PEOPLE), MaxCountRule::All, "").unwrap();
    let ttl = String::from_utf8(all).unwrap();
    assert!(ttl.starts_with(&format!(
        "# SHACL shapes extracted with tbrdf {VERSION} extract-shapes\n# 12 triples; 3 nodes with a class in 2 classes.\n"
    )));
    assert!(ttl.contains("@prefix exorg: <http://ex.org/> .\n@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n@prefix sh: <http://www.w3.org/ns/shacl#> .\n@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n"));
    assert!(ttl.contains(
        r#"
<http://shaclshapes.org/PersonShape> a sh:NodeShape ;
    sh:targetClass exorg:Person ;
    <http://shaclshapes.org/support> 3 ;
    sh:property <http://shaclshapes.org/agePersonShapeProperty> ,
        <http://shaclshapes.org/knowsPersonShapeProperty> ,
        <http://shaclshapes.org/namePersonShapeProperty> ,
        <http://shaclshapes.org/instanceTypePersonShapeProperty> .
"#
    ));
    assert!(ttl.contains(
        r#"
<http://shaclshapes.org/ageEmployeeShapeProperty> a sh:PropertyShape ;
    sh:path exorg:age ;
    sh:datatype xsd:integer ;
    sh:nodeKind sh:Literal ;
    <http://shaclshapes.org/support> 1 ;
    <http://shaclshapes.org/confidence> "1.0000"^^xsd:double ;
    sh:minCount 1 ;
    sh:maxCount 1 .
"#
    ));
    assert!(ttl.contains(
        r#"
<http://shaclshapes.org/instanceTypePersonShapeProperty> a sh:PropertyShape ;
    sh:path rdf:type ;
    sh:in ( exorg:Person ) ;
    <http://shaclshapes.org/support> 3 ;
    <http://shaclshapes.org/confidence> "1.0000"^^xsd:double .
"#
    ));
    assert!(ttl.contains(
        r#"sh:or (
        [ sh:datatype rdf:langString ; sh:nodeKind sh:Literal ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]
        [ sh:datatype xsd:string ; sh:nodeKind sh:Literal ; <http://shaclshapes.org/support> 2 ; <http://shaclshapes.org/confidence> "0.6667"^^xsd:double ]
    ) ;
    sh:maxCount 1 ."#
    ));
    assert!(ttl.contains(
        r#"[ sh:class exorg:Employee ; sh:nodeKind sh:IRI ; sh:node <http://shaclshapes.org/EmployeeShape> ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]
        [ sh:class exorg:Person ; sh:nodeKind sh:IRI ; sh:node <http://shaclshapes.org/PersonShape> ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]
        [ sh:nodeKind sh:IRI ; <http://shaclshapes.org/support> 1 ; <http://shaclshapes.org/confidence> "0.3333"^^xsd:double ]"#
    ));
    assert_eq!(ttl.matches("\n    sh:maxCount 1").count(), 4);

    // QSE's rule adds knows: one of its two nodes has a single value
    let mut any = Vec::new();
    write_shacl(&mut any, &shapes_of(PEOPLE), MaxCountRule::Any, "").unwrap();
    assert_eq!(String::from_utf8(any).unwrap().matches("\n    sh:maxCount 1").count(), 5);
}

#[test]
fn shex_output() {
    let mut out = Vec::new();
    write_shex(&mut out, &shapes_of(PEOPLE), MaxCountRule::All, "").unwrap();
    let shex = String::from_utf8(out).unwrap();
    assert!(shex.contains(
        r#"PREFIX exorg: <http://ex.org/>
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>

<http://shaclshapes.org/EmployeeShape> EXTRA rdf:type {
    exorg:age xsd:integer ;    # 1 of 1 nodes (100.0%)
    exorg:name xsd:string ;    # 1 of 1 nodes (100.0%)
    rdf:type [ exorg:Employee ] ;    # 1 of 1 nodes (100.0%)
}
"#
    ));
    assert!(shex.contains(
        r#"    exorg:name ( rdf:langString OR xsd:string ) ? ;    # 3 of 3 nodes (100.0%); values rdf:langString (1), xsd:string (2)
"#
    ));
    assert!(shex.contains(
        r#"    ( exorg:knows IRI@<http://shaclshapes.org/EmployeeShape> | exorg:knows IRI@<http://shaclshapes.org/PersonShape> | exorg:knows IRI ) * ;    # 2 of 3 nodes (66.7%); values exorg:Employee (1), exorg:Person (1), IRI (1)
"#
    ));
    assert!(shex.contains(r#"    exorg:age xsd:integer ? ;    # 1 of 3 nodes (33.3%)"#));
}

#[test]
fn several_classes_of_one_property_are_an_or_of_shape_references() {
    let shapes = shapes_of(&format!(
        r#"<http://ex.org/d> <{TYPE}> <http://ex.org/Dataset> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/part> <http://ex.org/o2> .
<http://ex.org/o1> <{TYPE}> <http://ex.org/A> .
<http://ex.org/o2> <{TYPE}> <http://ex.org/B> .
<http://ex.org/d> <http://ex.org/doc> <http://ex.org/o1> .
<http://ex.org/d> <http://ex.org/doc> <http://ex.org/x> ."#
    ));
    let mut out = Vec::new();
    write_shex(&mut out, &shapes, MaxCountRule::All, "").unwrap();
    let shex = String::from_utf8(out).unwrap();
    assert!(shex.contains(
        "    exorg:part ( @<http://shaclshapes.org/AShape> OR @<http://shaclshapes.org/BShape> ) + ;"
    ));
    // A class next to a node without one is a group of alternatives
    assert!(shex.contains("    ( exorg:doc IRI@<http://shaclshapes.org/AShape> | exorg:doc IRI ) + ;"));
}

#[test]
fn files_gzip_and_pruning() {
    let dir = std::env::temp_dir().join(format!("tbrdf_shapes_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let plain = dir.join("people.nt");
    std::fs::write(&plain, PEOPLE).unwrap();
    let gz = dir.join("extra.nt.gz");
    let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(format!("<http://ex.org/e> <{TYPE}> <{EMPLOYEE}> .\n").as_bytes()).unwrap();
    std::fs::write(&gz, encoder.finish().unwrap()).unwrap();

    extract_shapes(&ExtractOptions {
        inputs: vec![plain.to_string_lossy().into_owned(), gz.to_string_lossy().into_owned()],
        output_dir: dir.join("out").to_string_lossy().into_owned(),
        name: None,
        format: "both".to_string(),
        prune: Some((0.5, 1)),
        max_count_rule: "all".to_string(),
        type_predicate: TYPE.to_string(),
        shape_namespace: SHAPES.to_string(),
        ram_gb: 4.0,
        scratch_dir: None,
        verbose: false,
    })
    .unwrap();

    let read = |file: &str| std::fs::read_to_string(dir.join("out").join(file)).unwrap();
    // The output files are named after the first input file
    assert_eq!(read("people_classFrequency.csv"), "Class,Frequency\nhttp://ex.org/Employee,2\nhttp://ex.org/Person,3\n");
    assert!(read("people_shapes.ttl").contains("<http://shaclshapes.org/support> 2 ;"));
    assert!(read("people_shapes.shex").contains("    exorg:age xsd:integer ? ;"));
    let pruned = read("people_shapes_c0.5_s1.shex");
    assert!(pruned.starts_with(&format!(
        "# ShEx schema extracted with tbrdf {VERSION} extract-shapes Pruned: only value types with a confidence above 0.5 are listed.\n"
    )));
    assert_eq!(pruned.matches(" EXTRA rdf:type {").count(), 2);
    assert!(read("people_shapes_c0.5_s1.ttl").contains("sh:datatype xsd:string ;\n    sh:nodeKind sh:Literal ;"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn blocks_end_on_line_breaks() {
    let text: Vec<u8> = (0..300).flat_map(|i| format!("{i:04}\n").into_bytes()).collect();
    let mut joined = Vec::new();
    for chunk in chunks(&mut Cursor::new(text.clone()), 7).map(Result::unwrap) {
        assert!(chunk.ends_with(b"\n"));
        assert!(Lines::new(&chunk).all(|line| line.len() == 4));
        joined.extend(chunk);
    }
    assert_eq!(joined, text);
}

#[test]
fn blocks_with_long_lines_and_without_a_final_line_break() {
    let mut text: Vec<u8> = Vec::new();
    for i in 0..50 {
        text.extend_from_slice(format!("short{i}\n{}\n", "x".repeat(10_000 + i)).as_bytes());
    }
    text.extend_from_slice(b"last line without a line break");
    let mut blocks = Blocks::new(Cursor::new(text.clone()), 64);
    let (mut joined, mut lines): (Vec<u8>, Vec<String>) = (Vec::new(), Vec::new());
    while let Some(block) = blocks.next_block().unwrap() {
        assert!(block.ends_with(b"\n") || block.ends_with(b"line break"));
        assert!(block.len() >= 64 || block.len() == 7 || block.len() == 8);
        lines.extend(Lines::new(block).map(|line| String::from_utf8_lossy(line).into_owned()));
        joined.extend_from_slice(block);
    }
    assert_eq!(joined, text);
    assert_eq!(lines.len(), 101);
    assert_eq!(lines[1].len(), 10_000);
    assert_eq!(lines[99].len(), 10_049);
    assert_eq!(lines[100], "last line without a line break");
    assert!(Blocks::new(Cursor::new(Vec::new()), 64).next_block().unwrap().is_none());
}

#[test]
fn files_that_repeat_triples() {
    // The second file repeats a triple of the first and adds one
    let first = format!("<http://ex.org/a> <{TYPE}> <{PERSON}> .\n<http://ex.org/a> <http://ex.org/name> \"A\" .\n");
    let second = format!("<http://ex.org/a> <http://ex.org/name> \"A\" .\n<http://ex.org/a> <http://ex.org/knows> <http://ex.org/b> .\n");
    let shapes = shapes_from(&[&first, &second], TYPE, usize::MAX);
    assert_eq!(shapes.triples, 4);
    assert_eq!(shapes.records, 4);
    let name = prop(&shapes, PERSON, "http://ex.org/name");
    assert_eq!((name.nodes, name.single), (1, 1));
    assert_eq!(supports(name), [(datatype(STRING), 1)]);

    // The same when the records are sorted into runs of a few records each
    let in_runs = shapes_from(&[&first, &second], TYPE, 3);
    assert_eq!((in_runs.records, in_runs.distinct), (4, 3));
    assert_eq!(shacl(&in_runs), shacl(&shapes));
}

#[test]
fn the_record_vector_is_sized_from_the_first_lines() {
    // The share of all lines, with a margin of a quarter
    let room = room_for(996_000, 1_000_000, 40_000_000);
    assert!((49_839_000..=49_841_000).contains(&room), "{room}");
    let room = room_for(2_000_000, 4_000_000, 10_000_000);
    assert!((6_259_900..=6_260_100).contains(&room), "{room}");
    assert!(room_for(0, 4_000_000, 10_000_000) < 10_100);
}

#[test]
fn a_chunk_that_does_not_fit_waits_for_a_run() {
    let zero = Record { node: 0, prop: 0, value: 0 };
    let records = |n: u64| (0..n).map(|value| Record { value, ..zero }).collect::<Vec<Record>>();
    // Counts the lines of a chunk, sizes the vector once, and takes the chunk
    fn add(sizing: &Sizing, sink: &mut RecordSink, local: &[Record], lines: u64, total: u64) -> (bool, bool) {
        sizing.count(sink, local, lines, total);
        sink.take(local)
    }
    let few = records(100);
    let some = records(400);
    // Before the size is known nothing waits: a chunk goes in whatever the vector holds
    let mut sink = RecordSink::default();
    sink.set_budget(1_000);
    assert_eq!(sink.take(&few), (false, false));
    assert_eq!(sink.take(&few), (false, false));
    assert_eq!((sink.pending.len(), sink.limit), (200, None));
    // A budget of 2,000,000 records: a run is due from 1,000,000. Sized for what the first
    // lines show, 400 records of 1,000 lines out of a million: 501,000 records
    let sizing = Sizing { from: 1, ..Sizing::new() };
    let mut sink = RecordSink::default();
    sink.set_budget(2_000_000);
    assert_eq!(add(&sizing, &mut sink, &some, 1_000, 1_000_000), (false, false));
    assert_eq!((sink.limit, sink.pending.capacity(), sink.pending.len()), (Some(501_000), 501_000, 400));
    // Full: the chunk waits, and the records are due for a run. The vector is not grown
    sink.pending.extend(std::iter::repeat_n(zero, 500_600));
    assert_eq!(add(&sizing, &mut sink, &some, 1, 1_000_000), (true, true));
    assert_eq!((sink.pending.len(), sink.pending.capacity()), (501_000, 501_000));
    // After the run the chunk goes in, into a vector of the same size
    sink.pending.clear();
    assert_eq!(add(&sizing, &mut sink, &some, 1, 1_000_000), (false, false));
    assert_eq!((sink.pending.len(), sink.pending.capacity()), (400, 501_000));

    // Little in the first lines, 100 records of 1,000: an eighth of the budget at least
    let sizing = Sizing { from: 1, ..Sizing::new() };
    let mut sink = RecordSink::default();
    sink.set_budget(2_000_000);
    assert_eq!(add(&sizing, &mut sink, &few, 1_000, 1_000_000), (false, false));
    assert_eq!((sink.limit, sink.pending.capacity()), (Some(250_000), 250_000));

    // A budget of 1,000 records: a run is due from half of it, and with every chunk after
    let sizing = Sizing { from: 1, ..Sizing::new() };
    let mut sink = RecordSink::default();
    sink.set_budget(1_000);
    assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, false));
    assert_eq!(sink.pending.capacity(), 1_000);
    for _ in 0..3 {
        assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, false));
    }
    assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, true));
    assert_eq!(sink.pending.len(), 500);
    for _ in 0..5 {
        assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (false, true));
    }
    assert_eq!((sink.pending.len(), sink.pending.capacity()), (1_000, 1_000));
    // Full: the chunk waits, and the vector is not grown
    assert_eq!(add(&sizing, &mut sink, &few, 1, 1_000_000), (true, true));
    assert_eq!((sink.pending.len(), sink.pending.capacity()), (1_000, 1_000));
    // A chunk too large for the vector on its own is not held back when the vector is empty
    sink.pending.clear();
    let large = records(1_100);
    assert_eq!(add(&sizing, &mut sink, &large, 1, 1_000_000), (false, true));
    assert_eq!(sink.pending.len(), 1_100);

    // A large budget and nothing in the first lines: a GiB of records at least
    let sizing = Sizing { from: 1, ..Sizing::new() };
    let mut sink = RecordSink::default();
    sink.set_budget(usize::MAX);
    assert_eq!(add(&sizing, &mut sink, &[], 1_000_000, 2_000_000), (false, false));
    assert_eq!((sink.limit, sink.pending.capacity()), (Some(67_108_864), 67_108_864));
}

#[test]
fn names() {
    assert_eq!(dataset_name("/data/set_20.nt"), "set_20");
    assert_eq!(dataset_name("/data/set_20.nt.gz"), "set_20");
    assert_eq!(dataset_name("/data/catalogue.ttl.gz"), "catalogue.ttl");
    assert_eq!(dataset_name("genome.nt"), "genome");
    assert_eq!(local_name(b"http://gbol.life/0.1/Sample"), "Sample");
    assert_eq!(local_name(b"http://jermontology.org/ontology/JERMOntology#Sample"), "Sample");
    assert_eq!(local_name(b"http://purl.obolibrary.org/obo/BFO_0000051"), "BFO_0000051");
    assert_eq!(local_name(b"http://ex.org/a%20b"), "a_20b");
    assert_eq!(local_name(b"http://ex.org/"), "Class");
    assert_eq!(
        unique_names(["a", "b", "a", "a", "b"].into_iter().map(String::from)),
        ["a", "b", "a_2", "a_3", "b_2"]
    );
}
#[test]
fn n_quads_are_read_without_their_graph_labels() {
    // The same triples, each in a named graph
    let quads = PEOPLE.replace(" .\n", " <http://ex.org/graph> .\n");
    assert_eq!(shacl(&shapes_typed(&quads, TYPE)), shacl(&shapes_typed(PEOPLE, TYPE)));

    let open = opener(vec![quads.as_bytes().to_vec()]);
    let names = vec!["0".to_string()];
    let mut extraction = Extraction::new(TYPE.as_bytes());
    extraction.read_types(&names, 2, &open).unwrap();
    locked(&mut extraction.records).set_budget(usize::MAX);
    let scratch = Scratch { given: None, output_dir: "", name: "test", ram_gb: 4.0, taken: 0 };
    extraction.read_constraints(&names, 2, &open, &scratch).unwrap();
    assert_eq!((extraction.triples, extraction.quads, extraction.malformed), (12, 12, 0));
    assert_eq!(extraction.typed.len(), 3);
}

#[test]
fn many_runs_give_the_shapes_of_the_records_in_memory() {
    // 3,000 people who know two others each; every triple is in both files, as in a graph
    // that spans files
    let mut text = String::new();
    for i in 0..3_000 {
        text.push_str(&format!("<http://ex.org/p{i}> <{TYPE}> <{PERSON}> .\n"));
        text.push_str(&format!("<http://ex.org/p{i}> <http://ex.org/name> \"p{i}\" .\n"));
        text.push_str(&format!("<http://ex.org/p{i}> <http://ex.org/knows> <http://ex.org/p{}> .\n", (i + 1) % 3_000));
        text.push_str(&format!("<http://ex.org/p{i}> <http://ex.org/knows> <http://ex.org/p{}> .\n", (i + 7) % 3_000));
    }
    let in_memory = shapes_from(&[&text, &text], TYPE, usize::MAX);
    let in_runs = shapes_from(&[&text, &text], TYPE, 2_000);
    assert_eq!((in_memory.records, in_memory.distinct), (24_000, 12_000));
    assert_eq!((in_runs.records, in_runs.distinct), (24_000, 12_000));
    assert_eq!(shacl(&in_runs), shacl(&in_memory));
    let knows = prop(&in_runs, PERSON, "http://ex.org/knows");
    assert_eq!((knows.nodes, knows.single), (3_000, 0)); // two values each: the repeats count once
}

#[test]
fn runs_merge_in_the_order_of_the_sort() {
    let dir = std::env::temp_dir().join(format!("tbrdf_shapes_merge_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let records: Vec<Record> = (0..10_000u64).map(|i| Record { node: (i % 37) as u32, prop: (i % 11) as u32, value: i }).collect();
    // Five runs: every fifth record, each sorted
    let paths: Vec<PathBuf> = (0..5).map(|r| dir.join(format!("run{r}"))).collect();
    for (r, path) in paths.iter().enumerate() {
        let mut run: Vec<Record> = (r..records.len()).step_by(5).map(|i| records[i]).collect();
        run.sort_unstable();
        write_records(&mut run.iter().copied().map(Ok), path).unwrap();
    }
    let merged: Vec<Record> = Merge::open(&paths, &dir).unwrap().map(Result::unwrap).collect();
    let mut sorted = records.clone();
    sorted.sort_unstable();
    assert_eq!(merged, sorted);
    // Fewer runs at once than there are: merged in rounds, to the same records
    let merged: Vec<Record> = Merge::in_rounds(&paths, &dir, 2).unwrap().map(Result::unwrap).collect();
    assert_eq!(merged, sorted);
    let made: Vec<String> =
        std::fs::read_dir(&dir).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
    // Five runs, two at a time: (0, 1), (that, 2), (that, 3) are runs on disk before the last merge
    let mut made: Vec<_> = made.into_iter().filter(|name| name.starts_with("merged")).collect();
    made.sort();
    assert_eq!(made, ["merged0", "merged1", "merged2"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn input_in_another_format_is_an_error_and_writes_nothing() {
    let dir = std::env::temp_dir().join(format!("tbrdf_tables_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let table = dir.join("table.tsv");
    std::fs::write(&table, "sample\tread\nS1\t20\n").unwrap();
    let result = extract_shapes(&ExtractOptions {
        inputs: vec![table.to_string_lossy().into_owned()],
        output_dir: dir.join("out").to_string_lossy().into_owned(),
        name: None,
        format: "both".to_string(),
        prune: None,
        max_count_rule: "all".to_string(),
        type_predicate: TYPE.to_string(),
        shape_namespace: SHAPES.to_string(),
        ram_gb: 4.0,
        scratch_dir: None,
        verbose: false,
    });
    let error = result.err().expect("a table is not RDF");
    assert!(error.to_string().contains("nothing is written"), "{error}");
    assert!(!dir.join("out").exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_budget_leaves_room_for_the_table_of_classes() {
    let gib = 1u64 << 30;
    // 8 GiB, less the table of the classed nodes and the blocks on their way, in whole records
    let ram = 8 * gib as usize;
    let room = budget_from(ram, 300 << 20);
    assert_eq!(room * RECORD_BYTES, (ram - (300 << 20) - read_overhead()) / RECORD_BYTES * RECORD_BYTES);
    // A table larger than the RAM given still leaves the smallest budget
    assert_eq!(budget_from(gib as usize, gib as usize), MIN_RECORD_BUDGET);
    assert_eq!(budget_from(0, 0), MIN_RECORD_BUDGET);
    // The extraction counts the table, or the memory that the process has when that is more
    let mut extraction = Extraction::new(TYPE.as_bytes());
    let open = opener(vec![PEOPLE.as_bytes().to_vec()]);
    let names = vec!["0".to_string()];
    extraction.read_types(&names, 2, &open).unwrap();
    let taken = resident_bytes().max(extraction.typed.table_bytes());
    let budget = extraction.budget_records(8.0) as isize - budget_from(8 * gib as usize, taken) as isize;
    assert!(budget.unsigned_abs() <= (4 << 20) / RECORD_BYTES, "{budget}");
    assert_eq!(extraction.budget_records(0.0), MIN_RECORD_BUDGET);
}
