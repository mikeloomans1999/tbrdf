// ----- // OUTPUT // -----

use ahash::AHashMap;
use std::io::{self, Write};
use std::path::Path;
use crate::io::open_writer;
use super::model::*;
use super::{CONFIDENCE, MaxCountRule, PREFIXES, SUPPORT, VERSION};

pub(super) fn write_output(path: &Path, contents: impl FnOnce(&mut Box<dyn Write + Send>) -> io::Result<()>) -> io::Result<()> {
    let mut out = open_writer(&path.to_string_lossy())?;
    contents(&mut out)?;
    out.flush()
}

pub(super) fn write_class_frequency(out: &mut impl Write, shapes: &Shapes) -> io::Result<()> {
    writeln!(out, "Class,Frequency")?;
    for shape in &shapes.shapes {
        writeln!(out, "{},{}", shape.class, shape.instances)?;
    }
    Ok(())
}

/// The prefixes `required`, one for every namespace of the shapes, with a derived name where the
/// table has none
fn collect_prefixes(shapes: &Shapes, required: &[&str]) -> AHashMap<String, String> {
    let mut prefixes: AHashMap<String, String> = required
        .iter()
        .map(|prefix| {
            let ns = PREFIXES.iter().find(|(name, _)| name == prefix).expect("prefix of the table").1;
            (prefix.to_string(), ns.to_string())
        })
        .collect();
    let mut namespaces: AHashMap<String, usize> = AHashMap::new();
    for iri in shapes.iris() {
        crate::rdf::count_ns(iri, &mut namespaces);
    }
    for ns in namespaces.keys() {
        if let Some((prefix, known)) = PREFIXES.iter().find(|(_, known)| ns.starts_with(known)) {
            prefixes.entry(prefix.to_string()).or_insert_with(|| known.to_string());
            continue;
        }
        let name = crate::rdf::derive_prefix_name(ns);
        if !name.is_empty() && !prefixes.contains_key(&name) {
            prefixes.insert(name, ns.clone());
        }
    }
    prefixes
}

fn iri(pm: &crate::rdf::PrefixMap, iri: &str) -> String {
    let mut buf = String::new();
    pm.format_iri_to_buf(iri, &mut buf);
    buf
}

fn write_prefixes(out: &mut impl Write, prefixes: &AHashMap<String, String>, keyword: &str) -> io::Result<()> {
    let mut sorted: Vec<(&String, &String)> = prefixes.iter().collect();
    sorted.sort();
    for (prefix, ns) in sorted {
        writeln!(out, "{keyword} {prefix}: <{ns}>{}", if keyword == "@prefix" { " ." } else { "" })?;
    }
    Ok(())
}

/// Adds a statement to a subject block; the statements are separated by " ;" and indented
fn statement(block: &mut String, text: &str) {
    block.push_str(" ;\n    ");
    block.push_str(text);
}

pub(super) fn write_shacl(out: &mut impl Write, shapes: &Shapes, rule: MaxCountRule, note: &str) -> io::Result<()> {
    let prefixes = collect_prefixes(shapes, &["rdf", "sh", "xsd"]);
    let pm = crate::rdf::PrefixMap::new(&prefixes, None);
    let shape_of: AHashMap<&str, &str> = shapes.shapes.iter().map(|shape| (shape.class.as_str(), shape.label.as_str())).collect();

    writeln!(out, "# SHACL shapes extracted with tbrdf {VERSION} extract-shapes{note}")?;
    writeln!(
        out,
        "# {} triples; {} nodes with a class in {} classes.",
        shapes.triples, shapes.typed_nodes, shapes.classes
    )?;
    writeln!(out, "# <{SUPPORT}> is the number of nodes of the class with a value of the type and")?;
    writeln!(out, "# <{CONFIDENCE}> the share of the nodes of the class that it is.")?;
    match rule {
        MaxCountRule::All => writeln!(out, "# sh:maxCount 1 is used where every node of the class has at most one value.")?,
        MaxCountRule::Any => writeln!(out, "# sh:maxCount 1 is used where one node of the class has at most one value.")?,
    }
    write_prefixes(out, &prefixes, "@prefix")?;

    for shape in &shapes.shapes {
        let mut block = format!("{} a sh:NodeShape", iri(&pm, &shape.label));
        statement(&mut block, &format!("sh:targetClass {}", iri(&pm, &shape.class)));
        statement(&mut block, &format!("<{SUPPORT}> {}", shape.instances));
        if !shape.props.is_empty() {
            let labels: Vec<String> = shape.props.iter().map(|prop| iri(&pm, &prop.label)).collect();
            statement(&mut block, &format!("sh:property {}", labels.join(" ,\n        ")));
        }
        writeln!(out, "\n{block} .")?;

        for prop in &shape.props {
            let annotations = |t: &ValueType| {
                format!("<{SUPPORT}> {} ; <{CONFIDENCE}> \"{:.4}\"^^xsd:double", t.support, t.confidence(shape.instances))
            };
            let mut block = format!("{} a sh:PropertyShape", iri(&pm, &prop.label));
            statement(&mut block, &format!("sh:path {}", iri(&pm, &prop.predicate)));
            match prop.types.as_slice() {
                // The value of a type triple is the class of the shape
                _ if prop.is_type => {
                    statement(&mut block, &format!("sh:in ( {} )", iri(&pm, &shape.class)));
                    statement(&mut block, &format!("<{SUPPORT}> {}", prop.types[0].support));
                    statement(&mut block, &format!("<{CONFIDENCE}> \"{:.4}\"^^xsd:double", prop.types[0].confidence(shape.instances)));
                }
                [] => {}
                [one] => {
                    for term in value_statements(&one.kind, &pm, &shape_of) {
                        statement(&mut block, &term);
                    }
                    statement(&mut block, &format!("<{SUPPORT}> {}", one.support));
                    statement(&mut block, &format!("<{CONFIDENCE}> \"{:.4}\"^^xsd:double", one.confidence(shape.instances)));
                }
                many => {
                    let members: Vec<String> = many
                        .iter()
                        .map(|t| {
                            format!("{} ; {}", value_statements(&t.kind, &pm, &shape_of).join(" ; "), annotations(t))
                        })
                        .collect();
                    statement(&mut block, &format!("sh:or (\n        [ {} ]\n    )", members.join(" ]\n        [ ")));
                }
            }
            if !prop.is_type {
                if prop.min_count(shape.instances) {
                    statement(&mut block, "sh:minCount 1");
                }
                if prop.max_count(rule) {
                    statement(&mut block, "sh:maxCount 1");
                }
            }
            writeln!(out, "\n{block} .")?;
        }
    }
    Ok(())
}

/// The sh:class, sh:datatype or sh:nodeKind of a value type, with sh:node where the class has a shape
fn value_statements(kind: &ValueKind, pm: &crate::rdf::PrefixMap, shape_of: &AHashMap<&str, &str>) -> Vec<String> {
    match kind {
        ValueKind::Datatype(datatype) => {
            vec![format!("sh:datatype {}", iri(pm, datatype)), "sh:nodeKind sh:Literal".to_string()]
        }
        ValueKind::Class(class) => {
            let mut terms = vec![format!("sh:class {}", iri(pm, class)), "sh:nodeKind sh:IRI".to_string()];
            if let Some(label) = shape_of.get(class.as_str()) {
                terms.push(format!("sh:node {}", iri(pm, label)));
            }
            terms
        }
        ValueKind::Undefined => vec!["sh:nodeKind sh:IRI".to_string()],
        ValueKind::Blank => vec!["sh:nodeKind sh:BlankNode".to_string()],
    }
}

/// The value expression of one value type in ShExC
fn value_expression(kind: &ValueKind, pm: &crate::rdf::PrefixMap, shape_of: &AHashMap<&str, &str>) -> String {
    match kind {
        ValueKind::Datatype(datatype) => iri(pm, datatype),
        ValueKind::Class(class) => match shape_of.get(class.as_str()) {
            // A class set in brackets: pyshexc does not accept "IRI [ <class> ]"
            Some(label) => format!("IRI@{}", iri(pm, label)),
            None => format!("[ {} ]", iri(pm, class)),
        },
        ValueKind::Undefined => "IRI".to_string(),
        ValueKind::Blank => "BNODE".to_string(),
    }
}

/// The value expression of all the value types of a property when one triple constraint can hold
/// them: an OR of shape references, or of datatypes. A datatype list in brackets would be a set of
/// allowed values to pyshex. None when the types are not all of one kind, or a class occurs next
/// to a node without one or to a blank node: those need a group of alternatives on one predicate,
/// which pyshex matches by trying every split of the values and never finishes on a node with
/// thousands.
fn shared_expression(types: &[ValueType], pm: &crate::rdf::PrefixMap, shape_of: &AHashMap<&str, &str>) -> Option<String> {
    let is_datatype = |kind: &ValueKind| matches!(kind, ValueKind::Datatype(_));
    let is_class = |kind: &ValueKind| matches!(kind, ValueKind::Class(_));
    if !(types.iter().all(|t| is_datatype(&t.kind)) || types.iter().all(|t| is_class(&t.kind))) {
        return None;
    }
    let alternatives = types
        .iter()
        .map(|t| -> Option<String> {
            match &t.kind {
                ValueKind::Datatype(datatype) => Some(iri(pm, datatype)),
                ValueKind::Class(class) => Some(format!("@{}", iri(pm, shape_of.get(class.as_str())?))),
                _ => unreachable!("only datatypes or only classes"),
            }
        })
        .collect::<Option<Vec<_>>>()?;
    Some(format!("( {} )", alternatives.join(" OR ")))
}

pub(super) fn write_shex(out: &mut impl Write, shapes: &Shapes, rule: MaxCountRule, note: &str) -> io::Result<()> {
    let prefixes = collect_prefixes(shapes, &["rdf"]);
    let pm = crate::rdf::PrefixMap::new(&prefixes, None);
    let shape_of: AHashMap<&str, &str> = shapes.shapes.iter().map(|shape| (shape.class.as_str(), shape.label.as_str())).collect();

    writeln!(out, "# ShEx schema extracted with tbrdf {VERSION} extract-shapes{note}")?;
    writeln!(out, "# {} triples; {} nodes with a class in {} shapes.", shapes.triples, shapes.typed_nodes, shapes.shapes.len())?;
    if note.is_empty() {
        writeln!(out, "# Every property and value type of the data is listed, so every node of it conforms.")?;
    }
    writeln!(out, "# EXTRA rdf:type lets a node have classes besides the one of its shape.")?;
    writeln!(out, "# Cardinality: none = exactly one, ? = 0..1, + = one or more, * = zero or more.")?;
    writeln!(out, "# A property's comment gives how many of the shape's nodes have it and, per value type, how many have such a value.")?;
    write_prefixes(out, &prefixes, "PREFIX")?;

    for shape in &shapes.shapes {
        writeln!(out, "\n{} EXTRA rdf:type {{", iri(&pm, &shape.label))?;
        for prop in &shape.props {
            let path = iri(&pm, &prop.predicate);
            let mut constraint = if prop.is_type {
                format!("rdf:type [ {} ]", iri(&pm, &shape.class))
            } else if prop.types.len() == 1 {
                format!("{path} {}", value_expression(&prop.types[0].kind, &pm, &shape_of))
            } else if let Some(expression) = shared_expression(&prop.types, &pm, &shape_of) {
                format!("{path} {expression}")
            } else {
                let alternatives: Vec<String> = prop
                    .types
                    .iter()
                    .map(|t| format!("{path} {}", value_expression(&t.kind, &pm, &shape_of)))
                    .collect();
                format!("( {} )", alternatives.join(" | "))
            };
            let min_count = prop.min_count(shape.instances);
            let max_count = prop.max_count(rule);
            if !prop.is_type {
                if let Some(cardinality) = match (min_count, max_count) {
                    (true, true) => None,
                    (true, false) => Some("+"),
                    (false, true) => Some("?"),
                    (false, false) => Some("*"),
                } {
                    constraint.push(' ');
                    constraint.push_str(cardinality);
                }
            }
            // With one value type, its support is the number of nodes with the property; a pruned
            // property may also have values of a type that is not listed
            let single = prop.types.len() == 1;
            let with_property = if single { prop.types[0].support } else { prop.nodes };
            let share = 100.0 * with_property as f64 / shape.instances as f64;
            let mut comment = format!("{with_property} of {} nodes ({share:.1}%)", shape.instances);
            if !single {
                let types: Vec<String> = prop
                    .types
                    .iter()
                    .map(|t| {
                        let name = if t.kind.is_unnamed() {
                            value_expression(&t.kind, &pm, &shape_of)
                        } else {
                            iri(&pm, t.kind.name())
                        };
                        format!("{name} ({})", t.support)
                    })
                    .collect();
                comment.push_str(&format!("; values {}", types.join(", ")));
            }
            writeln!(out, "    {constraint} ;    # {comment}")?;
        }
        writeln!(out, "}}")?;
    }
    Ok(())
}
