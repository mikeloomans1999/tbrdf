// ----- // SHAPES // -----

use super::MaxCountRule;

/// The type of a value: the datatype of a literal, the class of a node, a node without a class,
/// or a blank node
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ValueKind {
    Datatype(String),
    Class(String),
    Undefined,
    Blank,
}

impl ValueKind {
    pub(super) fn name(&self) -> &str {
        match self {
            ValueKind::Datatype(iri) | ValueKind::Class(iri) => iri,
            ValueKind::Undefined | ValueKind::Blank => "",
        }
    }

    pub(super) fn is_unnamed(&self) -> bool {
        matches!(self, ValueKind::Undefined | ValueKind::Blank)
    }
}

#[derive(Clone, Debug)]
pub(super) struct ValueType {
    /// Nodes of the class with a value of the type
    pub(super) support: u64,
    pub(super) kind: ValueKind,
}

impl ValueType {
    pub(super) fn confidence(&self, instances: u64) -> f64 {
        self.support as f64 / instances as f64
    }
}

#[derive(Clone, Debug)]
pub(super) struct PropShape {
    pub(super) predicate: String,
    pub(super) label: String,
    /// Whether this is the type predicate, written as sh:in without a cardinality
    pub(super) is_type: bool,
    /// Nodes of the class with the property
    pub(super) nodes: u64,
    /// Of which with at most one value
    pub(super) single: u64,
    pub(super) types: Vec<ValueType>,
}

impl PropShape {
    pub(super) fn min_count(&self, instances: u64) -> bool {
        self.types.iter().any(|t| t.support == instances)
    }

    pub(super) fn max_count(&self, rule: MaxCountRule) -> bool {
        match rule {
            MaxCountRule::All => self.single == self.nodes,
            MaxCountRule::Any => self.single > 0,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct NodeShape {
    pub(super) class: String,
    /// Nodes of the class
    pub(super) instances: u64,
    pub(super) label: String,
    pub(super) props: Vec<PropShape>,
}

/// The extracted shapes: a node shape per class
#[derive(Clone, Debug)]
pub(super) struct Shapes {
    pub(super) triples: u64,
    pub(super) typed_nodes: usize,
    pub(super) classes: usize,
    pub(super) records: u64,
    /// Value records that are distinct: a triple that occurs again is one value
    pub(super) distinct: u64,
    pub(super) shapes: Vec<NodeShape>,
}

impl Shapes {
    /// QSE's pruning: classes with enough nodes, and the value types with a confidence above
    /// `confidence` and a support above `support`. The type predicate is always kept.
    pub(super) fn pruned(&self, confidence: f64, support: u64) -> Shapes {
        let enough = |value: u64| if support == 1 { value >= support } else { value > support };
        let mut shapes = Vec::new();
        for shape in &self.shapes {
            if !enough(shape.instances) {
                continue;
            }
            let mut props = Vec::new();
            for prop in &shape.props {
                let types: Vec<ValueType> = prop
                    .types
                    .iter()
                    .filter(|t| prop.is_type || (t.confidence(shape.instances) > confidence && enough(t.support)))
                    .cloned()
                    .collect();
                if !types.is_empty() {
                    props.push(PropShape { types, ..prop.clone() });
                }
            }
            shapes.push(NodeShape { props, ..shape.clone() });
        }
        Shapes { shapes, ..self.clone() }
    }

    /// Every class, predicate and datatype in the shapes
    pub(super) fn iris(&self) -> impl Iterator<Item = &str> {
        self.shapes.iter().flat_map(|shape| {
            std::iter::once(shape.class.as_str()).chain(shape.props.iter().flat_map(|prop| {
                std::iter::once(prop.predicate.as_str())
                    .chain(prop.types.iter().map(|t| t.kind.name()).filter(|name| !name.is_empty()))
            }))
        })
    }
}
