// -----------------------------------------------------------------------------
// RDF TERMS
// -----------------------------------------------------------------------------

use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OwnedSubject {
    NamedNode(Arc<str>),
    BlankNode(Arc<str>),
    Triple(Box<OwnedTriple>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OwnedTerm {
    NamedNode(Arc<str>),
    BlankNode(Arc<str>),
    Literal {
        value: Arc<str>,
        lang: Option<Arc<str>>,
        datatype: Option<Arc<str>>,
    },
    Triple(Box<OwnedTriple>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OwnedTriple {
    pub(crate) subject: OwnedSubject,
    pub(crate) predicate: Arc<str>,
    pub(crate) object: OwnedTerm,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OwnedQuad {
    pub(crate) subject: OwnedSubject,
    pub(crate) predicate: Arc<str>,
    pub(crate) object: OwnedTerm,
    pub(crate) graph_name: Option<OwnedSubject>,
}

pub(super) fn to_owned_triple(t: &rio_api::model::Triple) -> OwnedTriple {
    OwnedTriple {
        subject: to_owned_subject(&t.subject),
        predicate: Arc::from(t.predicate.iri),
        object: to_owned_term(&t.object),
    }
}

pub(super) fn to_owned_quad(q: &rio_api::model::Quad) -> OwnedQuad {
    OwnedQuad {
        subject: to_owned_subject(&q.subject),
        predicate: Arc::from(q.predicate.iri),
        object: to_owned_term(&q.object),
        graph_name: q.graph_name.as_ref().map(|g| match g {
            rio_api::model::GraphName::NamedNode(nn) => OwnedSubject::NamedNode(Arc::from(nn.iri)),
            rio_api::model::GraphName::BlankNode(bn) => OwnedSubject::BlankNode(Arc::from(bn.id)),
        }),
    }
}

fn to_owned_subject(s: &rio_api::model::Subject) -> OwnedSubject {
    use rio_api::model::Subject;
    match s {
        Subject::NamedNode(nn) => OwnedSubject::NamedNode(Arc::from(nn.iri)),
        Subject::BlankNode(bn) => OwnedSubject::BlankNode(Arc::from(bn.id)),
        Subject::Triple(t) => OwnedSubject::Triple(Box::new(to_owned_triple(t))),
    }
}

fn to_owned_term(t: &rio_api::model::Term) -> OwnedTerm {
    use rio_api::model::Term;
    match t {
        Term::NamedNode(nn) => OwnedTerm::NamedNode(Arc::from(nn.iri)),
        Term::BlankNode(bn) => OwnedTerm::BlankNode(Arc::from(bn.id)),
        Term::Literal(lit) => {
            use rio_api::model::Literal;
            match lit {
                Literal::Simple { value } => OwnedTerm::Literal {
                    value: Arc::from(*value),
                    lang: None,
                    datatype: None,
                },
                Literal::LanguageTaggedString { value, language } => OwnedTerm::Literal {
                    value: Arc::from(*value),
                    lang: Some(Arc::from(*language)),
                    datatype: None,
                },
                Literal::Typed { value, datatype } => OwnedTerm::Literal {
                    value: Arc::from(*value),
                    lang: None,
                    datatype: Some(Arc::from(datatype.iri)),
                },
            }
        }
        Term::Triple(t) => OwnedTerm::Triple(Box::new(to_owned_triple(t))),
    }
}
