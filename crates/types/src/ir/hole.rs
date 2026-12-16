//! Holes in the IR: a part of a query whose value is fixed only when the
//! query is asked, with a domain the planner knows at planning time.
//!
//! Two representations, by what the hole parameterizes:
//! - an operator field (window range, quantile level, top-k size, limit) is
//!   a [`Slot`]: `Slot::Value(v)` or `Slot::Hole(id)`;
//! - rows (`host IN $Y`, `bytes > $T`) are a semi- or anti-join with a
//!   hole relation leaf (`NonASAPOp::HoleRelation`), whose rows
//!   arrive at binding time.
//!
//! The domain of each hole is declared once in the workload
//! (`asap_types::workload::Hole`), never in the IR: two queries
//! that differ only in what a hole holds at run time are one memo group.
//!

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The identity of one hole: `"{intent}.{variable}"` for a row hole
/// (`"triage.Y"`), `"{written_query_id}.c0"` for the choice of a written
/// query (`"q5.c0"`). Serialized as the bare string.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HoleId(pub String);

impl HoleId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

/// An operator field that is either a value or a hole. `Value(v)`
/// serializes, compares and hashes like `v`, so an IR without holes keeps
/// its JSON and its memo; `Hole(id)` serializes as `{"hole": "<id>"}`.
#[derive(Clone, PartialEq)]
pub enum Slot<T> {
    Value(T),
    Hole(HoleId),
}

impl<T> Slot<T> {
    /// The value, or `None` for a hole.
    pub fn value(&self) -> Option<&T> {
        match self {
            Slot::Value(value) => Some(value),
            Slot::Hole(_) => None,
        }
    }

    /// The value. Panics on a hole: planning and execution read only IR
    /// without holes, since `optimize` refuses a query that reads one.
    pub fn expect_value(&self) -> &T {
        match self {
            Slot::Value(value) => value,
            Slot::Hole(hole) => panic!("hole {} read where a value is required", hole.0),
        }
    }

    /// The hole, or `None` for a value.
    pub fn hole(&self) -> Option<&HoleId> {
        match self {
            Slot::Value(_) => None,
            Slot::Hole(hole) => Some(hole),
        }
    }

    /// The slot with `f` applied to its value; a hole stays the same hole.
    pub fn map<U>(&self, f: impl FnOnce(&T) -> U) -> Slot<U> {
        match self {
            Slot::Value(value) => Slot::Value(f(value)),
            Slot::Hole(hole) => Slot::Hole(hole.clone()),
        }
    }
}

/// A value prints as the bare value, as it serializes: `300s`, not
/// `Value(300s)`; a hole as `Hole("q5.c0")`.
impl<T: std::fmt::Debug> std::fmt::Debug for Slot<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Slot::Value(value) => value.fmt(f),
            Slot::Hole(hole) => f.debug_tuple("Hole").field(&hole.0).finish(),
        }
    }
}

/// A slot equals a value when it holds that value; a hole equals no value.
impl<T: PartialEq> PartialEq<T> for Slot<T> {
    fn eq(&self, other: &T) -> bool {
        self.value() == Some(other)
    }
}

/// The serialized form of `Slot::Hole`: `{"hole": "<id>"}`, no other key.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HoleObject {
    hole: HoleId,
}

/// `Slot`'s serialized form: a hole object, else the bare value.
#[derive(Deserialize)]
#[serde(untagged)]
enum SlotForm<T> {
    Hole(HoleObject),
    Value(T),
}

impl<T: Serialize> Serialize for Slot<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Slot::Value(value) => value.serialize(serializer),
            Slot::Hole(hole) => HoleObject { hole: hole.clone() }.serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Slot<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match SlotForm::deserialize(deserializer)? {
            SlotForm::Hole(object) => Slot::Hole(object.hole),
            SlotForm::Value(value) => Slot::Value(value),
        })
    }
}

/// `Slot<f64>` in the form of [`crate::serde_f64`]: a finite value as a
/// number, a non-finite one as a string, a hole as `{"hole": "<id>"}`.
pub(crate) mod slot_f64 {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::{HoleObject, Slot};

    pub fn serialize<S: Serializer>(slot: &Slot<f64>, serializer: S) -> Result<S::Ok, S::Error> {
        match slot {
            Slot::Value(value) => crate::serde_f64::serialize(value, serializer),
            Slot::Hole(hole) => HoleObject { hole: hole.clone() }.serialize(serializer),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Slot<f64>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Form {
            Hole(HoleObject),
            Value(#[serde(deserialize_with = "crate::serde_f64::deserialize")] f64),
        }
        Ok(match Form::deserialize(deserializer)? {
            Form::Hole(object) => Slot::Hole(object.hole),
            Form::Value(value) => Slot::Value(value),
        })
    }
}
