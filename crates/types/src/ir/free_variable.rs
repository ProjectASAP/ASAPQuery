//! Free variables in the IR: a part of a query whose value is fixed only when the
//! query is asked, with a domain the planner knows at planning time.
//!
//! Two representations, by what the free variable parameterizes:
//! - an operator field (window range, quantile level, top-k size, limit) is
//!   a [`Slot`]: `Slot::Value(v)` or `Slot::FreeVariable(id)`;
//! - rows (`host IN $Y`, `bytes > $T`) are a semi- or anti-join with a
//!   free variable relation leaf (`NonASAPOp::FreeVariableRelation`), whose rows
//!   arrive at binding time.
//!
//! The domain of each free variable is declared once in the workload
//! (`asap_types::workload::FreeVariable`), never in the IR: two queries
//! that differ only in what a free variable holds at run time are one memo group.
//!

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The identity of one free variable: `"{intent}.{variable}"` for a row free variable
/// (`"triage.Y"`), `"{written_query_id}.c0"` for the choice of a written
/// query (`"q5.c0"`). Serialized as the bare string.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FreeVariableId(pub String);

impl FreeVariableId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

/// An operator field that is either a value or a free variable. `Value(v)`
/// serializes, compares and hashes like `v`, so an IR without free variables keeps
/// its JSON and its memo; `FreeVariable(id)` serializes as `{"free_variable": "<id>"}`.
#[derive(Clone, PartialEq)]
pub enum Slot<T> {
    Value(T),
    FreeVariable(FreeVariableId),
}

impl<T> Slot<T> {
    /// The value, or `None` for a free variable.
    pub fn value(&self) -> Option<&T> {
        match self {
            Slot::Value(value) => Some(value),
            Slot::FreeVariable(_) => None,
        }
    }

    /// The value. Panics on a free variable: planning and execution read only IR
    /// without free variables, since `optimize` refuses a query that reads one.
    pub fn expect_value(&self) -> &T {
        match self {
            Slot::Value(value) => value,
            Slot::FreeVariable(free_variable) => panic!(
                "free variable {} read where a value is required",
                free_variable.0
            ),
        }
    }

    /// The free variable, or `None` for a value.
    pub fn free_variable(&self) -> Option<&FreeVariableId> {
        match self {
            Slot::Value(_) => None,
            Slot::FreeVariable(free_variable) => Some(free_variable),
        }
    }

    /// The slot with `f` applied to its value; a free variable stays the same free variable.
    pub fn map<U>(&self, f: impl FnOnce(&T) -> U) -> Slot<U> {
        match self {
            Slot::Value(value) => Slot::Value(f(value)),
            Slot::FreeVariable(free_variable) => Slot::FreeVariable(free_variable.clone()),
        }
    }
}

/// A value prints as the bare value, as it serializes: `300s`, not
/// `Value(300s)`; a free variable as `FreeVariable("q5.c0")`.
impl<T: std::fmt::Debug> std::fmt::Debug for Slot<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Slot::Value(value) => value.fmt(f),
            Slot::FreeVariable(free_variable) => f
                .debug_tuple("FreeVariable")
                .field(&free_variable.0)
                .finish(),
        }
    }
}

/// A slot equals a value when it holds that value; a free variable equals no value.
impl<T: PartialEq> PartialEq<T> for Slot<T> {
    fn eq(&self, other: &T) -> bool {
        self.value() == Some(other)
    }
}

/// The serialized form of `Slot::FreeVariable`: `{"free_variable": "<id>"}`, no other key.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FreeVariableObject {
    free_variable: FreeVariableId,
}

/// `Slot`'s serialized form: a free variable object, else the bare value.
#[derive(Deserialize)]
#[serde(untagged)]
enum SlotForm<T> {
    FreeVariable(FreeVariableObject),
    Value(T),
}

impl<T: Serialize> Serialize for Slot<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Slot::Value(value) => value.serialize(serializer),
            Slot::FreeVariable(free_variable) => FreeVariableObject {
                free_variable: free_variable.clone(),
            }
            .serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Slot<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match SlotForm::deserialize(deserializer)? {
            SlotForm::FreeVariable(object) => Slot::FreeVariable(object.free_variable),
            SlotForm::Value(value) => Slot::Value(value),
        })
    }
}

/// `Slot<f64>` in the form of [`crate::serde_f64`]: a finite value as a
/// number, a non-finite one as a string, a free variable as `{"free_variable": "<id>"}`.
pub(crate) mod slot_f64 {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::{FreeVariableObject, Slot};

    pub fn serialize<S: Serializer>(slot: &Slot<f64>, serializer: S) -> Result<S::Ok, S::Error> {
        match slot {
            Slot::Value(value) => crate::serde_f64::serialize(value, serializer),
            Slot::FreeVariable(free_variable) => FreeVariableObject {
                free_variable: free_variable.clone(),
            }
            .serialize(serializer),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Slot<f64>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Form {
            FreeVariable(FreeVariableObject),
            Value(#[serde(deserialize_with = "crate::serde_f64::deserialize")] f64),
        }
        Ok(match Form::deserialize(deserializer)? {
            Form::FreeVariable(object) => Slot::FreeVariable(object.free_variable),
            Form::Value(value) => Slot::Value(value),
        })
    }
}
