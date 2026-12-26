//! The canonical form decides as JSON text did, on values that typed `==`
//! accepts, and hashes consistently with its equality.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;

use serde::Serialize;

use super::*;

fn hash<T: Serialize + ?Sized>(value: &T, floats: FloatBits) -> u64 {
    let mut hasher = DefaultHasher::new();
    canonical_hash(value, floats, &mut hasher);
    hasher.finish()
}

/// The decision hash-consing made with JSON: typed `==` confirmed by equal
/// JSON texts.
fn json_decision<T: PartialEq + Serialize>(left: &T, right: &T) -> bool {
    left == right
        && match (serde_json::to_string(left), serde_json::to_string(right)) {
            (Ok(left), Ok(right)) => left == right,
            _ => false,
        }
}

/// The decision it makes now: typed `==` confirmed by equal canonical
/// forms.
fn canonical_decision<T: PartialEq + Serialize>(left: &T, right: &T) -> bool {
    left == right && same_canonical_form(left, right, FloatBits::SignedZeros)
}

#[derive(Debug, Clone, PartialEq, Serialize)]
enum Shape {
    Unit,
    Newtype(f64),
    Tuple(i64, String),
    Struct {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        offset: Option<u32>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
struct Holder {
    values: Vec<f64>,
    shapes: Vec<Shape>,
    keyed: std::collections::BTreeMap<String, f64>,
}

fn samples() -> Vec<Holder> {
    let floats = [
        0.0,
        -0.0,
        1.0,
        0.1 + 0.2,
        0.3,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
        f64::MIN_POSITIVE,
        1e300,
    ];
    let mut samples = Vec::new();
    for &a in &floats {
        for &b in &floats[..3] {
            samples.push(Holder {
                values: vec![a, b],
                shapes: vec![Shape::Newtype(a), Shape::Unit],
                keyed: [("x".to_string(), b)].into_iter().collect(),
            });
        }
    }
    for (name, limit, offset) in [
        ("a", None, None),
        ("a", Some(1), None),
        ("a", None, Some(1)),
        ("a", Some(1), Some(1)),
        ("", None, None),
        ("\"a\\", None, None),
    ] {
        samples.push(Holder {
            values: vec![],
            shapes: vec![
                Shape::Struct {
                    name: name.to_string(),
                    limit,
                    offset,
                },
                Shape::Tuple(-1, name.to_string()),
            ],
            keyed: Default::default(),
        });
    }
    samples
}

/// Every pair of samples: the canonical decision is the JSON decision, and
/// values it calls one have one hash.
#[test]
fn decides_as_json_did_on_every_pair() {
    let samples = samples();
    for left in &samples {
        for right in &samples {
            assert_eq!(
                canonical_decision(left, right),
                json_decision(left, right),
                "{left:?} vs {right:?}"
            );
            if same_canonical_form(left, right, FloatBits::SignedZeros) {
                assert_eq!(
                    hash(left, FloatBits::SignedZeros),
                    hash(right, FloatBits::SignedZeros)
                );
            }
        }
    }
}

/// `0.0` and `-0.0` are two values under `SignedZeros` (as their JSON
/// texts were) and one under `NumericEquality` (as `==` has them).
#[test]
fn signed_zeros_differ_only_under_signed_zeros() {
    assert!(!same_canonical_form(&0.0, &-0.0, FloatBits::SignedZeros));
    assert!(same_canonical_form(&0.0, &-0.0, FloatBits::NumericEquality));
    assert_eq!(
        hash(&0.0f64, FloatBits::NumericEquality),
        hash(&-0.0f64, FloatBits::NumericEquality)
    );
    assert!(same_canonical_form(
        &0.0f32,
        &-0.0f32,
        FloatBits::NumericEquality
    ));
    assert!(!same_canonical_form(
        &0.0f32,
        &-0.0f32,
        FloatBits::SignedZeros
    ));
}

/// Every NaN is one bit pattern, whatever its payload or sign.
#[test]
fn every_nan_is_one_value() {
    let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
    assert!(other_nan.is_nan());
    for floats in [FloatBits::SignedZeros, FloatBits::NumericEquality] {
        assert!(same_canonical_form(&f64::NAN, &other_nan, floats));
        assert!(same_canonical_form(&f64::NAN, &-f64::NAN, floats));
        assert_eq!(hash(&f64::NAN, floats), hash(&other_nan, floats));
    }
}

/// A skipped field is not the next field: `{limit: 1}` and `{offset: 1}`
/// differ.
#[test]
fn skipped_fields_keep_fields_apart() {
    let limit = Shape::Struct {
        name: "a".into(),
        limit: Some(1),
        offset: None,
    };
    let offset = Shape::Struct {
        name: "a".into(),
        limit: None,
        offset: Some(1),
    };
    assert!(!same_canonical_form(
        &limit,
        &offset,
        FloatBits::SignedZeros
    ));
}

/// Adjacent strings are delimited: `["ab", "c"]` is not `["a", "bc"]`.
#[test]
fn strings_and_sequences_are_delimited() {
    assert!(!same_canonical_form(
        &vec!["ab", "c"],
        &vec!["a", "bc"],
        FloatBits::SignedZeros
    ));
    assert!(!same_canonical_form(
        &vec![vec![1u32], vec![]],
        &vec![vec![], vec![1u32]],
        FloatBits::SignedZeros
    ));
}
