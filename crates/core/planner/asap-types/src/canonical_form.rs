//! A value's canonical form: a compact binary encoding of its serde data
//! model, written straight into a hasher ([`canonical_hash`]) or a reused
//! byte buffer ([`same_canonical_form`]), with no text in between.
//!
//! Memo hash-consing compares expressions by typed equality confirmed by
//! equal canonical forms, and hashes their canonical forms
//! (`stages::logical::memo::hash_consing`), with no text written: no
//! string escaping, no float formatting.
//!
//! # Equality policy
//!
//! The encoding is injective over values of one type: every serde event
//! (unit, variant index, field name, sequence and map start and end, string
//! length) is written with its own tag, so two values of one type have equal
//! canonical forms iff they serialize to the same event sequence. Floats are
//! written as bit patterns, under a [`FloatBits`] policy:
//!
//! - [`FloatBits::SignedZeros`]: `0.0` and `-0.0` differ; every NaN is one
//!   bit pattern. Used for hash-consing, always together with typed `==`,
//!   which tells ±∞ apart and rejects every NaN (`NaN != NaN`): "typed `==`
//!   and equal canonical forms" accepts no NaN and tells signed zeros
//!   apart.
//! - [`FloatBits::NumericEquality`]: `0.0` and `-0.0` are one value, every
//!   NaN one bit pattern: a hash consistent with numeric `==`, for a
//!   `Hash` impl next to a derived `PartialEq`.

use std::cell::RefCell;
use std::hash::Hasher;

use serde::ser::{self, Serialize};

/// How a float is written to the canonical form (module documentation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatBits {
    /// `0.0` and `-0.0` differ; every NaN is one value.
    SignedZeros,
    /// `0.0` and `-0.0` are one value; every NaN is one value.
    NumericEquality,
}

impl FloatBits {
    fn f64_bits(self, value: f64) -> u64 {
        if value.is_nan() {
            f64::NAN.to_bits()
        } else if value == 0.0 && self == FloatBits::NumericEquality {
            0
        } else {
            value.to_bits()
        }
    }

    fn f32_bits(self, value: f32) -> u32 {
        if value.is_nan() {
            f32::NAN.to_bits()
        } else if value == 0.0 && self == FloatBits::NumericEquality {
            0
        } else {
            value.to_bits()
        }
    }
}

/// Where the canonical form goes: a hasher, or a byte buffer.
trait Sink {
    fn bytes(&mut self, bytes: &[u8]);
}

impl Sink for &mut Vec<u8> {
    fn bytes(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

/// A hasher as a [`Sink`].
struct HasherSink<'h, H: Hasher>(&'h mut H);

impl<H: Hasher> Sink for HasherSink<'_, H> {
    fn bytes(&mut self, bytes: &[u8]) {
        self.0.write(bytes);
    }
}

/// Feeds `value`'s canonical form to `hasher`, floats under `floats`.
/// Values with equal canonical forms feed equal bytes.
pub fn canonical_hash<T: Serialize + ?Sized, H: Hasher>(
    value: &T,
    floats: FloatBits,
    hasher: &mut H,
) {
    // A `Serialize` impl that fails feeds the same prefix for equal values.
    let _ = value.serialize(&mut CanonicalForm {
        sink: HasherSink(hasher),
        floats,
    });
}

thread_local! {
    /// Two buffers [`same_canonical_form`] reuses, so comparing allocates
    /// only when a value is larger than every earlier one.
    static BUFFERS: RefCell<(Vec<u8>, Vec<u8>)> = const { RefCell::new((Vec::new(), Vec::new())) };
}

/// Whether `left` and `right` have one canonical form, floats under
/// `floats` (module documentation); false when either fails to serialize.
pub fn same_canonical_form<T: Serialize + ?Sized>(left: &T, right: &T, floats: FloatBits) -> bool {
    BUFFERS.with(|buffers| {
        let Ok(mut buffers) = buffers.try_borrow_mut() else {
            // Re-entered from a `Serialize` impl: fresh buffers.
            let (mut left_bytes, mut right_bytes) = (Vec::new(), Vec::new());
            return write_canonical_form(left, floats, &mut left_bytes).is_ok()
                && write_canonical_form(right, floats, &mut right_bytes).is_ok()
                && left_bytes == right_bytes;
        };
        let (left_bytes, right_bytes) = &mut *buffers;
        left_bytes.clear();
        right_bytes.clear();
        write_canonical_form(left, floats, left_bytes).is_ok()
            && write_canonical_form(right, floats, right_bytes).is_ok()
            && left_bytes == right_bytes
    })
}

fn write_canonical_form<T: Serialize + ?Sized>(
    value: &T,
    floats: FloatBits,
    bytes: &mut Vec<u8>,
) -> Result<(), Never> {
    value.serialize(&mut CanonicalForm {
        sink: bytes,
        floats,
    })
}

/// One tag byte per serde event, so the encoding is self-delimiting.
mod tag {
    pub const BOOL: u8 = 1;
    pub const I8: u8 = 2;
    pub const I16: u8 = 3;
    pub const I32: u8 = 4;
    pub const I64: u8 = 5;
    pub const I128: u8 = 6;
    pub const U8: u8 = 7;
    pub const U16: u8 = 8;
    pub const U32: u8 = 9;
    pub const U64: u8 = 10;
    pub const U128: u8 = 11;
    pub const F32: u8 = 12;
    pub const F64: u8 = 13;
    pub const CHAR: u8 = 14;
    pub const STR: u8 = 15;
    pub const BYTES: u8 = 16;
    pub const NONE: u8 = 17;
    pub const SOME: u8 = 18;
    pub const UNIT: u8 = 19;
    pub const UNIT_STRUCT: u8 = 20;
    pub const UNIT_VARIANT: u8 = 21;
    pub const NEWTYPE_STRUCT: u8 = 22;
    pub const NEWTYPE_VARIANT: u8 = 23;
    pub const SEQ: u8 = 24;
    pub const TUPLE: u8 = 25;
    pub const TUPLE_STRUCT: u8 = 26;
    pub const TUPLE_VARIANT: u8 = 27;
    pub const MAP: u8 = 28;
    pub const STRUCT: u8 = 29;
    pub const STRUCT_VARIANT: u8 = 30;
    pub const ELEMENT: u8 = 31;
    pub const FIELD: u8 = 32;
    pub const SKIPPED_FIELD: u8 = 33;
    pub const END: u8 = 34;
}

/// The serializer writing the canonical form to its sink.
struct CanonicalForm<S: Sink> {
    sink: S,
    floats: FloatBits,
}

impl<S: Sink> CanonicalForm<S> {
    fn tag(&mut self, tag: u8) {
        self.sink.bytes(&[tag]);
    }

    fn length(&mut self, length: usize) {
        self.sink.bytes(&(length as u64).to_le_bytes());
    }

    /// A string or byte string: its length, then its bytes.
    fn text(&mut self, tag: u8, bytes: &[u8]) {
        self.tag(tag);
        self.length(bytes.len());
        self.sink.bytes(bytes);
    }

    fn variant(&mut self, tag: u8, variant_index: u32) {
        self.tag(tag);
        self.sink.bytes(&variant_index.to_le_bytes());
    }
}

/// A value's own `Serialize` impl failed; the canonical form itself never
/// does.
#[derive(Debug)]
struct Never;

impl std::fmt::Display for Never {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a Serialize impl failed")
    }
}

impl std::error::Error for Never {}

impl ser::Error for Never {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Never
    }
}

macro_rules! integer {
    ($method:ident, $type:ty, $tag:expr) => {
        fn $method(self, value: $type) -> Result<(), Never> {
            self.tag($tag);
            self.sink.bytes(&value.to_le_bytes());
            Ok(())
        }
    };
}

impl<S: Sink> ser::Serializer for &mut CanonicalForm<S> {
    type Ok = ();
    type Error = Never;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fn serialize_bool(self, value: bool) -> Result<(), Never> {
        self.sink.bytes(&[tag::BOOL, u8::from(value)]);
        Ok(())
    }

    integer!(serialize_i8, i8, tag::I8);
    integer!(serialize_i16, i16, tag::I16);
    integer!(serialize_i32, i32, tag::I32);
    integer!(serialize_i64, i64, tag::I64);
    integer!(serialize_i128, i128, tag::I128);
    integer!(serialize_u8, u8, tag::U8);
    integer!(serialize_u16, u16, tag::U16);
    integer!(serialize_u32, u32, tag::U32);
    integer!(serialize_u64, u64, tag::U64);
    integer!(serialize_u128, u128, tag::U128);

    fn serialize_f32(self, value: f32) -> Result<(), Never> {
        let bits = self.floats.f32_bits(value);
        self.tag(tag::F32);
        self.sink.bytes(&bits.to_le_bytes());
        Ok(())
    }

    fn serialize_f64(self, value: f64) -> Result<(), Never> {
        let bits = self.floats.f64_bits(value);
        self.tag(tag::F64);
        self.sink.bytes(&bits.to_le_bytes());
        Ok(())
    }

    fn serialize_char(self, value: char) -> Result<(), Never> {
        self.tag(tag::CHAR);
        self.sink.bytes(&u32::from(value).to_le_bytes());
        Ok(())
    }

    fn serialize_str(self, value: &str) -> Result<(), Never> {
        self.text(tag::STR, value.as_bytes());
        Ok(())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), Never> {
        self.text(tag::BYTES, value);
        Ok(())
    }

    fn serialize_none(self) -> Result<(), Never> {
        self.tag(tag::NONE);
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Never> {
        self.tag(tag::SOME);
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Never> {
        self.tag(tag::UNIT);
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), Never> {
        self.tag(tag::UNIT_STRUCT);
        Ok(())
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
    ) -> Result<(), Never> {
        self.variant(tag::UNIT_VARIANT, variant_index);
        Ok(())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), Never> {
        self.tag(tag::NEWTYPE_STRUCT);
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
        value: &T,
    ) -> Result<(), Never> {
        self.variant(tag::NEWTYPE_VARIANT, variant_index);
        value.serialize(self)
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Self, Never> {
        self.tag(tag::SEQ);
        Ok(self)
    }

    fn serialize_tuple(self, _len: usize) -> Result<Self, Never> {
        self.tag(tag::TUPLE);
        Ok(self)
    }

    fn serialize_tuple_struct(self, _name: &'static str, _len: usize) -> Result<Self, Never> {
        self.tag(tag::TUPLE_STRUCT);
        Ok(self)
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self, Never> {
        self.variant(tag::TUPLE_VARIANT, variant_index);
        Ok(self)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self, Never> {
        self.tag(tag::MAP);
        Ok(self)
    }

    fn serialize_struct(self, _name: &'static str, _len: usize) -> Result<Self, Never> {
        self.tag(tag::STRUCT);
        Ok(self)
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self, Never> {
        self.variant(tag::STRUCT_VARIANT, variant_index);
        Ok(self)
    }
}

/// Each element after an [`tag::ELEMENT`] tag, the end after
/// [`tag::END`]: sequences, tuples and maps of any length are
/// self-delimiting.
impl<S: Sink> CanonicalForm<S> {
    fn element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Never> {
        self.tag(tag::ELEMENT);
        value.serialize(self)
    }

    fn end(&mut self) -> Result<(), Never> {
        self.tag(tag::END);
        Ok(())
    }

    /// A struct field: its name (a struct may skip fields, so a position
    /// alone does not say which field a value is), then its value.
    fn field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<(), Never> {
        self.text(tag::FIELD, key.as_bytes());
        value.serialize(self)
    }

    fn skipped_field(&mut self, key: &'static str) -> Result<(), Never> {
        self.text(tag::SKIPPED_FIELD, key.as_bytes());
        Ok(())
    }
}

macro_rules! sequence_like {
    ($trait:ident, $method:ident) => {
        impl<S: Sink> ser::$trait for &mut CanonicalForm<S> {
            type Ok = ();
            type Error = Never;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Never> {
                self.element(value)
            }

            fn end(self) -> Result<(), Never> {
                CanonicalForm::end(self)
            }
        }
    };
}

sequence_like!(SerializeSeq, serialize_element);
sequence_like!(SerializeTuple, serialize_element);
sequence_like!(SerializeTupleStruct, serialize_field);
sequence_like!(SerializeTupleVariant, serialize_field);

impl<S: Sink> ser::SerializeMap for &mut CanonicalForm<S> {
    type Ok = ();
    type Error = Never;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Never> {
        self.element(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Never> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Never> {
        CanonicalForm::end(self)
    }
}

macro_rules! struct_like {
    ($trait:ident) => {
        impl<S: Sink> ser::$trait for &mut CanonicalForm<S> {
            type Ok = ();
            type Error = Never;

            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                key: &'static str,
                value: &T,
            ) -> Result<(), Never> {
                self.field(key, value)
            }

            fn skip_field(&mut self, key: &'static str) -> Result<(), Never> {
                self.skipped_field(key)
            }

            fn end(self) -> Result<(), Never> {
                CanonicalForm::end(self)
            }
        }
    };
}

struct_like!(SerializeStruct);
struct_like!(SerializeStructVariant);

#[cfg(test)]
mod tests;
