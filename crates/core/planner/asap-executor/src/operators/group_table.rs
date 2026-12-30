//! Group ids for grouped operators: each row's group as a `u32`, assigned
//! across all batches of one operator run.
//!
//! A group is the tuple of its group columns' values, with the equality of
//! [`Value::key`] (zero signs and NaN payloads form one group, NULL is a
//! group). Each column's distinct values get a `u32` part id; a group is the
//! tuple of its part ids. A dictionary-encoded text column (a PromQL label
//! or series identity) is resolved once per distinct dictionary entry, and
//! once per run while batches share a few dictionaries (a stored view's
//! windows do), so a series' group is found once, not once per row or per
//! window.
//! A group is labelled with its own first row's values, as the row
//! operators labelled it.
use crate::arrow_columns::text_dictionary_array;
use crate::arrow_columns::{self, ColumnDepth};
use crate::runtime::{Reservation, RunContext};
use crate::values::Value;
use crate::Batch;
use crate::Error;
use ahash::AHashMap as HashMap;
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
};
use planner_types::ir::schema::{DataType, FieldDataType};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

/// Approximate bytes of one hash-map entry beyond its key, for accounting.
const MAP_ENTRY_BYTES: usize = 32;

fn too_many(what: &str) -> Error {
    Error::Invalid(format!("more than u32::MAX {what}"))
}

/// The distinct values of one group column, by part id.
#[derive(Default)]
struct ColumnParts {
    /// Part id by the value's [`Value::key`] bytes.
    part_of_key: HashMap<Box<[u8]>, u32>,
    /// The first value seen of each part id.
    first_values: Vec<Value>,
    /// Memory the parts hold, in bytes.
    memory_bytes: usize,
    /// The parts of the entries of the dictionaries the column's latest
    /// batches were keyed into, the latest first. Batches often share a
    /// few dictionaries (each part of a stored view's windows shares its
    /// texts), so an entry's text is hashed once per run rather than once
    /// per batch.
    dictionaries: Vec<DictionaryParts>,
}

/// The most dictionaries a column keeps the entries' parts of.
const CACHED_DICTIONARIES: usize = 16;

/// The parts of one dictionary's entries, found so far.
struct DictionaryParts {
    /// The dictionary's values, held weakly: their buffers are freed with
    /// the last batch that uses them, while the allocation the weak
    /// reference keeps cannot be reused for another dictionary's values.
    values: Weak<dyn Array>,
    /// Each entry's part: a slot per entry when the dictionary is not much
    /// larger than the batch that met it first, otherwise a map.
    slots: Vec<Option<u32>>,
    map: HashMap<u32, u32>,
    dense: bool,
}

impl DictionaryParts {
    fn get(&self, entry: u32) -> Option<u32> {
        if self.dense {
            self.slots[entry as usize]
        } else {
            self.map.get(&entry).copied()
        }
    }

    fn insert(&mut self, entry: u32, part: u32) {
        if self.dense {
            self.slots[entry as usize] = Some(part);
        } else {
            self.map.insert(entry, part);
        }
    }

    /// Bytes its slots and map hold.
    fn memory_bytes(&self) -> usize {
        self.slots.len() * std::mem::size_of::<Option<u32>>() + self.map.len() * MAP_ENTRY_BYTES
    }
}

impl ColumnParts {
    /// The part id of the value with key bytes `key`; `value` makes it the
    /// first time.
    fn part(&mut self, key: &[u8], value: impl FnOnce() -> Value) -> Result<u32, Error> {
        if let Some(&id) = self.part_of_key.get(key) {
            return Ok(id);
        }
        let id = u32::try_from(self.first_values.len()).map_err(|_| too_many("group values"))?;
        let value = value();
        self.memory_bytes += key.len() + MAP_ENTRY_BYTES + value.bytes();
        self.part_of_key.insert(key.into(), id);
        self.first_values.push(value);
        Ok(id)
    }

    /// Each part id's position in key order.
    fn ranks(&self) -> Vec<u32> {
        let mut by_key = self.part_of_key.iter().collect::<Vec<_>>();
        by_key.sort_unstable_by(|a, b| a.0.cmp(b.0));
        let mut rank = vec![0u32; by_key.len()];
        for (position, (_, &part)) in by_key.into_iter().enumerate() {
            rank[part as usize] = position as u32;
        }
        rank
    }
}

/// Group numbers for the rows of one grouped operator's input.
pub(crate) struct GroupTable {
    /// The input's group columns.
    group_columns: Vec<usize>,
    /// How many tables the input's rows are split over by group: each sees
    /// about `1 / split_over` of every batch.
    split_over: usize,
    /// Per group column, its distinct values.
    parts: Vec<ColumnParts>,
    /// With one group column: the group of each part id.
    group_of_part: Vec<Option<u32>>,
    /// With several group columns: the group of each tuple of part ids.
    group_of_part_tuple: HashMap<Box<[u32]>, u32>,
    /// Per group, its part ids, one per group column.
    parts_of_group: Vec<Box<[u32]>>,
    /// With several group columns, of which some can hold values that are
    /// equal by key but differ (Float64 zero signs and NaN payloads, also
    /// inside nested values): each group's own first value in those
    /// columns, its label there. Elsewhere a part's first value is its
    /// groups' label.
    labels_of_group: Vec<Box<[Option<Value>]>>,
    /// Memory the groups hold beyond their columns' parts, in bytes.
    group_memory_bytes: usize,
}

/// Value::key bytes of a non-null `Float64`, written into `out`.
fn float_key(value: f64, out: &mut Vec<u8>) {
    let bits = if value == 0. {
        0
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    };
    out.push(3);
    out.extend_from_slice(&bits.to_le_bytes());
}

/// Hashes rows by their group in some group columns: rows of one group, in
/// any batch, hash alike. Shared by the threads hashing one operator's
/// batches.
pub(crate) struct GroupHasher<'a> {
    group_columns: &'a [usize],
    context: &'a RunContext,
    /// The hashes of the dictionaries the batches are keyed into, by the
    /// address of their values: batches often share a few dictionaries, so
    /// a text is hashed once per run rather than once per batch.
    dictionaries: Mutex<HashMap<usize, DictionaryHashes>>,
}

/// The hash of each entry of one dictionary; 0 until an entry is first met.
struct DictionaryHashes {
    /// Held weakly, as [`DictionaryParts::values`] is.
    values: Weak<dyn Array>,
    hash_of_entry: Arc<Vec<AtomicU64>>,
    _memory: Reservation,
}

impl<'a> GroupHasher<'a> {
    pub(crate) fn new(group_columns: &'a [usize], context: &'a RunContext) -> Self {
        Self {
            group_columns,
            context,
            dictionaries: Mutex::default(),
        }
    }

    /// Frees the hashes of the dictionaries no batch holds any more.
    pub(crate) fn drop_unused_dictionaries(&mut self) {
        self.dictionaries
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, dictionary| dictionary.values.strong_count() > 0);
    }

    fn dictionary(&self, values: &ArrayRef) -> Result<Arc<Vec<AtomicU64>>, Error> {
        let mut dictionaries = self
            .dictionaries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let address = Arc::as_ptr(values).cast::<()>() as usize;
        if let Some(known) = dictionaries.get(&address) {
            return Ok(known.hash_of_entry.clone());
        }
        let bytes = values.len() * std::mem::size_of::<AtomicU64>();
        let memory = self.context.reserve(bytes)?;
        let hash_of_entry = Arc::new((0..values.len()).map(|_| AtomicU64::new(0)).collect());
        let hashes = DictionaryHashes {
            values: Arc::downgrade(values),
            hash_of_entry: Arc::clone(&hash_of_entry),
            _memory: memory,
        };
        dictionaries.insert(address, hashes);
        Ok(hash_of_entry)
    }

    /// The hash of each row's group in `batch`.
    pub(crate) fn hashes(&self, batch: &Batch) -> Result<Vec<u64>, Error> {
        const NULL: u64 = 1;
        let hasher = ahash::RandomState::with_seeds(1, 2, 3, 4);
        let mut hashes = vec![0u64; batch.num_rows()];
        for &column in self.group_columns {
            let array = batch.column(column);
            let values: Vec<u64> = if let Some(dictionary) = text_dictionary_array(array) {
                let texts = dictionary
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("batch text columns are dictionaries over strings");
                let hash_of_entry = self.dictionary(dictionary.values())?;
                let text_hash = |entry: u32| {
                    let known = &hash_of_entry[entry as usize];
                    match known.load(Ordering::Relaxed) {
                        0 => {
                            let hash = hasher.hash_one(texts.value(entry as usize)).max(1);
                            known.store(hash, Ordering::Relaxed);
                            hash
                        }
                        hash => hash,
                    }
                };
                dictionary
                    .keys()
                    .iter()
                    .map(|entry| entry.map_or(NULL, text_hash))
                    .collect()
            } else {
                let FieldDataType::Plain(dtype) = &batch.schema().fields[column].dtype else {
                    return Err(Error::Invalid(
                        "summary states cannot be grouping keys".into(),
                    ));
                };
                let whole_number = |value: Option<i64>| value.map_or(NULL, |v| hasher.hash_one(v));
                let any = array.as_any();
                if let Some(values) = any.downcast_ref::<Int64Array>() {
                    values.iter().map(whole_number).collect()
                } else if let Some(times) = any.downcast_ref::<TimestampMillisecondArray>() {
                    times.iter().map(whole_number).collect()
                } else {
                    arrow_columns::decode(array.as_ref(), dtype, ColumnDepth::BatchColumn)
                        .into_iter()
                        .map(|value| Ok(hasher.hash_one(value.key()?)))
                        .collect::<Result<_, Error>>()?
                }
            };
            for (hash, value) in hashes.iter_mut().zip(values) {
                *hash = (hash.rotate_left(23) ^ value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            }
        }
        Ok(hashes)
    }
}

/// The value of `batch`'s plain column `column` at `row`. A dictionary
/// text reads its one entry; decoding the slice would decode the whole
/// dictionary.
fn value_at(batch: &Batch, column: usize, row: usize) -> Value {
    let array = batch.column(column);
    if let Some(dictionary) = text_dictionary_array(array) {
        let keys = dictionary.keys();
        if keys.is_null(row) {
            return Value::Null;
        }
        let texts = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("batch text columns are dictionaries over strings");
        return Value::Utf8(texts.value(keys.value(row) as usize).into());
    }
    let FieldDataType::Plain(dtype) = &batch.schema().fields[column].dtype else {
        unreachable!("group columns are plain")
    };
    arrow_columns::decode(
        array.slice(row, 1).as_ref(),
        dtype,
        ColumnDepth::BatchColumn,
    )
    .remove(0)
}

impl GroupTable {
    /// A table over the input's `group_columns`; with none, every row is in
    /// one group.
    pub(crate) fn new(group_columns: Vec<usize>) -> Self {
        Self {
            parts: group_columns
                .iter()
                .map(|_| ColumnParts::default())
                .collect(),
            group_columns,
            split_over: 1,
            group_of_part: Vec::new(),
            group_of_part_tuple: HashMap::new(),
            parts_of_group: Vec::new(),
            labels_of_group: Vec::new(),
            group_memory_bytes: 0,
        }
    }

    /// This table for one of `parts` parts of the input's rows.
    pub(crate) fn split_over(mut self, parts: usize) -> Self {
        self.split_over = parts;
        self
    }

    /// The number of groups so far.
    pub(crate) fn len(&self) -> usize {
        self.parts_of_group.len()
    }

    /// Memory the table holds (values, keys, lookups and labels), in bytes.
    pub(crate) fn memory_bytes(&self) -> usize {
        self.group_memory_bytes
            + self
                .parts
                .iter()
                .map(|column| column.memory_bytes)
                .sum::<usize>()
    }

    /// Add a group with no group column (the one global group).
    pub(crate) fn add_empty_group(&mut self) -> Result<u32, Error> {
        debug_assert!(self.group_columns.is_empty());
        self.new_group(Box::new([]), None)
    }

    fn new_group(
        &mut self,
        parts: Box<[u32]>,
        labels: Option<Box<[Option<Value>]>>,
    ) -> Result<u32, Error> {
        let group = u32::try_from(self.parts_of_group.len()).map_err(|_| too_many("groups"))?;
        self.group_memory_bytes += parts.len() * std::mem::size_of::<u32>() * 2
            + MAP_ENTRY_BYTES
            + labels
                .iter()
                .flat_map(|labels| labels.iter().flatten())
                .map(Value::bytes)
                .sum::<usize>();
        if self.group_columns.len() == 1 {
            let part = parts[0] as usize;
            if self.group_of_part.len() <= part {
                self.group_of_part.resize(part + 1, None);
            }
            self.group_of_part[part] = Some(group);
        } else {
            self.group_of_part_tuple.insert(parts.clone(), group);
        }
        if let Some(labels) = labels {
            self.labels_of_group.push(labels);
        }
        self.parts_of_group.push(parts);
        Ok(group)
    }

    /// The part id of each row's value in group column `index`.
    fn column_parts(&mut self, batch: &Batch, index: usize) -> Result<Vec<u32>, Error> {
        let column = self.group_columns[index];
        let array = batch.column(column);
        let parts = &mut self.parts[index];
        let rows = batch.num_rows();
        let mut key = Vec::with_capacity(16);
        if let Some(dictionary) = text_dictionary_array(array) {
            // One lookup per distinct dictionary entry: a dense slot per
            // entry, or a map when the dictionary is much larger than the
            // batch (a slice of a large batch), kept while the batches
            // share the dictionary.
            let texts = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("batch text columns are dictionaries over strings");
            let keys = dictionary.keys();
            match parts.dictionaries.iter().position(|cached| {
                std::ptr::addr_eq(cached.values.as_ptr(), Arc::as_ptr(dictionary.values()))
            }) {
                Some(0) => {}
                Some(index) => {
                    let cached = parts.dictionaries.remove(index);
                    parts.dictionaries.insert(0, cached);
                }
                None => {
                    if parts.dictionaries.len() == CACHED_DICTIONARIES {
                        let oldest = parts.dictionaries.pop().expect("full");
                        parts.memory_bytes -= oldest.memory_bytes();
                    }
                    let dense =
                        arrow_columns::dense_dictionary(texts.len(), rows * self.split_over);
                    let cached = DictionaryParts {
                        values: Arc::downgrade(dictionary.values()),
                        slots: if dense {
                            vec![None; texts.len()]
                        } else {
                            Vec::new()
                        },
                        map: HashMap::new(),
                        dense,
                    };
                    parts.memory_bytes += cached.memory_bytes();
                    parts.dictionaries.insert(0, cached);
                }
            }
            let mut null_part = None;
            let lookup =
                |entry: u32, parts: &mut ColumnParts, key: &mut Vec<u8>| -> Result<u32, Error> {
                    let cached = &parts.dictionaries[0];
                    if let Some(part) = cached.get(entry) {
                        return Ok(part);
                    }
                    let text = texts.value(entry as usize);
                    key.clear();
                    key.push(4);
                    key.extend_from_slice(text.as_bytes());
                    let part = parts.part(key, || Value::Utf8(text.into()))?;
                    let cached = &mut parts.dictionaries[0];
                    let before = cached.memory_bytes();
                    cached.insert(entry, part);
                    parts.memory_bytes = parts.memory_bytes - before + cached.memory_bytes();
                    Ok(part)
                };
            // Without nulls, one pass over the keys: a cached entry is a
            // slot read, the rest are resolved once each.
            if keys.null_count() == 0 {
                let mut out = Vec::with_capacity(rows);
                for &entry in keys.values().iter() {
                    out.push(match parts.dictionaries[0].get(entry) {
                        Some(part) => part,
                        None => lookup(entry, parts, &mut key)?,
                    });
                }
                return Ok(out);
            }
            return (0..rows)
                .map(|row| {
                    if keys.is_null(row) {
                        if let Some(part) = null_part {
                            return Ok(part);
                        }
                        let part = parts.part(&[0], || Value::Null)?;
                        null_part = Some(part);
                        Ok(part)
                    } else {
                        lookup(keys.value(row), parts, &mut key)
                    }
                })
                .collect();
        }
        let any = array.as_any();
        macro_rules! primitive {
            ($array:ty, $write:expr, $value:expr) => {{
                let typed = any
                    .downcast_ref::<$array>()
                    .expect("declared column layout");
                // A run of equal keys (a column constant over the batch,
                // such as a scope's timestamp) is looked up once.
                let mut previous: Option<(Vec<u8>, u32)> = None;
                return (0..rows)
                    .map(|row| {
                        key.clear();
                        if typed.is_null(row) {
                            key.push(0);
                        } else {
                            #[allow(clippy::redundant_closure_call)]
                            ($write)(typed.value(row), &mut key);
                        }
                        if let Some((previous_key, part)) = &previous {
                            if *previous_key == key {
                                return Ok(*part);
                            }
                        }
                        let part = if typed.is_null(row) {
                            parts.part(&key, || Value::Null)?
                        } else {
                            let v = typed.value(row);
                            #[allow(clippy::redundant_closure_call)]
                            parts.part(&key, || ($value)(v))?
                        };
                        match &mut previous {
                            Some((previous_key, previous_part)) => {
                                previous_key.clone_from(&key);
                                *previous_part = part;
                            }
                            None => previous = Some((key.clone(), part)),
                        }
                        Ok(part)
                    })
                    .collect();
            }};
        }
        let FieldDataType::Plain(dtype) = &batch.schema().fields[column].dtype else {
            return Err(Error::Invalid(
                "summary states cannot be grouping keys".into(),
            ));
        };
        match dtype {
            DataType::Int64 => primitive!(
                Int64Array,
                |v: i64, key: &mut Vec<u8>| {
                    key.push(2);
                    key.extend_from_slice(&v.to_le_bytes())
                },
                Value::Int64
            ),
            DataType::Timestamp => primitive!(
                TimestampMillisecondArray,
                |v: i64, key: &mut Vec<u8>| {
                    key.push(5);
                    key.extend_from_slice(&v.to_le_bytes())
                },
                Value::Timestamp
            ),
            DataType::Float64 => primitive!(Float64Array, float_key, Value::Float64),
            DataType::Bool => primitive!(
                BooleanArray,
                |v: bool, key: &mut Vec<u8>| key.extend([1, v as u8]),
                Value::Bool
            ),
            _ => {
                // Other types: through their decoded values.
                let values = arrow_columns::decode(array.as_ref(), dtype, ColumnDepth::BatchColumn);
                values
                    .into_iter()
                    .map(|value| {
                        let key = value.key()?;
                        parts.part(&key, || value)
                    })
                    .collect()
            }
        }
    }

    /// The group of each row of `batch`, adding a group for each new tuple
    /// of group values.
    pub(crate) fn group_ids(&mut self, batch: &Batch) -> Result<Vec<u32>, Error> {
        let rows = batch.num_rows();
        match self.group_columns.len() {
            0 => {
                if rows > 0 && self.parts_of_group.is_empty() {
                    self.new_group(Box::new([]), None)?;
                }
                Ok(vec![0; rows])
            }
            1 => {
                let parts = self.column_parts(batch, 0)?;
                parts
                    .into_iter()
                    .map(
                        |part| match self.group_of_part.get(part as usize).copied().flatten() {
                            Some(group) => Ok(group),
                            None => self.new_group(Box::new([part]), None),
                        },
                    )
                    .collect()
            }
            width => {
                let columns = (0..width)
                    .map(|index| self.column_parts(batch, index))
                    .collect::<Result<Vec<_>, _>>()?;
                // Columns whose values can differ while equal by key keep
                // each group's own first value.
                let own_labels = self
                    .group_columns
                    .iter()
                    .map(|&column| {
                        !matches!(
                            &batch.schema().fields[column].dtype,
                            FieldDataType::Plain(
                                DataType::Utf8
                                    | DataType::Int64
                                    | DataType::Bool
                                    | DataType::Timestamp
                                    | DataType::Date
                                    | DataType::Interval
                                    | DataType::Null
                            )
                        )
                    })
                    .collect::<Vec<_>>();
                let any_own_label = own_labels.iter().any(|&own| own);
                let mut key = vec![0u32; width];
                (0..rows)
                    .map(|row| {
                        for (slot, parts) in key.iter_mut().zip(&columns) {
                            *slot = parts[row];
                        }
                        match self.group_of_part_tuple.get(key.as_slice()) {
                            Some(&group) => Ok(group),
                            None => {
                                let labels = any_own_label.then(|| {
                                    self.group_columns
                                        .iter()
                                        .zip(&own_labels)
                                        .map(|(&column, &own)| {
                                            own.then(|| value_at(batch, column, row))
                                        })
                                        .collect()
                                });
                                self.new_group(key.clone().into_boxed_slice(), labels)
                            }
                        }
                    })
                    .collect()
            }
        }
    }

    /// Adds the groups of `other`, a table over the same group columns
    /// that has none of this table's groups, after this table's own and in
    /// their order. For a table that gets no more rows: [`Self::group_ids`]
    /// would not find the added groups.
    pub(crate) fn append(&mut self, other: Self) -> Result<(), Error> {
        // Per group column, this table's part id of each of `other`'s.
        let part_ids = self
            .parts
            .iter_mut()
            .zip(other.parts)
            .map(|(column, theirs)| {
                let mut values: Vec<Option<Value>> =
                    theirs.first_values.into_iter().map(Some).collect();
                let mut ids = vec![0; values.len()];
                for (key, part) in theirs.part_of_key {
                    let value = &mut values[part as usize];
                    ids[part as usize] =
                        column.part(&key, || value.take().expect("one key per part"))?;
                }
                Ok(ids)
            })
            .collect::<Result<Vec<Vec<u32>>, Error>>()?;
        u32::try_from(self.len() + other.parts_of_group.len()).map_err(|_| too_many("groups"))?;
        for mut parts in other.parts_of_group {
            for (part, ids) in parts.iter_mut().zip(&part_ids) {
                *part = ids[*part as usize];
            }
            self.parts_of_group.push(parts);
        }
        self.labels_of_group.extend(other.labels_of_group);
        self.group_memory_bytes += other.group_memory_bytes;
        Ok(())
    }

    /// Group `group`'s label in group column `index`: its first row's value.
    pub(crate) fn label(&self, group: u32, index: usize) -> &Value {
        if let Some(Some(label)) = self
            .labels_of_group
            .get(group as usize)
            .map(|labels| &labels[index])
        {
            return label;
        }
        let part = self.parts_of_group[group as usize][index];
        &self.parts[index].first_values[part as usize]
    }

    /// The groups in the order of their group values' keys: the order the
    /// row-at-a-time operators emitted groups in (a `BTreeMap` by key).
    /// Each column's parts are ranked once by key; groups are sorted by
    /// their rank in the last column, then stably by the column before it,
    /// and so on, each time by counting the groups of each rank.
    pub(crate) fn groups_in_key_order(&self) -> Vec<u32> {
        let mut groups = (0..self.len() as u32).collect::<Vec<_>>();
        for (column, parts) in self.parts.iter().enumerate().rev() {
            let ranks = parts.ranks();
            let rank = |group: u32| {
                let part = self.parts_of_group[group as usize][column];
                ranks[part as usize] as usize
            };
            // Where the next group of each rank goes.
            let mut next = vec![0u32; ranks.len() + 1];
            for &group in &groups {
                next[rank(group) + 1] += 1;
            }
            for rank in 1..next.len() {
                next[rank] += next[rank - 1];
            }
            let mut sorted = vec![0; groups.len()];
            for group in groups {
                let next = &mut next[rank(group)];
                sorted[*next as usize] = group;
                *next += 1;
            }
            groups = sorted;
        }
        groups
    }

    /// The group columns of the groups `order`, in the input's types.
    pub(crate) fn label_arrays(
        &self,
        input: &crate::values::SchemaRef,
        order: &[u32],
    ) -> Result<Vec<ArrayRef>, Error> {
        self.group_columns
            .iter()
            .enumerate()
            .map(|(index, &column)| {
                let FieldDataType::Plain(dtype) = &input.fields[column].dtype else {
                    return Err(Error::Invalid("group columns are plain".into()));
                };
                let values = order
                    .iter()
                    .map(|&group| self.label(group, index))
                    .collect::<Vec<_>>();
                arrow_columns::encode(dtype, ColumnDepth::BatchColumn, &values)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use planner_types::ir::schema::{Field, Schema};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    // Groups and their order equal the row-at-a-time grouping: a `BTreeMap`
    // keyed by each row's `Value::key`s, which merges zero signs and NaN
    // payloads and keeps NULL as a group; across batches with different
    // dictionaries too.
    #[test]
    fn groups_equal_value_key_grouping_across_batches() {
        let field = |name: &str, dtype| Field {
            name: name.into(),
            dtype: FieldDataType::Plain(dtype),
            nullable: true,
        };
        let schema = Arc::new(Schema {
            fields: vec![
                field("text", DataType::Utf8),
                field("float", DataType::Float64),
                field("int", DataType::Int64),
                field("flag", DataType::Bool),
                field("time", DataType::Timestamp),
                field("date", DataType::Date),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        let texts = ["b", "a", "", "a"];
        let floats = [0.0, -0.0, f64::NAN, -f64::NAN, 1.5];
        let mut seed = 3u64;
        let mut next = move || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };
        let batches = (0..3)
            .map(|_| {
                let rows = (0..200)
                    .map(|_| {
                        let maybe =
                            |n: usize, v: Value| if n.is_multiple_of(7) { Value::Null } else { v };
                        vec![
                            maybe(next(), Value::Utf8(texts[next() % 4].into())),
                            maybe(next(), Value::Float64(floats[next() % 5])),
                            maybe(next(), Value::Int64((next() % 3) as i64 - 1)),
                            maybe(next(), Value::Bool(next().is_multiple_of(2))),
                            Value::Timestamp((next() % 2) as i64),
                            maybe(next(), Value::Date((next() % 2) as i32)),
                        ]
                    })
                    .collect();
                Batch::try_new(schema.clone(), rows).unwrap()
            })
            .collect::<Vec<_>>();
        for columns in [vec![], vec![0], vec![1], vec![0, 1, 2, 3, 4, 5], vec![5, 3]] {
            let mut table = GroupTable::new(columns.clone());
            let mut reference: BTreeMap<Vec<Vec<u8>>, Vec<usize>> = BTreeMap::new();
            let mut ids = Vec::new();
            let mut row_number = 0;
            for batch in &batches {
                ids.extend(table.group_ids(batch).unwrap());
                for row in &batch.to_rows() {
                    let key = columns.iter().map(|&c| row[c].key().unwrap()).collect();
                    reference.entry(key).or_default().push(row_number);
                    row_number += 1;
                }
            }
            assert_eq!(table.len(), reference.len(), "{columns:?}");
            let order = table.groups_in_key_order();
            for (group, rows) in order.iter().zip(reference.values()) {
                assert!(rows.iter().all(|&row| ids[row] == *group), "{columns:?}");
            }
        }
    }

    // Batches without null keys, sharing one dictionary (windows of one
    // view) or not, group as their texts do: each text one group, the same
    // across batches.
    #[test]
    fn null_free_dictionary_batches_group_by_text() {
        let schema = Arc::new(Schema {
            fields: vec![Field {
                name: "identity".into(),
                dtype: FieldDataType::Plain(DataType::Utf8),
                nullable: false,
            }],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        let batch = |texts: &[&str]| {
            let rows = texts
                .iter()
                .map(|text| vec![Value::Utf8((*text).into())])
                .collect();
            Batch::try_new(schema.clone(), rows).unwrap()
        };
        let shared = batch(&["b", "a", "b", "c"]);
        let other = batch(&["c", "d", "a"]);
        let mut table = GroupTable::new(vec![0]);
        let mut ids = Vec::new();
        for window in [&shared, &shared, &other, &shared] {
            ids.push(table.group_ids(window).unwrap());
        }
        assert_eq!(ids[0], vec![0, 1, 0, 2]);
        assert_eq!(ids[1], ids[0]);
        assert_eq!(ids[2], vec![2, 3, 1]);
        assert_eq!(ids[3], ids[0]);
        assert_eq!(table.len(), 4);
    }

    // A group's labels are its own first row's values, as the row operators
    // kept them: with two group columns, the group (0.0, "a") seen after
    // (-0.0, "b") is labelled 0.0, not the -0.0 its float part was first
    // seen with.
    #[test]
    fn each_group_keeps_its_own_first_values() {
        let field = |name: &str, dtype| Field {
            name: name.into(),
            dtype: FieldDataType::Plain(dtype),
            nullable: false,
        };
        let schema = Arc::new(Schema {
            fields: vec![
                field("float", DataType::Float64),
                field("text", DataType::Utf8),
            ],
            time_index: None,
            unique_keys: vec![],
            closed: false,
        });
        let row = |f: f64, t: &str| vec![Value::Float64(f), Value::Utf8(t.into())];
        let batch = Batch::try_new(
            schema.clone(),
            vec![
                row(-0.0, "b"),
                row(0.0, "a"),
                row(0.0, "b"),
                row(-f64::NAN, "a"),
            ],
        )
        .unwrap();
        for columns in [vec![0, 1], vec![0]] {
            let mut table = GroupTable::new(columns.clone());
            table.group_ids(&batch).unwrap();
            let groups = (0..table.len() as u32).collect::<Vec<_>>();
            let labels = table.label_arrays(&schema, &groups).unwrap();
            let floats = crate::arrow_columns::float64_array(&*labels[0])
                .unwrap()
                .values()
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>();
            let expected: &[f64] = if columns.len() == 2 {
                &[-0.0, 0.0, -f64::NAN]
            } else {
                &[-0.0, -f64::NAN]
            };
            assert_eq!(
                floats,
                expected.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
                "{columns:?}"
            );
        }
    }
}
