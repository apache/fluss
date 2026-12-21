// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::config::Config;
use crate::error::Result;
use crate::metadata::{DataType as FlussType, TableInfo};
use crate::row::variant::binary::Container;
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Date32Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use dashmap::DashMap;
use parking_lot::Mutex;
use parquet_variant::{Variant, VariantMetadata};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

// Alphabetical DataTypeRoot order is Java's tie breaker for equal type counts.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum Kind {
    Array,
    BigInt,
    Boolean,
    Bytes,
    Date,
    Decimal,
    Double,
    Float,
    Integer,
    Row,
    SmallInt,
    String,
    TimestampWithoutTimeZone,
    TimestampWithLocalTimeZone,
    TinyInt,
    Variant,
}

// Statistics must distinguish integer widths, including when the child
// cannot be represented by Arrow's borrowed Variant (e.g. DECIMAL4 scale 10).
fn kind(bytes: &[u8]) -> Option<Kind> {
    let tag = *bytes.first()?;
    Some(match tag & 3 {
        1 => Kind::String,
        2 => Kind::Row,
        3 => Kind::Array,
        _ => match tag >> 2 {
            0 => return None,
            1 | 2 => Kind::Boolean,
            3 => Kind::TinyInt,
            4 => Kind::SmallInt,
            5 => Kind::Integer,
            6 => Kind::BigInt,
            7 => Kind::Double,
            8..=10 => Kind::Decimal,
            11 => Kind::Date,
            12 => Kind::TimestampWithLocalTimeZone,
            13 => Kind::TimestampWithoutTimeZone,
            14 => Kind::Float,
            15 => Kind::Bytes,
            16 => Kind::String,
            _ => Kind::Variant,
        },
    })
}

#[derive(Default)]
struct Counts {
    present: u64,
    types: BTreeMap<Kind, u64>,
}

impl Counts {
    fn dominant(&self, threshold: f64) -> Option<Kind> {
        let total: u64 = self.types.values().sum();
        let (&kind, &count) = self
            .types
            .iter()
            .min_by_key(|(_, n)| std::cmp::Reverse(**n))?;
        (count as f64 / total as f64 >= threshold).then_some(kind)
    }
}

// Retain Java's 1,000 lexicographically smallest names, ordered by UTF-16 code units.
#[derive(Default)]
struct Stats(BTreeMap<Vec<u16>, Counts>);

impl Stats {
    fn track(&mut self, name: &[u16]) -> Option<&mut Counts> {
        if name.len() > 1024 {
            return None;
        }
        if !self.0.contains_key(name) {
            if self.0.len() == 1000 {
                if name >= self.0.last_key_value()?.0.as_slice() {
                    return None;
                }
                self.0.pop_last();
            }
            self.0.insert(name.to_vec(), Counts::default());
        }
        self.0.get_mut(name)
    }

    fn merge(&mut self, other: &Self) {
        for (name, counts) in &other.0 {
            if let Some(dest) = self.track(name) {
                dest.present += counts.present;
                for (&kind, &count) in &counts.types {
                    *dest.types.entry(kind).or_default() += count;
                }
            }
        }
    }
}

type Layout = Vec<(String, Kind)>;

struct Window {
    rows: u64,
    columns: Vec<Stats>,
}

impl Window {
    fn new(columns: usize) -> Self {
        Self {
            rows: 0,
            columns: (0..columns).map(|_| Stats::default()).collect(),
        }
    }

    fn merge(&mut self, other: &Self) {
        self.rows += other.rows;
        for (dest, src) in self.columns.iter_mut().zip(&other.columns) {
            dest.merge(src);
        }
    }
}

struct TableState {
    presence: f64,
    consistency: f64,
    max_fields: usize,
    min_sample: u64,
    pending: Window,
    history: VecDeque<Window>,
    layout: Arc<Vec<Layout>>,
}

impl TableState {
    fn merge(&mut self, window: Window) {
        self.pending.merge(&window);
        if self.pending.rows < self.min_sample {
            return;
        }
        let n = self.pending.columns.len();
        if self.history.len() == 4 {
            self.history.pop_front();
        }
        self.history
            .push_back(std::mem::replace(&mut self.pending, Window::new(n)));
        let mut combined = Window::new(n);
        for w in &self.history {
            combined.merge(w);
        }
        let recent = self.history.back().unwrap();
        let mut next = Vec::with_capacity(n);
        for (column, latest) in combined.columns.iter().zip(&recent.columns) {
            let mut candidates = Vec::new();
            for (name, counts) in &column.0 {
                if counts.present as f64 / (combined.rows as f64) < self.presence {
                    continue;
                }
                let dominant = counts.dominant(self.consistency).or_else(|| {
                    latest
                        .0
                        .get(name)
                        .filter(|c| c.present as f64 / recent.rows as f64 >= self.presence)
                        .and_then(|c| c.dominant(self.consistency))
                });
                if let Some(k) = dominant {
                    if !matches!(
                        k,
                        Kind::Row | Kind::Array | Kind::Bytes | Kind::Decimal | Kind::Variant
                    ) {
                        candidates.push((std::cmp::Reverse(counts.types[&k]), name, k));
                    }
                }
            }
            candidates.sort_unstable();
            candidates.truncate(self.max_fields);
            candidates.sort_unstable_by_key(|(_, name, _)| *name);
            next.push(
                candidates
                    .into_iter()
                    .map(|(_, name, k)| (String::from_utf16(name).unwrap(), k))
                    .collect(),
            );
        }
        self.layout = Arc::new(next);
    }
}

type SharedTable = Arc<Mutex<TableState>>;

/// One per accumulator. Partitions and buckets of one schema share observations.
#[derive(Default)]
pub(crate) struct ShreddingManager(DashMap<(i64, i32), SharedTable>);

impl ShreddingManager {
    pub(crate) fn start(&self, config: &Config, table: &TableInfo) -> Option<BatchShredding> {
        if !config.writer_variant_shredding_enabled
            || config.writer_variant_shredding_max_fields == 0
        {
            return None;
        }
        let indices: Vec<_> = table
            .row_type()
            .field_types()
            .enumerate()
            .filter_map(|(i, ty)| matches!(ty, FlussType::Variant(_)).then_some(i))
            .collect();
        if indices.is_empty() {
            return None;
        }
        let n = indices.len();
        let state = self
            .0
            .entry((table.table_id, table.schema_id))
            .or_insert_with(|| {
                Arc::new(Mutex::new(TableState {
                    presence: config.writer_variant_shredding_presence_threshold,
                    consistency: config.writer_variant_shredding_type_consistency_threshold,
                    max_fields: config.writer_variant_shredding_max_fields as usize,
                    min_sample: config.writer_variant_shredding_min_sample_size as u64,
                    pending: Window::new(n),
                    history: VecDeque::new(),
                    layout: Arc::new(vec![Vec::new(); n]),
                }))
            })
            .clone();
        let layout = state.lock().layout.clone();
        Some(BatchShredding {
            state,
            indices,
            layout,
        })
    }
}

pub(crate) struct BatchShredding {
    state: SharedTable,
    indices: Vec<usize>,
    layout: Arc<Vec<Layout>>,
}

impl BatchShredding {
    pub(crate) fn apply(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        let mut window = Window::new(self.indices.len());
        window.rows = batch.num_rows() as u64;
        let mut fields = batch.schema_ref().fields.to_vec();
        let mut arrays = batch.columns().to_vec();
        let mut changed = false;
        for ((&i, layout), stats) in self
            .indices
            .iter()
            .zip(self.layout.iter())
            .zip(&mut window.columns)
        {
            let source = arrays[i].as_struct();
            if let Some(column) = shred(source, layout, stats)? {
                fields[i] = Arc::new(
                    fields[i]
                        .as_ref()
                        .clone()
                        .with_data_type(column.data_type().clone()),
                );
                arrays[i] = Arc::new(column);
                changed = true;
            }
        }
        self.state.lock().merge(window);
        if !changed {
            return Ok(None);
        }
        Ok(Some(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            arrays,
        )?))
    }
}

/// Java checks every embedded field against the table, including the list
/// element name and the absent zone on ordinary LTZ columns. Only the typed
/// children inside a shredded VARIANT must retain their UTC annotation.
pub(super) fn wire_schema(logical: &Schema, physical: &RecordBatch) -> Schema {
    let fields = logical
        .fields
        .iter()
        .zip(physical.columns())
        .map(|(field, array)| {
            if field.extension_type_name() == Some(super::arrow::VARIANT_EXTENSION) {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(array.data_type().clone())
            } else {
                super::variant::wire_field(field)
            }
        })
        .collect::<Vec<_>>();
    Schema::new(fields)
}

fn shred(source: &StructArray, layout: &Layout, stats: &mut Stats) -> Result<Option<StructArray>> {
    let metadata = source.column(0).as_binary::<i32>();
    let values = source.column(1).as_binary::<i32>();
    let selected: HashSet<_> = layout.iter().map(|(name, _)| name.as_str()).collect();
    let mut objects = Vec::with_capacity(if layout.is_empty() { 0 } else { source.len() });
    let mut residual = BinaryBuilder::new();
    let mut key = Vec::new();
    let mut entries = Vec::new();
    let mut encoded = Vec::new();
    for i in 0..source.len() {
        if source.is_null(i) {
            if !layout.is_empty() {
                objects.push(None);
                residual.append_null();
            }
            continue;
        }
        let bytes = values.value(i);
        if bytes.first().is_some_and(|tag| tag & 3 == 2) {
            let md = VariantMetadata::try_new(metadata.value(i))?;
            let obj = Container::new(bytes)?;
            entries.clear();
            for j in 0..obj.len() {
                let name = obj.name(&md, j)?;
                let raw = obj.child(j);
                key.clear();
                key.extend(name.encode_utf16().take(1025));
                if let Some(c) = stats.track(&key) {
                    c.present += 1;
                    if let Some(k) = kind(raw) {
                        *c.types.entry(k).or_default() += 1;
                    }
                }
                if !layout.is_empty() {
                    entries.push((name, obj.id(j), raw));
                }
            }
            // Java only splits canonical root objects. A nested value may still
            // have a UTF-16 index; retain it and decimal coefficients verbatim.
            if !layout.is_empty() && obj.is_canonical(bytes[0], &entries) {
                entries.retain(|e| !selected.contains(e.0));
                if entries.is_empty() {
                    residual.append_null();
                } else {
                    super::variant::encode_object(&mut entries, &mut encoded)?;
                    residual.append_value(&encoded);
                }
                objects.push(Some((md, obj)));
                continue;
            }
        }
        if !layout.is_empty() {
            residual.append_value(bytes);
            objects.push(None);
        }
    }
    if layout.is_empty() {
        return Ok(None);
    }
    let valid = NullBuffer::from_iter(objects.iter().map(Option::is_some));
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (name, ty) in layout {
        let mut fallback = BinaryBuilder::new();
        let mut scalars = Vec::with_capacity(source.len());
        for obj in &objects {
            let Some((md, object)) = obj else {
                fallback.append_null();
                scalars.push(None);
                continue;
            };
            let raw = object.field(md, name)?;
            let typed = match raw {
                Some(bytes) if kind(bytes) == Some(*ty) => {
                    // Keep native dates/times as physical integers, independent of chrono.
                    let v = match ty {
                        Kind::Date => {
                            Variant::Int32(i32::from_le_bytes(bytes[1..].try_into().unwrap()))
                        }
                        Kind::TimestampWithoutTimeZone | Kind::TimestampWithLocalTimeZone => {
                            Variant::Int64(i64::from_le_bytes(bytes[1..].try_into().unwrap()))
                        }
                        _ => crate::row::variant::binary::decode(md, bytes)?,
                    };
                    match v {
                        Variant::String(s) if s.len() <= 63 => None,
                        Variant::Float(f) if f.is_nan() => None,
                        Variant::Double(f) if f.is_nan() => None,
                        v => Some(v),
                    }
                }
                _ => None,
            };
            fallback.append_option(raw.filter(|_| typed.is_none()));
            scalars.push(typed);
        }
        let scalar = scalar_array(*ty, &scalars);
        let pair = StructArray::try_new(
            vec![
                Field::new("value", DataType::Binary, true),
                Field::new("typed_value", scalar.data_type().clone(), true),
            ]
            .into(),
            vec![Arc::new(fallback.finish()), scalar],
            None,
        )?;
        fields.push(Field::new(name, pair.data_type().clone(), false));
        columns.push(Arc::new(pair) as ArrayRef);
    }
    let typed = StructArray::try_new(fields.into(), columns, Some(valid))?;
    let mut root = source.fields().to_vec();
    root.push(Arc::new(Field::new(
        "typed_value",
        typed.data_type().clone(),
        true,
    )));
    Ok(Some(StructArray::try_new(
        root.into(),
        vec![
            source.column(0).clone(),
            Arc::new(residual.finish()),
            Arc::new(typed),
        ],
        source.nulls().cloned(),
    )?))
}

fn scalar_array(ty: Kind, values: &[Option<Variant>]) -> ArrayRef {
    macro_rules! array {
        ($arr:ty, $f:expr) => {
            <$arr>::from_iter(values.iter().map(|v| v.as_ref().and_then($f)))
        };
    }
    match ty {
        Kind::TinyInt => Arc::new(array!(Int8Array, Variant::as_int8)),
        Kind::SmallInt => Arc::new(array!(Int16Array, Variant::as_int16)),
        Kind::Integer => Arc::new(array!(Int32Array, Variant::as_int32)),
        Kind::BigInt => Arc::new(array!(Int64Array, Variant::as_int64)),
        Kind::Boolean => Arc::new(array!(BooleanArray, Variant::as_boolean)),
        Kind::String => Arc::new(array!(StringArray, |v| v.as_string())),
        Kind::Double => Arc::new(array!(Float64Array, Variant::as_f64)),
        Kind::Float => Arc::new(array!(Float32Array, Variant::as_f32)),
        Kind::Date => Arc::new(array!(Date32Array, Variant::as_int32)),
        Kind::TimestampWithoutTimeZone => {
            Arc::new(array!(TimestampMicrosecondArray, Variant::as_int64))
        }
        Kind::TimestampWithLocalTimeZone => {
            Arc::new(array!(TimestampMicrosecondArray, Variant::as_int64).with_timezone("UTC"))
        }
        _ => unreachable!("only scalar types are selected"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{DataTypes, TablePath};
    use crate::record::RowAppendRecordBatchBuilder;
    use crate::row::{GenericRow, Variant as FlussVariant};
    use crate::test_utils::build_table_info_with_columns;

    #[test]
    fn variant_sample_windows_expire_and_do_not_cross_schemas() -> Result<()> {
        let manager = ShreddingManager::default();
        let config = Config {
            writer_variant_shredding_enabled: true,
            writer_variant_shredding_min_sample_size: 1,
            ..Default::default()
        };
        let mut table = build_table_info_with_columns(
            TablePath::new("db", "t"),
            1,
            2,
            vec![DataTypes::field("v", DataTypes::variant())],
        );
        let write = |table: &TableInfo, json: &str| -> Result<Option<RecordBatch>> {
            let mut rows = RowAppendRecordBatchBuilder::new(table.row_type())?;
            rows.append(&GenericRow::from_data(vec![FlussVariant::from_json(json)?]))?;
            let batch = rows.build_arrow_record_batch()?;
            manager.start(&config, table).unwrap().apply(&batch)
        };
        let int = r#"{"x":1}"#;
        assert!(write(&table, int)?.is_none());
        write(&table, r#"{"x":"changed"}"#)?;
        let changed = write(&table, "{}")?.unwrap();
        let x = changed
            .column(0)
            .as_struct()
            .column(2)
            .as_struct()
            .column_by_name("x")
            .unwrap();
        assert_eq!(x.as_struct().column(1).data_type(), &DataType::Utf8);
        for _ in 0..3 {
            write(&table, "{}")?;
        }
        assert!(write(&table, int)?.is_none());
        assert!(write(&table, int)?.is_none());
        assert!(write(&table, int)?.is_some());
        table.schema_id += 1;
        assert!(write(&table, int)?.is_none());
        table.table_id += 1;
        assert!(write(&table, int)?.is_none());
        Ok(())
    }

    #[test]
    fn variant_shredding_preserves_native_timestamp_extremes_and_noncanonical_roots() -> Result<()>
    {
        let ty = crate::record::to_arrow_type(&DataTypes::variant())?;
        let DataType::Struct(fields) = ty else {
            unreachable!()
        };
        let md = &[17, 1, 0, 1, b'x'][..];
        let mut ts = vec![2, 1, 0, 0, 9, 48];
        ts.extend_from_slice(&i64::MIN.to_le_bytes());
        // Same logical field with a non-minimal two-byte object offset.
        let mut wide = vec![6, 1, 0, 0, 0, 9, 0];
        wide.extend_from_slice(&ts[5..]);
        let input = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(arrow::array::BinaryArray::from(vec![md; 2])),
                Arc::new(arrow::array::BinaryArray::from(vec![
                    ts.as_slice(),
                    wide.as_slice(),
                ])),
            ],
            None,
        )?;
        let layout = vec![("x".into(), Kind::TimestampWithLocalTimeZone)];
        let split = shred(&input, &layout, &mut Stats::default())?.unwrap();
        assert!(split.column(2).is_valid(0));
        assert!(split.column(2).is_null(1));
        let restored = crate::record::variant::restore_column(&split, &fields)?;
        assert_eq!(restored.as_struct(), &input);
        Ok(())
    }

    #[test]
    fn variant_restores_external_decimal_from_fallback_and_residual() -> Result<()> {
        let ty = crate::record::to_arrow_type(&DataTypes::variant())?;
        let DataType::Struct(fields) = ty else {
            unreachable!()
        };
        // {"a": DECIMAL4(1, 10), "x": DECIMAL4(1, 38)}. Neither width can
        // be represented as an Arrow Decimal32 with that scale.
        let value = &[2, 2, 0, 1, 0, 6, 12, 32, 10, 1, 0, 0, 0, 32, 38, 1, 0, 0, 0][..];
        let md = &[17, 2, 0, 1, 2, b'a', b'x'][..];
        let source = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(arrow::array::BinaryArray::from(vec![md])),
                Arc::new(arrow::array::BinaryArray::from(vec![value])),
            ],
            None,
        )?;
        let split = shred(
            &source,
            &vec![("x".into(), Kind::TinyInt)],
            &mut Stats::default(),
        )?
        .unwrap();
        assert!(split.column(2).is_valid(0));
        let restored = crate::record::variant::restore_column(&split, &fields)?;
        assert_eq!(restored.as_struct(), &source);
        Ok(())
    }
}
