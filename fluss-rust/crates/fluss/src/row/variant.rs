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

mod binary;
use super::{Datum, Variant};
use crate::error::{Error, Result};
use crate::metadata::DataType;
pub(crate) use binary::Container;
use binary::{Action, visit};
use parquet_variant::{Variant as Value, VariantMetadata};
use parquet_variant_json::VariantToJson;
use std::io::Write;

fn invalid(message: impl ToString) -> Error {
    Error::IllegalArgument {
        message: message.to_string(),
    }
}

impl<'a> From<Variant<'a>> for Datum<'a> {
    fn from(v: Variant<'a>) -> Self {
        Datum::Variant(v)
    }
}

pub(crate) fn dictionary<'a>(metadata: &'a [u8], value: &[u8]) -> Result<VariantMetadata<'a>> {
    let md = binary::dictionary_view(metadata, value)?;
    if md.is_sorted() {
        return Ok(md.with_full_validation()?);
    }
    // Equal adjacent offsets represent an empty field name, e.g. {"":1}.
    for name in md.iter_try() {
        name?;
    }
    Ok(md)
}

// One dictionary view and root index per input row, shared by
// all fields in a projection. Child buffers retain their original bytes.
pub(crate) struct VariantRef<'a> {
    metadata: &'a [u8],
    md: VariantMetadata<'a>,
    root: Option<Container<'a>>,
}

impl<'a> VariantRef<'a> {
    pub(crate) fn new(metadata: &'a [u8], bytes: &'a [u8]) -> Result<Self> {
        let md = binary::dictionary_view(metadata, bytes)?;
        let root = Container::projection_root(bytes)?;
        Ok(Self { metadata, md, root })
    }

    pub(crate) fn field(&self, name: &str) -> Result<Option<ProjectedField<'a>>> {
        let Some(root) = &self.root else {
            return Ok(None);
        };
        let Some(bytes) = root.projected_field(&self.md, name)? else {
            return Ok(None);
        };
        let scalar = if bytes.first().is_some_and(|tag| tag & 3 >= 2) {
            visit(&self.md, bytes, &mut Action::Read)?;
            // Containers are valid raw fields but have no scalar cast.
            Scalar::Value(Value::Null)
        } else {
            match binary::native_time(bytes) {
                Some(parts) => Scalar::Time(bytes[0], parts),
                None => Scalar::Value(binary::decode(&self.md, bytes)?),
            }
        };
        Ok(Some(ProjectedField {
            raw: Variant {
                metadata: self.metadata.into(),
                value: bytes.into(),
            },
            scalar,
        }))
    }
}

pub(crate) struct ProjectedField<'a> {
    raw: Variant<'a>,
    scalar: Scalar<'a>,
}

enum Scalar<'a> {
    Value(Value<'a, 'a>),
    Time(u8, (i64, i32)),
}

impl<'a> ProjectedField<'a> {
    pub(crate) fn project(&self, target: &DataType) -> Datum<'a> {
        if matches!(target, DataType::Variant(_)) {
            return self.raw.clone().into();
        }
        match &self.scalar {
            Scalar::Value(value) => super::variant_cast::cast(value, target),
            Scalar::Time(tag, parts) => match target {
                DataType::Timestamp(_) | DataType::TimestampLTz(_) => {
                    super::variant_cast::timestamp(*parts, target)
                }
                DataType::Date(_) if *tag == 44 => {
                    super::Date::new((parts.0 / 86400) as i32).into()
                }
                DataType::String(_) => super::variant_cast::temporal_string(*tag, *parts)
                    .map(Datum::from)
                    .unwrap_or(Datum::Null),
                _ => Datum::Null,
            },
        }
    }
}

impl<'a> Variant<'a> {
    /// Validate and borrow the Parquet Variant dictionary and value buffers.
    pub fn new(metadata: &'a [u8], value: &'a [u8]) -> Result<Self> {
        let md = dictionary(metadata, value)?;
        visit(&md, value, &mut Action::Read)?;
        Ok(Self {
            metadata: metadata.into(),
            value: value.into(),
        })
    }

    /// Decode one COMPACTED field, excluding the enclosing row's length prefix.
    pub fn from_bytes(bytes: &'a [u8]) -> Result<Self> {
        let (prefix, body) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| invalid("Truncated VARIANT"))?;
        let (metadata, value) = body
            .split_at_checked(u32::from_le_bytes(*prefix) as usize)
            .ok_or_else(|| invalid("Invalid VARIANT metadata length"))?;
        Self::new(metadata, value)
    }

    /// Encode one COMPACTED field, excluding the enclosing row's length prefix.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        // Copying a borrowed value must preserve all Parquet types we can read.
        Variant::new(&self.metadata, &self.value)?;
        let mut bytes = Vec::with_capacity(4 + self.metadata.len() + self.value.len());
        bytes.extend_from_slice(&(self.metadata.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&self.metadata);
        bytes.extend_from_slice(&self.value);
        Ok(bytes)
    }

    /// Returns JSON text for the encoded value.
    pub fn to_json(&self) -> Result<String> {
        let mut out = Vec::new();
        let md = dictionary(&self.metadata, &self.value)?;
        visit(&md, &self.value, &mut Action::Json(&mut out))?;
        String::from_utf8(out).map_err(invalid)
    }

    /// Whether the encoded value is JSON null.
    pub fn is_null(&self) -> bool {
        self.value.as_ref() == [0]
    }

    /// Missing fields and non-object inputs return None. JSON null is a value.
    pub fn get_field(&self, name: &str) -> Result<Option<Variant<'_>>> {
        let md = dictionary(&self.metadata, &self.value)?;
        let root = binary::inspect(&md, &self.value, &mut Action::Read)?;
        let Some(obj) = root.filter(Container::is_object) else {
            return Ok(None);
        };
        obj.field(&md, name)?
            .map(|bytes| self.child(&md, bytes))
            .transpose()
    }

    fn child<'b>(&'b self, md: &VariantMetadata<'_>, bytes: &'b [u8]) -> Result<Variant<'b>> {
        visit(md, bytes, &mut Action::Read)?;
        Ok(Variant {
            metadata: self.metadata.as_ref().into(),
            value: bytes.into(),
        })
    }

    /// Return None for a non-array or an index outside the array.
    /// For an in-range index only the selected element is decoded.
    pub fn get_element(&self, index: usize) -> Result<Option<Variant<'_>>> {
        let md = binary::dictionary_view(&self.metadata, &self.value)?;
        if let Some(bytes) = Container::element(&self.value, index)? {
            return self.child(&md, bytes).map(Some);
        }
        // A malformed raw view must not look like a missing element.
        visit(&md, &self.value, &mut Action::Read)?;
        Ok(None)
    }
}

// Preserve decimal scale and quote non-finite floats, including nested values.
fn append_json(value: Value<'_, '_>, out: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Decimal4(_) | Value::Decimal8(_) | Value::Decimal16(_) => {
            let d = value
                .as_decimal16()
                .ok_or_else(|| invalid("Invalid VARIANT decimal"))?;
            let decimal = bigdecimal::BigDecimal::new(d.integer().into(), d.scale().into());
            out.extend_from_slice(decimal.to_plain_string().as_bytes());
        }
        Value::Float(f) => append_float(f, out)?,
        Value::Double(f) => append_float(f, out)?,
        // parquet-variant-json 59.0 drops leading zeroes from fractional seconds.
        Value::Time(t) => write!(out, r#""{t}""#)?,
        _ => value.to_json(out)?,
    }
    Ok(())
}

fn append_float<T: Copy + Into<f64> + std::fmt::Debug + std::fmt::UpperExp>(
    value: T,
    out: &mut Vec<u8>,
) -> Result<()> {
    let f = value.into();
    if f.is_nan() {
        out.extend_from_slice(br#""NaN""#);
    } else if f.is_infinite() {
        out.extend_from_slice(if f > 0. {
            br#""Infinity""#
        } else {
            br#""-Infinity""#
        });
    } else if f.abs() >= 1e7 || f != 0. && f.abs() < 1e-3 {
        // Java uses upper-case exponents and always prints a fractional digit.
        let formatted = format!("{value:E}");
        if formatted.contains('.') {
            out.extend_from_slice(formatted.as_bytes());
        } else {
            out.extend_from_slice(formatted.replace('E', ".0E").as_bytes());
        }
    } else {
        write!(out, "{value:?}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deep_siblings_do_not_block_field_lookup_or_full_decoding() -> Result<()> {
        // {"a": [[[...1...]]], "x": 7} with two-byte offsets.
        let md = [17, 2, 0, 1, 2, b'a', b'x'];
        let mut array = vec![12, 1];
        for _ in 0..150 {
            let len = array.len() as u16;
            array.splice(..0, [7, 1, 0, 0, len as u8, (len >> 8) as u8]);
        }
        let mut bytes = vec![6, 2, 0, 1, 0, 0];
        bytes.extend_from_slice(&(array.len() as u16).to_le_bytes());
        bytes.extend_from_slice(&((array.len() + 2) as u16).to_le_bytes());
        bytes.extend_from_slice(&array);
        bytes.extend_from_slice(&[12, 7]);

        let value = Variant::new(&md, &bytes)?;
        assert_eq!(value.get_field("x")?.unwrap().value.as_ref(), &[12, 7]);
        let json = format!(r#"{{"a":{}1{},"x":7}}"#, "[".repeat(150), "]".repeat(150));
        assert_eq!(value.to_json()?, json);
        assert_eq!(Variant::from_bytes(&value.to_bytes()?)?, value);

        // Corrupt only the innermost scalar. Reading x must not descend into a.
        let leaf = bytes.len() - 4;
        bytes[leaf] = 20;
        let view = Variant {
            metadata: md.as_slice().into(),
            value: bytes.as_slice().into(),
        };
        assert_eq!(view.get_field("x")?.unwrap().value.as_ref(), &[12, 7]);
        assert!(view.get_field("a").is_err());
        assert!(Variant::new(&md, &bytes).is_err());
        Ok(())
    }

    #[test]
    fn invalid_view_is_not_a_missing_child() {
        // C++ VariantView and unshredded Arrow data can bypass Variant::new.
        let md = &[17, 3, 0, 1, 2, 3, b'a', b'b', b'c'][..];
        let view = |value: &'static [u8]| Variant {
            metadata: md.into(),
            value: value.into(),
        };
        let unordered = view(&[2, 3, 1, 0, 2, 0, 1, 2, 3, 0, 0, 0]);
        assert!(unordered.get_field("b").is_err());
        assert!(view(&[]).get_element(0).is_err());
        assert!(view(&[12]).get_field("missing").is_err());
        assert!(view(&[3, 1, 0, 1, 12]).get_element(1).is_err());
    }

    #[test]
    fn projection_checks_only_referenced_names_and_values() -> Result<()> {
        // The first name is invalid UTF-8, the last offset points outside the payload.
        let md = [1, 3, 0, 1, 2, 3, 0xff, b'b', b'c'];
        let bytes = [2, 3, 0, 1, 2, 0, 1, 99, 3, 0, 12, 7];
        let view = VariantRef::new(&md, &bytes)?;
        assert_eq!(view.field("b")?.unwrap().raw.value.as_ref(), &[12, 7]);
        assert!(view.field("a").is_err());
        assert!(view.field("c").is_err());
        assert!(Variant::new(&md, &bytes).is_err());

        // A valid offset must not let a truncated string read past its parent.
        let md = [17, 1, 0, 1, b'x'];
        let bytes = [2, 1, 0, 0, 5, 64, 1, 0, 0, 0];
        assert!(VariantRef::new(&md, &bytes)?.field("x").is_err());
        Ok(())
    }

    #[test]
    fn projection_respects_physical_field_boundaries() -> Result<()> {
        let md = [17, 3, 0, 1, 2, 3, b'a', b'b', b'c'];
        // Only the INT8 tag belongs to a. Its payload would come from b or c.
        let ordered = [2, 2, 0, 1, 0, 1, 3, 12, 12, 7];
        assert!(VariantRef::new(&md, &ordered)?.field("a").is_err());
        let reordered = [2, 3, 0, 1, 2, 0, 3, 1, 5, 12, 12, 42, 12, 7];
        assert!(VariantRef::new(&md, &reordered)?.field("a").is_err());

        // Even when b starts at the expected end of a, c can start inside a.
        let overlap = [2, 3, 0, 1, 2, 0, 2, 1, 4, 12, 0, 12, 7];
        assert!(VariantRef::new(&md, &overlap)?.field("a").is_err());

        let valid = [2, 3, 0, 1, 2, 0, 4, 2, 6, 12, 5, 12, 42, 12, 7];
        let view = VariantRef::new(&md, &valid)?;
        assert_eq!(view.field("a")?.unwrap().raw.value.as_ref(), &[12, 5]);
        Ok(())
    }

    #[test]
    fn projection_uses_child_size_and_flink_key_order() -> Result<()> {
        // UTF-16 key order: a, emoji, U+E000. Values are stored in reverse order.
        let md = [1, 3, 0, 1, 5, 8, 97, 240, 159, 152, 128, 238, 128, 128];
        let bytes = [2, 3, 0, 1, 2, 7, 2, 0, 9, 12, 9, 3, 1, 0, 1, 0, 12, 7];
        let view = VariantRef::new(&md, &bytes)?;
        assert_eq!(
            view.field("\u{e000}")?.unwrap().raw.value.as_ref(),
            &[12, 9]
        );
        assert_eq!(view.field("😀")?.unwrap().raw.to_json()?, "[null]");
        assert!(view.field("missing")?.is_none());
        Ok(())
    }

    #[test]
    fn invalid_variant_offsets_are_rejected() {
        for md in [
            &[1, 2, 0, 0][..],      // missing final offset
            &[1, 1, 0, 2, b'a'],    // final offset outside dictionary
            &[1, 2, 0, 2, 1, b'a'], // invalid middle offset
            &[1, 2, 0, 0, 1, 0xff], // empty key followed by invalid UTF-8
        ] {
            assert!(Variant::new(md, &[0]).is_err());
        }
        let array = Variant {
            metadata: [17, 0, 0].as_slice().into(),
            value: [3, 2, 0, 4, 2, 0, 0].as_slice().into(),
        };
        assert!(array.get_element(0).is_err());
        assert!(array.get_element(1).is_err());
    }

    #[test]
    fn indexed_access_skips_unrelated_array_elements() -> Result<()> {
        let array = Variant {
            metadata: [17, 0, 0].as_slice().into(),
            // Truncated int before a valid element.
            value: [3, 2, 0, 1, 3, 12, 12, 42].as_slice().into(),
        };
        assert_eq!(array.get_element(1)?.unwrap().value.as_ref(), &[12, 42]);
        assert!(array.get_element(0).is_err());
        assert!(Variant::new(&array.metadata, &array.value).is_err());
        Ok(())
    }

    #[test]
    fn read_external_decimal_widths_without_changing_the_bytes() -> Result<()> {
        let md = &[17, 0, 0];
        for (tag, width, scale) in [(32, 4, 10), (36, 8, 19), (32, 4, 38)] {
            let mut bytes = vec![tag, scale, 1];
            bytes.resize(width + 2, 0);
            let value = Variant::new(md, &bytes)?;
            assert_eq!(
                value.to_json()?,
                format!("0.{}1", "0".repeat(scale as usize - 1))
            );
            assert_eq!(
                Variant::from_bytes(&value.to_bytes()?)?.value.as_ref(),
                bytes
            );
        }
        assert!(Variant::new(md, &[32, 39, 1, 0, 0, 0]).is_err());
        Ok(())
    }

    #[test]
    fn flink_nested_indexes_and_non_monotonic_payload_offsets() -> Result<()> {
        // Same dictionary as Java VariantUtilTest.testUtf16OrderedExternalObject.
        let md = &[1, 3, 0, 1, 5, 8, 97, 240, 159, 152, 128, 238, 128, 128];
        let array = Variant::new(
            md,
            &[3, 1, 0, 14, 2, 3, 0, 1, 2, 0, 2, 3, 5, 12, 7, 0, 12, 9],
        )?;
        let object = array.get_element(0)?.unwrap();
        assert_eq!(object.get_field("\u{e000}")?.unwrap().to_json()?, "9");
        assert!(object.get_field("😀")?.unwrap().is_null());
        assert_eq!(array.to_json()?, "[{\"a\":7,\"😀\":null,\"\u{e000}\":9}]");
        let reordered = Variant::new(md, &[2, 2, 0, 1, 2, 0, 4, 12, 9, 12, 1])?;
        assert_eq!(reordered.get_field("a")?.unwrap().value.as_ref(), &[12, 1]);
        assert!(Variant::new(md, &[2, 2, 0, 1, 2, 2, 4, 12, 9, 12, 1]).is_err());
        Ok(())
    }

    #[test]
    fn parquet_time_preserves_fractional_leading_zeros() -> Result<()> {
        // Parquet TIME is in microseconds, even for values below a millisecond.
        for (micros, expected) in [(1_i64, "00:00:00.000001"), (1000, "00:00:00.001")] {
            let bytes = [&[68][..], &micros.to_le_bytes()].concat();
            let time = Variant::new(&[17, 0, 0], &bytes)?;
            assert_eq!(time.to_json()?, format!(r#""{expected}""#));
        }
        Ok(())
    }

    #[test]
    fn compacted_copy_preserves_external_parquet_values() -> Result<()> {
        // An array containing a UUID, as in an Arrow batch from a lake reader.
        let bytes = [
            3, 1, 0, 17, 80, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
        ];
        let array = Variant::new(&[17, 0, 0], &bytes)?;
        let encoded = array.to_bytes()?;
        assert_eq!(&encoded[7..], bytes);
        let copied = Variant::from_bytes(&encoded)?;
        assert_eq!(copied.get_element(0)?.unwrap().value.as_ref(), &bytes[4..]);
        Ok(())
    }

    #[test]
    fn json_formats_java_timestamps_and_non_finite_numbers() -> Result<()> {
        let metadata = [17, 0, 0];
        for (days, expected) in [
            (i32::MAX, r#""+5881580-07-11""#),
            (i32::MIN, r#""-5877641-06-23""#),
        ] {
            let bytes = [&[44][..], &days.to_le_bytes()].concat();
            assert_eq!(Variant::new(&metadata, &bytes)?.to_json()?, expected);
        }
        for (tag, micros, expected) in [
            (48, i64::MAX, r#""+294247-01-10T04:00:54.775807+00:00""#),
            (52, i64::MIN, r#""-290308-12-21T19:59:05.224192""#),
            (48, -1, r#""1969-12-31T23:59:59.999999+00:00""#),
        ] {
            let bytes = [&[tag][..], &micros.to_le_bytes()].concat();
            assert_eq!(Variant::new(&metadata, &bytes)?.to_json()?, expected);
        }
        let timestamp = Variant::new(&metadata, &[48, 0, 0, 0, 0, 0, 0, 0, 0])?;
        assert_eq!(timestamp.to_json()?, r#""1970-01-01T00:00:00+00:00""#);
        let array = Variant::new(&metadata, &[3, 1, 0, 5, 56, 0, 0, 128, 127])?;
        assert_eq!(array.to_json()?, r#"["Infinity"]"#);
        Ok(())
    }
}
