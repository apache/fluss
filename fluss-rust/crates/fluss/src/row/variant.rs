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

pub(crate) mod binary;
use super::{Datum, Variant};
use crate::error::{Error, Result};
use crate::metadata::DataType;
use binary::{Action, Container, decode, visit};
use parquet_variant::VariantMetadata;
use parquet_variant::{
    ObjectFieldBuilder, Variant as Value, VariantBuilder, VariantBuilderExt, VariantDecimal4,
    VariantDecimal8, VariantDecimal16,
};
use parquet_variant_json::VariantToJson;
use serde::Deserializer;
use serde::de::{MapAccess, Visitor};
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet};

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

// One validated dictionary and root index per input row, shared by
// all fields in a projection. Child buffers retain their original bytes.
pub(crate) struct VariantRef<'a> {
    metadata: &'a [u8],
    md: VariantMetadata<'a>,
    root: Option<Container<'a>>,
}

impl<'a> VariantRef<'a> {
    pub(crate) fn new(metadata: &'a [u8], bytes: &'a [u8]) -> Result<Self> {
        let md = dictionary(metadata, bytes)?;
        let root = binary::inspect(&md, bytes, &mut Action::Read)?;
        Ok(Self { metadata, md, root })
    }

    pub(crate) fn field(&self, name: &str) -> Result<Option<&'a [u8]>> {
        match &self.root {
            Some(obj) if obj.is_object() => {
                let child = obj.field(&self.md, name)?;
                if let Some(bytes) = child {
                    visit(&self.md, bytes, &mut Action::Read)?;
                }
                Ok(child)
            }
            _ => Ok(None),
        }
    }

    pub(crate) fn project(&self, bytes: &'a [u8], target: &DataType) -> Result<Datum<'a>> {
        if matches!(target, DataType::Variant(_)) {
            return Ok(self.child(bytes).into());
        }
        if bytes[0] & 3 >= 2 {
            return Ok(Datum::Null);
        }
        if let Some(parts) = binary::native_time(bytes) {
            match target {
                DataType::Timestamp(_) | DataType::TimestampLTz(_) => {
                    return Ok(super::variant_cast::timestamp(parts, target));
                }
                DataType::Date(_) if bytes[0] == 44 => {
                    return Ok(super::Date::new((parts.0 / 86400) as i32).into());
                }
                DataType::String(_) => (),
                _ => return Ok(Datum::Null),
            }
        }
        Ok(super::variant_cast::cast(&decode(&self.md, bytes)?, target))
    }

    fn child(&self, bytes: &'a [u8]) -> Variant<'a> {
        Variant {
            metadata: self.metadata.into(),
            value: bytes.into(),
        }
    }
}

fn dictionary<'a>(metadata: &'a [u8], value: &[u8]) -> Result<VariantMetadata<'a>> {
    if metadata.len() > 16 << 20 || value.len() > 16 << 20 {
        return Err(invalid(
            "VARIANT metadata and value are limited to 16 MiB each",
        ));
    }
    let md = VariantMetadata::try_new(metadata)?;
    if md.size() != metadata.len() {
        return Err(invalid("Trailing bytes after VARIANT metadata"));
    }
    Ok(md)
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

    /// Borrow a scalar as an Arrow value. Navigate containers using get_field
    /// or get_element to preserve external field order and decimal widths.
    pub fn as_parquet(&self) -> Result<parquet_variant::Variant<'_, '_>> {
        binary::check_scalar_size(&self.value)?;
        decode(&dictionary(&self.metadata, &self.value)?, &self.value)
    }

    pub(crate) fn validate_for_write(&self) -> Result<()> {
        let md = dictionary(&self.metadata, &self.value)?;
        visit(&md, &self.value, &mut Action::Write)?;
        Ok(())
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
        self.validate_for_write()?;
        let mut bytes = Vec::with_capacity(4 + self.metadata.len() + self.value.len());
        bytes.extend_from_slice(&(self.metadata.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&self.metadata);
        bytes.extend_from_slice(&self.value);
        Ok(bytes)
    }

    /// Parse exactly one JSON value, rejecting duplicate keys. JSON null is not SQL NULL.
    pub fn from_json(input: &str) -> Result<Variant<'static>> {
        let raw: &RawValue = serde_json::from_str(input).map_err(invalid)?;
        let mut names = BTreeSet::new();
        let tree = Json::parse(raw, &mut names, 0)?;
        let mut builder = VariantBuilder::new().with_field_names(names.iter().map(String::as_str));
        tree.append(&mut builder)?;
        let (mut metadata, value) = builder.finish();
        // Java sets sorted_strings even for the empty dictionary.
        if metadata.len() == 3 {
            metadata[0] |= 0x10;
        }
        dictionary(&metadata, &value)?;
        Ok(Variant {
            metadata: metadata.into(),
            value: value.into(),
        })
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
        let view = VariantRef::new(&self.metadata, &self.value)?;
        Ok(view.field(name)?.map(|bytes| view.child(bytes)))
    }

    /// Return None for a non-array or an index outside the array.
    pub fn get_element(&self, index: usize) -> Result<Option<Variant<'_>>> {
        let md = dictionary(&self.metadata, &self.value)?;
        let root = visit(&md, &self.value, &mut Action::Read)?;
        Ok(root
            .filter(|a| !a.is_object() && index < a.len())
            .map(|a| Variant {
                metadata: self.metadata.as_ref().into(),
                value: a.child(index).into(),
            }))
    }
}

// Preserve decimal scale, quote non-finite floats and emit Java ISO timestamps
// even when these scalars occur inside objects or lists.
fn append_json(value: Value<'_, '_>, out: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Decimal4(_)
        | Value::Decimal8(_)
        | Value::Decimal16(_)
        | Value::Double(_)
        | Value::Float(_)
        | Value::TimestampMicros(_)
        | Value::TimestampNtzMicros(_) => {
            let text = super::variant_cast::string(&value)
                .ok_or_else(|| invalid("Invalid VARIANT scalar"))?;
            if matches!(
                value,
                Value::TimestampMicros(_) | Value::TimestampNtzMicros(_)
            ) {
                out.push(b'"');
                out.extend_from_slice(text.trim_end_matches('Z').replace(' ', "T").as_bytes());
                if matches!(value, Value::TimestampMicros(_)) {
                    out.extend_from_slice(b"+00:00");
                }
                out.push(b'"');
            } else if matches!(text.as_str(), "NaN" | "Infinity" | "-Infinity") {
                serde_json::to_writer(out, &text).map_err(invalid)?;
            } else {
                out.extend_from_slice(text.as_bytes());
            }
        }
        _ => value.to_json(out)?,
    }
    Ok(())
}

// Raw number tokens avoid rounding through f64 before choosing the Java decimal width.
enum Json {
    Scalar(Value<'static, 'static>),
    String(String),
    Object(BTreeMap<String, Json>),
    List(Vec<Json>),
}

struct Object;
impl<'de> Visitor<'de> for Object {
    type Value = BTreeMap<String, &'de RawValue>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON object")
    }
    fn visit_map<M: MapAccess<'de>>(
        self,
        mut map: M,
    ) -> std::result::Result<Self::Value, M::Error> {
        let mut fields = BTreeMap::new();
        while let Some((k, v)) = map.next_entry()? {
            if fields.insert(k, v).is_some() {
                return Err(serde::de::Error::custom("duplicate VARIANT object key"));
            }
        }
        Ok(fields)
    }
}

impl Json {
    fn parse(raw: &RawValue, names: &mut BTreeSet<String>, depth: usize) -> Result<Self> {
        if depth > 128 {
            return Err(invalid("VARIANT JSON nesting exceeds 128 levels"));
        }
        let s = raw.get();
        Ok(match s.as_bytes()[0] {
            b'{' => {
                let fields = serde_json::Deserializer::from_str(s)
                    .deserialize_map(Object)
                    .map_err(invalid)?;
                let mut values = BTreeMap::new();
                for (key, v) in fields {
                    names.insert(key.clone());
                    values.insert(key, Self::parse(v, names, depth + 1)?);
                }
                Self::Object(values)
            }
            b'[' => Self::List(
                serde_json::from_str::<Vec<&RawValue>>(s)
                    .map_err(invalid)?
                    .into_iter()
                    .map(|v| Self::parse(v, names, depth + 1))
                    .collect::<Result<_>>()?,
            ),
            b'"' => Self::String(serde_json::from_str(s).map_err(invalid)?),
            b'n' => Self::Scalar(Value::Null),
            b't' => Self::Scalar(Value::BooleanTrue),
            b'f' => Self::Scalar(Value::BooleanFalse),
            _ => Self::Scalar(number(s)?),
        })
    }

    fn append(self, builder: &mut impl VariantBuilderExt) -> Result<()> {
        match self {
            Self::Scalar(v) => builder.append_value(v),
            Self::String(v) => builder.append_value(v.as_str()),
            Self::List(items) => {
                let mut list = builder.try_new_list()?;
                for v in items {
                    v.append(&mut list)?;
                }
                list.finish();
            }
            Self::Object(fields) => {
                let mut obj = builder.try_new_object()?;
                for (k, v) in fields {
                    v.append(&mut ObjectFieldBuilder::new(&k, &mut obj))?;
                }
                obj.finish();
            }
        }
        Ok(())
    }
}

fn number(text: &str) -> Result<Value<'static, 'static>> {
    if let Ok(n) = text.parse::<i64>() {
        return Ok(if let Ok(i) = i8::try_from(n) {
            i.into()
        } else if let Ok(i) = i16::try_from(n) {
            i.into()
        } else if let Ok(i) = i32::try_from(n) {
            i.into()
        } else {
            n.into()
        });
    }
    if !text.contains(['e', 'E']) {
        let scale = text.split_once('.').map_or(0, |(_, f)| f.len());
        let digits = text.replace('.', "");
        let precision = digits.trim_start_matches(['-', '0']).len().max(scale);
        if precision <= 38 {
            let n = digits.parse::<i128>().map_err(invalid)?;
            return Ok(match precision {
                0..=9 => Value::Decimal4(VariantDecimal4::try_new(n as i32, scale as u8)?),
                10..=18 => Value::Decimal8(VariantDecimal8::try_new(n as i64, scale as u8)?),
                _ => Value::Decimal16(VariantDecimal16::try_new(n, scale as u8)?),
            });
        }
    }
    let d = text.parse::<f64>().map_err(invalid)?;
    if !d.is_finite() {
        return Err(invalid("VARIANT number out of range"));
    }
    Ok(d.into())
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
    fn json_preserves_decimal_and_java_dictionary_order() -> Result<()> {
        let v = Variant::from_json(r#"{"x":[12345678901234567890.1200],"a":null}"#)?;
        assert_eq!(v.metadata.as_ref(), &[17, 2, 0, 1, 2, b'a', b'x']);
        assert_eq!(
            v.to_json()?,
            r#"{"a":null,"x":[12345678901234567890.1200]}"#
        );
        assert!(Variant::from_json(r#"{"nested":{"x":0,"x":1}}"#).is_err());
        assert!(Variant::from_json("null 1").is_err());
        Ok(())
    }

    #[test]
    fn json_formats_java_timestamps_and_non_finite_numbers() -> Result<()> {
        let metadata = [17, 0, 0];
        let timestamp = Variant::new(&metadata, &[48, 0, 0, 0, 0, 0, 0, 0, 0])?;
        assert_eq!(timestamp.to_json()?, r#""1970-01-01T00:00:00+00:00""#);
        let array = Variant::new(&metadata, &[3, 1, 0, 5, 56, 0, 0, 128, 127])?;
        assert_eq!(array.to_json()?, r#"["Infinity"]"#);
        Ok(())
    }
}
