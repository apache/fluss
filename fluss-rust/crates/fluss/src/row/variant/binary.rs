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

//! Access to encoded children without rewriting decimal tags or field offsets.
//! Arrow validates objects recursively in UTF-8 order. Flink 2.2/2.3 can leave
//! UTF-16 indexes in nested values, and Parquet permits scale 0..38 at any width.

use super::invalid;
use crate::error::Result;
use parquet_variant::{Variant as Value, VariantDecimal16, VariantMetadata};

fn uint(bytes: &[u8]) -> usize {
    let mut le = [0; 4];
    le[..bytes.len()].copy_from_slice(bytes);
    u32::from_le_bytes(le) as usize
}

// Arrow 59's fallible constructor scans the whole dictionary and rejects
// empty keys in unsorted dictionaries. Check the framing required by its
// shallow constructor here; get() checks each referenced name and its UTF-8.
pub(super) fn dictionary_view<'a>(metadata: &'a [u8], value: &[u8]) -> Result<VariantMetadata<'a>> {
    if metadata.len() > 16 << 20 || value.len() > 16 << 20 {
        return Err(invalid(
            "VARIANT metadata and value are limited to 16 MiB each",
        ));
    }
    let truncated = || invalid("Truncated VARIANT dictionary");
    let (&header, rest) = metadata.split_first().ok_or_else(truncated)?;
    let width = usize::from(header >> 6) + 1;
    let (count, rest) = rest.split_at_checked(width).ok_or_else(truncated)?;
    let count = uint(count);
    if header & 0x0f != 1 || count >= rest.len() / width {
        return Err(invalid("Invalid VARIANT dictionary header"));
    }
    let (offsets, names) = rest.split_at((count + 1) * width);
    if uint(&offsets[..width]) != 0 || uint(&offsets[count * width..]) != names.len() {
        return Err(invalid("Invalid VARIANT dictionary bounds"));
    }
    Ok(VariantMetadata::new(metadata))
}

fn truncated() -> crate::error::Error {
    invalid("Truncated VARIANT container")
}

pub(crate) struct Container<'a> {
    ids: &'a [u8],
    id_width: usize,
    offsets: &'a [u8],
    width: usize,
    payload: &'a [u8],
    // Object indexes are ordered by name, not necessarily by payload offset.
    ends: Option<Vec<usize>>,
    utf16: bool,
    ordered_offsets: bool,
}

impl<'a> Container<'a> {
    fn parse_header(bytes: &'a [u8]) -> Result<Self> {
        let (container, size) = Self::parse_prefix(bytes)?;
        if size != bytes.len() {
            return Err(invalid("Invalid VARIANT container size"));
        }
        Ok(container)
    }

    // A nested value can be followed by other fields in the same payload.
    fn parse_prefix(bytes: &'a [u8]) -> Result<(Self, usize)> {
        let (&tag, rest) = bytes.split_first().ok_or_else(truncated)?;
        let object = tag & 3 == 2;
        if !object && tag & 3 != 3 {
            return Err(invalid("Expected a VARIANT object or array"));
        }
        let count_width = if tag & (if object { 64 } else { 16 }) == 0 {
            1
        } else {
            4
        };
        let (count, rest) = rest.split_at_checked(count_width).ok_or_else(truncated)?;
        let count = uint(count);
        let id_width = if object {
            usize::from((tag >> 4) & 3) + 1
        } else {
            0
        };
        let width = usize::from((tag >> 2) & 3) + 1;
        if count > rest.len() / (id_width + width) {
            return Err(truncated());
        }
        let (ids, rest) = rest.split_at(count * id_width);
        let (offsets, payload) = rest
            .split_at_checked((count + 1) * width)
            .ok_or_else(truncated)?;
        let size = uint(&offsets[count * width..]);
        let header = bytes.len() - payload.len();
        let result = Self {
            ids,
            id_width,
            offsets,
            width,
            payload: payload.get(..size).ok_or_else(truncated)?,
            ends: None,
            utf16: false,
            ordered_offsets: false,
        };
        Ok((result, header + size))
    }

    // Indexed access only needs the selected range; full reads validate every offset.
    pub(super) fn element(bytes: &'a [u8], index: usize) -> Result<Option<&'a [u8]>> {
        if bytes.first().is_none_or(|tag| tag & 3 != 3) {
            return Ok(None);
        }
        let array = Self::parse_header(bytes)?;
        if index >= array.len() {
            return Ok(None);
        }
        let range = array.offset(index)..array.offset(index + 1);
        if array.offset(0) != 0 || range.is_empty() {
            return Err(invalid("Invalid VARIANT array offsets"));
        }
        Ok(Some(array.payload.get(range).ok_or_else(truncated)?))
    }

    pub(crate) fn new(bytes: &'a [u8]) -> Result<Self> {
        let mut result = Self::parse_header(bytes)?;
        let count = result.len();
        if result.offset(0) != 0 || !result.offsets_in_order() {
            if !result.is_object() {
                return Err(invalid("Invalid VARIANT array offsets"));
            }
            let mut order: Vec<_> = (0..count).collect();
            order.sort_unstable_by_key(|&i| result.offset(i));
            let mut ends = vec![0; count];
            let mut end = result.payload.len();
            for i in order.into_iter().rev() {
                ends[i] = end;
                let start = result.offset(i);
                if start >= end {
                    return Err(invalid("Invalid VARIANT object offsets"));
                }
                end = start;
            }
            if end != 0 {
                return Err(invalid("Invalid VARIANT payload start"));
            }
            result.ends = Some(ends);
        }
        Ok(result)
    }

    fn offsets_in_order(&self) -> bool {
        // A fixed width and no early exit let the compiler vectorize this scan.
        fn increasing<const N: usize>(bytes: &[u8]) -> bool {
            let mut previous = 0;
            let mut ordered = true;
            for (i, chunk) in bytes.chunks_exact(N).enumerate() {
                let offset: &[u8; N] = chunk.try_into().unwrap();
                let current = uint(offset);
                ordered &= (i == 0) | (previous < current);
                previous = current;
            }
            ordered
        }

        match self.width {
            1 => increasing::<1>(self.offsets),
            2 => increasing::<2>(self.offsets),
            3 => increasing::<3>(self.offsets),
            _ => increasing::<4>(self.offsets),
        }
    }

    fn offset(&self, i: usize) -> usize {
        uint(&self.offsets[i * self.width..(i + 1) * self.width])
    }

    pub(super) fn is_object(&self) -> bool {
        self.id_width != 0
    }

    pub(crate) fn len(&self) -> usize {
        self.offsets.len() / self.width - 1
    }

    pub(crate) fn id(&self, i: usize) -> u32 {
        uint(&self.ids[i * self.id_width..(i + 1) * self.id_width]) as u32
    }

    pub(crate) fn name<'m>(&self, md: &VariantMetadata<'m>, i: usize) -> Result<&'m str> {
        Ok(md.get(self.id(i) as usize)?)
    }

    pub(super) fn field(&self, md: &VariantMetadata<'_>, name: &str) -> Result<Option<&'a [u8]>> {
        Ok(self.find(md, name, self.utf16)?.map(|i| self.child(i)))
    }

    // Check physical order once per object without decoding unrelated keys or values.
    pub(super) fn projection_root(bytes: &'a [u8]) -> Result<Option<Self>> {
        if bytes.first().ok_or_else(truncated)? & 3 < 2 {
            check_scalar_size(bytes)?;
            return Ok(None);
        }
        let mut root = Self::parse_header(bytes)?;
        if !root.is_object() {
            return Ok(None);
        }
        root.ordered_offsets = root.offsets_in_order();
        Ok(Some(root))
    }

    pub(super) fn projected_field(
        &self,
        md: &VariantMetadata<'_>,
        name: &str,
    ) -> Result<Option<&'a [u8]>> {
        let mut index = self.find(md, name, false)?;
        // Flink 2.2/2.3 may use UTF-16 order. ASCII compares identically in both orders.
        if index.is_none() && !name.is_ascii() {
            index = self.find(md, name, true)?;
        }
        let Some(i) = index else { return Ok(None) };
        let start = self.offset(i);
        let tail = self.payload.get(start..).ok_or_else(truncated)?;
        let size = if tail.first().ok_or_else(truncated)? & 3 < 2 {
            scalar_size(tail)?
        } else {
            Self::parse_prefix(tail)?.1
        };
        let value = tail.get(..size).ok_or_else(truncated)?;
        let end = start + size;
        // For reordered payloads any sibling, not just the next key, can
        // start inside the selected value's declared range.
        let overlaps = if self.ordered_offsets {
            end > self.offset(i + 1)
        } else {
            (0..self.len()).any(|j| j != i && (start..end).contains(&self.offset(j)))
        };
        if overlaps {
            return Err(truncated());
        }
        Ok(Some(value))
    }

    fn find(&self, md: &VariantMetadata<'_>, name: &str, utf16: bool) -> Result<Option<usize>> {
        let (mut start, mut end) = (0, self.len());
        while start < end {
            let mid = start + (end - start) / 2;
            let key = self.name(md, mid)?;
            let order = if utf16 {
                key.encode_utf16().cmp(name.encode_utf16())
            } else {
                key.cmp(name)
            };
            match order {
                std::cmp::Ordering::Less => start = mid + 1,
                std::cmp::Ordering::Greater => end = mid,
                std::cmp::Ordering::Equal => return Ok(Some(mid)),
            }
        }
        Ok(None)
    }

    pub(crate) fn child(&self, i: usize) -> &'a [u8] {
        let end = self
            .ends
            .as_ref()
            .map_or_else(|| self.offset(i + 1), |ends| ends[i]);
        &self.payload[self.offset(i)..end]
    }
}

pub(super) fn decode<'m, 'v>(md: &VariantMetadata<'m>, bytes: &'v [u8]) -> Result<Value<'m, 'v>> {
    // The physical width constrains the coefficient, not the scale. Widen
    // only the parsed number; raw projections retain the original encoding.
    let expanded = match bytes {
        [32, scale, n @ ..] if *scale > 9 && n.len() == 4 => {
            Some((i32::from_le_bytes(n.try_into().unwrap()) as i128, *scale))
        }
        [36, scale, n @ ..] if *scale > 18 && n.len() == 8 => {
            Some((i64::from_le_bytes(n.try_into().unwrap()) as i128, *scale))
        }
        _ => None,
    };
    if let Some((n, scale)) = expanded {
        return Ok(Value::Decimal16(VariantDecimal16::try_new(n, scale)?));
    }
    Ok(Value::try_new_with_metadata(md.clone(), bytes)?)
}

// Arrow accepts prefixes. Fluss frames one scalar per slice. Check the
// physical width before interpreting dates/times in a narrower host type.
fn scalar_size(bytes: &[u8]) -> Result<usize> {
    let (&tag, rest) = bytes.split_first().ok_or_else(truncated)?;
    // The low two bits select the basic type. Only primitive tags have a fixed width.
    let size = match tag {
        t if t & 3 == 1 => usize::from(t >> 2),
        0 | 4 | 8 => 0,
        12 => 1,
        16 => 2,
        20 | 44 | 56 => 4,
        24 | 28 | 48 | 52 | 68 | 72 | 76 => 8,
        32 => 5,
        36 => 9,
        40 => 17,
        80 => 16,
        60 | 64 => return Ok(5usize.saturating_add(uint(rest.get(..4).ok_or_else(truncated)?))),
        _ => return Err(invalid("Invalid VARIANT scalar tag")),
    };
    Ok(1 + size)
}

fn check_scalar_size(bytes: &[u8]) -> Result<()> {
    if bytes.len() != scalar_size(bytes)? {
        return Err(invalid("Invalid VARIANT scalar length"));
    }
    Ok(())
}

pub(super) enum Action<'a> {
    Read,
    Json(&'a mut Vec<u8>),
}

/// Return seconds and nonnegative nanoseconds without narrowing via chrono.
pub(super) fn native_time(bytes: &[u8]) -> Option<(i64, i32)> {
    match bytes {
        [44, days @ ..] => Some((
            i64::from(i32::from_le_bytes(days.try_into().ok()?)) * 86400,
            0,
        )),
        [48 | 52, micros @ ..] => {
            let n = i64::from_le_bytes(micros.try_into().ok()?);
            Some((
                n.div_euclid(1_000_000),
                n.rem_euclid(1_000_000) as i32 * 1000,
            ))
        }
        _ => None,
    }
}

// Java formats the entire wire range, which exceeds chrono and jiff.
// Gregorian dates repeat every 400 years; only the year needs adjusting.
fn append_temporal_json(bytes: &[u8], out: &mut Vec<u8>) -> Result<()> {
    use std::io::Write;

    const CYCLE_SECONDS: i64 = 146_097 * 86_400;
    let (seconds, nanos) =
        native_time(bytes).ok_or_else(|| invalid("Invalid VARIANT temporal value"))?;
    let ts = jiff::Timestamp::new(seconds.rem_euclid(CYCLE_SECONDS), nanos).map_err(invalid)?;
    let dt = jiff::tz::TimeZone::UTC.to_datetime(ts);
    let year = i64::from(dt.year()) + 400 * seconds.div_euclid(CYCLE_SECONDS);
    out.push(b'"');
    match year {
        ..0 => write!(out, "-{:04}", -year)?,
        0..=9999 => write!(out, "{year:04}")?,
        _ => write!(out, "+{year}")?,
    }
    write!(out, "-{:02}-{:02}", dt.month(), dt.day())?;
    if bytes[0] != 44 {
        write!(out, "T{}", dt.time())?;
        if bytes[0] == 48 {
            out.extend_from_slice(b"+00:00");
        }
    }
    out.push(b'"');
    Ok(())
}

/// Validate a scalar or just the index of a container, without reading its children.
pub(super) fn inspect<'a>(
    md: &VariantMetadata<'_>,
    bytes: &'a [u8],
    action: &mut Action<'_>,
) -> Result<Option<Container<'a>>> {
    let kind = bytes.first().ok_or_else(truncated)? & 3;
    if kind < 2 {
        check_scalar_size(bytes)?;
        match action {
            Action::Json(out) if matches!(bytes[0], 44 | 48 | 52) => {
                append_temporal_json(bytes, out)?
            }
            Action::Json(out) => super::append_json(decode(md, bytes)?, out)?,
            // Native dates and timestamps use the full wire range, beyond chrono.
            _ if kind == 1 || matches!(bytes[0], 32 | 36 | 40 | 64 | 68) => {
                decode(md, bytes)?;
            }
            _ => {}
        }
        return Ok(None);
    }
    let mut container = Container::new(bytes)?;
    if container.is_object() {
        // Binary search needs a consistent ordering, even for an untrusted raw view.
        let mut previous: Option<&str> = None;
        let (mut utf8, mut utf16) = (true, true);
        for i in 0..container.len() {
            let name = container.name(md, i)?;
            if let Some(prev) = previous {
                utf8 &= prev < name;
                if utf16 && !(prev.is_ascii() && name.is_ascii() && prev < name) {
                    utf16 = prev.encode_utf16().lt(name.encode_utf16());
                }
                if !utf8 && !utf16 {
                    return Err(invalid("Duplicate or unordered VARIANT keys"));
                }
            }
            previous = Some(name);
        }
        container.utf16 = !utf8;
    }
    Ok(Some(container))
}

// Java can write deep values. Keep one cursor per open container instead of
// recursing on the thread stack or allocating an entry for every sibling.
pub(super) fn visit(md: &VariantMetadata<'_>, bytes: &[u8], action: &mut Action<'_>) -> Result<()> {
    let Some(mut current) = inspect(md, bytes, action)? else {
        return Ok(());
    };
    let mut parents = Vec::new();
    let mut index = 0;
    loop {
        if let Action::Json(out) = action {
            if index == 0 {
                out.push(if current.is_object() { b'{' } else { b'[' });
            }
            if index == current.len() {
                out.push(if current.is_object() { b'}' } else { b']' });
            } else {
                if index != 0 {
                    out.push(b',');
                }
                if current.is_object() {
                    serde_json::to_writer(&mut **out, current.name(md, index)?).map_err(invalid)?;
                    out.push(b':');
                }
            }
        }
        if index == current.len() {
            let Some(parent) = parents.pop() else {
                return Ok(());
            };
            (current, index) = parent;
            continue;
        }
        let child = current.child(index);
        index += 1;
        if let Some(nested) = inspect(md, child, action)? {
            parents.push((current, index));
            current = nested;
            index = 0;
        }
    }
}
