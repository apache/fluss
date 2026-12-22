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

use bigdecimal::BigDecimal;
use parquet_variant::Variant;

fn decimal(v: &Variant) -> Option<BigDecimal> {
    Some(match v {
        Variant::Decimal4(d) => BigDecimal::new(d.integer().into(), d.scale().into()),
        Variant::Decimal8(d) => BigDecimal::new(d.integer().into(), d.scale().into()),
        Variant::Decimal16(d) => BigDecimal::new(d.integer().into(), d.scale().into()),
        _ => return None,
    })
}

pub(super) fn string(v: &Variant) -> Option<String> {
    fn floating<T: Copy + Into<f64> + std::fmt::Debug + std::fmt::LowerExp>(value: T) -> String {
        let f = value.into();
        if f.is_infinite() {
            return if f > 0. { "Infinity" } else { "-Infinity" }.into();
        }
        let formatted = if f.abs() >= 1e7 || f != 0. && f.abs() < 1e-3 {
            format!("{value:e}")
        } else {
            format!("{value:?}")
        };
        let Some((mantissa, power)) = formatted.split_once('e') else {
            return formatted;
        };
        let mut s = mantissa.to_string();
        if !s.contains('.') {
            s.push_str(".0");
        }
        format!("{s}E{power}")
    }
    let mut s = match v {
        Variant::String(_) | Variant::ShortString(_) => v.as_string()?.to_owned(),
        Variant::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Variant::Date(d) => d.to_string(),
        Variant::TimestampMicros(t) => t.naive_utc().to_string(),
        Variant::TimestampNtzMicros(t) => t.to_string(),
        Variant::BooleanTrue | Variant::BooleanFalse => v.as_boolean()?.to_string(),
        Variant::Float(f) => floating(*f),
        Variant::Double(f) => floating(*f),
        Variant::Decimal4(_) | Variant::Decimal8(_) | Variant::Decimal16(_) => {
            decimal(v)?.to_plain_string()
        }
        _ => v.as_int64()?.to_string(),
    };
    if matches!(
        v,
        Variant::TimestampMicros(_) | Variant::TimestampNtzMicros(_)
    ) && s.contains('.')
    {
        s.truncate(s.trim_end_matches('0').len());
    }
    if matches!(v, Variant::TimestampMicros(_)) {
        s.push('Z');
    }
    Some(s)
}
