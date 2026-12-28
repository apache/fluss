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

use crate::metadata::DataType;
use crate::row::{Date, Datum, Decimal, Time, TimestampLtz, TimestampNtz};
use bigdecimal::{BigDecimal, ToPrimitive, Zero};
use jiff::civil;
use parquet_variant::Variant;

mod float;

/// FetchLog projections are lenient: bad conversions yield SQL NULL for this field.
pub(crate) fn cast<'a>(value: &Variant<'_, 'a>, target: &DataType) -> Datum<'a> {
    try_cast(value, target).unwrap_or(Datum::Null)
}

fn try_cast<'a>(v: &Variant<'_, 'a>, target: &DataType) -> Option<Datum<'a>> {
    let source = match v {
        Variant::String(s) => Some(*s),
        Variant::ShortString(s) => Some(s.as_str()),
        _ => None,
    };
    let text = source.map(|s| s.trim_matches(|c| c <= ' '));
    let integer = || match text {
        Some(s) => s.parse::<i64>().ok(),
        None => v.as_int64(),
    };
    Some(match target {
        DataType::TinyInt(_) => Datum::Int8(integer()?.try_into().ok()?),
        DataType::SmallInt(_) => Datum::Int16(integer()?.try_into().ok()?),
        DataType::Int(_) => Datum::Int32(integer()?.try_into().ok()?),
        DataType::BigInt(_) => Datum::Int64(integer()?),
        DataType::Boolean(_) => Datum::Bool(if let Some(s) = text {
            s.to_ascii_lowercase().parse().ok()?
        } else {
            let n = v.as_f64()?;
            n.is_finite().then_some(n != 0.)?
        }),
        DataType::Float(_) | DataType::Double(_) => {
            let n = if let Some(s) = text {
                let n = s.parse::<f64>().ok()?;
                n.is_finite().then_some(n)?
            } else if let Some(n) = decimal(v) {
                // Arrow's decimal-to-float conversion rounds twice. Convert the
                // exact decimal once, as BigDecimal.doubleValue() does in Java.
                n.to_f64()?
            } else {
                v.as_f64()?
            };
            if matches!(target, DataType::Float(_)) {
                let f = n as f32;
                (!n.is_finite() || f.is_finite()).then_some(f)?.into()
            } else {
                n.into()
            }
        }
        DataType::Decimal(ty) => {
            let mut n = match v {
                Variant::Float(f) => float::decimal(*f)?,
                Variant::Double(f) => float::decimal(*f)?,
                Variant::String(_) | Variant::ShortString(_) => {
                    let s = text?;
                    if s.contains('_') {
                        return None;
                    }
                    s.parse().ok()?
                }
                _ => decimal(v).or_else(|| v.as_int64().map(BigDecimal::from))?,
            };
            // Bound the exponent before rescaling external strings such as 1e999999999.
            let digits = (n.digits() as i64).saturating_sub(n.fractional_digit_count());
            if n.is_zero() || digits < -(ty.scale() as i64) {
                n = BigDecimal::zero();
            } else if digits > i64::from(ty.precision() - ty.scale()) {
                return None;
            }
            Datum::Decimal(Decimal::from_big_decimal(n, ty.precision(), ty.scale()).ok()?)
        }
        DataType::Bytes(_) => match v {
            Variant::Binary(bytes) => (*bytes).into(),
            _ => source?.as_bytes().into(),
        },
        DataType::String(_) => match v {
            Variant::String(_) | Variant::ShortString(_) => source?.into(),
            Variant::Binary(bytes) => Datum::String(String::from_utf8_lossy(bytes)),
            _ => string(v)?.into(),
        },
        DataType::Date(_) => Date::new(parse_date(v.as_string()?)? as i32).into(),
        DataType::Time(ty) => {
            let t = parse_time(v.as_string()?, true)?;
            let millis = t.duration_since(civil::time(0, 0, 0, 0)).as_millis() as i32;
            let unit = 10_i32.pow(3u32.saturating_sub(ty.precision()));
            Time::new(millis / unit * unit).into()
        }
        DataType::Timestamp(_) | DataType::TimestampLTz(_) => {
            timestamp(parse_timestamp(v.as_string()?)?, target)
        }
        _ => return None,
    })
}

fn decimal(v: &Variant) -> Option<BigDecimal> {
    Some(match v {
        Variant::Decimal4(d) => BigDecimal::new(d.integer().into(), d.scale().into()),
        Variant::Decimal8(d) => BigDecimal::new(d.integer().into(), d.scale().into()),
        Variant::Decimal16(d) => BigDecimal::new(d.integer().into(), d.scale().into()),
        _ => return None,
    })
}

fn string(v: &Variant) -> Option<String> {
    // Native dates and timestamps are handled before decoding via chrono.
    Some(match v {
        Variant::BooleanTrue | Variant::BooleanFalse => v.as_boolean()?.to_string(),
        Variant::Float(f) => float::string(*f),
        Variant::Double(f) => float::string(*f),
        Variant::Decimal4(_) | Variant::Decimal8(_) | Variant::Decimal16(_) => {
            decimal(v)?.to_plain_string()
        }
        _ => v.as_int64()?.to_string(),
    })
}

// DateTimeUtils.parseDate also accepts a bare year, a year-month or a date
// followed by the time of day. Timestamp targets require a full ISO date.
fn parse_date(s: &str) -> Option<i64> {
    let date = match s.find(' ') {
        Some(i) if i > 0 => &s[..i],
        _ => s,
    };
    let mut parts = date.split('-').map(|part| part.trim_matches(|c| c <= ' '));
    let year: i16 = parts.next()?.parse().ok()?;
    let month = parts.next().unwrap_or("1");
    let day = parts.next().unwrap_or("1");
    if parts.next().is_some() || year < 0 || month.starts_with('+') || day.starts_with('+') {
        return None;
    }
    let d = civil::Date::new(year, month.parse().ok()?, day.parse().ok()?).ok()?;
    Some(d.duration_since(civil::date(1970, 1, 1)).as_secs() / 86400)
}

fn parse_time(text: &str, allow_minutes: bool) -> Option<civil::Time> {
    let (clock, fraction) = text.split_once('.').unwrap_or((text, ""));
    if allow_minutes && text.len() == 5 && text.as_bytes()[2] == b':' {
        return text.parse().ok();
    }
    if clock.len() != 8
        || clock.as_bytes()[2] != b':'
        || clock.as_bytes()[5] != b':'
        || clock.get(6..)? > "59"
        || fraction.len() > 9
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    text.trim_end_matches('.').parse().ok()
}

const MIN: i64 = -62_167_219_200;
const END: i64 = 253_402_300_800;

fn parse_timestamp(text: &str) -> Option<(i64, i32)> {
    let (date, time) = text.split_once(['T', ' ']).unwrap_or((text, "00:00:00"));
    // jiff's civil range ends at 9999; explicit offsets can bring
    // the following January 1 back into Fluss's UTC range.
    let midnight = match date {
        "+10000-01-01" => END,
        "-0001-12-31" => MIN - 86400,
        d if d.len() == 10 && d.as_bytes()[4] == b'-' && d.as_bytes()[7] == b'-' => d
            .parse::<civil::Date>()
            .ok()?
            .duration_since(civil::date(1970, 1, 1))
            .as_secs(),
        _ => return None,
    };
    let (clock, offset) = if let Some(i) = time.find(['+', '-']) {
        let (clock, zone) = time.split_at(i);
        if !matches!(zone.len(), 6 | 9) || zone.as_bytes()[3] != b':' {
            return None;
        }
        let zone_time = parse_time(&zone[1..], true)?;
        let seconds = zone_time.duration_since(civil::time(0, 0, 0, 0)).as_secs();
        if seconds > 18 * 3600 {
            return None;
        }
        let offset = if zone.starts_with('-') {
            -seconds
        } else {
            seconds
        };
        (clock, offset)
    } else {
        (time.strip_suffix('Z').unwrap_or(time), 0)
    };
    let t = parse_time(clock, false)?;
    Some((
        midnight + t.duration_since(civil::time(0, 0, 0, 0)).as_secs() - offset,
        t.subsec_nanosecond(),
    ))
}

// VariantCasts formats the physical value even outside the SQL timestamp range.
// DATE uses DateTimeUtils.toLocalDate (Java int arithmetic); timestamps use
// LocalDate.ofEpochDay, whose Gregorian cycles also extend to negative years.
pub(super) fn temporal_string(tag: u8, (seconds, nanos): (i64, i32)) -> Option<String> {
    use std::fmt::Write;

    let days = seconds.div_euclid(86_400) as i32;
    let julian = days.wrapping_add(2_440_588 + 32_044);
    let (cycles, day) = if tag == 44 {
        (julian / 146_097, julian % 146_097)
    } else {
        (julian.div_euclid(146_097), julian.rem_euclid(146_097))
    };
    let centuries = (day / 36524 + 1) * 3 / 4;
    let day = day - centuries * 36524;
    let leap_cycles = day / 1461;
    let day = day % 1461;
    let years = (day / 365 + 1) * 3 / 4;
    let day = day - years * 365;
    let month = (day * 5 + 308) / 153;
    let day = day - (month + 2) * 153 / 5 + 123;
    let year = cycles * 400 + centuries * 100 + leap_cycles * 4 + years - 4800 + month / 12;
    let month = month % 12 + 1;
    // LocalDate.of rejects invalid month/day pairs from overflowing DATE values.
    if julian < 0 && tag == 44 {
        civil::Date::new((year % 400) as i16, month as i8, day as i8).ok()?;
    }
    let mut out = match year {
        ..0 => format!("-{:04}", -year),
        0..=9999 => format!("{year:04}"),
        _ => format!("+{year}"),
    };
    write!(out, "-{month:02}-{day:02}").unwrap();
    if tag != 44 {
        let time = seconds.rem_euclid(86_400);
        let clock = civil::Time::new(
            (time / 3600) as i8,
            (time / 60 % 60) as i8,
            (time % 60) as i8,
            nanos,
        )
        .ok()?;
        write!(out, " {clock}").unwrap();
        if tag == 48 {
            out.push('Z');
        }
    }
    Some(out)
}

// LTZ permits the instants reached by the public boundary offsets ±14:59.
pub(crate) fn timestamp((seconds, nanos): (i64, i32), target: &DataType) -> Datum<'static> {
    let (precision, extension) = match target {
        DataType::Timestamp(ty) => (ty.precision(), 0),
        DataType::TimestampLTz(ty) => (ty.precision(), 14 * 3600 + 59 * 60),
        _ => return Datum::Null,
    };
    if !(MIN - extension..END + extension).contains(&seconds) {
        return Datum::Null;
    }
    let unit = 10_i32.pow(9 - precision);
    let ns = nanos / unit * unit;
    let ms = seconds * 1000 + i64::from(ns / 1_000_000);
    let rest = ns % 1_000_000;
    if extension == 0 {
        TimestampNtz::from_millis_nanos(ms, rest).map(Datum::TimestampNtz)
    } else {
        TimestampLtz::from_millis_nanos(ms, rest).map(Datum::TimestampLtz)
    }
    .unwrap_or(Datum::Null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::DataTypes;

    #[test]
    fn projection_borrows_unmodified_strings_and_bytes() {
        use std::borrow::Cow;
        let text = Variant::from(" x ");
        let binary = Variant::Binary(b" x ");
        for value in [text, binary] {
            assert!(matches!(
                cast(&value, &DataTypes::string()),
                Datum::String(Cow::Borrowed(" x "))
            ));
            assert!(matches!(
                cast(&value, &DataTypes::bytes()),
                Datum::Blob(Cow::Borrowed(b" x "))
            ));
        }
    }

    #[test]
    fn projection_numbers_follow_java_width_and_rounding() {
        let bigint = DataTypes::bigint();
        assert_eq!(cast(&Variant::Double(2_f64.powi(63)), &bigint), Datum::Null);
        assert_eq!(
            cast(&Variant::Float(1.0000001e10), &bigint),
            Datum::Int64(10000001024)
        );
        assert_eq!(
            cast(&Variant::from(" 127 "), &DataTypes::tinyint()),
            Datum::Int8(127)
        );
        assert_eq!(
            cast(&Variant::Int16(128), &DataTypes::tinyint()),
            Datum::Null
        );
        assert_eq!(cast(&Variant::from("12.5"), &bigint), Datum::Null);
        assert_eq!(cast(&Variant::Double(-12.75), &bigint), Datum::Int64(-12));
        let decimal = DataTypes::decimal(4, 2);
        assert_eq!(
            cast(&Variant::from("-12.345"), &decimal),
            Datum::Decimal(Decimal::from_unscaled_long(-1235, 4, 2).unwrap())
        );
        assert_eq!(cast(&Variant::from("99.995"), &decimal), Datum::Null);
        assert_eq!(cast(&Variant::from("1e999999999"), &decimal), Datum::Null);
        assert_eq!(
            cast(&Variant::from(" True "), &DataTypes::boolean()),
            Datum::Bool(true)
        );
    }

    #[test]
    fn float_to_string_and_decimal_use_java_digits() {
        // Java 11/17 Double.toString(1e23) has 23 integer digits, not 24.
        let value = Variant::Double(1e23);
        assert_eq!(
            cast(&value, &DataTypes::string()),
            Datum::from("9.999999999999999E22")
        );
        assert_eq!(
            cast(&value, &DataTypes::decimal(23, 0)),
            Datum::Decimal(
                Decimal::from_big_decimal("99999999999999990000000".parse().unwrap(), 23, 0)
                    .unwrap()
            )
        );
        assert_eq!(
            cast(&Variant::Float(99_999_992.0), &DataTypes::decimal(10, 2)),
            Datum::Decimal(Decimal::from_unscaled_long(9_999_999_200, 10, 2).unwrap())
        );
    }

    #[test]
    fn float_string_preserves_subnormals_and_signed_zero() {
        let target = DataTypes::string();
        for (value, expected) in [
            (f64::from_bits(1), "4.9E-324"),
            (-0.0, "-0.0"),
            (1.0e-3, "0.001"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(
                cast(&Variant::Double(value), &target),
                Datum::from(expected)
            );
        }
    }

    #[test]
    fn decimal_to_double_rounds_once() {
        let value = parquet_variant::VariantDecimal8::try_new(90_071_992_547_409_930, 1).unwrap();
        // 2^53 + 1 is exactly halfway between two doubles. The even one wins.
        assert_eq!(
            cast(&Variant::Decimal8(value), &DataTypes::double()),
            Datum::from(9_007_199_254_740_992_f64)
        );
    }

    #[test]
    fn date_cast_allows_a_leading_plus_only_on_the_year() {
        let date = DataTypes::date();
        for text in [" 2024-02-29", "+2024-02-29"] {
            assert_eq!(cast(&Variant::from(text), &date), Date::new(19782).into());
        }
        for text in ["2024-+2-29", "2024-02-+29"] {
            assert_eq!(cast(&Variant::from(text), &date), Datum::Null);
        }
    }

    #[test]
    fn double_cast_rejects_type_suffixes_and_hex_floats() {
        let double = DataTypes::double();
        assert_eq!(cast(&Variant::from("1.25e1"), &double), Datum::from(12.5));
        for text in ["1.25d", "0x1.8p1"] {
            assert_eq!(cast(&Variant::from(text), &double), Datum::Null);
        }
    }

    #[test]
    fn projection_temporal_uses_utc_and_truncates_before_epoch() {
        assert_eq!(
            cast(
                &Variant::from("01:02:03.456789"),
                &DataTypes::time_with_precision(2)
            ),
            Datum::Time(Time::new(3723450))
        );
        let ts = DataTypes::timestamp_with_precision(3);
        let ltz = DataTypes::timestamp_ltz_with_precision(9);
        assert_eq!(
            cast(&Variant::from("1969-12-31 23:59:59.999999Z"), &ts),
            Datum::TimestampNtz(TimestampNtz::new(-1))
        );
        assert_eq!(
            cast(&Variant::from("1970-01-01T08:00:00.123456789+08:00"), &ltz),
            Datum::TimestampLtz(TimestampLtz::from_millis_nanos(123, 456789).unwrap())
        );
        assert_eq!(cast(&Variant::from("2025-02-29"), &ts), Datum::Null);
        let boundary = Variant::from("+10000-01-01 00:00:00");
        assert_eq!(cast(&boundary, &ts), Datum::Null);
        assert_eq!(
            cast(&boundary, &ltz),
            Datum::TimestampLtz(TimestampLtz::new(253402300800000))
        );
    }
}
