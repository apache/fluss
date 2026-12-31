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

//! Java 11/17 Float.toString and Double.toString for VARIANT casts.
//! Adapted from Apache Paimon Rust 0.5.0, src/common/number.rs. The same
//! digits feed STRING and DECIMAL, including the JDK's integral shortcut.

use bigdecimal::{BigDecimal, ToPrimitive, num_bigint::BigUint, num_traits::float::FloatCore};
use std::cmp::Ordering;

pub(super) fn decimal(value: impl FloatCore) -> Option<BigDecimal> {
    if !value.is_finite() {
        return None;
    }
    let (coefficient, exponent) = digits(value);
    let n = if value.is_sign_negative() {
        -i128::from(coefficient)
    } else {
        i128::from(coefficient)
    };
    Some(BigDecimal::new(n.into(), -i64::from(exponent)))
}

pub(super) fn string(value: impl FloatCore) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    let sign = if value.is_sign_negative() { "-" } else { "" };
    if value.is_infinite() {
        return format!("{sign}Infinity");
    }
    if value.is_zero() {
        return format!("{sign}0.0");
    }
    let (coefficient, exponent) = digits(value);
    let text = coefficient.to_string();
    let point = text.len() as i32 + exponent;
    let digits = text.trim_end_matches('0');
    if !(-2..=7).contains(&point) {
        let fraction = if digits.len() == 1 { "0" } else { &digits[1..] };
        format!("{sign}{}.{fraction}E{}", &digits[..1], point - 1)
    } else if point <= 0 {
        format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!(
            "{sign}{digits}{}.0",
            "0".repeat(point as usize - digits.len())
        )
    } else {
        let (whole, fraction) = digits.split_at(point as usize);
        format!("{sign}{whole}.{fraction}")
    }
}

// Keep the original FLOAT or DOUBLE precision: widening first would change
// the interval in which a decimal rounds back to the input.
fn digits(value: impl FloatCore) -> (u64, i32) {
    if value.is_zero() {
        return (0, 0);
    }
    let (mantissa, scale, _) = value.integer_decode();
    let top = mantissa.ilog2() as i32;
    let exponent = i32::from(scale) + top;
    let precision = top + 1 - i32::from(value.is_subnormal());
    let fraction = mantissa >> mantissa.trailing_zeros();
    let shift = exponent - fraction.ilog2() as i32;

    // For integers below 2^63, legacy Java retains more digits than the
    // shortest round-trip string and rounds discarded digits half up.
    if shift >= 0 && exponent <= 62 {
        let integer = fraction << shift;
        let discarded = (1_u64 << (exponent - precision - 1).max(0)).ilog10();
        let factor = 10_u64.pow(discarded);
        return ((integer + factor / 2) / factor, discarded as i32);
    }

    // The JDK's estimate also determines which interval endpoints are inclusive.
    let normalized = mantissa as f64 / (1_u64 << top) as f64;
    #[allow(clippy::approx_constant)]
    let power =
        ((normalized - 1.5) * 0.289529654 + 0.176091259 + f64::from(exponent) * 0.301029995663981)
            .floor() as i32;

    // Scale the value and half-ULP together by 10^-power, cancelling
    // common powers of two. At powers of two the lower neighbor is closer.
    let margin = exponent - precision - i32::from(fraction == 1);
    let base = margin.min(power);
    let num_shift = shift - base;
    let den_shift = power - base;
    let margin_shift = margin - base;
    let n = (-power).max(0) as u32;
    let d = power.max(0) as u32;

    let five_bits = |p: u32| match p {
        0 => 0,
        1..=26 => 5_u64.pow(p).ilog2() as i32 + 1,
        _ => 3 * p as i32,
    };
    let bits = (fraction.ilog2() as i32 + 1 + num_shift + five_bits(n))
        .max(den_shift + 1 + five_bits(d + 1));
    // Keep ordinary values on the stack, leaving room for the final
    // multiply by ten. Java uses an inclusive upper bound only on its
    // big-integer path; narrower comparisons wrap at the signed word width.
    if bits <= 120 {
        let narrow = |x: i128| match bits {
            ..32 => x as i32 as i128,
            32..64 => x as i64 as i128,
            _ => x,
        };
        let factor = 5_i128.pow(n);
        let mut num = (i128::from(fraction) * factor) << num_shift;
        let den = 5_i128.pow(d) << den_shift;
        let mut delta = factor << margin_shift;
        generate(power, |after_first| {
            let digit = (num / den) as u64;
            num = (num % den) * 10;
            delta = narrow(delta * 10);
            let overflow = after_first && delta <= 0;
            let low = overflow || num < delta;
            let high = if bits < 64 {
                overflow || narrow(num + delta) > den * 10
            } else {
                num + delta >= den * 10
            };
            (digit, low, high, narrow(2 * num - den * 10).cmp(&0))
        })
    } else {
        let factor = BigUint::from(5_u8).pow(n);
        let mut num = (fraction * &factor) << num_shift as usize;
        let den = BigUint::from(5_u8).pow(d) << den_shift as usize;
        let mut delta = factor << margin_shift as usize;
        let limit = &den * 10_u8;
        generate(power, |_| {
            let digit = (&num / &den).to_u64().expect("decimal digit");
            num %= &den;
            num *= 10_u8;
            delta *= 10_u8;
            (
                digit,
                num < delta,
                &num + &delta >= limit,
                (&num << 1_usize).cmp(&limit),
            )
        })
    }
}

// Stop when either adjacent decimal is within the rounding interval.
// Scientific notation requires at least two digits, even for subnormals.
fn generate(
    mut power: i32,
    mut next: impl FnMut(bool) -> (u64, bool, bool, Ordering),
) -> (u64, i32) {
    let mut coefficient = 0;
    let mut count = 0;
    loop {
        let (digit, low, high, direction) = next(count != 0);
        if count == 0 && digit == 0 && !high {
            power -= 1;
        } else {
            coefficient = coefficient * 10 + digit;
            count += 1;
        }
        if count <= 1 && !(-3..8).contains(&power) {
            continue;
        }
        if low || high {
            if high
                && (!low
                    || direction == Ordering::Greater
                    || direction == Ordering::Equal && coefficient % 2 != 0)
            {
                coefficient += 1;
            }
            return (coefficient, power - count + 1);
        }
    }
}
