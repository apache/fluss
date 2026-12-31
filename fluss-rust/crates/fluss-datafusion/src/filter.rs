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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Translates DataFusion filters to Fluss predicates.

use datafusion::common::ScalarValue;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use fluss::predicate::{ColumnRef, Literal, Predicate, col};
use fluss::row::{TimestampLtz, TimestampNtz};
use std::sync::Arc;

/// Returns the predicate that keeps the same rows as `filter`, or `None` if it has none.
pub(crate) fn to_predicate(filter: &Expr) -> Option<Predicate> {
    match filter {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => Some(to_predicate(left)?.and(to_predicate(right)?)),
            Operator::Or => Some(to_predicate(left)?.or(to_predicate(right)?)),
            // DataFusion has already moved the literal to the right.
            _ => compare(left, *op, right),
        },
        Expr::IsNull(expr) => Some(to_column(expr)?.is_null()),
        Expr::IsNotNull(expr) => Some(to_column(expr)?.is_not_null()),
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let column = to_column(expr)?;
            let values = list.iter().map(to_literal).collect::<Option<Vec<_>>>()?;
            Some(if *negated {
                column.not_in(values)
            } else {
                column.is_in(values)
            })
        }
        _ => None,
    }
}

fn compare(left: &Expr, op: Operator, right: &Expr) -> Option<Predicate> {
    let (column, literal) = (to_column(left)?, to_literal(right)?);
    match op {
        Operator::Eq => Some(column.eq(literal)),
        Operator::NotEq => Some(column.ne(literal)),
        Operator::Lt => Some(column.lt(literal)),
        Operator::LtEq => Some(column.le(literal)),
        Operator::Gt => Some(column.gt(literal)),
        Operator::GtEq => Some(column.ge(literal)),
        _ => None,
    }
}

/// Doesn't look through casts, which can change what a comparison matches.
fn to_column(expr: &Expr) -> Option<ColumnRef> {
    match expr {
        Expr::Column(column) => Some(col(column.name.as_str())),
        _ => None,
    }
}

/// Floats and binary values are left out because Fluss orders NaN and bytes differently.
fn to_literal(expr: &Expr) -> Option<Literal> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    match value {
        ScalarValue::Int8(Some(value)) => Some(Literal::Int8(*value)),
        ScalarValue::Int16(Some(value)) => Some(Literal::Int16(*value)),
        ScalarValue::Int32(Some(value)) => Some(Literal::Int32(*value)),
        ScalarValue::Int64(Some(value)) => Some(Literal::Int64(*value)),
        ScalarValue::Utf8(Some(value)) => Some(Literal::String(value.clone())),
        ScalarValue::Date32(Some(value)) => Some(Literal::Date(*value)),
        ScalarValue::TimestampSecond(Some(value), tz) => timestamp(*value, 1_000_000_000, tz),
        ScalarValue::TimestampMillisecond(Some(value), tz) => timestamp(*value, 1_000_000, tz),
        ScalarValue::TimestampMicrosecond(Some(value), tz) => timestamp(*value, 1_000, tz),
        ScalarValue::TimestampNanosecond(Some(value), tz) => timestamp(*value, 1, tz),
        _ => None,
    }
}

fn timestamp(value: i64, unit_nanos: i128, timezone: &Option<Arc<str>>) -> Option<Literal> {
    let nanos = i128::from(value) * unit_nanos;
    let millis = i64::try_from(nanos.div_euclid(1_000_000)).ok()?;
    let nanos_of_milli = nanos.rem_euclid(1_000_000) as i32;
    Some(match timezone {
        Some(_) => TimestampLtz::from_millis_nanos(millis, nanos_of_milli)
            .ok()?
            .into(),
        None => TimestampNtz::from_millis_nanos(millis, nanos_of_milli)
            .ok()?
            .into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{cast, lit};

    fn df_col(name: &str) -> Expr {
        datafusion::logical_expr::col(name)
    }

    #[test]
    fn supported_filters_are_translated() {
        for (filter, expected) in [
            (df_col("id").gt(lit(7)), col("id").gt(7)),
            (
                df_col("id")
                    .eq(lit(1))
                    .and(df_col("name").not_eq(lit("a")).or(df_col("name").is_null())),
                col("id")
                    .eq(1)
                    .and(col("name").ne("a").or(col("name").is_null())),
            ),
            (
                df_col("id").in_list(vec![lit(1), lit(2)], true),
                col("id").not_in([1, 2]),
            ),
        ] {
            assert_eq!(to_predicate(&filter), Some(expected), "{filter}");
        }
    }

    #[test]
    fn timestamps_keep_their_precision_and_timezone() {
        let filter = |value| df_col("ts").gt_eq(lit(value));
        assert_eq!(
            to_predicate(&filter(ScalarValue::TimestampNanosecond(Some(-1), None))),
            Some(col("ts").ge(TimestampNtz::from_millis_nanos(-1, 999_999).unwrap()))
        );
        assert_eq!(
            to_predicate(&filter(ScalarValue::TimestampSecond(
                Some(2),
                Some("UTC".into())
            ))),
            Some(col("ts").ge(TimestampLtz::from_millis_nanos(2_000, 0).unwrap()))
        );
    }

    #[test]
    fn other_filters_are_left_to_datafusion() {
        for filter in [
            cast(df_col("price"), DataType::Int32).eq(lit(5)),
            df_col("price").gt(lit(1.5)),
            df_col("data").lt(lit(vec![128_u8])),
            df_col("id").in_list(vec![lit(1), lit(ScalarValue::Int32(None))], true),
            df_col("id").eq(df_col("other")),
            df_col("id").eq(lit(1)).or(df_col("price").gt(lit(1.5))),
        ] {
            assert_eq!(to_predicate(&filter), None, "{filter}");
        }
    }
}
