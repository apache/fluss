/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.spark.utils

import org.apache.fluss.metadata.LogFormat
import org.apache.fluss.predicate.{CompoundPredicate, Or => FlussOr, Predicate => FlussPredicate, PredicateBuilder, UnsupportedExpression}
import org.apache.fluss.row.{BinaryString, Decimal, TimestampLtz, TimestampNtz}
import org.apache.fluss.spark.types.SparkTypeChecks
import org.apache.fluss.types._

import org.apache.spark.sql.connector.expressions.{Expression, Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue, And, Not, Or, Predicate}
import org.apache.spark.sql.types.{Decimal => SparkDecimal}
import org.apache.spark.unsafe.types.UTF8String

import java.lang.{Boolean => JBoolean, Byte => JByte, Double => JDouble, Float => JFloat, Long => JLong, Short => JShort}

import scala.jdk.CollectionConverters._

/**
 * Unsupported predicates yield `None`; callers must re-apply all — Fluss pushdown is batch-level,
 * not row-exact.
 */
object SparkPredicateConverter {

  def convert(rowType: RowType, predicate: Predicate): Option[FlussPredicate] =
    new SparkPredicateConverter(rowType).convert(predicate)

  /** Returns the AND of all convertible predicates, plus the subset of Spark ones accepted. */
  def convertPredicates(
      rowType: RowType,
      predicates: Seq[Predicate]): (Option[FlussPredicate], Seq[Predicate]) = {
    val pairs = convertPerPredicate(rowType, predicates)
    (combineAnd(pairs.map(_._2)), pairs.map(_._1))
  }

  /** Returns the convertible (Spark, Fluss) predicate pairs in input order. */
  def convertPerPredicate(
      rowType: RowType,
      predicates: Seq[Predicate]): Seq[(Predicate, FlussPredicate)] = {
    val converter = new SparkPredicateConverter(rowType)
    predicates.flatMap(p => converter.convert(p).map((p, _)))
  }

  /** AND-combine a list of Fluss predicates; empty -> None, single -> as-is. */
  def combineAnd(predicates: Seq[FlussPredicate]): Option[FlussPredicate] = predicates match {
    case Seq() => None
    case Seq(single) => Some(single)
    case many => Some(PredicateBuilder.and(many.asJava))
  }

}

/** A partition filter compares physical names. A data filter compares the stored values directly. */
final private[spark] class SparkPredicateConverter(
    rowType: RowType,
    partitionFormat: Option[LogFormat] = None) {
  private val builder = new PredicateBuilder(rowType)

  def convert(predicate: Predicate): Option[FlussPredicate] =
    try {
      Some(toFluss(predicate))
    } catch {
      case _: UnsupportedExpression => None
    }

  private def toFluss(predicate: Predicate): FlussPredicate = predicate match {

    case and: And =>
      PredicateBuilder.and(toFluss(and.left()), toFluss(and.right()))

    case or: Or =>
      PredicateBuilder.or(toFluss(or.left()), toFluss(or.right()))

    case not: Not => negate(not.child())

    case _: AlwaysTrue | _: AlwaysFalse => throw new UnsupportedExpression

    case p =>
      p.name() match {
        case "=" | "<=>" | ">" | ">=" | "<" | "<=" =>
          val idx = fieldIndex(p)
          val literal = literalAt(p, 1, idx)
          compare(idx, p.name(), literal)
        case "IS_NULL" => builder.isNull(fieldIndex(p))
        case "IS_NOT_NULL" => builder.isNotNull(fieldIndex(p))
        case "IN" => inPredicate(p)
        case "STARTS_WITH" => stringMatch(p, builder.startsWith)
        case "ENDS_WITH" => stringMatch(p, builder.endsWith)
        case "CONTAINS" => stringMatch(p, builder.contains)
        case _ => throw new UnsupportedExpression
      }
  }

  // PredicateBuilder has no generic negate; invert only the shapes we can by hand.
  private def negate(child: Predicate): FlussPredicate = child.name() match {
    case "IS_NULL" => builder.isNotNull(fieldIndex(child))
    case "IS_NOT_NULL" => builder.isNull(fieldIndex(child))
    case "=" if canInvertBooleanEq(child) =>
      val idx = fieldIndex(child)
      val bool = literalValue(child, 1).asInstanceOf[JBoolean]
      builder.equal(idx, JBoolean.valueOf(!bool))
    case _ => throw new UnsupportedExpression
  }

  def compare(idx: Int, operator: String, literal: Object): FlussPredicate = {
    val range = comparisonRange(rowType.getTypeAt(idx), literal)
    val (lower, upper) = range.getOrElse((literal, literal))
    operator match {
      case "<=>" if literal == null => builder.isNull(idx)
      case "=" | "<=>" if range.isDefined => builder.between(idx, lower, upper)
      case "=" | "<=>" => builder.equal(idx, literal)
      case ">" => builder.greaterThan(idx, upper)
      case ">=" => builder.greaterOrEqual(idx, lower)
      case "<" => builder.lessThan(idx, lower)
      case "<=" => builder.lessOrEqual(idx, upper)
      case _ => throw new UnsupportedExpression
    }
  }

  // Spark compares both signs of zero as equal and timestamps at microsecond precision.
  private def comparisonRange(tpe: DataType, value: Object): Option[(Object, Object)] =
    value match {
      case n: JFloat if n == 0.0f => Some((Float.box(-0.0f), Float.box(0.0f)))
      case n: JDouble if n == 0.0d => Some((Double.box(-0.0d), Double.box(0.0d)))
      case ts: TimestampNtz if DataTypeChecks.getPrecision(tpe) > 6 =>
        Some((ts, TimestampNtz.fromMillis(ts.getMillisecond, ts.getNanoOfMillisecond + 999)))
      case ts: TimestampLtz if DataTypeChecks.getPrecision(tpe) > 6 =>
        Some(
          (ts, TimestampLtz.fromEpochMillis(ts.getEpochMillisecond, ts.getNanoOfMillisecond + 999)))
      case _: TimestampNtz | _: TimestampLtz if DataTypeChecks.getPrecision(tpe) <= 3 =>
        partitionFormat.map(format => SparkTimestampPartition.bounds(tpe, format, value))
      case _ => None
    }

  private def inPredicate(predicate: Predicate): FlussPredicate = {
    val idx = fieldIndex(predicate)
    val fieldType = rowType.getTypeAt(idx)
    val literals = predicate.children().iterator.drop(1)
    if (!literals.hasNext) throw new UnsupportedExpression

    // Keep ordinary literals in one IN. A flat OR avoids deep predicate trees for long lists.
    val exact = new java.util.ArrayList[Object]()
    val terms = new java.util.ArrayList[FlussPredicate]()
    literals.foreach {
      expr =>
        val value = literalFrom(fieldType, expr, "IN")
        comparisonRange(fieldType, value) match {
          case Some((lower, upper)) => terms.add(builder.between(idx, lower, upper))
          case None => exact.add(value)
        }
    }
    if (!exact.isEmpty) terms.add(builder.in(idx, exact))
    if (terms.size() == 1) terms.get(0) else new CompoundPredicate(FlussOr.INSTANCE, terms)
  }

  private def stringMatch(
      predicate: Predicate,
      op: (Int, Object) => FlussPredicate): FlussPredicate = {
    val idx = fieldIndex(predicate)
    requireStringType(rowType.getTypeAt(idx))
    op(idx, literalAt(predicate, 1, idx))
  }

  private def fieldIndex(predicate: Predicate): Int = {
    val idx = builder.indexOf(fieldName(predicate))
    if (idx < 0) throw new UnsupportedExpression
    idx
  }

  private def fieldName(predicate: Predicate): String = predicate.children() match {
    case Array(ref: NamedReference, _*) if ref.fieldNames().length == 1 => ref.fieldNames()(0)
    case _ => throw new UnsupportedExpression
  }

  private def literalValue(predicate: Predicate, childIdx: Int): Any =
    predicate.children()(childIdx) match {
      case lit: Literal[_] => lit.value()
      case _ => throw new UnsupportedExpression
    }

  private def literalAt(predicate: Predicate, childIdx: Int, fieldIdx: Int): Object =
    literalFrom(rowType.getTypeAt(fieldIdx), predicate.children()(childIdx), predicate.name())

  private def literalFrom(fieldType: DataType, expr: Expression, operator: String): Object =
    expr match {
      case lit: Literal[_] if !SparkTypeChecks.hasUnsupportedCollation(lit.dataType()) =>
        val value = toFlussLiteral(fieldType, lit.value())
        if (value != null && fieldType.is(DataTypeFamily.TIMESTAMP)) {
          partitionFormat.foreach {
            format =>
              val micros = SparkTimestampPartition.micros(value)
              val equality = operator == "=" || operator == "<=>" || operator == "IN"
              if (
                !SparkTimestampPartition.canPrune(fieldType, micros, equality) ||
                SparkTimestampPartition.storedMicros(fieldType, format, micros) != micros
              ) {
                throw new UnsupportedExpression
              }
          }
        }
        value
      case _ => throw new UnsupportedExpression
    }

  // Only boolean `col = literal` is invertible: "NOT (col = true)" rewrites to "col = false".
  private def canInvertBooleanEq(predicate: Predicate): Boolean = {
    try {
      val idx = builder.indexOf(fieldName(predicate))
      idx >= 0 &&
      rowType.getTypeAt(idx).getTypeRoot == DataTypeRoot.BOOLEAN &&
      literalValue(predicate, 1).isInstanceOf[JBoolean]
    } catch {
      case _: UnsupportedExpression => false
    }
  }

  private def requireStringType(tpe: DataType): Unit = tpe.getTypeRoot match {
    case DataTypeRoot.STRING | DataTypeRoot.CHAR =>
    case _ => throw new UnsupportedExpression
  }

  // Catalyst internal form: UTF8String (strings), Int (date days), Long (timestamp micros),
  // Spark Decimal, boxed primitives for numerics.
  private def toFlussLiteral(tpe: DataType, value: Any): Object =
    if (value == null) null
    else
      tpe.getTypeRoot match {
        case DataTypeRoot.BOOLEAN =>
          value match {
            case b: JBoolean => b
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.TINYINT =>
          value match {
            case n: Number => JByte.valueOf(n.byteValue())
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.SMALLINT =>
          value match {
            case n: Number => JShort.valueOf(n.shortValue())
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.INTEGER =>
          value match {
            case n: Number => Integer.valueOf(n.intValue())
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.BIGINT =>
          value match {
            case n: Number => JLong.valueOf(n.longValue())
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.FLOAT =>
          value match {
            case n: Number => JFloat.valueOf(n.floatValue())
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.DOUBLE =>
          value match {
            case n: Number => JDouble.valueOf(n.doubleValue())
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.STRING | DataTypeRoot.CHAR =>
          value match {
            case s: UTF8String => BinaryString.fromString(s.toString)
            case s: String => BinaryString.fromString(s)
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.BINARY | DataTypeRoot.BYTES =>
          value match {
            case b: Array[Byte] => b
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.DECIMAL =>
          val dt = tpe.asInstanceOf[DecimalType]
          value match {
            case d: SparkDecimal =>
              Decimal.fromBigDecimal(d.toJavaBigDecimal, dt.getPrecision, dt.getScale)
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.DATE =>
          value match {
            case d: Integer => d
            case _ => throw new UnsupportedExpression
          }

        case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE |
            DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
          value match {
            case l: JLong =>
              val micros = l.longValue()
              if (tpe.is(DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE)) TimestampNtz.fromMicros(micros)
              else TimestampLtz.fromEpochMicros(micros)
            case _ => throw new UnsupportedExpression
          }

        case _ => throw new UnsupportedExpression
      }
}
