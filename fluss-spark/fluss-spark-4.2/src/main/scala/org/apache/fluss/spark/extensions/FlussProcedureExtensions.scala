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

package org.apache.fluss.spark.extensions

import org.apache.fluss.spark.catalog.SupportsProcedures
import org.apache.fluss.spark.catalyst.plans.logical.{FlussCallStatement, FlussNamedArgument, FlussPositionalArgument}

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedLeafNode, UnresolvedProcedure}
import org.apache.spark.sql.catalyst.expressions.NamedArgumentExpression
import org.apache.spark.sql.catalyst.parser.FlussSparkSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{Call, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.CatalogNotFoundException

object FlussProcedureExtensions {
  def inject(extensions: SparkSessionExtensions): Unit = {
    extensions.injectParser { case (spark, parser) => new FlussSparkSqlParser(parser, spark) }
    extensions.injectResolutionRule(spark => ResolveProcedureCalls(spark))
  }
}

private[fluss] case class ResolveProcedureCalls(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperators {
    case call @ Call(PendingProcedureName(parts), args, _) =>
      if (isFlussProcedure(parts)) {
        val arguments = args.map {
          case NamedArgumentExpression(key, value) => FlussNamedArgument(key, value)
          case expr => FlussPositionalArgument(expr)
        }
        FlussCallStatement(parts, arguments)
      } else {
        call.copy(procedure = UnresolvedProcedure(parts))
      }
  }

  private def isFlussProcedure(parts: Seq[String]): Boolean = {
    if (parts.length != 2 && parts.length != 3) {
      false
    } else {
      try {
        spark.sessionState.catalogManager.catalog(parts.head).isInstanceOf[SupportsProcedures]
      } catch {
        case _: CatalogNotFoundException => false
      }
    }
  }
}

case class PendingProcedureName(parts: Seq[String]) extends UnresolvedLeafNode
