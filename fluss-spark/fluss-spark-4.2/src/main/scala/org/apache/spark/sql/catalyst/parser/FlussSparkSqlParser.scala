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

package org.apache.spark.sql.catalyst.parser

import org.apache.fluss.spark.extensions.PendingProcedureName

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{BindParameters, NameParameterizedQuery, PlanWithUnresolvedIdentifier, UnresolvedProcedure}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.{Call, CompoundBody, CompoundPlanStatement, ExceptionHandler, IfElseStatement, LogicalPlan, SearchedCaseStatement, SimpleCaseStatement, SingleStatement, SupervisingCommand}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin => SparkCurrentOrigin}
import org.apache.spark.sql.types.{DataType, StructType}

/** Preserves Spark parsing and parameter context while routing Fluss procedure calls. */
class FlussSparkSqlParser(delegate: ParserInterface, spark: SparkSession) extends ParserInterface {

  override def parsePlan(sqlText: String): LogicalPlan = routeCall(delegate.parsePlan(sqlText))

  override def parsePlanWithParameters(
      sqlText: String,
      parameterContext: ParameterContext): LogicalPlan = {
    val parsed = delegate.parsePlanWithParameters(sqlText, parameterContext)
    (parsed, parameterContext) match {
      // SparkSession passes a legacy named parameter map to the analyzer for ordinary statements,
      // but discards it for a CompoundBody. Bind these markers while the script still has the map.
      case (body: CompoundBody, NamedParameterContext(params))
          if params.nonEmpty && spark.sessionState.conf.legacyParameterSubstitutionConstantsOnly =>
        routeCall(body, params)
      case _ => routeCall(parsed)
    }
  }

  override def parseQuery(sqlText: String): LogicalPlan = delegate.parseQuery(sqlText)

  override def parseExpression(sqlText: String): Expression = delegate.parseExpression(sqlText)

  override def parseTableIdentifier(sqlText: String): TableIdentifier =
    delegate.parseTableIdentifier(sqlText)

  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier =
    delegate.parseFunctionIdentifier(sqlText)

  override def parseMultipartIdentifier(sqlText: String): Seq[String] =
    delegate.parseMultipartIdentifier(sqlText)

  override def parseTableSchema(sqlText: String): StructType = delegate.parseTableSchema(sqlText)

  override def parseRoutineParam(sqlText: String): StructType = delegate.parseRoutineParam(sqlText)

  override def parseDataType(sqlText: String): DataType = delegate.parseDataType(sqlText)

  private def routeCall(
      plan: LogicalPlan,
      scriptParams: Map[String, Expression] = Map.empty): LogicalPlan = {
    def route(node: LogicalPlan): LogicalPlan = SparkCurrentOrigin.withOrigin(node.origin) {
      node match {
        case call: Call =>
          // Spark resolves IDENTIFIER expressions during analysis. Use the same name placeholder
          // for both forms so the resolution rule can choose the catalog after binding.
          val procedure = call.procedure match {
            case UnresolvedProcedure(parts) => PendingProcedureName(parts)
            case identifier: PlanWithUnresolvedIdentifier =>
              identifier.copy(planBuilder = (parts, _) => PendingProcedureName(parts))
            case other => other
          }
          val pending = call.copy(procedure = procedure)
          if (scriptParams.isEmpty) pending
          else BindParameters(NameParameterizedQuery(pending, scriptParams))
        case command: SupervisingCommand => command.withTransformedSupervisedPlan(route)
        case statement: SingleStatement => statement.copy(parsedPlan = route(statement.parsedPlan))
        case body: CompoundBody => routeBody(body)
        // Spark 4.2's withNewChildren does not preserve ELSE in these scripting nodes.
        case stmt: IfElseStatement =>
          stmt.copy(
            conditionalBodies = stmt.conditionalBodies.map(routeBody),
            elseBody = stmt.elseBody.map(routeBody))
        case stmt: SearchedCaseStatement =>
          stmt.copy(
            conditionalBodies = stmt.conditionalBodies.map(routeBody),
            elseBody = stmt.elseBody.map(routeBody))
        case stmt: SimpleCaseStatement =>
          stmt.copy(
            conditionalBodies = stmt.conditionalBodies.map(routeBody),
            elseBody = stmt.elseBody.map(routeBody))
        case stmt: CompoundPlanStatement => stmt.mapChildren(route)
        case other => other
      }
    }

    // Handlers and declared conditions are omitted by CompoundBody.withNewChildren in Spark 4.2.
    def routeBody(body: CompoundBody): CompoundBody = SparkCurrentOrigin.withOrigin(body.origin) {
      body.copy(
        collection = body.collection.map(stmt => route(stmt).asInstanceOf[CompoundPlanStatement]),
        handlers = body.handlers.map(handler => route(handler).asInstanceOf[ExceptionHandler])
      )
    }

    route(plan)
  }
}
