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

package org.apache.fluss.flink.source;

import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.flink.adapter.VariantAdapter;

import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.TypeLiteralExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Replaces top-level Variant accesses with source fields, preserving engine-side casts. */
final class VariantProjectionPushDown {
    private final RowType inputType;
    private final Predicate<CallExpression> memberAccess;
    private final Map<ScanProjection, FieldReferenceExpression> fields = new LinkedHashMap<>();
    private boolean hasVariantField;

    private VariantProjectionPushDown(RowType inputType, Predicate<CallExpression> memberAccess) {
        this.inputType = inputType;
        this.memberAccess = memberAccess;
    }

    @Nullable
    static Result apply(
            List<ResolvedExpression> expressions,
            RowType inputType,
            Predicate<CallExpression> memberAccess) {
        VariantProjectionPushDown rewriter = new VariantProjectionPushDown(inputType, memberAccess);
        List<ResolvedExpression> rewritten = new ArrayList<>();
        for (ResolvedExpression expression : expressions) {
            ResolvedExpression replacement = rewriter.rewrite(expression, true);
            if (replacement == null) {
                // An unknown expression with children cannot safely retain old field indexes.
                return null;
            }
            rewritten.add(replacement);
        }
        if (!rewriter.hasVariantField) {
            return null;
        }
        List<RowType.RowField> outputFields = new ArrayList<>();
        for (FieldReferenceExpression field : rewriter.fields.values()) {
            outputFields.add(
                    new RowType.RowField(
                            field.getName(), field.getOutputDataType().getLogicalType()));
        }
        return new Result(
                rewritten,
                rewriter.fields.keySet().toArray(new ScanProjection[0]),
                new RowType(outputFields));
    }

    @Nullable
    private ResolvedExpression rewrite(ResolvedExpression expression, boolean allowMemberAccess) {
        if (expression instanceof FieldReferenceExpression) {
            FieldReferenceExpression field = (FieldReferenceExpression) expression;
            if (field.getInputIndex() != 0
                    || field.getFieldIndex() < 0
                    || field.getFieldIndex() >= inputType.getFieldCount()
                    || !field.getName().equals(inputType.getFieldNames().get(field.getFieldIndex()))
                    || !field.getOutputDataType()
                            .getLogicalType()
                            .equals(inputType.getTypeAt(field.getFieldIndex()))) {
                return null;
            }
            return reference(ScanProjection.column(field.getName()), field);
        }
        if (expression instanceof CallExpression) {
            CallExpression call = (CallExpression) expression;
            if (memberAccess.test(call)) {
                ScanProjection selection = allowMemberAccess ? memberSelection(call) : null;
                if (selection != null) {
                    hasVariantField = true;
                    return reference(selection, call);
                }
                // Keep nested/dynamic accesses intact, including their complete input column.
                allowMemberAccess = false;
            }
            List<ResolvedExpression> children = new ArrayList<>();
            for (ResolvedExpression child : call.getResolvedChildren()) {
                ResolvedExpression replacement = rewrite(child, allowMemberAccess);
                if (replacement == null) {
                    return null;
                }
                children.add(replacement);
            }
            return call.replaceArgs(children, call.getOutputDataType());
        }
        return expression instanceof ValueLiteralExpression
                        || expression instanceof TypeLiteralExpression
                ? expression
                : null;
    }

    @Nullable
    private ScanProjection memberSelection(CallExpression call) {
        List<ResolvedExpression> children = call.getResolvedChildren();
        if (children.size() != 2
                || !(children.get(0) instanceof FieldReferenceExpression)
                || !(children.get(1) instanceof ValueLiteralExpression)
                || !VariantAdapter.isVariant(call.getOutputDataType().getLogicalType())) {
            return null;
        }
        FieldReferenceExpression column = (FieldReferenceExpression) children.get(0);
        if (column.getInputIndex() != 0
                || column.getFieldIndex() < 0
                || column.getFieldIndex() >= inputType.getFieldCount()
                || !column.getName().equals(inputType.getFieldNames().get(column.getFieldIndex()))
                || !VariantAdapter.isVariant(inputType.getTypeAt(column.getFieldIndex()))) {
            return null;
        }
        String key =
                ((ValueLiteralExpression) children.get(1)).getValueAs(String.class).orElse(null);
        if (key == null) {
            return null;
        }
        try {
            return ScanProjection.variantField(column.getName(), key);
        } catch (IllegalArgumentException unsupportedPath) {
            return null;
        }
    }

    private FieldReferenceExpression reference(
            ScanProjection selection, ResolvedExpression original) {
        return fields.computeIfAbsent(
                selection,
                ignored ->
                        new FieldReferenceExpression(
                                "_fluss_projection_" + fields.size(),
                                original.getOutputDataType(),
                                0,
                                fields.size()));
    }

    static final class Result {
        final List<ResolvedExpression> expressions;
        final ScanProjection[] projections;
        final RowType outputType;

        private Result(
                List<ResolvedExpression> expressions,
                ScanProjection[] projections,
                RowType outputType) {
            this.expressions = expressions;
            this.projections = projections;
            this.outputType = outputType;
        }
    }
}
