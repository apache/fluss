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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.Schema.Column;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableChange.ColumnChange;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.ReassignFieldId;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/** Applies an ordered list of changes to a private copy of the schema. */
public final class SchemaUpdate {
    private static final List<DataTypeRoot> INTEGER_TYPES =
            Arrays.asList(
                    DataTypeRoot.TINYINT,
                    DataTypeRoot.SMALLINT,
                    DataTypeRoot.INTEGER,
                    DataTypeRoot.BIGINT);

    private final Schema initialSchema;
    private final List<Column> columns;
    private final AtomicInteger highestFieldId;
    private final Set<String> protectedColumns = new HashSet<>();
    private final boolean kafkaEnabled;

    private SchemaUpdate(Schema schema, boolean kafkaEnabled) {
        initialSchema = schema;
        this.kafkaEnabled = kafkaEnabled;
        columns = new ArrayList<>(schema.getColumns());
        highestFieldId = new AtomicInteger(schema.getHighestFieldId());
        protectedColumns.addAll(schema.getPrimaryKeyColumnNames());
        protectedColumns.addAll(schema.getAutoIncrementColumnNames());
        schema.getIndexes().forEach(index -> protectedColumns.addAll(index.getColumnNames()));
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            protectedColumns.addAll(group.getSequenceColumnNames());
            protectedColumns.addAll(group.getProtectedColumnNames());
        }
    }

    /** Returns whether this change can be represented by the existing append-only DDL. */
    static boolean isTopLevelAppend(TableChange change) {
        if (!(change instanceof TableChange.AddColumn)) {
            return false;
        }
        TableChange.AddColumn add = (TableChange.AddColumn) change;
        return add.getParentPath().isEmpty()
                && add.getPosition() == TableChange.ColumnPosition.last();
    }

    /** Applies changes using the dependencies recorded in the schema. */
    public static Schema applySchemaChanges(Schema schema, List<TableChange> changes) {
        return new SchemaUpdate(schema, false).apply(changes);
    }

    /** Includes the dependencies stored in table properties and the distribution. */
    static Schema applySchemaChanges(TableInfo table, List<TableChange> changes) {
        if (table.getTableConfig().getMergeEngineType().isPresent()
                && !changes.stream().allMatch(SchemaUpdate::isTopLevelAppend)) {
            throw new InvalidAlterTableException(
                    "Tables with a non-default merge engine only support top-level ADD COLUMN LAST.");
        }
        SchemaUpdate update =
                new SchemaUpdate(
                        table.getSchema(),
                        table.getProperties().get(ConfigOptions.TABLE_KAFKA_ENABLED));
        update.protectedColumns.addAll(table.getBucketKeys());
        update.protectedColumns.addAll(table.getPartitionKeys());
        table.getTableConfig().getKvTTLTimeColumn().ifPresent(update.protectedColumns::add);
        // Resolve statistics before a rename can bind the same name to a different field.
        String stats = table.getProperties().getString(ConfigOptions.TABLE_STATISTICS_COLUMNS, "");
        if ("*".equals(stats.trim())) {
            for (Column column : update.columns) {
                if (DataTypeChecks.isSupportedStatisticsType(column.getDataType())) {
                    update.protectedColumns.add(column.getName());
                }
            }
        } else {
            update.protectedColumns.addAll(
                    table.getTableConfig().getStatisticsColumns().getColumns());
        }
        return update.apply(changes);
    }

    private Schema apply(List<TableChange> changes) {
        validateChangeCombination(changes);
        for (TableChange change : changes) {
            if (!(change instanceof ColumnChange)) {
                throw new InvalidAlterTableException("Unsupported schema change: " + change);
            }
            apply(columns, (ColumnChange) change, 0);
        }
        return initialSchema.copyWithColumns(columns, highestFieldId.get());
    }

    private static void validateChangeCombination(List<TableChange> changes) {
        if (changes.size() < 2) {
            return;
        }
        long additions = changes.stream().filter(TableChange.AddColumn.class::isInstance).count();
        if (additions > 0 && additions != changes.size()) {
            throw new InvalidAlterTableException(
                    "ADD COLUMN cannot be combined with other types of schema changes.");
        }
        if (changes.stream().anyMatch(TableChange.DropColumn.class::isInstance)
                && changes.stream().anyMatch(TableChange.RenameColumn.class::isInstance)) {
            throw new InvalidAlterTableException(
                    "DROP COLUMN and RENAME COLUMN cannot be combined in one ALTER TABLE.");
        }
    }

    private void checkNotProtected(String name) {
        if (protectedColumns.contains(name)
                || (kafkaEnabled && KafkaTableSchema.isReservedName(name))) {
            throw new InvalidAlterTableException("Cannot alter protected column '" + name + "'.");
        }
    }

    private void apply(List<Column> siblings, ColumnChange change, int depth) {
        List<String> parentPath = change.getParentPath();
        boolean atLeaf = depth == parentPath.size();
        if (atLeaf && change instanceof TableChange.AddColumn) {
            add(siblings, (TableChange.AddColumn) change);
            return;
        }
        String name = atLeaf ? change.getName() : parentPath.get(depth);
        if (depth == 0) {
            checkNotProtected(name);
        }
        int index = indexOf(siblings, name);
        Column column = siblings.get(index);
        if (column.getAggFunction().isPresent()) {
            throw new InvalidAlterTableException("Cannot alter aggregation column '" + name + "'.");
        }
        if (!atLeaf) {
            siblings.set(index, applyNestedChange(column, change, depth));
        } else if (change instanceof TableChange.DropColumn) {
            if (!column.getDataType().isNullable() || siblings.size() == 1) {
                throw new InvalidAlterTableException(
                        "Cannot drop a non-nullable or last remaining field: " + name);
            }
            siblings.remove(index);
        } else if (change instanceof TableChange.RenameColumn) {
            String newName = ((TableChange.RenameColumn) change).getNewColumnName();
            if (depth == 0) {
                // An absent Kafka system column must not acquire a business field's ID.
                checkNotProtected(newName);
            }
            if (!name.equals(newName)) {
                checkAvailable(siblings, newName);
                siblings.set(index, replace(column, newName, column.getDataType()));
            }
        } else {
            TableChange.ModifyColumn modify = (TableChange.ModifyColumn) change;
            if (modify.getComment() != null
                    && !modify.getComment().equals(column.getComment().orElse(null))) {
                throw new InvalidAlterTableException(
                        "Cannot change the comment of '" + name + "'.");
            }
            DataType from = column.getDataType();
            DataType to = modify.getDataType();
            boolean changesPosition = modify.getNewPosition() != null;
            // Equal ROW types may carry different field IDs. Keep the original IDs on a no-op.
            if (!changesPosition && from.equals(to)) {
                return;
            }
            if (changesPosition || !canWiden(from, to)) {
                throw new InvalidAlterTableException(
                        "Unsupported change to '"
                                + name
                                + "' from "
                                + from
                                + " to "
                                + to
                                + ". Only type widening is supported.");
            }
            siblings.set(index, replace(column, name, to));
        }
    }

    private Column applyNestedChange(Column column, ColumnChange change, int depth) {
        if (!(column.getDataType() instanceof RowType)) {
            throw new InvalidAlterTableException(
                    "Expected a ROW at '"
                            + column.getName()
                            + "' in parent path "
                            + change.getParentPath());
        }
        RowType row = (RowType) column.getDataType();
        List<Column> children = new ArrayList<>();
        for (DataField field : row.getFields()) {
            children.add(
                    new Column(
                            field.getName(),
                            field.getType(),
                            field.getDescription().orElse(null),
                            field.getFieldId()));
        }
        apply(children, change, depth + 1);
        List<DataField> fields = new ArrayList<>();
        for (Column child : children) {
            fields.add(
                    new DataField(
                            child.getName(),
                            child.getDataType(),
                            child.getComment().orElse(null),
                            child.getColumnId()));
        }
        return replace(column, column.getName(), new RowType(row.isNullable(), fields));
    }

    private void add(List<Column> siblings, TableChange.AddColumn add) {
        checkAvailable(siblings, add.getName());
        if (!add.getDataType().isNullable()) {
            throw new IllegalArgumentException("Column " + add.getName() + " must be nullable.");
        }
        int index = siblings.size();
        if (add.getPosition() instanceof TableChange.After) {
            index = indexOf(siblings, ((TableChange.After) add.getPosition()).columnName()) + 1;
        } else if (add.getPosition() != TableChange.ColumnPosition.last()) {
            throw new InvalidAlterTableException("Only ADD LAST and ADD AFTER are supported.");
        }
        int id = highestFieldId.incrementAndGet();
        DataType type = ReassignFieldId.reassign(add.getDataType(), highestFieldId);
        if (highestFieldId.get() < 0) {
            throw new InvalidAlterTableException("Schema field ID limit exceeded.");
        }
        siblings.add(
                index,
                new Column(
                        add.getName(),
                        type,
                        add.getComment(),
                        id,
                        add.getAggFunction().orElse(null)));
    }

    private static Column replace(Column column, String name, DataType type) {
        return new Column(
                name,
                type,
                column.getComment().orElse(null),
                column.getColumnId(),
                column.getAggFunction().orElse(null));
    }

    private static void checkAvailable(List<Column> siblings, String name) {
        if (StringUtils.isNullOrWhitespaceOnly(name)) {
            throw new InvalidAlterTableException("Column name must not be blank.");
        }
        if (siblings.stream().anyMatch(field -> field.getName().equals(name))) {
            throw new InvalidAlterTableException("Column " + name + " already exists.");
        }
    }

    private static int indexOf(List<Column> siblings, String name) {
        for (int i = 0; i < siblings.size(); i++) {
            if (siblings.get(i).getName().equals(name)) {
                return i;
            }
        }
        throw new InvalidAlterTableException("Column '" + name + "' does not exist.");
    }

    private static boolean canWiden(DataType from, DataType to) {
        if (from.isNullable() != to.isNullable()) {
            return false;
        }
        int rank = INTEGER_TYPES.indexOf(from.getTypeRoot());
        if (rank >= 0) {
            return INTEGER_TYPES.indexOf(to.getTypeRoot()) > rank;
        }
        if (from instanceof DecimalType && to instanceof DecimalType) {
            DecimalType source = (DecimalType) from;
            DecimalType target = (DecimalType) to;
            return source.getScale() == target.getScale()
                    && source.getPrecision() < target.getPrecision();
        }
        return from.getTypeRoot() == DataTypeRoot.FLOAT && to.getTypeRoot() == DataTypeRoot.DOUBLE;
    }
}
