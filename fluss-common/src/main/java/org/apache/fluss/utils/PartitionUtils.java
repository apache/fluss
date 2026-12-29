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

package org.apache.fluss.utils;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.metadata.TablePath.detectInvalidName;
import static org.apache.fluss.metadata.TablePath.validatePrefix;

/** Utils for partition. */
public class PartitionUtils {

    public static final String HISTORICAL_PARTITION_VALUE = "__historical__";

    public static final List<DataTypeRoot> PARTITION_KEY_SUPPORTED_TYPES =
            Arrays.asList(
                    DataTypeRoot.CHAR,
                    DataTypeRoot.STRING,
                    DataTypeRoot.BOOLEAN,
                    DataTypeRoot.BINARY,
                    DataTypeRoot.BYTES,
                    DataTypeRoot.TINYINT,
                    DataTypeRoot.SMALLINT,
                    DataTypeRoot.INTEGER,
                    DataTypeRoot.DATE,
                    DataTypeRoot.TIME_WITHOUT_TIME_ZONE,
                    DataTypeRoot.BIGINT,
                    DataTypeRoot.FLOAT,
                    DataTypeRoot.DOUBLE,
                    DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
                    DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);

    private static final String YEAR_FORMAT = "yyyy";
    private static final String QUARTER_FORMAT = "yyyyQ";
    private static final String MONTH_FORMAT = "yyyyMM";
    private static final String DAY_FORMAT = "yyyyMMdd";
    private static final String HOUR_FORMAT = "yyyyMMddHH";

    public static void validatePartitionSpec(
            TablePath tablePath,
            List<String> partitionKeys,
            PartitionSpec partitionSpec,
            boolean isCreate) {
        Map<String, String> partitionSpecMap = partitionSpec.getSpecMap();
        if (partitionKeys.size() != partitionSpecMap.size()) {
            throw new InvalidPartitionException(
                    String.format(
                            "PartitionSpec size is not equal to partition keys size for partitioned table %s.",
                            tablePath));
        }

        List<String> reOrderedPartitionValues = new ArrayList<>(partitionKeys.size());
        for (String partitionKey : partitionKeys) {
            if (!partitionSpecMap.containsKey(partitionKey)) {
                throw new InvalidPartitionException(
                        String.format(
                                "PartitionSpec %s does not contain partition key '%s' for partitioned table %s.",
                                partitionSpec, partitionKey, tablePath));
            } else {
                reOrderedPartitionValues.add(partitionSpecMap.get(partitionKey));
            }
        }

        validatePartitionValues(reOrderedPartitionValues, isCreate);
    }

    /** Validates the encoding and type of each value before registering a new partition. */
    public static void validatePartitionValueTypes(
            TableInfo tableInfo, ResolvedPartitionSpec partition) {
        for (int i = 0; i < partition.getPartitionKeys().size(); i++) {
            String key = partition.getPartitionKeys().get(i);
            String value = partition.getPartitionValues().get(i);
            DataType type = tableInfo.getRowType().getField(key).getType();
            DataTypeRoot root = type.getTypeRoot();
            if (!isValidPartitionValue(value, root, requiresCanonicalFormat(root))) {
                throw new InvalidPartitionException(
                        String.format(
                                "Invalid partition value '%s' for key '%s' of type %s in table '%s'.",
                                value, key, type, tableInfo.getTablePath()));
            }
        }
    }

    /**
     * Returns whether the given auto-partition value can be written by row routing for {@code type}
     * with the exact same spelling. The value is checked against the partition-name format, parsed
     * as the type's internal representation, and converted back using the same conversion as row
     * routing; the converted string must equal {@code value}.
     *
     * <p>Only the type root is inspected. Declared CHAR/BINARY width and timestamp precision are
     * not considered. Malformed or unparseable values return {@code false}.
     */
    public static boolean isAutoPartitionValueCompatible(String value, DataTypeRoot type) {
        return isValidPartitionValue(value, type, true);
    }

    private static boolean isValidPartitionValue(
            String value, DataTypeRoot type, boolean requireCanonicalFormat) {
        if (!PartitionNameConverters.hasValidFormat(value, type)) {
            return false;
        }
        try {
            Object parsed = parseValueOfType(value, type);
            return !requireCanonicalFormat || value.equals(convertValueOfType(parsed, type));
        } catch (IllegalArgumentException | DateTimeException e) {
            return false;
        }
    }

    private static boolean requiresCanonicalFormat(DataTypeRoot type) {
        switch (type) {
            case FLOAT:
            case DOUBLE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return false;
            default:
                return true;
        }
    }

    @VisibleForTesting
    static void validatePartitionValues(List<String> partitionValues, boolean isCreate) {
        for (String value : partitionValues) {
            String invalidReason = getInvalidPartitionValueReason(value, isCreate);
            if (invalidReason != null) {
                throw new InvalidPartitionException(
                        "The partition value " + value + " is invalid: " + invalidReason);
            }
        }
    }

    private static String getInvalidPartitionValueReason(String value, boolean isCreate) {
        String invalidNameError = detectInvalidName(value);
        return invalidNameError != null
                ? invalidNameError
                : isCreate ? validatePrefix(value) : null;
    }

    /**
     * Validates that the partition time value in the given {@link PartitionSpec} matches the
     * configured time format. When auto-partition is enabled, this also validates that the
     * partition is not out-of-date. Throws {@link InvalidPartitionException} if either validation
     * fails.
     */
    public static void validateAutoPartitionTime(
            PartitionSpec partitionSpec,
            List<String> partitionKeys,
            AutoPartitionStrategy autoPartitionStrategy) {
        if (!autoPartitionStrategy.isAutoPartitionEnabled()
                && autoPartitionStrategy.timeFormat() == null) {
            return;
        }
        String autoPartitionKey =
                autoPartitionStrategy.key() != null
                        ? autoPartitionStrategy.key()
                        : partitionKeys.get(0);
        String partitionTime = partitionSpec.getSpecMap().get(autoPartitionKey);
        AutoPartitionTimeUnit timeUnit = autoPartitionStrategy.timeUnit();
        if (partitionTime == null
                || !isValidPartitionTime(partitionTime, timeUnit, autoPartitionStrategy)) {
            throw new InvalidPartitionException(
                    String.format(
                            "Partition value '%s' does not match the expected format '%s' "
                                    + "for auto-partition time unit '%s'.",
                            partitionTime,
                            getPartitionTimeFormat(timeUnit, autoPartitionStrategy),
                            timeUnit));
        }
        if (!autoPartitionStrategy.isAutoPartitionEnabled()) {
            return;
        }
        ZonedDateTime currentZonedDateTime =
                ZonedDateTime.ofInstant(Instant.now(), autoPartitionStrategy.timeZone().toZoneId());
        // Get the earliest partition time that needs to be retained.
        String lastRetainPartitionTime =
                generateAutoPartitionTime(
                        currentZonedDateTime,
                        -autoPartitionStrategy.numToRetain(),
                        timeUnit,
                        autoPartitionStrategy);
        if (lastRetainPartitionTime.compareTo(partitionTime) > 0) {
            throw new InvalidPartitionException(
                    String.format(
                            "Partition value '%s' is out-of-date. The earliest retained "
                                    + "partition is '%s'.",
                            partitionTime, lastRetainPartitionTime));
        }
    }

    /**
     * Returns whether a valid auto-partition value is earlier than the partition containing {@code
     * now}.
     */
    public static boolean isPastAutoPartition(
            String partitionTime, AutoPartitionStrategy autoPartitionStrategy, Instant now) {
        AutoPartitionTimeUnit timeUnit = autoPartitionStrategy.timeUnit();
        if (!isValidPartitionTime(partitionTime, timeUnit, autoPartitionStrategy)) {
            return false;
        }
        ZonedDateTime current =
                ZonedDateTime.ofInstant(now, autoPartitionStrategy.timeZone().toZoneId());
        String currentPartitionTime =
                generateAutoPartitionTime(current, 0, timeUnit, autoPartitionStrategy);
        return partitionTime.compareTo(currentPartitionTime) < 0;
    }

    /**
     * Generate {@link ResolvedPartitionSpec} for auto partition in server. When we auto creating a
     * partition, we need to first generate a {@link ResolvedPartitionSpec}.
     *
     * <p>The value is the formatted time with the specified time unit.
     *
     * @param partitionKeys the partition keys
     * @param current the current time
     * @param offset the offset
     * @param timeUnit the time unit
     * @return the resolved partition spec
     */
    public static ResolvedPartitionSpec generateAutoPartition(
            List<String> partitionKeys,
            ZonedDateTime current,
            int offset,
            AutoPartitionTimeUnit timeUnit) {
        return generateAutoPartition(
                partitionKeys,
                current,
                offset,
                timeUnit,
                AutoPartitionStrategy.from(new Configuration()));
    }

    public static ResolvedPartitionSpec generateAutoPartition(
            List<String> partitionKeys,
            ZonedDateTime current,
            int offset,
            AutoPartitionTimeUnit timeUnit,
            AutoPartitionStrategy autoPartitionStrategy) {
        String autoPartitionFieldSpec =
                generateAutoPartitionTime(current, offset, timeUnit, autoPartitionStrategy);

        return ResolvedPartitionSpec.fromPartitionName(partitionKeys, autoPartitionFieldSpec);
    }

    public static String generateAutoPartitionTime(
            ZonedDateTime current, int offset, AutoPartitionTimeUnit timeUnit) {
        return generateAutoPartitionTime(
                current, offset, timeUnit, AutoPartitionStrategy.from(new Configuration()));
    }

    public static String generateAutoPartitionTime(
            ZonedDateTime current,
            int offset,
            AutoPartitionTimeUnit timeUnit,
            AutoPartitionStrategy autoPartitionStrategy) {
        String autoPartitionFieldSpec;
        switch (timeUnit) {
            case YEAR:
                autoPartitionFieldSpec =
                        getFormattedTime(
                                current.plusYears(offset),
                                getPartitionTimeFormat(timeUnit, autoPartitionStrategy));
                break;
            case QUARTER:
                autoPartitionFieldSpec =
                        getFormattedTime(
                                current.plusMonths(offset * 3L),
                                getPartitionTimeFormat(timeUnit, autoPartitionStrategy));
                break;
            case MONTH:
                autoPartitionFieldSpec =
                        getFormattedTime(
                                current.plusMonths(offset),
                                getPartitionTimeFormat(timeUnit, autoPartitionStrategy));
                break;
            case DAY:
                autoPartitionFieldSpec =
                        getFormattedTime(
                                current.plusDays(offset),
                                getPartitionTimeFormat(timeUnit, autoPartitionStrategy));
                break;
            case HOUR:
                autoPartitionFieldSpec =
                        getFormattedTime(
                                current.plusHours(offset),
                                getPartitionTimeFormat(timeUnit, autoPartitionStrategy));
                break;
            default:
                throw new IllegalArgumentException("Unsupported time unit: " + timeUnit);
        }
        return autoPartitionFieldSpec;
    }

    /**
     * Validates the configured custom time format when present. Does nothing when the strategy uses
     * the default format for the time unit.
     *
     * @param timeUnit the auto-partition time unit
     * @param autoPartitionStrategy the auto-partition strategy, optionally with a custom format
     * @throws IllegalArgumentException if the custom pattern is invalid, has missing or
     *     out-of-order fields, or generates a partition value rejected by partition-name validation
     */
    public static void validateTimeFormat(
            AutoPartitionTimeUnit timeUnit, AutoPartitionStrategy autoPartitionStrategy) {
        if (autoPartitionStrategy.timeFormat() != null) {
            validateTimeFormatAndGetSample(timeUnit, autoPartitionStrategy);
        }
    }

    /**
     * Validates the effective time format (custom or default for the time unit) and returns a
     * representative generated partition value.
     *
     * <p>The sample is generated from 2024-11-11 11:00:00 in the strategy's time zone.
     *
     * @param timeUnit the auto-partition time unit
     * @param autoPartitionStrategy the auto-partition strategy, optionally with a custom format
     * @return the representative generated partition value
     * @throws IllegalArgumentException if the pattern is invalid, has missing or out-of-order
     *     fields, or generates a partition value rejected by partition-name validation
     */
    public static String validateTimeFormatAndGetSample(
            AutoPartitionTimeUnit timeUnit, AutoPartitionStrategy autoPartitionStrategy) {
        String timeFormat = getPartitionTimeFormat(timeUnit, autoPartitionStrategy);
        try {
            DateTimeFormatter.ofPattern(timeFormat);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid date-time format pattern '%s'.", timeFormat), e);
        }
        validateTimeFields(timeFormat, timeUnit);

        ZonedDateTime representativeTime =
                ZonedDateTime.of(
                        2024, 11, 11, 11, 0, 0, 0, autoPartitionStrategy.timeZone().toZoneId());
        String partitionValue = getFormattedTime(representativeTime, timeFormat);
        String invalidReason = getInvalidPartitionValueReason(partitionValue, true);
        if (invalidReason != null) {
            throw new IllegalArgumentException(
                    String.format(
                            "Time format '%s' generates invalid partition value '%s': %s.",
                            timeFormat, partitionValue, invalidReason));
        }
        return partitionValue;
    }

    private static void validateTimeFields(String timeFormat, AutoPartitionTimeUnit timeUnit) {
        List<TimeFormatField> expectedFields = getExpectedTimeFormatFields(timeUnit);
        List<TimeFormatField> actualFields = new ArrayList<>();
        boolean inLiteral = false;
        for (int index = 0; index < timeFormat.length(); ) {
            char patternChar = timeFormat.charAt(index);
            if (patternChar == '\'') {
                if (index + 1 < timeFormat.length() && timeFormat.charAt(index + 1) == '\'') {
                    index += 2;
                } else {
                    inLiteral = !inLiteral;
                    index++;
                }
                continue;
            }
            if (!inLiteral && (patternChar == '[' || patternChar == ']')) {
                throw new IllegalArgumentException(
                        String.format(
                                "Time format '%s' must not contain optional sections ('[' or ']').",
                                timeFormat));
            }
            if (inLiteral || !isAsciiLetter(patternChar)) {
                index++;
                continue;
            }

            int end = index + 1;
            while (end < timeFormat.length() && timeFormat.charAt(end) == patternChar) {
                end++;
            }
            TimeFormatField field = TimeFormatField.fromPattern(patternChar);
            if (field == null) {
                throw new IllegalArgumentException(
                        String.format(
                                "Time format '%s' contains unsupported time field '%s'.",
                                timeFormat, patternChar));
            }
            field.validateWidth(timeFormat, end - index);
            actualFields.add(field);
            index = end;
        }

        if (!actualFields.equals(expectedFields)) {
            throw new IllegalArgumentException(
                    String.format(
                            "Time format '%s' must contain fields %s in this order for time unit '%s', but found %s.",
                            timeFormat, expectedFields, timeUnit, actualFields));
        }
    }

    private static boolean isAsciiLetter(char character) {
        return (character >= 'A' && character <= 'Z') || (character >= 'a' && character <= 'z');
    }

    private static List<TimeFormatField> getExpectedTimeFormatFields(
            AutoPartitionTimeUnit timeUnit) {
        switch (timeUnit) {
            case YEAR:
                return Arrays.asList(TimeFormatField.YEAR);
            case QUARTER:
                return Arrays.asList(TimeFormatField.YEAR, TimeFormatField.QUARTER);
            case MONTH:
                return Arrays.asList(TimeFormatField.YEAR, TimeFormatField.MONTH);
            case DAY:
                return Arrays.asList(
                        TimeFormatField.YEAR, TimeFormatField.MONTH, TimeFormatField.DAY);
            case HOUR:
                return Arrays.asList(
                        TimeFormatField.YEAR,
                        TimeFormatField.MONTH,
                        TimeFormatField.DAY,
                        TimeFormatField.HOUR);
            default:
                throw new IllegalArgumentException("Unsupported time unit: " + timeUnit);
        }
    }

    private enum TimeFormatField {
        YEAR("year", 4),
        QUARTER("quarter", 1),
        MONTH("month", 2),
        DAY("day", 2),
        HOUR("hour", 2);

        private final String name;
        private final int width;

        TimeFormatField(String name, int width) {
            this.name = name;
            this.width = width;
        }

        private static TimeFormatField fromPattern(char patternChar) {
            switch (patternChar) {
                case 'y':
                case 'u':
                    return YEAR;
                case 'Q':
                case 'q':
                    return QUARTER;
                case 'M':
                case 'L':
                    return MONTH;
                case 'd':
                    return DAY;
                case 'H':
                    return HOUR;
                default:
                    return null;
            }
        }

        private void validateWidth(String timeFormat, int actualWidth) {
            if (actualWidth != width) {
                throw new IllegalArgumentException(
                        String.format(
                                "Time field '%s' in format '%s' must have fixed width %d, but found %d.",
                                name, timeFormat, width, actualWidth));
            }
        }

        @Override
        public String toString() {
            return name;
        }
    }

    /** Returns the time string format pattern for the given time unit. */
    private static String getPartitionTimeFormat(
            AutoPartitionTimeUnit timeUnit, AutoPartitionStrategy autoPartitionStrategy) {
        String timeFormat = autoPartitionStrategy.timeFormat();
        if (timeFormat != null) {
            return timeFormat;
        }
        switch (timeUnit) {
            case YEAR:
                return YEAR_FORMAT;
            case QUARTER:
                return QUARTER_FORMAT;
            case MONTH:
                return MONTH_FORMAT;
            case DAY:
                return DAY_FORMAT;
            case HOUR:
                return HOUR_FORMAT;
            default:
                throw new IllegalArgumentException("Unsupported time unit: " + timeUnit);
        }
    }

    /**
     * Returns true if the given time string matches the format expected for the given time unit.
     */
    private static boolean isValidPartitionTime(
            String time,
            AutoPartitionTimeUnit timeUnit,
            AutoPartitionStrategy autoPartitionStrategy) {
        try {
            DateTimeFormatter.ofPattern(getPartitionTimeFormat(timeUnit, autoPartitionStrategy))
                    .parse(time);
            return true;
        } catch (DateTimeParseException e) {
            return false;
        }
    }

    private static String getFormattedTime(ZonedDateTime zonedDateTime, String format) {
        return DateTimeFormatter.ofPattern(format).format(zonedDateTime);
    }

    /**
     * Parses a partition value string back to its typed Fluss internal representation. This is the
     * reverse operation of {@link #convertValueOfType(Object, DataTypeRoot)}.
     *
     * @param value the string representation of the partition value
     * @param type the data type root of the partition column
     * @return the typed value as a Fluss internal data structure
     */
    public static Object parseValueOfType(String value, DataTypeRoot type) {
        switch (type) {
            case CHAR:
            case STRING:
                return BinaryString.fromString(value);
            case BOOLEAN:
                if ("true".equalsIgnoreCase(value)) {
                    return true;
                } else if ("false".equalsIgnoreCase(value)) {
                    return false;
                }
                throw new IllegalArgumentException(
                        "Invalid boolean partition value: '"
                                + value
                                + "'. Expected 'true' or 'false'.");
            case BINARY:
            case BYTES:
                return PartitionNameConverters.parseHexString(value);
            case TINYINT:
                return Byte.parseByte(value);
            case SMALLINT:
                return Short.parseShort(value);
            case INTEGER:
                return Integer.parseInt(value);
            case BIGINT:
                return Long.parseLong(value);
            case DATE:
                return PartitionNameConverters.parseDayString(value);
            case TIME_WITHOUT_TIME_ZONE:
                return PartitionNameConverters.parseMilliString(value);
            case FLOAT:
                return PartitionNameConverters.parseFloat(value);
            case DOUBLE:
                return PartitionNameConverters.parseDouble(value);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return PartitionNameConverters.parseTimestampNtz(value);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return PartitionNameConverters.parseTimestampLtz(value);
            default:
                throw new IllegalArgumentException("Unsupported DataTypeRoot: " + type);
        }
    }

    public static String convertValueOfType(Object value, DataTypeRoot type) {
        String stringPartitionKey = "";
        switch (type) {
            case CHAR:
            case STRING:
                stringPartitionKey = ((BinaryString) value).toString();
                break;
            case BOOLEAN:
                Boolean booleanValue = (Boolean) value;
                stringPartitionKey = booleanValue.toString();
                break;
            case BINARY:
            case BYTES:
                byte[] bytesValue = (byte[]) value;
                stringPartitionKey = PartitionNameConverters.hexString(bytesValue);
                break;
            case TINYINT:
                Byte tinyIntValue = (Byte) value;
                stringPartitionKey = tinyIntValue.toString();
                break;
            case SMALLINT:
                Short smallIntValue = (Short) value;
                stringPartitionKey = smallIntValue.toString();
                break;
            case INTEGER:
                Integer intValue = (Integer) value;
                stringPartitionKey = intValue.toString();
                break;
            case BIGINT:
                Long bigIntValue = (Long) value;
                stringPartitionKey = bigIntValue.toString();
                break;
            case DATE:
                Integer dateValue = (Integer) value;
                stringPartitionKey = PartitionNameConverters.dayToString(dateValue);
                break;
            case TIME_WITHOUT_TIME_ZONE:
                Integer timeValue = (Integer) value;
                stringPartitionKey = PartitionNameConverters.milliToString(timeValue);
                break;
            case FLOAT:
                Float floatValue = (Float) value;
                stringPartitionKey = PartitionNameConverters.reformatFloat(floatValue);
                break;
            case DOUBLE:
                Double doubleValue = (Double) value;
                stringPartitionKey = PartitionNameConverters.reformatDouble(doubleValue);
                break;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                TimestampLtz timeStampLTZValue = (TimestampLtz) value;
                stringPartitionKey = PartitionNameConverters.timestampToString(timeStampLTZValue);
                break;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                TimestampNtz timeStampNTZValue = (TimestampNtz) value;
                stringPartitionKey = PartitionNameConverters.timestampToString(timeStampNTZValue);
                break;
            default:
                throw new IllegalArgumentException("Unsupported DataTypeRoot: " + type);
        }
        return stringPartitionKey;
    }

    /** Projects {@code tableInfo}'s row type down to its partition key columns, in key order. */
    public static RowType partitionRowType(TableInfo tableInfo) {
        RowType schema = tableInfo.getRowType();
        List<String> fieldNames = schema.getFieldNames();
        int[] indexes =
                tableInfo.getPartitionKeys().stream().mapToInt(fieldNames::indexOf).toArray();
        return schema.project(indexes);
    }

    /**
     * Builds a row of typed partition values by parsing each string with {@link
     * #parseValueOfType(String, DataTypeRoot)} for the column at that ordinal in {@code
     * partitionRowType}.
     */
    public static GenericRow toPartitionRow(
            List<String> partitionValues, RowType partitionRowType) {
        GenericRow row = new GenericRow(partitionValues.size());
        for (int i = 0; i < partitionValues.size(); i++) {
            DataTypeRoot type = partitionRowType.getTypeAt(i).getTypeRoot();
            row.setField(i, parseValueOfType(partitionValues.get(i), type));
        }
        return row;
    }
}
