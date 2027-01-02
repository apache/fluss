/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.iceberg.parquet.BaseColumnIterator;
import org.apache.iceberg.parquet.BasePageIterator;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ValuesType;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridDecoder;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Reads the values of a column, with the types and encodings that Fluss and Iceberg write. */
final class PrimitiveColumnReader extends BaseColumnIterator implements IcebergColumnReader {

    private final Type type;
    private final Levels levels;
    private final Page page;

    // the values of the last read
    private boolean[] nulls;
    private long[] numbers;
    private byte[][] data;
    private int[] offsets;
    private int[] lengths;
    // the levels of the last read, only for a part of a nested column
    private int levelCount;
    private int[] repetitions = new int[0];
    private int[] definitions = new int[0];

    PrimitiveColumnReader(Type type, ColumnDescriptor column, Levels levels) {
        super(column);
        this.type = type;
        this.levels = levels;
        this.page = new Page(column);
    }

    /** Returns whether the file stores the type like Iceberg or with a type it was widened from. */
    static boolean supports(Type type, PrimitiveType column) {
        PrimitiveTypeName stored = column.getPrimitiveTypeName();
        LogicalTypeAnnotation annotation = column.getLogicalTypeAnnotation();
        switch (type.typeId()) {
            case BOOLEAN:
                return stored == PrimitiveTypeName.BOOLEAN;
            case INTEGER:
                return stored == PrimitiveTypeName.INT32 && isSigned(annotation);
            case LONG:
                return (stored == PrimitiveTypeName.INT64 || stored == PrimitiveTypeName.INT32)
                        && isSigned(annotation);
            case FLOAT:
                return stored == PrimitiveTypeName.FLOAT;
            case DOUBLE:
                return stored == PrimitiveTypeName.DOUBLE || stored == PrimitiveTypeName.FLOAT;
            case DATE:
                return LogicalTypeAnnotation.dateType().equals(annotation);
            case TIME:
                return LogicalTypeAnnotation.timeType(false, TimeUnit.MICROS).equals(annotation);
            case TIMESTAMP:
                boolean utc = ((Types.TimestampType) type).shouldAdjustToUTC();
                return LogicalTypeAnnotation.timestampType(utc, TimeUnit.MICROS).equals(annotation);
            case DECIMAL:
                Types.DecimalType decimal = (Types.DecimalType) type;
                return annotation instanceof DecimalLogicalTypeAnnotation
                        && ((DecimalLogicalTypeAnnotation) annotation).getScale() == decimal.scale()
                        && ((DecimalLogicalTypeAnnotation) annotation).getPrecision()
                                <= decimal.precision();
            case STRING:
            case BINARY:
                return stored == PrimitiveTypeName.BINARY;
            default:
                return false;
        }
    }

    private static boolean isSigned(@Nullable LogicalTypeAnnotation annotation) {
        return annotation == null
                || annotation instanceof IntLogicalTypeAnnotation
                        && ((IntLogicalTypeAnnotation) annotation).isSigned();
    }

    @Override
    public void setRowGroup(PageReadStore pages) {
        setPageSource(pages.getPageReader(desc));
    }

    @Override
    protected BasePageIterator pageIterator() {
        return page;
    }

    @Override
    public void read(int rows) {
        nulls = new boolean[0];
        numbers = new long[0];
        data = new byte[0][];
        offsets = new int[0];
        lengths = new int[0];
        try {
            if (desc.getPath().length == 1) {
                readFlat(rows);
            } else {
                readNested(rows);
            }
        } catch (IOException e) {
            throw new ParquetDecodingException("Could not read column " + desc, e);
        }
    }

    private void readFlat(int rows) throws IOException {
        reserve(rows);
        for (int start = 0; start < rows; ) {
            checkState(page.hasNext(), "Column %s has fewer values than the file has rows", desc);
            int count = Math.min(rows - start, page.remaining());
            if (levels.definition > 0) {
                for (int i = start; i < start + count; i++) {
                    nulls[i] = page.definitions.next() < levels.definition;
                }
            }
            readValues(start, start + count);
            page.skip(count, 0);
            start += finish(count);
        }
    }

    private void readNested(int rows) throws IOException {
        levelCount = 0;
        int size = 0;
        while (rows > 0 || page.repetition > 0) {
            checkState(page.hasNext(), "Column %s has fewer values than the file has rows", desc);
            int remaining = page.remaining();
            // a page can have far more values than the rows need
            int count = Math.min(remaining, 1024);
            reserve(size + count);
            if (levelCount + count > repetitions.length) {
                int capacity = Math.max(levelCount + count, 2 * repetitions.length);
                repetitions = Arrays.copyOf(repetitions, capacity);
                definitions = Arrays.copyOf(definitions, capacity);
            }
            int start = size;
            int read = 0;
            int repetition = page.repetition;
            while (read < count && (rows > 0 || repetition > 0)) {
                if (repetition == 0) {
                    rows--;
                }
                int definition = page.definitions.next();
                repetitions[levelCount + read] = repetition;
                definitions[levelCount + read] = definition;
                if (definition >= levels.outerDefinition) {
                    nulls[size++] = definition < levels.definition;
                }
                read++;
                repetition = read < remaining ? page.repetitions.next() : 0;
            }
            readValues(start, size);
            levelCount += read;
            page.skip(read, repetition);
            finish(read);
        }
    }

    private void reserve(int size) {
        if (size <= nulls.length) {
            return;
        }
        int capacity = Math.max(size, 2 * nulls.length);
        nulls = Arrays.copyOf(nulls, capacity);
        if (page.isBytes) {
            data = Arrays.copyOf(data, capacity);
            offsets = Arrays.copyOf(offsets, capacity);
            lengths = Arrays.copyOf(lengths, capacity);
        } else {
            numbers = Arrays.copyOf(numbers, capacity);
        }
    }

    private void readValues(int start, int end) throws IOException {
        if (page.isBytes) {
            page.readBytes(data, offsets, lengths, nulls, start, end);
        } else {
            page.readNumbers(numbers, nulls, start, end);
            if (type.typeId() == Type.TypeID.DOUBLE && page.stored == PrimitiveTypeName.FLOAT) {
                for (int i = start; i < end; i++) {
                    float number = Float.intBitsToFloat((int) numbers[i]);
                    numbers[i] = Double.doubleToRawLongBits(number);
                }
            }
        }
    }

    private int finish(int count) {
        triplesRead += count;
        advance();
        return count;
    }

    @Override
    public IcebergColumn column(int size) {
        return page.isBytes
                ? new IcebergColumn.Bytes(type, data, offsets, lengths, nulls)
                : new IcebergColumn.Numbers(type, numbers, nulls);
    }

    @Override
    public PrimitiveColumnReader leaf() {
        return this;
    }

    int levelCount() {
        return levelCount;
    }

    int repetition(int index) {
        return repetitions[index];
    }

    int definition(int index) {
        return definitions[index];
    }

    private static final class Page extends BasePageIterator {
        private final PrimitiveTypeName stored;
        private final boolean isBytes;

        private LevelReader repetitions;
        private LevelReader definitions;
        // repetition level of the next value
        private int repetition;
        // the values of a page are ids of the dictionary, plain, or need a reader of Parquet
        private RunLengthBitPackingHybridDecoder ids;
        private ByteBuffer plain;

        private long[] numbers;
        private byte[] bytes;
        private int[] offsets;

        private Page(ColumnDescriptor column) {
            super(column, "");
            this.stored = column.getPrimitiveType().getPrimitiveTypeName();
            this.isBytes =
                    stored == PrimitiveTypeName.BINARY
                            || stored == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
        }

        @Override
        public void setDictionary(Dictionary dictionary) {
            super.setDictionary(dictionary);
            int size = dictionary == null ? 0 : dictionary.getMaxId() + 1;
            if (isBytes) {
                offsets = new int[size + 1];
                for (int id = 0; id < size; id++) {
                    offsets[id + 1] = offsets[id] + dictionary.decodeToBinary(id).length();
                }
                bytes = new byte[offsets[size]];
                for (int id = 0; id < size; id++) {
                    dictionary
                            .decodeToBinary(id)
                            .toByteBuffer()
                            .get(bytes, offsets[id], offsets[id + 1] - offsets[id]);
                }
            } else {
                numbers = new long[size];
                for (int id = 0; id < size; id++) {
                    numbers[id] = number(dictionary, id);
                }
            }
        }

        private long number(Dictionary dictionary, int id) {
            switch (stored) {
                case INT32:
                    return dictionary.decodeToInt(id);
                case INT64:
                    return dictionary.decodeToLong(id);
                case FLOAT:
                    return Float.floatToRawIntBits(dictionary.decodeToFloat(id));
                default:
                    return Double.doubleToRawLongBits(dictionary.decodeToDouble(id));
            }
        }

        @Override
        public void setPage(DataPage page) {
            super.setPage(page);
            try {
                repetition = hasNext ? repetitions.next() : 0;
            } catch (IOException e) {
                throw new ParquetDecodingException("Could not read page of column " + desc, e);
            }
        }

        private int remaining() {
            return triplesCount - triplesRead;
        }

        private void skip(int count, int nextRepetition) {
            triplesRead += count;
            hasNext = triplesRead < triplesCount;
            repetition = nextRepetition;
        }

        @Override
        protected void initRepetitionLevelsReader(
                DataPageV1 page, ColumnDescriptor column, ByteBufferInputStream in, int count)
                throws IOException {
            repetitions = levels(page.getRlEncoding(), ValuesType.REPETITION_LEVEL, in, count);
        }

        @Override
        protected void initRepetitionLevelsReader(DataPageV2 page, ColumnDescriptor column)
                throws IOException {
            repetitions = levels(column.getMaxRepetitionLevel(), page.getRepetitionLevels());
        }

        @Override
        protected void initDefinitionLevelsReader(
                DataPageV1 page, ColumnDescriptor column, ByteBufferInputStream in, int count)
                throws IOException {
            definitions = levels(page.getDlEncoding(), ValuesType.DEFINITION_LEVEL, in, count);
        }

        @Override
        protected void initDefinitionLevelsReader(DataPageV2 page, ColumnDescriptor column)
                throws IOException {
            definitions = levels(column.getMaxDefinitionLevel(), page.getDefinitionLevels());
        }

        private LevelReader levels(
                Encoding encoding, ValuesType kind, ByteBufferInputStream in, int count)
                throws IOException {
            ValuesReader reader = encoding.getValuesReader(desc, kind);
            reader.initFromPage(count, in);
            return reader::readInteger;
        }

        private LevelReader levels(int max, BytesInput bytes) throws IOException {
            if (max == 0) {
                // the page has no levels if all of them are 0
                return () -> 0;
            }
            RunLengthBitPackingHybridDecoder decoder =
                    new RunLengthBitPackingHybridDecoder(
                            BytesUtils.getWidthFromMaxInt(max), bytes.toInputStream());
            return decoder::readInt;
        }

        @Override
        protected void initDataReader(Encoding encoding, ByteBufferInputStream in, int count) {
            ids = null;
            plain = null;
            try {
                if (encoding.usesDictionary()) {
                    // a page without values has no bit width
                    int bitWidth = in.available() == 0 ? 0 : in.read();
                    ids = new RunLengthBitPackingHybridDecoder(bitWidth, in);
                } else if (encoding == Encoding.PLAIN && stored != PrimitiveTypeName.BOOLEAN) {
                    plain = onHeap(in.slice(in.available())).order(ByteOrder.LITTLE_ENDIAN);
                } else {
                    values = encoding.getValuesReader(desc, ValuesType.VALUES);
                    values.initFromPage(count, in);
                }
            } catch (IOException e) {
                throw new ParquetDecodingException("Could not read page of column " + desc, e);
            }
        }

        private static ByteBuffer onHeap(ByteBuffer buffer) {
            if (buffer.hasArray()) {
                return buffer;
            }
            ByteBuffer copy = ByteBuffer.allocate(buffer.remaining());
            copy.put(buffer);
            copy.flip();
            return copy;
        }

        private void readNumbers(long[] target, boolean[] nulls, int start, int end)
                throws IOException {
            for (int i = start; i < end; i++) {
                if (!nulls[i]) {
                    target[i] = ids != null ? numbers[ids.readInt()] : readNumber();
                }
            }
        }

        private long readNumber() {
            if (plain != null) {
                return stored == PrimitiveTypeName.INT32 || stored == PrimitiveTypeName.FLOAT
                        ? plain.getInt()
                        : plain.getLong();
            }
            switch (stored) {
                case BOOLEAN:
                    return values.readBoolean() ? 1 : 0;
                case INT32:
                    return values.readInteger();
                case INT64:
                    return values.readLong();
                case FLOAT:
                    return Float.floatToRawIntBits(values.readFloat());
                default:
                    return Double.doubleToRawLongBits(values.readDouble());
            }
        }

        private void readBytes(
                byte[][] data, int[] starts, int[] lengths, boolean[] nulls, int start, int end)
                throws IOException {
            for (int i = start; i < end; i++) {
                if (nulls[i]) {
                    continue;
                }
                if (ids != null) {
                    int id = ids.readInt();
                    data[i] = bytes;
                    starts[i] = offsets[id];
                    lengths[i] = offsets[id + 1] - offsets[id];
                } else if (plain != null) {
                    int length =
                            stored == PrimitiveTypeName.BINARY
                                    ? plain.getInt()
                                    : desc.getPrimitiveType().getTypeLength();
                    data[i] = plain.array();
                    starts[i] = plain.arrayOffset() + plain.position();
                    lengths[i] = length;
                    plain.position(plain.position() + length);
                } else {
                    data[i] = values.readBytes().getBytes();
                    lengths[i] = data[i].length;
                }
            }
        }
    }

    /** Reads the repetition or definition levels of a page. */
    private interface LevelReader {
        int next() throws IOException;
    }
}
