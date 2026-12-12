/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.common.Strings;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Field;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.FieldKind;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Plan;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetColumnDecoding.ListColumnReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;

import java.util.function.Consumer;

/**
 * Decodes the element fields of a list-of-objects column into the block {@link NestedElements#pack} defines, one leaf
 * at a time. An entry is an element when it starts a list entry ({@code rep <= listRepLevel}) and is defined at least
 * down to the element ({@code def >= elementDefLevel}): a null or empty list has no elements, a null entry in the list
 * is not an element, and an element whose field is null, or that has no field set, is one. Every leaf must count the
 * same elements in every row; a leaf that does not fails the read rather than misalign the fields.
 */
final class ElementDecoder {

    private ElementDecoder() {}

    /**
     * Decodes the next {@code rows} rows.
     *
     * @param fieldReaders per plan field, its bound leaf; non-null iff the field is {@link FieldKind#VALUES}
     * @param countReader  the bound {@link Plan#countLeaf()}; non-null iff the plan has one
     * @param firstRow     how many rows of the file precede this batch, so that a failure names the row in the file
     */
    static Block read(
        Plan plan,
        ListColumnReader[] fieldReaders,
        @Nullable ListColumnReader countReader,
        int rows,
        long firstRow,
        BlockFactory factory,
        String fileLocation,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        checkReaders(plan, fieldReaders, countReader);
        int fieldCount = plan.fields().size();
        Block[] values = new Block[fieldCount];
        Block[] nullOrdinals = new Block[fieldCount];
        int[] counts = new int[rows];
        String countedBy = null;
        boolean success = false;
        try {
            if (countReader != null) {
                walk(plan, countReader, null, rows, counts, null, plan.column(), firstRow, fileLocation);
                countedBy = plan.column();
            }
            for (int i = 0; i < fieldCount; i++) {
                Field field = plan.fields().get(i);
                if (field.kind() != FieldKind.VALUES) {
                    values[i] = factory.newConstantNullBlock(rows);
                    nullOrdinals[i] = factory.newConstantNullBlock(rows);
                    continue;
                }
                String name = plan.column() + "." + field.name();
                try (FieldValues decode = new FieldValues(field.info(), name, fileLocation, rows, factory)) {
                    walk(plan, fieldReaders[i], decode, rows, counts, countedBy, name, firstRow, fileLocation);
                    if (decode.overflowed) {
                        ParquetColumnDecoding.warnTimestampOutOfRange(name, informationalWarningSink);
                    }
                    values[i] = decode.values.build();
                    nullOrdinals[i] = decode.nulls.build();
                }
                if (countedBy == null) {
                    countedBy = name;
                }
            }
            IntBlock countBlock = factory.newIntArrayVector(counts, rows).asBlock();
            success = true;
            return NestedElements.pack(countBlock, values, nullOrdinals);
        } finally {
            if (success == false) {
                Releasables.close(values);
                Releasables.close(nullOrdinals);
            }
        }
    }

    /** Skips the next {@code rows} rows on every leaf the plan reads, keeping them in step with the file's other columns. */
    static void skip(Plan plan, ListColumnReader[] fieldReaders, @Nullable ListColumnReader countReader, int rows) {
        checkReaders(plan, fieldReaders, countReader);
        for (ListColumnReader reader : fieldReaders) {
            if (reader != null) {
                ParquetColumnDecoding.skipListValues(reader, rows);
            }
        }
        if (countReader != null) {
            ParquetColumnDecoding.skipListValues(countReader, rows);
        }
    }

    private static void checkReaders(Plan plan, ListColumnReader[] fieldReaders, @Nullable ListColumnReader countReader) {
        boolean matches = fieldReaders.length == plan.fields().size() && (countReader != null) == (plan.countLeaf() != null);
        for (int i = 0; matches && i < fieldReaders.length; i++) {
            matches = (fieldReaders[i] != null) == (plan.fields().get(i).kind() == FieldKind.VALUES);
        }
        if (matches == false) {
            throw new IllegalStateException("the bound leaves of [" + plan.column() + "] do not match its plan");
        }
    }

    /**
     * Walks one leaf over {@code rows} rows. With {@code countedBy == null} it records each row's element count in
     * {@code counts}; otherwise it checks its own count against the one {@code countedBy} recorded.
     */
    private static void walk(
        Plan plan,
        ListColumnReader in,
        @Nullable FieldValues field,
        int rows,
        int[] counts,
        @Nullable String countedBy,
        String name,
        long firstRow,
        String fileLocation
    ) {
        int listRep = plan.listRepLevel();
        int elementDef = plan.elementDefLevel();
        for (int r = 0; r < rows; r++) {
            in.ensureRowStart();
            int elements = 0;
            do {
                int rep = in.currentRepetitionLevel();
                int def = in.currentDefinitionLevel();
                if (rep <= listRep && def >= elementDef) {
                    int ordinal = elements++;
                    if (field == null) {
                        in.skipCurrentValue();
                    } else if (def == field.maxDef) {
                        boolean appended = field.decode.append(in.reader());
                        in.consumeAfterRead();
                        if (appended == false) {
                            field.nullOrdinal(ordinal);
                        }
                    } else {
                        field.nullOrdinal(ordinal);
                        in.consumeUndefined();
                    }
                } else {
                    // Not an element: a null or empty list, a null entry, or a value of a repeated field inside one.
                    in.skipCurrentValue();
                }
            } while (in.hasRemaining() && in.currentRepetitionLevel() > 0);
            in.rowCompleted();
            if (field != null) {
                field.endRow();
            }
            if (countedBy == null) {
                counts[r] = elements;
            } else if (counts[r] != elements) {
                throw new IllegalArgumentException(
                    Strings.format(
                        "Malformed Parquet LIST column [%s] in file [%s]: field [%s] has [%d] elements in row [%d] where [%s] has [%d]",
                        plan.column(),
                        fileLocation,
                        name,
                        elements,
                        firstRow + r + 1,
                        countedBy,
                        counts[r]
                    )
                );
            }
        }
    }

    /** Appends a leaf's current value to a field; {@code false} when the value cannot be represented, so the field is null. */
    @FunctionalInterface
    private interface Decode {
        boolean append(ColumnReader reader);
    }

    /** One field's values and null ordinals, each row's entry opened on its first value or null. */
    private static final class FieldValues implements Releasable {
        private final int maxDef;
        private final Decode decode;
        private final Block.Builder values;
        private final IntBlock.Builder nulls;
        private boolean valuesOpen;
        private boolean nullsOpen;
        private boolean overflowed;

        FieldValues(ColumnInfo info, String name, String fileLocation, int rows, BlockFactory factory) {
            this.maxDef = info.maxDefLevel();
            this.decode = decoder(info, name, fileLocation);
            Block.Builder valuesBuilder = switch (info.esqlType()) {
                case BOOLEAN -> factory.newBooleanBlockBuilder(rows);
                case INTEGER -> factory.newIntBlockBuilder(rows);
                case DOUBLE -> factory.newDoubleBlockBuilder(rows);
                case KEYWORD, TEXT -> factory.newBytesRefBlockBuilder(rows);
                case LONG, UNSIGNED_LONG, DATETIME, DATE_NANOS -> factory.newLongBlockBuilder(rows);
                default -> throw unreachable(info, name);
            };
            this.values = valuesBuilder;
            IntBlock.Builder nullsBuilder = null;
            try {
                nullsBuilder = factory.newIntBlockBuilder(rows);
            } finally {
                if (nullsBuilder == null) {
                    valuesBuilder.close();
                }
            }
            this.nulls = nullsBuilder;
        }

        /** The decode the top-level scalar read of the same column applies, with the same getter. */
        private Decode decoder(ColumnInfo info, String name, String fileLocation) {
            LogicalTypeAnnotation logical = info.logicalType();
            PrimitiveType.PrimitiveTypeName physical = info.parquetType();
            return switch (info.esqlType()) {
                case BOOLEAN -> reader -> appendBoolean(reader.getBoolean());
                case INTEGER -> reader -> appendInt(reader.getInteger());
                case LONG -> physical == PrimitiveType.PrimitiveTypeName.INT32
                    ? reader -> appendLong(ParquetColumnDecoding.int32AsInferredLong(reader.getInteger(), logical))
                    : reader -> appendLong(reader.getLong());
                case UNSIGNED_LONG -> reader -> appendLong(ParquetColumnDecoding.encodeUnsignedLong(reader.getLong()));
                case KEYWORD, TEXT -> logical instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation ? reader -> {
                    byte[] bytes = reader.getBinary().getBytes();
                    return appendBytes(new BytesRef(ParquetColumnDecoding.uuidText(bytes, 0, bytes.length)));
                } : reader -> appendBytes(Utf8Sanitizer.sanitize(new BytesRef(reader.getBinary().getBytes())));
                case DATETIME -> switch (ParquetColumnDecoding.datetimeDecodeFor(info)) {
                    case DATE_DAYS -> reader -> appendLong(ParquetColumnDecoding.dateDaysToMillis(reader.getInteger()));
                    case INT32_EPOCH_MILLIS -> reader -> appendLong(
                        ParquetColumnDecoding.int32AsInferredLong(reader.getInteger(), logical)
                    );
                    case INT64_EPOCH_MILLIS -> reader -> appendLong(ParquetColumnDecoding.int64AsMillis(reader.getLong(), logical));
                    case INT96 -> reader -> {
                        byte[] bytes = reader.getBinary().getBytes();
                        return appendLong(ParquetColumnDecoding.int96ToEpochMillis(bytes, 0, bytes.length));
                    };
                    case STRING_PARSE -> throw unreachable(info, name);
                };
                case DATE_NANOS -> {
                    boolean micros = ParquetColumnDecoding.isMicrosTemporal(logical);
                    yield reader -> {
                        long raw = reader.getLong();
                        if (micros && ParquetColumnDecoding.microsOverflowsNanos(raw)) {
                            overflowed = true;
                            return false;
                        }
                        return appendLong(ParquetColumnDecoding.convertTemporalToNanos(raw, logical));
                    };
                }
                case DOUBLE -> {
                    if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
                        || logical instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation) {
                        String message = "Cannot read element field [%s] in [%s]: decimal and float16 fields are not supported";
                        throw new IllegalArgumentException(Strings.format(message, name, fileLocation));
                    }
                    yield switch (physical) {
                        case FLOAT -> reader -> appendDouble(reader.getFloat());
                        case DOUBLE -> reader -> appendDouble(reader.getDouble());
                        case BOOLEAN, INT32, INT64, INT96, BINARY, FIXED_LEN_BYTE_ARRAY -> throw unreachable(info, name);
                    };
                }
                default -> throw unreachable(info, name);
            };
        }

        private static IllegalStateException unreachable(ColumnInfo info, String name) {
            return new IllegalStateException("cannot decode element field [" + name + "] as [" + info.esqlType().typeName() + "]");
        }

        void nullOrdinal(int ordinal) {
            if (nullsOpen == false) {
                nulls.beginPositionEntry();
                nullsOpen = true;
            }
            nulls.appendInt(ordinal);
        }

        void endRow() {
            if (valuesOpen) {
                values.endPositionEntry();
            } else {
                values.appendNull();
            }
            if (nullsOpen) {
                nulls.endPositionEntry();
            } else {
                nulls.appendNull();
            }
            valuesOpen = false;
            nullsOpen = false;
        }

        private void open() {
            if (valuesOpen == false) {
                values.beginPositionEntry();
                valuesOpen = true;
            }
        }

        private boolean appendBoolean(boolean value) {
            open();
            ((BooleanBlock.Builder) values).appendBoolean(value);
            return true;
        }

        private boolean appendInt(int value) {
            open();
            ((IntBlock.Builder) values).appendInt(value);
            return true;
        }

        private boolean appendLong(long value) {
            open();
            ((LongBlock.Builder) values).appendLong(value);
            return true;
        }

        private boolean appendDouble(double value) {
            open();
            ((DoubleBlock.Builder) values).appendDouble(value);
            return true;
        }

        private boolean appendBytes(BytesRef value) {
            open();
            ((BytesRefBlock.Builder) values).appendBytesRef(value);
            return true;
        }

        @Override
        public void close() {
            Releasables.close(values, nulls);
        }
    }
}
