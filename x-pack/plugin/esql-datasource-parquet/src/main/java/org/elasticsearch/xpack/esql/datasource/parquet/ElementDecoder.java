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

import java.util.BitSet;
import java.util.function.Consumer;
import java.util.function.IntToLongFunction;

/**
 * Decodes the children of a list-of-structs column into the block {@link NestedElements#pack} defines, one leaf
 * at a time. An entry is an element when it starts a list entry ({@code rep <= listRepLevel}) and is defined at least
 * down to the element ({@code def >= elementDefLevel}): a null or empty list has no elements, a null entry in the list
 * is not an element, and an element whose field is null, or that has no field set, is one. Every leaf must have the
 * same list entries in every row and find elements at the same entries as the first leaf walked; a leaf that does not
 * fails the read rather than pair values from different elements.
 */
final class ElementDecoder {

    private ElementDecoder() {}

    /**
     * Decodes the next {@code rows} rows. After any exception the readers are left part way through a row, so the
     * caller must abandon the row group.
     *
     * @param fieldReaders per plan field, its bound leaf; non-null iff the field is {@link FieldKind#VALUES}
     * @param countReader  the bound {@link Plan#countLeaf()}; non-null iff the plan has one
     * @param rowsBefore   how many rows of the file precede a row of this batch, so that a failure names the row in the file
     */
    static Block read(
        Plan plan,
        ListColumnReader[] fieldReaders,
        @Nullable ListColumnReader countReader,
        int rows,
        IntToLongFunction rowsBefore,
        BlockFactory factory,
        String fileLocation,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        checkReaders(plan, fieldReaders, countReader);
        int fieldCount = plan.fields().size();
        Block[] values = new Block[fieldCount];
        Block[] nullOrdinals = new Block[fieldCount];
        boolean compared = plan.fields().stream().filter(field -> field.kind() == FieldKind.VALUES).count() > 1;
        Entries entries = new Entries(rows, compared);
        String countedBy = null;
        boolean success = false;
        try {
            if (countReader != null) {
                // The plan has a count leaf only when no field is decoded, so no other leaf is compared with it.
                walk(plan, countReader, null, rows, entries, null, rowsBefore, fileLocation);
            }
            for (int i = 0; i < fieldCount; i++) {
                Field field = plan.fields().get(i);
                if (field.kind() != FieldKind.VALUES) {
                    values[i] = factory.newConstantNullBlock(rows);
                    nullOrdinals[i] = factory.newConstantNullBlock(rows);
                    continue;
                }
                String name = plan.column() + "." + field.name();
                try (FieldValues decode = new FieldValues(field.info(), name, rows, factory)) {
                    walk(plan, fieldReaders[i], decode, rows, entries, countedBy, rowsBefore, fileLocation);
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
            IntBlock countBlock = factory.newIntArrayVector(entries.elements, rows).asBlock();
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
     * The list entries of each row in a batch as the first leaf walked found them: how many entries and elements each row
     * has, and which entries, numbered across the batch, are elements. The last, one bit per entry, is kept only when
     * another leaf is compared with it.
     */
    private static final class Entries {
        private final int[] perRow;
        private final int[] elements;
        @Nullable
        private final BitSet isElement;

        Entries(int rows, boolean compared) {
            this.isElement = compared ? new BitSet() : null;
            this.perRow = new int[rows];
            this.elements = new int[rows];
        }
    }

    /**
     * Walks one leaf over {@code rows} rows. With {@code countedBy == null} it records each row's entries in
     * {@code entries}; otherwise it checks its own against the ones {@code countedBy} recorded: the same number of
     * elements, the same number of entries, and elements at the same entries.
     */
    private static void walk(
        Plan plan,
        ListColumnReader in,
        @Nullable FieldValues field,
        int rows,
        Entries entries,
        @Nullable String countedBy,
        IntToLongFunction rowsBefore,
        String fileLocation
    ) {
        int listRep = plan.listRepLevel();
        int elementDef = plan.elementDefLevel();
        int entry = 0;
        for (int r = 0; r < rows; r++) {
            in.ensureRowStart();
            int elements = 0;
            int rowStart = entry;
            boolean sameEntries = true;
            do {
                int rep = in.currentRepetitionLevel();
                int def = in.currentDefinitionLevel();
                boolean startsEntry = rep <= listRep;
                boolean isElement = startsEntry && def >= elementDef;
                if (startsEntry) {
                    if (countedBy == null) {
                        if (entries.isElement != null) {
                            entries.isElement.set(entry, isElement);
                        }
                    } else {
                        sameEntries &= entries.isElement.get(entry) == isElement;
                    }
                    entry++;
                }
                if (isElement) {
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
                entries.perRow[r] = entry - rowStart;
                entries.elements[r] = elements;
            } else if (entries.elements[r] != elements) {
                throw new IllegalArgumentException(
                    Strings.format(
                        "Malformed Parquet LIST column [%s] in file [%s]: field [%s] has [%d] elements in row [%d] where [%s] has [%d]",
                        plan.column(),
                        fileLocation,
                        field.name,
                        elements,
                        rowsBefore.applyAsLong(r) + 1,
                        countedBy,
                        entries.elements[r]
                    )
                );
            } else if (sameEntries == false || entries.perRow[r] != entry - rowStart) {
                throw new IllegalArgumentException(
                    Strings.format(
                        "Malformed Parquet LIST column [%s] in file [%s]: field [%s] has elements at other entries than [%s] in row [%d]",
                        plan.column(),
                        fileLocation,
                        field.name,
                        countedBy,
                        rowsBefore.applyAsLong(r) + 1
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
        private final String name;
        private final int maxDef;
        private final Decode decode;
        private final Block.Builder values;
        private final IntBlock.Builder nulls;
        private boolean valuesOpen;
        private boolean nullsOpen;
        private boolean overflowed;

        FieldValues(ColumnInfo info, String name, int rows, BlockFactory factory) {
            this.name = name;
            this.maxDef = info.maxDefLevel();
            this.decode = decoder(info, name);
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
        private Decode decoder(ColumnInfo info, String name) {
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
                // ElementLeaves refuses decimal and float16 fields, the only DOUBLE fields on another physical type.
                case DOUBLE -> switch (physical) {
                    case FLOAT -> reader -> appendDouble(reader.getFloat());
                    case DOUBLE -> reader -> appendDouble(reader.getDouble());
                    case BOOLEAN, INT32, INT64, INT96, BINARY, FIXED_LEN_BYTE_ARRAY -> throw unreachable(info, name);
                };
                default -> throw unreachable(info, name);
            };
        }

        private static IllegalStateException unreachable(ColumnInfo info, String name) {
            return new IllegalStateException("cannot decode child [" + name + "] as [" + info.esqlType().typeName() + "]");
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
