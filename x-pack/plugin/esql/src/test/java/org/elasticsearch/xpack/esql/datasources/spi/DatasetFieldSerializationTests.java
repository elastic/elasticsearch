/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * The wire format of a {@link DatasetField}. A field is written as deep as the schema is, so both sides stop at
 * {@link DatasetField#MAX_DEPTH} rather than following a stream down without a bound.
 */
public class DatasetFieldSerializationTests extends ESTestCase {
    public void testRoundTripsEveryKind() throws IOException {
        for (DatasetField field : List.of(
            DatasetField.value("n", DataType.LONG, true),
            DatasetField.value("n", DataType.KEYWORD, false),
            DatasetField.struct("s", true, Map.of("n", DatasetField.value("n", DataType.DOUBLE, false))),
            DatasetField.list("l", false, DatasetField.struct("e", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))),
            DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, false), DatasetField.value("v", DataType.LONG, true))
        )) {
            assertThat(copy(field), equalTo(field));
        }
    }

    public void testRoundTripsARandomField() throws IOException {
        DatasetField field = randomField(between(1, 4));
        assertThat(copy(field), equalTo(field));
    }

    public void testRoundTripsAFieldAtTheDepthLimit() throws IOException {
        DatasetField field = nested(DatasetField.MAX_DEPTH);
        assertThat(copy(field), equalTo(field));
    }

    public void testRefusesWritingDeeperThanTheLimit() {
        DatasetField field = nested(DatasetField.MAX_DEPTH + 1);
        IOException e = expectThrows(IOException.class, () -> write(out -> DatasetFieldSerialization.writeDatasetField(out, field)));
        assertThat(e.getMessage(), containsString("is deeper than the " + DatasetField.MAX_DEPTH + " levels supported"));
    }

    /** A stream that claims to be deeper than a schema can be is refused rather than read down to its end. */
    public void testRefusesReadingDeeperThanTheLimit() throws IOException {
        BytesReference bytes = write(out -> writeWithoutDepthLimit(out, nested(DatasetField.MAX_DEPTH + 1)));
        IOException e = expectThrows(IOException.class, () -> read(bytes));
        assertThat(e.getMessage(), containsString("is deeper than the " + DatasetField.MAX_DEPTH + " levels supported"));
    }

    /** The format of {@link DatasetFieldSerialization}, without its bound, so that the reader's own bound can be tested. */
    private static void writeWithoutDepthLimit(PlanStreamOutput out, DatasetField field) throws IOException {
        out.writeString(field.name());
        out.writeEnum(field.kind());
        field.dataType().writeTo(out);
        out.writeBoolean(field.nullable());
        out.writeVInt(field.children().size());
        for (DatasetField child : field.children().values()) {
            writeWithoutDepthLimit(out, child);
        }
    }

    /** A struct of {@code depth} levels, so that the deepest value sits at {@code depth}. */
    private static DatasetField nested(int depth) {
        DatasetField field = DatasetField.value("f" + depth, DataType.LONG, true);
        for (int level = depth - 1; level >= 1; level--) {
            field = DatasetField.struct("f" + level, true, Map.of(field.name(), field));
        }
        return field;
    }

    private static DatasetField randomField(int depth) {
        String name = randomAlphaOfLength(5);
        if (depth == 1) {
            return DatasetField.value(name, randomFrom(DataType.LONG, DataType.KEYWORD, DataType.DOUBLE), randomBoolean());
        }
        return switch (between(0, 2)) {
            case 0 -> {
                Map<String, DatasetField> children = new HashMap<>();
                for (int i = 0; i < between(0, 3); i++) {
                    DatasetField child = randomField(depth - 1);
                    children.put(child.name(), child);
                }
                yield DatasetField.struct(name, randomBoolean(), children);
            }
            case 1 -> DatasetField.list(name, randomBoolean(), randomField(depth - 1));
            case 2 -> DatasetField.map(name, randomBoolean(), randomField(depth - 1), randomField(depth - 1));
            default -> throw new UnsupportedOperationException();
        };
    }

    private static DatasetField copy(DatasetField field) throws IOException {
        return read(write(out -> DatasetFieldSerialization.writeDatasetField(out, field)));
    }

    /**
     * A field's types are written through the string cache of a {@link PlanStreamOutput}, as a plan that carries one is, so
     * these go through the same pair of streams a plan does.
     */
    private static BytesReference write(CheckedConsumer<PlanStreamOutput, IOException> writer) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            writer.accept(new PlanStreamOutput(out, EsqlTestUtils.TEST_CFG));
            return out.bytes();
        }
    }

    private static DatasetField read(BytesReference bytes) throws IOException {
        StreamInput in = new NamedWriteableAwareStreamInput(bytes.streamInput(), SerializationTestUtils.writableRegistry());
        try (
            PlanStreamInput plan = new PlanStreamInput(
                in,
                in.namedWriteableRegistry(),
                EsqlTestUtils.TEST_CFG,
                new SerializationTestUtils.TestNameIdMapper()
            )
        ) {
            return DatasetFieldSerialization.readDatasetField(plan);
        }
    }
}
