/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.ByteBufferStreamInput;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Blocks whose multivalued positions hold {@code null} elements. Each case builds a block from a model, a list of rows
 * where a row is {@code null}, a single value, or a {@link List} of at least one element that may contain
 * {@code null}, and checks the block against the model.
 */
public class NullElementsBlockTests extends ESTestCase {

    private static final List<ElementType> TYPES = List.of(
        ElementType.INT,
        ElementType.LONG,
        ElementType.DOUBLE,
        ElementType.FLOAT,
        ElementType.BOOLEAN,
        ElementType.BYTES_REF
    );

    private final BlockFactory smallArrays = BlockFactoryTests.blockFactory(ByteSizeValue.ofGb(1));
    private final BlockFactory bigArrays = BlockFactory.builder(smallArrays.bigArrays())
        .breaker(smallArrays.breaker())
        .maxPrimitiveArraySize(1)
        .build();

    public void testRandom() {
        for (ElementType type : TYPES) {
            for (int i = 0; i < 20; i++) {
                List<Object> rows = randomRows(type, between(1, 50));
                checkAll(randomFrom(smallArrays, bigArrays), type, rows);
            }
        }
    }

    /** A builder whose only entry is one null element must not take the vector or constant branch. */
    public void testSingleSlotNullElement() {
        for (ElementType type : TYPES) {
            checkAll(smallArrays, type, rowsOf(listOf((Object) null)));
            checkAll(bigArrays, type, rowsOf(listOf((Object) null)));
            checkAll(smallArrays, type, rowsOf(randomValue(type), listOf((Object) null), randomValue(type)));
            checkAll(smallArrays, type, rowsOf(listOf(null, null), null, listOf((Object) null)));
        }
    }

    /** Cancelling an entry after a null element, then writing a real value into the reused slot. */
    public void testCancelAfterNullElement() {
        for (ElementType type : TYPES) {
            BlockFactory factory = randomFrom(smallArrays, bigArrays);
            Object value = randomValue(type);
            try (Block.Builder builder = type.newBlockBuilder(4, factory)) {
                builder.beginPositionEntry();
                append(builder, type, randomValue(type));
                builder.appendNullElement();
                ((AbstractBlockBuilder) builder).cancelPositionEntry();
                BlockUtils.appendValue(builder, value, type);
                try (Block block = builder.build()) {
                    assertThat(block.mayHaveNullElements(), equalTo(false));
                    assertThat(read(block), equalTo(rowsOf(value)));
                }
            }
            assertThat(factory.breaker().getUsed(), equalTo(0L));
        }
    }

    /** No ordering claim survives a null element, whether it was made before or after the element was appended. */
    public void testOrderingClaimIsDropped() {
        for (ElementType type : TYPES) {
            try (Block.Builder builder = type.newBlockBuilder(4, smallArrays)) {
                builder.mvOrdering(Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING);
                builder.beginPositionEntry();
                append(builder, type, randomValue(type));
                builder.appendNullElement();
                builder.endPositionEntry();
                builder.mvOrdering(Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING);
                try (Block block = builder.build()) {
                    assertThat(block.mvOrdering(), equalTo(Block.MvOrdering.UNORDERED));
                }
            }
        }
    }

    /** A lookup position gathering several value positions keeps each null element, including a leading one. */
    public void testLookupAcrossPositions() {
        for (ElementType type : TYPES) {
            Object v = randomValue(type);
            List<Object> rows = rowsOf(listOf((Object) null), listOf(v, null), listOf((Object) null));
            try (Block block = build(smallArrays, type, rows); IntBlock.Builder positions = smallArrays.newIntBlockBuilder(2)) {
                positions.beginPositionEntry().appendInt(0).appendInt(2).endPositionEntry();
                positions.beginPositionEntry().appendInt(0).appendInt(1).endPositionEntry();
                List<Object> lookedUp = new ArrayList<>();
                try (IntBlock p = positions.build(); var it = block.lookup(p, ByteSizeValue.ofKb(1))) {
                    while (it.hasNext()) {
                        try (Block page = it.next()) {
                            lookedUp.addAll(read(page));
                        }
                    }
                }
                assertThat(lookedUp, equalTo(rowsOf(listOf(null, null), listOf(null, v, null))));
            }
        }
        assertThat(smallArrays.breaker().getUsed(), equalTo(0L));
    }

    /** appendSlots copies part of a position: one value slot is a single value, one null slot is [null]. */
    public void testAppendSlotsSubRange() {
        for (ElementType type : TYPES) {
            Object v = randomValue(type);
            Object w = randomValue(type);
            try (Block block = build(smallArrays, type, rowsOf(listOf(v, null, w)))) {
                List<Object> got = new ArrayList<>();
                for (int[] range : new int[][] { { 0, 1 }, { 1, 1 }, { 0, 2 }, { 1, 2 } }) {
                    try (Block.Builder builder = type.newBlockBuilder(1, smallArrays)) {
                        switch (type) {
                            case INT -> ((IntBlock.Builder) builder).appendSlots((IntBlock) block, range[0], range[1]);
                            case LONG -> ((LongBlock.Builder) builder).appendSlots((LongBlock) block, range[0], range[1]);
                            case DOUBLE -> ((DoubleBlock.Builder) builder).appendSlots((DoubleBlock) block, range[0], range[1]);
                            case FLOAT -> ((FloatBlock.Builder) builder).appendSlots((FloatBlock) block, range[0], range[1]);
                            case BOOLEAN -> ((BooleanBlock.Builder) builder).appendSlots((BooleanBlock) block, range[0], range[1]);
                            case BYTES_REF -> ((BytesRefBlock.Builder) builder).appendSlots(
                                (BytesRefBlock) block,
                                range[0],
                                range[1],
                                new BytesRef()
                            );
                            default -> throw new AssertionError("unexpected " + type);
                        }
                        try (Block result = builder.build()) {
                            got.addAll(read(result));
                        }
                    }
                }
                assertThat(got, equalTo(rowsOf(v, listOf((Object) null), listOf(v, null), listOf(null, w))));
            }
        }
        assertThat(smallArrays.breaker().getUsed(), equalTo(0L));
    }

    /** Only the typed array builders support null elements; every other builder refuses rather than dropping it. */
    public void testOtherBuildersThrow() {
        try (Block.Builder builder = ElementType.NULL.newBlockBuilder(1, smallArrays)) {
            expectThrows(UnsupportedOperationException.class, builder::appendNullElement);
        }
    }

    public void testAppendNullElementOutsideEntryThrows() {
        for (ElementType type : TYPES) {
            try (Block.Builder builder = type.newBlockBuilder(1, smallArrays)) {
                expectThrows(IllegalStateException.class, builder::appendNullElement);
            }
        }
    }

    private void checkAll(BlockFactory factory, ElementType type, List<Object> rows) {
        boolean hasNullElements = rows.stream().anyMatch(r -> r instanceof List<?> l && l.contains(null));
        try (Block block = build(factory, type, rows)) {
            assertThat(read(block), equalTo(normalize(rows)));
            assertThat(block.mayHaveNullElements(), equalTo(hasNullElements));
            if (hasNullElements) {
                assertThat("a block with null elements is never a vector", block.asVector(), nullValue());
                assertThat(block.mvOrdering(), equalTo(Block.MvOrdering.UNORDERED));
            }
            int values = 0;
            for (int p = 0; p < rows.size(); p++) {
                Object row = rows.get(p);
                int nullElements = row instanceof List<?> l ? (int) l.stream().filter(e -> e == null).count() : 0;
                assertThat(block.nullElementCount(p), equalTo(nullElements));
                values += row == null ? 0 : row instanceof List<?> l ? l.size() - nullElements : 1;
            }
            assertThat(block.getTotalValueCount(), equalTo(values));

            List<Object> stripped = strip(rows);
            try (Block withoutNullElements = block.withoutNullElements(); Block expected = build(factory, type, stripped)) {
                assertThat(withoutNullElements.mayHaveNullElements(), equalTo(false));
                assertThat(read(withoutNullElements), equalTo(normalize(stripped)));
                assertThat(withoutNullElements, equalTo(expected));
            }

            try (Block expanded = block.expand()) {
                assertThat(expanded.mayHaveNullElements(), equalTo(false));
                assertThat(read(expanded), equalTo(expand(rows)));
            }

            try (Block same = build(factory, type, rows)) {
                assertThat(same, equalTo(block));
                assertThat(same.hashCode(), equalTo(block.hashCode()));
            }
            checkCopies(factory, block, rows);
            checkWire(factory, block, rows, hasNullElements);
            if (hasNullElements) {
                List<Object> placeholders = replaceNullElements(type, rows);
                try (Block other = build(factory, type, placeholders)) {
                    assertThat("a null element is not its placeholder value", other, not(equalTo(block)));
                }
            }
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    /** Every operation that rebuilds a block keeps null elements in place. */
    private void checkCopies(BlockFactory factory, Block block, List<Object> rows) {
        int n = rows.size();

        int[] positions = new int[between(0, n * 2)];
        List<Object> filtered = new ArrayList<>();
        for (int i = 0; i < positions.length; i++) {
            positions[i] = between(0, n - 1);
            filtered.add(rows.get(positions[i]));
        }
        try (Block result = block.filter(true, positions)) {
            assertThat("filter", read(result), equalTo(normalize(filtered)));
        }

        boolean[] keep = new boolean[n];
        List<Object> masked = new ArrayList<>();
        for (int p = 0; p < n; p++) {
            keep[p] = randomBoolean();
            masked.add(keep[p] ? rows.get(p) : null);
        }
        try (BooleanVector mask = factory.newBooleanArrayVector(keep, n); Block result = block.keepMask(mask)) {
            assertThat("keepMask", read(result), equalTo(normalize(masked)));
        }

        int begin = between(0, n);
        int end = between(begin, n);
        try (Block result = block.slice(begin, end)) {
            assertThat("slice", read(result), equalTo(normalize(rows.subList(begin, end))));
        }

        try (Block result = block.deepCopy(factory)) {
            assertThat("deepCopy", read(result), equalTo(normalize(rows)));
        }

        try (Block.Builder builder = block.elementType().newBlockBuilder(n, factory)) {
            builder.copyFrom(block, 0, n);
            try (Block result = builder.build()) {
                assertThat("copyFrom", read(result), equalTo(normalize(rows)));
            }
        }

        int[] before = new int[between(1, 5)];
        for (int i = 0; i < before.length; i++) {
            before[i] = between(0, n);
        }
        Arrays.sort(before);
        List<Object> withNulls = new ArrayList<>();
        int b = 0;
        for (int p = 0; p <= n; p++) {
            while (b < before.length && before[b] == p) {
                withNulls.add(null);
                b++;
            }
            if (p < n) {
                withNulls.add(rows.get(p));
            }
        }
        try (IntVector beforeVector = factory.newIntArrayVector(before, before.length); Block result = block.insertNulls(beforeVector)) {
            assertThat("insertNulls", read(result), equalTo(normalize(withNulls)));
        }

        int[] lookupPositions = new int[between(1, n * 2)];
        List<Object> looked = new ArrayList<>();
        for (int i = 0; i < lookupPositions.length; i++) {
            lookupPositions[i] = between(0, n + 1);
            looked.add(lookupPositions[i] < n ? rows.get(lookupPositions[i]) : null);
        }
        List<Object> lookedUp = new ArrayList<>();
        try (
            IntBlock positionsBlock = factory.newIntArrayVector(lookupPositions, lookupPositions.length).asBlock();
            var it = block.lookup(positionsBlock, ByteSizeValue.ofBytes(between(1, 1024)))
        ) {
            while (it.hasNext()) {
                try (Block page = it.next()) {
                    lookedUp.addAll(read(page));
                }
            }
        }
        assertThat("lookup", lookedUp, equalTo(normalize(looked)));
    }

    /** Round trip keeps null elements; a node too old to read them is refused rather than handed a stripped block. */
    private void checkWire(BlockFactory factory, Block block, List<Object> rows, boolean hasNullElements) {
        if (hasNullElements == false) {
            // Blocks without null elements take the existing serialization paths, which their own tests cover.
            return;
        }
        try (Block copy = roundTrip(factory, block, TransportVersion.current())) {
            assertThat("wire", read(copy), equalTo(normalize(rows)));
            assertThat(copy, equalTo(block));
        }
        TransportVersion old = TransportVersionUtils.randomVersionNotSupporting(Block.ESQL_MV_NULL_ELEMENTS);
        expectThrows(IllegalStateException.class, () -> roundTrip(factory, block, old).close());
    }

    private static Block roundTrip(BlockFactory factory, Block block, TransportVersion version) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            Block.writeTypedBlock(block, out);
            try (BlockStreamInput in = new BlockStreamInput(ByteBufferStreamInput.wrap(BytesReference.toBytes(out.bytes())), factory)) {
                in.setTransportVersion(version);
                return Block.readTypedBlock(in);
            }
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static Block build(BlockFactory factory, ElementType type, List<Object> rows) {
        try (Block.Builder builder = type.newBlockBuilder(randomBoolean() ? rows.size() : 1, factory)) {
            for (Object row : rows) {
                if (row instanceof List<?> list) {
                    builder.beginPositionEntry();
                    for (Object e : list) {
                        if (e == null) {
                            builder.appendNullElement();
                        } else {
                            append(builder, type, e);
                        }
                    }
                    builder.endPositionEntry();
                } else {
                    BlockUtils.appendValue(builder, row, type);
                }
            }
            return builder.build();
        }
    }

    private static void append(Block.Builder builder, ElementType type, Object value) {
        BlockUtils.appendValue(builder, value, type);
    }

    /** Reads a block back into the model's shape: one non-null slot is a single value, anything else a list. */
    private static List<Object> read(Block block) {
        List<Object> rows = new ArrayList<>();
        for (int p = 0; p < block.getPositionCount(); p++) {
            if (block.isNull(p)) {
                rows.add(null);
                continue;
            }
            int first = block.getFirstValueIndex(p);
            int count = block.getValueCount(p);
            if (count == 1 && block.isNullElement(first) == false) {
                rows.add(value(block, first));
                continue;
            }
            List<Object> list = new ArrayList<>();
            for (int i = first; i < first + count; i++) {
                list.add(block.isNullElement(i) ? null : value(block, i));
            }
            rows.add(list);
        }
        return rows;
    }

    private static Object value(Block block, int i) {
        return switch (block.elementType()) {
            case INT -> ((IntBlock) block).getInt(i);
            case LONG -> ((LongBlock) block).getLong(i);
            case DOUBLE -> ((DoubleBlock) block).getDouble(i);
            case FLOAT -> ((FloatBlock) block).getFloat(i);
            case BOOLEAN -> ((BooleanBlock) block).getBoolean(i);
            case BYTES_REF -> BytesRef.deepCopyOf(((BytesRefBlock) block).getBytesRef(i, new BytesRef()));
            default -> throw new AssertionError("unexpected " + block.elementType());
        };
    }

    /** The model as a block reads back: a one-element list holding a value is that value. */
    private static List<Object> normalize(List<Object> rows) {
        List<Object> out = new ArrayList<>();
        for (Object row : rows) {
            out.add(row instanceof List<?> l && l.size() == 1 && l.get(0) != null ? l.get(0) : row);
        }
        return out;
    }

    /** The model with null elements dropped: no values left is null, one value left is that value. */
    private static List<Object> strip(List<Object> rows) {
        List<Object> out = new ArrayList<>();
        for (Object row : rows) {
            if (row instanceof List<?> l) {
                List<Object> kept = new ArrayList<>(l.stream().filter(e -> e != null).toList());
                out.add(kept.isEmpty() ? null : kept.size() == 1 ? kept.get(0) : kept);
            } else {
                out.add(row);
            }
        }
        return out;
    }

    /** Every slot becomes a row; a null element becomes a null row. */
    private static List<Object> expand(List<Object> rows) {
        List<Object> out = new ArrayList<>();
        for (Object row : rows) {
            if (row instanceof List<?> l) {
                out.addAll(l);
            } else {
                out.add(row);
            }
        }
        return out;
    }

    private static List<Object> replaceNullElements(ElementType type, List<Object> rows) {
        Object placeholder = switch (type) {
            case INT -> 0;
            case LONG -> 0L;
            case DOUBLE -> 0.0;
            case FLOAT -> 0.0f;
            case BOOLEAN -> false;
            case BYTES_REF -> new BytesRef();
            default -> throw new AssertionError("unexpected " + type);
        };
        List<Object> out = new ArrayList<>();
        for (Object row : rows) {
            if (row instanceof List<?> l) {
                out.add(new ArrayList<>(l.stream().map(e -> e == null ? placeholder : e).toList()));
            } else {
                out.add(row);
            }
        }
        return out;
    }

    private static List<Object> randomRows(ElementType type, int count) {
        List<Object> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(switch (between(0, 3)) {
                case 0 -> null;
                case 1 -> randomValue(type);
                default -> {
                    List<Object> list = new ArrayList<>();
                    int size = between(1, 5);
                    for (int e = 0; e < size; e++) {
                        list.add(randomBoolean() ? null : randomValue(type));
                    }
                    yield list;
                }
            });
        }
        return rows;
    }

    private static Object randomValue(ElementType type) {
        return switch (type) {
            case INT -> randomInt();
            case LONG -> randomLong();
            case DOUBLE -> randomDouble();
            case FLOAT -> randomFloat();
            case BOOLEAN -> randomBoolean();
            case BYTES_REF -> new BytesRef(randomAlphaOfLength(between(0, 5)));
            default -> throw new AssertionError("unexpected " + type);
        };
    }

    private static List<Object> rowsOf(Object... rows) {
        return new ArrayList<>(Arrays.asList(rows));
    }

    private static List<Object> listOf(Object... elements) {
        return new ArrayList<>(Arrays.asList(elements));
    }
}
