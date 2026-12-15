/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.util.Text;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.junit.After;
import org.junit.AfterClass;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.function.BiConsumer;

/**
 * Checks that the Arrow output of a column doesn't depend on the {@link Block} implementation that holds its data.
 * <p>
 * The block implementations behind a column differ a lot: dense vectors on an array or on {@code BigArrays}, array blocks with
 * null masks and multivalue offsets, constants, ordinal dictionaries, and blocks that are the result of filtering. The Arrow
 * formatters can read each of them through the generic {@code Block} API, and can be optimized for some of them. These tests
 * encode the same logical rows through every implementation, decode the Arrow stream, and compare with the logical rows, so that
 * such an optimization can't change what a client reads.
 * <p>
 * Rows are logical values: {@code null}, a scalar, or a list of at least two scalars. Arrow decides per column, not per page,
 * whether to encode lists, so a column of single values may be decoded as lists of one value. Both sides are normalized to make
 * that difference invisible, since which encoding is chosen is not what is checked here.
 */
public class ArrowBlockImplementationsTests extends ESTestCase {

    private static final RootAllocator ALLOCATOR = new RootAllocator();

    private final MockBigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), ByteSizeValue.ofGb(1));
    private final BlockFactory blockFactory = BlockFactory.builder(bigArrays).build();
    /** Moves blocks to {@code BigArrays} as soon as they hold a few values, which is otherwise only done for huge blocks. */
    private final BlockFactory bigArrayFactory = BlockFactory.builder(bigArrays).maxPrimitiveArraySize(64).build();

    @After
    public void assertBreakersClean() {
        assertEquals(0L, blockFactory.breaker().getUsed());
        assertEquals(0L, bigArrayFactory.breaker().getUsed());
    }

    @AfterClass
    public static void closeAllocator() {
        ALLOCATOR.close();
    }

    /** How the rows of a column are distributed between nulls, single and multiple values. */
    private enum Shape {
        DENSE,
        NULLS,
        MULTI,
        ALL_NULL,
        CONSTANT
    }

    /** Ways to hold a column's rows in a block. */
    private enum Impl {
        /** What a block builder returns: a vector block when there are only single values, an array block otherwise. */
        BUILDER,
        /** Same as {@link #BUILDER}, with a factory that uses {@code BigArrays} for the values. */
        BIG_ARRAY,
        /** The result of {@link Block#filter}, which copies the selected positions out of a bigger block. */
        FILTERED,
        /** A constant block, only for {@link Shape#CONSTANT}. */
        CONSTANT,
        /** A dictionary and ordinals, as read from a keyword field. Only for keywords, and only for {@link Shape#DENSE}. */
        ORDINALS,
        /** A constant null block, only for {@link Shape#ALL_NULL}. */
        NULL_BLOCK
    }

    /** What is specific to the type of a column. */
    private abstract static class TypeOps {
        final String name;
        final DataType dataType;

        TypeOps(String name, DataType dataType) {
            this.name = name;
            this.dataType = dataType;
        }

        abstract Object randomValue();

        abstract Block.Builder newBuilder(BlockFactory factory, int positions);

        abstract void append(Block.Builder builder, Object value);

        abstract Block constant(BlockFactory factory, Object value, int positions);

        /** Converts a value read from an Arrow vector to the logical value it was built from. */
        Object fromArrow(Object value) {
            return value;
        }
    }

    private static final List<TypeOps> TYPES = List.of(new TypeOps("long", DataType.LONG) {
        @Override
        Object randomValue() {
            return randomLong();
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newLongBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((LongBlock.Builder) builder).appendLong((Long) value);
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantLongBlockWith((Long) value, positions);
        }
    }, new TypeOps("datetime", DataType.DATETIME) {
        @Override
        Object randomValue() {
            return randomLong();
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newLongBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((LongBlock.Builder) builder).appendLong((Long) value);
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantLongBlockWith((Long) value, positions);
        }

        /** Arrow's timestamp vectors return a {@link LocalDateTime}, whereas blocks hold epoch milliseconds. */
        @Override
        Object fromArrow(Object value) {
            return ((LocalDateTime) value).toInstant(ZoneOffset.UTC).toEpochMilli();
        }
    }, new TypeOps("unsigned_long", DataType.UNSIGNED_LONG) {
        @Override
        Object randomValue() {
            return randomLong();
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newLongBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((LongBlock.Builder) builder).appendLong((Long) value);
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantLongBlockWith((Long) value, positions);
        }

        /** Blocks store unsigned longs with the sign bit flipped, whereas Arrow's {@code UInt64} holds the plain bits. */
        @Override
        Object fromArrow(Object value) {
            return (Long) value ^ NumericUtils.TWOS_COMPLEMENT_BITMASK;
        }
    }, new TypeOps("integer", DataType.INTEGER) {
        @Override
        Object randomValue() {
            return randomInt();
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newIntBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((IntBlock.Builder) builder).appendInt((Integer) value);
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantIntBlockWith((Integer) value, positions);
        }
    }, new TypeOps("double", DataType.DOUBLE) {
        @Override
        Object randomValue() {
            return randomBoolean() ? randomDouble() : randomFrom(0.0, -0.0, Double.MAX_VALUE, Double.MIN_VALUE, Double.POSITIVE_INFINITY);
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newDoubleBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((DoubleBlock.Builder) builder).appendDouble((Double) value);
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantDoubleBlockWith((Double) value, positions);
        }
    }, new TypeOps("boolean", DataType.BOOLEAN) {
        @Override
        Object randomValue() {
            return randomBoolean();
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newBooleanBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((BooleanBlock.Builder) builder).appendBoolean((Boolean) value);
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantBooleanBlockWith((Boolean) value, positions);
        }
    }, new TypeOps("ip", DataType.IP) {
        /**
         * Rows hold the 16 bytes of an address as hex. Half of the addresses are IPv4-mapped, which Arrow shortens to 4 bytes, and
         * some differ from a mapped address by a single byte, to check that only exact matches are shortened.
         */
        @Override
        Object randomValue() {
            byte[] address = new byte[16];
            if (randomInt(3) == 2) {
                random().nextBytes(address);
            } else {
                address[10] = (byte) 0xff;
                address[11] = (byte) 0xff;
                for (int i = 12; i < 16; i++) {
                    address[i] = (byte) randomInt(255);
                }
                if (randomInt(3) == 3) {
                    address[randomInt(11)] ^= (byte) (1 << randomInt(7));
                }
            }
            return HexFormat.of().formatHex(address);
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newBytesRefBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(HexFormat.of().parseHex((String) value)));
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantBytesRefBlockWith(new BytesRef(HexFormat.of().parseHex((String) value)), positions);
        }

        /** Arrow has 4 bytes for IPv4 addresses, and 16 bytes for the others. */
        @Override
        Object fromArrow(Object value) {
            byte[] bytes = (byte[]) value;
            if (bytes.length == 4) {
                byte[] mapped = new byte[16];
                mapped[10] = (byte) 0xff;
                mapped[11] = (byte) 0xff;
                System.arraycopy(bytes, 0, mapped, 12, 4);
                bytes = mapped;
            }
            return HexFormat.of().formatHex(bytes);
        }
    }, new TypeOps("keyword", DataType.KEYWORD) {
        @Override
        Object randomValue() {
            return randomAlphaOfLengthBetween(0, 40);
        }

        @Override
        Block.Builder newBuilder(BlockFactory factory, int positions) {
            return factory.newBytesRefBlockBuilder(positions);
        }

        @Override
        void append(Block.Builder builder, Object value) {
            ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef((String) value));
        }

        @Override
        Block constant(BlockFactory factory, Object value, int positions) {
            return factory.newConstantBytesRefBlockWith(new BytesRef((String) value), positions);
        }

        @Override
        Object fromArrow(Object value) {
            return value instanceof Text text ? text.toString() : value;
        }
    });

    public void testBuilder() throws IOException {
        for (TypeOps type : TYPES) {
            for (Shape shape : List.of(Shape.DENSE, Shape.NULLS, Shape.MULTI)) {
                check(type, shape, Impl.BUILDER);
            }
        }
    }

    public void testBigArray() throws IOException {
        for (TypeOps type : TYPES) {
            for (Shape shape : List.of(Shape.DENSE, Shape.NULLS, Shape.MULTI)) {
                check(type, shape, Impl.BIG_ARRAY);
            }
        }
    }

    public void testFiltered() throws IOException {
        for (TypeOps type : TYPES) {
            for (Shape shape : List.of(Shape.DENSE, Shape.NULLS, Shape.MULTI)) {
                check(type, shape, Impl.FILTERED);
            }
        }
    }

    public void testConstant() throws IOException {
        for (TypeOps type : TYPES) {
            check(type, Shape.CONSTANT, Impl.CONSTANT);
        }
    }

    public void testAllNull() throws IOException {
        for (TypeOps type : TYPES) {
            check(type, Shape.ALL_NULL, Impl.NULL_BLOCK);
        }
    }

    public void testOrdinals() throws IOException {
        TypeOps keyword = TYPES.get(TYPES.size() - 1);
        assertEquals("keyword", keyword.name);
        check(keyword, Shape.DENSE, Impl.ORDINALS);
    }

    /**
     * Pages of the same column can be held by different implementations, e.g. when a query reads from several shards or
     * operators, so one stream has to mix them.
     */
    public void testMixedImplementationsInOneStream() throws IOException {
        for (TypeOps type : TYPES) {
            for (Shape shape : List.of(Shape.DENSE, Shape.NULLS, Shape.MULTI)) {
                List<Impl> impls = new ArrayList<>(List.of(Impl.BUILDER, Impl.BIG_ARRAY, Impl.FILTERED));
                impls.add(Impl.NULL_BLOCK);
                impls.add(Impl.CONSTANT);
                if (type.name.equals("keyword") && shape == Shape.DENSE) {
                    impls.add(Impl.ORDINALS);
                }
                List<List<Object>> expected = new ArrayList<>();
                List<Page> pages = new ArrayList<>();
                try {
                    for (Impl impl : impls) {
                        Shape pageShape = switch (impl) {
                            case CONSTANT -> Shape.CONSTANT;
                            case NULL_BLOCK -> Shape.ALL_NULL;
                            case BUILDER, BIG_ARRAY, FILTERED, ORDINALS -> shape;
                        };
                        List<Object> rows = rows(type, pageShape, randomIntBetween(1, 150));
                        expected.add(rows);
                        pages.add(new Page(block(type, impl, rows)));
                    }
                    assertEquals(expected, decode(type, pages));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    public void testSizesAroundBitmapBoundaries() throws IOException {
        for (TypeOps type : TYPES) {
            for (int size : new int[] { 1, 7, 8, 9, 63, 64, 65, 127, 128, 129, 1000 }) {
                for (Shape shape : List.of(Shape.DENSE, Shape.NULLS, Shape.MULTI)) {
                    for (Impl impl : List.of(Impl.BUILDER, Impl.BIG_ARRAY)) {
                        check(type, shape, impl, size);
                    }
                }
            }
        }
    }

    private void check(TypeOps type, Shape shape, Impl impl) throws IOException {
        check(type, shape, impl, randomFrom(1, 8, 9, 64, 65, 300));
    }

    private void check(TypeOps type, Shape shape, Impl impl, int size) throws IOException {
        List<Object> rows = rows(type, shape, size);
        Page page = new Page(block(type, impl, rows));
        try {
            List<List<Object>> decoded = decode(type, List.of(page));
            assertEquals(type.name + " " + shape + " " + impl + " [" + size + "]", List.of(rows), decoded);
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * The logical rows of a column: {@code null}, a scalar, or a list of two or more values. A multivalued position with
     * a single value is a scalar.
     */
    private List<Object> rows(TypeOps type, Shape shape, int size) {
        List<Object> rows = new ArrayList<>(size);
        Object constant = type.randomValue();
        for (int i = 0; i < size; i++) {
            rows.add(switch (shape) {
                case DENSE -> type.randomValue();
                case NULLS -> randomInt(3) == 0 ? null : type.randomValue();
                case MULTI -> {
                    if (randomInt(5) == 0) {
                        yield null;
                    }
                    int values = randomIntBetween(1, 4);
                    if (values == 1) {
                        yield type.randomValue();
                    }
                    List<Object> list = new ArrayList<>(values);
                    for (int v = 0; v < values; v++) {
                        list.add(type.randomValue());
                    }
                    yield list;
                }
                case ALL_NULL -> null;
                case CONSTANT -> constant;
            });
        }
        return rows;
    }

    private Block block(TypeOps type, Impl impl, List<Object> rows) {
        return switch (impl) {
            case BUILDER -> build(blockFactory, type, rows);
            case BIG_ARRAY -> build(bigArrayFactory, type, rows);
            case FILTERED -> {
                // Surround every row with rows that the filter has to drop.
                List<Object> wide = new ArrayList<>();
                int[] positions = new int[rows.size()];
                for (int i = 0; i < rows.size(); i++) {
                    wide.add(type.randomValue());
                    positions[i] = wide.size();
                    wide.add(rows.get(i));
                }
                wide.add(type.randomValue());
                try (Block all = build(blockFactory, type, wide)) {
                    yield all.filter(false, positions);
                }
            }
            case CONSTANT -> {
                Object value = rows.get(0);
                assertTrue(rows.stream().allMatch(value::equals));
                yield type.constant(blockFactory, value, rows.size());
            }
            case NULL_BLOCK -> blockFactory.newConstantNullBlock(rows.size());
            case ORDINALS -> ordinals(rows);
        };
    }

    private Block build(BlockFactory factory, TypeOps type, List<Object> rows) {
        try (Block.Builder builder = type.newBuilder(factory, rows.size())) {
            append(builder, type::append, rows);
            return builder.build();
        }
    }

    private static void append(Block.Builder builder, BiConsumer<Block.Builder, Object> appendValue, List<Object> rows) {
        for (Object row : rows) {
            if (row == null) {
                builder.appendNull();
            } else if (row instanceof List<?> values) {
                builder.beginPositionEntry();
                for (Object value : values) {
                    appendValue.accept(builder, value);
                }
                builder.endPositionEntry();
            } else {
                appendValue.accept(builder, row);
            }
        }
    }

    /** Distinct values go in a dictionary and rows point to it, the way a keyword field is read from Lucene. */
    private Block ordinals(List<Object> rows) {
        List<String> dictionary = new ArrayList<>();
        int[] ordinals = new int[rows.size()];
        for (int i = 0; i < ordinals.length; i++) {
            String value = (String) rows.get(i);
            int ordinal = dictionary.indexOf(value);
            if (ordinal < 0) {
                ordinal = dictionary.size();
                dictionary.add(value);
            }
            ordinals[i] = ordinal;
        }
        BytesRefVector values;
        try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(dictionary.size())) {
            for (String value : dictionary) {
                builder.appendBytesRef(new BytesRef(value));
            }
            values = builder.build();
        }
        IntVector ordinalVector = blockFactory.newIntArrayVector(ordinals, ordinals.length);
        return new OrdinalBytesRefVector(ordinalVector, values).asBlock();
    }

    /** Encodes the column as Arrow, reads it back, and returns the logical rows of each page. */
    private List<List<Object>> decode(TypeOps type, List<Page> pages) throws IOException {
        ArrowResponse response = new ArrowResponse(List.of(new ArrowResponse.Column(type.dataType, "col")), pages);
        List<ReleasableBytesReference> chunks = new ArrayList<>();
        try {
            while (response.isPartComplete() == false) {
                chunks.add(response.encodeChunk(1500, bigArrays.bytesRefRecycler()));
            }
            BytesReference bytes = CompositeBytesReference.of(chunks.toArray(BytesReference[]::new));
            List<List<Object>> result = new ArrayList<>();
            try (ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR)) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                while (reader.loadNextBatch()) {
                    FieldVector vector = root.getVector("col");
                    List<Object> rows = new ArrayList<>(root.getRowCount());
                    for (int i = 0; i < root.getRowCount(); i++) {
                        rows.add(vector.isNull(i) ? null : normalize(type, vector.getObject(i)));
                    }
                    result.add(rows);
                }
            }
            return result;
        } finally {
            Releasables.close(chunks);
            response.close();
        }
    }

    /** Lists of a single value are the same as the value, see the class comment. */
    private static Object normalize(TypeOps type, Object arrowValue) {
        if (arrowValue instanceof List<?> list) {
            List<Object> values = new ArrayList<>(list.size());
            for (Object value : list) {
                values.add(type.fromArrow(value));
            }
            return values.size() == 1 ? values.get(0) : values;
        }
        return type.fromArrow(arrowValue);
    }
}
