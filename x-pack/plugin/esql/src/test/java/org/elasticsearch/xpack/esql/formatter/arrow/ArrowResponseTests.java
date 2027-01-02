/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.NullVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;
import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlock;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder.DoubleRange;
import org.elasticsearch.compute.data.ExponentialHistogramArrayBlock;
import org.elasticsearch.compute.data.ExponentialHistogramBlock;
import org.elasticsearch.compute.data.ExponentialHistogramScratch;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlock;
import org.elasticsearch.compute.data.LongRangeBlockBuilder.LongRange;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestArrayBlock;
import org.elasticsearch.compute.data.TDigestBlock;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.exponentialhistogram.BucketIterator;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramCircuitBreaker;
import org.elasticsearch.exponentialhistogram.ZeroBucket;
import org.elasticsearch.geo.GeometryTestUtils;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.utils.StandardValidator;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.analytics.mapper.EncodedTDigest;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.versionfield.Version;
import org.junit.After;
import org.junit.AfterClass;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

public class ArrowResponseTests extends ESTestCase {

    private static final RootAllocator ALLOCATOR = new RootAllocator();

    private final MockBigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), ByteSizeValue.ofGb(1));
    private final BlockFactory blockFactory = BlockFactory.builder(bigArrays).build();

    @After
    public void assertBreakerClean() {
        assertEquals(0L, blockFactory.breaker().getUsed());
    }

    @AfterClass
    public static void afterClass() throws Exception {
        ALLOCATOR.close();
        ArrowDocsSupport.renderDocs();
    }

    // ---------------------------------------------------------------------------------------------
    // Value creation, getters for ESQL and Arrow

    static final ValueType INTEGER_VALUES = new ValueTypeImpl<IntBlock.Builder, IntBlock, IntVector>(
        "integer",
        factory -> factory.newIntBlockBuilder(0),
        block -> block.appendInt(randomInt()),
        (block, i, scratch) -> block.getInt(i),
        IntVector::get
    );

    static final ValueType LONG_VALUES = new ValueTypeImpl<LongBlock.Builder, LongBlock, BigIntVector>(
        "long",
        factory -> factory.newLongBlockBuilder(0),
        block -> block.appendLong(randomLong()),
        (block, i, scratch) -> block.getLong(i),
        BigIntVector::get
    );

    /**
     * Unsigned long blocks with the sign bit flipped, used for {@link DataType#UNSIGNED_LONG}.
     */
    static final ValueType ULONG_FLIPPED_SIGN_VALUES = new ValueTypeImpl<LongBlock.Builder, LongBlock, UInt8Vector>(
        "ulong_flipped_sign",
        factory -> factory.newLongBlockBuilder(0),
        block -> block.appendLong(randomLong()),
        // Blocks store unsigned longs with the sign bit flipped
        (block, i, scratch) -> block.getLong(i) ^ NumericUtils.TWOS_COMPLEMENT_BITMASK,
        UInt8Vector::get
    );

    /**
     * Long blocks holding raw unsigned 64-bit values, with no sign bit flipping, as done for {@link DataType#GEOHASH} cell ids.
     */
    static final ValueType ULONG_VALUES = new ValueTypeImpl<LongBlock.Builder, LongBlock, UInt8Vector>(
        "ulong",
        factory -> factory.newLongBlockBuilder(0),
        block -> block.appendLong(randomLong()),
        (block, i, scratch) -> block.getLong(i),
        UInt8Vector::get
    );

    static final ValueType DATE_VALUES = new ValueTypeImpl<LongBlock.Builder, LongBlock, TimeStampMilliVector>(
        "date",
        factory -> factory.newLongBlockBuilder(0),
        block -> block.appendLong(randomLong()),
        (block, i, scratch) -> block.getLong(i),
        TimeStampMilliVector::get
    );

    static final ValueType DATE_NANOS_VALUES = new ValueTypeImpl<LongBlock.Builder, LongBlock, TimeStampNanoVector>(
        "date_nano",
        factory -> factory.newLongBlockBuilder(0),
        block -> block.appendLong(randomLong()),
        (block, i, scratch) -> block.getLong(i),
        TimeStampNanoVector::get
    );

    static final ValueType DOUBLE_VALUES = new ValueTypeImpl<DoubleBlock.Builder, DoubleBlock, Float8Vector>(
        "double",
        factory -> factory.newDoubleBlockBuilder(0),
        block -> block.appendDouble(randomDouble()),
        (block, i, scratch) -> block.getDouble(i),
        Float8Vector::get
    );

    static final ValueType DENSE_VECTOR_VALUES = new ValueTypeImpl<FloatBlock.Builder, FloatBlock, Float4Vector>(
        "dense_vector",
        factory -> factory.newFloatBlockBuilder(0),
        block -> block.appendFloat(randomFloat()),
        (block, i, scratch) -> block.getFloat(i),
        Float4Vector::get
    );

    static final ValueType BOOLEAN_VALUES = new ValueTypeImpl<BooleanBlock.Builder, BooleanBlock, BitVector>(
        "boolean",
        factory -> factory.newBooleanBlockBuilder(0),
        block -> block.appendBoolean(randomBoolean()),
        (b, i, s) -> b.getBoolean(i),
        (v, i) -> v.get(i) != 0 // Arrow's BitVector returns 0 or 1
    );

    static final ValueType TEXT_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarCharVector>(
        "text",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> block.appendBytesRef(new BytesRef(randomUnicodeOfLengthBetween(1, 20))),
        (b, i, s) -> b.getBytesRef(i, s).utf8ToString(),
        (v, i) -> new String(v.get(i), StandardCharsets.UTF_8)
    );

    static final ValueType SOURCE_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarCharVector>(
        "source",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> block.appendBytesRef(new BytesRef("{\"foo\": " + randomIntBetween(-42, 42) + "}")),
        (b, i, s) -> b.getBytesRef(i, s).utf8ToString(),
        (v, i) -> new String(v.get(i), StandardCharsets.UTF_8),
        metadata -> {
            assertEquals("arrow.json", metadata.get("ARROW:extension:name"));
            assertEquals("", metadata.get("ARROW:extension:metadata"));
        }
    );

    static final ValueType FLATTENED_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarCharVector>(
        "flattened",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> block.appendBytesRef(new BytesRef("{\"foo\": " + randomIntBetween(-42, 42) + "}")),
        (b, i, s) -> b.getBytesRef(i, s).utf8ToString(),
        (v, i) -> new String(v.get(i), StandardCharsets.UTF_8),
        metadata -> {
            assertEquals("arrow.json", metadata.get("ARROW:extension:name"));
            assertEquals("", metadata.get("ARROW:extension:metadata"));
        }
    );

    /** The json array of one nested object with a {@code long} field {@code n}, as the coordinator writes it. */
    static final ValueType NESTED_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarCharVector>(
        "nested",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> block.appendBytesRef(new BytesRef("[{\"n\":" + randomIntBetween(-42, 42) + "}]")),
        (b, i, s) -> b.getBytesRef(i, s).utf8ToString(),
        (v, i) -> new String(v.get(i), StandardCharsets.UTF_8),
        metadata -> {
            assertEquals("arrow.json", metadata.get("ARROW:extension:name"));
            assertEquals("", metadata.get("ARROW:extension:metadata"));
        }
    );

    /**
     * Expected Arrow value of an IP: IPv4-mapped IPv6 addresses are shortened to their 4 bytes.
     * See https://datatracker.ietf.org/doc/html/rfc4291#section-2.5.5.2
     */
    private static BytesRef shortenIpV4Addresses(BytesRef value) {
        if (value.length == 16) {
            boolean isIpV4 = true;
            for (int i = 0; i < 10; i++) {
                isIpV4 &= value.bytes[value.offset + i] == 0;
            }
            isIpV4 &= value.bytes[value.offset + 10] == (byte) 0xFF && value.bytes[value.offset + 11] == (byte) 0xFF;
            if (isIpV4) {
                return new BytesRef(value.bytes, value.offset + 12, 4);
            }
        }
        return value;
    }

    static final ValueType IP_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarBinaryVector>(
        "ip",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> {
            byte[] addr = InetAddressPoint.encode(randomIp(randomBoolean()));
            assertEquals(16, addr.length); // Make sure all is ipv6-mapped
            block.appendBytesRef(new BytesRef(addr));
        },
        (b, i, s) -> shortenIpV4Addresses(b.getBytesRef(i, s)),
        (v, i) -> new BytesRef(v.get(i))
    );

    static final ValueType BINARY_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarBinaryVector>(
        "binary",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> block.appendBytesRef(new BytesRef(randomByteArrayOfLength(randomIntBetween(1, 100)))),
        BytesRefBlock::getBytesRef,
        (v, i) -> new BytesRef(v.get(i))
    );

    /**
     * Random points or shapes encoded as WKB, as found in ES|QL geo blocks. Values read back from Arrow are
     * checked to be valid WKB, and the field is checked to be tagged with the {@code geoarrow.wkb} extension type.
     *
     * Geo types must declare a CRS, cartesian types must not. Point types get points, shape types get any kind of geometry.
     */
    static ValueType wkbValues(DataType type) {
        boolean geographic = switch (type) {
            case GEO_POINT, GEO_SHAPE -> true;
            case CARTESIAN_POINT, CARTESIAN_SHAPE -> false;
            default -> throw new IllegalArgumentException("Not a WKB geometry type: " + type);
        };
        boolean point = DataType.isSpatialPoint(type);
        return new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarBinaryVector>(
            "wkb",
            factory -> factory.newBytesRefBlockBuilder(0),
            block -> block.appendBytesRef(randomWkb(point)),
            BytesRefBlock::getBytesRef,
            (v, i) -> {
                byte[] wkb = v.get(i);
                // Fails if this isn't valid WKB
                WellKnownBinary.fromWKB(StandardValidator.instance(true), false, wkb);
                return new BytesRef(wkb);
            },
            metadata -> {
                assertEquals("geoarrow.wkb", metadata.get("ARROW:extension:name"));
                String extensionMetadata = metadata.get("ARROW:extension:metadata");
                if (geographic) {
                    assertEquals("{\"crs\":\"OGC:CRS84\",\"crs_type\":\"authority_code\"}", extensionMetadata);
                } else {
                    assertNull(extensionMetadata);
                }
            }
        );
    }

    static final ValueType GEO_POINT_VALUES = wkbValues(DataType.GEO_POINT);
    static final ValueType GEO_SHAPE_VALUES = wkbValues(DataType.GEO_SHAPE);
    static final ValueType CARTESIAN_POINT_VALUES = wkbValues(DataType.CARTESIAN_POINT);
    static final ValueType CARTESIAN_SHAPE_VALUES = wkbValues(DataType.CARTESIAN_SHAPE);

    private static BytesRef randomWkb(boolean point) {
        boolean hasAlt = randomBoolean();
        // Circles are not supported by WKB.
        Geometry geometry = point ? GeometryTestUtils.randomPoint(hasAlt) : GeometryTestUtils.randomGeometryWithoutCircle(hasAlt, 20);
        return new BytesRef(WellKnownBinary.toWKB(geometry, ByteOrder.LITTLE_ENDIAN));
    }

    static final ValueType VERSION_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, VarCharVector>(
        "version",
        factory -> factory.newBytesRefBlockBuilder(0),
        block -> block.appendBytesRef(new Version(between(0, 100) + "." + between(0, 100) + "." + between(0, 100)).toBytesRef()),
        (b, i, s) -> new Version(b.getBytesRef(i, s)).toString(),
        (v, i) -> new String(v.get(i), StandardCharsets.UTF_8)
    );

    static final ValueType NULL_VALUES = new ValueTypeImpl<Block.Builder, Block, FieldVector>(
        "null",
        factory -> factory.newBytesRefBlockBuilder(0),
        Block.Builder::appendNull,
        (b, i, s) -> b.isNull(i) ? null : "non-null in block",
        (v, i) -> v.isNull(i) ? null : "non-null in vector"
    );

    // DATE_RANGE: struct with "from" and "to" timestamp[ms] children.
    static final ValueType DATE_RANGE_VALUES = new ValueTypeImpl<LongRangeBlock.Builder, LongRangeBlock, StructVector>(
        "date_range",
        factory -> factory.newLongRangeBlockBuilder(0),
        block -> block.appendLongRange(new LongRange(randomLong(), randomLong())),
        (block, valueIndex, scratch) -> {
            return block.getLongRange(valueIndex, new LongRange());
        },
        (vec, position) -> new LongRange(
            ((TimeStampVector) vec.getChild("from")).get(position),
            ((TimeStampVector) vec.getChild("to")).get(position)
        )
    );

    // DOUBLE_RANGE: struct with "from" and "to" float64 children.
    static final ValueType DOUBLE_RANGE_VALUES = new ValueTypeImpl<DoubleRangeBlock.Builder, DoubleRangeBlock, StructVector>(
        "double_range",
        factory -> factory.newDoubleRangeBlockBuilder(0),
        block -> block.appendDoubleRange((DoubleRange) EsqlTestUtils.randomLiteralValue(DataType.DOUBLE_RANGE)),
        (block, valueIndex, scratch) -> {
            return block.getDoubleRange(valueIndex, new DoubleRange());
        },
        (vec, position) -> new DoubleRange(
            ((Float8Vector) vec.getChild("from")).get(position),
            ((Float8Vector) vec.getChild("to")).get(position)
        )
    );

    // GEOTILE: struct with non-nullable "zoom" uint8, "x" and "y" uint32 children. Values are [zoom, x, y] as longs.
    static final ValueType GEOTILE_VALUES = new ValueTypeImpl<LongBlock.Builder, LongBlock, StructVector>(
        "geotile",
        factory -> factory.newLongBlockBuilder(0),
        block -> {
            int zoom = randomIntBetween(0, GeoTileUtils.MAX_ZOOM);
            int tiles = 1 << zoom;
            block.appendLong(GeoTileUtils.longEncodeTiles(zoom, randomIntBetween(0, tiles - 1), randomIntBetween(0, tiles - 1)));
        },
        (block, i, scratch) -> {
            int[] zxy = GeoTileUtils.parseHash(block.getLong(i));
            return List.of((long) zxy[0], (long) zxy[1], (long) zxy[2]);
        },
        (vec, position) -> List.of(
            (long) ((UInt1Vector) vec.getChild("zoom")).get(position) & 0xFFL,
            ((UInt4Vector) vec.getChild("x")).get(position) & 0xFFFFFFFFL,
            ((UInt4Vector) vec.getChild("y")).get(position) & 0xFFFFFFFFL
        )
    );

    static final ValueType AGGREGATE_METRIC_DOUBLE_VALUES = new ValueType() {
        @Override
        public Block.Builder createBlockBuilder(BlockFactory factory) {
            return factory.newAggregateMetricDoubleBlockBuilder(0);
        }

        @Override
        public void addValue(Block.Builder builder, Density density) {
            if (density.nextIsNull()) {
                builder.appendNull();
            } else {
                int metrics = randomIntBetween(1, 15);
                ((AggregateMetricDoubleBlockBuilder) builder).appendLiteral(
                    new AggregateMetricDoubleLiteral(
                        (metrics & 1) != 0 ? randomDouble() : null,
                        (metrics & 2) != 0 ? randomDouble() : null,
                        (metrics & 4) != 0 ? randomDouble() : null,
                        (metrics & 8) != 0 ? randomIntBetween(0, Integer.MAX_VALUE) : null
                    )
                );
            }
        }

        @Override
        public Object valueAt(Block block, int position, BytesRef scratch) {
            AggregateMetricDoubleBlock aggregate = (AggregateMetricDoubleBlock) block;
            DoubleBlock min = aggregate.minBlock();
            DoubleBlock max = aggregate.maxBlock();
            DoubleBlock sum = aggregate.sumBlock();
            IntBlock count = aggregate.countBlock();
            return new AggregateMetricDoubleLiteral(
                min.isNull(position) ? null : min.getDouble(min.getFirstValueIndex(position)),
                max.isNull(position) ? null : max.getDouble(max.getFirstValueIndex(position)),
                sum.isNull(position) ? null : sum.getDouble(sum.getFirstValueIndex(position)),
                count.isNull(position) ? null : count.getInt(count.getFirstValueIndex(position))
            );
        }

        @Override
        public Object valueAt(ValueVector arrowVec, int position) {
            StructVector vector = (StructVector) arrowVec;
            Float8Vector min = (Float8Vector) vector.getChild("min");
            Float8Vector max = (Float8Vector) vector.getChild("max");
            Float8Vector sum = (Float8Vector) vector.getChild("sum");
            IntVector count = (IntVector) vector.getChild("value_count");
            return new AggregateMetricDoubleLiteral(
                min.isNull(position) ? null : min.get(position),
                max.isNull(position) ? null : max.get(position),
                sum.isNull(position) ? null : sum.get(position),
                count.isNull(position) ? null : count.get(position)
            );
        }
    };

    /**
     * TDIGEST: struct with nullable min/max/sum float64 children, and centroids/counts list children.
     * Values are compared as {@link TDigestHolder}s. A fifth of the digests are empty ones, which must be valid structs.
     */
    static final ValueType TDIGEST_VALUES = new ValueType() {
        @Override
        public Block.Builder createBlockBuilder(BlockFactory factory) {
            return factory.newTDigestBlockBuilder(0);
        }

        @Override
        public void addValue(Block.Builder builder, Density density) {
            if (density.nextIsNull()) {
                builder.appendNull();
            } else if (randomInt(4) == 0) {
                TDigestHolder empty = new TDigestHolder();
                empty.reset(EncodedTDigest.encodeCentroids(List.of(), List.of()), Double.NaN, Double.NaN, Double.NaN, 0L);
                ((TDigestBlock.Builder) builder).appendTDigest(empty);
            } else {
                ((TDigestBlock.Builder) builder).appendTDigest(EsqlTestUtils.randomTDigest());
            }
        }

        @Override
        public Object valueAt(Block block, int position, BytesRef scratch) {
            TDigestHolder holder = ((TDigestBlock) block).getTDigestHolder(block.getFirstValueIndex(position), new TDigestHolder());
            // Copy the encoded digest, as it refers to the block's memory
            TDigestHolder copy = new TDigestHolder();
            copy.reset(BytesRef.deepCopyOf(holder.getEncodedDigest()), holder.getMin(), holder.getMax(), holder.getSum(), holder.size());
            return copy;
        }

        @Override
        public Object valueAt(ValueVector arrowVec, int position) {
            StructVector vector = (StructVector) arrowVec;
            Float8Vector min = (Float8Vector) vector.getChild("min");
            Float8Vector max = (Float8Vector) vector.getChild("max");
            Float8Vector sum = (Float8Vector) vector.getChild("sum");
            ListVector centroidsVector = (ListVector) vector.getChild("centroids");
            ListVector countsVector = (ListVector) vector.getChild("counts");
            assertFalse(centroidsVector.isNull(position));
            assertFalse(countsVector.isNull(position));
            @SuppressWarnings("unchecked")
            List<Double> centroids = (List<Double>) (List<?>) centroidsVector.getObject(position);
            @SuppressWarnings("unchecked")
            List<Long> counts = (List<Long>) (List<?>) countsVector.getObject(position);
            assertEquals(centroids.size(), counts.size());
            TDigestHolder holder = new TDigestHolder();
            holder.reset(
                EncodedTDigest.encodeCentroids(centroids, counts),
                min.isNull(position) ? Double.NaN : min.get(position),
                max.isNull(position) ? Double.NaN : max.get(position),
                sum.isNull(position) ? Double.NaN : sum.get(position),
                counts.stream().mapToLong(Long::longValue).sum()
            );
            return holder;
        }
    };

    private record HistogramValue(List<Double> values, List<Long> counts) {}

    private record BucketValues(List<Long> indices, List<Long> counts) {}

    private record ExponentialHistogramValue(
        int scale,
        Double sum,
        Double min,
        Double max,
        long zeroCount,
        double zeroThreshold,
        BucketValues positive,
        BucketValues negative
    ) {}

    static final ValueType HISTOGRAM_VALUES = new ValueTypeImpl<BytesRefBlock.Builder, BytesRefBlock, StructVector>(
        "histogram",
        factory -> factory.newBytesRefBlockBuilder(0),
        builder -> {
            int size = randomIntBetween(0, 4);
            List<Double> values = new ArrayList<>(size);
            List<Long> counts = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                values.add(randomDouble());
                counts.add(randomLongBetween(1, 1000));
            }
            builder.appendBytesRef(EncodedTDigest.encodeCentroids(values, counts));
        },
        (block, index, scratch) -> {
            EncodedTDigest digest = new EncodedTDigest(block.getBytesRef(index, scratch));
            List<Double> values = new ArrayList<>();
            List<Long> counts = new ArrayList<>();
            var centroids = digest.centroidIterator();
            while (centroids.next()) {
                values.add(centroids.currentMean());
                counts.add(centroids.currentCount());
            }
            return new HistogramValue(values, counts);
        },
        (vector, position) -> new HistogramValue(
            doubleList((ListVector) vector.getChild("values"), position),
            longList((ListVector) vector.getChild("counts"), position)
        )
    );

    static final ValueType EXPONENTIAL_HISTOGRAM_VALUES = new ValueTypeImpl<
        ExponentialHistogramBlock.Builder,
        ExponentialHistogramBlock,
        StructVector>("exponential_histogram", factory -> factory.newExponentialHistogramBlockBuilder(0), builder -> {
            if (randomInt(4) == 0) {
                builder.append(ExponentialHistogram.empty());
            } else {
                var histogramBuilder = ExponentialHistogram.builder(randomIntBetween(-2, 4), ExponentialHistogramCircuitBreaker.noop());
                int negativeBuckets = randomIntBetween(0, 5);
                long bucketIndex = randomLongBetween(-10, 10);
                for (int i = 0; i < negativeBuckets; i++) {
                    histogramBuilder.setNegativeBucket(bucketIndex, randomLongBetween(1, 1000));
                    bucketIndex += randomIntBetween(1, 5);
                }
                int positiveBuckets = randomIntBetween(0, 5);
                bucketIndex = randomLongBetween(-10, 10);
                for (int i = 0; i < positiveBuckets; i++) {
                    histogramBuilder.setPositiveBucket(bucketIndex, randomLongBetween(1, 1000));
                    bucketIndex += randomIntBetween(1, 5);
                }
                double zeroThreshold = randomBoolean() ? 0.0 : randomDouble() * 10;
                long zeroCount = randomBoolean() ? 0 : randomLongBetween(1, 100);
                histogramBuilder.zeroBucket(ZeroBucket.create(zeroThreshold, zeroCount));
                try (var histogram = histogramBuilder.build()) {
                    builder.append(histogram);
                }
            }
        },
            (block, index, scratch) -> exponentialValue(block.getExponentialHistogram(index, new ExponentialHistogramScratch())),
            (vector, position) -> {
                IntVector scale = (IntVector) vector.getChild("scale");
                Float8Vector sum = (Float8Vector) vector.getChild("sum");
                Float8Vector min = (Float8Vector) vector.getChild("min");
                Float8Vector max = (Float8Vector) vector.getChild("max");
                StructVector zero = (StructVector) vector.getChild("zero");
                StructVector positive = (StructVector) vector.getChild("positive");
                StructVector negative = (StructVector) vector.getChild("negative");
                return new ExponentialHistogramValue(
                    scale.get(position),
                    sum.isNull(position) ? null : sum.get(position),
                    min.isNull(position) ? null : min.get(position),
                    max.isNull(position) ? null : max.get(position),
                    ((BigIntVector) zero.getChild("count")).get(position),
                    ((Float8Vector) zero.getChild("threshold")).get(position),
                    bucketValues(positive, position),
                    bucketValues(negative, position)
                );
            }
        );

    private static ExponentialHistogramValue exponentialValue(ExponentialHistogram histogram) {
        return new ExponentialHistogramValue(
            histogram.scale(),
            histogram.isEmpty() || Double.isNaN(histogram.sum()) ? null : histogram.sum(),
            Double.isNaN(histogram.min()) ? null : histogram.min(),
            Double.isNaN(histogram.max()) ? null : histogram.max(),
            histogram.zeroBucket().count(),
            histogram.zeroBucket().zeroThreshold(),
            bucketValues(histogram.positiveBuckets().iterator()),
            bucketValues(histogram.negativeBuckets().iterator())
        );
    }

    private static BucketValues bucketValues(BucketIterator buckets) {
        List<Long> indices = new ArrayList<>();
        List<Long> counts = new ArrayList<>();
        while (buckets.hasNext()) {
            indices.add(buckets.peekIndex());
            counts.add(buckets.peekCount());
            buckets.advance();
        }
        return new BucketValues(indices, counts);
    }

    private static BucketValues bucketValues(StructVector buckets, int position) {
        return new BucketValues(
            longList((ListVector) buckets.getChild("indices"), position),
            longList((ListVector) buckets.getChild("counts"), position)
        );
    }

    private static List<Double> doubleList(ListVector vector, int position) {
        Float8Vector values = (Float8Vector) vector.getDataVector();
        List<Double> result = new ArrayList<>();
        for (int i = vector.getElementStartIndex(position); i < vector.getElementEndIndex(position); i++) {
            result.add(values.get(i));
        }
        return result;
    }

    private static List<Long> longList(ListVector vector, int position) {
        BigIntVector values = (BigIntVector) vector.getDataVector();
        List<Long> result = new ArrayList<>();
        for (int i = vector.getElementStartIndex(position); i < vector.getElementEndIndex(position); i++) {
            result.add(values.get(i));
        }
        return result;
    }

    static final Map<DataType, ValueType> VALUE_TYPES = Map.ofEntries(
        Map.entry(DataType.INTEGER, INTEGER_VALUES),
        Map.entry(DataType.COUNTER_INTEGER, INTEGER_VALUES),
        Map.entry(DataType.LONG, LONG_VALUES),
        Map.entry(DataType.COUNTER_LONG, LONG_VALUES),
        Map.entry(DataType.UNSIGNED_LONG, ULONG_FLIPPED_SIGN_VALUES),
        Map.entry(DataType.DOUBLE, DOUBLE_VALUES),
        Map.entry(DataType.DENSE_VECTOR, DENSE_VECTOR_VALUES),
        Map.entry(DataType.COUNTER_DOUBLE, DOUBLE_VALUES),

        Map.entry(DataType.TEXT, TEXT_VALUES),
        Map.entry(DataType.KEYWORD, TEXT_VALUES),

        Map.entry(DataType.BOOLEAN, BOOLEAN_VALUES),
        Map.entry(DataType.DATETIME, DATE_VALUES),
        Map.entry(DataType.DATE_NANOS, DATE_NANOS_VALUES),
        Map.entry(DataType.IP, IP_VALUES),
        Map.entry(DataType.VERSION, VERSION_VALUES),
        Map.entry(DataType.TSID_DATA_TYPE, BINARY_VALUES),
        Map.entry(DataType.SOURCE, SOURCE_VALUES),
        Map.entry(DataType.FLATTENED, FLATTENED_VALUES),
        Map.entry(DataType.NESTED, NESTED_VALUES),

        Map.entry(DataType.NULL, NULL_VALUES),
        Map.entry(DataType.UNSUPPORTED, NULL_VALUES),

        // Geo point/shape types just pass-through WKB
        Map.entry(DataType.GEO_POINT, GEO_POINT_VALUES),
        Map.entry(DataType.GEO_SHAPE, GEO_SHAPE_VALUES),
        Map.entry(DataType.CARTESIAN_POINT, CARTESIAN_POINT_VALUES),
        Map.entry(DataType.CARTESIAN_SHAPE, CARTESIAN_SHAPE_VALUES),

        // Geo grid cell ids are longs. Geohash uses all 64 bits so it is unsigned. random longs also exercise bit 63.
        Map.entry(DataType.GEOHASH, ULONG_VALUES),
        Map.entry(DataType.GEOTILE, GEOTILE_VALUES),
        Map.entry(DataType.GEOHEX, LONG_VALUES),

        Map.entry(DataType.DATE_RANGE, DATE_RANGE_VALUES),
        Map.entry(DataType.DOUBLE_RANGE, DOUBLE_RANGE_VALUES),
        Map.entry(DataType.AGGREGATE_METRIC_DOUBLE, AGGREGATE_METRIC_DOUBLE_VALUES),
        Map.entry(DataType.HISTOGRAM, HISTOGRAM_VALUES),
        Map.entry(DataType.EXPONENTIAL_HISTOGRAM, EXPONENTIAL_HISTOGRAM_VALUES),
        Map.entry(DataType.TDIGEST, TDIGEST_VALUES)
    );

    /**
     * Types whose blocks are always single-valued, so tests can't build multivalued columns of them. Kept independent of
     * the formatters so that a formatter that wrongly rejects multivalued columns fails the tests instead of skipping them.
     */
    static final Set<DataType> SINGLE_VALUED_TYPES = EnumSet.of(DataType.AGGREGATE_METRIC_DOUBLE, DataType.TDIGEST);

    // ---------------------------------------------------------------------------------------------
    // Tests

    /**
     * Every response type must have an Arrow formatter. Compare the enum values rather than their output names, which can
     * be shared by different types.
     */
    public void testTypeSupportConsistency() {
        var responseTypes = EnumSet.noneOf(DataType.class);
        for (DataType type : DataType.values()) {
            if (DataType.isRepresentableInOutput(type)) {
                responseTypes.add(type);
            }
        }

        assertEquals("Arrow formatters must cover exactly the response types", responseTypes, ArrowResponse.ESQL_FORMATTERS.keySet());
    }

    public void testOutputTypesHaveTextSupport() {
        for (DataType type : DataType.values()) {
            if (DataType.isRepresentableInOutput(type)) {
                assertNotNull("Missing text formatter for [" + type + "]", ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC));
            }
        }
    }

    public void testSpecialResponseTypes() {
        for (DataType type : List.of(
            DataType.COUNTER_INTEGER,
            DataType.COUNTER_LONG,
            DataType.COUNTER_DOUBLE,
            DataType.SOURCE,
            DataType.UNSUPPORTED
        )) {
            assertFalse(
                "Response support must not enable general-purpose function arguments for [" + type + "]",
                DataType.isRepresentableInExpression(type)
            );
            assertTrue("Expected response support for [" + type + "]", DataType.isRepresentableInOutput(type));
            assertTrue("Missing Arrow formatter for [" + type + "]", ArrowResponse.ESQL_FORMATTERS.containsKey(type));
        }
        assertFalse(DataType.isRepresentableInExpression(DataType.DOC_DATA_TYPE));
        assertFalse(DataType.isRepresentableInOutput(DataType.DOC_DATA_TYPE));
    }

    public void testNonResponseTypesRejected() {
        for (DataType type : DataType.values()) {
            if (DataType.isRepresentableInOutput(type) == false) {
                IllegalArgumentException exception = expectThrows(
                    IllegalArgumentException.class,
                    "Expected Arrow output to reject [" + type + "]",
                    () -> new ArrowResponse(List.of(new ArrowResponse.Column(type, "internal")), List.of())
                );
                assertEquals(
                    "Unexpected rejection for [" + type + "]",
                    "ES|QL type [" + type.outputType() + "] is not supported by the Arrow format",
                    exception.getMessage()
                );
            }
        }
    }

    public void testTestHarness() {
        TestColumn testColumn = TestColumn.create("foo", DataType.INTEGER);
        TestBlock denseBlock = TestBlock.create(blockFactory, testColumn, Density.Dense, 3);
        TestBlock sparseBlock = TestBlock.create(blockFactory, testColumn, Density.Sparse, 5);
        TestBlock emptyBlock = TestBlock.create(blockFactory, testColumn, Density.Empty, 7);

        // Test that density works as expected
        assertFalse(denseBlock.block.mayHaveNulls());
        assertTrue(sparseBlock.block.mayHaveNulls());
        assertFalse(sparseBlock.block.areAllValuesNull());
        assertTrue(emptyBlock.block.areAllValuesNull());

        // Test that values iterator scans all pages
        List<TestPage> pages = Stream.of(denseBlock, sparseBlock, emptyBlock).map(b -> new TestPage(List.of(b))).toList();
        try (TestCase tc = new TestCase(List.of(testColumn), pages)) {
            EsqlValuesIterator valuesIterator = new EsqlValuesIterator(tc, 0);
            int count = 0;
            while (valuesIterator.hasNext()) {
                valuesIterator.next();
                count++;
            }
            assertEquals(3 + 5 + 7, count);
        }

        // Test that we have value generator types for all ESQL types
        var arrowTypes = EnumSet.noneOf(DataType.class);
        arrowTypes.addAll(ArrowResponse.ESQL_FORMATTERS.keySet());

        var valueTypes = EnumSet.noneOf(DataType.class);
        valueTypes.addAll(VALUE_TYPES.keySet());

        assertEquals("Missing test value types", arrowTypes, valueTypes);
    }

    /**
     * Test single-column for all types with a mix of dense/sparse/empty pages
     */
    public void testSingleColumn() throws IOException {
        for (var type : VALUE_TYPES.keySet()) {
            TestColumn testColumn = new TestColumn("foo", type, VALUE_TYPES.get(type), false);
            List<TestPage> pages = new ArrayList<>();

            for (var density : Density.values()) {
                TestBlock testBlock = TestBlock.create(blockFactory, testColumn, density, 10);
                TestPage testPage = new TestPage(List.of(testBlock));
                pages.add(testPage);
            }
            TestCase testCase = new TestCase(List.of(testColumn), pages);

            compareEsqlAndArrow(testCase);
        }
    }

    public void testHistogramMultivalued() throws IOException {
        TestColumn column = TestColumn.create("histogram", DataType.HISTOGRAM, true);
        Block block;
        try (Block.Builder builder = column.valueType.createBlockBuilder(blockFactory)) {
            builder.beginPositionEntry();
            column.valueType.addValue(builder, Density.Dense);
            column.valueType.addValue(builder, Density.Dense);
            builder.endPositionEntry();
            builder.appendNull();
            column.valueType.addValue(builder, Density.Dense);
            block = builder.build();
        }
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            assertListLayout((ListVector) root.getVector("histogram"), 0, 2, 2, 3);
        }
    }

    public void testEmptyHistogramIsNotNull() throws IOException {
        BytesRefBlock classic;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendNull();
            builder.appendBytesRef(EncodedTDigest.encodeCentroids(List.of(), List.of()));
            classic = builder.build();
        }
        TestColumn classicColumn = TestColumn.create("classic", DataType.HISTOGRAM, false);
        try (
            TestCase testCase = new TestCase(
                List.of(classicColumn),
                List.of(new TestPage(List.of(TestBlock.create(classicColumn, classic))))
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            StructVector classicVector = (StructVector) root.getVector("classic");
            assertEquals(List.of("values", "counts"), classicVector.getField().getChildren().stream().map(Field::getName).toList());
            assertTrue(classicVector.isNull(0));
            assertFalse(classicVector.isNull(1));
            assertEquals(List.of(), ((ListVector) classicVector.getChild("values")).getObject(1));
            assertEquals(List.of(), ((ListVector) classicVector.getChild("counts")).getObject(1));
        }
    }

    public void testExponentialHistogramMultivalued() throws IOException {
        TestColumn column = TestColumn.create("exponential", DataType.EXPONENTIAL_HISTOGRAM, true);
        Block block;
        try (Block.Builder builder = column.valueType.createBlockBuilder(blockFactory)) {
            builder.beginPositionEntry();
            column.valueType.addValue(builder, Density.Dense);
            column.valueType.addValue(builder, Density.Dense);
            builder.endPositionEntry();
            builder.appendNull();
            column.valueType.addValue(builder, Density.Dense);
            block = builder.build();
        }
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            assertListLayout((ListVector) root.getVector("exponential"), 0, 2, 2, 3);
        }
    }

    public void testEmptyExponentialHistogramIsNotNull() throws IOException {
        ExponentialHistogramBlock exponential;
        try (ExponentialHistogramBlock.Builder builder = blockFactory.newExponentialHistogramBlockBuilder(2)) {
            builder.appendNull();
            builder.append(ExponentialHistogram.empty());
            exponential = builder.build();
        }
        TestColumn exponentialColumn = TestColumn.create("exponential", DataType.EXPONENTIAL_HISTOGRAM, false);
        try (
            TestCase testCase = new TestCase(
                List.of(exponentialColumn),
                List.of(new TestPage(List.of(TestBlock.create(exponentialColumn, exponential))))
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            StructVector exponentialVector = (StructVector) root.getVector("exponential");
            assertEquals(
                List.of("scale", "sum", "min", "max", "zero", "positive", "negative"),
                exponentialVector.getField().getChildren().stream().map(Field::getName).toList()
            );
            assertTrue(exponentialVector.isNull(0));
            assertFalse(exponentialVector.isNull(1));
            assertTrue(((Float8Vector) exponentialVector.getChild("sum")).isNull(1));
            assertTrue(((Float8Vector) exponentialVector.getChild("min")).isNull(1));
            assertTrue(((Float8Vector) exponentialVector.getChild("max")).isNull(1));
            assertEquals(
                List.of(),
                ((ListVector) ((StructVector) exponentialVector.getChild("positive")).getChild("indices")).getObject(1)
            );
        }
    }

    public void testExponentialHistogramBucketOffsets() throws IOException {
        ExponentialHistogramBlock block;
        try (ExponentialHistogramBlock.Builder builder = blockFactory.newExponentialHistogramBlockBuilder(3)) {
            builder.appendNull();
            try (
                var histogram = ExponentialHistogram.builder(0, ExponentialHistogramCircuitBreaker.noop())
                    .zeroBucket(ZeroBucket.create(0.5, 3))
                    .setNegativeBucket(1, 2)
                    .setPositiveBucket(1, 5)
                    .setPositiveBucket(3, 7)
                    .build()
            ) {
                builder.append(histogram);
            }
            try (
                var histogram = ExponentialHistogram.builder(1, ExponentialHistogramCircuitBreaker.noop())
                    .zeroBucket(ZeroBucket.create(1.25, 1))
                    .setNegativeBucket(1, 4)
                    .setNegativeBucket(2, 6)
                    .setNegativeBucket(4, 8)
                    .build()
            ) {
                builder.append(histogram);
            }
            block = builder.build();
        }
        TestColumn column = TestColumn.create("exponential", DataType.EXPONENTIAL_HISTOGRAM, false);
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            StructVector vector = (StructVector) root.getVector("exponential");
            StructVector positive = (StructVector) vector.getChild("positive");
            StructVector negative = (StructVector) vector.getChild("negative");
            assertListLayout((ListVector) positive.getChild("indices"), 0, 0, 2, 2);
            assertListLayout((ListVector) positive.getChild("counts"), 0, 0, 2, 2);
            assertListLayout((ListVector) negative.getChild("indices"), 0, 0, 1, 4);
            assertListLayout((ListVector) negative.getChild("counts"), 0, 0, 1, 4);
            StructVector zero = (StructVector) vector.getChild("zero");
            assertEquals(0.5, ((Float8Vector) zero.getChild("threshold")).get(1), 0.0);
            assertEquals(1.25, ((Float8Vector) zero.getChild("threshold")).get(2), 0.0);
        }
    }

    public void testTDigestSubBlockAndValueIndexes() throws IOException {
        TDigestBlock mixed;
        try (TDigestBlock.Builder builder = blockFactory.newTDigestBlockBuilder(3)) {
            TDigestHolder holder = new TDigestHolder();
            holder.reset(EncodedTDigest.encodeCentroids(List.of(1.5, 4.5), List.of(2L, 3L)), 1.0, 5.0, 16.5, 5);
            builder.appendTDigest(holder);
            holder.reset(new BytesRef(), Double.NaN, Double.NaN, Double.NaN, 0);
            builder.appendTDigest(holder);
            builder.appendNull();
            mixed = builder.build();
        }
        // Single-valued TDigestArrayBlock with firstValueIndexes set (mayHaveMultivaluedFields() == true, doesHaveMultivaluedFields() ==
        // false)
        TDigestBlock withValueIndexes;
        try (
            BytesRefBlock.Builder digests = blockFactory.newBytesRefBlockBuilder(2);
            DoubleBlock.Builder minima = blockFactory.newDoubleBlockBuilder(2);
            DoubleBlock.Builder maxima = blockFactory.newDoubleBlockBuilder(2);
            DoubleBlock.Builder sums = blockFactory.newDoubleBlockBuilder(2);
            LongBlock.Builder counts = blockFactory.newLongBlockBuilder(2)
        ) {
            digests.appendBytesRef(EncodedTDigest.encodeCentroids(List.of(2.0), List.of(4L)));
            minima.appendDouble(2.0);
            maxima.appendDouble(2.0);
            sums.appendDouble(8.0);
            counts.appendLong(4L);

            digests.appendNull();
            minima.appendNull();
            maxima.appendNull();
            sums.appendNull();
            counts.appendNull();

            int[] firstValueIndexes = new int[] { 0, 1, 2 };
            blockFactory.preAdjustBreakerForInt(firstValueIndexes.length);
            withValueIndexes = new TDigestArrayBlock(
                digests.build(),
                minima.build(),
                maxima.build(),
                sums.build(),
                counts.build(),
                2,
                firstValueIndexes
            );
        }
        assertTrue(withValueIndexes.mayHaveMultivaluedFields());
        assertFalse(withValueIndexes.doesHaveMultivaluedFields());

        Block allNull = blockFactory.newConstantNullBlock(2);
        TestColumn column = TestColumn.create("digest", DataType.TDIGEST, false);
        try (
            TestCase testCase = new TestCase(
                List.of(column),
                List.of(
                    new TestPage(List.of(TestBlock.create(column, mixed))),
                    new TestPage(List.of(TestBlock.create(column, withValueIndexes))),
                    new TestPage(List.of(TestBlock.create(column, allNull)))
                )
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            StructVector vector = (StructVector) root.getVector("digest");
            assertEquals(7, vector.getValueCount());
            assertFalse(vector.isNull(0));
            assertEquals(1.0, ((Float8Vector) vector.getChild("min")).get(0), 0.0);
            assertEquals(5.0, ((Float8Vector) vector.getChild("max")).get(0), 0.0);
            assertEquals(16.5, ((Float8Vector) vector.getChild("sum")).get(0), 0.0);
            assertEquals(List.of(1.5, 4.5), ((ListVector) vector.getChild("centroids")).getObject(0));
            assertEquals(List.of(2L, 3L), ((ListVector) vector.getChild("counts")).getObject(0));
            // Empty digest: valid struct, null min/max/sum, empty lists
            assertFalse(vector.isNull(1));
            assertTrue(((Float8Vector) vector.getChild("min")).isNull(1));
            assertTrue(((Float8Vector) vector.getChild("max")).isNull(1));
            assertTrue(((Float8Vector) vector.getChild("sum")).isNull(1));
            assertEquals(List.of(), ((ListVector) vector.getChild("centroids")).getObject(1));
            assertEquals(List.of(), ((ListVector) vector.getChild("counts")).getObject(1));
            // Null digest
            assertTrue(vector.isNull(2));
            // Single-valued with firstValueIndexes
            assertFalse(vector.isNull(3));
            assertEquals(2.0, ((Float8Vector) vector.getChild("min")).get(3), 0.0);
            assertEquals(8.0, ((Float8Vector) vector.getChild("sum")).get(3), 0.0);
            assertTrue(vector.isNull(4));
            // ConstantNullBlock page
            assertTrue(vector.isNull(5));
            assertTrue(vector.isNull(6));
        }
    }

    public void testExponentialHistogramSingleValuedSubBlocks() throws IOException {
        ExponentialHistogramBlock mixed;
        try (ExponentialHistogramBlock.Builder builder = blockFactory.newExponentialHistogramBlockBuilder(3)) {
            // Row 0: non-empty histogram
            try (
                var nonEmpty = ExponentialHistogram.builder(0, ExponentialHistogramCircuitBreaker.noop())
                    .zeroBucket(ZeroBucket.create(0.0, 1))
                    .setPositiveBucket(0, 2)
                    .build()
            ) {
                builder.append(nonEmpty);
            }
            // Row 1: empty histogram (valid struct, null sum/min/max)
            builder.append(ExponentialHistogram.empty());
            // Row 2: null position
            builder.appendNull();
            mixed = builder.build();
        }
        assertFalse(mixed.mayHaveMultivaluedFields());

        // Single-valued ExponentialHistogramArrayBlock with firstValueIndexes set (mayHaveMultivaluedFields() == true,
        // doesHaveMultivaluedFields() == false).
        ExponentialHistogramBlock withValueIndexes = withFirstValueIndexes(mixed);
        assertTrue(withValueIndexes.mayHaveMultivaluedFields());
        assertFalse(withValueIndexes.doesHaveMultivaluedFields());

        // Non-list mode (asList == false): mixed block + all-null ConstantNullBlock page go through AsFloat64.
        Block allNull = blockFactory.newConstantNullBlock(2);
        TestColumn singleColumn = TestColumn.create("exponential", DataType.EXPONENTIAL_HISTOGRAM, false);
        try (
            TestCase testCase = new TestCase(
                List.of(singleColumn),
                List.of(
                    new TestPage(List.of(TestBlock.create(singleColumn, mixed))),
                    new TestPage(List.of(TestBlock.create(singleColumn, allNull)))
                )
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            StructVector vector = (StructVector) root.getVector("exponential");
            assertEquals(5, vector.getValueCount());
            assertEquals(3, vector.getNullCount());
            assertFalse(vector.isNull(0));
            assertFalse(vector.isNull(1));
            assertTrue(vector.isNull(2));
            assertTrue(vector.isNull(3));
            assertTrue(vector.isNull(4));
            // Only row 0 is non-empty; row 1 is empty and rows 2..4 are null -> 4 nulls in sum/min/max
            for (String childName : List.of("sum", "min", "max")) {
                Float8Vector child = (Float8Vector) vector.getChild(childName);
                assertEquals(4, child.getNullCount());
                assertFalse(child.isNull(0));
                assertTrue(child.isNull(1));
                assertTrue(child.isNull(2));
                assertTrue(child.isNull(3));
                assertTrue(child.isNull(4));
            }
        }

        // Because ExponentialHistogramArrowFormatter inherits BlockArrowFormatter#isMultivalued (mayHaveMultivaluedFields),
        // ArrowResponse encodes withValueIndexes in list mode. Verify both that end-to-end path and direct asList == false conversion.
        TestColumn listColumn = TestColumn.create("exponential", DataType.EXPONENTIAL_HISTOGRAM, true);
        try (
            TestCase testCase = new TestCase(
                List.of(listColumn),
                List.of(new TestPage(List.of(TestBlock.create(listColumn, withValueIndexes))))
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            ListVector list = (ListVector) root.getVector("exponential");
            assertListLayout(list, 0, 1, 2, 2);
            StructVector struct = (StructVector) list.getDataVector();
            for (String childName : List.of("sum", "min", "max")) {
                Float8Vector child = (Float8Vector) struct.getChild(childName);
                assertEquals(1, child.getNullCount());
                assertFalse(child.isNull(0));
                assertTrue(child.isNull(1));
            }

            try (ArrowResponseState state = new ArrowResponseState()) {
                var formatter = new ExponentialHistogramArrowFormatter(state, DataType.EXPONENTIAL_HISTOGRAM);
                List<ArrowFieldNode> nodes = new ArrayList<>();
                List<ArrowBuf> bufs = new ArrayList<>();
                List<BlockArrowFormatter.BufWriter> bufWriters = new ArrayList<>();
                List<Releasable> releasables = new ArrayList<>();
                try {
                    formatter.convert(withValueIndexes, false, nodes, bufs, bufWriters, releasables);
                    assertEquals(bufs.size(), bufWriters.size());
                    // nodes: [0]=struct, [1]=scale, [2]=sum, [3]=min, [4]=max
                    assertEquals(3, nodes.get(0).getLength());
                    assertEquals(1, nodes.get(0).getNullCount());
                    for (int i = 2; i <= 4; i++) {
                        assertEquals(3, nodes.get(i).getLength());
                        assertEquals(2, nodes.get(i).getNullCount());
                    }
                    for (int i = 0; i < bufWriters.size(); i++) {
                        try (RecyclerBytesStreamOutput out = new RecyclerBytesStreamOutput(bigArrays.bytesRefRecycler())) {
                            assertEquals(bufs.get(i).readableBytes(), bufWriters.get(i).write(out));
                        }
                    }
                } finally {
                    Releasables.close(releasables);
                }
            }
        }
    }

    public void testExponentialHistogramSubBlockNullCounts() throws IOException {
        ExponentialHistogramBlock mvBlock;
        try (ExponentialHistogramBlock.Builder builder = blockFactory.newExponentialHistogramBlockBuilder(5)) {
            // Row 0: 1 non-empty + 1 empty histogram
            builder.beginPositionEntry();
            try (
                var nonEmpty = ExponentialHistogram.builder(0, ExponentialHistogramCircuitBreaker.noop())
                    .zeroBucket(ZeroBucket.create(0.0, 1))
                    .setPositiveBucket(0, 2)
                    .build()
            ) {
                builder.append(nonEmpty);
            }
            builder.append(ExponentialHistogram.empty());
            builder.endPositionEntry();
            // Row 1: null position
            builder.appendNull();
            // Row 2: 1 empty histogram
            builder.append(ExponentialHistogram.empty());
            // Row 3: another null position (pins down subBlock.nullValuesCount() - parentBlock.nullValuesCount())
            builder.appendNull();
            // Row 4: 1 non-empty histogram
            try (
                var nonEmpty = ExponentialHistogram.builder(0, ExponentialHistogramCircuitBreaker.noop())
                    .zeroBucket(ZeroBucket.create(0.0, 2))
                    .setPositiveBucket(1, 3)
                    .build()
            ) {
                builder.append(nonEmpty);
            }
            mvBlock = builder.build();
        }
        assertEquals(2, mvBlock.nullValuesCount());
        assertEquals(4, mvBlock.getSumBlock().nullValuesCount());

        Block allNull = blockFactory.newConstantNullBlock(2);
        TestColumn column = TestColumn.create("exponential", DataType.EXPONENTIAL_HISTOGRAM, true);
        try (
            TestCase testCase = new TestCase(
                List.of(column),
                List.of(new TestPage(List.of(TestBlock.create(column, mvBlock))), new TestPage(List.of(TestBlock.create(column, allNull))))
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            ListVector list = (ListVector) root.getVector("exponential");
            assertEquals(7, list.getValueCount());
            assertEquals(4, list.getNullCount());
            StructVector struct = (StructVector) list.getDataVector();
            assertEquals(4, struct.getValueCount());
            // Out of 4 histogram items, 2 are empty -> sum/min/max each have nullCount == 2 (4 sub-block nulls - 2 null parents)
            for (String childName : List.of("sum", "min", "max")) {
                Float8Vector child = (Float8Vector) struct.getChild(childName);
                assertEquals(2, child.getNullCount());
                assertFalse(child.isNull(0));
                assertTrue(child.isNull(1));
                assertTrue(child.isNull(2));
                assertFalse(child.isNull(3));
            }
        }
    }

    public void testHistogramSubBlockPositionCountMismatchThrows() throws IOException {
        TDigestBlock mvDigest;
        try (
            BytesRefBlock.Builder digests = blockFactory.newBytesRefBlockBuilder(2);
            DoubleBlock.Builder minima = blockFactory.newDoubleBlockBuilder(2);
            DoubleBlock.Builder maxima = blockFactory.newDoubleBlockBuilder(2);
            DoubleBlock.Builder sums = blockFactory.newDoubleBlockBuilder(2);
            LongBlock.Builder counts = blockFactory.newLongBlockBuilder(2)
        ) {
            for (int i = 0; i < 2; i++) {
                digests.appendBytesRef(EncodedTDigest.encodeCentroids(List.of(1.0), List.of(1L)));
                minima.appendDouble(1.0);
                maxima.appendDouble(1.0);
                sums.appendDouble(1.0);
                counts.appendLong(1L);
            }
            int[] firstValueIndexes = new int[] { 0, 2 };
            blockFactory.preAdjustBreakerForInt(firstValueIndexes.length);
            mvDigest = new TDigestArrayBlock(
                digests.build(),
                minima.build(),
                maxima.build(),
                sums.build(),
                counts.build(),
                1,
                firstValueIndexes
            );
        }

        ExponentialHistogramBlock mvHisto;
        try (ExponentialHistogramBlock.Builder builder = blockFactory.newExponentialHistogramBlockBuilder(1)) {
            builder.beginPositionEntry();
            builder.append(ExponentialHistogram.empty());
            builder.append(ExponentialHistogram.empty());
            builder.endPositionEntry();
            mvHisto = builder.build();
        }

        try (mvDigest; mvHisto; ArrowResponseState state = new ArrowResponseState()) {
            List<Releasable> releasables = new ArrayList<>();
            try {
                var tdigestFormatter = new TDigestArrowFormatter(state, DataType.TDIGEST);
                IllegalStateException e = expectThrows(
                    IllegalStateException.class,
                    () -> tdigestFormatter.convert(mvDigest, false, new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), releasables)
                );
                assertEquals("Expected tdigest sub-block with [1] positions, got [2]", e.getMessage());
            } finally {
                Releasables.close(releasables);
            }

            releasables.clear();
            try {
                var expFormatter = new ExponentialHistogramArrowFormatter(state, DataType.EXPONENTIAL_HISTOGRAM);
                IllegalStateException e = expectThrows(
                    IllegalStateException.class,
                    () -> expFormatter.convert(mvHisto, false, new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), releasables)
                );
                assertEquals("Expected exponential histogram sub-block with [1] positions, got [2]", e.getMessage());
            } finally {
                Releasables.close(releasables);
            }
        }
    }

    private ExponentialHistogramBlock withFirstValueIndexes(ExponentialHistogramBlock singleValued) throws IOException {
        assertFalse(singleValued.mayHaveMultivaluedFields());
        BytesStreamOutput raw = new BytesStreamOutput();
        singleValued.writeTo(raw);
        BytesStreamOutput patched = new BytesStreamOutput();
        try (StreamInput in = raw.bytes().streamInput()) {
            int positions = in.readVInt();
            assertFalse(in.readBoolean());
            patched.writeVInt(positions);
            patched.writeBoolean(true);
            patched.writeVInt(0);
            for (int i = 0; i < positions; i++) {
                patched.writeVInt(1);
            }
            patched.writeBytes(in.readAllBytes());
        }
        try (BlockStreamInput in = new BlockStreamInput(patched.bytes().streamInput(), blockFactory)) {
            return ExponentialHistogramArrayBlock.readFrom(in);
        }
    }

    public void testTsidBinaryOutput() throws IOException {
        BytesRef tsid = (BytesRef) EsqlTestUtils.randomLiteral(DataType.TSID_DATA_TYPE).value();
        int padding = randomIntBetween(1, 8);
        byte[] padded = randomByteArrayOfLength(tsid.length + padding + 1);
        System.arraycopy(tsid.bytes, tsid.offset, padded, padding, tsid.length);

        BytesRefBlock block;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(3)) {
            block = builder.appendBytesRef(new BytesRef(padded, padding, tsid.length)).appendNull().appendBytesRef(tsid).build();
        }
        var column = TestColumn.create("_tsid", DataType.TSID_DATA_TYPE, false);
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            VarBinaryVector vector = (VarBinaryVector) root.getVector("_tsid");
            assertEquals(Types.MinorType.VARBINARY.getType(), vector.getField().getType());
            assertEquals("_tsid", vector.getField().getMetadata().get(BlockArrowFormatter.ESQL_TYPE_METADATA));
            assertEquals(3, vector.getValueCount());
            assertEquals(tsid, new BytesRef(vector.get(0)));
            assertTrue(vector.isNull(1));
            assertEquals(tsid, new BytesRef(vector.get(2)));
        }
    }

    public void testUnsignedLongValues() throws IOException {
        List<BigInteger> values = List.of(
            BigInteger.ZERO,
            BigInteger.ONE,
            BigInteger.valueOf(Long.MAX_VALUE),
            BigInteger.ONE.shiftLeft(63),
            BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE)
        );
        LongBlock block;
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(values.size())) {
            for (BigInteger value : values) {
                builder.appendLong(NumericUtils.asLongUnsigned(value));
            }
            block = builder.build();
        }
        var column = TestColumn.create("ul", DataType.UNSIGNED_LONG, false);
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            UInt8Vector vector = (UInt8Vector) root.getVector("ul");
            for (int i = 0; i < values.size(); i++) {
                assertEquals(values.get(i), vector.getObjectNoOverflow(i));
            }
        }
    }

    public void testDenseVectorOutput() throws IOException {
        FloatBlock block;
        try (FloatBlock.Builder builder = blockFactory.newFloatBlockBuilder(4)) {
            builder.appendFloat(1.25f);
            builder.appendNull();
            builder.beginPositionEntry();
            builder.appendFloat(Float.MAX_VALUE);
            builder.appendFloat(-Float.MAX_VALUE);
            builder.appendFloat(Float.MIN_VALUE);
            builder.appendFloat(-0.0f);
            builder.endPositionEntry();
            builder.appendFloat(0.0f);
            block = builder.build();
        }
        var column = TestColumn.create("vector", DataType.DENSE_VECTOR, true);
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            ListVector vector = (ListVector) root.getVector("vector");
            assertDenseVectorSchema(vector);
            assertListLayout(vector, 0, 1, 1, 5, 6);
            assertEquals(List.of(1.25f), vector.getObject(0));
            assertTrue(vector.isNull(1));
            assertEquals(List.of(Float.MAX_VALUE, -Float.MAX_VALUE, Float.MIN_VALUE, -0.0f), vector.getObject(2));
            assertEquals(List.of(0.0f), vector.getObject(3));
        }
    }

    public void testSingleDimensionDenseVectorOutput() throws IOException {
        FloatBlock block;
        try (FloatBlock.Builder builder = blockFactory.newFloatBlockBuilder(3)) {
            block = builder.appendFloat(1.0f).appendNull().appendFloat(2.0f).build();
        }
        assertFalse(block.mayHaveMultivaluedFields());
        var column = TestColumn.create("vector", DataType.DENSE_VECTOR, false);
        try (
            TestCase testCase = new TestCase(
                List.of(column),
                List.of(
                    new TestPage(List.of(TestBlock.create(column, block))),
                    new TestPage(List.of(TestBlock.create(column, blockFactory.newConstantNullBlock(2))))
                )
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            ListVector vector = (ListVector) root.getVector("vector");
            assertDenseVectorSchema(vector);
            assertListLayout(vector, 0, 1, 1, 2, 2, 2);
            assertEquals(List.of(1.0f), vector.getObject(0));
            assertEquals(List.of(2.0f), vector.getObject(2));
        }
    }

    public void testDenseVectorListSchemaAcrossPages() throws IOException {
        FloatBlock singleCoordinate;
        try (FloatBlock.Builder builder = blockFactory.newFloatBlockBuilder(1)) {
            singleCoordinate = builder.appendFloat(1.5f).build();
        }
        FloatBlock multipleCoordinates;
        try (FloatBlock.Builder builder = blockFactory.newFloatBlockBuilder(3)) {
            builder.beginPositionEntry().appendFloat(2.0f).appendFloat(3.0f).appendFloat(4.0f).endPositionEntry();
            multipleCoordinates = builder.appendNull().appendFloat(-1.0f).build();
        }
        assertFalse(singleCoordinate.mayHaveMultivaluedFields());
        assertTrue(multipleCoordinates.mayHaveMultivaluedFields());
        var column = TestColumn.create("vector", DataType.DENSE_VECTOR, true);
        try (
            TestCase testCase = new TestCase(
                List.of(column),
                List.of(
                    new TestPage(List.of(TestBlock.create(column, blockFactory.newConstantNullBlock(2)))),
                    new TestPage(List.of(TestBlock.create(column, singleCoordinate))),
                    new TestPage(List.of(TestBlock.create(column, multipleCoordinates)))
                )
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            ListVector vector = (ListVector) root.getVector("vector");
            assertDenseVectorSchema(vector);
            assertListLayout(vector, 0, 0, 0, 1, 4, 4, 5);
            assertTrue(vector.isNull(0));
            assertTrue(vector.isNull(1));
            assertEquals(List.of(1.5f), vector.getObject(2));
            assertEquals(List.of(2.0f, 3.0f, 4.0f), vector.getObject(3));
            assertTrue(vector.isNull(4));
            assertEquals(List.of(-1.0f), vector.getObject(5));
        }
    }

    public void testAllNullDenseVectorOutput() throws IOException {
        var column = TestColumn.create("vector", DataType.DENSE_VECTOR, false);
        try (
            TestCase testCase = new TestCase(
                List.of(column),
                List.of(new TestPage(List.of(TestBlock.create(column, blockFactory.newConstantNullBlock(3)))))
            );
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            compareEsqlAndArrow(testCase, root);
            ListVector vector = (ListVector) root.getVector("vector");
            assertDenseVectorSchema(vector);
            assertListLayout(vector, 0, 0, 0, 0);
            for (int position = 0; position < 3; position++) {
                assertTrue(vector.isNull(position));
            }
        }
    }

    public void testDenseVectorEmptyResponse() throws IOException {
        var column = TestColumn.create("vector", DataType.DENSE_VECTOR, false);
        try (TestCase testCase = new TestCase(List.of(column), List.of()); VectorSchemaRoot root = toArrowVectors(testCase)) {
            assertEquals(0, root.getRowCount());
            assertDenseVectorSchema((ListVector) root.getVector("vector"));
        }
    }

    private static void assertDenseVectorSchema(ListVector vector) {
        Field field = vector.getField();
        assertEquals(Types.MinorType.LIST.getType(), field.getType());
        assertTrue(field.isNullable());
        assertEquals("dense_vector", field.getMetadata().get(BlockArrowFormatter.ESQL_TYPE_METADATA));
        assertEquals(1, field.getChildren().size());
        Field coordinates = field.getChildren().getFirst();
        assertEquals(Types.MinorType.FLOAT4.getType(), coordinates.getType());
        assertFalse(coordinates.isNullable());
    }

    public void testAggregateMetricDoubleOutput() throws IOException {
        List<AggregateMetricDoubleLiteral> expected = List.of(
            new AggregateMetricDoubleLiteral(10.0, 30.0, 60.0, 3),
            new AggregateMetricDoubleLiteral(null, null, 45.0, 5),
            new AggregateMetricDoubleLiteral(null, null, null, null),
            new AggregateMetricDoubleLiteral(null, null, 0.0, 0),
            new AggregateMetricDoubleLiteral(-Double.MAX_VALUE, null, null, null),
            new AggregateMetricDoubleLiteral(null, Double.MAX_VALUE, null, null),
            new AggregateMetricDoubleLiteral(null, null, null, Integer.MAX_VALUE)
        );
        AggregateMetricDoubleBlock block;
        try (AggregateMetricDoubleBlockBuilder builder = blockFactory.newAggregateMetricDoubleBlockBuilder(expected.size())) {
            expected.forEach(builder::appendLiteral);
            block = builder.build();
        }
        var column = TestColumn.create("metric", DataType.AGGREGATE_METRIC_DOUBLE, false);
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            StructVector vector = (StructVector) root.getVector("metric");
            assertAggregateMetricDoubleSchema(vector);
            assertEquals(expected.size(), vector.getValueCount());
            for (int position = 0; position < expected.size(); position++) {
                if (position == 2) {
                    assertTrue(vector.isNull(position));
                    for (FieldVector child : vector.getChildrenFromFields()) {
                        assertTrue(child.isNull(position));
                    }
                } else {
                    assertFalse(vector.isNull(position));
                    assertEquals(expected.get(position), AGGREGATE_METRIC_DOUBLE_VALUES.valueAt(vector, position));
                }
            }
        }
    }

    public void testAggregateMetricDoubleMissingMetrics() throws IOException {
        AggregateMetricDoubleBlock block;
        try (AggregateMetricDoubleBlockBuilder builder = blockFactory.newAggregateMetricDoubleBlockBuilder(3)) {
            builder.appendLiteral(new AggregateMetricDoubleLiteral(null, null, 45.0, 5));
            builder.appendNull();
            builder.appendLiteral(new AggregateMetricDoubleLiteral(null, null, 0.0, 0));
            block = builder.build();
        }
        assertTrue(block.minBlock().areAllValuesNull());
        assertTrue(block.maxBlock().areAllValuesNull());
        var column = TestColumn.create("metric", DataType.AGGREGATE_METRIC_DOUBLE, false);
        compareEsqlAndArrow(new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block))))));
    }

    public void testAggregateMetricDoubleEmptyResponse() throws IOException {
        var column = TestColumn.create("metric", DataType.AGGREGATE_METRIC_DOUBLE, false);
        try (TestCase testCase = new TestCase(List.of(column), List.of()); VectorSchemaRoot root = toArrowVectors(testCase)) {
            assertEquals(0, root.getRowCount());
            assertAggregateMetricDoubleSchema((StructVector) root.getVector("metric"));
        }
    }

    /**
     * No production path builds an aggregate summary with a multivalued metric, so a hand-built block must be rejected
     * before the schema is sent rather than producing a list schema with struct pages.
     */
    public void testAggregateMetricDoubleRejectsMultivaluedMetric() {
        DoubleBlock min;
        try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(1)) {
            builder.beginPositionEntry().appendDouble(1.0).appendDouble(2.0).endPositionEntry();
            min = builder.build();
        }
        AggregateMetricDoubleBlock block = blockFactory.newAggregateMetricDoubleBlock(
            min,
            blockFactory.newConstantDoubleBlockWith(2.0, 1),
            blockFactory.newConstantDoubleBlockWith(3.0, 1),
            blockFactory.newConstantIntBlockWith(2, 1)
        );
        try (Page page = new Page(block)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new ArrowResponse(List.of(new ArrowResponse.Column(DataType.AGGREGATE_METRIC_DOUBLE, "metric")), List.of(page))
            );
            assertEquals(
                "Column [metric] of ES|QL type [aggregate_metric_double] has multivalued fields, "
                    + "which the Arrow format does not support for this type",
                e.getMessage()
            );
            assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        }
    }

    /**
     * A metric block with value indexes but one value per position reports {@code mayHaveMultivaluedFields()} without
     * actually being multivalued. Such a summary must be written as a plain struct rather than rejected.
     */
    public void testAggregateMetricDoubleAcceptsSingleValuedMetricWithValueIndexes() throws IOException {
        DoubleBlock min = blockFactory.newDoubleArrayBlock(
            new double[] { 1.0, 2.0 },
            2,
            new int[] { 0, 1, 2 },
            null,
            randomFrom(Block.MvOrdering.values())
        );
        assertTrue(min.mayHaveMultivaluedFields());
        assertFalse(min.doesHaveMultivaluedFields());
        AggregateMetricDoubleBlock block = blockFactory.newAggregateMetricDoubleBlock(
            min,
            blockFactory.newConstantDoubleBlockWith(3.0, 2),
            blockFactory.newConstantDoubleBlockWith(4.0, 2),
            blockFactory.newConstantIntBlockWith(2, 2)
        );
        var column = TestColumn.create("metric", DataType.AGGREGATE_METRIC_DOUBLE, false);
        try (
            TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            VectorSchemaRoot root = toArrowVectors(testCase)
        ) {
            assertAggregateMetricDoubleSchema((StructVector) root.getVector("metric"));
            compareEsqlAndArrow(testCase, root);
        }
    }

    private static void assertAggregateMetricDoubleSchema(StructVector vector) {
        Field field = vector.getField();
        assertEquals(Types.MinorType.STRUCT.getType(), field.getType());
        assertTrue(field.isNullable());
        assertEquals("aggregate_metric_double", field.getMetadata().get(BlockArrowFormatter.ESQL_TYPE_METADATA));
        assertEquals(List.of("min", "max", "sum", "value_count"), field.getChildren().stream().map(Field::getName).toList());
        for (Field child : field.getChildren()) {
            assertTrue(child.isNullable());
            assertEquals(
                child.getName().equals("value_count") ? Types.MinorType.INT.getType() : Types.MinorType.FLOAT8.getType(),
                child.getType()
            );
        }
    }

    public void testSingleBlock() throws IOException {
        // Simple test to easily focus on a specific type & density
        DataType type = DataType.TEXT;
        Density density = Density.Dense;

        TestColumn testColumn = new TestColumn("foo", type, VALUE_TYPES.get(type), false);
        List<TestPage> pages = new ArrayList<>();

        TestBlock testBlock = TestBlock.create(blockFactory, testColumn, density, 10);
        TestPage testPage = new TestPage(List.of(testBlock));
        pages.add(testPage);

        TestCase testCase = new TestCase(List.of(testColumn), pages);

        compareEsqlAndArrow(testCase);
    }

    public void testDropMiddleColumn() throws IOException {
        List<TestColumn> columns = List.of(
            TestColumn.create("first", DataType.INTEGER, false),
            TestColumn.create("dropped", DataType.LONG, false),
            TestColumn.create("last", DataType.TEXT, false)
        );
        TestCase testCase = new TestCase(
            columns,
            List.of(new TestPage(columns.stream().map(c -> TestBlock.create(blockFactory, c, Density.Dense, 5)).toList()))
        );

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase, new boolean[] { false, true, false })) {
            assertEquals(List.of("first", "last"), root.getSchema().getFields().stream().map(Field::getName).toList());
            compareEsqlAndArrow(testCase, 0, root, 0);
            compareEsqlAndArrow(testCase, 2, root, 1);
        }
    }

    public void testDroppedUnsupportedColumnIsNotValidated() throws IOException {
        assertFalse(ArrowResponse.ESQL_FORMATTERS.containsKey(DataType.OBJECT));
        List<TestColumn> columns = List.of(
            new TestColumn("unsupported", DataType.OBJECT, NULL_VALUES, false),
            TestColumn.create("retained", DataType.INTEGER, false)
        );
        TestCase testCase = new TestCase(
            columns,
            List.of(
                new TestPage(
                    List.of(
                        TestBlock.create(blockFactory, columns.get(0), Density.Empty, 5),
                        TestBlock.create(blockFactory, columns.get(1), Density.Dense, 5)
                    )
                )
            )
        );

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase, new boolean[] { true, false })) {
            assertEquals(List.of("retained"), root.getSchema().getFields().stream().map(Field::getName).toList());
            compareEsqlAndArrow(testCase, 1, root, 0);
        }
    }

    public void testDropAllColumns() throws IOException {
        List<TestColumn> columns = List.of(
            TestColumn.create("first", DataType.INTEGER, false),
            TestColumn.create("second", DataType.TEXT, false)
        );
        TestCase testCase = new TestCase(
            columns,
            List.of(new TestPage(columns.stream().map(c -> TestBlock.create(blockFactory, c, Density.Empty, 5)).toList()))
        );

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase, new boolean[] { true, true })) {
            assertTrue(root.getSchema().getFields().isEmpty());
            assertEquals(5, root.getRowCount());
        }
    }

    public void testZeroPages() throws IOException {
        TestColumn column = TestColumn.create("only", DataType.INTEGER, false);
        TestCase testCase = new TestCase(List.of(column), List.of());

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase)) {
            assertEquals(List.of("only"), root.getSchema().getFields().stream().map(Field::getName).toList());
            assertEquals(0, root.getRowCount());
        }
    }

    public void testDropColumnsRequiresOneEntryPerColumn() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ArrowResponse(List.of(new ArrowResponse.Column(DataType.INTEGER, "only")), List.of(), new boolean[0])
        );
        assertEquals("Expected one drop-columns entry per column, but got [0] entries for [1] columns", e.getMessage());
    }

    /**
     * Test a multivalued field with fixed size values.
     */
    public void testMultivaluedInteger() throws IOException {
        IntBlock block;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(0)) {
            builder.beginPositionEntry();
            builder.appendInt(42);
            builder.appendInt(43);
            builder.endPositionEntry();

            // The multivalue can be null, but a multivalue cannot contain nulls.
            // Calling appendNull within a begin/endEntry causes consistency checks to fail in build()
            // See also https://github.com/elastic/elasticsearch/issues/114324
            builder.appendNull();

            builder.beginPositionEntry();
            builder.appendInt(44);
            builder.appendInt(45);
            builder.endPositionEntry();

            // single value
            builder.appendInt(46);

            block = builder.build();
        }

        // Consistency check.
        // AbstractArrayBlock.assertInvariants does some of these consistency checks, but those below
        // specifically verify the assumptions on which the conversion to Arrow is built.
        assertTrue(block.mayHaveMultivaluedFields());
        assertEquals(4, block.getPositionCount()); // counts null entries
        assertEquals(5, block.getTotalValueCount()); // nulls aren't counted

        // Value 0
        assertEquals(2, block.getValueCount(0));
        assertEquals(0, block.getFirstValueIndex(0));
        assertEquals(42, block.getInt(block.getFirstValueIndex(0)));
        assertEquals(43, block.getInt(block.getFirstValueIndex(0) + 1));

        // Value 1
        assertEquals(0, block.getValueCount(1));
        assertTrue(block.isNull(1)); // This is the position index, not value index
        // No value, but still occupies a value slot with zero
        assertEquals(2, block.getFirstValueIndex(1));
        assertEquals(0, block.getInt(block.getFirstValueIndex(1)));
        assertEquals(3, block.getFirstValueIndex(2));

        // Value 2
        assertEquals(2, block.getValueCount(2));
        assertEquals(3, block.getFirstValueIndex(2));
        assertEquals(44, block.getInt(block.getFirstValueIndex(2)));
        assertEquals(45, block.getInt(block.getFirstValueIndex(2) + 1));

        // Value 3
        assertEquals(1, block.getValueCount(3));
        assertEquals(5, block.getFirstValueIndex(3));
        assertEquals(46, block.getInt(block.getFirstValueIndex(3)));

        // End of block
        assertEquals(6, block.getFirstValueIndex(4));

        var column = TestColumn.create("some-field", DataType.INTEGER, true);
        TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase)) {
            compareEsqlAndArrow(testCase, root);
            ListVector vector = (ListVector) root.getVector("some-field");
            assertListLayout(vector, 0, 2, 2, 4, 5);
        }
    }

    public void testAllNullMultivaluedIntegerPageLayout() throws IOException {
        IntBlock multivaluedBlock;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(1)) {
            builder.beginPositionEntry();
            builder.appendInt(1);
            builder.appendInt(2);
            builder.endPositionEntry();
            multivaluedBlock = builder.build();
        }
        Block nullBlock = blockFactory.newConstantNullBlock(2);
        var column = TestColumn.create("some-field", DataType.INTEGER, true);
        TestCase testCase = new TestCase(
            List.of(column),
            List.of(
                new TestPage(List.of(TestBlock.create(column, multivaluedBlock))),
                new TestPage(List.of(TestBlock.create(column, nullBlock)))
            )
        );

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase)) {
            compareEsqlAndArrow(testCase, root);
            assertListLayout((ListVector) root.getVector("some-field"), 0, 2, 2, 2);
        }
    }

    public void testMultivaluedColumnDetectedOnLaterPage() throws IOException {
        IntBlock singleValueBlock;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(1)) {
            singleValueBlock = builder.appendInt(1).build();
        }
        IntBlock multivaluedBlock;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(1)) {
            builder.beginPositionEntry();
            builder.appendInt(2);
            builder.appendInt(3);
            builder.endPositionEntry();
            multivaluedBlock = builder.build();
        }
        assertFalse(singleValueBlock.mayHaveMultivaluedFields());
        assertTrue(multivaluedBlock.mayHaveMultivaluedFields());

        TestColumn column = TestColumn.create("some-field", DataType.INTEGER, true);
        TestCase testCase = new TestCase(
            List.of(column),
            List.of(
                new TestPage(List.of(TestBlock.create(column, singleValueBlock))),
                new TestPage(List.of(TestBlock.create(column, multivaluedBlock)))
            )
        );

        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase)) {
            compareEsqlAndArrow(testCase, root);
            assertListLayout((ListVector) root.getVector("some-field"), 0, 1, 3);
        }
    }

    /**
     * Test a multivalued field with variable size values.
     */
    public void testMultivalueString() throws IOException {
        BytesRefBlock block;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(0)) {
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("a"));
            builder.appendBytesRef(new BytesRef("b"));
            builder.endPositionEntry();

            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("c"));
            builder.appendBytesRef(new BytesRef("d"));
            builder.endPositionEntry();

            block = builder.build();
        }

        var column = TestColumn.create("some-field", DataType.TEXT);
        TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));

        compareEsqlAndArrow(testCase);
    }

    // Test exercising Arrow's multivalue API
    public void testMultiValueArrow() throws IOException {

        byte[] bytes;

        try (ListVector listVector = ListVector.empty("some-field", ALLOCATOR)) {
            UnionListWriter writer = listVector.getWriter();

            writer.startList();
            writer.writeInt(42); // 0x2A
            writer.writeInt(43); // 0x2A
            writer.endList();

            writer.startList();
            // Size is zero without a writeNull()
            writer.writeNull(); // Adds a null value in that list
            writer.endList();

            writer.startList();
            writer.writeInt(44); // 0x2C
            writer.writeInt(45); // 0x2D
            writer.endList();

            writer.startList();
            writer.writeInt(46); // 0x2E
            writer.endList();

            listVector.setValueCount(4);
            bytes = getBytes(listVector);
        }

        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(bytes), ALLOCATOR)) {
            var root = reader.getVectorSchemaRoot();
            reader.loadNextBatch();

            ListVector listVector = (ListVector) root.getVector("some-field");

            assertEquals(4, listVector.getValueCount());
            assertEquals(List.of(42, 43), listVector.getObject(0));
            assertEquals(Collections.singletonList((Integer) null), listVector.getObject(1));
            assertEquals(List.of(44, 45), listVector.getObject(2));
            assertEquals(List.of(46), listVector.getObject(3));
        }
    }

    private static byte[] getBytes(ListVector listVector) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        var fields = List.of(listVector.getField());
        List<FieldVector> vectors = List.of(listVector);

        try (
            VectorSchemaRoot root = new VectorSchemaRoot(fields, vectors);
            ArrowStreamWriter arrowWriter = new ArrowStreamWriter(root, null, baos);
        ) {
            arrowWriter.start();
            arrowWriter.writeBatch();
            arrowWriter.end();
        }
        return baos.toByteArray();
    }

    /**
     * Test a random set of types/columns/pages/densities
     */
    public void testRandomTypesAndSize() throws IOException {

        // Shuffle types to randomize their succession in the Arrow stream
        List<DataType> types = new ArrayList<>(VALUE_TYPES.keySet());
        Collections.shuffle(types, random());

        List<TestColumn> columns = types.stream().map(type -> TestColumn.create("col-" + type.outputType(), type)).toList();

        List<TestPage> pages = IntStream
            // 1 to 10 pages of random density and 1 to 1000 values
            .range(0, randomIntBetween(1, 100))
            .mapToObj(i -> TestPage.create(blockFactory, columns))
            .toList();

        TestCase testCase = new TestCase(columns, pages);

        compareEsqlAndArrow(testCase);
    }

    public void testTransformedColumnsWithRecycledPages() throws IOException {
        int positions = (PageCacheRecycler.INT_PAGE_SIZE / 2) / Integer.BYTES;
        List<TestColumn> columns = Stream.of(DataType.IP, DataType.VERSION, DataType.SOURCE, DataType.FLATTENED)
            .map(type -> TestColumn.create("col-" + type.outputType(), type))
            .toList();
        List<TestBlock> blocks = columns.stream()
            .map(col -> TestBlock.create(blockFactory, col, randomFrom(Density.Dense, Density.Sparse), positions))
            .toList();
        compareEsqlAndArrow(new TestCase(columns, List.of(new TestPage(blocks))));
    }

    public void testTransformedValuesAreConvertedOnce() throws IOException {
        AtomicInteger conversionCount = new AtomicInteger();
        var formatter = new BytesRefArrowFormatter.TransformedBytesRef(
            new ArrowResponseState(),
            DataType.KEYWORD,
            Types.MinorType.VARCHAR,
            (value, scratch) -> {
                conversionCount.incrementAndGet();
                return value;
            }
        );
        var nodes = new ArrayList<ArrowFieldNode>();
        var bufs = new ArrayList<ArrowBuf>();
        var bufWriters = new ArrayList<BlockArrowFormatter.BufWriter>();
        var releasables = new ArrayList<Releasable>();
        try (
            BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(3);
            BytesRefBlock block = builder.appendBytesRef(new BytesRef("one")).appendNull().appendBytesRef(new BytesRef("two")).build();
            RecyclerBytesStreamOutput out = new RecyclerBytesStreamOutput(bigArrays.bytesRefRecycler())
        ) {
            formatter.convert(block, false, nodes, bufs, bufWriters, releasables);
            assertEquals(2, conversionCount.get());
            assertEquals(1, nodes.size());
            assertEquals(3, nodes.getFirst().getLength());
            assertEquals(1, nodes.getFirst().getNullCount());

            for (BlockArrowFormatter.BufWriter writer : bufWriters) {
                writer.write(out);
            }
            assertEquals(2, conversionCount.get());
        } finally {
            Releasables.close(releasables);
        }
    }

    public void testTransformedBytesRefAllNullShortCircuit() throws IOException {
        AtomicInteger conversionCount = new AtomicInteger();
        var formatter = new BytesRefArrowFormatter.TransformedBytesRef(
            new ArrowResponseState(),
            DataType.KEYWORD,
            Types.MinorType.VARCHAR,
            (value, scratch) -> {
                conversionCount.incrementAndGet();
                return value;
            }
        );
        for (boolean asList : new boolean[] { false, true }) {
            var nodes = new ArrayList<ArrowFieldNode>();
            var bufs = new ArrayList<ArrowBuf>();
            var bufWriters = new ArrayList<BlockArrowFormatter.BufWriter>();
            var releasables = new ArrayList<Releasable>();
            try (
                Block nullBlock = blockFactory.newConstantNullBlock(4);
                RecyclerBytesStreamOutput out = new RecyclerBytesStreamOutput(bigArrays.bytesRefRecycler())
            ) {
                formatter.convert(nullBlock, asList, nodes, bufs, bufWriters, releasables);
                assertEquals(0, conversionCount.get());
                assertTrue("All-null block should not allocate a transformed block", releasables.isEmpty());
                if (asList) {
                    assertEquals(2, nodes.size());
                    assertEquals(4, nodes.get(0).getLength());
                    assertEquals(4, nodes.get(0).getNullCount());
                    assertEquals(0, nodes.get(1).getLength());
                    assertEquals(0, nodes.get(1).getNullCount());
                } else {
                    assertEquals(1, nodes.size());
                    assertEquals(4, nodes.getFirst().getLength());
                    assertEquals(4, nodes.getFirst().getNullCount());
                }
                for (int i = 0; i < bufWriters.size(); i++) {
                    assertEquals(bufs.get(i).writerIndex(), bufWriters.get(i).write(out));
                }
            } finally {
                Releasables.close(releasables);
            }
        }
    }

    public void testAsJsonSingleValuedEmptyBytesRefBecomesNull() throws IOException {
        for (DataType type : List.of(DataType.SOURCE, DataType.FLATTENED)) {
            BytesRefBlock mixedBlock;
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(5)) {
                mixedBlock = builder.appendBytesRef(new BytesRef())
                    .appendBytesRef(new BytesRef("{\"a\":1}"))
                    .appendNull()
                    .appendBytesRef(new BytesRef())
                    .appendBytesRef(new BytesRef("{\"b\":2}"))
                    .build();
            }
            BytesRefBlock allEmptyBlock;
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(2)) {
                allEmptyBlock = builder.appendBytesRef(new BytesRef()).appendBytesRef(new BytesRef()).build();
            }

            ArrowResponse response = new ArrowResponse(
                List.of(new ArrowResponse.Column(type, "json")),
                List.of(new Page(mixedBlock), new Page(allEmptyBlock))
            );
            try (
                mixedBlock;
                allEmptyBlock;
                ReleasableBytesReference bytes = serializeBlocksDirectly(response);
                ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
                VectorSchemaRoot root = reader.getVectorSchemaRoot()
            ) {
                BlockArrowFormatter formatter = ArrowResponse.newFormatter(type);
                assertFieldNodes(formatter, mixedBlock, false, new ArrowFieldNode(5, 3));
                assertFieldNodes(formatter, allEmptyBlock, false, new ArrowFieldNode(2, 2));

                assertTrue(reader.loadNextBatch());
                VarCharVector vector = (VarCharVector) root.getVector("json");
                assertEquals(5, vector.getValueCount());
                assertEquals(3, vector.getNullCount());
                assertTrue(vector.isNull(0));
                assertFalse(vector.isNull(1));
                assertEquals("{\"a\":1}", new String(vector.get(1), StandardCharsets.UTF_8));
                assertTrue(vector.isNull(2));
                assertTrue(vector.isNull(3));
                assertFalse(vector.isNull(4));
                assertEquals("{\"b\":2}", new String(vector.get(4), StandardCharsets.UTF_8));

                assertTrue(reader.loadNextBatch());
                assertEquals(2, vector.getValueCount());
                assertEquals(2, vector.getNullCount());
                assertTrue(vector.isNull(0));
                assertTrue(vector.isNull(1));

                assertFalse(reader.loadNextBatch());
            }
        }
    }

    public void testAsJsonMultivaluedEmptyBytesRefHandledCleanly() throws IOException {
        for (DataType type : List.of(DataType.SOURCE, DataType.FLATTENED)) {
            BytesRefBlock mixedBlock;
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(6)) {
                // Row 0: multivalued with leading/trailing empties -> shrinks to 1 element
                builder.beginPositionEntry()
                    .appendBytesRef(new BytesRef())
                    .appendBytesRef(new BytesRef("{\"a\":1}"))
                    .appendBytesRef(new BytesRef())
                    .endPositionEntry();
                // Row 1: multivalued with all empties -> becomes null position
                builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(new BytesRef()).endPositionEntry();
                // Row 2: explicit null
                builder.appendNull();
                // Row 3: multivalued with middle empty -> shrinks to 2 elements
                builder.beginPositionEntry()
                    .appendBytesRef(new BytesRef("{\"b\":2}"))
                    .appendBytesRef(new BytesRef())
                    .appendBytesRef(new BytesRef("{\"c\":3}"))
                    .endPositionEntry();
                // Row 4: single empty value -> becomes null position
                builder.appendBytesRef(new BytesRef());
                // Row 5: single valid value -> 1 element list
                builder.appendBytesRef(new BytesRef("{\"d\":4}"));
                mixedBlock = builder.build();
            }
            BytesRefBlock allEmptyMultivalued;
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(2)) {
                builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(new BytesRef()).endPositionEntry();
                builder.appendBytesRef(new BytesRef());
                allEmptyMultivalued = builder.build();
            }

            ArrowResponse response = new ArrowResponse(
                List.of(new ArrowResponse.Column(type, "json")),
                List.of(new Page(mixedBlock), new Page(allEmptyMultivalued))
            );
            try (
                mixedBlock;
                allEmptyMultivalued;
                ReleasableBytesReference bytes = serializeBlocksDirectly(response);
                ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
                VectorSchemaRoot root = reader.getVectorSchemaRoot()
            ) {
                BlockArrowFormatter formatter = ArrowResponse.newFormatter(type);
                assertFieldNodes(formatter, mixedBlock, true, new ArrowFieldNode(6, 3), new ArrowFieldNode(4, 0));
                assertFieldNodes(formatter, allEmptyMultivalued, true, new ArrowFieldNode(2, 2), new ArrowFieldNode(0, 0));

                assertTrue(reader.loadNextBatch());
                ListVector listVector = (ListVector) root.getVector("json");
                assertEquals(6, listVector.getValueCount());
                assertEquals(3, listVector.getNullCount());
                assertListLayout(listVector, 0, 1, 1, 1, 3, 3, 4);
                assertFalse(listVector.isNull(0));
                assertTrue(listVector.isNull(1));
                assertTrue(listVector.isNull(2));
                assertFalse(listVector.isNull(3));
                assertTrue(listVector.isNull(4));
                assertFalse(listVector.isNull(5));

                VarCharVector dataVector = (VarCharVector) listVector.getDataVector();
                assertEquals(4, dataVector.getValueCount());
                assertEquals(0, dataVector.getNullCount());
                assertEquals("{\"a\":1}", new String(dataVector.get(0), StandardCharsets.UTF_8));
                assertEquals("{\"b\":2}", new String(dataVector.get(1), StandardCharsets.UTF_8));
                assertEquals("{\"c\":3}", new String(dataVector.get(2), StandardCharsets.UTF_8));
                assertEquals("{\"d\":4}", new String(dataVector.get(3), StandardCharsets.UTF_8));

                assertTrue(reader.loadNextBatch());
                assertEquals(2, listVector.getValueCount());
                assertEquals(2, listVector.getNullCount());
                assertListLayout(listVector, 0, 0, 0);
                assertTrue(listVector.isNull(0));
                assertTrue(listVector.isNull(1));

                assertFalse(reader.loadNextBatch());
            }
        }
    }

    /** A source that can't be recognised as xcontent has nothing to convert to JSON, so it becomes null, like an empty one. */
    public void testSourceSingleValuedUndetectableBytesRefBecomesNull() throws IOException {
        BytesRef undetectable = new BytesRef("not a source");
        BytesRefBlock block;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(4)) {
            block = builder.appendBytesRef(undetectable)
                .appendBytesRef(new BytesRef("{\"a\":1}"))
                .appendNull()
                .appendBytesRef(undetectable)
                .build();
        }

        ArrowResponse response = new ArrowResponse(List.of(new ArrowResponse.Column(DataType.SOURCE, "json")), List.of(new Page(block)));
        try (
            block;
            ReleasableBytesReference bytes = serializeBlocksDirectly(response);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot root = reader.getVectorSchemaRoot()
        ) {
            assertFieldNodes(ArrowResponse.newFormatter(DataType.SOURCE), block, false, new ArrowFieldNode(4, 3));

            assertTrue(reader.loadNextBatch());
            VarCharVector vector = (VarCharVector) root.getVector("json");
            assertEquals(4, vector.getValueCount());
            assertEquals(3, vector.getNullCount());
            assertTrue(vector.isNull(0));
            assertFalse(vector.isNull(1));
            assertEquals("{\"a\":1}", new String(vector.get(1), StandardCharsets.UTF_8));
            assertTrue(vector.isNull(2));
            assertTrue(vector.isNull(3));

            assertFalse(reader.loadNextBatch());
        }
    }

    public void testNestedColumnCarriesTheTreeOfItsChildren() throws IOException {
        BytesRefBlock block;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(1)) {
            block = builder.appendBytesRef(new BytesRef("[{\"qty\":1}]")).build();
        }
        List<Map<String, Object>> children = CollectionSchema.of(CollectionSchema.Child.of("qty", DataType.LONG)).tree();
        ArrowResponse response = new ArrowResponse(
            List.of(new ArrowResponse.Column(DataType.NESTED, "items", children)),
            List.of(new Page(block))
        );
        try (
            block;
            ReleasableBytesReference bytes = serializeBlocksDirectly(response);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot root = reader.getVectorSchemaRoot()
        ) {
            Map<String, String> metadata = root.getSchema().findField("items").getMetadata();
            assertThat(metadata.get(BlockArrowFormatter.ESQL_TYPE_METADATA), equalTo("nested"));
            assertThat(metadata.get(BlockArrowFormatter.ESQL_CHILDREN_METADATA), equalTo("[{\"name\":\"qty\",\"type\":\"long\"}]"));
            assertTrue(reader.loadNextBatch());
            VarCharVector vector = (VarCharVector) root.getVector("items");
            assertThat(new String(vector.get(0), StandardCharsets.UTF_8), equalTo("[{\"qty\":1}]"));
        }
    }

    public void testColumnWithoutChildrenHasNoTree() throws IOException {
        ArrowResponse response = new ArrowResponse(List.of(new ArrowResponse.Column(DataType.NESTED, "items")), List.of());
        try (
            ReleasableBytesReference bytes = serializeBlocksDirectly(response);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot root = reader.getVectorSchemaRoot()
        ) {
            assertThat(root.getSchema().findField("items").getMetadata().get(BlockArrowFormatter.ESQL_CHILDREN_METADATA), nullValue());
        }
    }

    /** In a multivalued position, undetectable sources are skipped, and a position left with no values becomes null. */
    public void testSourceMultivaluedUndetectableBytesRefIsSkipped() throws IOException {
        BytesRef undetectable = new BytesRef("not a source");
        BytesRefBlock block;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(6)) {
            // Row 0: one undetectable value and one valid -> shrinks to 1 element
            builder.beginPositionEntry().appendBytesRef(undetectable).appendBytesRef(new BytesRef("{\"a\":1}")).endPositionEntry();
            // Row 1: only undetectable values -> becomes a null position
            builder.beginPositionEntry().appendBytesRef(undetectable).appendBytesRef(undetectable).endPositionEntry();
            // Row 2: single valid value -> 1 element list
            builder.appendBytesRef(new BytesRef("{\"b\":2}"));
            // Row 3: single undetectable value -> becomes a null position
            builder.appendBytesRef(undetectable);
            block = builder.build();
        }

        ArrowResponse response = new ArrowResponse(List.of(new ArrowResponse.Column(DataType.SOURCE, "json")), List.of(new Page(block)));
        try (
            block;
            ReleasableBytesReference bytes = serializeBlocksDirectly(response);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot root = reader.getVectorSchemaRoot()
        ) {
            assertFieldNodes(ArrowResponse.newFormatter(DataType.SOURCE), block, true, new ArrowFieldNode(4, 2), new ArrowFieldNode(2, 0));

            assertTrue(reader.loadNextBatch());
            ListVector listVector = (ListVector) root.getVector("json");
            assertEquals(4, listVector.getValueCount());
            assertEquals(2, listVector.getNullCount());
            assertListLayout(listVector, 0, 1, 1, 2, 2);
            assertFalse(listVector.isNull(0));
            assertTrue(listVector.isNull(1));
            assertFalse(listVector.isNull(2));
            assertTrue(listVector.isNull(3));

            VarCharVector dataVector = (VarCharVector) listVector.getDataVector();
            assertEquals(2, dataVector.getValueCount());
            assertEquals("{\"a\":1}", new String(dataVector.get(0), StandardCharsets.UTF_8));
            assertEquals("{\"b\":2}", new String(dataVector.get(1), StandardCharsets.UTF_8));

            assertFalse(reader.loadNextBatch());
        }
    }

    public void testTransformedBytesRefSkipsConverterOnEmptyValues() {
        AtomicInteger conversionCount = new AtomicInteger();
        var formatter = new BytesRefArrowFormatter.TransformedBytesRef(
            new ArrowResponseState(),
            DataType.KEYWORD,
            Types.MinorType.VARCHAR,
            (value, scratch) -> {
                assertTrue("Converter should not be called for zero-length values", value.length > 0);
                conversionCount.incrementAndGet();
                return value;
            }
        );

        BytesRefBlock singleValued;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(4)) {
            singleValued = builder.appendBytesRef(new BytesRef())
                .appendBytesRef(new BytesRef("a"))
                .appendNull()
                .appendBytesRef(new BytesRef())
                .build();
        }
        BytesRefBlock multivalued;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.beginPositionEntry()
                .appendBytesRef(new BytesRef())
                .appendBytesRef(new BytesRef("a"))
                .appendBytesRef(new BytesRef())
                .endPositionEntry();
            builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(new BytesRef()).endPositionEntry();
            builder.appendNull();
            builder.appendBytesRef(new BytesRef());
            multivalued = builder.build();
        }

        try (singleValued; multivalued) {
            assertFieldNodes(formatter, singleValued, false, new ArrowFieldNode(4, 1));
            assertEquals(1, conversionCount.get());

            assertFieldNodes(formatter, multivalued, true, new ArrowFieldNode(4, 1), new ArrowFieldNode(6, 0));
            assertEquals(2, conversionCount.get());
        }
    }

    public void testIpAndVersionEmptyBytesRefPassedThroughUnconverted() throws IOException {
        BytesRef ipv4 = StringUtils.parseIP("192.0.2.1");
        byte[] expectedIpv4 = new byte[] { (byte) 192, 0, 2, 1 };
        BytesRef version = new Version("1.2.3").toBytesRef();

        // Single-valued
        BytesRefBlock singleIp;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(3)) {
            singleIp = builder.appendBytesRef(new BytesRef()).appendBytesRef(ipv4).appendNull().build();
        }
        BytesRefBlock singleVersion;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(3)) {
            singleVersion = builder.appendBytesRef(new BytesRef()).appendBytesRef(version).appendNull().build();
        }
        ArrowResponse singleResponse = new ArrowResponse(
            List.of(new ArrowResponse.Column(DataType.IP, "ip"), new ArrowResponse.Column(DataType.VERSION, "version")),
            List.of(new Page(singleIp, singleVersion))
        );
        try (
            singleIp;
            singleVersion;
            ReleasableBytesReference bytes = serializeBlocksDirectly(singleResponse);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot root = reader.getVectorSchemaRoot()
        ) {
            assertFieldNodes(ArrowResponse.newFormatter(DataType.IP), singleIp, false, new ArrowFieldNode(3, 1));
            assertFieldNodes(ArrowResponse.newFormatter(DataType.VERSION), singleVersion, false, new ArrowFieldNode(3, 1));

            assertTrue(reader.loadNextBatch());
            VarBinaryVector ipVector = (VarBinaryVector) root.getVector("ip");
            assertEquals(3, ipVector.getValueCount());
            assertEquals(1, ipVector.getNullCount());
            assertFalse(ipVector.isNull(0));
            assertArrayEquals(new byte[0], ipVector.get(0));
            assertFalse(ipVector.isNull(1));
            assertArrayEquals(expectedIpv4, ipVector.get(1));
            assertTrue(ipVector.isNull(2));

            VarCharVector versionVector = (VarCharVector) root.getVector("version");
            assertEquals(3, versionVector.getValueCount());
            assertEquals(1, versionVector.getNullCount());
            assertFalse(versionVector.isNull(0));
            assertEquals("", new String(versionVector.get(0), StandardCharsets.UTF_8));
            assertFalse(versionVector.isNull(1));
            assertEquals("1.2.3", new String(versionVector.get(1), StandardCharsets.UTF_8));
            assertTrue(versionVector.isNull(2));

            assertFalse(reader.loadNextBatch());
        }

        // Multivalued
        BytesRefBlock mvIp;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(ipv4).endPositionEntry();
            builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(new BytesRef()).endPositionEntry();
            builder.appendNull();
            builder.appendBytesRef(new BytesRef());
            mvIp = builder.build();
        }
        BytesRefBlock mvVersion;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(version).endPositionEntry();
            builder.beginPositionEntry().appendBytesRef(new BytesRef()).appendBytesRef(new BytesRef()).endPositionEntry();
            builder.appendNull();
            builder.appendBytesRef(new BytesRef());
            mvVersion = builder.build();
        }
        ArrowResponse mvResponse = new ArrowResponse(
            List.of(new ArrowResponse.Column(DataType.IP, "ip"), new ArrowResponse.Column(DataType.VERSION, "version")),
            List.of(new Page(mvIp, mvVersion))
        );
        try (
            mvIp;
            mvVersion;
            ReleasableBytesReference bytes = serializeBlocksDirectly(mvResponse);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot root = reader.getVectorSchemaRoot()
        ) {
            assertFieldNodes(ArrowResponse.newFormatter(DataType.IP), mvIp, true, new ArrowFieldNode(4, 1), new ArrowFieldNode(5, 0));
            assertFieldNodes(
                ArrowResponse.newFormatter(DataType.VERSION),
                mvVersion,
                true,
                new ArrowFieldNode(4, 1),
                new ArrowFieldNode(5, 0)
            );

            assertTrue(reader.loadNextBatch());
            ListVector ipList = (ListVector) root.getVector("ip");
            assertEquals(4, ipList.getValueCount());
            assertEquals(1, ipList.getNullCount());
            assertListLayout(ipList, 0, 2, 4, 4, 5);
            assertFalse(ipList.isNull(0));
            assertFalse(ipList.isNull(1));
            assertTrue(ipList.isNull(2));
            assertFalse(ipList.isNull(3));

            VarBinaryVector ipData = (VarBinaryVector) ipList.getDataVector();
            assertEquals(5, ipData.getValueCount());
            assertEquals(0, ipData.getNullCount());
            assertArrayEquals(new byte[0], ipData.get(0));
            assertArrayEquals(expectedIpv4, ipData.get(1));
            assertArrayEquals(new byte[0], ipData.get(2));
            assertArrayEquals(new byte[0], ipData.get(3));
            assertArrayEquals(new byte[0], ipData.get(4));

            ListVector versionList = (ListVector) root.getVector("version");
            assertEquals(4, versionList.getValueCount());
            assertEquals(1, versionList.getNullCount());
            assertListLayout(versionList, 0, 2, 4, 4, 5);
            assertFalse(versionList.isNull(0));
            assertFalse(versionList.isNull(1));
            assertTrue(versionList.isNull(2));
            assertFalse(versionList.isNull(3));

            VarCharVector versionData = (VarCharVector) versionList.getDataVector();
            assertEquals(5, versionData.getValueCount());
            assertEquals(0, versionData.getNullCount());
            assertEquals("", new String(versionData.get(0), StandardCharsets.UTF_8));
            assertEquals("1.2.3", new String(versionData.get(1), StandardCharsets.UTF_8));
            assertEquals("", new String(versionData.get(2), StandardCharsets.UTF_8));
            assertEquals("", new String(versionData.get(3), StandardCharsets.UTF_8));
            assertEquals("", new String(versionData.get(4), StandardCharsets.UTF_8));

            assertFalse(reader.loadNextBatch());
        }
    }

    private static void assertFieldNodes(BlockArrowFormatter formatter, Block block, boolean asList, ArrowFieldNode... expected) {
        var nodes = new ArrayList<ArrowFieldNode>();
        var releasables = new ArrayList<Releasable>();
        try {
            formatter.convert(block, asList, nodes, new ArrayList<>(), new ArrayList<>(), releasables);
            assertEquals(expected.length, nodes.size());
            for (int i = 0; i < expected.length; i++) {
                assertEquals("node[" + i + "].length", expected[i].getLength(), nodes.get(i).getLength());
                assertEquals("node[" + i + "].nullCount", expected[i].getNullCount(), nodes.get(i).getNullCount());
            }
        } finally {
            Releasables.close(releasables);
        }
    }

    public void testSparseOrdinalBytesRefBlock() throws IOException {
        String version = "1.2.3";
        BytesRefBlock ordinalBlock;
        try (
            BytesRefVector constVersion = blockFactory.newConstantBytesRefVector(new Version(version).toBytesRef(), 2);
            BooleanVector.Builder maskBuilder = blockFactory.newBooleanVectorBuilder(2);
            BooleanVector mask = maskBuilder.appendBoolean(true).appendBoolean(false).build()
        ) {
            ordinalBlock = constVersion.keepMask(mask);
        }
        assertThat(ordinalBlock, instanceOf(OrdinalBytesRefBlock.class));
        assertEquals(0, ((OrdinalBytesRefBlock) ordinalBlock).getOrdinalsBlock().getInt(1));

        var nodes = new ArrayList<ArrowFieldNode>();
        var bufs = new ArrayList<ArrowBuf>();
        var releasables = new ArrayList<Releasable>();
        try {
            ArrowResponse.newFormatter(DataType.VERSION).convert(ordinalBlock, false, nodes, bufs, new ArrayList<>(), releasables);
            assertEquals(version.length(), bufs.getLast().writerIndex());
            assertEquals(1, nodes.size());
            assertEquals(2, nodes.getFirst().getLength());
            assertEquals(1, nodes.getFirst().getNullCount());
        } finally {
            Releasables.close(releasables);
        }

        TestColumn col = TestColumn.create("col-version", DataType.VERSION, false);
        compareEsqlAndArrow(new TestCase(List.of(col), List.of(new TestPage(List.of(TestBlock.create(col, ordinalBlock))))));
    }

    public void testMultivaluedTransformedBytesRefBlocksWithNulls() throws IOException {
        for (DataType type : List.of(DataType.IP, DataType.VERSION, DataType.SOURCE)) {
            var column = TestColumn.create("col-" + type.outputType(), type, true);
            Block block;
            try (Block.Builder builder = column.valueType.createBlockBuilder(blockFactory)) {
                builder.beginPositionEntry();
                column.valueType.addValue(builder, Density.Dense);
                column.valueType.addValue(builder, Density.Dense);
                builder.endPositionEntry();
                builder.appendNull();
                column.valueType.addValue(builder, Density.Dense);
                block = builder.build();
            }
            assertTrue(block.mayHaveMultivaluedFields());
            assertTrue(block.isNull(1));

            var testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, block)))));
            try (testCase; VectorSchemaRoot root = toArrowVectors(testCase)) {
                compareEsqlAndArrow(testCase, root);
                assertListLayout((ListVector) root.getVector(column.name), 0, 2, 2, 3);
            }
        }
    }

    public void testMultivaluedOrdinalBytesRefBlockLayout() throws IOException {
        BytesRefBlock ordinalBlock;
        try (
            IntBlock.Builder ordinals = blockFactory.newIntBlockBuilder(3);
            BytesRefVector.Builder dictionary = blockFactory.newBytesRefVectorBuilder(3)
        ) {
            ordinals.beginPositionEntry();
            ordinals.appendInt(0);
            ordinals.appendInt(1);
            ordinals.endPositionEntry();
            ordinals.appendNull();
            ordinals.appendInt(2);
            dictionary.appendBytesRef(new Version("1.2.3").toBytesRef());
            dictionary.appendBytesRef(new Version("2.0.0").toBytesRef());
            dictionary.appendBytesRef(new Version("3.0.0").toBytesRef());
            ordinalBlock = new OrdinalBytesRefBlock(ordinals.build(), dictionary.build());
        }

        var column = TestColumn.create("some-field", DataType.VERSION, true);
        TestCase testCase = new TestCase(List.of(column), List.of(new TestPage(List.of(TestBlock.create(column, ordinalBlock)))));
        try (testCase; VectorSchemaRoot root = toArrowVectors(testCase)) {
            compareEsqlAndArrow(testCase, root);
            assertListLayout((ListVector) root.getVector("some-field"), 0, 2, 2, 3);
        }
    }

    public void testAsNullIgnoresListWrapping() throws IOException {
        for (DataType type : List.of(DataType.NULL, DataType.UNSUPPORTED)) {
            BlockArrowFormatter formatter = ArrowResponse.newFormatter(type);
            BitSet nulls = new BitSet(2);
            nulls.set(0, 2);
            DoubleBlock block = blockFactory.newDoubleArrayBlock(
                new double[] { 0.0, 0.0 },
                2,
                new int[] { 0, 1, 2 },
                nulls,
                randomFrom(Block.MvOrdering.values())
            );
            assertTrue(block.mayHaveMultivaluedFields());
            assertTrue(block.areAllValuesNull());
            assertFalse(formatter.isMultivalued("null_col", block));

            expectThrows(
                AssertionError.class,
                () -> formatter.convert(block, true, new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>())
            );

            try (
                block;
                ArrowResponse response = new ArrowResponse(List.of(new ArrowResponse.Column(type, "null_col")), List.of(new Page(block)));
                ReleasableBytesReference bytes = serializeBlocksDirectly(response);
                ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
                VectorSchemaRoot root = reader.getVectorSchemaRoot()
            ) {
                assertTrue(reader.loadNextBatch());
                FieldVector vector = root.getVector("null_col");
                assertThat(vector, instanceOf(NullVector.class));
                Field schemaField = root.getSchema().findField("null_col");
                assertEquals(Types.MinorType.NULL.getType(), schemaField.getType());
                assertEquals(type.outputType(), schemaField.getMetadata().get(BlockArrowFormatter.ESQL_TYPE_METADATA));
                assertEquals(2, vector.getValueCount());
                assertEquals(2, vector.getNullCount());
                assertTrue(vector.isNull(0));
                assertTrue(vector.isNull(1));
                assertFalse(reader.loadNextBatch());
            }
        }
    }

    private static void assertListLayout(ListVector vector, int... expectedOffsets) {
        assertEquals(expectedOffsets.length - 1, vector.getValueCount());
        for (int row = 0; row < vector.getValueCount(); row++) {
            assertEquals(expectedOffsets[row], vector.getElementStartIndex(row));
            assertEquals(expectedOffsets[row + 1], vector.getElementEndIndex(row));
        }
        assertEquals(expectedOffsets[expectedOffsets.length - 1], vector.getDataVector().getValueCount());
    }

    // ---------------------------------------------------------------------------------------------
    // Test harness

    private void compareEsqlAndArrow(TestCase testCase) throws IOException {
        try (testCase; VectorSchemaRoot arrowVectors = toArrowVectors(testCase)) {
            compareEsqlAndArrow(testCase, arrowVectors);
        }
    }

    private void compareEsqlAndArrow(TestCase testCase, VectorSchemaRoot root) {
        for (int i = 0; i < testCase.columns.size(); i++) {
            compareEsqlAndArrow(testCase, i, root, i);
        }
    }

    private void compareEsqlAndArrow(TestCase testCase, int esqlColumn, VectorSchemaRoot root, int arrowColumn) {
        // Check esql type in the metadata
        var metadata = root.getSchema().getFields().get(arrowColumn).getMetadata();
        assertEquals(testCase.columns.get(esqlColumn).type.outputType(), metadata.get(BlockArrowFormatter.ESQL_TYPE_METADATA));

        // Check type-specific metadata, that is on the child field for multivalued columns
        var valueType = testCase.columns.get(esqlColumn).valueType;
        var valueVector = root.getVector(arrowColumn) instanceof ListVector list ? list.getDataVector() : root.getVector(arrowColumn);
        valueType.checkMetadata(valueVector.getField().getMetadata());

        // Check values
        var esqlValuesIterator = new EsqlValuesIterator(testCase, esqlColumn);
        var arrowValuesIterator = new ArrowValuesIterator(root.getVector(arrowColumn), testCase.columns.get(esqlColumn).valueType);

        int line = 0;

        while (esqlValuesIterator.hasNext() && arrowValuesIterator.hasNext()) {
            Object esqlValue = esqlValuesIterator.next();
            Object arrowValue = arrowValuesIterator.next();
            assertEquals(("line " + line), esqlValue, arrowValue);
            line++;
        }

        // Make sure we entirely consumed both sides.
        assertFalse(esqlValuesIterator.hasNext());
        assertFalse(arrowValuesIterator.hasNext());
    }

    private VectorSchemaRoot toArrowVectors(TestCase testCase) throws IOException {
        return toArrowVectors(testCase, new boolean[testCase.columns.size()]);
    }

    private VectorSchemaRoot toArrowVectors(TestCase testCase, boolean[] dropColumns) throws IOException {
        ArrowResponse response = new ArrowResponse(
            testCase.columns.stream().map(c -> new ArrowResponse.Column(c.type, c.name)).toList(),
            testCase.pages.stream().map(p -> new Page(p.blocks.stream().map(b -> b.block).toArray(Block[]::new))).toList(),
            dropColumns
        );

        assertEquals("application/vnd.apache.arrow.stream", response.getResponseContentTypeString());

        try (
            ReleasableBytesReference bytes = serializeBlocksDirectly(response);
            ArrowStreamReader reader = new ArrowStreamReader(bytes.streamInput(), ALLOCATOR);
            VectorSchemaRoot readerRoot = reader.getVectorSchemaRoot();
        ) {
            VectorSchemaRoot root = VectorSchemaRoot.create(readerRoot.getSchema(), ALLOCATOR);
            root.allocateNew();

            while (reader.loadNextBatch()) {
                VectorSchemaRootAppender.append(root, readerRoot);
            }

            return root;
        }
    }

    /**
     * An iterator over values of a column across all pages.
     */
    static class EsqlValuesIterator implements Iterator<Object> {
        private final int fieldPos;
        private final ValueType type;
        private final Iterator<TestPage> pages;

        private TestPage page;
        private int position;

        EsqlValuesIterator(TestCase testCase, int column) {
            this.fieldPos = column;
            this.type = testCase.columns.get(column).valueType;
            this.position = 0;
            this.pages = testCase.pages.iterator();
            this.page = pages.next();
        }

        @Override
        public boolean hasNext() {
            return page != null;
        }

        @Override
        public Object next() {
            if (page == null) {
                throw new NoSuchElementException();
            }
            Block block = page.blocks.get(fieldPos).block;
            Object result = block.isNull(position) ? null : type.valueAt(block, position, new BytesRef());
            position++;
            if (position >= block.getPositionCount()) {
                position = 0;
                page = pages.hasNext() ? pages.next() : null;
            }
            return result;
        }
    }

    static class ArrowValuesIterator implements Iterator<Object> {
        private final ValueType type;
        private ValueVector vector;
        private int position;

        ArrowValuesIterator(TestCase testCase, VectorSchemaRoot root, int column) {
            this(root.getVector(column), testCase.columns.get(column).valueType);
        }

        ArrowValuesIterator(ValueVector vector, ValueType type) {
            this.vector = vector;
            this.type = type;
        }

        @Override
        public boolean hasNext() {
            return vector != null;
        }

        @Override
        public Object next() {
            if (vector == null) {
                throw new NoSuchElementException();
            }
            Object result = vector.isNull(position) ? null : type.valueAt(vector, position);
            position++;
            if (position >= vector.getValueCount()) {
                vector = null;
            }
            return result;
        }
    }

    private ReleasableBytesReference serializeBlocksDirectly(ArrowResponse body) throws IOException {
        // Ensure there's a single part, this will fail if we ever change it.
        assertTrue(body.isLastPart());

        List<ReleasableBytesReference> ourEncoding = new ArrayList<>();
        boolean success = false;
        try {
            while (body.isPartComplete() == false) {
                ourEncoding.add(body.encodeChunk(1500, bigArrays.bytesRefRecycler()));
            }
            BytesReference composite = CompositeBytesReference.of(ourEncoding.toArray(BytesReference[]::new));
            success = true;
            return new ReleasableBytesReference(composite, () -> Releasables.close(ourEncoding));
        } finally {
            if (success == false) {
                Releasables.close(ourEncoding);
            }
        }
    }

    record TestCase(List<TestColumn> columns, List<TestPage> pages) implements Releasable {
        @Override
        public void close() {
            Releasables.close(pages);
        }

        @Override
        public String toString() {
            return pages.size() + " pages of " + columns.stream().map(c -> c.type().outputType()).collect(Collectors.joining("|"));
        }
    }

    record TestColumn(String name, DataType type, ValueType valueType, boolean multivalue) {
        static TestColumn create(String name, DataType type) {
            return create(name, type, SINGLE_VALUED_TYPES.contains(type) == false && randomBoolean());
        }

        static TestColumn create(String name, DataType type, boolean multivalue) {
            if (multivalue && SINGLE_VALUED_TYPES.contains(type)) {
                throw new IllegalArgumentException("[" + type.outputType() + "] columns are always single-valued");
            }
            return new TestColumn(name, type, VALUE_TYPES.get(type), multivalue);
        }
    }

    record TestPage(List<TestBlock> blocks) implements Releasable {

        @Override
        public void close() {
            Releasables.close(blocks);
        }

        static TestPage create(BlockFactory factory, List<TestColumn> columns) {
            int size = randomIntBetween(1, 1000);
            return new TestPage(columns.stream().map(column -> TestBlock.create(factory, column, size)).toList());
        }

        @Override
        public String toString() {
            return blocks.get(0).block.getPositionCount()
                + " items - "
                + blocks.stream().map(b -> b.density.toString()).collect(Collectors.joining("|"));
        }
    }

    record TestBlock(TestColumn column, Block block, Density density) implements Releasable {

        @Override
        public void close() {
            block.close();
        }

        static TestBlock create(TestColumn column, Block block) {
            Density density;
            if (block.areAllValuesNull()) {
                density = Density.Empty;
            } else if (block.mayHaveNulls()) {
                density = Density.Sparse;
            } else {
                density = Density.Dense;
            }
            return new TestBlock(column, block, density);
        }

        static TestBlock create(BlockFactory factory, TestColumn column, int positions) {
            return create(factory, column, randomFrom(Density.values()), positions);
        }

        static TestBlock create(BlockFactory factory, TestColumn column, Density density, int positions) {
            ValueType valueType = column.valueType();
            Block block;
            if (density == Density.Empty) {
                block = factory.newConstantNullBlock(positions);
            } else {
                try (Block.Builder builder = valueType.createBlockBuilder(factory)) {
                    int start = 0;
                    if (density == Density.Sparse && positions >= 2) {
                        // Make sure it's really sparse even if randomness of values may decide otherwise
                        valueType.addValue(builder, Density.Dense);
                        valueType.addValue(builder, Density.Empty);
                        start = 2;
                    }
                    for (int i = start; i < positions; i++) {
                        // If multivalued, randomly insert a series of values if the type isn't null (nulls are not allowed in multivalues)
                        if (column.multivalue && column.valueType != NULL_VALUES && randomBoolean()) {
                            builder.beginPositionEntry();
                            int numEntries = randomIntBetween(2, 5);
                            for (int j = 0; j < numEntries; j++) {
                                valueType.addValue(builder, Density.Dense);
                            }
                            builder.endPositionEntry();
                        } else {
                            valueType.addValue(builder, density);
                        }
                    }
                    // Will create an ArrayBlock if there are null values, VectorBlock otherwise
                    block = builder.build();
                }
                assertEquals(positions, block.getPositionCount());
            }
            return new TestBlock(column, block, density);
        }
    }

    public enum Density {
        Empty,
        Sparse,
        Dense;

        boolean nextIsNull() {
            return switch (this) {
                case Empty -> true;
                case Sparse -> randomBoolean();
                case Dense -> false;
            };
        }
    }

    interface ValueType {
        Block.Builder createBlockBuilder(BlockFactory factory);

        void addValue(Block.Builder builder, Density density);

        Object valueAt(Block block, int position, BytesRef scratch);

        Object valueAt(ValueVector arrowVec, int position);

        /**
         * Check the metadata of the Arrow field that holds the values (the child field for multivalued columns).
         * Does nothing by default.
         */
        default void checkMetadata(Map<String, String> metadata) {}
    }

    public static class ValueTypeImpl<BlockBT extends Block.Builder, BlockT extends Block, VectorT extends ValueVector>
        implements
            ValueType {
        private final String name;
        private final Function<BlockFactory, BlockBT> builderCreator;
        private final Consumer<BlockBT> valueAdder;
        private final TriFunction<BlockT, Integer, BytesRef, Object> blockGetter;
        private final BiFunction<VectorT, Integer, Object> vectorGetter;
        private final Consumer<Map<String, String>> metadataChecker;

        public ValueTypeImpl(
            String name,
            Function<BlockFactory, BlockBT> builderCreator,
            Consumer<BlockBT> valueAdder,
            TriFunction<BlockT, Integer, BytesRef, Object> blockGetter,
            BiFunction<VectorT, Integer, Object> vectorGetter
        ) {
            this(name, builderCreator, valueAdder, blockGetter, vectorGetter, metadata -> {});
        }

        public ValueTypeImpl(
            String name,
            Function<BlockFactory, BlockBT> builderCreator,
            Consumer<BlockBT> valueAdder,
            TriFunction<BlockT, Integer, BytesRef, Object> blockGetter,
            BiFunction<VectorT, Integer, Object> vectorGetter,
            Consumer<Map<String, String>> metadataChecker
        ) {
            this.name = name;
            this.builderCreator = builderCreator;
            this.valueAdder = valueAdder;
            this.blockGetter = blockGetter;
            this.vectorGetter = vectorGetter;
            this.metadataChecker = metadataChecker;
        }

        @Override
        public Block.Builder createBlockBuilder(BlockFactory factory) {
            return builderCreator.apply(factory);
        }

        @Override
        public void checkMetadata(Map<String, String> metadata) {
            metadataChecker.accept(metadata);
        }

        @Override
        @SuppressWarnings("unchecked")
        public void addValue(Block.Builder builder, Density density) {
            if (density.nextIsNull()) {
                builder.appendNull();
            } else {
                valueAdder.accept((BlockBT) builder);
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public Object valueAt(Block block, int position, BytesRef scratch) {
            // Build the list of values
            var values = new ArrayList<>();
            for (int i = block.getFirstValueIndex(position); i < block.getFirstValueIndex(position + 1); i++) {
                values.add(blockGetter.apply((BlockT) block, i, scratch));
                scratch = new BytesRef(); // do not overwrite previous value
            }
            return values.size() == 1 ? values.getFirst() : values;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Object valueAt(ValueVector arrowVec, int position) {
            if (arrowVec instanceof ListVector listVector) {
                var type = listVector.getField().getMetadata().get(BlockArrowFormatter.ESQL_TYPE_METADATA);
                // Build the list of values
                var valueVec = listVector.getDataVector();
                var values = new ArrayList<>();
                for (int i = listVector.getElementStartIndex(position); i < listVector.getElementEndIndex(position); i++) {
                    values.add(vectorGetter.apply((VectorT) valueVec, i));
                }
                return values.size() == 1 ? values.getFirst() : values;
            } else {
                return vectorGetter.apply((VectorT) arrowVec, position);
            }
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
