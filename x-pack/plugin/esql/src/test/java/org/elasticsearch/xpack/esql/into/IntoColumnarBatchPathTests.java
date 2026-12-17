/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.bulk.BulkItemRequest;
import org.elasticsearch.action.bulk.BulkShardBatch;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ExponentialHistogramBlockBuilder;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestBlockBuilder;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramCircuitBreaker;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineBatch;
import org.elasticsearch.index.mapper.AbstractShardBatchMapperResolveTestCase;
import org.elasticsearch.index.mapper.BatchMappingShardContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes;
import org.elasticsearch.xpack.esql.into.IntoTestTypes.TypeCase;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.into.IntoTestTypes.TYPES;
import static org.elasticsearch.xpack.esql.into.IntoTestTypes.WITHOUT_BATCH_SUPPORT;
import static org.hamcrest.Matchers.equalTo;

// The batch mapper answers null when it cannot take a batch, and the write is then indexed again through the row path, which hides it.
public class IntoColumnarBatchPathTests extends AbstractShardBatchMapperResolveTestCase {

    private static final BlockFactory BLOCK_FACTORY = TestBlockFactory.getNonBreakingInstance();

    // These numeric types are written as an integer or a double, as the types that are listed here are, and their mappers are covered by
    // the columnar compatibility tests of NumberFieldMapper and ScaledFloatFieldMapper.
    private static final Set<DataType> SAME_ESCF_SHAPE_AS_ANOTHER_TYPE = EnumSet.of(
        DataType.BYTE,
        DataType.SHORT,
        DataType.HALF_FLOAT,
        DataType.FLOAT,
        DataType.SCALED_FLOAT
    );

    // The blocks of the page that is written for each ES|QL type. A type with two rows, of different shapes, shows a batch that is refused
    // because its rows differ.
    private static final Map<DataType, Function<BlockFactory, Block>> BLOCKS = Map.ofEntries(
        Map.entry(DataType.BOOLEAN, f -> f.newConstantBooleanBlockWith(true, 1)),
        Map.entry(DataType.INTEGER, f -> f.newConstantIntBlockWith(3, 1)),
        Map.entry(DataType.LONG, f -> f.newConstantLongBlockWith(4L, 1)),
        Map.entry(DataType.UNSIGNED_LONG, f -> f.newConstantLongBlockWith(NumericUtils.asLongUnsigned(BigInteger.valueOf(5L)), 1)),
        Map.entry(DataType.DOUBLE, f -> f.newConstantDoubleBlockWith(1.5, 1)),
        Map.entry(DataType.KEYWORD, f -> f.newConstantBytesRefBlockWith(new BytesRef("hello"), 1)),
        Map.entry(DataType.TEXT, f -> f.newConstantBytesRefBlockWith(new BytesRef("hello world"), 1)),
        Map.entry(DataType.DATETIME, f -> f.newConstantLongBlockWith(1_768_480_496_789L, 1)),
        Map.entry(DataType.DATE_NANOS, f -> f.newConstantLongBlockWith(1_768_480_496_789_123_456L, 1)),
        Map.entry(DataType.IP, f -> f.newConstantBytesRefBlockWith(EsqlDataTypeConverter.stringToIP("192.168.1.1"), 1)),
        Map.entry(DataType.VERSION, f -> f.newConstantBytesRefBlockWith(EsqlDataTypeConverter.stringToVersion("1.2.3"), 1)),
        Map.entry(DataType.GEO_POINT, f -> f.newConstantBytesRefBlockWith(SpatialCoordinateTypes.GEO.wktToWkb("POINT(1 2)"), 1)),
        Map.entry(DataType.HISTOGRAM, f -> {
            try (BytesRefBlock.Builder b = f.newBytesRefBlockBuilder(2)) {
                b.appendBytesRef(histogram(new double[] { 0.1, 0.5 }, new long[] { 3, 7 }));
                b.appendBytesRef(histogram(new double[] { 0.2, 0.3, 0.9 }, new long[] { 1, 2, 3 }));
                return b.build();
            }
        }),
        Map.entry(DataType.EXPONENTIAL_HISTOGRAM, f -> {
            try (ExponentialHistogramBlockBuilder b = f.newExponentialHistogramBlockBuilder(1)) {
                b.append(ExponentialHistogram.create(4, ExponentialHistogramCircuitBreaker.noop(), 1.0, 2.0, 3.0));
                return b.build();
            }
        }),
        Map.entry(DataType.TDIGEST, f -> {
            try (TDigestBlockBuilder b = f.newTDigestBlockBuilder(1)) {
                return b.appendTDigest(BlockTestUtils.randomTDigest()).build();
            }
        }),
        Map.entry(DataType.DENSE_VECTOR, f -> {
            try (FloatBlock.Builder b = f.newFloatBlockBuilder(1)) {
                return b.beginPositionEntry().appendFloat(0.5f).appendFloat(1.5f).appendFloat(2.5f).endPositionEntry().build();
            }
        }),
        Map.entry(DataType.FLATTENED, f -> {
            try (BytesRefBlock.Builder b = f.newBytesRefBlockBuilder(2)) {
                b.appendBytesRef(new BytesRef("{\"a\":\"b\"}"));
                b.appendBytesRef(new BytesRef("{\"c\":1,\"d\":{\"e\":true}}"));
                return b.build();
            }
        })
    );

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new SpatialPlugin(), new UnsignedLongMapperPlugin(), new VersionFieldPlugin(Settings.EMPTY), new AnalyticsPlugin());
    }

    public void testEveryTypeIsMappedOnTheBatchPath() throws IOException {
        // Every type is mapped before the test asserts, so that a failure lists all the types that fall back, and not only the first.
        List<String> fallbacks = new ArrayList<>();
        for (TypeCase type : TYPES) {
            if (WITHOUT_BATCH_SUPPORT.contains(type.type()) || SAME_ESCF_SHAPE_AS_ANOTHER_TYPE.contains(type.type())) {
                continue;
            }
            Function<BlockFactory, Block> block = BLOCKS.get(type.type());
            assertNotNull("no block for " + type.type(), block);
            if (mapsOnTheBatchPath(type, block.apply(BLOCK_FACTORY)) == false) {
                fallbacks.add(type.name());
            }
        }
        assertThat("types that fall back to the row path", fallbacks, equalTo(List.of()));
    }

    /**
     * A column of numbers with single values and arrays is a union, which falls back. Such numbers are written as arrays only, see
     * {@code PageToEscfBatch#asArrays}.
     */
    public void testNumbersOfBothCardinalitiesAreMappedOnTheBatchPath() throws IOException {
        Map<DataType, Function<BlockFactory, Block>> blocks = Map.of(DataType.LONG, f -> {
            try (LongBlock.Builder b = f.newLongBlockBuilder(3)) {
                return b.appendLong(1L).beginPositionEntry().appendLong(2L).appendLong(3L).endPositionEntry().appendNull().build();
            }
        }, DataType.INTEGER, f -> {
            try (IntBlock.Builder b = f.newIntBlockBuilder(2)) {
                return b.beginPositionEntry().appendInt(1).appendInt(2).endPositionEntry().appendInt(3).build();
            }
        }, DataType.DOUBLE, f -> {
            try (DoubleBlock.Builder b = f.newDoubleBlockBuilder(2)) {
                return b.appendDouble(1.5).beginPositionEntry().appendDouble(2.5).appendDouble(3.5).endPositionEntry().build();
            }
        });
        List<String> fallbacks = new ArrayList<>();
        for (TypeCase type : TYPES) {
            Function<BlockFactory, Block> block = blocks.get(type.type());
            if (block != null && mapsOnTheBatchPath(type, block.apply(BLOCK_FACTORY)) == false) {
                fallbacks.add(type.name());
            }
        }
        assertThat("types that fall back to the row path", fallbacks, equalTo(List.of()));
    }

    private boolean mapsOnTheBatchPath(TypeCase type, Block block) throws IOException {
        MapperService mapperService = columnarMapperService(topMapping(b -> {
            b.field("dynamic", "strict");
            b.startObject("properties").field(type.name(), type.mapping()).endObject();
        }));
        IndexSettings serviceSettings = mapperService.getIndexSettings();
        Page page = new Page(block);
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
            PageToEscfBatch.append(builder, page, List.of(type.name()), List.of(type.type()));
            try (EscfBatch batch = builder.build()) {
                ShardBatchMapper.BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(
                    batch,
                    mapperService.mappingLookup(),
                    serviceSettings
                );
                if (resolution == null) {
                    return false;
                }
                int rows = page.getPositionCount();
                BulkItemRequest[] items = new BulkItemRequest[rows];
                for (int i = 0; i < rows; i++) {
                    items[i] = new BulkItemRequest(i, new IndexRequest("index").id("d" + i).source(BytesArray.EMPTY, XContentType.JSON));
                }
                BulkShardBatch.attachBatchToItems(batch, items);
                try (
                    EngineBatch mapped = ShardBatchMapper.mapColumnBatch(
                        items,
                        batch,
                        new ShardContext(mapperService, serviceSettings),
                        0,
                        rows,
                        resolution,
                        Engine.Operation.Origin.PRIMARY,
                        BytesRefRecycler.NON_RECYCLING_INSTANCE,
                        DocumentParsingProvider.EMPTY_INSTANCE
                    )
                ) {
                    return mapped != null;
                }
            }
        } finally {
            page.releaseBlocks();
        }
    }

    /** The encoding of an ES|QL histogram: a count and a value for each bucket. */
    private static BytesRef histogram(double[] values, long[] counts) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            for (int i = 0; i < values.length; i++) {
                out.writeVLong(counts[i]);
                out.writeLong(Double.doubleToRawLongBits(values[i]));
            }
            return out.bytes().toBytesRef();
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /** The shard state that {@link ShardBatchMapper#mapColumnBatch} reads, without a live shard. */
    private record ShardContext(MapperService mapperService, IndexSettings indexSettings) implements BatchMappingShardContext {
        @Override
        public long getOperationPrimaryTerm() {
            return 1L;
        }

        @Override
        public long getRelativeTimeInNanos() {
            return System.nanoTime();
        }
    }
}
