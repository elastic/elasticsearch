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
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineBatch;
import org.elasticsearch.index.mapper.AbstractShardBatchMapperResolveTestCase;
import org.elasticsearch.index.mapper.BatchMappingShardContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;

import java.io.IOException;
import java.math.BigInteger;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;

/**
 * Feeds the batch that {@link PageToEscfBatch} writes for each type to the batch mapper of a strict columnar index. The mapper answers
 * {@code null} when it cannot take a batch, and the write is then indexed again through the row path, which hides the refusal.
 */
public class IntoColumnarBatchPathTests extends AbstractShardBatchMapperResolveTestCase {

    private record TypeCase(String field, DataType type, Map<String, Object> mapping, Function<BlockFactory, Block> block) {
        TypeCase(String field, DataType type, Function<BlockFactory, Block> block) {
            this(field, type, Map.of("type", field), block);
        }
    }

    private static final BlockFactory BLOCK_FACTORY = TestBlockFactory.getNonBreakingInstance();

    // TODO: add date_range, double_range, aggregate_metric_double, point, geo_shape and shape once their mappers support batch indexing,
    // https://github.com/elastic/elasticsearch/issues/169363
    private static final List<TypeCase> TYPES = List.of(
        new TypeCase("boolean", DataType.BOOLEAN, f -> f.newConstantBooleanBlockWith(true, 1)),
        new TypeCase("byte", DataType.INTEGER, f -> f.newConstantIntBlockWith(1, 1)),
        new TypeCase("short", DataType.INTEGER, f -> f.newConstantIntBlockWith(2, 1)),
        new TypeCase("integer", DataType.INTEGER, f -> f.newConstantIntBlockWith(3, 1)),
        new TypeCase("long", DataType.LONG, f -> f.newConstantLongBlockWith(4L, 1)),
        new TypeCase(
            "unsigned_long",
            DataType.UNSIGNED_LONG,
            f -> f.newConstantLongBlockWith(NumericUtils.asLongUnsigned(BigInteger.valueOf(5L)), 1)
        ),
        new TypeCase("half_float", DataType.DOUBLE, f -> f.newConstantDoubleBlockWith(1.5, 1)),
        new TypeCase("float", DataType.DOUBLE, f -> f.newConstantDoubleBlockWith(1.5, 1)),
        new TypeCase("double", DataType.DOUBLE, f -> f.newConstantDoubleBlockWith(1.5, 1)),
        new TypeCase(
            "scaled_float",
            DataType.DOUBLE,
            Map.of("type", "scaled_float", "scaling_factor", 100),
            f -> f.newConstantDoubleBlockWith(1.5, 1)
        ),
        new TypeCase("keyword", DataType.KEYWORD, f -> f.newConstantBytesRefBlockWith(new BytesRef("hello"), 1)),
        new TypeCase("text", DataType.TEXT, f -> f.newConstantBytesRefBlockWith(new BytesRef("hello world"), 1)),
        new TypeCase("date", DataType.DATETIME, f -> f.newConstantLongBlockWith(1_768_480_496_789L, 1)),
        new TypeCase("date_nanos", DataType.DATE_NANOS, f -> f.newConstantLongBlockWith(1_768_480_496_789_123_456L, 1)),
        new TypeCase("ip", DataType.IP, f -> f.newConstantBytesRefBlockWith(EsqlDataTypeConverter.stringToIP("192.168.1.1"), 1)),
        new TypeCase("version", DataType.VERSION, f -> f.newConstantBytesRefBlockWith(EsqlDataTypeConverter.stringToVersion("1.2.3"), 1)),
        new TypeCase(
            "geo_point",
            DataType.GEO_POINT,
            f -> f.newConstantBytesRefBlockWith(SpatialCoordinateTypes.GEO.wktToWkb("POINT(1 2)"), 1)
        ),
        new TypeCase(
            "histogram",
            DataType.HISTOGRAM,
            f -> f.newConstantBytesRefBlockWith(histogram(new double[] { 0.1, 0.5 }, new long[] { 3, 7 }), 1)
        ),
        new TypeCase(
            "dense_vector",
            DataType.DENSE_VECTOR,
            // The columnar index modes leave a dense_vector unindexed by default, which the batch path does not take
            Map.of("type", "dense_vector", "dims", 3, "index", true, "similarity", "cosine"),
            f -> {
                try (FloatBlock.Builder b = f.newFloatBlockBuilder(1)) {
                    return b.beginPositionEntry().appendFloat(0.5f).appendFloat(1.5f).appendFloat(2.5f).endPositionEntry().build();
                }
            }
        ),
        new TypeCase("flattened", DataType.FLATTENED, f -> f.newConstantBytesRefBlockWith(new BytesRef("{\"a\":\"b\"}"), 1))
    );

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(
            new SpatialPlugin(),
            new UnsignedLongMapperPlugin(),
            new VersionFieldPlugin(Settings.EMPTY),
            new AnalyticsPlugin(),
            new MapperExtrasPlugin()
        );
    }

    public void testEveryTypeIsMappedOnTheBatchPath() throws IOException {
        // Every type is mapped before the test asserts, so that a failure lists all the types that fall back, and not only the first.
        Map<String, String> fallbacks = new LinkedHashMap<>();
        for (TypeCase type : TYPES) {
            if (mapsOnTheBatchPath(type) == false) {
                fallbacks.put(type.field(), "the batch mapper answered null, so the write is indexed again through the row path");
            }
        }
        assertThat(fallbacks, equalTo(Map.of()));
    }

    private boolean mapsOnTheBatchPath(TypeCase type) throws IOException {
        MapperService mapperService = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            topMapping(b -> {
                b.field("dynamic", "strict");
                b.startObject("properties").field(type.field(), type.mapping()).endObject();
            })
        );
        IndexSettings indexSettings = mapperService.getIndexSettings();
        Page page = new Page(type.block().apply(BLOCK_FACTORY));
        try (EscfBatchBuilder builder = new EscfBatchBuilder(BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
            PageToEscfBatch.append(builder, page, List.of(type.field()), List.of(type.type()));
            try (EscfBatch batch = builder.buildPartition(0)) {
                ShardBatchMapper.BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(
                    batch,
                    mapperService.mappingLookup(),
                    indexSettings
                );
                if (resolution == null) {
                    return false;
                }
                BulkItemRequest[] items = new BulkItemRequest[] {
                    new BulkItemRequest(0, new IndexRequest("index").id("d0").source(BytesArray.EMPTY, XContentType.JSON)) };
                BulkShardBatch.attachBatchToItems(batch, items);
                EngineBatch mapped = ShardBatchMapper.mapColumnBatch(
                    items,
                    batch,
                    new ShardContext(mapperService, indexSettings),
                    0,
                    1,
                    resolution,
                    Engine.Operation.Origin.PRIMARY,
                    BytesRefRecycler.NON_RECYCLING_INSTANCE,
                    DocumentParsingProvider.EMPTY_INSTANCE
                );
                if (mapped == null) {
                    return false;
                }
                mapped.close();
                return true;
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
