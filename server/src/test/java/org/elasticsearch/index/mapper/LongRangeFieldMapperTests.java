/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;

public class LongRangeFieldMapperTests extends RangeFieldMapperTests {

    @Override
    protected XContentBuilder rangeSource(XContentBuilder in) throws IOException {
        return rangeSource(in, "1", "3");
    }

    @Override
    protected String storedValue() {
        return "1 : 3";
    }

    @Override
    protected Object rangeValue() {
        return 2;
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", "long_range");
    }

    @Override
    protected TestRange<Long> randomRangeForSyntheticSourceTest() {
        var includeFrom = randomBoolean();
        Long from = randomLongBetween(Long.MIN_VALUE, Long.MAX_VALUE - 1);
        var includeTo = randomBoolean();
        Long to = randomLongBetween(from + 1, Long.MAX_VALUE);

        if (rarely()) {
            from = null;
        }
        if (rarely()) {
            to = null;
        }

        return new TestRange<>(rangeType(), from, to, includeFrom, includeTo);
    }

    @Override
    protected Tuple<Object, Object> randomInclusiveBounds() {
        long from = randomLongBetween(Long.MIN_VALUE + 1, Long.MAX_VALUE - 1);
        long to = randomLongBetween(from, Long.MAX_VALUE - 1);
        return Tuple.tuple(from, to);
    }

    public void testFetchManyFromDocValues() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        List<Object> ranges = List.of(Map.of("gte", 10, "lte", 20), Map.of("gt", 1, "lt", 5), Map.of("gte", 10, "lte", 20));
        assertThat(
            docValueFields(mapperService, ranges, null),
            containsInAnyOrder(Map.of("gte", 10L, "lte", 20L), Map.of("gte", 2L, "lte", 4L))
        );
    }

    /**
     * In a strict columnar index the ranges come back in source order, duplicates included. An exclusive bound comes back inclusive,
     * as it is stored.
     */
    public void testColumnarKeepsArrayOrder() throws IOException {
        MapperService mapperService = columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, fieldMapping(this::minimalMapping));
        assertThat(
            syntheticSource(mapperService.documentMapper(), b -> b.array("field", COLUMNAR_RANGES)),
            equalTo("{\"field\":[{\"gte\":10,\"lte\":20},{\"gte\":2,\"lte\":4},{\"gte\":10,\"lte\":20}]}")
        );
        assertThat(
            docValueFields(mapperService, List.of(COLUMNAR_RANGES), null),
            contains(Map.of("gte", 10L, "lte", 20L), Map.of("gte", 2L, "lte", 4L), Map.of("gte", 10L, "lte", 20L))
        );
    }

    /** A range field inside a nested object keeps its order too, although nested mapper contexts don't carry the index mode. */
    public void testColumnarKeepsArrayOrderInNested() throws IOException {
        MapperService mapperService = columnarMapperService(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER, mapping(b -> {
            b.startObject("nested").field("type", "nested").startObject("properties").startObject("field");
            minimalMapping(b);
            b.endObject().endObject().endObject();
        }));
        assertThat(
            syntheticSource(
                mapperService.documentMapper(),
                b -> b.startArray("nested").startObject().array("field", COLUMNAR_RANGES).endObject().endArray()
            ),
            equalTo("{\"nested\":{\"field\":[{\"gte\":10,\"lte\":20},{\"gte\":2,\"lte\":4},{\"gte\":10,\"lte\":20}]}}")
        );
    }

    /** An index created before {@link IndexVersions#COLUMNAR_RANGE_ARRAY_ORDER} keeps returning the ranges sorted and deduplicated. */
    public void testColumnarBeforeArrayOrderSortsValues() throws IOException {
        MapperService mapperService = columnarMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER),
            fieldMapping(this::minimalMapping)
        );
        assertThat(
            syntheticSource(mapperService.documentMapper(), b -> b.array("field", COLUMNAR_RANGES)),
            equalTo("{\"field\":[{\"gte\":2,\"lte\":4},{\"gte\":10,\"lte\":20}]}")
        );
    }

    private static final Object[] COLUMNAR_RANGES = new Object[] {
        Map.of("gte", 10, "lte", 20),
        Map.of("gt", 1, "lt", 5),
        Map.of("gte", 10, "lte", 20) };

    private MapperService columnarMapperService(IndexVersion version, XContentBuilder mapping) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(version, settings, mapping);
    }

    @Override
    protected RangeType rangeType() {
        return RangeType.LONG;
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }
}
