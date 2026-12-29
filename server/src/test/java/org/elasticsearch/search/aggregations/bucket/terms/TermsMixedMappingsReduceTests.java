/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.search.aggregations.bucket.terms;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.RoutingPathFields;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.BucketOrder;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalAggregationTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.startsWith;

/**
 * Reduces {@code terms} results coming from indices that map the same field differently. Every pair of mappings is reduced in both
 * orders, because the first result leads the reduction: a pair must either be rejected in both orders, or return the same keys and
 * doc counts in both. {@code key_as_string} is not compared, as it follows the format of the leading result.
 * <p>
 * Pairs listed in {@link #knownFailure} don't meet this today and are skipped. Remove them from that list as they are fixed.
 * <p>
 * Mappings provided by plugins, such as {@code version} or {@code icu_collation_keyword}, aren't visible here.
 */
public class TermsMixedMappingsReduceTests extends ESTestCase {

    private static final BucketOrder ORDER = BucketOrder.count(false);

    private enum Mapping {
        KEYWORD(DocValueFormat.RAW, new BytesRef("foo")),
        IP(DocValueFormat.IP, DocValueFormat.IP.parseBytesRef("2001:db8::7")),
        BINARY(DocValueFormat.BINARY, new BytesRef(new byte[] { -1, 0, -128 })),
        TSID(DocValueFormat.TIME_SERIES_ID, dimensions().buildHash().toBytesRef()),
        // The tsid of older indices, which is rendered as a map of dimensions instead of a hash
        LEGACY_TSID(DocValueFormat.TIME_SERIES_ID, legacyTsid()),
        ROUTING_HASH(
            TimeSeriesRoutingHashFieldMapper.TS_ROUTING_HASH_DOC_VALUE_FORMAT,
            TimeSeriesRoutingHashFieldMapper.TS_ROUTING_HASH_DOC_VALUE_FORMAT.parseBytesRef(TimeSeriesRoutingHashFieldMapper.encode(42))
        ),
        LONG(DocValueFormat.RAW, -7L),
        FORMATTED_LONG(new DocValueFormat.Decimal("000.00"), -7L),
        UNSIGNED_LONG(DocValueFormat.UNSIGNED_LONG_SHIFTED, DocValueFormat.UNSIGNED_LONG_SHIFTED.parseLong("11", false, () -> 0)),
        BOOLEAN(DocValueFormat.BOOLEAN, 1L),
        DATE(date("strict_date_optional_time"), 1704067200000L),
        DATE_EPOCH_MILLIS(date("epoch_millis"), 1704067200000L),
        DOUBLE(DocValueFormat.RAW, 2.5),
        FORMATTED_DOUBLE(new DocValueFormat.Decimal("000.00"), 2.5),
        UNMAPPED(null, null);

        private final DocValueFormat format;
        private final Object key;

        Mapping(DocValueFormat format, Object key) {
            this.format = format;
            this.key = key;
        }

        boolean hasBytesKeys() {
            return key instanceof BytesRef;
        }

        /** The result a shard with this mapping returns, holding a single bucket unless {@code docCount} is zero. */
        InternalAggregation shardResult(int docCount) {
            if (this == UNMAPPED) {
                return new UnmappedTerms("t", ORDER, 10, 1, Map.of());
            }
            BucketOrder reduceOrder = docCount == 0 ? ORDER : BucketOrder.key(true);
            if (key instanceof BytesRef bytes) {
                var bucket = new StringTerms.Bucket(bytes, docCount, InternalAggregations.EMPTY, false, -1, format);
                var buckets = docCount == 0 ? List.<StringTerms.Bucket>of() : List.of(bucket);
                return new StringTerms("t", reduceOrder, ORDER, 10, 1, Map.of(), format, 25, false, 0, buckets, 0L);
            }
            if (key instanceof Long value) {
                var bucket = new LongTerms.Bucket(value, docCount, InternalAggregations.EMPTY, false, -1, format);
                var buckets = docCount == 0 ? List.<LongTerms.Bucket>of() : List.of(bucket);
                return new LongTerms("t", reduceOrder, ORDER, 10, 1, Map.of(), format, 25, false, 0, buckets, 0L);
            }
            var bucket = new DoubleTerms.Bucket((Double) key, docCount, InternalAggregations.EMPTY, false, -1, format);
            var buckets = docCount == 0 ? List.<DoubleTerms.Bucket>of() : List.of(bucket);
            return new DoubleTerms("t", reduceOrder, ORDER, 10, 1, Map.of(), format, 25, false, 0, buckets, 0L);
        }

        private static RoutingPathFields dimensions() {
            var dimensions = new RoutingPathFields(null);
            dimensions.addString("host", new BytesRef("node"));
            return dimensions;
        }

        private static BytesRef legacyTsid() {
            try {
                return TimeSeriesIdFieldMapper.buildLegacyTsid(dimensions()).toBytesRef();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private static DocValueFormat date(String pattern) {
            return new DocValueFormat.DateTime(DateFormatter.forPattern(pattern), ZoneOffset.UTC, DateFieldMapper.Resolution.MILLISECONDS);
        }
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<Object[]> pairs = new ArrayList<>();
        for (Mapping first : Mapping.values()) {
            for (Mapping second : Mapping.values()) {
                if (first.ordinal() <= second.ordinal()) {
                    pairs.add(new Object[] { first, second });
                }
            }
        }
        return pairs;
    }

    private final Mapping first;
    private final Mapping second;

    private final NamedWriteableRegistry registry = new NamedWriteableRegistry(
        new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()
    );
    private final AggregationReduceContext.Builder contexts = InternalAggregationTestCase.mockReduceContext(
        new TermsAggregationBuilder("t").field("f").size(10).order(ORDER)
    );

    public TermsMixedMappingsReduceTests(@Name("first") Mapping first, @Name("second") Mapping second) {
        this.first = first;
        this.second = second;
    }

    public void testBothOrders() throws IOException {
        String knownFailure = knownFailure(first, second);
        assumeTrue("fails today: " + knownFailure, knownFailure == null);

        // A zero doc count stands for a mapped field without values
        for (int firstDocs : new int[] { 2, 0 }) {
            for (int secondDocs : new int[] { 3, 0 }) {
                InternalAggregation a = first.shardResult(firstDocs);
                InternalAggregation b = second.shardResult(secondDocs);
                if (mustReject(first, second)) {
                    assertRejected(a, b);
                    assertRejected(b, a);
                } else {
                    Map<Object, Long> expected = bucketsByKey(reduceFinal(a));
                    bucketsByKey(reduceFinal(b)).forEach((key, count) -> expected.merge(key, count, Long::sum));
                    assertMerged(expected, a, b);
                    assertMerged(expected, b, a);
                }
            }
        }
    }

    /** Pairs whose keys can't be merged. */
    private static boolean mustReject(Mapping a, Mapping b) {
        if (a == Mapping.UNMAPPED || b == Mapping.UNMAPPED) {
            return false;
        }
        // Numbers and bytes
        if (a.hasBytesKeys() != b.hasBytesKeys()) {
            return true;
        }
        // unsigned_long keys are stored shifted, so they aren't dates
        return isPair(a, b, Mapping.UNSIGNED_LONG, Mapping.DATE) || isPair(a, b, Mapping.UNSIGNED_LONG, Mapping.DATE_EPOCH_MILLIS);
    }

    /**
     * Pairs that are knowingly broken today. They may be fixed later, depending on how much they affect users.
     *
     * @return why the pair fails, or {@code null} if it behaves
     */
    private static String knownFailure(Mapping a, Mapping b) {
        // The leading format renders the bytes of the other mapping, so keys are wrong or the response can't be serialized.
        // See https://github.com/elastic/elasticsearch/issues/129989
        // TSID and ROUTING_HASH aren't listed because both render a hash as base64, so they're correct in practice
        if (a.hasBytesKeys() && b.hasBytesKeys() && a.format != b.format && isPair(a, b, Mapping.TSID, Mapping.ROUTING_HASH) == false) {
            return "bytes with different encodings";
        }
        // These are merged without converting the shifted unsigned_long keys, so keys are wrong
        if (isPair(a, b, Mapping.UNSIGNED_LONG, Mapping.BOOLEAN) || isPair(a, b, Mapping.UNSIGNED_LONG, Mapping.FORMATTED_LONG)) {
            return "unsigned_long with a long that has its own format";
        }
        return null;
    }

    private static boolean isPair(Mapping a, Mapping b, Mapping x, Mapping y) {
        return (a == x && b == y) || (a == y && b == x);
    }

    /** The ways two shard results can meet: directly, or after one or both went through a partial reduction. */
    private List<CheckedSupplier<InternalAggregation, IOException>> reductions(InternalAggregation a, InternalAggregation b) {
        return Arrays.asList(
            () -> reduceFinal(a, b),
            () -> reduceFinal(reducePartial(a, b)),
            () -> reduceFinal(reducePartial(a), b),
            () -> reduceFinal(a, reducePartial(b))
        );
    }

    private void assertRejected(InternalAggregation a, InternalAggregation b) {
        for (var reduction : reductions(a, b)) {
            var e = expectThrows(IllegalArgumentException.class, reduction::get);
            assertThat(e.getMessage(), startsWith("Merging/Reducing the aggregations failed"));
        }
    }

    private void assertMerged(Map<Object, Long> expected, InternalAggregation a, InternalAggregation b) throws IOException {
        for (var reduction : reductions(a, b)) {
            assertEquals(expected, bucketsByKey(reduction.get()));
        }
    }

    private InternalAggregation reduceFinal(InternalAggregation... results) throws IOException {
        return reduce(contexts.forFinalReduction(null), results);
    }

    private InternalAggregation reducePartial(InternalAggregation... results) throws IOException {
        // A partial result is sent over the wire before the final reduction
        return copyNamedWriteable(reduce(contexts.forPartialReduction(null), results), registry, InternalAggregation.class);
    }

    private InternalAggregation reduce(AggregationReduceContext context, InternalAggregation... results) throws IOException {
        List<InternalAggregation> copies = new ArrayList<>();
        for (InternalAggregation result : results) {
            // Reducing can modify the buckets, and each result is reduced several times
            copies.add(copyNamedWriteable(result, registry, InternalAggregation.class));
        }
        return InternalAggregationTestCase.reduce(copies, context);
    }

    /** Renders the result as in a search response, and returns the doc count of each key. Numbers are compared by value. */
    private static Map<Object, Long> bucketsByKey(InternalAggregation result) throws IOException {
        String json;
        try (var builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            result.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            json = Strings.toString(builder);
        }
        Map<?, ?> terms = (Map<?, ?>) XContentHelper.convertToMap(XContentType.JSON.xContent(), json, false).get("t");
        Map<Object, Long> buckets = new HashMap<>();
        for (Object bucket : (List<?>) terms.get("buckets")) {
            Object key = ((Map<?, ?>) bucket).get("key");
            if (key instanceof Number number) {
                key = new BigDecimal(number.toString()).stripTrailingZeros();
            }
            buckets.merge(key, ((Number) ((Map<?, ?>) bucket).get("doc_count")).longValue(), Long::sum);
        }
        return buckets;
    }
}
