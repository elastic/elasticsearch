/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.bucket;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.elasticsearch.search.aggregations.bucket.prefix.InternalIpPrefix;
import org.elasticsearch.search.aggregations.bucket.prefix.IpPrefixAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.terms.RareTermsAggregationBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortMode;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Aggregations and sorts over a columnar {@code ip} field have to give what an ordinary {@code ip} field gives for the same
 * documents. The columnar field keeps a document's values in array order, with repeats, and hands them over as slices of a shared
 * buffer, where an ordinary field hands them over sorted and copied.
 */
public class ColumnarIpAggregationTests extends ESSingleNodeTestCase {

    private static final String COLUMNAR = "columnar-index";
    private static final String PLAIN = "plain-index";

    /** For each /24, how many documents hold an address in it. Only filled by {@link #index} when {@code ipv6} is off. */
    private final Map<String, Long> expectedSubnets = new TreeMap<>();

    /**
     * @param distinct whether a document holds each address once. A columnar field keeps a document's duplicates, as its
     *                 synthetic {@code _source} does, where an ordinary field stores each address once, so counting every value, or every
     *                 composite bucket, differs between them by design when a document repeats an address.
     */
    private void index(boolean indexed, boolean ipv6, boolean distinct) {
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR).build();
        final String mapping = "type=ip,index=" + indexed;
        createIndex(COLUMNAR, columnar, "@timestamp", "type=date", "n", "type=long", "ip", mapping);
        createIndex(PLAIN, Settings.EMPTY, "@timestamp", "type=date", "n", "type=long", "ip", mapping);
        BulkRequestBuilder columnarBulk = client().prepareBulk();
        BulkRequestBuilder plainBulk = client().prepareBulk();
        final int docs = randomIntBetween(500, 2000);
        for (int doc = 0; doc < docs; doc++) {
            final Collection<String> values = distinct ? new LinkedHashSet<>() : new ArrayList<>();
            if (doc == 0) {
                // Array order: the same /24 twice, with another between.
                values.addAll(List.of("10.0.0.1", "192.168.1.1", "10.0.0.2"));
            } else {
                final int count = randomIntBetween(0, 4);
                for (int i = 0; i < count; i++) {
                    if (ipv6 && randomInt(5) == 0) {
                        values.add("2001:db8::" + Integer.toHexString(randomIntBetween(1, 20)));
                    } else {
                        // A small pool, so a document repeats a value now and then.
                        values.add("10.0." + randomIntBetween(0, 5) + "." + randomIntBetween(1, 12));
                    }
                }
            }
            final Set<String> subnets = new HashSet<>();
            for (String value : values) {
                if (value.contains(":") == false) {
                    final String[] octets = value.split("\\.");
                    subnets.add(octets[0] + "." + octets[1] + "." + octets[2] + ".0");
                }
            }
            subnets.forEach(subnet -> expectedSubnets.merge(subnet, 1L, Long::sum));
            final Map<String, Object> source = Map.of("@timestamp", "2024-01-01T00:00:00Z", "n", doc, "ip", values);
            columnarBulk.add(prepareIndex(COLUMNAR).setId(Integer.toString(doc)).setSource(source));
            plainBulk.add(prepareIndex(PLAIN).setId(Integer.toString(doc)).setSource(source));
            if (doc % 300 == 299) {
                assertFalse(columnarBulk.get().hasFailures());
                assertFalse(plainBulk.get().hasFailures());
                indicesAdmin().prepareRefresh(COLUMNAR, PLAIN).get();
                columnarBulk = client().prepareBulk();
                plainBulk = client().prepareBulk();
            }
        }
        if (columnarBulk.numberOfActions() > 0) {
            assertFalse(columnarBulk.get().hasFailures());
            assertFalse(plainBulk.get().hasFailures());
        }
        indicesAdmin().prepareRefresh(COLUMNAR, PLAIN).get();
    }

    private static IpPrefixAggregationBuilder ipPrefix() {
        return new IpPrefixAggregationBuilder("p").field("ip").prefixLength(24).isIpv6(false).minDocCount(1);
    }

    private Map<String, Long> subnetBuckets(String index) {
        final Map<String, Long> buckets = new TreeMap<>();
        assertResponse(client().prepareSearch(index).setSize(0).addAggregation(ipPrefix()), response -> {
            InternalIpPrefix prefix = response.getAggregations().get("p");
            prefix.getBuckets().forEach(b -> buckets.put(b.getKeyAsString(), b.getDocCount()));
        });
        return buckets;
    }

    private String render(String index, AggregationBuilder aggregation) {
        final String[] rendered = new String[1];
        assertResponse(client().prepareSearch(index).setSize(0).addAggregation(aggregation), response -> {
            try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
                builder.startObject();
                response.getAggregations().get(aggregation.getName()).toXContent(builder, ToXContent.EMPTY_PARAMS);
                builder.endObject();
                rendered[0] = Strings.toString(builder);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
        return rendered[0];
    }

    private void assertSameAggregation(AggregationBuilder aggregation) {
        final String expected = render(PLAIN, aggregation);
        assertThat("the aggregation found something", expected.length(), greaterThan(10));
        assertThat(render(COLUMNAR, aggregation), equalTo(expected));
    }

    private List<String> sortedIds(String index, SortOrder order, SortMode mode) {
        final List<String> ids = new ArrayList<>();
        assertResponse(
            client().prepareSearch(index)
                .setSize(2000)
                .addSort(SortBuilders.fieldSort("ip").order(order).sortMode(mode))
                .addSort(SortBuilders.fieldSort("n")),
            response -> {
                for (SearchHit hit : response.getHits().getHits()) {
                    ids.add(hit.getId());
                }
            }
        );
        return ids;
    }

    public void testIpPrefixMatchesAnOrdinaryIpField() {
        index(false, false, false);
        assertThat(subnetBuckets(PLAIN), equalTo(expectedSubnets));
        assertThat(subnetBuckets(COLUMNAR), equalTo(expectedSubnets));
    }

    public void testIpPrefixMatchesAnOrdinaryIndexedIpField() {
        index(true, false, false);
        assertThat(subnetBuckets(PLAIN), equalTo(expectedSubnets));
        assertThat(subnetBuckets(COLUMNAR), equalTo(expectedSubnets));
    }

    public void testUnsortedValuesOfOneDocumentCountOnce() {
        // One document, one subnet twice, not adjacent.
        createIndex(
            COLUMNAR,
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR).build(),
            "@timestamp",
            "type=date",
            "ip",
            "type=ip"
        );
        prepareIndex(COLUMNAR).setId("1")
            .setSource(Map.of("@timestamp", "2024-01-01T00:00:00Z", "ip", Arrays.asList("10.0.0.1", "192.168.1.1", "10.0.0.2")))
            .get();
        indicesAdmin().prepareRefresh(COLUMNAR).get();
        assertThat(subnetBuckets(COLUMNAR), equalTo(Map.of("10.0.0.0", 1L, "192.168.1.0", 1L)));
    }

    public void testTermsMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, false);
        assertSameAggregation(AggregationBuilders.terms("t").field("ip").size(10_000));
        assertSameAggregation(
            AggregationBuilders.terms("t").field("ip").size(10_000).subAggregation(AggregationBuilders.cardinality("c").field("ip"))
        );
    }

    public void testRareTermsMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, false);
        assertSameAggregation(new RareTermsAggregationBuilder("r").field("ip").maxDocCount(99));
    }

    public void testCardinalityMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, false);
        assertSameAggregation(AggregationBuilders.cardinality("c").field("ip").precisionThreshold(10_000));
    }

    public void testValueCountMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, true);
        assertSameAggregation(AggregationBuilders.count("v").field("ip"));
    }

    public void testIpRangeMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, false);
        assertSameAggregation(
            AggregationBuilders.ipRange("r")
                .field("ip")
                .addRange("10.0.0.1", "10.0.2.0")
                .addUnboundedFrom("10.0.3.0")
                .addMaskRange("10.0.4.0/24")
                .addMaskRange("2001:db8::/64")
        );
    }

    public void testCompositeMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, true);
        assertSameAggregation(
            new CompositeAggregationBuilder("comp", List.of(new TermsValuesSourceBuilder("ip").field("ip"))).size(10_000)
        );
    }

    public void testSortMatchesAnOrdinaryIpField() {
        index(randomBoolean(), true, false);
        for (SortOrder order : SortOrder.values()) {
            for (SortMode mode : new SortMode[] { SortMode.MIN, SortMode.MAX }) {
                assertThat(sortedIds(COLUMNAR, order, mode), equalTo(sortedIds(PLAIN, order, mode)));
            }
        }
    }
}
