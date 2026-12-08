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
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Aggregations and sorts over a columnar {@code keyword} field have to give what an ordinary {@code keyword} field gives for the
 * same documents. The columnar field keeps a document's values in array order, with repeats, and hands them over as slices of a
 * shared buffer, where an ordinary field hands them over sorted and without repeats.
 */
public class ColumnarKeywordAggregationTests extends ESSingleNodeTestCase {

    private static final String COLUMNAR = "columnar-index";
    private static final String PLAIN = "plain-index";

    /**
     * @param distinct whether a document holds each value once. A columnar field keeps a document's duplicates, as its synthetic
     *                 {@code _source} does, where an ordinary field stores each value once, so counting every value, or every
     *                 composite bucket, differs between them by design when a document repeats a value.
     */
    private void index(boolean distinct) {
        final Settings columnar = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR).build();
        createIndex(COLUMNAR, columnar, "@timestamp", "type=date", "n", "type=long", "kw", "type=keyword");
        createIndex(PLAIN, Settings.EMPTY, "@timestamp", "type=date", "n", "type=long", "kw", "type=keyword");
        BulkRequestBuilder columnarBulk = client().prepareBulk();
        BulkRequestBuilder plainBulk = client().prepareBulk();
        final int docs = randomIntBetween(500, 2000);
        for (int doc = 0; doc < docs; doc++) {
            final Collection<String> values = distinct ? new LinkedHashSet<>() : new ArrayList<>();
            // Array order, with a value repeated at a distance.
            if (doc == 0) {
                values.addAll(List.of("alpha", "zulu", "bravo"));
            } else {
                final int count = randomIntBetween(0, 4);
                for (int i = 0; i < count; i++) {
                    // A small pool, so a document repeats a value now and then. Some values are long and some are not UTF-8 friendly.
                    final int pick = randomIntBetween(0, 24);
                    values.add(pick == 0 ? "long-" + "x".repeat(150) + randomIntBetween(0, 3) : "kw-" + pick);
                }
            }
            final Map<String, Object> source = Map.of("@timestamp", "2024-01-01T00:00:00Z", "n", doc, "kw", values);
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
                .addSort(SortBuilders.fieldSort("kw").order(order).sortMode(mode))
                .addSort(SortBuilders.fieldSort("n")),
            response -> {
                for (SearchHit hit : response.getHits().getHits()) {
                    ids.add(hit.getId());
                }
            }
        );
        return ids;
    }

    public void testTermsMatchesAnOrdinaryKeywordField() {
        index(false);
        assertSameAggregation(AggregationBuilders.terms("t").field("kw").size(10_000));
        assertSameAggregation(
            AggregationBuilders.terms("t").field("kw").size(10_000).subAggregation(AggregationBuilders.cardinality("c").field("kw"))
        );
    }

    public void testRareTermsMatchesAnOrdinaryKeywordField() {
        index(false);
        assertSameAggregation(new RareTermsAggregationBuilder("r").field("kw").maxDocCount(99));
    }

    public void testCardinalityMatchesAnOrdinaryKeywordField() {
        index(false);
        assertSameAggregation(AggregationBuilders.cardinality("c").field("kw").precisionThreshold(10_000));
    }

    public void testValueCountMatchesAnOrdinaryKeywordField() {
        index(true);
        assertSameAggregation(AggregationBuilders.count("v").field("kw"));
    }

    public void testCompositeMatchesAnOrdinaryKeywordField() {
        index(true);
        assertSameAggregation(
            new CompositeAggregationBuilder("comp", List.of(new TermsValuesSourceBuilder("kw").field("kw"))).size(10_000)
        );
    }

    public void testSortMatchesAnOrdinaryKeywordField() {
        index(false);
        for (SortOrder order : SortOrder.values()) {
            for (SortMode mode : new SortMode[] { SortMode.MIN, SortMode.MAX }) {
                assertThat(sortedIds(COLUMNAR, order, mode), equalTo(sortedIds(PLAIN, order, mode)));
            }
        }
    }
}
