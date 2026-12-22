/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms.heappressure;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.test.rest.SearchHeapPressureTestCase;
import org.junit.Before;
import org.junit.ClassRule;
import org.roaringbitmap.RoaringBitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Base64;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A {@code bool} of many {@code bitmap_terms} clauses must not be able to take a node down.
 *
 * <p>On a field indexed with points, in a segment that is not sorted on it, {@code bitmap_terms} collects the matching documents of a
 * segment into a {@code DocIdSetBuilder}, which is a bit set of {@code maxDoc} bits once a clause matches more than 1/128 of the segment.
 * The scorers of all the clauses of a {@code bool} are created together, so a request holds the bit sets of all of them, about 62kb each
 * for {@link #DOCS} documents and more than the heap for {@link #MANY_CLAUSES} clauses, which the request circuit breaker must account
 * for under {@code bitmap_terms}.
 */
public class BitmapTermsHeapPressureIT extends SearchHeapPressureTestCase {

    private static final String INDEX = "bitmap-terms-heap-pressure";
    private static final int DOCS = 500_000;
    // Under the clause limit of 4096 that a 256mb node with 4 search threads has.
    private static final int MANY_CLAUSES = 4000;
    private static final int FEW_CLAUSES = 50;

    private static final String LOOKUP_INDEX = "bitmap-terms-heap-pressure-lookup";
    private static final int LOOKUP_BITMAP_VALUES = 1_000_000;
    // About 3 MB each, so more than the heap in all.
    private static final int DISTINCT_LOOKUPS = 120;

    @ClassRule
    public static ElasticsearchCluster cluster = heapConstrainedNode("256m").module("bitmap")
        .setting("thread_pool.search.size", "4")
        .setting("indices.queries.cache.size", "0%")
        .build();

    @Override
    protected ElasticsearchCluster cluster() {
        return cluster;
    }

    /** {@link #DOCS} documents in one segment, half with {@code v} 0 and half with 1. */
    @Before
    public void indexDocuments() throws IOException {
        indexDocuments(INDEX, 1, """
            {"v": {"type": "integer"}}""", DOCS, i -> Strings.format("""
            {"v":%d}""", i % 2));
    }

    /** Each clause matches half the documents. */
    public void testBitmapTermsClauses() throws IOException {
        assertTripsOnlyWhenLarge(BitmapTermsHeapPressureIT::bitmapTermsSearch, FEW_CLAUSES, MANY_CLAUSES, "bitmap_terms");
    }

    /**
     * The coordinating node fetches each distinct {@code bitmap_terms} lookup of a search, so a request of a few hundred bytes can
     * refer to more bitmaps than its heap holds. It must stop fetching once their bitmaps exceed {@code http.max_content_length},
     * reject the search, and stay up. A single lookup of the same multi-MB bitmap must still match.
     */
    public void testManyDistinctLookups() throws IOException {
        Request create = new Request("PUT", "/" + LOOKUP_INDEX);
        create.setJsonEntity("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0},
              "mappings": {"dynamic": "strict", "properties": {"members": {"type": "binary"}}}
            }
            """);
        client().performRequest(create);
        // the same bitmap under many ids, which the coordinating node fetches separately
        String bitmap = largeBitmap();
        for (int i = 0; i < DISTINCT_LOOKUPS; i++) {
            Request index = new Request("PUT", "/" + LOOKUP_INDEX + "/_doc/" + i);
            index.setJsonEntity(Strings.format("""
                {"members": "%s"}""", bitmap));
            client().performRequest(index);
        }
        client().performRequest(new Request("POST", "/" + LOOKUP_INDEX + "/_refresh"));

        // the bitmap holds 0, which half the documents have
        Response one = client().performRequest(distinctLookupsSearch(1));
        assertThat(ObjectPath.createFromResponse(one).evaluate("hits.total.value"), equalTo(DOCS / 2));

        logger.info("Searching with {} distinct lookups of a [{}] char bitmap", DISTINCT_LOOKUPS, bitmap.length());
        Request search = distinctLookupsSearch(DISTINCT_LOOKUPS);
        ResponseException e = expectThrows(ResponseException.class, () -> client().performRequest(search));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString("the limit set by [http.max_content_length]"));
        assertNodeAlive();
    }

    /** A {@code bool} of {@code count} clauses, each with its own lookup. */
    private static Request distinctLookupsSearch(int count) {
        StringBuilder clauses = new StringBuilder();
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                clauses.append(',');
            }
            clauses.append(Strings.format("""
                {"bitmap_terms": {"field": "v", "lookup": {"index": "%s", "id": "%d", "path": "members"}}}""", LOOKUP_INDEX, i));
        }
        return search(INDEX, Strings.format("""
            {"size": 0, "track_total_hits": true, "query": {"bool": {"should": [%s]}}}
            """, clauses));
    }

    /** 0, and {@link #LOOKUP_BITMAP_VALUES} values above 1 spread over the integer range: about 3 MB of base64. */
    private static String largeBitmap() {
        RoaringBitmap bitmap = RoaringBitmap.bitmapOf(0);
        for (int i = 0; i < LOOKUP_BITMAP_VALUES; i++) {
            bitmap.add(randomIntBetween(2, Integer.MAX_VALUE));
        }
        return encode(bitmap);
    }

    /** A {@code bool} of {@code count} clauses, each with a different bitmap so that they are not merged. */
    private static Request bitmapTermsSearch(int count) {
        StringBuilder clauses = new StringBuilder();
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                clauses.append(',');
            }
            clauses.append(Strings.format("""
                {"bitmap_terms": {"field": "v", "value": "%s"}}""", bitmap(0, 1000 + i)));
        }
        return search(INDEX, Strings.format("""
            {"size": 0, "track_total_hits": true, "query": {"bool": {"should": [%s]}}}
            """, clauses));
    }

    private static String bitmap(int... values) {
        return encode(RoaringBitmap.bitmapOf(values));
    }

    private static String encode(RoaringBitmap bitmap) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            bitmap.serialize(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }
}
