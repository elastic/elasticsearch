/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetRequestBuilder;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchHit;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.elasticsearch.action.DocWriteResponse.Result.CREATED;
import static org.elasticsearch.action.DocWriteResponse.Result.UPDATED;
import static org.elasticsearch.test.ESIntegTestCase.client;
import static org.elasticsearch.test.ESTestCase.assertBusy;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomInt;
import static org.elasticsearch.test.ESTestCase.randomNonNegativeLong;
import static org.elasticsearch.test.ESTestCase.safeSleep;
import static org.elasticsearch.test.ESTestCase.startInParallel;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.oneOf;

/// Indexes documents into one index, remembers which writes were acknowledged, and checks that every acknowledged write is still
/// readable, to verify that a cluster does not lose acknowledged writes while it is disrupted.
///
/// A write counts as acknowledged only if it returned a successful response. A write that failed with an [ElasticsearchException],
/// including a timeout, may or may not have happened, so the tracker asserts nothing about it; any other exception fails the test, as
/// it is more likely a bug in the test than an outcome of the disruption. Every write uses a new document id, so a document can only
/// be missing or have the value of its single write.
///
/// Requests go through the nodes that a caller passes to each method, so the caller decides which nodes coordinate them, for instance
/// only the nodes that are still in the cluster after a node was replaced.
public final class AckedWriteTracker {

    private static final Logger logger = LogManager.getLogger(AckedWriteTracker.class);

    /// The timeout for writes while the cluster is disrupted, short so that a write that cannot complete does not hold up its indexer.
    private static final TimeValue DISRUPTED_WRITE_TIMEOUT = TimeValue.timeValueSeconds(1);

    /// The most documents to fetch with one search, well below the default `index.max_result_window`.
    private static final int SEARCH_BATCH_SIZE = 1000;

    /// The value an acknowledged document must have, and the node its write went through, for failure messages.
    public record AckedDoc(String field, long value, String node) {}

    private final String index;
    private final boolean createOnly;
    private final List<String> fieldNames = IntStream.rangeClosed(0, randomInt(10)).mapToObj(n -> "f" + n).toList();
    private final AtomicInteger idGenerator = new AtomicInteger();
    private final Map<String, AckedDoc> ackedDocs = new ConcurrentHashMap<>();
    private final Map<String, Integer> failuresByType = new ConcurrentHashMap<>();

    /// @param index      the index to write to, which must exist. The tracker's ids are only new while nothing else writes to the
    ///                   index, so use one tracker per index and no other writers.
    /// @param createOnly whether to send writes as create operations, which fail rather than overwrite an existing document
    public AckedWriteTracker(String index, boolean createOnly) {
        this.index = index;
        this.createOnly = createOnly;
    }

    /// Indexes documents through each of the nodes in parallel and asserts that every write is acknowledged. Use it while the
    /// cluster is healthy: before a disruption, and after healing one to check that the cluster accepts writes again.
    public void indexDocs(List<String> viaNodes, int docsPerNode) {
        logger.info("--> indexing [{}] docs through each of {}", docsPerNode, viaNodes);
        startInParallel(viaNodes.size(), i -> {
            for (int n = 0; n < docsPerNode; n++) {
                final AckedDoc doc = randomDoc(viaNodes.get(i));
                final String id = nextId();
                final DocWriteResponse response;
                try {
                    response = prepareIndex(id, doc).get();
                } catch (ElasticsearchException e) {
                    // A shard can still move after the cluster healed. If the coordinating node retries a create on the new primary
                    // after the first attempt succeeded on the old one, the retry finds the document that the first attempt created.
                    // Only that attempt can have created it, since every write uses a new id.
                    if (createOnly == false || ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException == false) {
                        throw e;
                    }
                    logger.debug(() -> Strings.format("--> retried create of doc [%s] found its first attempt", id), e);
                    ackedDocs.put(id, doc);
                    continue;
                }
                onAcked(id, doc, response);
            }
        });
    }

    /// Indexes documents through each of the nodes in parallel until the duration has passed. Use it while the cluster is disrupted:
    /// each write may fail or time out, and each indexer pauses briefly between writes to bound the number of documents.
    public void indexFor(List<String> viaNodes, TimeValue duration) {
        logger.info("--> indexing for [{}] through each of {}", duration, viaNodes);
        final long deadlineNanos = System.nanoTime() + duration.nanos();
        startInParallel(viaNodes.size(), i -> {
            while (System.nanoTime() < deadlineNanos) {
                indexDocToleratingFailure(viaNodes.get(i));
                safeSleep(randomInt(50));
            }
        });
    }

    private void indexDocToleratingFailure(String node) {
        final AckedDoc doc = randomDoc(node);
        final String id = nextId();
        final DocWriteResponse response;
        try {
            response = prepareIndex(id, doc).setTimeout(DISRUPTED_WRITE_TIMEOUT).get(DISRUPTED_WRITE_TIMEOUT);
        } catch (ElasticsearchException e) {
            // The write may or may not have happened, so assert nothing about it.
            failuresByType.merge(ExceptionsHelper.unwrapCause(e).getClass().getSimpleName(), 1, Integer::sum);
            logger.debug(() -> Strings.format("--> write of doc [%s] through [%s] failed", id, node), e);
            return;
        }
        onAcked(id, doc, response);
    }

    private AckedDoc randomDoc(String node) {
        return new AckedDoc(randomFrom(fieldNames), randomNonNegativeLong(), node);
    }

    private String nextId() {
        return Integer.toString(idGenerator.incrementAndGet());
    }

    private IndexRequestBuilder prepareIndex(String id, AckedDoc doc) {
        return client(doc.node()).prepareIndex(index).setId(id).setCreate(createOnly).setSource(Map.of(doc.field(), doc.value()));
    }

    private void onAcked(String id, AckedDoc doc, DocWriteResponse response) {
        // A write with a new id can only be an update if the coordinating node retried it after its first attempt had succeeded, and a
        // create operation would fail instead.
        assertThat(response.getResult(), createOnly ? is(CREATED) : is(oneOf(CREATED, UPDATED)));
        ackedDocs.put(id, doc);
        logger.trace("--> acked doc [{}] through [{}]", id, doc.node());
    }

    /// The number of acknowledged writes so far.
    public int ackedDocCount() {
        return ackedDocs.size();
    }

    /// The number of failed writes so far, by the type of their cause, to show which failure paths a test exercised.
    public Map<String, Integer> failuresByType() {
        return Map.copyOf(failuresByType);
    }

    /// Asserts that every acknowledged document is readable with its acknowledged value through each of the nodes, both with a
    /// real-time multi-get and with a search after a refresh. Call it once the cluster has healed and the index is green.
    ///
    /// A real-time get is routed to a search shard, which reads the document from the indexing shard's translog if it is there, and
    /// otherwise reads it locally once it has the commit that contains it, so it checks the write path. The search checks what the
    /// search shards read from the object store: it runs on each node with the `_local` preference, so that every search shard copy
    /// is read through the node that holds it. If a copy fails the search, the search falls back to another copy without reporting a
    /// failure, so the failed copy goes unchecked; a copy that is missing documents does not fail the search, so it is still caught.
    public void assertAckedDocsReadable(List<String> viaNodes) throws Exception {
        if (ackedDocs.isEmpty()) {
            return;
        }
        final Map<String, AckedDoc> expected = Map.copyOf(ackedDocs);
        logger.info("--> checking [{}] acked docs with real-time gets through {}", expected.size(), viaNodes);
        for (String node : viaNodes) {
            for (MultiGetItemResponse item : multiGetWithoutFailures(node, expected.keySet())) {
                final AckedDoc doc = expected.get(item.getId());
                assertThat(describe(item.getId(), doc, node) + " not found by real-time get", item.getResponse().isExists(), is(true));
                assertValue(item.getId(), doc, node, item.getResponse().getSourceAsMap());
            }
        }

        logger.info("--> checking [{}] acked docs with searches through {}", expected.size(), viaNodes);
        assertNoFailures(client().admin().indices().prepareRefresh(index).get());
        final List<String> ids = new ArrayList<>(expected.keySet());
        for (String node : viaNodes) {
            for (int from = 0; from < ids.size(); from += SEARCH_BATCH_SIZE) {
                final List<String> batch = ids.subList(from, Math.min(from + SEARCH_BATCH_SIZE, ids.size()));
                assertResponse(
                    client(node).prepareSearch(index)
                        .setPreference("_local")
                        .setQuery(QueryBuilders.idsQuery().addIds(batch.toArray(String[]::new)))
                        .setSize(batch.size())
                        .setTrackTotalHits(true),
                    response -> {
                        assertNoFailures(response);
                        assertHitCount(response, batch.size());
                        final Set<String> found = new HashSet<>();
                        for (SearchHit hit : response.getHits().getHits()) {
                            found.add(hit.getId());
                            assertValue(hit.getId(), expected.get(hit.getId()), node, hit.getSourceAsMap());
                        }
                        final Set<String> missing = new HashSet<>(batch);
                        missing.removeAll(found);
                        assertThat("acked docs not found by search through [" + node + "]", missing, equalTo(Set.of()));
                    }
                );
            }
        }
    }

    /// Runs a real-time multi-get of the ids through the node, retrying while any item fails, which can happen while a shard copy is
    /// still starting. A document that is not found is not retried, since a real-time get must find every acknowledged write.
    private MultiGetItemResponse[] multiGetWithoutFailures(String node, Set<String> ids) throws Exception {
        final AtomicReference<MultiGetResponse> response = new AtomicReference<>();
        assertBusy(() -> {
            final MultiGetRequestBuilder multiGet = client(node).prepareMultiGet();
            ids.forEach(id -> multiGet.add(index, id));
            response.set(multiGet.get());
            final List<String> failures = Arrays.stream(response.get().getResponses())
                .filter(MultiGetItemResponse::isFailed)
                .map(item -> item.getId() + ": " + item.getFailure().getMessage())
                .toList();
            assertThat("real-time get through [" + node + "] failed", failures, equalTo(List.of()));
        }, 30, TimeUnit.SECONDS);
        return response.get().getResponses();
    }

    private static void assertValue(String id, AckedDoc doc, String node, Map<String, Object> source) {
        final Object value = source.get(doc.field());
        assertThat(
            describe(id, doc, node) + " has wrong source " + source,
            value instanceof Number n ? n.longValue() : value,
            equalTo(doc.value())
        );
    }

    private static String describe(String id, AckedDoc doc, String readNode) {
        return "acked doc [" + id + "] written through [" + doc.node() + "] and read through [" + readNode + "]";
    }
}
