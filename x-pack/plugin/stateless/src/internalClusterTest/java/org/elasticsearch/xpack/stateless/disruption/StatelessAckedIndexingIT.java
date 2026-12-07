/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.disruption;

import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetRequestBuilder;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.test.disruption.ServiceDisruptionScheme;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.elasticsearch.action.DocWriteResponse.Result.CREATED;
import static org.elasticsearch.action.DocWriteResponse.Result.UPDATED;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.oneOf;

/**
 * Checks that stateless does not lose acknowledged writes while the cluster is disrupted.
 * <p>
 * This is the stateless counterpart of {@code ClusterDisruptionIT#testAckedIndexing}. Indexers send writes through every node while
 * a randomly chosen disruption is active. A write counts as acknowledged only if it returned a successful response; any other outcome
 * (an exception or a timeout) leaves it unknown, and the test asserts nothing about it. Once the cluster has healed, every acknowledged
 * document must be readable with its acknowledged content, both through a real-time get (served by the indexing shard) and through a
 * search after a refresh (served by the search shards from the object store).
 */
public class StatelessAckedIndexingIT extends AbstractStatelessDisruptionTestCase {

    private static final String INDEX_NAME = "test";

    /** The value an acknowledged document must have, and the node its write was sent through, for failure messages. */
    private record AckedDoc(String field, long value, String node) {}

    public void testAckedIndexing() throws Exception {
        final List<String> nodes = startStatelessCluster(3, 2);
        createIndex(INDEX_NAME, indexSettings(between(1, 3), between(1, 2)).build());
        ensureGreen(INDEX_NAME);

        final boolean createOnly = randomBoolean();
        logger.info("--> create only [{}]", createOnly);

        final Indexers indexers = new Indexers(nodes, createOnly);
        indexers.indexDocs(between(0, 3));
        assertAckedDocs(nodes, indexers.ackedDocs);

        for (int iteration = between(1, 3); iteration > 0; iteration--) {
            final ServiceDisruptionScheme disruptionScheme = addRandomDisruptionScheme();
            logger.info("--> starting disruption [{}], [{}] iterations left", disruptionScheme, iteration);
            disruptionScheme.startDisrupting();
            // Keep writing for long enough that the cluster sometimes notices the disruption (removing nodes, failing shards over)
            // while writes are in flight, since the follower and leader checks time out after 5s.
            indexers.indexFor(TimeValue.timeValueSeconds(between(1, 15)));
            healDisruption(disruptionScheme);

            if (disruptionScheme instanceof NetworkDisruption networkDisruption
                && networkDisruption.getDisruptedLinks() instanceof NetworkDisruption.Bridge) {
                // With a bridge partition a shard can exhaust its allocation retries if its recovery source and target were on
                // opposite sides of the bridge.
                assertBusy(() -> ClusterRerouteUtils.rerouteRetryFailed(client()));
            }
            ensureGreen(INDEX_NAME);
            assertAckedDocs(nodes, indexers.ackedDocs);
        }
        logger.info("--> [{}] acked docs, failed writes by type {}", indexers.ackedDocs.size(), indexers.failuresByType);
    }

    private void assertAckedDocs(List<String> nodes, Map<String, AckedDoc> ackedDocs) throws Exception {
        if (ackedDocs.isEmpty()) {
            return;
        }
        logger.info("--> checking [{}] acked docs with real-time gets", ackedDocs.size());
        assertBusy(() -> {
            for (String node : nodes) {
                final MultiGetRequestBuilder multiGet = client(node).prepareMultiGet();
                ackedDocs.keySet().forEach(id -> multiGet.add(INDEX_NAME, id));
                for (MultiGetItemResponse item : multiGet.get().getResponses()) {
                    final AckedDoc ackedDoc = ackedDocs.get(item.getId());
                    final String description = "acked doc ["
                        + item.getId()
                        + "] written through ["
                        + ackedDoc.node()
                        + "] read through ["
                        + node
                        + "]";
                    assertThat(description + " failed: " + item.getFailure(), item.isFailed(), is(false));
                    assertThat(description + " not found", item.getResponse().isExists(), is(true));
                    final Object value = item.getResponse().getSourceAsMap().get(ackedDoc.field());
                    assertThat(
                        description + " has wrong source",
                        value instanceof Number n ? n.longValue() : value,
                        equalTo(ackedDoc.value())
                    );
                }
            }
        }, 30, TimeUnit.SECONDS);

        logger.info("--> checking [{}] acked docs with search", ackedDocs.size());
        refresh(INDEX_NAME);
        final String[] ids = ackedDocs.keySet().toArray(String[]::new);
        for (String node : nodes) {
            assertHitCount(
                client(node).prepareSearch(INDEX_NAME).setQuery(QueryBuilders.idsQuery().addIds(ids)).setSize(0).setTrackTotalHits(true),
                ids.length
            );
        }
    }

    /**
     * One indexer per node, each sending its writes through that node, so that some indexers are on each side of a partition.
     */
    private class Indexers {
        private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(1);

        private final List<String> nodes;
        private final boolean createOnly;
        private final List<String> fieldNames = IntStream.rangeClosed(0, randomInt(10)).mapToObj(n -> "f" + n).toList();
        private final AtomicInteger idGenerator = new AtomicInteger();
        final Map<String, AckedDoc> ackedDocs = new ConcurrentHashMap<>();
        final Map<String, Integer> failuresByType = new ConcurrentHashMap<>();

        Indexers(List<String> nodes, boolean createOnly) {
            this.nodes = nodes;
            this.createOnly = createOnly;
        }

        void indexDocs(int docsPerIndexer) {
            logger.info("--> indexing [{}] docs through each of {}", docsPerIndexer, nodes);
            startInParallel(nodes.size(), i -> {
                for (int doc = 0; doc < docsPerIndexer; doc++) {
                    indexDoc(nodes.get(i));
                }
            });
        }

        /**
         * Each indexer keeps writing until the duration has passed, pausing briefly between writes to bound the number of documents.
         */
        void indexFor(TimeValue duration) {
            logger.info("--> indexing for [{}] through each of {}", duration, nodes);
            final long deadlineNanos = System.nanoTime() + duration.nanos();
            startInParallel(nodes.size(), i -> {
                while (System.nanoTime() < deadlineNanos) {
                    indexDoc(nodes.get(i));
                    safeSleep(between(0, 50));
                }
            });
        }

        private void indexDoc(String node) {
            final String id = Integer.toString(idGenerator.incrementAndGet());
            final String field = randomFrom(fieldNames);
            final long value = randomNonNegativeLong();
            final IndexRequestBuilder request = client(node).prepareIndex(INDEX_NAME)
                .setId(id)
                .setSource(Map.of(field, value))
                .setCreate(createOnly)
                .setTimeout(TIMEOUT);
            final DocWriteResponse response;
            try {
                response = request.get(TIMEOUT);
            } catch (Exception e) {
                // The write may or may not have happened, so assert nothing about it.
                failuresByType.merge(e.getClass().getSimpleName(), 1, Integer::sum);
                logger.debug(() -> "--> write of doc [" + id + "] through [" + node + "] failed", e);
                return;
            }
            assertThat(response.getResult(), is(oneOf(CREATED, UPDATED)));
            ackedDocs.put(id, new AckedDoc(field, value, node));
            logger.trace("--> acked doc [{}] through [{}]", id, node);
        }
    }
}
