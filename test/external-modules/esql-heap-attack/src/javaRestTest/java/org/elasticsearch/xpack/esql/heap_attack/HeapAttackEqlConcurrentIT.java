/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.heap_attack;

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.http.HttpHost;
import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.core.IOUtils;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;

@TimeoutSuite(millis = 40 * TimeUnits.MINUTE)
public class HeapAttackEqlConcurrentIT extends HeapAttackEqlTestCase {
    private static final String CONCURRENT_REQUEST_BREAKER = "60mb";
    private static final int DOCS = 10_000;
    private static final int PAYLOAD_BYTES = 1024;
    private static final String QUERY = "EQL "
        + EVENTS_INDEX
        + " \"any where true\" WITH {\"size\": "
        + DOCS
        + "} | STATS c = COUNT(*), m = MAX(LENGTH(payload))";

    public void testConcurrentQueriesCircuitBreakAndEveryNodeStillAnswers() throws Exception {
        int clients = 12;
        initEvents(DOCS, PAYLOAD_BYTES, 10);
        setRequestBreakerLimit(CONCURRENT_REQUEST_BREAKER);

        try (NodeClients clientsOfNodes = new NodeClients()) {
            List<RestClient> nodes = clientsOfNodes.clients;
            for (HttpHost host : getClusterHosts()) {
                nodes.add(buildClient(cleanupClientSettings(), new HttpHost[] { host }));
            }
            for (RestClient node : nodes) {
                assertEveryEvent(node);
            }
            boolean broke = false;
            for (int attempt = 1; attempt <= MAX_ATTEMPTS && broke == false; attempt++) {
                broke = burstBrokeTheCircuit(nodes, clients);
            }
            assertTrue("no query circuit broke, with " + clients + " of them at once", broke);
            assertRequestBreakerEmpty();
            for (RestClient node : nodes) {
                assertEveryEvent(node);
            }
        }
    }

    private boolean burstBrokeTheCircuit(List<RestClient> nodes, int clients) throws Exception {
        boolean broke = false;
        ExecutorService clientsPool = Executors.newFixedThreadPool(clients);
        AtomicBoolean abandoned = new AtomicBoolean();
        Throwable failure = null;
        try {
            CountDownLatch go = new CountDownLatch(1);
            List<Future<Boolean>> outcomes = new ArrayList<>(clients);
            boolean allSubmitted = false;
            try {
                for (int c = 0; c < clients; c++) {
                    RestClient node = nodes.get(c % nodes.size());
                    outcomes.add(clientsPool.submit(() -> {
                        go.await();
                        return abandoned.get() == false && brokeTheCircuit(node);
                    }));
                }
                allSubmitted = true;
            } finally {
                abandoned.set(allSubmitted == false);
                go.countDown();
            }
            for (Future<Boolean> outcome : outcomes) {
                try {
                    broke |= outcome.get();
                } catch (ExecutionException e) {
                    if (failure == null) {
                        failure = e.getCause();
                    } else {
                        failure.addSuppressed(e.getCause());
                    }
                }
            }
        } finally {
            clientsPool.shutdown();
            assertTrue("the queries did not finish", clientsPool.awaitTermination(10, TimeUnit.MINUTES));
        }
        if (failure != null) {
            throw new AssertionError("a concurrent query failed", failure);
        }
        return broke;
    }

    private boolean brokeTheCircuit(RestClient node) throws IOException {
        try {
            assertEveryEvent(node);
            return false;
        } catch (ResponseException e) {
            assertCircuitBroke(e, "");
            return true;
        }
    }

    private void assertEveryEvent(RestClient node) throws IOException {
        assertMap(esql(node, QUERY, "values"), matchesMap().entry("values", List.of(List.of(DOCS, PAYLOAD_BYTES))));
    }

    private static final class NodeClients implements Closeable {
        private final List<RestClient> clients = new ArrayList<>();

        @Override
        public void close() throws IOException {
            IOUtils.close(clients);
        }
    }
}
