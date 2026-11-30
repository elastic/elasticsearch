/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution.sequence;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractSequenceIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.SequenceProvenance;
import org.junit.Before;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;

/** Shard placement must preserve stage predicates, including unmapped subfields and spatial relations. */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 2, supportsDedicatedMasters = false, numClientNodes = 0)
public class SequenceRemoteShardNullPredicateIT extends AbstractSequenceIntegTestCase {
    private static final String START = "seqeng-start";
    private static final String ANCHOR = "seqeng-anchor";
    private static final String FLATTENED = "seqeng-flattened";
    private static final String NESTED = "seqeng-nested";
    private static final String START_TIME = "2020-01-01T00:00:00Z";
    private static final String FINISH_TIME = "2020-01-01T00:00:01Z";
    private static final List<String> WARNINGS = List.of("No limit defined, adding default limit of [1000]");

    private String nodeA;
    private String nodeB;

    @Before
    public void createEvents() throws Exception {
        String[] nodes = internalCluster().getNodeNames();
        assertEquals(2, nodes.length);
        nodeA = nodes[0];
        nodeB = nodes[1];
        var subProperties = Map.of("sub", Map.of("type", "keyword"));
        createIndex(START, Map.of());
        createIndex(ANCHOR, Map.of("properties", subProperties));
        createIndex(FLATTENED, Map.of("type", "flattened"));
        createIndex(NESTED, Map.of("type", "nested", "include_in_root", true, "properties", subProperties));
        assertFalse(
            client(nodeA).prepareBulk()
                .add(event(START, "start-present", "present", "s", START_TIME, false))
                .add(event(START, "start-absent", "absent", "s", START_TIME, false))
                .add(event(FLATTENED, "flattened-present", "present", "f", FINISH_TIME, true))
                .add(event(FLATTENED, "flattened-absent", "absent", "f", FINISH_TIME, false))
                .add(event(NESTED, "nested-present", "present", "f", FINISH_TIME, true))
                .add(event(NESTED, "nested-absent", "absent", "f", FINISH_TIME, false))
                .get()
                .hasFailures()
        );
        refresh(START, ANCHOR, FLATTENED, NESTED);
        ensureGreen(START, ANCHOR, FLATTENED, NESTED);
        String nodeAId = internalCluster().getInstance(ClusterService.class, nodeA).localNode().getId();
        assertBusy(() -> {
            for (String node : nodes) {
                var routing = internalCluster().getInstance(ClusterService.class, node).state().routingTable();
                for (String index : List.of(START, ANCHOR, FLATTENED, NESTED)) {
                    var indexRouting = routing.index(index);
                    assertNotNull(index, indexRouting);
                    assertEquals(index, 1, indexRouting.size());
                    var shard = indexRouting.shard(0);
                    assertEquals(index, 1, shard.size());
                    assertTrue(index, shard.primaryShard().started());
                    assertEquals(index, nodeAId, shard.primaryShard().currentNodeId());
                }
            }
        });
    }

    public void testFlattenedNullPredicate() {
        assertPredicates(FLATTENED, "flattened-absent", "flattened-present");
    }

    public void testNestedNullPredicate() {
        assertPredicates(NESTED, "nested-absent", "nested-present");
    }

    public void testRemoteSpatialIntersection() {
        String geo = "seqeng-geo";
        createIndex(geo, Map.of("type", "geo_point"));
        assertNoFailures(
            client().prepareBulk()
                .add(
                    prepareIndex(geo).setId("inside").setSource("eid", "inside", "k", "present", "@timestamp", FINISH_TIME, "obj", "10,10")
                )
                .add(
                    prepareIndex(geo).setId("outside").setSource("eid", "outside", "k", "absent", "@timestamp", FINISH_TIME, "obj", "20,20")
                )
                .get()
        );
        refresh(geo);
        assertPredicate(
            geo,
            "ST_INTERSECTS(obj, TO_GEOSHAPE(\"POLYGON ((9 9, 11 9, 11 11, 9 11, 9 9))\"))",
            List.of(List.of("inside")),
            List.of(sequenceRow(geo, "inside", "start-present"))
        );
    }

    private void assertPredicates(String index, String absent, String present) {
        List<List<Object>> ordinary = List.of(List.of(absent), List.of(present));
        List<List<Object>> sequence = List.of(sequenceRow(index, absent, "start-absent"), sequenceRow(index, present, "start-present"));
        String source = index + "," + ANCHOR;
        assertPredicate(source, "tag == \"f\"", ordinary, sequence);
        assertPredicate(source, "obj.sub IS NOT NULL", List.of(), List.of());
        assertPredicate(source, "obj.sub IS NULL", ordinary, sequence);
    }

    private void assertPredicate(String index, String predicate, List<List<Object>> ordinaryRows, List<List<Object>> sequenceRows) {
        String finishStage = "FROM " + index + " | WHERE " + predicate;
        String ordinary = finishStage + " | KEEP eid | SORT eid";
        String sequence = """
            SEQUENCE BY k WITHIN 1m PRIMARY fin
              (FROM %s) AS start_doc,
              (%s) AS fin
            | KEEP eid, sequence_provenance | SORT eid
            """.formatted(START, finishStage);
        var ordinaryLocal = observe(nodeA, ordinary, false);
        var ordinaryRemote = observe(nodeB, ordinary, false);
        var sequenceLocal = observe(nodeA, sequence, true);
        var sequenceRemote = observe(nodeB, sequence, true);
        String witness = """
            %s, %s
            Node A (%s) ordinary: %s
            Node B (%s) ordinary: %s
            Node A (%s) sequence: %s
            Node B (%s) sequence: %s
            """.formatted(index, predicate, nodeA, ordinaryLocal, nodeB, ordinaryRemote, nodeA, sequenceLocal, nodeB, sequenceRemote);

        var expectedOrdinary = new Observed(List.of("eid"), ordinaryRows, false, WARNINGS);
        var expectedSequence = new Observed(List.of("eid", "sequence_provenance"), sequenceRows, false, WARNINGS);
        assertEquals(witness, expectedOrdinary, ordinaryLocal);
        assertEquals(witness, expectedOrdinary, ordinaryRemote);
        assertEquals(witness, expectedSequence, sequenceLocal);
        assertEquals(witness, expectedSequence, sequenceRemote);
    }

    private Observed observe(String coordinator, String query, boolean sequence) {
        var context = internalCluster().getInstance(TransportService.class, coordinator).getThreadPool().getThreadContext();
        var future = new PlainActionFuture<Observed>();
        // Keep node startup and fixture setup warnings out of this request's response headers.
        try (var ignored = context.stashContext()) {
            client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query), ActionListener.wrap(response -> {
                var columns = response.columns().stream().map(column -> column.name()).toList();
                var rows = getValuesList(response);
                if (sequence) {
                    rows = rows.stream().map(row -> List.of(row.getFirst(), SequenceProvenance.decode(row.getLast()))).toList();
                }
                var warnings = context.getResponseHeaders()
                    .getOrDefault("Warning", List.of())
                    .stream()
                    .map(warning -> HeaderWarning.extractWarningValueFromWarningHeader(warning, false))
                    .toList();
                future.onResponse(new Observed(columns, rows, response.isPartial(), warnings));
            }, future::onFailure));
        }
        return future.actionGet(DEFAULT_REQUEST_TIMEOUT);
    }

    private void createIndex(String index, Map<String, ?> objectMapping) {
        Map<String, Object> properties = new HashMap<>(
            Map.of(
                "@timestamp",
                Map.of("type", "date"),
                "k",
                Map.of("type", "keyword"),
                "tag",
                Map.of("type", "keyword"),
                "eid",
                Map.of("type", "keyword")
            )
        );
        if (objectMapping.isEmpty() == false) {
            properties.put("obj", objectMapping);
        }
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(1, 0).put("index.routing.allocation.require._name", nodeA))
                .setMapping(Map.of("properties", properties))
        );
    }

    private IndexRequestBuilder event(String index, String id, String key, String tag, String timestamp, boolean populated) {
        Map<String, Object> source = new HashMap<>(Map.of("eid", id, "k", key, "tag", tag, "@timestamp", timestamp));
        if (populated) {
            source.put("obj", Map.of("sub", "x"));
        }
        return prepareIndex(index).setId(id).setSource(source);
    }

    private static List<Object> sequenceRow(String index, String id, String startId) {
        return List.of(id, List.of(new SequenceProvenance.Member(1, START, startId), new SequenceProvenance.Member(2, index, id)));
    }

    private record Observed(List<String> columns, List<List<Object>> rows, boolean partial, List<String> warnings) {}
}
