/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution.sequence;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.painless.PainlessPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractSequenceIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.SequenceProvenance;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;

/** Verifies source-backed runtime fields in SEQUENCE without requesting source metadata. */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, supportsDedicatedMasters = false, numClientNodes = 0)
public class SequenceSyntheticSourceRuntimeIT extends AbstractSequenceIntegTestCase {
    private static final String SYNTHETIC = "seq-synth";
    private static final String STORED = "seq-stored";
    private static final String FIRST_ID = "first";
    private static final String SECOND_ID = "second";
    private static final List<String> WARNINGS = List.of("No limit defined, adding default limit of [1000]");

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), PainlessPlugin.class);
    }

    public void testPrimaryRuntimeProjection() {
        createFixture(SYNTHETIC);
        assertSequence(SYNTHETIC, "primary projection", sequence(SYNTHETIC, "raw") + "| KEEP host, tag, sequence_provenance", "h1", "a");
    }

    public void testRuntimeStagePredicates() {
        createFixture(SYNTHETIC);
        assertSequence(SYNTHETIC, "stage predicates", sequence(SYNTHETIC, "tag") + "| KEEP host, tag, sequence_provenance", "h1", "a");
    }

    public void testDownstreamMemberRuntimeProjection() {
        createFixture(SYNTHETIC);
        assertSequence(SYNTHETIC, "member projection", sequence(SYNTHETIC, "raw") + """
            | EVAL second_tag = MEMBER(2, tag)
            | KEEP host, second_tag, sequence_provenance
            """, "h1", "b");
    }

    public void testOrdinarySyntheticSourceControl() {
        createFixture(SYNTHETIC);
        Observed observed = observe("ordinary synthetic source", "FROM seq-synth | SORT @timestamp | KEEP host, tag");
        assertEquals(List.of(List.of("h1", "a"), List.of("h1", "b")), observed.rows());
    }

    public void testStoredSourceControl() {
        createFixture(STORED);
        assertSequence(STORED, "stored source", sequence(STORED, "raw") + "| KEEP host, tag, sequence_provenance", "h1", "a");
    }

    public void testUnusedRuntimeField() {
        createFixture(SYNTHETIC);
        assertSequence(SYNTHETIC, "unused runtime field", sequence(SYNTHETIC, "raw") + "| KEEP host, sequence_provenance", "h1");
    }

    private void createFixture(String index) {
        var settings = indexSettings(1, 0);
        if (SYNTHETIC.equals(index)) {
            settings.put("index.mapping.source.mode", "synthetic");
        }
        assertAcked(indicesAdmin().prepareCreate(index).setSettings(settings).setMapping("""
            {
              "properties": {
                "@timestamp": {"type": "date"},
                "host": {"type": "keyword"},
                "raw": {"type": "keyword"}
              },
              "runtime": {
                "tag": {
                  "type": "keyword",
                  "script": {"source": "def v = params._source['raw']; if (v != null) { emit(v) }"}
                }
              }
            }
            """));
        prepareIndex(index).setId(FIRST_ID).setSource("@timestamp", "2026-01-01T00:00:00Z", "host", "h1", "raw", "a").get();
        prepareIndex(index).setId(SECOND_ID).setSource("@timestamp", "2026-01-01T00:00:05Z", "host", "h1", "raw", "b").get();
        refresh(index);
    }

    private static String sequence(String index, String predicateField) {
        return """
            SEQUENCE BY host WITHIN 30s PRIMARY 1
            (FROM %s | WHERE %s == "a" | KEEP host, tag),
            (FROM %s | WHERE %s == "b" | KEEP host, tag)
            """.formatted(index, predicateField, index, predicateField);
    }

    private void assertSequence(String index, String witness, String query, Object... expectedValues) {
        Observed observed = observe(witness, query);
        assertEquals(observed.toString(), 1, observed.rows().size());
        List<Object> row = observed.rows().getFirst();
        assertEquals(
            List.of(new SequenceProvenance.Member(1, index, FIRST_ID), new SequenceProvenance.Member(2, index, SECOND_ID)),
            SequenceProvenance.decode(row.getLast())
        );
        assertEquals(observed.toString(), List.of(expectedValues), row.subList(0, row.size() - 1));
    }

    private Observed observe(String witness, String query) {
        String coordinator = internalCluster().getMasterName();
        var context = internalCluster().getInstance(TransportService.class, coordinator).getThreadPool().getThreadContext();
        var future = new PlainActionFuture<Observed>();
        // Keep cluster and fixture setup warnings out of the query's response headers.
        try (var ignored = context.stashContext()) {
            client(coordinator).execute(
                EsqlQueryAction.INSTANCE,
                syncEsqlQueryRequest(query).allowPartialResults(false),
                ActionListener.wrap(response -> {
                    var warnings = context.getResponseHeaders()
                        .getOrDefault("Warning", List.of())
                        .stream()
                        .map(warning -> HeaderWarning.extractWarningValueFromWarningHeader(warning, false))
                        .toList();
                    future.onResponse(new Observed(getValuesList(response), response.isPartial(), warnings));
                }, future::onFailure)
            );
        }
        Observed observed = future.actionGet(DEFAULT_REQUEST_TIMEOUT);
        logger.info("ES|QL [{}] {}", witness, observed);
        assertFalse(observed.toString(), observed.partial());
        assertEquals(observed.toString(), WARNINGS, observed.warnings());
        return observed;
    }

    private record Observed(List<List<Object>> rows, boolean partial, List<String> warnings) {}
}
