/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.Version;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.ReindexRequest;
import org.elasticsearch.script.ScriptService;
import org.mockito.Mockito;

import java.util.Map;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.hamcrest.Matchers.containsString;

/**
 * Tests reindex with a script modifying the documents.
 */
public class ReindexScriptTests extends AbstractAsyncBulkByPaginatedSearchActionScriptTestCase<
    ReindexRequest,
    BulkByPaginatedSearchResponse> {

    public void testSetIndex() throws Exception {
        Object dest = randomFrom(new Object[] { 234, 234L, "pancake" });
        IndexRequest index = applyScript((Map<String, Object> ctx) -> ctx.put("_index", dest));
        assertEquals(dest.toString(), index.index());
    }

    public void testSettingIndexToNullIsError() throws Exception {
        try {
            applyScript((Map<String, Object> ctx) -> ctx.put("_index", null));
        } catch (IllegalArgumentException e) {
            assertThat(e.getMessage(), containsString("_index cannot be null"));
        }
    }

    public void testSetId() throws Exception {
        Object id = randomFrom(new Object[] { null, 234, 234L, "pancake" });
        IndexRequest index = applyScript((Map<String, Object> ctx) -> ctx.put("_id", id));
        if (id == null) {
            assertNull(index.id());
        } else {
            assertEquals(id.toString(), index.id());
        }
    }

    public void testScriptedDeleteWithoutConcurrencyConditions() {
        DeleteRequest delete = applyScript(ctx -> ctx.put("op", "delete"));
        assertEquals(UNASSIGNED_SEQ_NO, delete.ifSeqNo());
        assertEquals(UNASSIGNED_PRIMARY_TERM, delete.ifPrimaryTerm());
        assertNull(delete.validate());
    }

    public void testSetVersion() throws Exception {
        Number version = randomFrom(new Number[] { null, 234, 234L });
        IndexRequest index = applyScript((Map<String, Object> ctx) -> ctx.put("_version", version));
        if (version == null) {
            assertEquals(Versions.MATCH_ANY, index.version());
        } else {
            assertEquals(version.longValue(), index.version());
        }
    }

    public void testSettingVersionToJunkIsAnError() throws Exception {
        IllegalArgumentException err = expectThrows(
            IllegalArgumentException.class,
            () -> applyScript((Map<String, Object> ctx) -> ctx.put("_version", "junk"))
        );
        assertEquals(err.getMessage(), "_version [junk] is wrong type, expected assignable to [java.lang.Number], not [java.lang.String]");

        err = expectThrows(IllegalArgumentException.class, () -> applyScript((Map<String, Object> ctx) -> ctx.put("_version", Math.PI)));
        assertEquals(
            err.getMessage(),
            "_version may only be set to an int or a long but was [3.141592653589793] with type [java.lang.Double]"
        );
    }

    public void testSetRouting() throws Exception {
        String routing = randomRealisticUnicodeOfLengthBetween(5, 20);
        IndexRequest index = applyScript((Map<String, Object> ctx) -> ctx.put("_routing", routing));
        assertEquals(routing, index.routing());
        assertFalse(index.isRoutingFromSlice());
    }

    public void testSetRoutingKeepsSliceAliasReadableButNotProvenance() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        String routing = randomRealisticUnicodeOfLengthBetween(5, 20);
        IndexRequest index = applyScript((Map<String, Object> ctx) -> {
            ctx.put("_routing", routing);
            assertEquals(routing, ctx.get(SliceIndexing.FIELD_NAME));
            assertTrue(ctx.containsKey(SliceIndexing.FIELD_NAME));
        });
        assertEquals(routing, index.routing());
        assertFalse(index.isRoutingFromSlice());
    }

    public void testSetRoutingSameValueClearsSliceProvenance() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        String routing = randomRealisticUnicodeOfLengthBetween(5, 20);
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("index").id("1").source(Map.of("foo", "bar")).routing(routing).setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0).setRouting(routing).setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> ctx.put("_routing", routing), request, index, doc);
        assertEquals(routing, result.routing());
        assertFalse(result.isRoutingFromSlice());
    }

    public void testSetRoutingFromSourceCanOverridePrepopulatedRequestRouting() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        String sourceRouting = randomRealisticUnicodeOfLengthBetween(5, 20);
        String prepopulatedRouting = randomValueOtherThan(sourceRouting, () -> randomRealisticUnicodeOfLengthBetween(5, 20));
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("index").id("1")
            .source(Map.of("foo", "bar"))
            .routing(prepopulatedRouting)
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0).setRouting(sourceRouting);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> ctx.put("_routing", sourceRouting), request, index, doc);
        assertEquals(sourceRouting, result.routing());
        assertFalse(result.isRoutingFromSlice());
    }

    public void testSetRoutingSameValueDoesNotOverrideDestinationRouting() throws Exception {
        String sourceRouting = randomRealisticUnicodeOfLengthBetween(5, 20);
        String destinationRouting = randomValueOtherThan(sourceRouting, () -> randomRealisticUnicodeOfLengthBetween(5, 20));
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("index").id("1").source(Map.of("foo", "bar")).routing(destinationRouting);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0).setRouting(sourceRouting);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> ctx.put("_routing", sourceRouting), request, index, doc);
        assertEquals(destinationRouting, result.routing());
        assertFalse(result.isRoutingFromSlice());
    }

    /**
     * The slice analogue of {@link #testSetRoutingSameValueDoesNotOverrideDestinationRouting}: writing the slice the hit already has is
     * not a change, so the destination slice wins. A different slice is applied.
     */
    public void testSetSliceSameValueDoesNotOverrideDestinationSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0).setRouting("tenant-a").setRoutingFromSlice(true);

        IndexRequest index = new IndexRequest("index").id("1")
            .source(Map.of("foo", "bar"))
            .routing("destination-slice")
            .setRoutingFromSlice(true);
        IndexRequest result = applyScriptToRequest(
            (Map<String, Object> ctx) -> ctx.put(SliceIndexing.FIELD_NAME, "tenant-a"),
            request,
            index,
            doc
        );
        assertEquals("destination-slice", result.routing());
        assertTrue(result.isRoutingFromSlice());

        index = new IndexRequest("index").id("1").source(Map.of("foo", "bar")).routing("destination-slice").setRoutingFromSlice(true);
        result = applyScriptToRequest((Map<String, Object> ctx) -> ctx.put(SliceIndexing.FIELD_NAME, "tenant-b"), request, index, doc);
        assertEquals("tenant-b", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * Nulling {@code _slice} clears the slice just as nulling {@code _routing} does, so the request is not left slice-routed with no
     * slice value.
     */
    public void testSetSliceToNullClearsTheSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("tenant-a")
            .setRoutingFromSlice(true);
        // no routing on the hit, so only the provenance tells the destination slice apart from the script's null
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("source", "id", 0);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {
            ctx.put("_index", "plain-destination");
            ctx.put(SliceIndexing.FIELD_NAME, null);
        }, request, index, doc);
        assertEquals("plain-destination", result.index());
        assertNull(result.routing());
        assertFalse(result.isRoutingFromSlice());
    }

    /**
     * A script that only edits the source must not disturb the slice that copying the hit's routing left on the request.
     */
    public void testScriptThatLeavesRoutingAloneKeepsSliceProvenance() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("index").id("1").source(Map.of("foo", "bar")).routing("tenant-a").setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0).setRouting("tenant-a").setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {}, request, index, doc);
        assertEquals("tenant-a", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * A script that leaves routing alone must keep the destination slice even though the hit carries no routing.
     */
    public void testScriptThatLeavesRoutingAloneKeepsDestinationSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("index").id("1").source(Map.of("foo", "bar")).routing("tenant-a").setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {}, request, index, doc);
        assertEquals("tenant-a", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * When the slice was dropped for a non-sliced destination, a script that leaves routing alone must not bring it back.
     */
    public void testScriptThatLeavesRoutingAloneDoesNotRestoreDroppedSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("index").id("1").source(Map.of("foo", "bar"));
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("test", "id", 0).setRouting("tenant-a").setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {}, request, index, doc);
        assertNull(result.routing());
        assertFalse(result.isRoutingFromSlice());
    }

    /**
     * A redirect leaves the prepared destination slice in place. If the new target does not accept a slice the write is rejected there,
     * which is preferable to silently dropping the slice or persisting it as plain routing.
     */
    public void testScriptChangingIndexKeepsDestinationSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("tenant-a")
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("source", "id", 0);

        IndexRequest result = applyScriptToRequest(
            (Map<String, Object> ctx) -> ctx.put("_index", "other-destination"),
            request,
            index,
            doc
        );
        assertEquals("other-destination", result.index());
        assertEquals("tenant-a", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * Converting the prepared request to a delete must retain the slice provenance, or the destination slice would become ordinary
     * routing on the redirected target.
     */
    public void testScriptDeletePreservesDestinationSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("tenant-a")
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("source", "id", 0);

        DeleteRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {
            ctx.put("_index", "plain-destination");
            ctx.put("op", "delete");
        }, request, index, doc);
        assertEquals("plain-destination", result.index());
        assertEquals("tenant-a", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * Clearing the routing is an explicit write, so a script can redirect a sliced document to a plain index by nulling it out.
     */
    public void testScriptChangingIndexCanClearTheSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("tenant-a")
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("sliced-source", "id", 0).setRouting("tenant-a")
            .setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {
            ctx.put("_index", "plain-destination");
            ctx.put("_routing", null);
        }, request, index, doc);
        assertEquals("plain-destination", result.index());
        assertNull(result.routing());
        assertFalse(result.isRoutingFromSlice());
    }

    /**
     * A slice-enabled source hit carries its slice as routing. On a redirect it stays a slice; it must never turn into plain routing.
     */
    public void testScriptChangingIndexKeepsSourceSliceAsSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("tenant-a")
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("sliced-source", "id", 0).setRouting("tenant-a")
            .setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest(
            (Map<String, Object> ctx) -> ctx.put("_index", "other-destination"),
            request,
            index,
            doc
        );
        assertEquals("other-destination", result.index());
        assertEquals("tenant-a", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * The metadata sees any {@code _index} differing from the source hit as a change. Setting it to the destination the request was
     * already prepared for, as a conditional redirect script does, is not a redirect and must keep the slice.
     */
    public void testScriptSettingIndexToPreparedDestinationKeepsSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("tenant-a")
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("sliced-source", "id", 0).setRouting("tenant-a")
            .setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest(
            (Map<String, Object> ctx) -> ctx.put("_index", "sliced-destination"),
            request,
            index,
            doc
        );
        assertEquals("sliced-destination", result.index());
        assertEquals("tenant-a", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    /**
     * Redirecting with an explicit {@code _slice} puts that slice on the new target instead of the destination's.
     */
    public void testScriptChangingIndexKeepsSliceItExplicitlySets() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = request();
        IndexRequest index = new IndexRequest("sliced-destination").id("1")
            .source(Map.of("foo", "bar"))
            .routing("destination-slice")
            .setRoutingFromSlice(true);
        PaginatedHitSource.Hit doc = new PaginatedHitSource.BasicHit("sliced-source", "id", 0).setRouting("tenant-a")
            .setRoutingFromSlice(true);

        IndexRequest result = applyScriptToRequest((Map<String, Object> ctx) -> {
            ctx.put("_index", "other-sliced-destination");
            ctx.put(SliceIndexing.FIELD_NAME, "tenant-b");
        }, request, index, doc);
        assertEquals("other-sliced-destination", result.index());
        assertEquals("tenant-b", result.routing());
        assertTrue(result.isRoutingFromSlice());
    }

    public void testSetSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        String slice = randomRealisticUnicodeOfLengthBetween(5, 20);
        IndexRequest index = applyScript((Map<String, Object> ctx) -> ctx.put(SliceIndexing.FIELD_NAME, slice));
        assertEquals(slice, index.routing());
        assertTrue(index.isRoutingFromSlice());
    }

    public void testSetSliceRejectedWhenFeatureFlagDisabled() {
        assumeFalse("slice indexing feature flag must be disabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> applyScript((Map<String, Object> ctx) -> ctx.put(SliceIndexing.FIELD_NAME, "slice1"))
        );
        assertThat(e.getMessage(), containsString("Cannot put key [" + SliceIndexing.FIELD_NAME + "]"));
    }

    @Override
    protected ReindexRequest request() {
        ReindexRequest request = new ReindexRequest();
        request.getDestination().index("test");
        return request;
    }

    @Override
    protected Reindexer.AsyncIndexBySearchAction action(ScriptService scriptService, ReindexRequest request) {
        ReindexSslConfig sslConfig = Mockito.mock(ReindexSslConfig.class);
        return new Reindexer.AsyncIndexBySearchAction(
            task,
            logger,
            null,
            null,
            threadPool,
            scriptService,
            ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID),
            sslConfig,
            request,
            listener(),
            randomBoolean() ? null : Version.CURRENT,
            randomPositiveTimeValue(),
            null,
            new ReindexSettings(),
            NoopCircuitBreaker.INSTANCE
        );
    }

    @SuppressWarnings("unchecked")
    private <T extends ActionRequest> T applyScriptToRequest(
        java.util.function.Consumer<Map<String, Object>> scriptBody,
        ReindexRequest request,
        IndexRequest index,
        PaginatedHitSource.Hit doc
    ) {
        Mockito.when(
            scriptService.compile(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.script.UpdateScript.CONTEXT)
            )
        ).thenReturn((params, ctx) -> new org.elasticsearch.script.UpdateScript(java.util.Collections.emptyMap(), ctx) {
            @Override
            public void execute() {
                scriptBody.accept(ctx);
            }
        });
        Mockito.when(
            scriptService.compile(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.script.UpdateByQueryScript.CONTEXT)
            )
        ).thenReturn((params, ctx) -> new org.elasticsearch.script.UpdateByQueryScript(java.util.Collections.emptyMap(), ctx) {
            @Override
            public void execute() {
                scriptBody.accept(getCtx());
            }
        });
        Mockito.when(
            scriptService.compile(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(org.elasticsearch.script.ReindexScript.CONTEXT)
            )
        ).thenReturn((params, ctx) -> new org.elasticsearch.script.ReindexScript(java.util.Collections.emptyMap(), ctx) {
            @Override
            public void execute() {
                scriptBody.accept(getCtx());
            }
        });

        AbstractAsyncBulkByPaginatedSearchAction<ReindexRequest, ?> action = action(scriptService, request.setScript(mockScript("")));
        AbstractAsyncBulkByPaginatedSearchAction.RequestWrapper<?> wrapped = action.buildScriptApplier()
            .apply(AbstractAsyncBulkByPaginatedSearchAction.wrap(index), doc);
        return (wrapped != null) ? (T) wrapped.self() : null;
    }
}
