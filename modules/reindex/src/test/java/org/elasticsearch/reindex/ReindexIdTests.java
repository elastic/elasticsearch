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
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComponentTemplate;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.reindex.AbstractAsyncBulkByPaginatedSearchActionTestCase;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.ReindexRequest;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Reindex tests for picking ids.
 */
public class ReindexIdTests extends AbstractAsyncBulkByPaginatedSearchActionTestCase<ReindexRequest, BulkByPaginatedSearchResponse> {
    public void testEmptyStateCopiesId() throws Exception {
        final ProjectState projectState = ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID);
        assertThat(action(projectState).buildRequest(doc()).getId(), equalTo(doc().getId()));
    }

    public void testStandardIndexCopiesId() throws Exception {
        assertThat(action(stateWithIndex(standardSettings())).buildRequest(doc()).getId(), equalTo(doc().getId()));
    }

    public void testTsdbIndexClearsId() throws Exception {
        assertThat(action(stateWithIndex(tsdbSettings())).buildRequest(doc()).getId(), nullValue());
    }

    public void testMissingIndexWithStandardTemplateCopiesId() throws Exception {
        assertThat(action(stateWithTemplate(standardSettings())).buildRequest(doc()).getId(), equalTo(doc().getId()));
    }

    public void testMissingIndexWithTsdbTemplateClearsId() throws Exception {
        assertThat(action(stateWithTemplate(tsdbSettings())).buildRequest(doc()).getId(), nullValue());
    }

    public void testAliasToStandardIndexCopiesId() throws Exception {
        assertThat(action(stateWithAliasedIndex(standardSettings())).buildRequest(doc()).getId(), equalTo(doc().getId()));
    }

    /**
     * The destination names an alias, so the index mode has to come from the alias's write index and not from a lookup by name.
     */
    public void testAliasToTsdbIndexClearsId() throws Exception {
        assertThat(action(stateWithAliasedIndex(tsdbSettings())).buildRequest(doc()).getId(), nullValue());
    }

    /**
     * The write backing index wins over the template: the template may have changed since the backing index was created, and the
     * documents are written to the backing index.
     */
    public void testDataStreamUsesWriteIndexMode() throws Exception {
        assertThat(action(stateWithDataStream(tsdbSettings(), standardSettings(), false)).buildRequest(doc()).getId(), nullValue());
        assertThat(
            action(stateWithDataStream(standardSettings(), tsdbSettings(), false)).buildRequest(doc()).getId(),
            equalTo(doc().getId())
        );
    }

    /**
     * A data stream that is marked for lazy rollover is rolled over by the first bulk request, so the documents are written to a
     * backing index created from the template and the index mode of the current write index does not matter.
     */
    public void testDataStreamAwaitingLazyRolloverUsesTemplateMode() throws Exception {
        assertThat(action(stateWithDataStream(standardSettings(), tsdbSettings(), true)).buildRequest(doc()).getId(), nullValue());
        assertThat(
            action(stateWithDataStream(tsdbSettings(), standardSettings(), true)).buildRequest(doc()).getId(),
            equalTo(doc().getId())
        );
    }

    public void testUnmanagedSystemDataStreamUsesItsOwnTemplateSettings() throws Exception {
        String destination = ".reindex-events";
        var descriptor = new SystemDataStreamDescriptor(
            destination,
            "reindex events",
            SystemDataStreamDescriptor.Type.EXTERNAL_UNMANAGED,
            null,
            Map.of(),
            List.of("test"),
            "test",
            null
        );
        var systemIndices = new SystemIndices(List.of(new SystemIndices.Feature("test", "test feature", List.of(), List.of(descriptor))));
        var projectId = randomProjectIdOrDefault();
        var project = ProjectMetadata.builder(projectId)
            .put(
                "reindex-events",
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of(destination))
                    .template(new Template(sliceSettings(true).build(), null, null))
                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate(true, true))
                    .build()
            )
            .put(
                "time-series",
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of(".reindex-*"))
                    .priority(100L)
                    .template(new Template(tsdbSettings().build(), null, null))
                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                    .build()
            )
            .build();
        var missing = ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(project).build();
        var backing = IndexMetadata.builder(DataStream.getDefaultBackingIndexName(destination, 1))
            .settings(
                sliceSettings(true).put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.INDEX_HIDDEN_SETTING.getKey(), true)
            )
            .system(true)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        var stream = DataStream.builder(
            destination,
            DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backing.getIndex())).setRolloverOnWrite(true).build()
        ).setGeneration(1).setSystem(true).setHidden(true).setAllowCustomRouting(true).build();
        var lazy = ClusterState.builder(missing)
            .putProjectMetadata(ProjectMetadata.builder(project).put(backing, false).put(stream))
            .build();
        var request = request().setDestIndex(destination);
        request.getDestination().opType(DocWriteRequest.OpType.CREATE);
        for (var state : List.of(missing, lazy)) {
            var worker = action(state.projectState(projectId), request, systemIndices);
            var hit = doc().setRouting("tenant-a").setRoutingFromSlice(true);
            assertEquals(hit.getId(), worker.buildRequest(hit).getId());
            var index = new IndexRequest();
            worker.copyMetadata(AbstractAsyncBulkByPaginatedSearchAction.wrap(index), hit);
            assertEquals("tenant-a", index.routing());
            assertTrue(index.isRoutingFromSlice());
        }
    }

    /**
     * Bulk checks the slice of every document against the current write index before it rolls a data stream over, and rejects the
     * request without rolling over if that check fails. So unlike the index mode, the slice decision follows the current write index
     * of a data stream that is marked for lazy rollover, and not the template.
     */
    public void testDataStreamAwaitingLazyRolloverUsesWriteIndexSliceSetting() throws Exception {
        for (boolean lazyRollover : new boolean[] { true, false }) {
            IndexRequest kept = copySliceMetadata(stateWithDataStream(sliceSettings(true), sliceSettings(false), lazyRollover));
            assertThat(kept.routing(), equalTo("tenant-a"));
            assertTrue(kept.isRoutingFromSlice());

            IndexRequest dropped = copySliceMetadata(stateWithDataStream(sliceSettings(false), sliceSettings(true), lazyRollover));
            assertThat(dropped.routing(), nullValue());
            assertFalse(dropped.isRoutingFromSlice());
        }
    }

    /**
     * The index request for a hit that was read from a slice of a slice-enabled source index, after reindex copied its metadata.
     */
    private IndexRequest copySliceMetadata(ProjectState state) {
        IndexRequest index = new IndexRequest();
        action(state).copyMetadata(
            AbstractAsyncBulkByPaginatedSearchAction.wrap(index),
            doc().setRouting("tenant-a").setRoutingFromSlice(true)
        );
        return index;
    }

    public void testConversionErrorContainsDocId() {
        final PaginatedHitSource.BasicHit hit = new PaginatedHitSource.BasicHit("source_index", "doc_123", -1).setSource(
            new BytesArray("not valid json"),
            XContentType.JSON
        );
        final ReindexRequest req = request();
        req.getDestination().source(new BytesArray("{}"), XContentType.CBOR);
        final ProjectState projectState = ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID);
        final Reindexer.AsyncIndexBySearchAction action = new Reindexer.AsyncIndexBySearchAction(
            task,
            logger,
            null,
            null,
            threadPool,
            null,
            projectState,
            null,
            req,
            listener(),
            null,
            randomTimeValue(),
            null,
            new ReindexSettings(),
            NoopCircuitBreaker.INSTANCE,
            EmptySystemIndices.INSTANCE
        );
        expectThrows(
            XContentParseException.class,
            containsString("failed to convert hit [source_index][doc_123] from JSON to CBOR"),
            () -> action.buildRequest(hit)
        );
    }

    /**
     * Simulates an I/O failure when opening the hit source stream so the {@link IOException} branch is exercised (not XContent parsing).
     */
    public void testConversionIoErrorContainsDocId() throws IOException {
        final BytesReference source = mock(BytesReference.class);
        when(source.hasArray()).thenReturn(false);
        doThrow(new IOException(randomAlphaOfLength(8))).when(source).streamInput();
        final PaginatedHitSource.BasicHit hit = new PaginatedHitSource.BasicHit("source_index", "doc_123", -1).setSource(
            source,
            XContentType.JSON
        );
        final ReindexRequest req = request();
        req.getDestination().source(new BytesArray("{}"), XContentType.CBOR);
        final ProjectState projectState = ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID);
        final Reindexer.AsyncIndexBySearchAction action = new Reindexer.AsyncIndexBySearchAction(
            task,
            logger,
            null,
            null,
            threadPool,
            null,
            projectState,
            null,
            req,
            listener(),
            null,
            randomTimeValue(),
            null,
            new ReindexSettings(),
            NoopCircuitBreaker.INSTANCE,
            EmptySystemIndices.INSTANCE
        );
        expectThrows(
            UncheckedIOException.class,
            equalTo("failed to convert hit [source_index][doc_123] from JSON to CBOR"),
            () -> action.buildRequest(hit)
        );
    }

    private ProjectState stateWithTemplate(Settings.Builder settings) {
        final var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder projectBuilder = ProjectMetadata.builder(projectId);
        Template template = new Template(settings.build(), null, null);
        if (randomBoolean()) {
            projectBuilder.put("c", new ComponentTemplate(template, null, null));
            projectBuilder.put(
                "c",
                ComposableIndexTemplate.builder().indexPatterns(List.of("dest_index")).componentTemplates(List.of("c")).build()
            );
        } else {
            projectBuilder.put("c", ComposableIndexTemplate.builder().indexPatterns(List.of("dest_index")).template(template).build());
        }
        return ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(projectBuilder).build().projectState(projectId);
    }

    private ProjectState stateWithIndex(Settings.Builder settings) {
        final var projectId = randomProjectIdOrDefault();
        IndexMetadata.Builder meta = IndexMetadata.builder(request().getDestination().index())
            .settings(settings.put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfReplicas(0)
            .numberOfShards(1);
        return ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(meta))
            .build()
            .projectState(projectId);
    }

    /**
     * A state in which the destination of {@link #request()} is an alias of an index with the given settings.
     */
    private ProjectState stateWithAliasedIndex(Settings.Builder settings) {
        final var projectId = randomProjectIdOrDefault();
        IndexMetadata.Builder meta = IndexMetadata.builder("aliased_index")
            .settings(settings.put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfReplicas(0)
            .numberOfShards(1)
            .putAlias(AliasMetadata.builder(request().getDestination().index()));
        return ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(meta))
            .build()
            .projectState(projectId);
    }

    /**
     * A state in which the destination of {@link #request()} is a data stream with a single backing index that has the given settings,
     * and whose matching template has the given, possibly different, settings.
     */
    private ProjectState stateWithDataStream(
        Settings.Builder backingIndexSettings,
        Settings.Builder templateSettings,
        boolean lazyRollover
    ) {
        final var projectId = randomProjectIdOrDefault();
        final String dataStreamName = request().getDestination().index();
        IndexMetadata backingIndex = IndexMetadata.builder(DataStream.getDefaultBackingIndexName(dataStreamName, 1))
            .settings(backingIndexSettings.put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfReplicas(0)
            .numberOfShards(1)
            .build();
        DataStream dataStream = DataStream.builder(
            dataStreamName,
            DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backingIndex.getIndex())).setRolloverOnWrite(lazyRollover).build()
        ).setGeneration(1).build();
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(dataStreamName))
            .template(new Template(templateSettings.build(), null, null))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .build();
        return ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(backingIndex, false).put(dataStream).put("t", template))
            .build()
            .projectState(projectId);
    }

    private Settings.Builder standardSettings() {
        if (randomBoolean()) {
            return Settings.builder();
        }
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.STANDARD);
    }

    private Settings.Builder tsdbSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "foo");
    }

    private Settings.Builder sliceSettings(boolean enabled) {
        return Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), enabled);
    }

    private PaginatedHitSource.BasicHit doc() {
        return new PaginatedHitSource.BasicHit("index", "id", -1).setSource(new BytesArray("{}"), XContentType.JSON);
    }

    @Override
    protected ReindexRequest request() {
        return new ReindexRequest().setDestIndex("dest_index");
    }

    private Reindexer.AsyncIndexBySearchAction action(ProjectState state) {
        return action(state, request(), EmptySystemIndices.INSTANCE);
    }

    private Reindexer.AsyncIndexBySearchAction action(ProjectState state, ReindexRequest request, SystemIndices systemIndices) {
        return new Reindexer.AsyncIndexBySearchAction(
            task,
            logger,
            null,
            null,
            threadPool,
            null,
            state,
            null,
            request,
            listener(),
            randomBoolean() ? null : Version.CURRENT,
            randomPositiveTimeValue(),
            null,
            new ReindexSettings(),
            NoopCircuitBreaker.INSTANCE,
            systemIndices
        );
    }
}
