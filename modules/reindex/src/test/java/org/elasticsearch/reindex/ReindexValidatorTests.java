/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.AutoCreateIndex;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.DefaultProjectResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.reindex.ReindexRequest;
import org.elasticsearch.index.reindex.RemoteInfo;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.script.Script;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ReindexValidatorTests extends ESTestCase {
    public void testProjectRoutingIsntAllowedWhenCPSIsDisabled() {
        IndexNameExpressionResolver indexResolver = TestIndexNameExpressionResolver.newInstance();
        Settings settings = Settings.EMPTY;
        AutoCreateIndex autoCreateIndex = new AutoCreateIndex(
            settings,
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            indexResolver,
            EmptySystemIndices.INSTANCE
        );
        ReindexValidator validator = new ReindexValidator(
            settings,
            mock(ClusterService.class),
            indexResolver,
            DefaultProjectResolver.INSTANCE,
            autoCreateIndex
        );

        ReindexRequest request = new ReindexRequest();
        request.setSourceIndices("source-index");
        request.setDestIndex("dest-index");
        request.getSearchRequest().indicesOptions(SearchRequest.DEFAULT_INDICES_OPTIONS);
        request.getSearchRequest().setProjectRouting("_alias:linked");

        ActionRequestValidationException e = expectThrows(
            ActionRequestValidationException.class,
            () -> validator.initialValidation(request)
        );
        assertThat(
            e.getMessage(),
            containsString("reindex doesn't support project routing [_alias:linked] when cross-project search is disabled")
        );
    }

    public void testProjectRoutingAllowedWhenRemoteInfoIsSet() {
        IndexNameExpressionResolver indexResolver = TestIndexNameExpressionResolver.newInstance();
        Settings settings = Settings.builder().put(TransportReindexAction.REMOTE_CLUSTER_WHITELIST.getKey(), "127.0.0.1:9200").build();
        AutoCreateIndex autoCreateIndex = new AutoCreateIndex(
            settings,
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            indexResolver,
            EmptySystemIndices.INSTANCE
        );

        ProjectId projectId = randomUniqueProjectId();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);
        ProjectResolver projectResolver = TestProjectResolvers.singleProject(projectId);
        ReindexValidator validator = new ReindexValidator(settings, clusterService, indexResolver, projectResolver, autoCreateIndex);

        ReindexRequest request = new ReindexRequest();
        request.setSourceIndices("source-index");
        request.setDestIndex("dest-index");
        request.getSearchRequest().indicesOptions(SearchRequest.DEFAULT_INDICES_OPTIONS);
        request.getSearchRequest().setProjectRouting("_alias:linked");
        request.setRemoteInfo(
            new RemoteInfo(
                "http",
                "127.0.0.1",
                9200,
                null,
                new BytesArray("{\"match_all\":{}}"),
                null,
                null,
                Map.of(),
                RemoteInfo.DEFAULT_SOCKET_TIMEOUT,
                RemoteInfo.DEFAULT_CONNECT_TIMEOUT
            )
        );

        try {
            validator.initialValidation(request);
        } catch (Exception e) {
            fail(e, "Expected no exception, but got " + e.getMessage());
        }
    }

    public void testRejectRoutingInSliceEnabledDestination() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        request.getDestination().routing("keep");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(
            e.getMessage(),
            containsString(
                "[routing] is not allowed in [dest] when ["
                    + IndexSettings.SLICE_ENABLED.getKey()
                    + "] is true for destination [dest-index]"
            )
        );
    }

    public void testRequireSliceInSliceEnabledDestination() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is required in [dest]"));
    }

    public void testRequireSliceInExistingDateMathDestination() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("<dest-index>");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is required in [dest]"));
    }

    public void testAllowOmittedSliceInSliceEnabledDestinationWhenSourceIsSliceMode() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        // Reading in slice mode lets an omitted destination [slice] preserve the source slice on each document.
        request.getSearchRequest().searchSlice("tenant-a");

        validator.initialValidation(request);
    }

    public void testAllowOmittedSliceInSliceEnabledDestinationWhenSourceIsSliceEnabled() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithSliceEnabledSourceAndDestination());
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");

        // Reading a slice-enabled source without a slice reads every slice, and each document keeps its own.
        validator.initialValidation(request);
    }

    /**
     * A search of a slice-enabled index must name its slices; reindex is the exception that reads every slice. The validator marks
     * the source as read in slice mode with unrestricted routing, which the search path accepts as the internal every-slice read.
     */
    public void testSliceEnabledSourceWithoutSliceIsMarkedAsReadingEverySlice() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithSliceEnabledSourceAndDestination());
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");

        validator.initialValidation(request);
        assertTrue(request.getSearchRequest().isRoutingFromSlice());
        assertNull(request.getSearchRequest().routing());
        assertNull(request.getSearchRequest().searchSlice());
    }

    public void testSourceWithoutSlicesIsNotMarkedAsReadingEverySlice() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(false));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");

        validator.initialValidation(request);
        assertFalse(request.getSearchRequest().isRoutingFromSlice());
        assertNull(request.getSearchRequest().routing());
    }

    /**
     * The indices of another cluster are not in this cluster state, so the validator cannot tell whether they are slice-enabled.
     */
    public void testSourceInAnotherClusterIsMarkedAsReadingEverySlice() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(false));
        ReindexRequest request = new ReindexRequest().setSourceIndices("other-cluster:source-index").setDestIndex("dest-index");

        validator.initialValidation(request);
        assertTrue(request.getSearchRequest().isRoutingFromSlice());
        assertNull(request.getSearchRequest().routing());
    }

    /**
     * Validation runs again for each worker of a parallel reindex, on a request that is already marked. The mark is not a slice,
     * so a destination that requires routing stays allowed when no index has slices.
     */
    public void testValidationIsRepeatableOnAMarkedSource() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithRoutingRequired(false, true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("other-cluster:source-index").setDestIndex("dest-index");

        validator.initialValidation(request);
        assertTrue(request.getSearchRequest().isRoutingFromSlice());
        validator.initialValidation(request);
    }

    public void testSourceSliceIsKeptWhenMarkingTheSource() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithSliceEnabledSourceAndDestination());
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        request.getSearchRequest().searchSlice("tenant-a");

        validator.initialValidation(request);
        assertEquals("tenant-a", request.getSearchRequest().searchSlice());
    }

    public void testMixedSourceIsMarkedAsReadingEverySliceWhenAllowed() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithMixedSourceIndices(false));
        // into a destination without slices the mix is allowed, and the slice-enabled source index is read in full
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index", "plain-index").setDestIndex("dest-index");

        validator.initialValidation(request);
        assertTrue(request.getSearchRequest().isRoutingFromSlice());
        assertNull(request.getSearchRequest().routing());
    }

    public void testRequireSliceInSliceEnabledDestinationWhenSourceMixesSliceEnabledAndOtherIndices() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithMixedSourceIndices(true));
        // the documents of the index without slices have no slice to keep, and the pattern is what finds that index
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index", "plain-*").setDestIndex("dest-index");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is required in [dest]"));
        assertThat(e.getMessage(), containsString("the source also targets indices without slices, whose documents have no slice to keep"));
        // a source expression is expanded before the source search is authorized, so the message must not name what it matched
        assertThat(e.getMessage(), not(containsString("plain-index")));
        assertThat(e.getMessage(), not(containsString("source-index")));
    }

    public void testAllowMixedSourceIntoSliceEnabledDestinationWhenAnotherMechanismSuppliesTheSlice() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithMixedSourceIndices(true));

        // a destination slice
        ReindexRequest withDestSlice = new ReindexRequest().setSourceIndices("source-index", "plain-index").setDestIndex("dest-index");
        withDestSlice.getDestination().routing("tenant-a").setRoutingFromSlice(true);
        validator.initialValidation(withDestSlice);

        // a script that may assign the slice
        ReindexRequest withScript = new ReindexRequest().setSourceIndices("source-index", "plain-index").setDestIndex("dest-index");
        withScript.setScript(new Script("ctx._slice = ctx._source.tenant"));
        validator.initialValidation(withScript);

        // a source slice, which skips the indices without slices
        ReindexRequest withSourceSlice = new ReindexRequest().setSourceIndices("source-index", "plain-index").setDestIndex("dest-index");
        withSourceSlice.getSearchRequest().searchSlice("tenant-a");
        validator.initialValidation(withSourceSlice);
    }

    public void testAllowMixedSourceIntoDestinationWithoutSlices() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithMixedSourceIndices(false));
        // the slices of the slice-enabled index are dropped and the others keep their routing, so nothing is left without a slice
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index", "plain-index").setDestIndex("dest-index");

        validator.initialValidation(request);
    }

    public void testRemoteSourceIsNotReadInSliceMode() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        Settings settings = Settings.builder().put(TransportReindexAction.REMOTE_CLUSTER_WHITELIST.getKey(), "127.0.0.1:9200").build();
        ReindexValidator validator = validatorWithProject(projectMetadataWithSliceEnabledSourceAndDestination(), settings);
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        // The remote cluster cannot be resolved here, so a local index with the same name must not make the source slice-enabled.
        request.setRemoteInfo(
            new RemoteInfo(
                "http",
                "127.0.0.1",
                9200,
                null,
                new BytesArray("{\"match_all\":{}}"),
                null,
                null,
                Map.of(),
                RemoteInfo.DEFAULT_SOCKET_TIMEOUT,
                RemoteInfo.DEFAULT_CONNECT_TIMEOUT
            )
        );

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is required in [dest]"));
    }

    public void testAllowOmittedSliceInSliceEnabledDestinationWhenScriptPresent() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        // A script may assign ctx._slice per document, so a static destination [_slice] is not required. Documents the script leaves
        // without a slice are rejected at index time by the slice-enabled destination.
        request.setScript(new Script("ctx._slice = ctx._source.tenant"));

        validator.initialValidation(request);
    }

    public void testAllowSliceInSliceEnabledDestination() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        request.getDestination().routing("s1").setRoutingFromSlice(true);

        validator.initialValidation(request);
    }

    public void testRejectSliceInSliceDisabledDestination() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationSliceSetting(false));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        request.getDestination().routing("s1").setRoutingFromSlice(true);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is not allowed in [dest]"));
    }

    public void testRequireSliceInSliceEnabledDestinationFromV1Template() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationV1TemplateSetting(true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-auto");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is required in [dest]"));
    }

    public void testRejectSliceInSliceDisabledDestinationFromV1Template() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexValidator validator = validatorWithProject(projectMetadataWithDestinationV1TemplateSetting(false));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-auto");
        request.getDestination().routing("s1").setRoutingFromSlice(true);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("[" + SliceIndexing.FIELD_NAME + "] is not allowed in [dest]"));
    }

    public void testRejectReindexFromRoutingRequiredSourceIntoDestinationSlice() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        // A non-slice source that requires routing must not be reindexed into a slice destination.
        ReindexValidator validator = validatorWithProject(projectMetadataWithRoutingRequired(true, false));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        request.getDestination().routing("tenant-a").setRoutingFromSlice(true);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("reindex from an index that requires [routing] is not supported"));
    }

    public void testRejectReindexFromSourceSliceIntoRoutingRequiredDestination() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        // A slice source must not be reindexed into a non-slice destination that requires routing.
        ReindexValidator validator = validatorWithProject(projectMetadataWithRoutingRequired(false, true));
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex("dest-index");
        request.getSearchRequest().searchSlice("tenant-a");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("reindex into destination [dest-index] that requires [routing] is not supported"));
    }

    /**
     * A data stream destination is judged by its current write backing index, also while it is marked for lazy rollover.
     */
    public void testRejectDataStreamWhoseBackingIndexRequiresRouting() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        IndexMetadata source = IndexMetadata.builder("source-index")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), true))
            .build();
        String streamName = "dest-stream";
        IndexMetadata backingIndex = IndexMetadata.builder(DataStream.getDefaultBackingIndexName(streamName, 1))
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .putMapping("{\"_routing\":{\"required\":true}}")
            .build();
        DataStream.DataStreamIndices backingIndices = DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backingIndex.getIndex()))
            .setRolloverOnWrite(randomBoolean())
            .build();
        DataStream stream = DataStream.builder(streamName, backingIndices).setGeneration(1).setAllowCustomRouting(true).build();
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(streamName))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate(false, true))
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomUniqueProjectId())
            .put(source, false)
            .put(backingIndex, false)
            .put(stream)
            .put("dest-template", template)
            .build();
        ReindexRequest request = new ReindexRequest().setSourceIndices("source-index").setDestIndex(streamName).setDestOpType("create");

        ReindexValidator validator = validatorWithProject(project);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validator.initialValidation(request));
        assertThat(e.getMessage(), containsString("reindex into destination [dest-stream] that requires [routing] is not supported"));
    }

    private ReindexValidator validatorWithProject(ProjectMetadata projectMetadata) {
        return validatorWithProject(projectMetadata, Settings.EMPTY);
    }

    private ReindexValidator validatorWithProject(ProjectMetadata projectMetadata, Settings settings) {
        IndexNameExpressionResolver indexResolver = TestIndexNameExpressionResolver.newInstance();
        AutoCreateIndex autoCreateIndex = new AutoCreateIndex(
            settings,
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            indexResolver,
            EmptySystemIndices.INSTANCE
        );
        return new ReindexValidator(
            settings,
            clusterService(projectMetadata),
            indexResolver,
            TestProjectResolvers.singleProject(projectMetadata.id()),
            autoCreateIndex
        );
    }

    private static ClusterService clusterService(ProjectMetadata projectMetadata) {
        ClusterService clusterService = mock(ClusterService.class);
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        when(clusterService.state()).thenReturn(clusterState);
        return clusterService;
    }

    private ProjectMetadata projectMetadataWithSliceEnabledSourceAndDestination() {
        ProjectMetadata.Builder project = ProjectMetadata.builder(randomUniqueProjectId());
        for (String name : new String[] { "source-index", "dest-index" }) {
            project.put(
                IndexMetadata.builder(name)
                    .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), true).build())
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build(),
                true
            );
        }
        return project.build();
    }

    /**
     * A slice-enabled {@code source-index}, an index without slices {@code plain-index} and a {@code dest-index}.
     */
    private ProjectMetadata projectMetadataWithMixedSourceIndices(boolean destinationSliceEnabled) {
        ProjectMetadata.Builder project = ProjectMetadata.builder(randomUniqueProjectId());
        for (var index : Map.of("source-index", true, "plain-index", false, "dest-index", destinationSliceEnabled).entrySet()) {
            project.put(
                IndexMetadata.builder(index.getKey())
                    .settings(
                        indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), index.getValue()).build()
                    )
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build(),
                true
            );
        }
        return project.build();
    }

    private ProjectMetadata projectMetadataWithDestinationSliceSetting(boolean destinationSliceEnabled) {
        return ProjectMetadata.builder(randomUniqueProjectId())
            .put(
                IndexMetadata.builder("source-index")
                    .settings(indexSettings(IndexVersion.current(), 1, 0))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build(),
                true
            )
            .put(
                IndexMetadata.builder("dest-index")
                    .settings(
                        indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), destinationSliceEnabled)
                            .build()
                    )
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build(),
                true
            )
            .build();
    }

    /**
     * Builds a project with a slice-enabled index on one side and a non-slice index that requires {@code routing} on the other, to
     * exercise the rule that slices and required-routing indices must not be mixed.
     *
     * @param sourceRequiresRouting when {@code true} the source is a non-slice index that requires routing and the destination is
     *                              slice-enabled; when {@code false} the source is slice-enabled and the destination is a non-slice index
     *                              that requires routing.
     */
    private ProjectMetadata projectMetadataWithRoutingRequired(boolean sourceRequiresRouting, boolean destRequiresRouting) {
        final String routingRequiredMapping = "{\"_routing\":{\"required\":true}}";
        IndexMetadata.Builder source = IndexMetadata.builder("source-index")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), sourceRequiresRouting == false)
                    .build()
            )
            .numberOfShards(1)
            .numberOfReplicas(0);
        if (sourceRequiresRouting) {
            source.putMapping(routingRequiredMapping);
        }
        IndexMetadata.Builder dest = IndexMetadata.builder("dest-index")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), destRequiresRouting == false).build()
            )
            .numberOfShards(1)
            .numberOfReplicas(0);
        if (destRequiresRouting) {
            dest.putMapping(routingRequiredMapping);
        }
        return ProjectMetadata.builder(randomUniqueProjectId()).put(source.build(), true).put(dest.build(), true).build();
    }

    private ProjectMetadata projectMetadataWithDestinationV1TemplateSetting(boolean destinationSliceEnabled) {
        return ProjectMetadata.builder(randomUniqueProjectId())
            .put(
                IndexMetadata.builder("source-index")
                    .settings(indexSettings(IndexVersion.current(), 1, 0))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build(),
                true
            )
            .put(
                IndexTemplateMetadata.builder("dest-template")
                    .patterns(List.of("dest-*"))
                    .settings(
                        indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SLICE_ENABLED.getKey(), destinationSliceEnabled)
                    )
            )
            .build();
    }
}
