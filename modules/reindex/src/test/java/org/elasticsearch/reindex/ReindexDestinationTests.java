/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests which index, and which of its settings, a reindex destination resolves to.
 */
public class ReindexDestinationTests extends ESTestCase {

    public void testUnknownDestinationIsStandardWithoutSlices() {
        final ReindexDestination destination = ReindexDestination.resolve(project().build(), "dest");
        assertThat(destination.writeIndex(), nullValue());
        assertThat(destination.indexMode(), equalTo(IndexMode.STANDARD));
        assertThat(destination.sliceEnabled(), is(false));
    }

    public void testConcreteIndex() {
        final IndexMetadata index = index("dest", tsdbSettings());
        final ReindexDestination destination = ReindexDestination.resolve(project().put(index, false).build(), "dest");
        assertThat(destination.writeIndex(), equalTo(index));
        assertThat(destination.indexMode(), equalTo(IndexMode.TIME_SERIES));
        assertThat(destination.sliceEnabled(), is(false));
    }

    /**
     * An alias is described by its write index, and never by the templates that happen to match the alias name.
     */
    public void testAliasResolvesToWriteIndex() {
        assumeTrue("slice feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        final IndexMetadata readIndex = IndexMetadata.builder(index("read_index", Settings.builder()))
            .putAlias(AliasMetadata.builder("dest").writeIndex(false))
            .build();
        final IndexMetadata writeIndex = IndexMetadata.builder(index("write_index", sliceSettings()))
            .putAlias(AliasMetadata.builder("dest").writeIndex(true))
            .build();
        final ProjectMetadata project = project().put(readIndex, false)
            .put(writeIndex, false)
            .put("t", composableTemplate("dest", tsdbSettings()))
            .build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "dest");
        assertThat(destination.writeIndex(), equalTo(writeIndex));
        assertThat(destination.indexMode(), equalTo(IndexMode.STANDARD));
        assertThat(destination.sliceEnabled(), is(true));
    }

    public void testDataStreamResolvesToWriteBackingIndex() {
        final IndexMetadata backingIndex = index(DataStream.getDefaultBackingIndexName("dest", 1), tsdbSettings());
        final ProjectMetadata project = project().put(backingIndex, false)
            .put(dataStream("dest", backingIndex, false))
            .put("t", dataStreamTemplate("dest", Settings.builder()))
            .build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "dest");
        assertThat(destination.writeIndex(), equalTo(backingIndex));
        assertThat(destination.indexMode(), equalTo(IndexMode.TIME_SERIES));
    }

    /**
     * The first write to a data stream that is marked for lazy rollover creates a new backing index from the template, so the index
     * mode comes from the template. Bulk checks the slices against the current write index before it rolls over though, so the slice
     * setting still comes from that index.
     */
    public void testDataStreamAwaitingLazyRolloverTakesModeFromTemplateAndSlicesFromWriteIndex() {
        assumeTrue("slice feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        final IndexMetadata backingIndex = index(DataStream.getDefaultBackingIndexName("dest", 1), sliceSettings());
        final ProjectMetadata project = project().put(backingIndex, false)
            .put(dataStream("dest", backingIndex, true))
            .put("t", dataStreamTemplate("dest", tsdbSettings()))
            .build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "dest");
        assertThat(destination.writeIndex(), equalTo(backingIndex));
        assertThat(destination.indexMode(), equalTo(IndexMode.TIME_SERIES));
        assertThat(destination.sliceEnabled(), is(true));
    }

    public void testDataStreamAwaitingLazyRolloverWithoutTemplateIsStandard() {
        final IndexMetadata backingIndex = index(DataStream.getDefaultBackingIndexName("dest", 1), tsdbSettings());
        final ProjectMetadata project = project().put(backingIndex, false).put(dataStream("dest", backingIndex, true)).build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "dest");
        assertThat(destination.writeIndex(), equalTo(backingIndex));
        assertThat(destination.indexMode(), equalTo(IndexMode.STANDARD));
        assertThat(destination.sliceEnabled(), is(false));
    }

    public void testMissingIndexResolvesToComposableTemplate() {
        assumeTrue("slice feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        final ProjectMetadata project = project().put("t", composableTemplate("dest*", sliceSettings())).build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "dest");
        assertThat(destination.writeIndex(), nullValue());
        assertThat(destination.indexMode(), equalTo(IndexMode.STANDARD));
        assertThat(destination.sliceEnabled(), is(true));
    }

    /**
     * Legacy templates supply the slice setting, but the index mode is only read from composable templates.
     */
    public void testMissingIndexResolvesToLegacyTemplate() {
        assumeTrue("slice feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        final ProjectMetadata project = project().put(
            IndexTemplateMetadata.builder("t").patterns(List.of("dest*")).settings(sliceSettings().put(tsdbSettings().build()))
        ).build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "dest");
        assertThat(destination.writeIndex(), nullValue());
        assertThat(destination.indexMode(), equalTo(IndexMode.STANDARD));
        assertThat(destination.sliceEnabled(), is(true));
    }

    public void testDateMathResolvesToTheTemplateOfTheNamedIndex() {
        final ProjectMetadata project = project().put("t", composableTemplate("dest-*", tsdbSettings())).build();

        final ReindexDestination destination = ReindexDestination.resolve(project, "<dest-{2026.12.01||/d}>");
        assertThat(destination.writeIndex(), nullValue());
        assertThat(destination.indexMode(), equalTo(IndexMode.TIME_SERIES));
    }

    private static ProjectMetadata.Builder project() {
        return ProjectMetadata.builder(randomProjectIdOrDefault());
    }

    private static IndexMetadata index(String name, Settings.Builder settings) {
        return IndexMetadata.builder(name)
            .settings(settings.put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }

    private static DataStream dataStream(String name, IndexMetadata backingIndex, boolean lazyRollover) {
        return DataStream.builder(
            name,
            DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backingIndex.getIndex())).setRolloverOnWrite(lazyRollover).build()
        ).setGeneration(1).build();
    }

    private static ComposableIndexTemplate composableTemplate(String pattern, Settings.Builder settings) {
        return ComposableIndexTemplate.builder()
            .indexPatterns(List.of(pattern))
            .template(new Template(settings.build(), null, null))
            .build();
    }

    private static ComposableIndexTemplate dataStreamTemplate(String pattern, Settings.Builder settings) {
        return ComposableIndexTemplate.builder()
            .indexPatterns(List.of(pattern))
            .template(new Template(settings.build(), null, null))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .build();
    }

    private static Settings.Builder tsdbSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "foo");
    }

    private static Settings.Builder sliceSettings() {
        return Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), true);
    }
}
