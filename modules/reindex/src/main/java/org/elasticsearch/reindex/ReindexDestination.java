/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;

import java.util.List;

/**
 * What reindex needs to know about the index that its documents will be written to. The destination of a reindex request may name a
 * concrete index, an alias, a data stream or an index that does not exist yet, and reindex has to treat the documents according to the
 * index they end up in: it must not copy the source id into a time-series index, and it must give every document a slice when writing
 * to a slice-enabled index.
 * <p>
 * Request validation and execution share the lookup of write-index and template settings.
 *
 * @param writeIndex   the index that writes to the destination currently go to, or {@code null} if there is none yet and it will be
 *                     created from the templates matching the destination
 * @param indexMode    the index mode of the index that the documents will be written to
 * @param sliceEnabled whether {@link IndexSettings#SLICE_ENABLED} is set on the index that bulk checks the slice of the documents
 *                     against
 */
record ReindexDestination(@Nullable IndexMetadata writeIndex, IndexMode indexMode, boolean sliceEnabled) {

    /**
     * Resolves the destination of a reindex request against the given project. An existing destination is described by the settings of
     * its write index, and one that will be created by the first write is described by the settings of the templates that match it.
     * <p>
     * A data stream that is marked for lazy rollover is in between. The first bulk request rolls it over before it writes, so the
     * documents land in a backing index that is created from the current template and not in the write index that exists now. The id
     * has to suit that new index, so the index mode comes from the template. The slice setting still comes from the current write
     * index, because bulk checks the slice of every document against it before it rolls the data stream over. A request that fails
     * that check is rejected without rolling over, so it would fail the same way on every retry.
     *
     * @param destination the name used to look up an existing index, alias or data stream, and to match templates
     */
    static ReindexDestination resolve(ProjectMetadata projectMetadata, String destination) {
        final IndexAbstraction target = projectMetadata.getIndicesLookup().get(destination);
        final IndexMetadata writeIndex = writeIndex(projectMetadata, target);
        final Settings template = composableTemplateSettings(projectMetadata, destination);
        if (writeIndex != null) {
            final Settings settings = writeIndex.getSettings();
            final boolean awaitingLazyRollover = target instanceof DataStream dataStream && dataStream.rolloverOnWrite();
            final IndexMode indexMode = awaitingLazyRollover ? templateIndexMode(template) : IndexSettings.MODE.get(settings);
            return new ReindexDestination(writeIndex, indexMode, IndexSettings.SLICE_ENABLED.get(settings));
        }
        if (template != null) {
            return new ReindexDestination(null, templateIndexMode(template), IndexSettings.SLICE_ENABLED.get(template));
        }
        final List<IndexTemplateMetadata> legacyTemplates = MetadataIndexTemplateService.findV1Templates(
            projectMetadata,
            destination,
            null
        );
        final boolean sliceEnabled = legacyTemplates.isEmpty() == false
            && IndexSettings.SLICE_ENABLED.get(MetadataIndexTemplateService.resolveSettings(legacyTemplates));
        return new ReindexDestination(null, templateIndexMode(null), sliceEnabled);
    }

    /**
     * The index that writes to the target currently go to, so that an alias or a data stream is judged by its write index rather than
     * by its own name, or {@code null} if there is no such index.
     */
    @Nullable
    private static IndexMetadata writeIndex(ProjectMetadata projectMetadata, @Nullable IndexAbstraction target) {
        if (target == null) {
            return null;
        }
        final Index writeIndex = target.getWriteIndex();
        return writeIndex == null ? null : projectMetadata.index(writeIndex);
    }

    /**
     * The settings of the composable template that an index created for the destination would get, or {@code null} if none matches.
     */
    @Nullable
    private static Settings composableTemplateSettings(ProjectMetadata projectMetadata, String destination) {
        final String template = MetadataIndexTemplateService.findV2Template(projectMetadata, destination, false);
        return template == null ? null : MetadataIndexTemplateService.resolveSettings(projectMetadata, template);
    }

    /**
     * The index mode of an index that is created from the given composable template settings. The index mode is only read from
     * composable templates, so a destination that matches none, or only legacy templates, is treated as standard.
     */
    private static IndexMode templateIndexMode(@Nullable Settings composableTemplateSettings) {
        if (composableTemplateSettings == null) {
            return IndexMode.STANDARD;
        }
        // We retrieve the index mode without performing any validation because the template has already been validated
        return IndexMode.fromIndexSettingsWithoutValidation(composableTemplateSettings);
    }
}
