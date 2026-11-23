/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;

import java.util.List;

/**
 * How an {@code INTO} destination name resolves against the cluster metadata. The planning-time mapping check, the
 * coordinator's destination checks and the writer must all agree on what a destination is, since each of them decides
 * something about the same write. Having them share this one lookup keeps them from drifting apart.
 */
public sealed interface IntoDestination {

    /** An existing index, alias or data stream. */
    record Existing(IndexAbstraction abstraction) implements IntoDestination {}

    /** A missing name that the composable template {@code templateName} would create. */
    record ComposableTemplate(String templateName) implements IntoDestination {}

    /** A missing name that the legacy templates {@code templates}, by descending order, would create. */
    record LegacyTemplates(List<IndexTemplateMetadata> templates) implements IntoDestination {}

    /** A missing name that no template matches, so it is created with a default dynamic mapping. */
    record Unmatched() implements IntoDestination {}

    /** The name the writer writes to: {@code destinationExpression} with any date math resolved. */
    static String resolveName(String destinationExpression) {
        return IndexNameExpressionResolver.resolveDateMathExpression(destinationExpression);
    }

    /** What the already resolved {@code name} refers to. */
    static IntoDestination find(ProjectMetadata project, String name) {
        IndexAbstraction abstraction = project.getIndicesLookup().get(name);
        if (abstraction != null) {
            return new Existing(abstraction);
        }
        String composable = MetadataIndexTemplateService.findV2Template(project, name, false);
        if (composable != null) {
            return new ComposableTemplate(composable);
        }
        List<IndexTemplateMetadata> legacy = MetadataIndexTemplateService.findV1Templates(project, name, false);
        return legacy.isEmpty() ? new Unmatched() : new LegacyTemplates(legacy);
    }
}
