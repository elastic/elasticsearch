/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;

/**
 * What the cluster state says about the destination of an {@code INTO}, for the parts of the command that behave differently for a
 * data stream than for a standalone index.
 */
public final class IntoDestinations {
    private IntoDestinations() {}

    /** The name the writer writes to: {@code destinationExpression} with any date math resolved. */
    public static String resolveName(String destinationExpression) {
        return IndexNameExpressionResolver.resolveDateMathExpression(destinationExpression);
    }

    /** A data stream, an alias of one, one of its backing indices, or a missing name a data stream template matches. */
    public static boolean writesToDataStream(ProjectMetadata project, String destinationExpression) {
        String destination = resolveName(destinationExpression);
        IndexAbstraction abstraction = project.getIndicesLookup().get(destination);
        if (abstraction == null) {
            String template = MetadataIndexTemplateService.findV2Template(project, destination, false);
            return template != null && project.templatesV2().get(template).getDataStreamTemplate() != null;
        }
        return abstraction.isDataStreamRelated() || abstraction.getParentDataStream() != null;
    }
}
