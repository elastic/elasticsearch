/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;
import java.util.Map;

/**
 * Results from running a chunk of ESQL.
 *
 * @param schema               "Schema" of the {@link Attribute}s that are produced by the {@link LogicalPlan}
 *                             that was run. Each {@link Page} contains a {@link Block} of values for each
 *                             attribute in this list.
 * @param pages                Actual values produced by running the ESQL.
 * @param attributeMetadata    attribute metadata to return with response
 * @param configuration        The configuration used during the execution of this query.
 * @param completionInfo       Information collected from drivers after they've been completed.
 * @param executionInfo        Metadata about the execution of this query. Used for cross cluster queries.
 * @param approximationApplied Tri-state: null when query approximation was not requested (field omitted from the response),
 *                             otherwise whether approximation was actually applied for the query.
 */
public record Result(
    List<Attribute> schema,
    List<Page> pages,
    Map<NameId, Map<String, Object>> attributeMetadata,
    Configuration configuration,
    DriverCompletionInfo completionInfo,
    @Nullable EsqlExecutionInfo executionInfo,
    @Nullable Boolean approximationApplied
) {
    @Nullable
    public Map<String, Object> attributeMetadata(NameId name) {
        return attributeMetadata.get(name);
    }

    /**
     * Returns a copy whose peak memory is at least {@code peakMemoryBytes}.
     */
    public Result withPeakMemory(long peakMemoryBytes) {
        return new Result(
            schema,
            pages,
            attributeMetadata,
            configuration,
            completionInfo.withPeakMemory(peakMemoryBytes),
            executionInfo,
            approximationApplied
        );
    }
}
