/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Strings;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

/**
 * The memory limit for an intermediate result and the command or expression that needs it. The plan producing the
 * result can have a different source, such as the last command inside an {@code IN} subquery.
 */
public record SubPlanResultLimit(ByteSizeValue maxSize, Source origin) {

    /**
     * While collecting pages we know only a lower bound on the size of the result.
     */
    public String exceededMessage(long bytes, boolean stillCollecting) {
        String location = "";
        if (origin.lineNumber() > 0) {
            String view = origin.viewName() == null ? "" : " (in view [" + origin.viewName() + "])";
            location = "line " + origin.lineNumber() + ":" + origin.columnNumber() + view + ": ";
        }
        String operation = origin.text().isEmpty() ? "" : " for [" + Strings.truncateForError(origin.text()) + "]";
        return Strings.format(
            "%sThe intermediate results%s do not fit in memory. They require %s[%s], but [%s] limits them to [%s].",
            location,
            operation,
            stillCollecting ? "at least " : "",
            ByteSizeValue.ofBytes(bytes),
            PlannerSettings.INTERMEDIATE_LOCAL_RELATION_MAX_SIZE.getKey(),
            maxSize
        );
    }
}
