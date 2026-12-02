/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;

/**
 * Actionable user-facing messages when {@code project_routing} fails to resolve linked projects.
 */
public final class DatafeedProjectRoutingDiagnostics {

    /** The operation that hit the missing project. It selects the verb of the message. */
    public enum Action {
        CREATE("create"),
        UPDATE("update"),
        PREVIEW("preview"),
        START("start"),
        RUN(null);

        private final String verb;

        Action(@Nullable String verb) {
            this.verb = verb;
        }
    }

    private DatafeedProjectRoutingDiagnostics() {}

    /**
     * Wraps a {@link NoMatchingProjectException} in an actionable message. The cause message is included verbatim because it names the
     * missing project, which is the only way the message names the missing project when no project_routing is set.
     */
    public static Exception enrichIfNoMatchingProject(
        String datafeedId,
        @Nullable String projectRouting,
        Exception failure,
        Action action
    ) {
        Throwable unwrapped = ExceptionsHelper.unwrap(failure, NoMatchingProjectException.class);
        if (unwrapped instanceof NoMatchingProjectException noMatchingProject) {
            NoMatchingProjectException enriched = new NoMatchingProjectException(
                formatMessage(datafeedId, projectRouting, noMatchingProject, action)
            );
            enriched.initCause(noMatchingProject);
            return enriched;
        }
        return failure;
    }

    private static String formatMessage(
        String datafeedId,
        @Nullable String projectRouting,
        NoMatchingProjectException cause,
        Action action
    ) {
        boolean run = action == Action.RUN;
        StringBuilder message = new StringBuilder();
        if (run) {
            message.append("Datafeed [").append(datafeedId).append("] cannot search any project. ");
        } else {
            message.append("Cannot ").append(action.verb).append(" datafeed [").append(datafeedId).append("]. ");
        }
        if (projectRouting == null) {
            message.append("A project named in the query or the indices does not match the search scope (")
                .append(cause.getMessage())
                .append(
                    "). Link the missing project in Elastic Cloud project settings, "
                        + "correct the project name in the query or the indices, "
                        + "or for an ES|QL datafeed correct the project routing in the query."
                );
        } else {
            message.append("project_routing [").append(projectRouting).append("] matched no linked project");
            if (run) {
                message.append(" at run time");
            }
            message.append(" (").append(cause.getMessage()).append("). Link the missing project in Elastic Cloud project settings or ");
            message.append(
                run
                    ? "change project_routing to an expression that matches a linked project, for example _origin for local-only scope."
                    : "change project_routing to a linked alias, for example _origin for local-only scope."
            );
        }
        return message.toString();
    }
}
