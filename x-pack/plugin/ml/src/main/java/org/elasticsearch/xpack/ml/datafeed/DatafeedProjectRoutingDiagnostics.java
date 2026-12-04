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
import org.elasticsearch.xpack.core.ml.job.messages.Messages;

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

    private static final String NAMED_PROJECT_REASON_PREFIX = "No such project:";

    private DatafeedProjectRoutingDiagnostics() {}

    /**
     * Wraps a {@link NoMatchingProjectException} in an actionable message that keeps the core reason. The remediation comes from the core
     * reason only, because the datafeed's stored project_routing does not say which routing the search applied.
     */
    public static Exception enrichIfNoMatchingProject(String datafeedId, Exception failure, Action action) {
        Throwable unwrapped = ExceptionsHelper.unwrap(failure, NoMatchingProjectException.class);
        if (unwrapped instanceof NoMatchingProjectException noMatchingProject) {
            NoMatchingProjectException enriched = new NoMatchingProjectException(formatMessage(datafeedId, noMatchingProject, action));
            enriched.initCause(noMatchingProject);
            return enriched;
        }
        return failure;
    }

    private static String formatMessage(String datafeedId, NoMatchingProjectException cause, Action action) {
        String opening = action == Action.RUN
            ? Messages.getMessage(Messages.DATAFEED_PROJECT_ROUTING_RUN_FAILED, datafeedId)
            : Messages.getMessage(Messages.DATAFEED_PROJECT_ROUTING_ACTION_FAILED, action.verb, datafeedId);
        String reason = Messages.getMessage(Messages.DATAFEED_PROJECT_ROUTING_NO_PROJECT_MATCHES, cause.getMessage());
        // The core resolver words a missing qualifier as "No such project: [alias]". Any other reason is an empty search scope.
        String remediation = cause.getMessage() != null && cause.getMessage().startsWith(NAMED_PROJECT_REASON_PREFIX)
            ? Messages.DATAFEED_PROJECT_ROUTING_LINK_MISSING_PROJECT
            : Messages.DATAFEED_PROJECT_ROUTING_CORRECT_ROUTING;
        return opening + " " + reason + " " + remediation;
    }
}
