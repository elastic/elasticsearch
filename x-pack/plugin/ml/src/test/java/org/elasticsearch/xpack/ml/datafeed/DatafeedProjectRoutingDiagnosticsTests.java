/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed;

import org.elasticsearch.search.crossproject.CrossProjectIndexExpressionsRewriter;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;
import org.elasticsearch.test.ESTestCase;

import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class DatafeedProjectRoutingDiagnosticsTests extends ESTestCase {

    private static final String CAUSE_TEXT = "No such project: [remote1]";

    private static Exception enrich(DatafeedProjectRoutingDiagnostics.Action action) {
        return enrich(action, new NoMatchingProjectException(CAUSE_TEXT));
    }

    private static Exception enrich(DatafeedProjectRoutingDiagnostics.Action action, NoMatchingProjectException cause) {
        return DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject("my-datafeed", cause, action);
    }

    public void testEnrichWhenCauseIsNotNoMatchingProjectShouldReturnOriginalFailure() {
        RuntimeException failure = new RuntimeException("connection reset");
        assertThat(
            DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject("df-1", failure, DatafeedProjectRoutingDiagnostics.Action.START),
            sameInstance(failure)
        );
    }

    public void testEnrichWhenPreRunActionShouldUseActionVerb() {
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.START).getMessage(),
            containsString("Cannot start datafeed [my-datafeed].")
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.PREVIEW).getMessage(),
            containsString("Cannot preview datafeed [my-datafeed].")
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.CREATE).getMessage(),
            containsString("Cannot create datafeed [my-datafeed].")
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.UPDATE).getMessage(),
            containsString("Cannot update datafeed [my-datafeed].")
        );
        assertThat(enrich(DatafeedProjectRoutingDiagnostics.Action.START).getMessage(), not(containsString("update")));
    }

    public void testEnrichWhenCauseNamesAProjectShouldKeepTheCauseAndAdviseLinkingOrCorrectingTheName() {
        Exception enriched = enrich(DatafeedProjectRoutingDiagnostics.Action.START);
        assertThat(enriched, instanceOf(NoMatchingProjectException.class));
        assertThat(
            enriched.getMessage(),
            equalTo(
                "Cannot start datafeed [my-datafeed]. No project matches the search scope ("
                    + CAUSE_TEXT
                    + "). Link the missing project in Elastic Cloud project settings. "
                    + "Or correct the project name in the query or the indices."
            )
        );
        assertThat(enriched.getCause().getMessage(), equalTo(CAUSE_TEXT));
    }

    /** The routing suffix does not say whether the project is linked, so the message offers both linking and changing the routing. */
    public void testEnrichWhenCoreReasonCarriesRoutingShouldAdviseLinkingAndChangingTheRouting() {
        NoMatchingProjectException coreFailure = new NoMatchingProjectException("remote1", "_alias:other");
        String message = enrich(DatafeedProjectRoutingDiagnostics.Action.START, coreFailure).getMessage();
        assertThat(message, containsString("(No such project: [remote1] with project routing [_alias:other])"));
        assertThat(message, containsString("change the project routing so that it includes the project."));
        assertThat(message, containsString("Link the missing project in Elastic Cloud project settings."));
    }

    /** A missing qualifier in a non-empty scope: the message must not claim that the routing matched nothing. */
    public void testEnrichWhenCoreResolverRejectsMissingQualifierInNonEmptyScopeShouldNotBlameTheRouting() {
        NoMatchingProjectException coreFailure = expectThrows(
            NoMatchingProjectException.class,
            () -> CrossProjectIndexExpressionsRewriter.validateIndexExpressionWithoutRewrite(
                "remote1:logs",
                "origin",
                Set.of("origin", "linked"),
                "_alias:*"
            )
        );
        String message = enrich(DatafeedProjectRoutingDiagnostics.Action.PREVIEW, coreFailure).getMessage();
        assertThat(message, containsString("(" + coreFailure.getMessage() + ")"));
        assertThat(message, containsString("remote1"));
        assertThat(message, containsString("correct the project name in the query or the indices"));
        assertThat(message, not(containsString("matched no")));
        assertThat(message, not(containsString("Correct the project routing")));
    }

    /** An empty scope from a routing set inside the query: the datafeed field is unset and no project is named. */
    public void testEnrichWhenCoreResolverFindsEmptyScopeFromInQueryRoutingShouldAdviseCorrectingTheRouting() {
        NoMatchingProjectException coreFailure = expectThrows(
            NoMatchingProjectException.class,
            () -> CrossProjectIndexExpressionsRewriter.validateIndexExpressionWithoutRewrite("logs", null, Set.of(), "_alias:nope")
        );
        String message = enrich(DatafeedProjectRoutingDiagnostics.Action.START, coreFailure).getMessage();
        assertThat(message, containsString("no matching project after applying project routing [_alias:nope]"));
        assertThat(message, containsString("Correct the project routing that the search uses."));
        assertThat(message, not(containsString("named in the query")));
        assertThat(message, not(containsString("Link the missing project")));
        assertThat(message, not(containsString("FROM prefix")));
    }

    public void testEnrichWhenPreviewAndStartShouldDifferOnlyByVerb() {
        String start = enrich(DatafeedProjectRoutingDiagnostics.Action.START).getMessage();
        String preview = enrich(DatafeedProjectRoutingDiagnostics.Action.PREVIEW).getMessage();
        assertThat(preview, equalTo(start.replace("Cannot start", "Cannot preview")));
    }

    public void testEnrichWhenRunShouldDescribeRunTimeFailure() {
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.RUN).getMessage(),
            equalTo(
                "Datafeed [my-datafeed] search failed at run time. No project matches the search scope ("
                    + CAUSE_TEXT
                    + "). Link the missing project in Elastic Cloud project settings. "
                    + "Or correct the project name in the query or the indices."
            )
        );
    }

    public void testEnrichShouldNotContainSemicolons() {
        for (DatafeedProjectRoutingDiagnostics.Action action : DatafeedProjectRoutingDiagnostics.Action.values()) {
            assertThat(enrich(action).getMessage(), not(containsString(";")));
        }
    }
}
