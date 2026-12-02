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

    private static Exception enrich(DatafeedProjectRoutingDiagnostics.Action action, String routing) {
        return DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject(
            "my-datafeed",
            routing,
            new NoMatchingProjectException(CAUSE_TEXT),
            action
        );
    }

    public void testEnrichWhenCauseIsNotNoMatchingProjectShouldReturnOriginalFailure() {
        RuntimeException failure = new RuntimeException("connection reset");
        assertThat(
            DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject(
                "df-1",
                "_alias:prod-*",
                failure,
                DatafeedProjectRoutingDiagnostics.Action.START
            ),
            sameInstance(failure)
        );
    }

    public void testEnrichWhenPreRunActionShouldUseActionVerb() {
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.START, "_alias:x").getMessage(),
            containsString("Cannot start datafeed [my-datafeed].")
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.PREVIEW, "_alias:x").getMessage(),
            containsString("Cannot preview datafeed [my-datafeed].")
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.CREATE, "_alias:x").getMessage(),
            containsString("Cannot create datafeed [my-datafeed].")
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.UPDATE, "_alias:x").getMessage(),
            containsString("Cannot update datafeed [my-datafeed].")
        );
        assertThat(enrich(DatafeedProjectRoutingDiagnostics.Action.START, "_alias:x").getMessage(), not(containsString("update")));
    }

    public void testEnrichWhenRoutingSetShouldNameRoutingAndCauseVerbatim() {
        Exception enriched = enrich(DatafeedProjectRoutingDiagnostics.Action.START, "_alias:nope");
        assertThat(enriched, instanceOf(NoMatchingProjectException.class));
        assertThat(
            enriched.getMessage(),
            equalTo(
                "Cannot start datafeed [my-datafeed]. project_routing [_alias:nope] matched no linked project ("
                    + CAUSE_TEXT
                    + "). Link the missing project in Elastic Cloud project settings or change project_routing to a linked alias, "
                    + "for example _origin for local-only scope."
            )
        );
        assertThat(enriched.getCause().getMessage(), equalTo(CAUSE_TEXT));
    }

    public void testEnrichWhenRoutingUnsetShouldNameTheProjectAndNotSayUnspecified() {
        Exception enriched = enrich(DatafeedProjectRoutingDiagnostics.Action.START, null);
        assertThat(
            enriched.getMessage(),
            equalTo(
                "Cannot start datafeed [my-datafeed]. A project named in the query or the indices does not match the search scope ("
                    + CAUSE_TEXT
                    + "). Link the missing project in Elastic Cloud project settings, "
                    + "correct the project name in the query or the indices, "
                    + "or for an ES|QL datafeed correct the project routing in the query."
            )
        );
        assertThat(enriched.getMessage(), not(containsString("unspecified")));
    }

    /** The missing project is named only through the cause text. This fails loudly if the core text stops carrying the project name. */
    public void testEnrichShouldIncludeCauseTextVerbatim() {
        for (DatafeedProjectRoutingDiagnostics.Action action : DatafeedProjectRoutingDiagnostics.Action.values()) {
            for (String routing : new String[] { null, "_alias:nope" }) {
                assertThat(enrich(action, routing).getMessage(), containsString("(" + CAUSE_TEXT + ")"));
            }
        }
    }

    /** The cause comes from the core resolver, so a core change that drops the alias from its message fails here. */
    public void testEnrichWhenCoreResolverRejectsFromPrefixShouldNameThePrefix() {
        NoMatchingProjectException coreFailure = expectThrows(
            NoMatchingProjectException.class,
            () -> CrossProjectIndexExpressionsRewriter.validateIndexExpressionWithoutRewrite(
                "remote1:logs",
                "origin",
                Set.of("origin"),
                null
            )
        );
        for (DatafeedProjectRoutingDiagnostics.Action action : DatafeedProjectRoutingDiagnostics.Action.values()) {
            Exception enriched = DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject("my-datafeed", null, coreFailure, action);
            assertThat(enriched.getMessage(), containsString("remote1"));
            assertThat(enriched.getMessage(), containsString(coreFailure.getMessage()));
        }
    }

    public void testEnrichWhenPreviewAndStartShouldDifferOnlyByVerb() {
        for (String routing : new String[] { null, "_alias:nope" }) {
            String start = enrich(DatafeedProjectRoutingDiagnostics.Action.START, routing).getMessage();
            String preview = enrich(DatafeedProjectRoutingDiagnostics.Action.PREVIEW, routing).getMessage();
            assertThat(preview, equalTo(start.replace("Cannot start", "Cannot preview")));
        }
    }

    public void testEnrichWhenRunShouldDescribeRunTimeFailure() {
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.RUN, "_alias:nope").getMessage(),
            equalTo(
                "Datafeed [my-datafeed] cannot search any project. project_routing [_alias:nope] matched no linked project at run time ("
                    + CAUSE_TEXT
                    + "). Link the missing project in Elastic Cloud project settings or change project_routing to an expression that "
                    + "matches a linked project, for example _origin for local-only scope."
            )
        );
        assertThat(
            enrich(DatafeedProjectRoutingDiagnostics.Action.RUN, null).getMessage(),
            equalTo(
                "Datafeed [my-datafeed] cannot search any project. A project named in the query or the indices does not match "
                    + "the search scope ("
                    + CAUSE_TEXT
                    + "). Link the missing project in Elastic Cloud project settings, "
                    + "correct the project name in the query or the indices, "
                    + "or for an ES|QL datafeed correct the project routing in the query."
            )
        );
    }

    public void testEnrichShouldNotContainSemicolons() {
        for (DatafeedProjectRoutingDiagnostics.Action action : DatafeedProjectRoutingDiagnostics.Action.values()) {
            for (String routing : new String[] { null, "_alias:nope" }) {
                assertThat(enrich(action, routing).getMessage(), not(containsString(";")));
            }
        }
    }
}
