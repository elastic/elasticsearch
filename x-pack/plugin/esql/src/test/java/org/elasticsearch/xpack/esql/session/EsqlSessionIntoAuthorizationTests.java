/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.cluster.metadata.ViewMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.into.IntoDestinationAuthorizer;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * What {@link EsqlSession#authorizeIntoDestinations} asks the authorizer, and the plan it hands on. That the authorization comes
 * before anything is reported about the destination, and the privilege rules themselves, are tested by {@code EsqlSecurityIntoIT}
 * and {@code IntoDestinationAuthorizerTests}.
 */
public class EsqlSessionIntoAuthorizationTests extends ESTestCase {
    private static final String EXISTING = "existing";
    private static final String DATE_MATH_RESOLVED = "logs-2026.01.01";

    private final List<String> asked = new ArrayList<>();
    /** The destinations that the authorizer was told the write would create. */
    private final List<String> created = new ArrayList<>();

    @Before
    public void requiresIntoCommand() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
    }

    public void testMissingDestinationIsAnErrorForAnAuthorizedCaller() {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> authorize(grantingAuthorizer(), "ROW x = 1 | INTO nothing")
        );
        assertThat(e.status(), equalTo(RestStatus.NOT_FOUND));
        assertThat(e.getMessage(), containsString("INTO destination [nothing] does not exist"));
        assertThat("the caller is authorized before being told", asked, contains("nothing"));
    }

    /** Whether a destination exists is only for a caller who may write to it. */
    public void testDeniedCallerIsNotToldThatADestinationDoesNotExist() {
        IntoDestinationAuthorizer denying = (destination, createsDestination, listener) -> listener.onFailure(
            new ElasticsearchSecurityException("denied", RestStatus.FORBIDDEN)
        );
        ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> authorize(denying, "ROW x = 1 | INTO nothing")
        );
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
    }

    /** An EXPLAIN never writes, so a destination that is not there yet is fine, but the caller is still authorized. */
    public void testExplainDoesNotNeedTheDestinationToExist() throws Exception {
        authorize(grantingAuthorizer(), "ROW x = 1 | INTO nothing", false);
        assertThat(asked, contains("nothing"));
    }

    /** A view or a dataset is not something a bulk can write to, and a caller who may write to its name must not learn that it exists. */
    public void testViewsAndDatasetsAreNotExistingDestinations() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(index(EXISTING), false)
            .putCustom(ViewMetadata.TYPE, new ViewMetadata(Map.of("a-view", new View("a-view", "FROM existing"))))
            .putCustom(
                DatasetMetadata.TYPE,
                new DatasetMetadata(Map.of("a-dataset", new Dataset("a-dataset", new DataSourceReference("ds"), "*", null, Map.of())))
            )
            .build();
        for (String name : List.of("a-view", "a-dataset", "nothing")) {
            ElasticsearchStatusException e = expectThrows(
                ElasticsearchStatusException.class,
                () -> authorize(grantingAuthorizer(), "ROW x = 1 | INTO " + name, true, project)
            );
            assertThat(name, e.status(), equalTo(RestStatus.NOT_FOUND));
            assertThat(name, e.getMessage(), containsString("INTO destination [" + name + "] does not exist"));
        }
    }

    /**
     * An alias is something a bulk can write to. Whether it has a write index is not for this check to say: that fails later, at the
     * checks of the write.
     */
    public void testAnAliasIsAnExistingDestination() throws Exception {
        IndexMetadata aliased = IndexMetadata.builder(index(EXISTING)).putAlias(AliasMetadata.builder("an-alias").writeIndex(true)).build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(aliased, true).build();

        assertAnExistingDestination(project, "an-alias");
    }

    public void testADataStreamIsAnExistingDestination() throws Exception {
        IndexMetadata backing = index(".ds-a-data-stream-000001");
        DataStream dataStream = DataStream.builder("a-data-stream", List.of(backing.getIndex())).build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(backing, true).put(dataStream).build();

        assertAnExistingDestination(project, "a-data-stream");
    }

    public void testDestinationIsAuthorizedByItsResolvedNameAndTheResolvedNameReplacesTheTypedOne() throws Exception {
        // A fixed date, as now/d could roll over to the next day between the name and the query
        String query = "ROW x = 1 | INTO \"<logs-{2026.01.01||/d}>\" WITH {\"refresh\": false}";
        LogicalPlan authorized = authorize(grantingAuthorizer(), query);

        assertThat(asked, contains(DATE_MATH_RESOLVED));
        // Everything after this, on whichever node, writes to the name that was authorized
        Into into = authorized.collect(Into.class).getFirst();
        assertThat(into.destination(), equalTo(DATE_MATH_RESOLVED));
        assertThat(
            "the options survive the new name",
            into.options(),
            equalTo(TEST_PARSER.parseQuery(query).collect(Into.class).getFirst().options())
        );
    }

    public void testMissingDestinationThatATemplateMatchesIsAuthorizedToBeCreated() throws Exception {
        authorize(grantingAuthorizer(), "ROW x = 1 | INTO logs-ip", true, projectWithTemplate("logs-*"));

        assertThat(asked, contains("logs-ip"));
        assertThat("the caller needs the privileges that create it", created, contains("logs-ip"));
    }

    public void testExistingDestinationIsNotAuthorizedToBeCreated() throws Exception {
        authorize(grantingAuthorizer(), "ROW x = 1 | INTO " + EXISTING, true, projectWithTemplate(EXISTING + "*"));

        assertThat(asked, contains(EXISTING));
        assertThat(created, empty());
    }

    public void testMissingDestinationThatNoTemplateMatchesIsNotFoundAfterTheAuthorization() {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> authorize(grantingAuthorizer(), "ROW x = 1 | INTO elsewhere", true, projectWithTemplate("logs-*"))
        );
        assertThat(e.status(), equalTo(RestStatus.NOT_FOUND));
        assertThat(e.getMessage(), containsString("INTO destination [elsewhere] does not exist and no index template matches it"));
        assertThat(created, empty());
    }

    /** A caller who may write but not create gets the denial of the creation, before anything is read. */
    public void testCallerWhoMayNotCreateTheDestinationIsDenied() {
        IntoDestinationAuthorizer denyingCreation = (destination, createsDestination, listener) -> {
            if (createsDestination) {
                listener.onFailure(new ElasticsearchSecurityException("may not create", RestStatus.FORBIDDEN));
            } else {
                listener.onResponse(null);
            }
        };
        ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> authorize(denyingCreation, "ROW x = 1 | INTO logs-ip", true, projectWithTemplate("logs-*"))
        );
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
    }

    /** The template is matched against the name that the date math resolves to, which is also the name that is authorized. */
    public void testDateMathDestinationIsMatchedToATemplateByItsResolvedName() throws Exception {
        LogicalPlan authorized = authorize(
            grantingAuthorizer(),
            "ROW x = 1 | INTO \"<logs-{2026.01.01||/d}>\"",
            true,
            projectWithTemplate("logs-*")
        );

        assertThat(created, contains(DATE_MATH_RESOLVED));
        assertThat(authorized.collect(Into.class).getFirst().destination(), equalTo(DATE_MATH_RESOLVED));
    }

    /** An EXPLAIN never writes, so it creates nothing and needs no privilege for it. */
    public void testExplainDoesNotAuthorizeTheCreation() throws Exception {
        authorize(grantingAuthorizer(), "ROW x = 1 | INTO logs-ip", false, projectWithTemplate("logs-*"));

        assertThat(asked, contains("logs-ip"));
        assertThat(created, empty());
    }

    /** A view is not something a bulk creates or writes to, so a template that matches its name does not make it a destination. */
    public void testViewThatATemplateMatchesIsStillNotADestination() {
        ProjectMetadata project = ProjectMetadata.builder(projectWithTemplate("a-*"))
            .putCustom(ViewMetadata.TYPE, new ViewMetadata(Map.of("a-view", new View("a-view", "FROM existing"))))
            .build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> authorize(grantingAuthorizer(), "ROW x = 1 | INTO a-view", true, project)
        );
        assertThat(e.status(), equalTo(RestStatus.NOT_FOUND));
        assertThat(created, empty());
    }

    private static ProjectMetadata projectWithTemplate(String pattern) {
        return ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(index(EXISTING), false)
            .put("a-template", ComposableIndexTemplate.builder().indexPatterns(List.of(pattern)).build())
            .build();
    }

    private void assertAnExistingDestination(ProjectMetadata project, String name) throws Exception {
        authorize(grantingAuthorizer(), "ROW x = 1 | INTO " + name, true, project);
        assertThat(asked, contains(name));
    }

    private IntoDestinationAuthorizer grantingAuthorizer() {
        return (destination, createsDestination, listener) -> {
            asked.add(destination);
            if (createsDestination) {
                created.add(destination);
            }
            listener.onResponse(null);
        };
    }

    /** Authorizes the destination of the query, returning the plan that results, or throwing what the authorization failed with. */
    private static LogicalPlan authorize(IntoDestinationAuthorizer authorizer, String query) throws Exception {
        return authorize(authorizer, query, true);
    }

    private static LogicalPlan authorize(IntoDestinationAuthorizer authorizer, String query, boolean requireExisting) throws Exception {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(index(EXISTING), false)
            .put(index(DATE_MATH_RESOLVED), false)
            .build();
        return authorize(authorizer, query, requireExisting, project);
    }

    private static LogicalPlan authorize(
        IntoDestinationAuthorizer authorizer,
        String query,
        boolean requireExisting,
        ProjectMetadata project
    ) throws Exception {
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        EsqlSession.authorizeIntoDestinations(authorizer, TEST_PARSER.parseQuery(query), project, requireExisting, future);
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw (Exception) e.getCause();
        }
    }

    private static IndexMetadata index(String name) {
        return IndexMetadata.builder(name)
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }
}
