/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.DatasetClosedException;
import org.elasticsearch.xpack.esql.datasources.datasource.CloseDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * {@code FROM DATASET(...)} read end to end on a cluster with <b>two</b> data nodes, which is what makes it a test
 * of the node stage rather than of the coordinator: on one data node the coordinator is the reading node. Every query
 * here is sent to a pinned coordinator, so a driver reported on the other node's name is a node that ran a read it did
 * not plan, from the request alone.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2, numClientNodes = 0, supportsDedicatedMasters = false)
public class InlineDatasetReadIT extends AbstractExternalDataSourceIT {

    private static final String DATA_SOURCE = "inline_ds";

    /** Where the function is not registered there is nothing here to read, and every query would be refused. */
    @Before
    public void requireTheFunction() {
        assumeTrue("requires the DATASET source function", EsqlCapabilities.Cap.DATASET_SOURCE_FUNCTION.isEnabled());
    }

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    /** Deterministic planner shapes, so the external source operator is reliably present in the profile. */
    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    /** Every query goes through one node, so "a driver ran elsewhere" means what it says. */
    @Override
    public EsqlQueryResponse run(EsqlQueryRequest request, TimeValue timeout) {
        try {
            return client(coordinator()).execute(EsqlQueryAction.INSTANCE, request).actionGet(timeout);
        } catch (ElasticsearchTimeoutException e) {
            throw new AssertionError("timeout", e);
        }
    }

    /**
     * The rows of every file behind the glob, read under a definition no registration ever saw, with at least one
     * split bound on the node that did not plan the query.
     */
    public void testInlineDefinitionReadsOnEveryDataNode() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());

        var request = syncEsqlQueryRequest("FROM DATASET(\"" + DATA_SOURCE + "\", \"" + glob(dir) + "\") | SORT a");
        request.profile(true);
        try (EsqlQueryResponse response = run(request, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of("a1"), List.of("a2"), List.of("b1"), List.of("c1"))));
            Set<String> readers = externalReadNodeNames(response);
            assertThat("the read must be distributed to prove the node stage ran", readers, hasSize(greaterThanOrEqualTo(2)));
            assertThat(readers, not(equalTo(Set.of(coordinator()))));
        }
    }

    /** The {@code {...}} form of the same definition is the same read. */
    public void testTheNamedValuesFormReadsTheSameRows() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());

        String definition = "{\"resource\": \"" + glob(dir) + "\"}";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM DATASET(\"" + DATA_SOURCE + "\", " + definition + ") | SORT a"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of("a1"), List.of("a2"), List.of("b1"), List.of("c1"))));
        }
    }

    /** A declared mapping is part of a definition, so an inline one declares a column's type the same way. */
    public void testADeclaredMappingInTheDefinitionIsHonoured() throws IOException {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("n.csv"), "a\n1\n2\n", StandardCharsets.UTF_8);
        registerDataSource(DATA_SOURCE, Map.of());

        String definition = "{\"resource\": \"" + glob(dir) + "\", \"mappings\": {\"properties\": {\"a\": {\"type\": \"keyword\"}}}}";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM DATASET(\"" + DATA_SOURCE + "\", " + definition + ") | SORT a"))) {
            assertThat(response.columns().get(0).type().esType(), equalTo("keyword"));
            assertThat(getValuesList(response), equalTo(List.of(List.of("1"), List.of("2"))));
        }
    }

    /** A data source nobody registered is not a door into the node's default credentials. */
    public void testAnUnregisteredDataSourceIsRefused() throws IOException {
        Path dir = csvFixture();

        Exception e = expectThrows(
            Exception.class,
            () -> run(syncEsqlQueryRequest("FROM DATASET(\"nobody_registered_this\", \"" + glob(dir) + "\")")).close()
        );
        assertThat(e.getMessage(), containsString("unknown data source [nobody_registered_this]"));
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    /**
     * Closing a data source stops every read through it, including one whose dataset is written in the query, and the
     * refusal is the one a closed registered dataset gets, raised while planning, before any node is asked to read.
     */
    public void testAClosedDataSourceIsRefused() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());
        assertAcked(
            client().execute(
                CloseDataSourceAction.INSTANCE,
                new CloseDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { DATA_SOURCE })
            )
        );

        Exception e = expectThrows(
            DatasetClosedException.class,
            () -> run(syncEsqlQueryRequest("FROM DATASET(\"" + DATA_SOURCE + "\", \"" + glob(dir) + "\")")).close()
        );
        assertThat(e.getMessage(), containsString("data source [" + DATA_SOURCE + "] is closed"));
    }

    /**
     * The definition goes through the request a registration would have made, so a field of the wrong type is
     * refused by that request's own parse rather than by anything written for this path. {@code description} is
     * declared as a string.
     */
    public void testADefinitionFieldOfTheWrongTypeIsRefused() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());

        String definition = "{\"resource\": \"" + glob(dir) + "\", \"description\": 1}";
        Exception e = expectThrows(
            Exception.class,
            () -> run(syncEsqlQueryRequest("FROM DATASET(\"" + DATA_SOURCE + "\", " + definition + ")")).close()
        );
        assertThat(e.getMessage(), containsString("description"));
    }

    /** An inline read sits in a source list beside an index pattern, as a registered dataset does. */
    public void testItReadsBesideAnIndex() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());
        createIndex("inline_idx");
        client().prepareIndex("inline_idx").setId("1").setSource("a", "idx1").get();
        client().admin().indices().prepareRefresh("inline_idx").get();

        String query = "FROM inline_idx, DATASET(\"" + DATA_SOURCE + "\", \"" + glob(dir) + "\") | STATS c = COUNT(*)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query))) {
            assertThat(((Number) getValuesList(response).get(0).get(0)).longValue(), equalTo(5L));
        }
    }

    /**
     * The same beside an index <i>pattern</i> rather than a concrete name, which is the form the facility is meant
     * to serve: {@code FROM foo, bar*, DATASET(...)}. A pattern is expanded by index resolution rather than looked up
     * by name, so it is a different route to the same heterogeneous source list, and the two indices prove the pattern
     * expanded rather than matching one by luck.
     */
    public void testItReadsBesideAnIndexPattern() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());
        for (String index : List.of("inline_pat_1", "inline_pat_2")) {
            createIndex(index);
            client().prepareIndex(index).setId("1").setSource("a", index).get();
        }
        client().admin().indices().prepareRefresh("inline_pat_1", "inline_pat_2").get();

        String query = "FROM inline_pat_*, DATASET(\"" + DATA_SOURCE + "\", \"" + glob(dir) + "\") | STATS c = COUNT(*)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query))) {
            assertThat(((Number) getValuesList(response).get(0).get(0)).longValue(), equalTo(6L));
        }
    }

    /**
     * {@code _name} is the registered dataset's name on the {@code FROM <dataset>} path and NULL here, because a
     * dataset the query defines has no name to report. Pinned so the difference is a decision rather than a
     * discovery.
     */
    public void testTheReadHasNoDatasetNameToReport() throws IOException {
        Path dir = csvFixture();
        registerDataSource(DATA_SOURCE, Map.of());

        String query = "FROM DATASET(\"" + DATA_SOURCE + "\", \"" + glob(dir) + "\") METADATA _name | KEEP _name | LIMIT 1";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(Collections.singletonList(null))));
        }
    }

    /** Four rows over three files, so the splits can be spread over both data nodes. */
    private Path csvFixture() throws IOException {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.csv"), "a\na1\na2\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("b.csv"), "a\nb1\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("c.csv"), "a\nc1\n", StandardCharsets.UTF_8);
        return dir;
    }

    private static String glob(Path dir) {
        return StoragePath.fileUri(dir) + "/*.csv";
    }

    private String coordinator() {
        return internalCluster().getMasterName();
    }

    /** The node names of the drivers that actually ran an external read. */
    private static Set<String> externalReadNodeNames(EsqlQueryResponse response) {
        assertThat(response.profile(), notNullValue());
        Set<String> names = new LinkedHashSet<>();
        for (var driver : response.profile().drivers()) {
            for (var op : driver.operators()) {
                if (op.status() instanceof AsyncExternalSourceOperator.Status) {
                    names.add(driver.nodeName());
                }
            }
        }
        return names;
    }
}
