/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.apache.http.HttpStatus;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.MapMatcher;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.datasources.EsqlDataSourcesCapabilities;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class EsqlSecurityIT extends ESRestTestCase {
    protected static final String INDEX_PARTIAL_MAPPING = "index-partial-mapping";
    private static final String INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL = "index-dynamic-disabled";
    private static final String LOOKUP_INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL = "lookup-index-dynamic-disabled";
    private static final String INDEX_UNMAPPED_CONTAINER = "index-unmapped-container";
    private static final String INDEX_UNMAPPED_SOURCE = "index-unmapped-source";
    private static final String INDEX_FLATTENED_KEYS = "index-flattened-keys";
    private static final String INDEX_FULL_MAPPING = "index-full-mapping";
    /** The {@code _unmapped_fields} of the two {@link #INDEX_PARTIAL_MAPPING} documents for a user who may see all of them. */
    private static final Map<String, Object> PARTIAL_MAPPING_SALES = Map.of(
        "org",
        "sales",
        "salary",
        100000,
        "hire_date",
        "2024-01-01",
        "ip_addr",
        "10.0.0.1"
    );
    private static final Map<String, Object> PARTIAL_MAPPING_ENGINEERING = Map.of(
        "org",
        "engineering",
        "salary",
        200000,
        "hire_date",
        "2023-06-15",
        "ip_addr",
        "10.0.0.2"
    );
    private static final String SECURITY_IT_SHARED_DATASOURCE = "security_it_shared_ds";
    private static final String SECURITY_IT_OTHER_DATASOURCE = "other_tenant_ds";

    private static boolean securityItDatasourcesInitialized;

    @BeforeClass
    public static void resetSecurityItDatasourcesInitialized() {
        // reset this for the subclasses
        securityItDatasourcesInitialized = false;
    }

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        // Pinned so the data source and dataset authorization tests do not depend on the default, which is off on a
        // stateless release build.
        .setting(Federation.FEDERATION_ENABLED.getKey(), "true")
        // a reader that isn't renewed goes away within a test
        .setting("search.keep_alive_interval", "100ms")
        .rolesFile(Resource.fromClasspath("roles.yml"))
        .user("test-admin", "x-pack-test-password", "test-admin", true)
        .user("user1", "x-pack-test-password", "user1", false)
        .user("user2", "x-pack-test-password", "user2", false)
        .user("user3", "x-pack-test-password", "user3", false)
        .user("user_dataset_authorize_only", "x-pack-test-password", "user_dataset_authorize_only", false)
        .user("ds_repro_broad_reader", "x-pack-test-password", "ds_repro_broad_reader", false)
        .user("user4", "x-pack-test-password", "user4", false)
        .user("user5", "x-pack-test-password", "user5", false)
        .user("fls_cross_index_user", "x-pack-test-password", "fls_cross_index", false)
        .user("fls_user", "x-pack-test-password", "fls_user", false)
        .user("fls_alias_user", "x-pack-test-password", "fls_alias_user", false)
        .user("fls_partial_no_source_user", "x-pack-test-password", "fls_partial_no_source", false)
        .user("fls_per_index_access_user", "x-pack-test-password", "fls_partial_no_source,read_full_mapping", false)
        .user("fls_no_source_no_value_user", "x-pack-test-password", "fls_no_source_no_value_user", false)
        .user("fls_deny_value_org_user", "x-pack-test-password", "fls_deny_value_org_user", false)
        .user("fls_user2", "x-pack-test-password", "fls_user2", false)
        .user("fls_user2_alias", "x-pack-test-password", "fls_user2_alias", false)
        .user("fls_user3", "x-pack-test-password", "fls_user3", false)
        .user("fls_user3_alias", "x-pack-test-password", "fls_user3_alias", false)
        .user("fls_user4_1", "x-pack-test-password", "fls_user4_1", false)
        .user("fls_user4_1_alias", "x-pack-test-password", "fls_user4_1_alias", false)
        .user("dls_user", "x-pack-test-password", "dls_user", false)
        .user("eql_dls_user", "x-pack-test-password", "eql_dls_user", false)
        .user("eql_fls_user", "x-pack-test-password", "eql_fls_user", false)
        .user("dls_partial_mapping_user", "x-pack-test-password", "dls_partial_mapping", false)
        .user("dls_fls_partial_mapping_user", "x-pack-test-password", "dls_fls_partial_mapping", false)
        .user("dls_unmapped_load_all_user", "x-pack-test-password", "dls_unmapped_load_all", false)
        .user("fls_unmapped_load_all_grant_value_user", "x-pack-test-password", "fls_unmapped_load_all_grant_value", false)
        .user("fls_unmapped_load_all_grant_value_org_user", "x-pack-test-password", "fls_unmapped_load_all_grant_value_org", false)
        .user("fls_unmapped_load_all_except_ssn_user", "x-pack-test-password", "fls_unmapped_load_all_except_ssn", false)
        .user("fls_unmapped_load_all_except_org_user", "x-pack-test-password", "fls_unmapped_load_all_except_org", false)
        .user(
            "fls_unmapped_load_all_per_index_access_user",
            "x-pack-test-password",
            "fls_unmapped_load_all_no_source,read_full_mapping",
            false
        )
        .user("fls_unmapped_load_all_lookup_join_user", "x-pack-test-password", "read_unmapped_load_all,fls_user2", false)
        .user("fls_unmapped_container_user", "x-pack-test-password", "fls_unmapped_container_except_k", false)
        .user("fls_flattened_key_user", "x-pack-test-password", "fls_flattened_except_key", false)
        .user("lookup_unmapped_load_all_user", "x-pack-test-password", "read_unmapped_load_all,read_lookup_unmapped_load_all", false)
        .user(
            "fls_lookup_unmapped_load_all_user",
            "x-pack-test-password",
            "read_unmapped_load_all,fls_lookup_unmapped_load_all_deny_secret",
            false
        )
        .user("metadata1_read2", "x-pack-test-password", "metadata1_read2", false)
        .user("metadata1_alias_read2", "x-pack-test-password", "metadata1_alias_read2", false)
        .user("alias_user1", "x-pack-test-password", "alias_user1", false)
        .user("alias_user2", "x-pack-test-password", "alias_user2", false)
        .user("alias_and_index_user", "x-pack-test-password", "alias_and_index_user", false)
        .user("alerts_alias_user", "x-pack-test-password", "alerts_alias_user", false)
        .user("alias_view_user", "x-pack-test-password", "alias_view_user", false)
        .user("ts_alias_user", "x-pack-test-password", "ts_alias_user", false)
        .user("failure_store_user", "x-pack-test-password", "failure_store_user", false)
        .user("logs_foo_all", "x-pack-test-password", "logs_foo_all", false)
        .user("logs_foo_16_only", "x-pack-test-password", "logs_foo_16_only", false)
        .user("logs_foo_after_2021", "x-pack-test-password", "logs_foo_after_2021", false)
        .user("logs_foo_after_2021_pattern", "x-pack-test-password", "logs_foo_after_2021_pattern", false)
        .user("logs_foo_after_2021_alias", "x-pack-test-password", "logs_foo_after_2021_alias", false)
        .user("user_without_monitor_privileges", "x-pack-test-password", "user_without_monitor_privileges", false)
        .user("user_with_monitor_privileges", "x-pack-test-password", "user_with_monitor_privileges", false)
        .user("view_dls_user", "x-pack-test-password", "view_dls_user", false)
        .user("view_index_dls_user", "x-pack-test-password", "view_index_dls_user", false)
        .user("view_dls_nested_view_user", "x-pack-test-password", "view_dls_nested_view_user", false)
        .user("view_fls_user", "x-pack-test-password", "view_fls_user", false)
        .user("view_dls_fls_user", "x-pack-test-password", "view_dls_fls_user", false)
        .user("ds_read_datasource", "x-pack-test-password", "ds_read_datasource", false)
        .user("ds_read_metadata_datasource", "x-pack-test-password", "ds_read_metadata_datasource", false)
        .user("ds_manage_datasource", "x-pack-test-password", "ds_manage_datasource", false)
        .user("ds_dataset_create", "x-pack-test-password", "ds_dataset_create", false)
        .user("ds_dataset_create_no_datasource", "x-pack-test-password", "ds_dataset_create_no_datasource", false)
        .user("ds_dataset_create_read_metadata_datasource", "x-pack-test-password", "ds_dataset_create_read_metadata_datasource", false)
        .user("ds_dataset_read_metadata", "x-pack-test-password", "ds_dataset_read_metadata", false)
        .user("ds_dataset_delete", "x-pack-test-password", "ds_dataset_delete", false)
        .user("ds_dataset_manage", "x-pack-test-password", "ds_dataset_manage", false)
        .user("ds_dataset_query_no_datasource", "x-pack-test-password", "ds_dataset_query_no_datasource", false)
        .user("ds_dataset_query_dls", "x-pack-test-password", "ds_dataset_query_dls", false)
        .user("ds_dataset_query_fls", "x-pack-test-password", "ds_dataset_query_fls", false)
        .user("ds_dataset_query_partial", "x-pack-test-password", "ds_dataset_query_partial", false)
        .user("ds_dataset_query_ok_plus_dls", "x-pack-test-password", "ds_dataset_query_ok_plus_dls", false)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        String token = basicAuthHeaderValue("test-admin", new SecureString("x-pack-test-password".toCharArray()));
        return Settings.builder().put(ThreadContext.PREFIX + ".Authorization", token).build();
    }

    private void indexDocument(String index, int id, double value, String org) throws IOException {
        Request indexDoc = new Request("PUT", index + "/_doc/" + id);
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        builder.field("value", value);
        builder.field("org", org);
        builder.field("partial", org + value);
        indexDoc.setJsonEntity(Strings.toString(builder.endObject()));
        client().performRequest(indexDoc);
    }

    private void indexMinMaxDocument(int id, int n, String org) throws IOException {
        Request indexDoc = new Request("PUT", "min-max-dls/_doc/" + id);
        indexDoc.setJsonEntity("{\"n\":" + n + ",\"org\":\"" + org + "\"}");
        client().performRequest(indexDoc);
    }

    /**
     * Indexes a document with the shared FLS-test shape into either {@link #INDEX_PARTIAL_MAPPING} (where most fields
     * end up unmapped via {@code dynamic:false}) or {@link #INDEX_FULL_MAPPING} (where every field is mapped with its
     * proper type). The variety of value types ({@code double}, {@code keyword}, {@code long}, {@code date}, {@code ip})
     * exercises the different source-loader / valuesource paths under {@code unmapped_fields="load"}.
     */
    private void indexFlsTestDocument(String index, int id, double value, String org, long salary, String hireDate, String ipAddr)
        throws IOException {
        Request indexDoc = new Request("PUT", index + "/_doc/" + id);
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        builder.field("value", value);
        builder.field("org", org);
        builder.field("salary", salary);
        builder.field("hire_date", hireDate);
        builder.field("ip_addr", ipAddr);
        indexDoc.setJsonEntity(Strings.toString(builder.endObject()));
        client().performRequest(indexDoc);
    }

    /**
     * Indexes into {@link #INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL}, where only {@code value} is mapped: {@code org}, {@code profile} object,
     * {@code tags} array and the optional {@code secret_note} reach ES|QL solely through {@code LOAD_ALL}'s {@code _source} expansion.
     */
    private void indexUnmappedFieldsLoadAllDocument(
        int id,
        double value,
        String org,
        String publicId,
        String ssn,
        List<String> tags,
        @Nullable String secretNote
    ) throws IOException {
        Request indexDoc = new Request("PUT", INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL + "/_doc/" + id);
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        builder.field("value", value);
        builder.field("org", org);
        builder.startObject("profile").field("public_id", publicId).field("ssn", ssn).endObject();
        builder.field("tags", tags);
        if (secretNote != null) {
            builder.field("secret_note", secretNote);
        }
        indexDoc.setJsonEntity(Strings.toString(builder.endObject()));
        client().performRequest(indexDoc);
    }

    /**
     * Same shape as {@link #indexUnmappedFieldsLoadAllDocument} but writing the profile subfields as literal dotted {@code _source}
     * keys instead of a nested object, so both spellings flatten to the same leaves and FLS has to strip either one.
     */
    private void indexUnmappedFieldsLoadAllDottedProfileDocument(int id, double value, String org, String publicId, String ssn)
        throws IOException {
        Request indexDoc = new Request("PUT", INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL + "/_doc/" + id);
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        builder.field("value", value);
        builder.field("org", org);
        builder.field("profile.public_id", publicId);
        builder.field("profile.ssn", ssn);
        builder.field("tags", List.of("yellow"));
        indexDoc.setJsonEntity(Strings.toString(builder.endObject()));
        client().performRequest(indexDoc);
    }

    private void indexUnmappedFieldsLoadAllLookupDocument(int id, String org, String note, String secret) throws IOException {
        Request indexDoc = new Request("PUT", LOOKUP_INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL + "/_doc/" + id);
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        builder.field("org", org);
        builder.field("lookup_note", note);
        builder.field("lookup_secret", secret);
        indexDoc.setJsonEntity(Strings.toString(builder.endObject()));
        client().performRequest(indexDoc);
    }

    protected Settings indexSettings() {
        return Settings.EMPTY;
    }

    /**
     * Settings for the indices whose mapping sets {@code dynamic: false}. Strict columnar modes ignore it and map the fields it would
     * leave unmapped, so a strict columnar subclass creates these indices in a mode that honors it.
     */
    protected Settings dynamicFalseIndexSettings() {
        return indexSettings();
    }

    /**
     * Prefix prepended to every test index mapping. Empty in standard mode; the logsdb / logsdb_columnar subclasses override it to
     * disable the data-stream {@code @timestamp} metadata field those modes enable by default, so the shared documents index unchanged.
     */
    protected String mappingPrefix() {
        return "";
    }

    /**
     * Suffix appended to {@code LOAD_ALL} queries whose full column set is asserted: the logsdb modes surface an extra empty
     * {@code @timestamp} column that has to be dropped to line the columns up with the base run
     */
    protected String dropModeSpecificColumns() {
        return "";
    }

    protected void assumeUnmappedFieldsLoadAll() throws IOException {
        assumeTrue(
            "Requires unmapped_fields=LOAD_ALL support with a single _unmapped_fields column",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_SINGLE_SOURCE_COLUMN.capabilityName()))
        );
    }

    @Before
    public void indexDocuments() throws IOException {
        Settings lookupSettings = Settings.builder().put("index.mode", "lookup").build();
        String mapping = """
            "properties":{"value": {"type": "double"}, "org": {"type": "keyword"}, "other": {"type": "keyword"}}
            """;

        createIndex("index", indexSettings(), mappingPrefix() + mapping);
        indexDocument("index", 1, 10.0, "sales");
        indexDocument("index", 2, 20.0, "engineering");
        refresh("index");

        String minMaxMapping = """
            "properties":{"n": {"type": "integer"}, "org": {"type": "keyword"}}
            """;
        createIndex("min-max-dls", indexSettings(), mappingPrefix() + minMaxMapping);
        indexMinMaxDocument(1, 5, "marketing");
        indexMinMaxDocument(2, 100, "sales");
        indexMinMaxDocument(3, 1, "sales");
        refresh("min-max-dls");

        createIndex("index-user1", indexSettings(), mappingPrefix() + mapping);
        indexDocument("index-user1", 1, 12.0, "engineering");
        indexDocument("index-user1", 2, 31.0, "sales");
        refresh("index-user1");

        createIndex("index-user2", indexSettings(), mappingPrefix() + mapping);
        indexDocument("index-user2", 1, 32.0, "marketing");
        indexDocument("index-user2", 2, 40.0, "sales");
        refresh("index-user2");

        createIndex("indexpartial", indexSettings(), mappingPrefix() + mapping);
        indexDocument("indexpartial", 1, 32.0, "marketing");
        indexDocument("indexpartial", 2, 40.0, "sales");
        refresh("indexpartial");

        /*
         * INDEX_PARTIAL_MAPPING uses dynamic:false so `org`, `salary`, `hire_date` and `ip_addr` exist only in
         * stored _source — they are unmapped. With fls_partial_no_source_user (grant *, except _source) ES|QL
         * cannot load those unmapped columns from _source. INDEX_FULL_MAPPING has the same JSON document shape
         * but maps every field with its proper type — so a multi-index query with unmapped_fields="load"
         * exercises the partially-mapped non-KEYWORD source-loader path (see #144228 and #144109) under FLS.
         */
        String mappingPartial = """
            "dynamic":"false","properties":{"value": {"type": "double"}}
            """;
        createIndex(INDEX_PARTIAL_MAPPING, dynamicFalseIndexSettings(), mappingPrefix() + mappingPartial);
        indexFlsTestDocument(INDEX_PARTIAL_MAPPING, 1, 10.0, "sales", 100000L, "2024-01-01", "10.0.0.1");
        indexFlsTestDocument(INDEX_PARTIAL_MAPPING, 2, 20.0, "engineering", 200000L, "2023-06-15", "10.0.0.2");
        refresh(INDEX_PARTIAL_MAPPING);

        /*
         * LOAD_ALL-only fixture: like INDEX_PARTIAL_MAPPING it maps just `value`, but its documents add the shapes a flat scalar
         * fixture cannot express — an object flattened to dotted leaves, an array turned into a multivalue, and a key on one document.
         */
        createIndex(INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL, dynamicFalseIndexSettings(), mappingPrefix() + mappingPartial);
        indexUnmappedFieldsLoadAllDocument(1, 10.0, "sales", "p1", "111-11-1111", List.of("red", "blue"), null);
        indexUnmappedFieldsLoadAllDocument(2, 20.0, "engineering", "p2", "222-22-2222", List.of("green"), "quarterly-forecast");
        indexUnmappedFieldsLoadAllDottedProfileDocument(3, 15.0, "marketing", "p3", "333-33-3333");
        refresh(INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL);

        String mappingFull = """
            "properties":{"value":{"type":"double"},"org":{"type":"keyword"},"salary":{"type":"long"},\
            "hire_date":{"type":"date"},"ip_addr":{"type":"ip"}}
            """;
        createIndex(INDEX_FULL_MAPPING, indexSettings(), mappingPrefix() + mappingFull);
        indexFlsTestDocument(INDEX_FULL_MAPPING, 1, 30.0, "marketing", 300000L, "2022-03-01", "10.0.0.3");
        indexFlsTestDocument(INDEX_FULL_MAPPING, 2, 40.0, "support", 400000L, "2021-11-20", "10.0.0.4");
        refresh(INDEX_FULL_MAPPING);

        createIndex("lookup-user1", lookupSettings, mapping);
        indexDocument("lookup-user1", 1, 12.0, "engineering");
        indexDocument("lookup-user1", 2, 31.0, "sales");
        refresh("lookup-user1");

        createIndex("lookup-user2", lookupSettings, mapping);
        indexDocument("lookup-user2", 1, 32.0, "marketing");
        indexDocument("lookup-user2", 2, 40.0, "sales");
        refresh("lookup-user2");

        /*
         * Lookup-mode counterpart of INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL: only the join key `org` is mapped, so `lookup_note` and
         * `lookup_secret` exist solely in _source and are exactly the shape LOAD_ALL would expand if the lookup side were not skipped.
         */
        String mappingLookupForLoadAll = """
            "dynamic":"false","properties":{"org": {"type": "keyword"}}
            """;
        createIndex(LOOKUP_INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL, lookupSettings, mappingLookupForLoadAll);
        indexUnmappedFieldsLoadAllLookupDocument(1, "sales", "sales-note", "sales-secret");
        indexUnmappedFieldsLoadAllLookupDocument(2, "engineering", "eng-note", "eng-secret");
        refresh(LOOKUP_INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL);

        if (aliasExists("second-alias") == false) {
            Request aliasRequest = new Request("POST", "_aliases");
            aliasRequest.setJsonEntity("""
                {
                    "actions": [
                        {
                          "add": {
                            "alias": "first-alias",
                            "index": "index-user1",
                            "filter": {
                                "term": {
                                    "org": "sales"
                                }
                            }
                          }
                        },
                        {
                          "add": {
                            "alias": "lookup-first-alias",
                            "index": "lookup-user1",
                            "filter": {
                                "term": {
                                    "org": "sales"
                                }
                            }
                          }
                        },
                        {
                          "add": {
                            "alias": "lookup-second-alias",
                            "index": "lookup-user2"
                          }
                        },
                        {
                          "add": {
                            "alias": "second-alias",
                            "index": "index-user2"
                          }
                        }
                    ]
                }
                """);
            assertOK(client().performRequest(aliasRequest));
        }

        createMultiRoleUsers();
        createTestViews();
    }

    private void createTestViews() throws IOException {
        createView("test-admin", "view-user1", "FROM index | KEEP value, org");
        createView("test-admin", "view-user2", "FROM index | KEEP value, org");
        createView("test-admin", "view", "FROM index-user1,index-user2 | KEEP value, org");
    }

    private void createView(String user, String viewName, String query) throws IOException {
        Request request = new Request("PUT", "/_query/view/" + viewName);
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("query", query);
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, user);
        assertOK(client().performRequest(request));
    }

    private Response getView(String user, String... viewNames) throws IOException {
        String path = viewNames.length != 0 ? "/_query/view/" + String.join(",", viewNames) : "/_query/view";
        Request request = new Request("GET", path);
        setUser(request, user);
        return client().performRequest(request);
    }

    private Response deleteView(String user, String viewName) throws IOException {
        Request request = new Request("DELETE", "/_query/view/" + viewName);
        setUser(request, user);
        return client().performRequest(request);
    }

    private void createMultiRoleUsers() throws IOException {
        Request request = new Request("POST", "_security/user/dls_user2");
        request.setJsonEntity("""
            {
              "password" : "x-pack-test-password",
              "roles" : [ "dls_user", "dls_user2" ],
              "full_name" : "Test Role",
              "email" : "test.role@example.com"
            }
            """);
        assertOK(client().performRequest(request));

        request = new Request("POST", "_security/user/fls_user4");
        request.setJsonEntity("""
            {
              "password" : "x-pack-test-password",
              "roles" : [ "fls_user4_1", "fls_user4_2" ],
              "full_name" : "Test Role",
              "email" : "test.role@example.com"
            }
            """);
        assertOK(client().performRequest(request));

        request = new Request("POST", "_security/user/fls_user4_alias");
        request.setJsonEntity("""
            {
              "password" : "x-pack-test-password",
              "roles" : [ "fls_user4_1_alias", "fls_user4_2_alias" ],
              "full_name" : "Test Role",
              "email" : "test.role@example.com"
            }
            """);
        assertOK(client().performRequest(request));
    }

    protected MapMatcher responseMatcher(Map<String, Object> result) {
        return getResultMatcher(result);
    }

    public void testAllowedIndices() throws Exception {
        for (String user : List.of("test-admin", "user1", "user2")) {
            Response resp = runESQLCommand(user, "from index | stats sum=sum(value)");
            assertOK(resp);
            Map<String, Object> respMap = entityAsMap(resp);
            assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
            assertThat(respMap.get("values"), equalTo(List.of(List.of(30.0d))));
        }

        for (String user : List.of("test-admin", "user1")) {
            Response resp = runESQLCommand(user, "from index-user1 | stats sum=sum(value)");
            assertOK(resp);
            Map<String, Object> responseMap = entityAsMap(resp);
            MapMatcher mapMatcher = responseMatcher(responseMap);
            MapMatcher matcher = mapMatcher.entry("columns", List.of(Map.of("name", "sum", "type", "double")))
                .entry("values", List.of(List.of(43.0d)));
            assertMap(responseMap, matcher);
        }

        for (String user : List.of("test-admin", "user2")) {
            Response resp = runESQLCommand(user, "from index-user2 | stats sum=sum(value)");
            assertOK(resp);
            Map<String, Object> responseMap = entityAsMap(resp);
            MapMatcher mapMatcher = responseMatcher(responseMap);
            MapMatcher matcher = mapMatcher.entry("columns", List.of(Map.of("name", "sum", "type", "double")))
                .entry("values", List.of(List.of(72.0d)));
            assertMap(responseMap, matcher);
        }

        for (var index : List.of("index-user2", "index-user*", "index*")) {
            Response resp = runESQLCommand("metadata1_read2", "from " + index + " | stats sum=sum(value)");
            assertOK(resp);
            Map<String, Object> responseMap = entityAsMap(resp);
            MapMatcher mapMatcher = responseMatcher(responseMap);
            MapMatcher matcher = mapMatcher.entry("columns", List.of(Map.of("name", "sum", "type", "double")))
                .entry("values", List.of(List.of(72.0d)));
            assertMap(responseMap, matcher);
        }
    }

    public void testAliases() throws Exception {
        for (var index : List.of("second-alias", "second-*", "second-*,index*")) {
            Response resp = runESQLCommand(
                "alias_user2",
                "from " + index + " METADATA _index" + "| stats sum=sum(value), index=VALUES(_index)"
            );
            assertOK(resp);
            Map<String, Object> responseMap = entityAsMap(resp);
            MapMatcher matcher = responseMatcher(responseMap).entry(
                "columns",
                List.of(Map.of("name", "sum", "type", "double"), Map.of("name", "index", "type", "keyword"))
            ).entry("values", List.of(List.of(72.0d, "index-user2")));
            assertMap(responseMap, matcher);
        }
    }

    public void testViewRewriteDoesNotDropUnauthorizedTargetsWhenMixedWithViews() throws Exception {
        expectThrows(ResponseException.class, () -> runESQLCommand("user1", "FROM index-user2 | STATS sum=sum(value)"));
        expectThrows(ResponseException.class, () -> runESQLCommand("user1", "FROM index-user1,index-user2 | STATS sum=sum(value)"));
        var resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user1", "FROM view-user1,index-user2 | STATS sum=sum(value)")
        );
        String errorMessage = EntityUtils.toString(resp.getResponse().getEntity());
        assertThat(errorMessage, containsString("Unknown index [index-user2]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testAliasFilter() throws Exception {
        for (var index : List.of("first-alias", "first-alias,index-*", "first-*,index-*")) {
            Response resp = runESQLCommand("alias_user1", "from " + index + " METADATA _index" + "| KEEP _index, org, value | LIMIT 10");
            assertOK(resp);
            Map<String, Object> responseMap = entityAsMap(resp);
            MapMatcher matcher = responseMatcher(responseMap).entry(
                "columns",
                List.of(
                    Map.of("name", "_index", "type", "keyword"),
                    Map.of("name", "org", "type", "keyword"),
                    Map.of("name", "value", "type", "double")
                )
            ).entry("values", List.of(List.of("index-user1", "sales", 31.0d)));
            assertMap(responseMap, matcher);
        }
    }

    /**
     * With the fetch phase, a {@code TopN} loads the columns its sort doesn't need through fetch requests. Security
     * authorizes those on their own, with the index expressions of the query, and they must return what the query returns
     * without the fetch phase: the documents that document level security lets through, the fields that field level
     * security grants, and an index that the role reads only through a filtered alias, matched with a wildcard. The
     * cluster has one node, so every fetch request goes through the local transport.
     */
    public void testFetchPhaseReadsWhatTheQueryReads() throws Exception {
        assumeTrue("the fetch_phase pragma needs a snapshot build", Build.current().isSnapshot());

        // user3 reads the sales documents of index only
        EsqlResult dls = assertFetchPhaseMatchesEager("user3", "FROM index | SORT value DESC | LIMIT 10");
        assertThat(dls.values("org"), equalTo(List.of("sales")));

        // fls_user reads value and partial of index, but not org. The values of partial depend on the index mode: synthetic
        // source loads them from partial.keyword, which the role doesn't grant.
        EsqlResult fls = assertFetchPhaseMatchesEager("fls_user", "FROM index | SORT value DESC | LIMIT 10");
        assertThat(fls.columnNames(), not(hasItem("org")));
        assertThat(fls.columnNames(), hasItem("partial"));

        // alias_user1 reads index-user1 only through first-alias, whose filter keeps its sales documents
        EsqlResult alias = assertFetchPhaseMatchesEager("alias_user1", "FROM first-*,index-* | SORT value DESC | LIMIT 10");
        assertThat(alias.values("value"), equalTo(List.of(31.0d)));
        assertThat(alias.values("org"), equalTo(List.of("sales")));
    }

    /**
     * Runs {@code query} as {@code user} with the fetch phase and without it. Checks that both return the same columns and
     * rows, and that the fetch phase fetched documents.
     */
    private EsqlResult assertFetchPhaseMatchesEager(String user, String query) throws IOException {
        Map<String, Object> eager = entityAsMap(runWithFetchPhase(user, query, false));
        Map<String, Object> fetched = entityAsMap(runWithFetchPhase(user, query, true));
        assertThat(fetched.get("columns"), equalTo(eager.get("columns")));
        assertThat(fetched.get("values"), equalTo(eager.get("values")));
        assertThat("documents fetched by [" + query + "] as [" + user + "]", fetchedDocuments(fetched), greaterThan(0));
        return EsqlResult.of(fetched);
    }

    /**
     * Runs a profiled query that sets the {@code fetch_phase} pragma, and no other pragma.
     */
    private Response runWithFetchPhase(String user, String query, boolean fetchPhase) throws IOException {
        XContentBuilder json = JsonXContent.contentBuilder().startObject();
        json.field("query", query);
        json.field("profile", true);
        json.startObject("pragma").field("fetch_phase", fetchPhase).endObject();
        json.endObject();
        Request request = new Request("POST", "_query");
        request.setJsonEntity(Strings.toString(json));
        request.setOptions(runAsUserOptions(user, null));
        request.addParameter("error_trace", "true");
        return client().performRequest(request);
    }

    /**
     * The documents that the fetch operators of a profiled query fetched.
     */
    @SuppressWarnings("unchecked")
    private static int fetchedDocuments(Map<String, Object> result) {
        int documents = 0;
        for (Map<String, Object> driver : (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers")) {
            for (Map<String, Object> operator : (List<Map<String, Object>>) driver.get("operators")) {
                if (((String) operator.get("operator")).startsWith("FetchOperator")) {
                    documents += ((Number) ((Map<String, Object>) operator.get("status")).get("documents")).intValue();
                }
            }
        }
        return documents;
    }

    public void testUnauthorizedIndices() throws IOException {
        ResponseException error;
        error = expectThrows(ResponseException.class, () -> runESQLCommand("user1", "from index-user2 | stats sum(value)"));
        assertThat(error.getMessage(), containsString("Unknown index [index-user2]"));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(400));

        error = expectThrows(ResponseException.class, () -> runESQLCommand("user2", "from index-user1 | stats sum(value)"));
        assertThat(error.getMessage(), containsString("Unknown index [index-user1]"));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(400));

        error = expectThrows(ResponseException.class, () -> runESQLCommand("alias_user2", "from index-user2 | stats sum(value)"));
        assertThat(error.getMessage(), containsString("Unknown index [index-user2]"));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(400));

        error = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", "from index-user1 | stats sum(value)"));
        assertThat(error.getMessage(), containsString("Unknown index [index-user1]"));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    /**
     * A named subquery that nothing references is analyzed as the user who runs the query, so it does not see an index that
     * this user cannot read.
     */
    public void testUnauthorizedIndexInUnreferencedNamedSubquery() throws IOException {
        ResponseException error = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user1", "LET unused = (FROM index-user2); ROW a = 1")
        );
        assertThat(error.getMessage(), containsString("Unknown index [index-user2]"));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testInsufficientPrivilege() {
        ResponseException error = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("metadata1_read2", "FROM index-user1 | STATS sum=sum(value)")
        );
        logger.info("error", error);
        assertThat(error.getMessage(), containsString("Unknown index [index-user1]"));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testIndexPatternErrorMessageComparison_ESQL_SearchDSL() throws Exception {
        // _search match_all query on the index-user1,index-user2 index pattern
        XContentBuilder json = JsonXContent.contentBuilder();
        json.startObject();
        json.field("query", QueryBuilders.matchAllQuery());
        json.endObject();
        Request searchRequest = new Request("GET", "/index-user1,index-user2/_search");
        searchRequest.setJsonEntity(Strings.toString(json));
        setUser(searchRequest, "metadata1_read2");

        // ES|QL query on the same index pattern
        var esqlResp = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", "FROM index-user1,index-user2"));
        var srchResp = expectThrows(ResponseException.class, () -> client().performRequest(searchRequest));

        for (ResponseException r : List.of(esqlResp, srchResp)) {
            assertThat(
                EntityUtils.toString(r.getResponse().getEntity()),
                containsString(
                    "unauthorized for user [test-admin] run as [metadata1_read2] with effective roles [metadata1_read2] on indices [index-user1]"
                )
            );
        }
        assertThat(esqlResp.getResponse().getStatusLine().getStatusCode(), equalTo(srchResp.getResponse().getStatusLine().getStatusCode()));
    }

    public void testLimitedPrivilege() throws Exception {
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand(
                "metadata1_read2",
                "FROM index-user1,index-user2 METADATA _index | STATS sum=sum(value), index=VALUES(_index)"
            )
        );
        assertThat(
            EntityUtils.toString(resp.getResponse().getEntity()),
            containsString(
                "unauthorized for user [test-admin] run as [metadata1_read2] with effective roles [metadata1_read2] on indices [index-user1]"
            )
        );
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));

        resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("metadata1_read2", "FROM index-user1,index-user2 METADATA _index | STATS index=VALUES(_index)")
        );
        assertThat(
            EntityUtils.toString(resp.getResponse().getEntity()),
            containsString(
                "unauthorized for user [test-admin] run as [metadata1_read2] with effective roles [metadata1_read2] on indices [index-user1]"
            )
        );
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));

        resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("metadata1_read2", "FROM index-user1,index-user2 | STATS sum=sum(value)")
        );
        assertThat(
            EntityUtils.toString(resp.getResponse().getEntity()),
            containsString(
                "unauthorized for user [test-admin] run as [metadata1_read2] with effective roles [metadata1_read2] on indices [index-user1]"
            )
        );
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));

        resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("alias_user1", "FROM first-alias,index-user1 METADATA _index | KEEP _index, org, value | LIMIT 10")
        );
        assertThat(
            EntityUtils.toString(resp.getResponse().getEntity()),
            containsString(
                "unauthorized for user [test-admin] run as [alias_user1] with effective roles [alias_user1] on indices [index-user1]"
            )
        );
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));

        resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand(
                "alias_user2",
                "from second-alias,index-user2 METADATA _index | stats sum=sum(value), index=VALUES(_index)"
            )
        );
        assertThat(
            EntityUtils.toString(resp.getResponse().getEntity()),
            containsString(
                "unauthorized for user [test-admin] run as [alias_user2] with effective roles [alias_user2] on indices [index-user2]"
            )
        );
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
    }

    public void testViewRewriteDoesNotDropUnauthorizedTargets() throws Exception {
        ResponseException resp = expectThrows(ResponseException.class, () -> runESQLCommand("user1", "FROM view | STATS sum=sum(value)"));
        String errorMessage = EntityUtils.toString(resp.getResponse().getEntity());
        assertThat(errorMessage, containsString("unauthorized"));
        assertThat(errorMessage, containsString("indices [index-user2]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
    }

    public void testViewRewriteAllUnauthorizedTargetsFails() throws Exception {
        createView("test-admin", "other-view-user1", "FROM index-user2 | KEEP value, org");

        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user1", "FROM other-view-user1 | STATS sum=sum(value)")
        );
        String errorMessage = EntityUtils.toString(resp.getResponse().getEntity());
        assertThat(errorMessage, containsString("Unknown index [index-user2]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testViewRewriteMixedUnauthorizedAndMissingTargetsFails() throws Exception {
        createView("test-admin", "other-view-user1", "FROM index-user2,missing-view-target | KEEP value, org");

        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user1", "FROM other-view-user1 | STATS sum=sum(value)")
        );
        String errorMessage = EntityUtils.toString(resp.getResponse().getEntity());
        assertThat(errorMessage, containsString("Unknown index [index-user2,missing-view-target]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testViewQueryAuthorized() throws Exception {
        Response resp = runESQLCommand("user1", "FROM view-user1 | STATS sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(30.0d))));
    }

    public void testGetViewByMissingNameReturnsCleanNotFoundUnderSecurity() throws IOException {
        // Security-on counterpart to ViewRestTests: GET a view by a name that does not resolve to a view must return a
        // clean view-shaped not-found, never leak the raw index_not_found_exception. The translation lives in the
        // transport, after authorization, so it holds the same with security enabled.
        ResponseException ex = expectThrows(ResponseException.class, () -> getView("test-admin", "no-such-view-under-security"));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(404));
        String body = EntityUtils.toString(ex.getResponse().getEntity());
        assertThat(body, containsString("view [no-such-view-under-security] not found"));
        assertThat(body, not(containsString("index_not_found_exception")));
    }

    public void testViewWildcardFiltersUnauthorized() throws Exception {
        Response resp = runESQLCommand("user1", "SET wildcards_match_views=true; FROM view-user* | STATS sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(30.0d))));

        resp = runESQLCommand("user1", "SET wildcards_match_views=false; FROM view-user*");
        // matches no views, returns empty result
        assertThat(entityAsMap(resp).get("columns"), equalTo(List.of(Map.of("name", "<no-fields>", "type", "null"))));
    }

    public void testNestedViewResolutionAuthorized() throws Exception {
        createView("test-admin", "other-view-user1", "FROM view-user1");
        Response resp = runESQLCommand("user1", "FROM other-view-user1 | STATS sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(30.0d))));
    }

    public void testNestedViewInnerViewUnauthorized() throws Exception {
        createView("test-admin", "other-view-user1", "FROM view-user2");
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user1", "FROM other-view-user1 | STATS sum=sum(value)")
        );
        String errorMessage = EntityUtils.toString(resp.getResponse().getEntity());
        assertThat(errorMessage, containsString("Unknown index [view-user2]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testViewDataSelectorResolvesView() throws Exception {
        Response resp = runESQLCommand("user1", "FROM view-user1::data | STATS sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(30.0d))));
    }

    public void testViewFailureSelectorNotResolved() throws Exception {
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user1", "FROM view-user1::failures | STATS sum=sum(value)")
        );
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testViewReferencingAliasAuthorized() throws Exception {
        createView("test-admin", "other-view-user1", "FROM first-alias");
        Response resp = runESQLCommand("user1", "FROM other-view-user1 | STATS sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(31.0d))));
    }

    public void testViewReferencingAliasUnauthorized() throws Exception {
        createView("test-admin", "other-view-user2", "FROM first-alias");
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user2", "FROM other-view-user2 | STATS sum=sum(value)")
        );
        String errorMessage = EntityUtils.toString(resp.getResponse().getEntity());
        assertThat(errorMessage, containsString("Unknown index [first-alias]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testViewWithDocumentLevelSecurity() throws Exception {
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("view_dls_user", "FROM view-user1 | STATS sum=sum(value)")
        );
        validateDlsFlsViewException(resp.getResponse(), "view-user1");
    }

    public void testViewWithFieldLevelSecurity() throws Exception {
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("view_fls_user", "FROM view-user1 | STATS sum=sum(value)")
        );
        validateDlsFlsViewException(resp.getResponse(), "view-user1");
    }

    public void testViewWithDocumentAndFieldLevelSecurity() throws Exception {
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("view_dls_fls_user", "FROM view-user1 | STATS sum=sum(value)")
        );
        validateDlsFlsViewException(resp.getResponse(), "view-user1");
    }

    public void testViewDlsOnWildcardPattern() throws Exception {
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("view_dls_user", "SET wildcards_match_views=true; FROM view-user*")
        );
        validateDlsFlsViewException(resp.getResponse(), "view-user1");

        var response = runESQLCommand("view_dls_user", "SET wildcards_match_views=false; FROM view-user*");
        // matches no views, returns empty result
        assertThat(entityAsMap(response).get("columns"), equalTo(List.of(Map.of("name", "<no-fields>", "type", "null"))));
    }

    /**
     * Tests a scenario, where the parent view has DLS, but the nested view has no DLS or FLS.
     * This ensures that the DLS check is applied at the parent view level
     */
    public void testViewDlsOnNestedViewOuter() throws Exception {
        createView("test-admin", "nested-dls-view-no-dls", "FROM view-user* | STATS sum=sum(value)");
        createView("test-admin", "nested-dls-view-dls", "FROM nested-dls-view-no-dls");
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("view_dls_nested_view_user", "FROM nested-dls-view-dls | STATS sum=sum(value)")
        );
        validateDlsFlsViewException(resp.getResponse(), "nested-dls-view-dls");
    }

    /**
     * Tests a scenario, where the parent view has no DLS or FLS, but the nested view has DLS.
     * This ensures that the DLS check is applied at the child view level
     */
    public void testViewDlsOnNestedViewInner() throws Exception {
        createView("test-admin", "nested-dls-view-dls", "FROM view-user* | STATS sum=sum(value)");
        createView("test-admin", "nested-dls-view-no-dls", "FROM nested-dls-view-dls");
        ResponseException resp = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("view_dls_nested_view_user", "FROM nested-dls-view-no-dls | STATS sum=sum(value)")
        );
        validateDlsFlsViewException(resp.getResponse(), "nested-dls-view-dls");
    }

    public void testUserCanQueryViewWhileHavingDlsOnUnderlyingIndices() throws Exception {
        assertOK(runESQLCommand("view_index_dls_user", "FROM view-user1 | STATS sum=sum(value)"));
    }

    public void testViewWithIndexExclusionInBody() throws Exception {
        createView("test-admin", "view-with-exclusion", "FROM index-user*,-index-user2 | KEEP value, org");
        Response resp = assertOK(runESQLCommand("test-admin", "FROM view-with-exclusion | STATS sum=sum(value)"));
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        // index-user1 (12+31=43) only; index-user2 must be excluded
        assertThat(respMap.get("values"), equalTo(List.of(List.of(43.0d))));
    }

    public void testViewWithIndexExclusionInFromClause() throws Exception {
        createView("test-admin", "view-all-users", "FROM index-user* | KEEP value, org");
        Response resp = assertOK(runESQLCommand("test-admin", "FROM view-all-users,-index-user2 | STATS sum=sum(value)"));
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        // The view is an isolated subquery — FROM-level exclusions do not penetrate into it.
        // -index-user2 is silently dropped because there are no non-view indices to apply it to.
        assertThat(respMap.get("values"), equalTo(List.of(List.of(115.0d))));
    }

    public void testDocumentLevelSecurity() throws Exception {
        Response resp = runESQLCommand("user3", "from index | stats sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(10.0))));
    }

    /**
     * Both executions of an INLINE STATS read the snapshot under the user's document level security.
     */
    public void testDocumentLevelSecurityWithInlineStats() throws Exception {
        Response resp = runESQLCommand("user3", "from index | inline stats total = sum(value) | stats rows = count(*), total = max(total)");
        assertOK(resp);
        assertThat(entityAsMap(resp).get("values"), equalTo(List.of(List.of(1, 10.0))));
    }

    /**
     * Both executions of an INLINE STATS read the snapshot under the user's field level security.
     */
    public void testFieldLevelSecurityWithInlineStats() throws Exception {
        Response resp = runESQLCommand("fls_user", "from index | inline stats m = max(value) | sort value | limit 1");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        @SuppressWarnings("unchecked")
        List<String> columns = ((List<Map<String, Object>>) respMap.get("columns")).stream().map(c -> (String) c.get("name")).toList();
        assertThat(columns, hasItem("m"));
        assertThat(columns, not(hasItem("org")));
    }

    /**
     * A user with privileges on an alias only can't name the index behind it. The snapshot of the query opens on the alias, also
     * when a wildcard matched it, and keeps its filter.
     */
    public void testAliasOnlyPrivilegesWithInlineStats() throws Exception {
        for (String from : List.of("first-alias", "first-*", "first-*,index-*", "*,-lookup-*,-second-*")) {
            Response resp = runESQLCommand(
                "alias_user1",
                "from " + from + " | where value is not null | inline stats total = sum(value) | stats rows = count(*), total = max(total)"
            );
            assertOK(resp);
            assertThat("from " + from, entityAsMap(resp).get("values"), equalTo(List.of(List.of(1, 31.0))));
        }
    }

    /**
     * The user reads one index through its alias only, and may name the other index that the wildcard matches.
     */
    public void testAliasNextToAWildcardThatGrantsAnIndexWithInlineStats() throws Exception {
        String inlineStats = " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)";
        for (String from : List.of("first-alias,index-*", "first-*,index-*")) {
            Response resp = runESQLCommand("alias_and_index_user", "FROM " + from + inlineStats);
            assertThat(from, entityAsMap(resp).get("values"), equalTo(List.of(List.of(3, 3))));
        }
    }

    /**
     * Each pattern of the query opens under its own names, whichever way the query writes it.
     */
    public void testAliasOnlyPrivilegesWithASubqueryOverASecondPattern() throws Exception {
        for (String from : List.of("first-alias", "first-*")) {
            for (String second : List.of("lookup-first-alias", "lookup-first-*")) {
                String query = "FROM " + from + " | WHERE org IN (FROM " + second + " | KEEP org) | KEEP value, org | LIMIT 10";
                Response resp = runESQLCommand("alias_user1", query);
                assertThat(query, entityAsMap(resp).get("values"), equalTo(List.of(List.of(31.0, "sales"))));
            }
        }
    }

    /**
     * The request filter matches no index, so the first analysis knows no column and fails. The query is analyzed again without
     * the filter, and its snapshot still opens on the alias.
     */
    public void testAliasOnlyPrivilegesAfterAnAnalysisWithoutTheFilter() throws Exception {
        XContentBuilder json = JsonXContent.contentBuilder().startObject();
        json.field("query", "FROM first-* | INLINE STATS total = COUNT(value) | STATS rows = COUNT(*), total = MAX(total) | LIMIT 10");
        json.startObject("filter").startObject("range").startObject("value").field("gt", 1000).endObject().endObject().endObject();
        Request request = new Request("POST", "_query");
        request.setJsonEntity(Strings.toString(json.endObject()));
        setUser(request, "alias_user1");
        List<Object> noRows = Arrays.asList(0, null);
        assertThat(entityAsMap(client().performRequest(request)).get("values"), equalTo(List.of(noRows)));
    }

    /**
     * The alias points to a data stream, and its role filters the documents.
     */
    public void testAliasOnlyPrivilegesOnADataStreamWithInlineStats() throws Exception {
        createDataStream();
        String inlineStats = " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)";
        for (String from : List.of("alias-foo", "alias-*")) {
            Response resp = runESQLCommand("logs_foo_after_2021_alias", "FROM " + from + inlineStats);
            assertThat(from, entityAsMap(resp).get("values"), equalTo(List.of(List.of(1, 1))));
        }
        for (String from : List.of("logs-foo", "logs-*")) {
            Response resp = runESQLCommand("logs_foo_all", "FROM " + from + inlineStats);
            assertThat(from, entityAsMap(resp).get("values"), equalTo(List.of(List.of(2, 2))));
        }
    }

    /**
     * A view over an alias, read by a user whose privileges come through that alias only.
     */
    public void testAliasOnlyPrivilegesThroughAViewWithInlineStats() throws Exception {
        createView("test-admin", "alias-view", "FROM first-alias");
        Response resp = runESQLCommand(
            "alias_view_user",
            "FROM alias-view | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)"
        );
        assertThat(entityAsMap(resp).get("values"), equalTo(List.of(List.of(1, 1))));
    }

    /**
     * A time series query, whose index the user can only name through its alias.
     */
    public void testAliasOnlyPrivilegesOnATimeSeriesIndexWithInlineStats() throws Exception {
        Request create = new Request("PUT", "ts-idx");
        create.setJsonEntity("""
            {"settings": {"index.mode": "time_series", "index.routing_path": ["host"],
                          "index.time_series.start_time": "2020-01-01T00:00:00Z", "index.time_series.end_time": "2030-01-01T00:00:00Z"},
             "aliases": {"ts-alias": {}},
             "mappings": {"properties": {"@timestamp": {"type": "date"},
                                         "host": {"type": "keyword", "time_series_dimension": true},
                                         "cpu": {"type": "double", "time_series_metric": "gauge"}}}}""");
        assertOK(adminClient().performRequest(create));
        Request bulk = new Request("POST", "ts-alias/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity("""
            {"index":{}}
            {"@timestamp":"2025-01-01T00:00:00Z","host":"a","cpu":1.0}
            {"index":{}}
            {"@timestamp":"2025-01-01T00:00:10Z","host":"b","cpu":2.0}
            """);
        assertOK(adminClient().performRequest(bulk));
        Response resp = runESQLCommand("ts_alias_user", """
            TS ts-alias
            | STATS m = MAX(MAX_OVER_TIME(cpu)) BY host
            | INLINE STATS t = SUM(m)
            | STATS rows = COUNT(*), t = MAX(t)""");
        assertThat(entityAsMap(resp).get("values"), equalTo(List.of(List.of(2, 3.0))));
    }

    /**
     * A hidden alias that rolled over, whose concrete indices a role on the alias can't name.
     */
    public void testAliasOnlyPrivilegesOnAHiddenRolloverAliasWithInlineStats() throws Exception {
        Request create = new Request("PUT", ".internal.alerts-test-000001");
        create.setJsonEntity("""
            {"aliases": {".alerts-test": {"is_hidden": true, "is_write_index": true}},
             "mappings": {"properties": {"value": {"type": "double"}}}}""");
        // the name of a hidden index starts with a dot, which warns
        create.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        assertOK(adminClient().performRequest(create));
        for (String batch : List.of("{\"index\":{}}\n{\"value\":1}\n{\"index\":{}}\n{\"value\":2}\n", "{\"index\":{}}\n{\"value\":3}\n")) {
            Request bulk = new Request("POST", ".alerts-test/_bulk");
            bulk.addParameter("refresh", "true");
            bulk.setJsonEntity(batch);
            assertOK(adminClient().performRequest(bulk));
            Request rollover = new Request("POST", ".alerts-test/_rollover");
            rollover.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
            assertOK(adminClient().performRequest(rollover));
        }
        String inlineStats = " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)";
        for (String from : List.of(".alerts-test", ".alerts-test*", ".alerts-test,.alerts-test")) {
            Response resp = runESQLCommand("alerts_alias_user", "FROM " + from + inlineStats);
            assertThat(from, entityAsMap(resp).get("values"), equalTo(List.of(List.of(3, 3))));
        }
    }

    /**
     * The failure store of a data stream is read through the {@code ::failures} selector.
     */
    public void testFailureStoreSelectorWithInlineStats() throws Exception {
        Request template = new Request("PUT", "_index_template/fs-template");
        template.setJsonEntity("""
            {"index_patterns": ["fs-*"], "data_stream": {},
             "template": {"data_stream_options": {"failure_store": {"enabled": true}}}}""");
        assertOK(adminClient().performRequest(template));
        assertOK(adminClient().performRequest(new Request("PUT", "_data_stream/fs-foo")));
        Request bad = new Request("POST", "fs-foo/_doc");
        bad.addParameter("refresh", "true");
        bad.setJsonEntity("{\"@timestamp\": \"not a date\"}");
        assertOK(adminClient().performRequest(bad));
        String inlineStats = " | INLINE STATS c = COUNT(*) | STATS rows = COUNT(*), c = MAX(c)";
        for (String from : List.of("fs-foo::failures", "fs-*::failures")) {
            Response resp = runESQLCommand("failure_store_user", "FROM " + from + inlineStats);
            assertThat(from, entityAsMap(resp).get("values"), equalTo(List.of(List.of(1, 1))));
        }
    }

    /**
     * The branches and the fetch of a {@code FORK} read the snapshot through the alias.
     */
    public void testAliasOnlyPrivilegesWithAForkThatFetches() throws Exception {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assumeTrue("the fetch_phase pragma needs a snapshot build", Build.current().isSnapshot());
        EsqlResult fetched = assertFetchPhaseMatchesEager("alias_user1", """
            FROM first-*
            | FORK (WHERE value > 0 | SORT value DESC | LIMIT 5) (WHERE value > 1 | SORT value DESC | LIMIT 5)
            | SORT value DESC, _fork
            | LIMIT 5
            | KEEP value, org, _fork""");
        assertThat(fetched.values("org"), equalTo(List.of("sales", "sales")));
    }

    /**
     * The query reads its index again three keep-alives after it opened its snapshot. The renewals keep the readers open until
     * then, though the user can't name the index they renew.
     */
    public void testAliasOnlyPrivilegesRenewTheSnapshot() throws Exception {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assumeTrue("delay() is only available in snapshot builds", Build.current().isSnapshot());
        // the default can't be above the max
        updateClusterSettings(
            adminClient(),
            Settings.builder().put("search.default_keep_alive", "1s").put("search.max_keep_alive", "2s").build()
        );
        try {
            Response resp = runESQLCommand("alias_user1", """
                FROM first-alias
                | WHERE value IN (FROM first-alias | SORT value | LIMIT 1 | WHERE delay(6s) | KEEP value)
                | KEEP value, org
                | LIMIT 10""");
            assertOK(resp);
            Map<String, Object> result = entityAsMap(resp);
            assertThat(result.get("values"), equalTo(List.of(List.of(31.0, "sales"))));
            assertThat(result.get("is_partial"), equalTo(false));
        } finally {
            updateClusterSettings(
                adminClient(),
                Settings.builder().putNull("search.default_keep_alive").putNull("search.max_keep_alive").build()
            );
        }
    }

    public void testDocumentLevelSecurityFromStar() throws Exception {
        Response resp = runESQLCommand("user3", "from in*x | stats sum=sum(value)");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("columns"), equalTo(List.of(Map.of("name", "sum", "type", "double"))));
        assertThat(respMap.get("values"), equalTo(List.of(List.of(10.0))));
    }

    /**
     * The EQL source command delegates to the EQL search action. That delegated search must run in the caller's security
     * context — same identity, index authorization and document-level security as any other ES|QL command, never a
     * privileged origin user. Here {@code eql_dls_user} can read {@code eql-events} but DLS exposes only its process
     * events: an EQL query for the process events returns them, an EQL query for the (existing) network event comes back
     * empty rather than leaking it, and {@code user2} — with no privilege on the index — is denied just like FROM.
     */
    public void testEqlSourceCommandRunsInCallerSecurityContext() throws IOException {
        assumeTrue(
            "requires the EQL source command",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.EQL_COMMAND.capabilityName()))
        );
        createIndex("eql-events", Settings.EMPTY, """
            "properties":{"@timestamp":{"type":"date"},"event":{"properties":{"category":{"type":"keyword"}}},\
            "message":{"type":"keyword"},"host":{"type":"keyword"}}
            """);
        for (String doc : List.of("""
            {"@timestamp":"2024-01-01T00:00:01Z","event":{"category":"process"},"message":"a","host":"h1"}""", """
            {"@timestamp":"2024-01-01T00:00:02Z","event":{"category":"process"},"message":"b","host":"h1"}""", """
            {"@timestamp":"2024-01-01T00:00:03Z","event":{"category":"network"},"message":"c","host":"h1"}""")) {
            Request indexDoc = new Request("POST", "/eql-events/_doc");
            indexDoc.setJsonEntity(doc);
            assertOK(client().performRequest(indexDoc));
        }
        refresh("eql-events");

        // DLS lets eql_dls_user see only the process events, and the delegated EQL search honors that filter.
        Response process = runESQLCommand(
            "eql_dls_user",
            "EQL eql-events \"process where true\" WITH {\"size\": 100} | KEEP message | SORT message"
        );
        assertOK(process);
        assertThat(entityAsMap(process).get("values"), equalTo(List.of(List.of("a"), List.of("b"))));

        // The network event exists but is hidden by DLS, so querying for it returns nothing rather than leaking the row.
        Response network = runESQLCommand("eql_dls_user", "EQL eql-events \"network where true\" WITH {\"size\": 100} | KEEP message");
        assertOK(network);
        assertThat(entityAsMap(network).get("values"), equalTo(List.of()));

        for (String mode : List.of("sample", "sequence")) {
            String acrossCategories = "EQL eql-events \""
                + mode
                + " by host [process where true] [network where true]\" WITH {\"size\": 100}"
                + " | KEEP _sequence_stage, event.category | SORT _sequence_stage";
            Response admin = runESQLCommand("test-admin", acrossCategories);
            assertOK(admin);
            assertThat(mode, entityAsMap(admin).get("values"), equalTo(List.of(List.of(0, "process"), List.of(1, "network"))));

            Response hidden = runESQLCommand("eql_dls_user", acrossCategories);
            assertOK(hidden);
            assertThat(mode, entityAsMap(hidden).get("values"), equalTo(List.of()));

            Response visible = runESQLCommand(
                "eql_dls_user",
                "EQL eql-events \""
                    + mode
                    + " by host [process where true] [process where true]\" WITH {\"size\": 100} | KEEP message"
                    + " | SORT message"
            );
            assertOK(visible);
            assertThat(mode, entityAsMap(visible).get("values"), equalTo(List.of(List.of("a"), List.of("b"))));
        }

        // user2 has no privilege on eql-events: the EQL command is denied at resolution exactly like FROM.
        ResponseException denied = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("user2", "EQL eql-events \"process where true\"")
        );
        assertThat(denied.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(denied.getMessage(), containsString("Unknown index [eql-events]"));
    }

    /**
     * Field-level security must apply to the delegated EQL search as well: {@code eql_fls_user} is denied the
     * {@code message} field, so the {@code _source} the command fetches and converts to rows must not carry it — the
     * same {@code FieldSubsetReader} filtering a {@code FROM} source gets.
     */
    public void testEqlSourceCommandHonorsFieldLevelSecurity() throws IOException {
        assumeTrue(
            "requires the EQL source command",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.EQL_COMMAND.capabilityName()))
        );
        createIndex("eql-events-fls", Settings.EMPTY, """
            "properties":{"@timestamp":{"type":"date"},"event":{"properties":{"category":{"type":"keyword"}}},\
            "message":{"type":"keyword"}}
            """);
        for (String doc : List.of("""
            {"@timestamp":"2024-01-01T00:00:01Z","event":{"category":"process"},"message":"secret-a"}""", """
            {"@timestamp":"2024-01-01T00:00:02Z","event":{"category":"process"},"message":"secret-b"}""")) {
            Request indexDoc = new Request("POST", "/eql-events-fls/_doc");
            indexDoc.setJsonEntity(doc);
            assertOK(client().performRequest(indexDoc));
        }
        refresh("eql-events-fls");

        // The delegated EQL search fetches _source, which security filters, so the hidden message field must be absent
        // from every converted row while the granted fields remain.
        Response resp = runESQLCommand(
            "eql_fls_user",
            "EQL eql-events-fls \"process where true\" METADATA _source WITH {\"size\": 100} | KEEP _source"
        );
        assertOK(resp);
        @SuppressWarnings("unchecked")
        List<List<Object>> values = (List<List<Object>>) entityAsMap(resp).get("values");
        assertThat(values, hasSize(2));
        for (List<Object> row : values) {
            @SuppressWarnings("unchecked")
            Map<String, Object> source = (Map<String, Object>) row.get(0);
            assertThat("FLS-hidden field leaked into the EQL _source: " + source, source, not(hasKey("message")));
            assertThat("granted field must remain in the EQL _source: " + source, source, hasKey("@timestamp"));
        }
    }

    public void testFieldLevelSecurityAllow() throws Exception {
        Response resp = runESQLCommand("fls_user", "FROM index* | SORT value | LIMIT 1");
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "partial").entry("type", "text"),
                        matchesMap().entry("name", "value").entry("type", "double")
                    )
                )
                .entry("values", List.of(List.of("sales10.0", 10.0)))
        );
    }

    public void testFieldCapsCacheWithFieldLevelSecurity() throws Exception {
        String query = "FROM index | KEEP org | LIMIT 1";
        assertOK(runESQLCommand("test-admin", query));

        ResponseException e = expectThrows(ResponseException.class, () -> runESQLCommand("fls_user", query));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString("Unknown column [org]"));
    }

    public void testFieldCapsCacheWithFieldLevelSecurityThenUnrestricted() throws Exception {
        String query = "FROM index | KEEP org | LIMIT 1";
        ResponseException e = expectThrows(ResponseException.class, () -> runESQLCommand("fls_user", query));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString("Unknown column [org]"));

        assertOK(runESQLCommand("test-admin", query));
    }

    public void testFieldLevelSecurityAllowPartial() throws Exception {
        Request request = new Request("GET", "/index*/_field_caps");
        setUser(request, "fls_user");
        request.addParameter("error_trace", "true");
        request.addParameter("pretty", "true");
        request.addParameter("fields", "*");

        request = new Request("GET", "/index*/_search");
        setUser(request, "fls_user");
        request.addParameter("error_trace", "true");
        request.addParameter("pretty", "true");

        Response resp = runESQLCommand("fls_user", "FROM index* | SORT partial | LIMIT 1");
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "partial").entry("type", "text"),
                        matchesMap().entry("name", "value").entry("type", "double")
                    )
                )
                .entry("values", List.of(List.of("engineering20.0", 20.0)))
        );
    }

    public void testFieldLevelSecuritySpellingMistake() throws Exception {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("fls_user", "FROM index* | SORT parial | LIMIT 1")
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString("Unknown column [parial]"));
    }

    public void testFieldLevelSecurityNotAllowed() throws Exception {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("fls_user", "FROM index* | SORT org DESC | LIMIT 1")
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString("Unknown column [org]"));
    }

    /**
     * FLS-denied fields are invisible in field_caps, so the analyzer treats them as unmapped.
     * With {@code unmapped_fields="nullify"}, referencing the denied field yields a NULL column —
     * FLS is enforced and no data leaks.
     */
    public void testFieldLevelSecurityWithUnmappedFieldsNullify() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=NULLIFY support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW.capabilityName()))
        );
        // fls_user is granted [value, partial] on `index`; `org` is FLS-denied on every accessible index.
        Response resp = runESQLCommand("fls_user", "SET unmapped_fields=\"nullify\"; FROM index | KEEP value, org | SORT value | LIMIT 2");
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "value").entry("type", "double"),
                        matchesMap().entry("name", "org").entry("type", "null")
                    )
                )
                .entry("values", List.of(Arrays.asList(10.0, null), Arrays.asList(20.0, null)))
        );
    }

    /**
     * {@code FILLNULL ... ON *} sweeps up the columns the user can see, not the FLS-denied ones. fls_user is granted
     * [value, partial] on {@code index} and denied {@code org}, so the fill touches only the visible columns and the denied
     * field is neither revealed nor filled: it never appears as a column and its values never surface. See #163217.
     */
    public void testFieldLevelSecurityFillNullAllFieldsDoesNotRevealDeniedField() throws Exception {
        assumeTrue("requires FILLNULL capability", hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FILLNULL.capabilityName())));
        // "redacted" cannot be applied to the double `value`, which FILLNULL leaves unchanged with a warning; `value` holds no nulls
        // here anyway. The point is that `*` never reaches the denied `org`.
        Response resp = runESQLCommand(
            "fls_user",
            "FROM index | FILLNULL \"redacted\" ON * | SORT value",
            fillValueCouldNotBeAppliedTo("value")
        );
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), containsInAnyOrder("value", "partial"));
        assertThat(result.columnNames(), not(hasItem("org")));
        // the visible columns hold no nulls, so the fill changes nothing, and no denied value ("sales"/"engineering") appears
        assertThat(result.values("value"), equalTo(List.of(10.0, 20.0)));
        // The fill must change only the nulls of `partial`: read it without FILLNULL and fill by hand. A mode that reads the granted
        // field as null (see partialMayReadAsNull) has nulls there, and a field that holds a value must keep it.
        EsqlResult unfilled = esqlResult(runESQLCommand("fls_user", "FROM index | SORT value"));
        List<Object> before = unfilled.values("partial");
        // Each value is the row's own or, where the mode reads the field as null, null. Never another field's value such as the denied org.
        List<String> fixture = List.of("sales10.0", "engineering20.0");
        assertThat(before, hasSize(fixture.size()));
        for (int i = 0; i < fixture.size(); i++) {
            Object value = before.get(i);
            if (partialMayReadAsNull() && value == null) {
                continue;
            }
            assertThat(value, equalTo(fixture.get(i)));
        }
        List<Object> expected = new ArrayList<>();
        for (Object value : before) {
            expected.add(value == null ? "redacted" : value);
        }
        assertThat(result.values("partial"), equalTo(expected));
    }

    /**
     * Whether the granted text field {@code partial} may be read as null, in which case {@code FILLNULL "redacted" ON *} fills it. It
     * holds no nulls otherwise, so the fill changes nothing.
     */
    protected boolean partialMayReadAsNull() {
        return false;
    }

    /**
     * Naming an FLS-denied field in {@code FILLNULL} does not bypass FLS. The denied {@code org} is invisible to the analyzer,
     * so it is an unknown column, exactly as a direct reference to it would be. See #163217.
     */
    public void testFieldLevelSecurityFillNullOnDeniedFieldByNameIsUnknownColumn() throws Exception {
        assumeTrue("requires FILLNULL capability", hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FILLNULL.capabilityName())));
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("fls_user", "FROM index | FILLNULL \"redacted\" ON org")
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString("Unknown column [org]"));
    }

    /**
     * With {@code unmapped_fields="nullify"} an FLS-denied field becomes a NULL column that carries no data. Naming it in
     * {@code FILLNULL} must not turn that column into a channel for the hidden values: the fill value is the user's own literal,
     * never the denied data, and the real {@code org} values never surface. See #163217.
     */
    public void testFieldLevelSecurityFillNullOnNullifiedDeniedFieldLeaksNothing() throws Exception {
        assumeTrue("requires FILLNULL capability", hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FILLNULL.capabilityName())));
        assumeTrue(
            "Requires unmapped_fields=NULLIFY support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW.capabilityName()))
        );
        // the denied org is a NULL column, so the fill cannot be applied to it: it is left unchanged (null) with a warning. The FILLNULL
        // is the first reference to org, so that it is the one that resolves the denied field as a nullified column.
        Response resp = runESQLCommand(
            "fls_user",
            "SET unmapped_fields=\"nullify\"; FROM index | FILLNULL \"redacted\" ON org | SORT value",
            fillValueCouldNotBeAppliedTo("org")
        );
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), containsInAnyOrder("value", "partial", "org"));
        assertThat(result.values("value"), equalTo(List.of(10.0, 20.0)));
        // the nullified column stays null, and is reported as such - the fill neither reveals nor substitutes the denied data
        assertThat(result.values("org"), equalTo(Arrays.asList(null, null)));
        assertThat(result.type("org"), equalTo("null"));
    }

    /**
     * The {@code ON *} form under {@code unmapped_fields="nullify"}: a denied field kept as a NULL column is swept up by {@code *}
     * like any other, but it still carries no denied data, so the fill cannot leak the hidden values. See #163217.
     */
    public void testFieldLevelSecurityFillNullAllFieldsOverNullifiedDeniedFieldLeaksNothing() throws Exception {
        assumeTrue("requires FILLNULL capability", hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FILLNULL.capabilityName())));
        assumeTrue(
            "Requires unmapped_fields=NULLIFY support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW.capabilityName()))
        );
        // `*` sweeps up the nullified org, but the fill still cannot be applied to a NULL column, so it is left unchanged (null)
        Response resp = runESQLCommand(
            "fls_user",
            "SET unmapped_fields=\"nullify\"; FROM index | KEEP value, org | FILLNULL \"redacted\" ON * | SORT value",
            fillValueCouldNotBeAppliedTo("value", "org")
        );
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), containsInAnyOrder("value", "org"));
        assertThat(result.values("value"), equalTo(List.of(10.0, 20.0)));
        assertThat(result.values("org"), equalTo(Arrays.asList(null, null)));
        assertThat(result.type("org"), equalTo("null"));
    }

    /**
     * Security-sensitive: with {@code unmapped_fields="load"} the engine attempts to read the
     * denied field from {@code _source}. FLS must also strip the field from {@code _source},
     * so the loaded value must be null — otherwise FLS is bypassed.
     */
    public void testFieldLevelSecurityWithUnmappedFieldsLoad() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        Response resp = runESQLCommand("fls_user", "SET unmapped_fields=\"load\"; FROM index | KEEP value, org | SORT value | LIMIT 2");
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "value").entry("type", "double"),
                        matchesMap().entry("name", "org").entry("type", "keyword")
                    )
                )
                .entry("values", List.of(Arrays.asList(10.0, null), Arrays.asList(20.0, null)))
        );
    }

    /**
     * For {@code fls_user}, {@code partial} is FLS-allowed on {@code index} but denied on
     * {@code indexpartial} — i.e. partially unmapped. With {@code nullify}, rows from the
     * FLS-denied index must show null for the partially-unmapped attribute.
     */
    public void testFieldLevelSecurityPartiallyUnmappedNullify() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=NULLIFY support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW.capabilityName()))
        );
        Response resp = runESQLCommand(
            "fls_user",
            "SET unmapped_fields=\"nullify\"; FROM index,indexpartial METADATA _index " + "| KEEP _index, value, partial | SORT value"
        );
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        @SuppressWarnings("unchecked")
        List<List<Object>> values = (List<List<Object>>) respMap.get("values");
        assertThat(
            values,
            equalTo(
                List.of(
                    List.of("index", 10.0, "sales10.0"),
                    List.of("index", 20.0, "engineering20.0"),
                    Arrays.asList("indexpartial", 32.0, null),
                    Arrays.asList("indexpartial", 40.0, null)
                )
            )
        );
    }

    /**
     * Security-sensitive: with {@code load} on a partially FLS-denied field, rows from the
     * permitted index ({@code index}) must surface real values, while rows from the denied
     * index ({@code indexpartial}) must remain null — FLS strips {@code _source} too.
     */
    public void testFieldLevelSecurityPartiallyUnmappedLoad() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        // The text field [partial] is unmapped in some of the queried indices and cannot be implicitly loaded, so a non-loadable
        // field warning is emitted. That warning is covered elsewhere; here we just ignore it.
        Response resp = runESQLCommand(
            "fls_user",
            "SET unmapped_fields=\"load\"; FROM index,indexpartial METADATA _index " + "| KEEP _index, value, partial | SORT value",
            WarningsHandler.PERMISSIVE
        );
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        @SuppressWarnings("unchecked")
        List<List<Object>> values = (List<List<Object>>) respMap.get("values");
        assertThat(
            values,
            equalTo(
                List.of(
                    List.of("index", 10.0, "sales10.0"),
                    List.of("index", 20.0, "engineering20.0"),
                    Arrays.asList("indexpartial", 32.0, null),
                    Arrays.asList("indexpartial", 40.0, null)
                )
            )
        );
    }

    /**
     * See <a href="https://github.com/elastic/elasticsearch/issues/148297">#148297</a>:
     * {@code SET unmapped_fields="load"} must not expose values read from {@code _source} when FLS disables {@code _source}
     * ({@code grant: ["*"], except: ["_source"]}).
     */
    public void testFieldLevelSecuritySourceDisabledWithUnmappedFieldsLoad() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        String query = "SET unmapped_fields=\"load\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | KEEP value, org, salary, hire_date, ip_addr | SORT value | LIMIT 10";
        List<MapMatcher> expectedColumns = List.of(
            matchesMap().entry("name", "value").entry("type", "double"),
            matchesMap().entry("name", "org").entry("type", "keyword"),
            matchesMap().entry("name", "salary").entry("type", "keyword"),
            matchesMap().entry("name", "hire_date").entry("type", "keyword"),
            matchesMap().entry("name", "ip_addr").entry("type", "keyword")
        );

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry(
                    "values",
                    List.of(
                        List.of(10.0, "sales", "100000", "2024-01-01", "10.0.0.1"),
                        List.of(20.0, "engineering", "200000", "2023-06-15", "10.0.0.2")
                    )
                )
        );

        // _source denied: every unmapped column must be null even though the JSON contained the value;
        // the mapped `value` still loads from doc values.
        Response noSourceResp = runESQLCommand("fls_partial_no_source_user", query);
        assertOK(noSourceResp);
        assertMap(
            entityAsMap(noSourceResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry("values", List.of(Arrays.asList(10.0, null, null, null, null), Arrays.asList(20.0, null, null, null, null)))
        );

        // _source denied AND mapped `value` denied: all columns null. FLS hides `value` from the mapping
        // entirely, so it surfaces as keyword (the unmapped default) rather than its declared type.
        Response noSourceNoValueResp = runESQLCommand("fls_no_source_no_value_user", query);
        assertOK(noSourceNoValueResp);
        assertMap(
            entityAsMap(noSourceNoValueResp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "value").entry("type", "keyword"),
                        matchesMap().entry("name", "org").entry("type", "keyword"),
                        matchesMap().entry("name", "salary").entry("type", "keyword"),
                        matchesMap().entry("name", "hire_date").entry("type", "keyword"),
                        matchesMap().entry("name", "ip_addr").entry("type", "keyword")
                    )
                )
                .entry("values", List.of(Arrays.asList(null, null, null, null, null), Arrays.asList(null, null, null, null, null)))
        );
    }

    /**
     * Verifies FLS field exclusions are honoured even when the user can read {@code _source}: with
     * {@code SET unmapped_fields="load"}, the mapped {@code value} and the unmapped {@code org} must
     * both come back {@code null} for {@code fls_deny_value_org_user} (grant {@code *}, except
     * {@code value, org}), confirming neither the doc-values path (mapped) nor the source-load path
     * (unmapped) bypasses the FLS exception list.
     */
    public void testFieldLevelSecurityFieldDeniedWithUnmappedFieldsLoad() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        String query = "SET unmapped_fields=\"load\"; FROM " + INDEX_PARTIAL_MAPPING + " | KEEP value, org | SORT value | LIMIT 10";

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "value").entry("type", "double"),
                        matchesMap().entry("name", "org").entry("type", "keyword")
                    )
                )
                .entry("values", List.of(List.of(10.0, "sales"), List.of(20.0, "engineering")))
        );

        // FLS hides `value` from the mapping entirely, so it surfaces as keyword (the unmapped default).
        Response restrictedResp = runESQLCommand("fls_deny_value_org_user", query);
        assertOK(restrictedResp);
        assertMap(
            entityAsMap(restrictedResp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "value").entry("type", "keyword"),
                        matchesMap().entry("name", "org").entry("type", "keyword")
                    )
                )
                .entry("values", List.of(Arrays.asList(null, null), Arrays.asList(null, null)))
        );
    }

    /**
     * The {@code LOAD_ALL} counterpart of {@link #testFieldLevelSecurityFieldDeniedWithUnmappedFieldsLoad}: only {@code salary} is
     * referenced, so it is a column, and every unmapped {@code _source} key, {@code salary} included, lands in the
     * {@code _unmapped_fields} object. An FLS-denied field must not be one of them. {@code fls_deny_value_org_user} is denied the mapped
     * {@code value} and the unmapped {@code org}, so neither may show up, while the admin running the same query sees both.
     */
    public void testFieldLevelSecurityFieldDeniedWithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        // Sorting on the unmapped salary keeps the row order stable for both users; the only mapped field is denied below.
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | SORT salary | LIMIT 10"
            + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), column("salary", "keyword"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(10.0, "100000", Map.of("hire_date", "2024-01-01", "ip_addr", "10.0.0.1", "org", "sales", "salary", 100000)),
                        List.of(
                            20.0,
                            "200000",
                            Map.of("hire_date", "2023-06-15", "ip_addr", "10.0.0.2", "org", "engineering", "salary", 200000)
                        )
                    )
                )
        );

        Response restrictedResp = runESQLCommand("fls_deny_value_org_user", query);
        assertOK(restrictedResp);
        assertMap(
            entityAsMap(restrictedResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("salary", "keyword"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of("100000", Map.of("hire_date", "2024-01-01", "ip_addr", "10.0.0.1", "salary", 100000)),
                        List.of("200000", Map.of("hire_date", "2023-06-15", "ip_addr", "10.0.0.2", "salary", 200000))
                    )
                )
        );
    }

    /**
     * Naming an FLS-denied field does not make its key reappear. A named field keeps its key in {@code _unmapped_fields}, as any column
     * does, so the denial is what has to keep it out: {@code fls_deny_value_org_user} gets {@code org} as a column of nulls, and no
     * {@code org} key, while the admin gets both. A regression would be silent here, since naming the field used to hide its key.
     */
    public void testFieldLevelSecurityFieldDeniedAndNamedWithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | WHERE org == \"sales\" OR org == \"engineering\" OR salary IS NOT NULL | EVAL named = org | SORT salary | LIMIT 10"
            + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        column("value", "double"),
                        column("org", "keyword"),
                        column("salary", "keyword"),
                        column("named", "keyword"),
                        unmappedFieldsColumn()
                    )
                )
                .entry(
                    "values",
                    List.of(
                        List.of(
                            10.0,
                            "sales",
                            "100000",
                            "sales",
                            Map.of("hire_date", "2024-01-01", "ip_addr", "10.0.0.1", "org", "sales", "salary", 100000)
                        ),
                        List.of(
                            20.0,
                            "engineering",
                            "200000",
                            "engineering",
                            Map.of("hire_date", "2023-06-15", "ip_addr", "10.0.0.2", "org", "engineering", "salary", 200000)
                        )
                    )
                )
        );

        Response restrictedResp = runESQLCommand("fls_deny_value_org_user", query);
        assertOK(restrictedResp);
        assertMap(
            entityAsMap(restrictedResp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(column("org", "keyword"), column("salary", "keyword"), column("named", "keyword"), unmappedFieldsColumn())
                )
                .entry(
                    "values",
                    List.of(
                        Arrays.asList(null, "100000", null, Map.of("hire_date", "2024-01-01", "ip_addr", "10.0.0.1", "salary", 100000)),
                        Arrays.asList(null, "200000", null, Map.of("hire_date", "2023-06-15", "ip_addr", "10.0.0.2", "salary", 200000))
                    )
                )
        );
    }

    /**
     * An ungrouped {@code MIN}/{@code MAX} over an integer field can be answered from segment metadata, which spans every document
     * of the segment. Document-level security hides documents without deleting them from the segment, so the answer must still
     * come from the documents the role may see.
     */
    public void testDLS_MinMaxIgnoresFilteredDocuments() throws Exception {
        String query = "FROM min-max-dls | STATS min_n = MIN(n), max_n = MAX(n)";
        List<MapMatcher> expectedColumns = List.of(column("min_n", "integer"), column("max_n", "integer"));

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk().entry("columns", expectedColumns).entry("values", List.of(List.of(1, 100)))
        );

        Response dlsResp = runESQLCommand("dls_user", query);
        assertOK(dlsResp);
        assertMap(entityAsMap(dlsResp), matchesMap().extraOk().entry("columns", expectedColumns).entry("values", List.of(List.of(5, 5))));
    }

    public void testDLS_DoesNotExposeFilteredDocuments_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | SORT value | LIMIT 10"
            + dropModeSpecificColumns();
        List<MapMatcher> expectedColumns = List.of(column("value", "double"), unmappedFieldsColumn());

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry("values", List.of(List.of(10.0, PARTIAL_MAPPING_SALES), List.of(20.0, PARTIAL_MAPPING_ENGINEERING)))
        );

        Response dlsResp = runESQLCommand("dls_partial_mapping_user", query);
        assertOK(dlsResp);
        assertMap(
            entityAsMap(dlsResp),
            matchesMap().extraOk().entry("columns", expectedColumns).entry("values", List.of(List.of(10.0, PARTIAL_MAPPING_SALES)))
        );
    }

    public void testDLS_DoesNotLeakFieldOfFilteredDocument_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
            + " | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        assertAdminBaselineForLoadAllTests(query);

        Response dlsResp = runESQLCommand("dls_unmapped_load_all_user", query);
        assertOK(dlsResp);
        assertMap(
            entityAsMap(dlsResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(
                            10.0,
                            Map.of("org", "sales", "profile.public_id", "p1", "profile.ssn", "111-11-1111", "tags", List.of("red", "blue"))
                        )
                    )
                )
        );
    }

    public void testDLS_LoadAllFilterOnUnmappedField() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | WHERE org == \"engineering\" | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), column("org", "keyword"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(
                            20.0,
                            "engineering",
                            Map.of("hire_date", "2023-06-15", "ip_addr", "10.0.0.2", "org", "engineering", "salary", 200000)
                        )
                    )
                )
        );

        Response dlsResp = runESQLCommand("dls_partial_mapping_user", query);
        assertOK(dlsResp);
        assertThat(esqlResult(dlsResp).rows(), hasSize(0));
    }

    public void testFLS_SourceDisabled_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | SORT value | LIMIT 10"
            + dropModeSpecificColumns();
        List<MapMatcher> expectedColumns = List.of(column("value", "double"), unmappedFieldsColumn());

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry("values", List.of(List.of(10.0, PARTIAL_MAPPING_SALES), List.of(20.0, PARTIAL_MAPPING_ENGINEERING)))
        );

        Response noSourceResp = runESQLCommand("fls_partial_no_source_user", query);
        assertOK(noSourceResp);
        assertMap(
            entityAsMap(noSourceResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry("values", List.of(Arrays.asList(10.0, null), Arrays.asList(20.0, null)))
        );
    }

    public void testFLS_GrantList_DoesNotReturnUngrantedFields_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
            + " | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        assertAdminBaselineForLoadAllTests(query);

        Response grantedResp = runESQLCommand("fls_unmapped_load_all_grant_value_user", query);
        assertOK(grantedResp);
        assertMap(
            entityAsMap(grantedResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry("values", List.of(Arrays.asList(10.0, null), Arrays.asList(15.0, null), Arrays.asList(20.0, null)))
        );
    }

    public void testFLS_GrantListReturnsGrantedField_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        Response resp = runESQLCommand(
            "fls_unmapped_load_all_grant_value_org_user",
            "SET unmapped_fields=\"LOAD_ALL\"; FROM "
                + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
                + " | SORT value | LIMIT 10"
                + dropModeSpecificColumns()
        );
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(10.0, Map.of("org", "sales")),
                        List.of(15.0, Map.of("org", "marketing")),
                        List.of(20.0, Map.of("org", "engineering"))
                    )
                )
        );
    }

    public void testFLS_ExceptNestedLeaf_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        Response resp = runESQLCommand(
            "fls_unmapped_load_all_except_ssn_user",
            "SET unmapped_fields=\"LOAD_ALL\"; FROM "
                + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
                + " | SORT value | LIMIT 10"
                + dropModeSpecificColumns()
        );
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(10.0, Map.of("org", "sales", "profile.public_id", "p1", "tags", List.of("red", "blue"))),
                        List.of(15.0, Map.of("org", "marketing", "profile.public_id", "p3", "tags", "yellow")),
                        List.of(
                            20.0,
                            Map.of("org", "engineering", "profile.public_id", "p2", "secret_note", "quarterly-forecast", "tags", "green")
                        )
                    )
                )
        );
    }

    public void testFLS_WildcardProjections_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String prefix = "SET unmapped_fields=\"LOAD_ALL\"; FROM " + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL;

        // org* is inside the pattern, so the denied `org` has to be excluded by FLS rather than by the projection.
        Response keepResp = runESQLCommand(
            "fls_unmapped_load_all_except_org_user",
            prefix + " | KEEP profile*, org*, value | SORT value | LIMIT 10"
        );
        assertOK(keepResp);
        assertMap(
            entityAsMap(keepResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(10.0, Map.of("profile.public_id", "p1", "profile.ssn", "111-11-1111")),
                        List.of(15.0, Map.of("profile.public_id", "p3", "profile.ssn", "333-33-3333")),
                        List.of(20.0, Map.of("profile.public_id", "p2", "profile.ssn", "222-22-2222"))
                    )
                )
        );

        Response dropResp = runESQLCommand(
            "fls_unmapped_load_all_except_org_user",
            prefix + " | DROP profile* | SORT value | LIMIT 10" + dropModeSpecificColumns()
        );
        assertOK(dropResp);
        EsqlResult dropResult = esqlResult(dropResp);
        assertThat(dropResult.columnNames(), containsInAnyOrder("value", "_unmapped_fields"));
        assertThat(dropResult.unmappedFieldNames(), equalTo(Set.of("secret_note", "tags")));
    }

    public void testNetZeroProjection_OnUnmappedField_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        Response resp = runESQLCommand(
            "fls_unmapped_load_all_except_org_user",
            // Wildcards keep the pattern non-NONE, so the synthetic column is still planned; every leaf is then filtered out,
            // leaving the rows with nothing but an all-null _unmapped_fields column.
            "SET unmapped_fields=\"LOAD_ALL\"; FROM "
                + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
                + " | KEEP profile*, tags | DROP profile*, tags | LIMIT 10"
        );
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), equalTo(List.of("_unmapped_fields")));
        assertThat(result.values("_unmapped_fields"), equalTo(Arrays.asList(null, null, null)));
    }

    public void testFLS_DeniedFieldNotInUnmappedFields_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM index | SORT value | LIMIT 10" + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertThat(esqlResult(adminResp).columnNames(), hasItem("org"));

        Response resp = runESQLCommand("fls_user", query);
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), containsInAnyOrder("value", "partial", "_unmapped_fields"));
        assertThat(result.unmappedFieldNames(), equalTo(Set.of()));
    }

    public void testFLS_Filter_OnDeniedFieldMatchesNothing_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM index | WHERE org == \"sales\" | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        EsqlResult adminResult = esqlResult(adminResp);
        assertThat(adminResult.values("value"), equalTo(List.of(10.0)));
        assertThat(adminResult.values("org"), equalTo(List.of("sales")));

        Response resp = runESQLCommand("fls_user", query);
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), containsInAnyOrder("value", "partial", "org", "_unmapped_fields"));
        assertThat(result.rows(), equalTo(List.of()));
    }

    public void testFLS_And_DSL_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | SORT value | LIMIT 10"
            + dropModeSpecificColumns();
        Response resp = runESQLCommand("dls_fls_partial_mapping_user", query);
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry("values", List.of(List.of(10.0, Map.of("hire_date", "2024-01-01", "ip_addr", "10.0.0.1", "salary", 100000))))
        );
    }

    public void testFLS_SourceDisabled_MultiIndex_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
            + ", "
            + INDEX_FULL_MAPPING
            + " METADATA _index | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        EsqlResult adminResult = esqlResult(adminResp);
        assertThat(
            adminResult.columnNames(),
            containsInAnyOrder("_index", "value", "org", "salary", "hire_date", "ip_addr", "_unmapped_fields")
        );
        // org is mapped on the full-mapping index only, so the unmapped index keeps its key.
        assertThat(adminResult.unmappedFieldNames(), equalTo(Set.of("org", "profile.public_id", "profile.ssn", "secret_note", "tags")));

        Response resp = runESQLCommand("fls_unmapped_load_all_per_index_access_user", query);
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(
            result.columnNames(),
            containsInAnyOrder("_index", "value", "org", "salary", "hire_date", "ip_addr", "_unmapped_fields")
        );
        assertThat(result.unmappedFieldNames(), equalTo(Set.of()));
        // `org` is mapped on the full-mapping index, so the column exists; the source-denied index must contribute nulls, not values.
        assertThat(result.values("org"), equalTo(Arrays.asList(null, null, null, "marketing", "support")));
        assertThat(
            result.values("_index"),
            equalTo(
                Arrays.asList(
                    INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL,
                    INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL,
                    INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL,
                    INDEX_FULL_MAPPING,
                    INDEX_FULL_MAPPING
                )
            )
        );
    }

    public void testDLS_InlineStats_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        assumeTrue(
            "Requires INLINE STATS under unmapped_fields=LOAD_ALL",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_INLINE_STATS.capabilityName()))
        );
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
            + " | INLINE STATS total = COUNT(*) | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        EsqlResult adminResult = esqlResult(adminResp);
        assertThat(adminResult.columnNames(), containsInAnyOrder("value", "_unmapped_fields", "total"));
        assertThat(adminResult.unmappedFieldNames(), equalTo(Set.of("org", "profile.public_id", "profile.ssn", "secret_note", "tags")));
        assertThat(adminResult.values("total"), equalTo(List.of(3, 3, 3)));

        Response dlsResp = runESQLCommand("dls_unmapped_load_all_user", query);
        assertOK(dlsResp);
        EsqlResult dlsResult = esqlResult(dlsResp);
        assertThat(dlsResult.columnNames(), containsInAnyOrder("value", "_unmapped_fields", "total"));
        assertThat(dlsResult.unmappedFieldNames(), equalTo(Set.of("org", "profile.public_id", "profile.ssn", "tags")));
        assertThat(dlsResult.values("total"), equalTo(List.of(1)));
    }

    public void testLookupJoin_OnUnmappedKey_StillReturnsLeftSide_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        Response resp = runESQLCommand(
            "fls_unmapped_load_all_lookup_join_user",
            "SET unmapped_fields=\"LOAD_ALL\"; FROM "
                + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
                + " | LOOKUP JOIN lookup-user2 ON org | SORT profile.public_id | LIMIT 10"
                + dropModeSpecificColumns()
        );
        assertOK(resp);
        EsqlResult result = esqlResult(resp);
        assertThat(result.columnNames(), containsInAnyOrder("value", "org", "profile.public_id", "_unmapped_fields"));
        assertThat(result.values("profile.public_id"), equalTo(List.of("p1", "p2", "p3")));
        assertThat(
            result.values("_unmapped_fields"),
            equalTo(
                List.of(
                    Map.of("org", "sales", "profile.public_id", "p1", "profile.ssn", "111-11-1111", "tags", List.of("red", "blue")),
                    Map.of(
                        "org",
                        "engineering",
                        "profile.public_id",
                        "p2",
                        "profile.ssn",
                        "222-22-2222",
                        "secret_note",
                        "quarterly-forecast",
                        "tags",
                        "green"
                    ),
                    Map.of("org", "marketing", "profile.public_id", "p3", "profile.ssn", "333-33-3333", "tags", "yellow")
                )
            )
        );
        assertThat(result.values("org"), equalTo(List.of("sales", "engineering", "marketing")));
        assertThat(result.values("value"), equalTo(Arrays.asList(40.0, null, 32.0)));
    }

    /**
     * A columnar index with flattened unmapped fields keeps them in its {@code _unmapped} field, which field-level security does
     * not filter by key. Every unmapped field read or searched there is checked against the role on its own.
     */
    public void testFLS_HidesUnmappedFieldKeptInTheUnmappedField() throws Exception {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        assumeTrue(
            "unmapped fields are read from the _unmapped field",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.UNMAPPED_FIELDS_RESOLVED_BY_SHARD.capabilityName()))
        );
        Settings settings = Settings.builder().put("index.mode", "columnar").put("index.number_of_shards", 1).build();
        createIndex(
            INDEX_UNMAPPED_CONTAINER,
            settings,
            "\"dynamic\": \"flattened\", \"properties\": { \"other\": { \"type\": \"keyword\" } }"
        );
        Request indexDoc = new Request("PUT", INDEX_UNMAPPED_CONTAINER + "/_doc/1?refresh=true");
        indexDoc.setJsonEntity("""
            { "k": "a", "visible": "v", "other": "x" }""");
        client().performRequest(indexDoc);

        String from = "SET unmapped_fields=\"load\"; FROM " + INDEX_UNMAPPED_CONTAINER;
        assertMap(
            entityAsMap(runESQLCommand("fls_unmapped_container_user", from + " | KEEP k, visible | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(Arrays.asList(null, "v")))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_unmapped_container_user", from + " | WHERE k == \"a\" | STATS c = COUNT(*)")),
            matchesMap().extraOk().entry("values", List.of(List.of(0)))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_unmapped_container_user", from + " | STATS c = COUNT(k)")),
            matchesMap().extraOk().entry("values", List.of(List.of(0)))
        );
        assertMap(
            entityAsMap(runESQLCommand("test-admin", from + " | WHERE k == \"a\" | KEEP k, visible | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(List.of("a", "v")))
        );
    }

    /**
     * Field-level security hides a key of a flattened field as it hides a mapped field: it reads as null and no filter on it
     * matches. The flattened field's storage holds every key and cannot be filtered per key, so a role that grants only some keys
     * loses the storage whole and the granted keys read as null too.
     */
    public void testFLS_HidesAKeyOfAFlattenedField() throws Exception {
        assumeTrue(
            "a name under a flattened field is a field",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FLATTENED_KEYS.capabilityName()))
        );
        createIndex(INDEX_FLATTENED_KEYS, Settings.EMPTY, "\"properties\": { \"attrs\": { \"type\": \"flattened\" } }");
        Request indexDoc = new Request("PUT", INDEX_FLATTENED_KEYS + "/_doc/1?refresh=true");
        indexDoc.setJsonEntity("""
            { "attrs": { "bar": "a", "baz": "b" } }""");
        client().performRequest(indexDoc);

        String from = "FROM " + INDEX_FLATTENED_KEYS;
        assertMap(
            entityAsMap(runESQLCommand("test-admin", from + " | KEEP attrs.bar, attrs.baz | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(List.of("a", "b")))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_flattened_key_user", from + " | KEEP attrs.bar, attrs.baz | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(Arrays.asList(null, null)))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_flattened_key_user", from + " | WHERE attrs.bar == \"a\" | STATS c = COUNT(*)")),
            matchesMap().extraOk().entry("values", List.of(List.of(0)))
        );

        // Under load, an index that does not map attrs makes the key a field some shards may not map
        createIndex(INDEX_FLATTENED_KEYS + "-other", Settings.EMPTY, "\"dynamic\": false, \"properties\": {}");
        String load = "SET unmapped_fields=\"load\"; FROM " + INDEX_FLATTENED_KEYS + "*";
        assertMap(
            entityAsMap(runESQLCommand("fls_flattened_key_user", load + " | KEEP attrs.bar, attrs.baz | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(Arrays.asList(null, null)))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_flattened_key_user", load + " | WHERE attrs.bar == \"a\" | STATS c = COUNT(*)")),
            matchesMap().extraOk().entry("values", List.of(List.of(0)))
        );
    }

    /**
     * An index that does not map {@code k} keeps it in {@code _source}, where the shard reads it and runs a pushed filter on it.
     * Field-level security hides it there as it hides a mapped field: it reads as null and no filter on it matches.
     */
    public void testFLS_HidesUnmappedFieldReadFromSource() throws Exception {
        assumeTrue(
            "unmapped fields are resolved by each shard",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.UNMAPPED_FIELDS_RESOLVED_BY_SHARD.capabilityName()))
        );
        createIndex(INDEX_UNMAPPED_SOURCE, Settings.EMPTY, "\"dynamic\": false, \"properties\": { \"other\": { \"type\": \"keyword\" } }");
        Request indexDoc = new Request("PUT", INDEX_UNMAPPED_SOURCE + "/_doc/1?refresh=true");
        indexDoc.setJsonEntity("""
            { "k": "a", "visible": "v", "other": "x" }""");
        client().performRequest(indexDoc);

        String from = "SET unmapped_fields=\"load\"; FROM " + INDEX_UNMAPPED_SOURCE;
        assertMap(
            entityAsMap(runESQLCommand("fls_unmapped_container_user", from + " | KEEP k, visible | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(Arrays.asList(null, "v")))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_unmapped_container_user", from + " | WHERE k == \"a\" | STATS c = COUNT(*)")),
            matchesMap().extraOk().entry("values", List.of(List.of(0)))
        );
        assertMap(
            entityAsMap(runESQLCommand("fls_unmapped_container_user", from + " | STATS c = COUNT(k)")),
            matchesMap().extraOk().entry("values", List.of(List.of(0)))
        );
        assertMap(
            entityAsMap(runESQLCommand("test-admin", from + " | WHERE k == \"a\" | KEEP k, visible | LIMIT 10")),
            matchesMap().extraOk().entry("values", List.of(List.of("a", "v")))
        );
    }

    public void testLookupJoin_UnmappedSourceField_NotReturned_WithUnmappedFieldsLoadAll() throws Exception {
        assumeUnmappedFieldsLoadAll();
        String query = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
            + INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
            + " | LOOKUP JOIN "
            + LOOKUP_INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL
            + " ON org | SORT value | LIMIT 10"
            + dropModeSpecificColumns();

        for (String user : List.of("test-admin", "lookup_unmapped_load_all_user", "fls_lookup_unmapped_load_all_user")) {
            Response resp = runESQLCommand(user, query);
            assertOK(resp);
            EsqlResult result = esqlResult(resp);
            assertThat(result.columnNames(), containsInAnyOrder("value", "org", "_unmapped_fields"));
            // org is the join key, which the query names, and it keeps its key.
            assertThat(result.unmappedFieldNames(), equalTo(Set.of("org", "profile.public_id", "profile.ssn", "secret_note", "tags")));
        }
    }

    /**
     * Verifies that FLS rules apply per-index in multi-index queries: {@code fls_per_index_access_user}
     * has {@code _source} denied on {@link #INDEX_PARTIAL_MAPPING} but unrestricted access to
     * {@link #INDEX_FULL_MAPPING}, so {@code org} must come back as {@code null} only for the rows from
     * the source-denied index. {@code org} is unmapped on the first index and mapped as keyword on the
     * second — i.e. partially-mapped keyword.
     */
    public void testFieldLevelSecuritySourceDisabledMultiIndex() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        String query = "SET unmapped_fields=\"load\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + ", "
            + INDEX_FULL_MAPPING
            + " METADATA _index | KEEP _index, value, org | SORT value | LIMIT 10";
        Response resp = runESQLCommand("fls_per_index_access_user", query);
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "_index").entry("type", "keyword"),
                        matchesMap().entry("name", "value").entry("type", "double"),
                        matchesMap().entry("name", "org").entry("type", "keyword")
                    )
                )
                .entry(
                    "values",
                    List.of(
                        Arrays.asList(INDEX_PARTIAL_MAPPING, 10.0, null),
                        Arrays.asList(INDEX_PARTIAL_MAPPING, 20.0, null),
                        List.of(INDEX_FULL_MAPPING, 30.0, "marketing"),
                        List.of(INDEX_FULL_MAPPING, 40.0, "support")
                    )
                )
        );
    }

    /**
     * Multi-index variant where the partially-mapped fields are non-KEYWORD types ({@code long},
     * {@code date}, {@code ip}) — the regression surface called out in #144228 / #144109. The same
     * fields are unmapped on {@link #INDEX_PARTIAL_MAPPING} (where {@code _source} is denied) and
     * fully mapped on {@link #INDEX_FULL_MAPPING}. With {@code unmapped_fields="load"}, the
     * source-denied unmapped rows must not leak via the typed source-loader paths and must come back
     * {@code null}; the mapped rows continue to load from doc values.
     */
    public void testFieldLevelSecuritySourceDisabledMultiIndexPartialMappingNonKeyword() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        String query = "SET unmapped_fields=\"load\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + ", "
            + INDEX_FULL_MAPPING
            + " METADATA _index | KEEP _index, value, salary, hire_date, ip_addr | SORT value | LIMIT 10";
        Response resp = runESQLCommand("fls_per_index_access_user", query);
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "_index").entry("type", "keyword"),
                        matchesMap().entry("name", "value").entry("type", "double"),
                        matchesMap().entry("name", "salary").entry("type", "long"),
                        matchesMap().entry("name", "hire_date").entry("type", "date"),
                        matchesMap().entry("name", "ip_addr").entry("type", "ip")
                    )
                )
                .entry(
                    "values",
                    List.of(
                        Arrays.asList(INDEX_PARTIAL_MAPPING, 10.0, null, null, null),
                        Arrays.asList(INDEX_PARTIAL_MAPPING, 20.0, null, null, null),
                        List.of(INDEX_FULL_MAPPING, 30.0, 300000, "2022-03-01T00:00:00.000Z", "10.0.0.3"),
                        List.of(INDEX_FULL_MAPPING, 40.0, 400000, "2021-11-20T00:00:00.000Z", "10.0.0.4")
                    )
                )
        );
    }

    /**
     * Variant of {@link #testFieldLevelSecuritySourceDisabledWithUnmappedFieldsLoad} that runs the unmapped
     * values through explicit per-type casts, exercising the long/date/ip conversion paths. The restricted user
     * must still see {@code null} for every unmapped column.
     */
    public void testFieldLevelSecuritySourceDisabledWithUnmappedFieldsLoadAndCast() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        String query = "SET unmapped_fields=\"load\"; FROM "
            + INDEX_PARTIAL_MAPPING
            + " | EVAL salary = salary::long, hire_date = hire_date::date, ip_addr = ip_addr::ip "
            + "| KEEP value, salary, hire_date, ip_addr | SORT value | LIMIT 10";
        List<MapMatcher> expectedColumns = List.of(
            matchesMap().entry("name", "value").entry("type", "double"),
            matchesMap().entry("name", "salary").entry("type", "long"),
            matchesMap().entry("name", "hire_date").entry("type", "date"),
            matchesMap().entry("name", "ip_addr").entry("type", "ip")
        );

        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry(
                    "values",
                    List.of(
                        List.of(10.0, 100000, "2024-01-01T00:00:00.000Z", "10.0.0.1"),
                        List.of(20.0, 200000, "2023-06-15T00:00:00.000Z", "10.0.0.2")
                    )
                )
        );

        Response restrictedResp = runESQLCommand("fls_partial_no_source_user", query);
        assertOK(restrictedResp);
        assertMap(
            entityAsMap(restrictedResp),
            matchesMap().extraOk()
                .entry("columns", expectedColumns)
                .entry("values", List.of(Arrays.asList(10.0, null, null, null), Arrays.asList(20.0, null, null, null)))
        );
    }

    /**
     * Same scenario as {@link #testFieldLevelSecuritySourceDisabledWithUnmappedFieldsLoad}, but without
     * {@code unmapped_fields="load"} the unmapped fields stay invisible to ES|QL. Mapped fields still load
     * from doc values, and {@code SET unmapped_fields="load"} is set anyway to prove the code path is exercised.
     */
    public void testFieldLevelSecuritySourceDisabledMappedFieldsStillReadable() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );
        Response resp = runESQLCommand(
            "fls_partial_no_source_user",
            "SET unmapped_fields=\"load\"; FROM " + INDEX_PARTIAL_MAPPING + " | KEEP value | SORT value | LIMIT 10"
        );
        assertOK(resp);
        assertMap(
            entityAsMap(resp),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "value").entry("type", "double")))
                .entry("values", List.of(List.of(10.0), List.of(20.0)))
        );
    }

    public void testFieldLevelSecurityWithConstantKeyword() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );

        var hidden = "hidden_value";

        putConstantKeywordMapping("index", hidden);

        // FLS hides the field from field caps, so default ES|QL should not resolve it.
        ResponseException unknownField = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("fls_user", "FROM index | EVAL projected = test_constant | KEEP value, projected | SORT value | LIMIT 2")
        );
        assertThat(unknownField.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(unknownField.getResponse().getEntity()), containsString("Unknown column [test_constant]"));

        // unmapped_fields=load may introduce the name, but must not recover the mapping-backed constant.
        Response projection = runESQLCommand("fls_user", """
            SET unmapped_fields="load";
            FROM index
            | EVAL projected = test_constant
            | KEEP value, projected
            | SORT value
            | LIMIT 2
            """);
        assertOK(projection);
        assertMap(
            entityAsMap(projection),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "value").entry("type", "double"),
                        matchesMap().entry("name", "projected").entry("type", "keyword")
                    )
                )
                .entry("values", List.of(Arrays.asList(10.0, null), Arrays.asList(20.0, null)))
        );

        // A filtered field must not affect predicate evaluation.
        Response correctGuess = runESQLCommand("fls_user", """
            SET unmapped_fields="load";
            FROM index
            | WHERE test_constant == "hidden_value"
            | KEEP value
            | SORT value
            | LIMIT 2
            """);
        assertOK(correctGuess);
        assertMap(
            entityAsMap(correctGuess),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "value").entry("type", "double")))
                .entry("values", List.of())
        );
    }

    public void testFieldLevelSecurityWithConstantKeywordVisibleOnOneIndex() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );

        putConstantKeywordMapping("index", "visible");
        putConstantKeywordMapping("index-user1", "hidden");

        Response projection = runESQLCommand("fls_cross_index_user", """
            SET unmapped_fields="load";
            FROM index,index-user1 METADATA _index
            | KEEP _index, test_constant
            | SORT _index
            """);
        assertOK(projection);
        assertMap(
            entityAsMap(projection),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "_index").entry("type", "keyword"),
                        matchesMap().entry("name", "test_constant").entry("type", "keyword")
                    )
                )
                .entry(
                    "values",
                    List.of(
                        List.of("index", "visible"),
                        List.of("index", "visible"),
                        Arrays.asList("index-user1", null),
                        Arrays.asList("index-user1", null)
                    )
                )
        );

        // The mapping constant from an index where the field is not visible must not affect predicate evaluation.
        Response hiddenGuess = runESQLCommand("fls_cross_index_user", """
            SET unmapped_fields="load";
            FROM index,index-user1 METADATA _index
            | WHERE test_constant == "hidden"
            | KEEP _index
            | SORT _index
            """);
        assertOK(hiddenGuess);
        assertMap(
            entityAsMap(hiddenGuess),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "_index").entry("type", "keyword")))
                .entry("values", List.of())
        );

        // Control: the field remains usable on the index where FLS permits it.
        Response visibleGuess = runESQLCommand("fls_cross_index_user", """
            SET unmapped_fields="load";
            FROM index,index-user1 METADATA _index
            | WHERE test_constant == "visible"
            | KEEP _index
            | SORT _index
            """);
        assertOK(visibleGuess);
        assertMap(
            entityAsMap(visibleGuess),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "_index").entry("type", "keyword")))
                .entry("values", List.of(List.of("index"), List.of("index")))
        );

        Response statsCount = runESQLCommand("fls_cross_index_user", """
            SET unmapped_fields="load";
            FROM index,index-user1 METADATA _index
            | STATS visible = COUNT(test_constant), rows = COUNT(*) BY _index
            | SORT _index
            """);
        assertOK(statsCount);
        assertMap(
            entityAsMap(statsCount),
            matchesMap().extraOk()
                .entry(
                    "columns",
                    List.of(
                        matchesMap().entry("name", "visible").entry("type", "long"),
                        matchesMap().entry("name", "rows").entry("type", "long"),
                        matchesMap().entry("name", "_index").entry("type", "keyword")
                    )
                )
                .entry("values", List.of(List.of(2, 2, "index"), List.of(0, 2, "index-user1")))
        );
    }

    public void testFieldLevelSecurityWithRuntimeMappingTargetingConstantKeyword() throws Exception {
        Request putMapping = new Request("PUT", "/index/_mapping");
        putMapping.setJsonEntity("""
            {
              "runtime": {
                "constant_values_count": {
                  "type": "long",
                  "script": "emit(doc['test_constant'].size())"
                }
              },
              "properties": {
                "test_constant": {
                  "type": "constant_keyword",
                  "value": "hidden_value"
                }
              }
            }
            """);
        assertOK(client().performRequest(putMapping));

        var visibleResponse = runESQLCommand("test-admin", "FROM index | KEEP constant_values_count");
        assertOK(visibleResponse);
        assertMap(
            entityAsMap(visibleResponse),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "constant_values_count").entry("type", "long")))
                .entry("values", List.of(List.of(1), List.of(1)))
        );

        var hiddenResponse = runESQLCommand("fls_user", "FROM index | KEEP constant_values_count");
        assertOK(hiddenResponse);
        assertMap(
            entityAsMap(hiddenResponse),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "constant_values_count").entry("type", "long")))
                .entry("values", List.of(List.of(0), List.of(0)))
        );
    }

    public void testFieldLevelSecurityWithConstantKeywordAlias() throws Exception {
        assumeTrue(
            "Requires unmapped_fields=LOAD support",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.capabilityName()))
        );

        Request putMapping = new Request("PUT", "/index/_mapping");
        putMapping.setJsonEntity("""
            {
              "properties": {
                "test_constant": {
                  "type": "constant_keyword",
                  "value": "hidden_value"
                },
                "constant_value_alias": {
                  "type": "alias",
                  "path": "test_constant"
                }
              }
            }
            """);
        assertOK(client().performRequest(putMapping));

        // Positive control: the alias resolves normally without FLS.
        Response adminResponse = runESQLCommand("test-admin", """
            FROM index
            | KEEP constant_value_alias
            | LIMIT 2
            """);
        assertOK(adminResponse);
        assertMap(
            entityAsMap(adminResponse),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "constant_value_alias").entry("type", "keyword")))
                .entry("values", List.of(List.of("hidden_value"), List.of("hidden_value")))
        );

        // Field Caps checks the alias's concrete target, so the alias isn't in the
        // restricted user's coordinator schema.
        ResponseException unknownField = expectThrows(
            ResponseException.class,
            () -> runESQLCommand("fls_alias_user", "FROM index | KEEP constant_value_alias")
        );
        assertThat(unknownField.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(unknownField.getResponse().getEntity()), containsString("Unknown column [constant_value_alias]"));

        // LOAD can introduce the alias name, but must not recover the value of its
        // restricted concrete target.
        Response projection = runESQLCommand("fls_alias_user", """
            SET unmapped_fields="load";
            FROM index
            | KEEP constant_value_alias
            | LIMIT 2
            """);
        assertOK(projection);
        assertMap(
            entityAsMap(projection),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "constant_value_alias").entry("type", "keyword")))
                .entry("values", List.of(Arrays.asList((Object) null), Arrays.asList((Object) null)))
        );

        // Guessing the hidden constant through the alias must not match rows.
        Response filtered = runESQLCommand("fls_alias_user", """
            SET unmapped_fields="load";
            FROM index
            | WHERE constant_value_alias == "hidden_value"
            | STATS rows = COUNT(*)
            """);
        assertOK(filtered);
        assertMap(
            entityAsMap(filtered),
            matchesMap().extraOk()
                .entry("columns", List.of(matchesMap().entry("name", "rows").entry("type", "long")))
                .entry("values", List.of(List.of(0)))
        );
    }

    private void putConstantKeywordMapping(String index, String value) throws IOException {
        Request putMapping = new Request("PUT", "/" + index + "/_mapping");
        putMapping.setJsonEntity("""
            {
              "properties": {
                "test_constant": {
                  "type": "constant_keyword",
                  "value": "%s"
                }
              }
            }
            """.formatted(value));
        assertOK(client().performRequest(putMapping));
    }

    public void testRowCommand() throws Exception {
        String user = randomFrom("test-admin", "user1", "user2");
        Response resp = runESQLCommand(user, "row a = 5, b = 2 | stats count=sum(b) by a");
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "count", "type", "long"), Map.of("name", "a", "type", "integer")))
        );
        assertThat(respMap.get("values"), equalTo(List.of(List.of(2, 5))));
    }

    public void testExplain() throws Exception {
        assumeTrue("EXPLAIN is snapshot only", Build.current().isSnapshot());
        for (String user : List.of("test-admin", "user1")) {
            Response resp = runExplainCommand(user, "EXPLAIN (FROM index | WHERE value > 10 | STATS sum=sum(value))");
            assertOK(resp);
            Map<String, Object> respMap = entityAsMap(resp);
            @SuppressWarnings("unchecked")
            List<Map<String, String>> columns = (List<Map<String, String>>) respMap.get("columns");
            // Verify we have the expected columns
            assertThat(columns.size(), equalTo(6));
            assertThat(columns.get(0).get("name"), equalTo("cluster"));
            assertThat(columns.get(1).get("name"), equalTo("node"));
            assertThat(columns.get(2).get("name"), equalTo("role"));
            assertThat(columns.get(3).get("name"), equalTo("type"));
            assertThat(columns.get(4).get("name"), equalTo("plan"));
            assertThat(columns.get(5).get("name"), equalTo("plan_json"));

            @SuppressWarnings("unchecked")
            List<List<Object>> values = (List<List<Object>>) respMap.get("values");
            // Should have at least coordinator plans
            assertThat(values.size(), org.hamcrest.Matchers.greaterThanOrEqualTo(3));

            // Check for expected plan types
            boolean hasParsedPlan = false;
            boolean hasOptimizedLogicalPlan = false;
            boolean hasOptimizedPhysicalPlan = false;
            boolean hasLocalLogicalPlan = false;
            boolean hasLocalPhysicalPlan = false;
            for (List<Object> row : values) {
                String role = (String) row.get(2);
                String type = (String) row.get(3);
                String plan = (String) row.get(4);

                if ("coordinator".equals(role) && "parsedPlan".equals(type)) {
                    hasParsedPlan = true;
                    assertThat("Parsed plan should contain UnresolvedRelation", plan, containsString("UnresolvedRelation"));
                }
                if ("coordinator".equals(role) && "optimizedLogicalPlan".equals(type)) {
                    hasOptimizedLogicalPlan = true;
                    assertThat("Optimized logical plan should contain EsRelation", plan, containsString("EsRelation"));
                }
                if ("coordinator".equals(role) && "optimizedPhysicalPlan".equals(type)) {
                    hasOptimizedPhysicalPlan = true;
                    // Coordinator physical plan should contain FragmentExec (to be sent to data nodes)
                    assertThat("Coordinator physical plan should contain FragmentExec", plan, containsString("FragmentExec"));
                }
                if ("data".equals(role) && "optimizedLocalLogicalPlan".equals(type)) {
                    hasLocalLogicalPlan = true;
                    // Optimized local logical plan should contain EsRelation (not LocalRelation) when using real search contexts
                    assertThat("Optimized local logical plan should contain EsRelation", plan, containsString("EsRelation"));
                    // Should contain Aggregate based on the query
                    assertThat("Optimized local logical plan should contain Aggregate", plan, containsString("Aggregate"));
                }
                if ("data".equals(role) && "localPhysicalPlan".equals(type)) {
                    hasLocalPhysicalPlan = true;
                    // Local physical plan should contain an Elasticsearch execution node
                    assertThat(
                        "Local physical plan should contain an Es*Exec node",
                        plan,
                        anyOf(containsString("EsQueryExec"), containsString("EsStatsQueryExec"))
                    );
                    // Should not contain FragmentExec - that should be mapped to concrete operators
                    assertThat("Local physical plan should not contain FragmentExec", plan, not(containsString("FragmentExec")));
                }
            }
            assertThat("Should have parsed plan", hasParsedPlan, is(true));
            assertThat("Should have optimized logical plan", hasOptimizedLogicalPlan, is(true));
            assertThat("Should have optimized physical plan", hasOptimizedPhysicalPlan, is(true));
            assertThat("Should have optimized local logical plan from data node", hasLocalLogicalPlan, is(true));
            assertThat("Should have local physical plan from data node", hasLocalPhysicalPlan, is(true));
        }
    }

    private void validateDlsFlsViewException(Response response, String expectedViewNames) throws IOException {
        assertThat(response.getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        Map<String, Object> entity = entityAsMap(response.getEntity());
        assertThat(entity, hasKey("error"));
        Object error = entity.get("error");
        if (error instanceof Map<?, ?> errorMap) {
            assertThat(errorMap, hasKey("reason"));
            assertThat(errorMap, hasKey("views_with_dls_or_fls"));
            assertThat(
                errorMap.get("reason"),
                equalTo(
                    "Views with document or field level security restrictions are not supported."
                        + " Remove DLS/FLS restrictions from the affected views in the role definition,"
                        + " or exclude them from the request."
                )
            );
            assertThat(errorMap.get("views_with_dls_or_fls"), equalTo(expectedViewNames));
        } else {
            fail("unexpected error format: " + error);
        }
    }

    /**
     * Run an EXPLAIN command - does not add LIMIT since EXPLAIN doesn't support downstream commands.
     */
    private Response runExplainCommand(String user, String command) throws IOException {
        XContentBuilder json = JsonXContent.contentBuilder();
        json.startObject();
        json.field("query", command);
        addRandomPragmas(json);
        json.endObject();
        Request request = new Request("POST", "_query");
        request.setJsonEntity(Strings.toString(json));
        request.addParameter("error_trace", "true");
        // EXPLAIN queries may trigger a default limit warning, so ignore warnings
        request.setOptions(runAsUserOptions(user, WarningsHandler.PERMISSIVE));
        return client().performRequest(request);
    }

    public void testEnrich() throws Exception {
        createEnrichPolicy();
        try {
            createIndex("test-enrich", Settings.EMPTY, """
                "properties":{"timestamp": {"type": "long"}, "song_id": {"type": "keyword"}, "duration": {"type": "double"}}
                """);
            record Listen(long timestamp, String songId, double duration) {

            }
            var listens = List.of(
                new Listen(1, "s1", 1.0),
                new Listen(2, "s2", 2.0),
                new Listen(3, "s1", 3.0),
                new Listen(4, "s3", 1.0),
                new Listen(5, "s4", 1.5),
                new Listen(6, "s1", 2.5),
                new Listen(7, "s1", 3.5),
                new Listen(8, "s2", 5.0),
                new Listen(8, "s1", 0.5),
                new Listen(8, "s3", 0.25),
                new Listen(8, "s4", 1.25)
            );
            int numDocs = between(100, 1000);
            for (int i = 0; i < numDocs; i++) {
                final Listen listen;
                if (i < listens.size()) {
                    listen = listens.get(i);
                } else {
                    listen = new Listen(100 + i, "s" + between(1, 5), randomIntBetween(1, 10));
                }
                Request indexDoc = new Request("PUT", "/test-enrich/_doc/" + i);
                String doc = Strings.toString(
                    JsonXContent.contentBuilder()
                        .startObject()
                        .field("timestamp", listen.timestamp)
                        .field("song_id", listen.songId)
                        .field("duration", listen.duration)
                        .endObject()
                );
                indexDoc.setJsonEntity(doc);
                client().performRequest(indexDoc);
            }
            refresh("test-enrich");

            var from = "FROM test-enrich ";
            var stats = " | stats total_duration = sum(duration) by artist | sort artist ";
            var enrich = " | ENRICH songs ON song_id ";
            var topN = " | sort timestamp | limit " + listens.size() + " ";
            var filter = " | where timestamp <= " + listens.size();

            var commands = List.of(
                from + enrich + filter + stats,
                from + filter + enrich + stats,
                from + topN + enrich + stats,
                from + enrich + topN + stats
            );
            for (String command : commands) {
                for (String user : List.of("user1", "user4")) {
                    Response resp = runESQLCommand(user, command);
                    Map<String, Object> respMap = entityAsMap(resp);
                    assertThat(
                        respMap.get("values"),
                        equalTo(List.of(List.of(2.75, "Disturbed"), List.of(10.5, "Eagles"), List.of(8.25, "Linkin Park")))
                    );
                }

                ResponseException resp = expectThrows(
                    ResponseException.class,
                    () -> runESQLCommand(
                        "user5",
                        "FROM test-enrich | ENRICH songs ON song_id | stats total_duration = sum(duration) by artist | sort artist"
                    )
                );
                assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
            }
        } finally {
            removeEnrichPolicy();
        }
    }

    public void testLookupJoinIndexAllowed() throws Exception {
        testLookupJoinIndexAllowedHelper(false);
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        testLookupJoinIndexAllowedHelper(true);
    }

    private void testLookupJoinIndexAllowedHelper(boolean useExpressionJoin) throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );

        String query = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, org";
        Response resp = runESQLCommand("metadata1_read2", query);
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        assertThat(respMap.get("values"), equalTo(List.of(List.of(40.0, "sales"))));

        // user is not allowed to use the alias (but is allowed to use the index)
        String aliasQuery = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-second-alias ON value_left == value | KEEP x, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-second-alias ON value | KEEP x, org";
        expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", aliasQuery));

        // user is not allowed to use the index (but is allowed to use the alias)
        String indexQuery = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, org";
        expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_alias_read2", indexQuery));

        // user has permission on the alias, and can read the key
        resp = runESQLCommand("metadata1_alias_read2", aliasQuery);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        assertThat(respMap.get("values"), equalTo(List.of(List.of(40.0, "sales"))));

        // user has permission on the alias, but can't read the key (doc level security at role level)
        String aliasQuery2 = useExpressionJoin
            ? "ROW x = 32.0 | EVAL value_left = x | LOOKUP JOIN lookup-second-alias ON value_left == value | KEEP x, org"
            : "ROW x = 32.0 | EVAL value = x | LOOKUP JOIN lookup-second-alias ON value | KEEP x, org";
        resp = runESQLCommand("metadata1_alias_read2", aliasQuery2);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        List<?> values = (List<?>) respMap.get("values");
        assertThat(values.size(), is(1));
        List<?> row = (List<?>) values.get(0);
        assertThat(row.size(), is(2));
        assertThat(row.get(0), is(32.0));
        assertThat(row.get(1), is(nullValue()));

        // user has permission on the alias, the alias has a filter that doesn't allow to see the value
        String aliasQuery3 = useExpressionJoin
            ? "ROW x = 12.0 | EVAL value_left = x | LOOKUP JOIN lookup-first-alias ON value_left == value | KEEP x, org"
            : "ROW x = 12.0 | EVAL value = x | LOOKUP JOIN lookup-first-alias ON value | KEEP x, org";
        resp = runESQLCommand("alias_user1", aliasQuery3);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        values = (List<?>) respMap.get("values");
        assertThat(values.size(), is(1));
        row = (List<?>) values.get(0);
        assertThat(row.size(), is(2));
        assertThat(row.get(0), is(12.0));
        assertThat(row.get(1), is(nullValue()));

        // user has permission on the alias, the alias has a filter that allows to see the value
        String aliasQuery4 = useExpressionJoin
            ? "ROW x = 31.0 | EVAL value_left = x | LOOKUP JOIN lookup-first-alias ON value_left == value | KEEP x, org"
            : "ROW x = 31.0 | EVAL value = x | LOOKUP JOIN lookup-first-alias ON value | KEEP x, org";
        resp = runESQLCommand("alias_user1", aliasQuery4);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        assertThat(respMap.get("values"), equalTo(List.of(List.of(31.0, "sales"))));
    }

    @SuppressWarnings("unchecked")
    public void testLookupJoinDocLevelSecurity() throws Exception {
        testLookupJoinDocLevelSecurityHelper(false);
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        testLookupJoinDocLevelSecurityHelper(true);
    }

    private void testLookupJoinDocLevelSecurityHelper(boolean useExpressionJoin) throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );
        String query = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, org";
        Response resp = runESQLCommand("dls_user", query);
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );

        assertThat(respMap.get("values"), equalTo(List.of(Arrays.asList(40.0, null))));

        query = useExpressionJoin
            ? "ROW x = 32.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, org"
            : "ROW x = 32.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, org";
        resp = runESQLCommand("dls_user", query);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        assertThat(respMap.get("values"), equalTo(List.of(List.of(32.0, "marketing"))));

        // same, but with a user that has two dls roles that allow him more visibility

        query = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, org";
        resp = runESQLCommand("dls_user2", query);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );

        assertThat(respMap.get("values"), equalTo(List.of(Arrays.asList(40.0, "sales"))));

        query = useExpressionJoin
            ? "ROW x = 32.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, org"
            : "ROW x = 32.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, org";
        resp = runESQLCommand("dls_user2", query);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(List.of(Map.of("name", "x", "type", "double"), Map.of("name", "org", "type", "keyword")))
        );
        assertThat(respMap.get("values"), equalTo(List.of(List.of(32.0, "marketing"))));

    }

    @SuppressWarnings("unchecked")
    public void testLookupJoinFieldLevelSecurity() throws Exception {
        testLookupJoinFieldLevelSecurityHelper(false);
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        testLookupJoinFieldLevelSecurityHelper(true);
    }

    private void testLookupJoinFieldLevelSecurityHelper(boolean useExpressionJoin) throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );

        String query = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, value, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, value, org";
        Response resp = runESQLCommand("fls_user2", query);
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(
                List.of(
                    Map.of("name", "x", "type", "double"),
                    Map.of("name", "value", "type", "double"),
                    Map.of("name", "org", "type", "keyword")
                )
            )
        );

        String query2 = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-user2 ON value_left == value | KEEP x, value, org, other"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-user2 ON value | KEEP x, value, org, other";
        resp = runESQLCommand("fls_user3", query2);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(
                List.of(
                    Map.of("name", "x", "type", "double"),
                    Map.of("name", "value", "type", "double"),
                    Map.of("name", "org", "type", "keyword"),
                    Map.of("name", "other", "type", "keyword")
                )
            )

        );

        resp = runESQLCommand("fls_user4", query);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(
                List.of(
                    Map.of("name", "x", "type", "double"),
                    Map.of("name", "value", "type", "double"),
                    Map.of("name", "org", "type", "keyword")
                )
            )
        );

        ResponseException error = expectThrows(ResponseException.class, () -> runESQLCommand("fls_user4_1", query));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
        if (useExpressionJoin) {
            assertThat(error.getMessage(), containsString("Unknown column [value], did you mean [value_left]?"));
        } else {
            assertThat(error.getMessage(), containsString("Unknown column [value] in right side of join"));
        }
    }

    public void testLookupJoinFieldLevelSecurityOnAlias() throws Exception {
        testLookupJoinFieldLevelSecurityOnAliasHelper(false);
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        testLookupJoinFieldLevelSecurityOnAliasHelper(true);
    }

    private void testLookupJoinFieldLevelSecurityOnAliasHelper(boolean useExpressionJoin) throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );

        String query = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-second-alias ON value_left == value | KEEP x, value, org"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-second-alias ON value | KEEP x, value, org";
        Response resp = runESQLCommand("fls_user2_alias", query);
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(
                List.of(
                    Map.of("name", "x", "type", "double"),
                    Map.of("name", "value", "type", "double"),
                    Map.of("name", "org", "type", "keyword")
                )
            )
        );

        String query2 = useExpressionJoin
            ? "ROW x = 40.0 | EVAL value_left = x | LOOKUP JOIN lookup-second-alias ON value_left == value | KEEP x, value, org, other"
            : "ROW x = 40.0 | EVAL value = x | LOOKUP JOIN lookup-second-alias ON value | KEEP x, value, org, other";
        resp = runESQLCommand("fls_user3_alias", query2);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(
                List.of(
                    Map.of("name", "x", "type", "double"),
                    Map.of("name", "value", "type", "double"),
                    Map.of("name", "org", "type", "keyword"),
                    Map.of("name", "other", "type", "keyword")
                )
            )

        );

        resp = runESQLCommand("fls_user4_alias", query);
        assertOK(resp);
        respMap = entityAsMap(resp);
        assertThat(
            respMap.get("columns"),
            equalTo(
                List.of(
                    Map.of("name", "x", "type", "double"),
                    Map.of("name", "value", "type", "double"),
                    Map.of("name", "org", "type", "keyword")
                )
            )
        );

        ResponseException error = expectThrows(ResponseException.class, () -> runESQLCommand("fls_user4_1_alias", query));
        assertThat(error.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
        if (useExpressionJoin) {
            assertThat(error.getMessage(), containsString("Unknown column [value], did you mean [value_left]?"));
        } else {
            assertThat(error.getMessage(), containsString("Unknown column [value] in right side of join"));
        }
    }

    public void testLookupJoinIndexForbidden() throws Exception {
        testLookupJoinIndexForbiddenHelper(false);
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        testLookupJoinIndexForbiddenHelper(true);
    }

    private void testLookupJoinIndexForbiddenHelper(boolean useExpressionJoin) throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );

        String query1 = useExpressionJoin
            ? "FROM lookup-user2 | EVAL value_left = 10.0 | LOOKUP JOIN lookup-user1 ON value_left == value | KEEP x"
            : "FROM lookup-user2 | EVAL value = 10.0 | LOOKUP JOIN lookup-user1 ON value | KEEP x";
        var resp = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", query1));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-user1]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));

        String query2 = useExpressionJoin
            ? "FROM lookup-user2 | EVAL value_left = 10.0 | LOOKUP JOIN lookup-first-alias ON value_left == value | KEEP x"
            : "FROM lookup-user2 | EVAL value = 10.0 | LOOKUP JOIN lookup-first-alias ON value | KEEP x";
        resp = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", query2));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-first-alias]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));

        String query3 = useExpressionJoin
            ? "ROW x = 10.0 | EVAL value_left = x | LOOKUP JOIN lookup-user1 ON value_left == value | KEEP x"
            : "ROW x = 10.0 | EVAL value = x | LOOKUP JOIN lookup-user1 ON value | KEEP x";
        resp = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", query3));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-user1]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));

        String query4 = useExpressionJoin
            ? "ROW x = 10.0 | EVAL value_left = x | LOOKUP JOIN lookup-user1 ON value_left == value | KEEP x"
            : "ROW x = 10.0 | EVAL value = x | LOOKUP JOIN lookup-user1 ON value | KEEP x";
        resp = expectThrows(ResponseException.class, () -> runESQLCommand("alias_user1", query4));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-user1]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testLookupJoinWithRequestFilterMatchingNoDocs() throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );
        // Regression test: a request-level filter that matches no source documents used to cause the
        // lookup index field-caps request to be sent with an empty index expression. With security
        // enabled, IndicesAndAliasesResolver then expanded the empty expression to all authorised
        // indices (lookup-user1 and lookup-user2 for metadata1_read2), making the lookup join fail
        // with "Lookup Join requires a single lookup mode index; [...] resolves to multiple indices"
        // instead of returning an empty result set.
        // https://github.com/elastic/kibana/issues/277613
        Request request = new Request("POST", "_query");
        request.setJsonEntity("""
            {
                "query": "FROM index-user2 | LOOKUP JOIN lookup-user2 ON value | KEEP value, org | LIMIT 10",
                "filter": {"match_none": {}}
            }
            """);
        request.setOptions(runAsUserOptions("metadata1_read2", null));
        request.addParameter("error_trace", "true");
        Response resp = client().performRequest(request);
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        assertThat(respMap.get("values"), equalTo(List.of()));
    }

    public void testLookupJoinConstantKeywordRespectsFieldLevelSecurity() throws Exception {
        assumeTrue(
            "Requires LOOKUP JOIN capability",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.JOIN_LOOKUP_V12.capabilityName()))
        );

        putConstantKeywordMapping("lookup-user2", "hidden_value");

        String query = "ROW value = 40.0 | LOOKUP JOIN lookup-user2 ON value";

        Response admin = runESQLCommand("test-admin", query);
        assertOK(admin);
        EsqlResult adminResult = esqlResult(admin);
        assertThat(adminResult.values("org"), equalTo(List.of("sales")));
        assertThat(adminResult.values("test_constant"), equalTo(List.of("hidden_value")));

        Response restricted = runESQLCommand("fls_user2", query);
        assertOK(restricted);
        EsqlResult restrictedResult = esqlResult(restricted);
        assertThat(restrictedResult.values("org"), equalTo(List.of("sales")));
        assertThat(restrictedResult.columnNames(), not(hasItem("test_constant")));
    }

    public void testFromLookupIndexForbidden() throws Exception {
        var resp = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", "FROM lookup-user1"));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-user1]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));

        resp = expectThrows(ResponseException.class, () -> runESQLCommand("metadata1_read2", "FROM lookup-first-alias"));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-first-alias]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));

        resp = expectThrows(ResponseException.class, () -> runESQLCommand("alias_user1", "FROM lookup-user1"));
        assertThat(resp.getMessage(), containsString("Unknown index [lookup-user1]"));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
    }

    public void testListQueryAllowed() throws Exception {
        Request request = new Request("GET", "_query/queries");
        setUser(request, "user_with_monitor_privileges");
        var resp = client().performRequest(request);
        assertOK(resp);
    }

    public void testListQueryForbidden() throws Exception {
        Request request = new Request("GET", "_query/queries");
        setUser(request, "user_without_monitor_privileges");
        var resp = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(resp.getMessage(), containsString("this action is granted by the cluster privileges [monitor_esql,monitor,manage,all]"));
    }

    public void testGetQueryAllowed() throws Exception {
        // This is a bit tricky, since there is no such running query. We just make sure it didn't fail on forbidden privileges.
        setUser(GET_QUERY_REQUEST, "user_with_monitor_privileges");
        var resp = expectThrows(ResponseException.class, () -> client().performRequest(GET_QUERY_REQUEST));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), not(equalTo(403)));
    }

    public void testGetQueryForbidden() throws Exception {
        setUser(GET_QUERY_REQUEST, "user_without_monitor_privileges");
        var resp = expectThrows(ResponseException.class, () -> client().performRequest(GET_QUERY_REQUEST));
        assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(resp.getMessage(), containsString("this action is granted by the cluster privileges [monitor_esql,monitor,manage,all]"));
    }

    @SuppressWarnings("unchecked")
    public void testGetViewAllowed() throws Exception {
        {
            var resp = getView("user1", randomFrom(new String[] { "view-user1", "view" }, new String[] { "*" }, new String[] { "_all" }));
            assertOK(resp);
            var respMap = entityAsMap(resp);
            var views = (List<Map<String, Object>>) respMap.get("views");
            assertThat(views.size(), equalTo(2));
            assertThat(views.stream().map(entry -> entry.get("name")).toList(), containsInAnyOrder("view", "view-user1"));
        }
        {
            var resp = getView("user2", randomFrom("view-user2", "*", "_all"));
            assertOK(resp);
            var respMap = entityAsMap(resp);
            var views = (List<Map<String, Object>>) respMap.get("views");
            assertThat(views.size(), equalTo(1));
            assertThat(views.getFirst().get("name"), equalTo("view-user2"));
        }
        {
            var resp = getView("test-admin");
            assertOK(resp);
            var respMap = entityAsMap(resp);
            var views = (List<Map<String, Object>>) respMap.get("views");
            assertThat(views.size(), equalTo(3));
        }
    }

    public void testGetViewForbidden() {
        {
            var resp = expectThrows(ResponseException.class, () -> getView("user_without_monitor_privileges", "view-user1"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [read_view_metadata,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> getView("user2", "view-user1"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [read_view_metadata,manage_view,manage,all]"))
            );
        }
    }

    @SuppressWarnings("unchecked")
    public void testGetViewWildcardNoIndices() throws Exception {
        var resp = getView("user1", "view-user2*");
        assertOK(resp);
        var respMap = entityAsMap(resp);
        var views = (List<Map<String, Object>>) respMap.get("views");
        assertThat(views, hasSize(0));
    }

    @SuppressWarnings("unchecked")
    public void testGetViewWildcardAndConcrete() throws Exception {
        var resp = getView("user1", "view-user1", "vie*");
        assertOK(resp);
        var respMap = entityAsMap(resp);
        var views = (List<Map<String, Object>>) respMap.get("views");
        var viewNames = views.stream().map(entry -> entry.get("name")).collect(Collectors.toSet());
        assertThat(viewNames, hasSize(2));
        assertThat(viewNames, containsInAnyOrder("view", "view-user1"));
    }

    public void testCreateViewAllowed() throws Exception {
        createView("user1", "other-view-user1", "FROM index | KEEP value, org");
        createView("user2", "other-view-user2", "FROM index | KEEP value, org");
    }

    public void testCreateViewForbidden() {
        {
            var resp = expectThrows(ResponseException.class, () -> createView("user2", "other-view-user1", "FROM index | KEEP value, org"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [create_view,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> createView("user1", "other-view-user2", "FROM index | KEEP value, org"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [create_view,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> createView("user3", "any-name", "FROM index | KEEP value, org"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [create_view,manage_view,manage,all]"))
            );
        }
    }

    @SuppressWarnings("unchecked")
    public void testUpdateViewAllowed() throws Exception {
        {
            createView("user1", "view-user1", "FROM index | KEEP value | STATS sum=sum(value)");
            var resp = getView("user1", "view-user1");
            assertOK(resp);
            var respMap = entityAsMap(resp);
            var views = (List<Map<String, Object>>) respMap.get("views");
            assertThat(views.size(), equalTo(1));
            assertThat(views.getFirst().get("query"), equalTo("FROM index | KEEP value | STATS sum=sum(value)"));
        }
        {
            createView("user2", "view-user2", "FROM index | STATS count=COUNT(*)");
            var resp = getView("user2", "view-user2");
            assertOK(resp);
            var respMap = entityAsMap(resp);
            var views = (List<Map<String, Object>>) respMap.get("views");
            assertThat(views.size(), equalTo(1));
            assertThat(views.getFirst().get("query"), equalTo("FROM index | STATS count=COUNT(*)"));
        }
        {
            createView("test-admin", "view-user1", "FROM index | LIMIT 10");
            var resp = getView("test-admin", "view-user1");
            assertOK(resp);
            var respMap = entityAsMap(resp);
            var views = (List<Map<String, Object>>) respMap.get("views");
            assertThat(views.size(), equalTo(1));
            assertThat(views.getFirst().get("query"), equalTo("FROM index | LIMIT 10"));
        }
    }

    public void testUpdateViewForbidden() {
        {
            var resp = expectThrows(ResponseException.class, () -> createView("user2", "view-user1", "FROM index | KEEP value, org"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [create_view,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> createView("user1", "view-user2", "FROM index | KEEP value, org"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [create_view,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> createView("user3", "view-user1", "FROM index | KEEP value, org"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [create_view,manage_view,manage,all]"))
            );
        }
    }

    public void testDeleteViewAllowed() throws Exception {
        createView("user1", "other-view-user1", "FROM index | KEEP value, org");
        createView("user2", "other-view-user2", "FROM index | KEEP value, org");
        createView("test-admin", "other-view-admin", "FROM index | KEEP value, org");

        {
            var resp = deleteView("user1", "other-view-user1");
            assertOK(resp);
        }
        {
            var resp = deleteView("user2", "other-view-user2");
            assertOK(resp);
        }
        {
            var resp = deleteView("test-admin", "other-view-admin");
            assertOK(resp);
        }
    }

    public void testDeleteViewForbidden() {
        {
            var resp = expectThrows(ResponseException.class, () -> deleteView("user2", "view-user1"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [delete_view,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> deleteView("user1", "view-user2"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [delete_view,manage_view,manage,all]"))
            );
        }
        {
            var resp = expectThrows(ResponseException.class, () -> deleteView("user3", "view-user1"));
            assertThat(resp.getResponse().getStatusLine().getStatusCode(), equalTo(403));
            assertThat(
                resp.getMessage(),
                anyOf(containsString("this action is granted by the index privileges [delete_view,manage_view,manage,all]"))
            );
        }
    }

    @SuppressWarnings("unchecked")
    public void testGetViewWildcard() throws Exception {
        Response resp = getView("user1", randomFrom("vie*", "*", "*iew*"));
        assertOK(resp);
        Map<String, Object> respMap = entityAsMap(resp);
        List<Map<String, Object>> views = (List<Map<String, Object>>) respMap.get("views");
        var viewNames = views.stream().map(view -> view.get("name")).collect(Collectors.toSet());
        assertThat(viewNames, hasSize(2));
        assertThat(viewNames, containsInAnyOrder("view-user1", "view"));
    }

    // TODO: use named privileges when available — https://github.com/elastic/elasticsearch/issues/147017
    public void testDataSourceCrudForbiddenWithoutClusterManage() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        // user2 has cluster: []. All three data source actions are cluster-level → 403.
        for (String path : List.of("/_query/data_source/ds_x", "/_query/data_source")) {
            Request get = new Request("GET", path);
            setUser(get, "user2");
            ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(get));
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        }

        Request put = new Request("PUT", "/_query/data_source/ds_x");
        put.setJsonEntity("{\"type\":\"s3\"}");
        setUser(put, "user2");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(put));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(403));

        Request del = new Request("DELETE", "/_query/data_source/ds_x");
        setUser(del, "user2");
        ex = expectThrows(ResponseException.class, () -> client().performRequest(del));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(403));
    }

    public void testDatasetCrudForbiddenWithoutIndexManage() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        // user3 has only `read` on `index`. Dataset actions need index `manage`.
        Request put = new Request("PUT", "/_query/dataset/index");
        put.setJsonEntity("{\"data_source\":\"parent\",\"resource\":\"s3://b/\"}");
        setUser(put, "user3");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(put));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(403));

        Request del = new Request("DELETE", "/_query/dataset/index");
        setUser(del, "user3");
        ex = expectThrows(ResponseException.class, () -> client().performRequest(del));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(403));
    }

    public void testDataSourceAdminListEmpty() throws IOException {
        // Verifies GET /_query/data_source returns 200 with an empty data_sources array when none
        // are registered. Tests in this class run in random order and may leave security_it_shared_ds
        // behind, so we clear all data sources as test-admin first (and reset the lazy-init flag so
        // ensureSecurityItDatasourcesForTests() can run again for later tests).
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        deleteAllDataSourcesAsAdmin();
        Request req = new Request("GET", "/_query/data_source");
        Response resp = client().performRequest(req);
        assertOK(resp);
        Map<String, Object> body = entityAsMap(resp);
        assertThat(body.get("data_sources"), equalTo(List.of()));
    }

    private static final Request GET_QUERY_REQUEST = new Request(
        "GET",
        "_query/queries/FmJKWHpFRi1OU0l5SU1YcnpuWWhoUWcZWDFuYUJBeW1TY0dKM3otWUs2bDJudzo1Mg=="
    );

    private void createEnrichPolicy() throws Exception {
        createIndex("songs", Settings.EMPTY, """
            "properties":{"song_id": {"type": "keyword"}, "title": {"type": "keyword"}, "artist": {"type": "keyword"} }
            """);
        record Song(String id, String title, String artist) {

        }

        var songs = List.of(
            new Song("s1", "Hotel California", "Eagles"),
            new Song("s2", "In The End", "Linkin Park"),
            new Song("s3", "Numb", "Linkin Park"),
            new Song("s4", "The Sound Of Silence", "Disturbed")
        );
        for (int i = 0; i < songs.size(); i++) {
            var song = songs.get(i);
            Request indexDoc = new Request("PUT", "/songs/_doc/" + i);
            String doc = Strings.toString(
                JsonXContent.contentBuilder()
                    .startObject()
                    .field("song_id", song.id)
                    .field("title", song.title)
                    .field("artist", song.artist)
                    .endObject()
            );
            indexDoc.setJsonEntity(doc);
            client().performRequest(indexDoc);
        }
        refresh("songs");

        Request createEnrich = new Request("PUT", "/_enrich/policy/songs");
        createEnrich.setJsonEntity("""
            {
                "match": {
                    "indices": "songs",
                    "match_field": "song_id",
                    "enrich_fields": ["title", "artist"]
                }
            }
            """);
        client().performRequest(createEnrich);
        client().performRequest(new Request("PUT", "_enrich/policy/songs/_execute"));
    }

    private void removeEnrichPolicy() throws Exception {
        client().performRequest(new Request("DELETE", "_enrich/policy/songs"));
    }

    public void testDataStream() throws IOException {
        createDataStream();
        MapMatcher twoResults = matchesMap().extraOk().entry("values", matchesList().item(matchesList().item(2)));
        MapMatcher oneResult = matchesMap().extraOk().entry("values", matchesList().item(matchesList().item(1)));
        assertMap(entityAsMap(runESQLCommand("logs_foo_all", "FROM logs-foo | STATS COUNT(*)")), twoResults);
        assertMap(entityAsMap(runESQLCommand("logs_foo_16_only", "FROM logs-foo | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_after_2021", "FROM logs-foo | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_after_2021_pattern", "FROM logs-foo | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_after_2021_alias", "FROM alias-foo | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_all", "FROM logs-* | STATS COUNT(*)")), twoResults);
        assertMap(entityAsMap(runESQLCommand("logs_foo_16_only", "FROM logs-* | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_after_2021", "FROM logs-* | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_after_2021_pattern", "FROM logs-* | STATS COUNT(*)")), oneResult);
        assertMap(entityAsMap(runESQLCommand("logs_foo_after_2021_alias", "FROM alias-* | STATS COUNT(*)")), oneResult);
    }

    public void testCountAcrossIndicesWithFlsDeniedField() throws Exception {
        Response resp = runESQLCommand("fls_cross_index_user", "FROM index,index-user1 | STATS c = COUNT(value)");
        assertOK(resp);
        @SuppressWarnings("unchecked")
        List<List<Object>> values = (List<List<Object>>) entityAsMap(resp).get("values");
        // index: value allowed — 2 docs (10.0, 20.0); index-user1: value FLS-denied — contributes 0
        assertThat(values.get(0).get(0), equalTo(2));
    }

    public void testSumAcrossIndicesWithFlsDeniedFieldAndCast() throws Exception {
        Response resp = runESQLCommand("fls_cross_index_user", "FROM index,index-user1 | STATS s = SUM(value::long)");
        assertOK(resp);
        @SuppressWarnings("unchecked")
        List<List<Object>> values = (List<List<Object>>) entityAsMap(resp).get("values");
        // index: value allowed — 10.0+20.0 → 30L; index-user1: value FLS-denied — contributes null
        assertThat(values.get(0).get(0), equalTo(30));
    }

    private static MapMatcher column(String name, String type) {
        return matchesMap().entry("name", name).entry("type", type);
    }

    /** The single column {@code LOAD_ALL} returns every discovered unmapped field in, as one flattened JSON object per row. */
    private static MapMatcher unmappedFieldsColumn() {
        return column("_unmapped_fields", "_source");
    }

    /** The unrestricted view of {@link #INDEX_FOR_UNMAPPED_FIELDS_LOAD_ALL}, so each FLS/DLS test can show what it is being denied. */
    private void assertAdminBaselineForLoadAllTests(String query) throws IOException {
        Response adminResp = runESQLCommand("test-admin", query);
        assertOK(adminResp);
        assertMap(
            entityAsMap(adminResp),
            matchesMap().extraOk()
                .entry("columns", List.of(column("value", "double"), unmappedFieldsColumn()))
                .entry(
                    "values",
                    List.of(
                        List.of(
                            10.0,
                            Map.of("org", "sales", "profile.public_id", "p1", "profile.ssn", "111-11-1111", "tags", List.of("red", "blue"))
                        ),
                        // A single-valued `tags` comes back as a scalar, not a one-element list.
                        List.of(
                            15.0,
                            Map.of("org", "marketing", "profile.public_id", "p3", "profile.ssn", "333-33-3333", "tags", "yellow")
                        ),
                        List.of(
                            20.0,
                            Map.of(
                                "org",
                                "engineering",
                                "profile.public_id",
                                "p2",
                                "profile.ssn",
                                "222-22-2222",
                                "secret_note",
                                "quarterly-forecast",
                                "tags",
                                "green"
                            )
                        )
                    )
                )
        );
    }

    private static EsqlResult esqlResult(Response response) throws IOException {
        return EsqlResult.of(entityAsMap(response));
    }

    private record EsqlResult(List<String> columnNames, List<String> columnTypes, List<List<Object>> rows) {
        @SuppressWarnings("unchecked")
        static EsqlResult of(Map<String, Object> respMap) {
            List<Map<String, Object>> columns = (List<Map<String, Object>>) respMap.get("columns");
            return new EsqlResult(
                columns.stream().map(c -> (String) c.get("name")).toList(),
                columns.stream().map(c -> (String) c.get("type")).toList(),
                (List<List<Object>>) respMap.get("values")
            );
        }

        /** The type of one column by name. */
        String type(String name) {
            int idx = columnNames.indexOf(name);
            assertThat("missing column [" + name + "] in " + columnNames, idx, greaterThanOrEqualTo(0));
            return columnTypes.get(idx);
        }

        /** Values of one column by name, for the responses whose column order is not itself being asserted. */
        List<Object> values(String name) {
            int idx = columnNames.indexOf(name);
            assertThat("missing column [" + name + "] in " + columnNames, idx, greaterThanOrEqualTo(0));
            return rows.stream().map(row -> row.get(idx)).toList();
        }

        /** Every key of the {@code _unmapped_fields} objects across all rows: the unmapped fields {@code LOAD_ALL} returned at all. */
        Set<String> unmappedFieldNames() {
            Set<String> names = new TreeSet<>();
            for (Object unmapped : values("_unmapped_fields")) {
                assertThat(unmapped, anyOf(nullValue(), instanceOf(Map.class)));
                if (unmapped instanceof Map<?, ?> fields) {
                    fields.keySet().forEach(name -> names.add((String) name));
                }
            }
            return names;
        }
    }

    private static final Pattern FILL_UNCHANGED_FIELDS = Pattern.compile("unchanged: \\[(.*?)]");

    /**
     * Permits exactly one warning, the one {@code FILLNULL} emits when the fill value cannot be applied to target columns, and only
     * when it names exactly these fields. Any other warning, none at all, or a different list of fields, which would show that
     * the fill reached a column it should not or skipped one it should reach, still fails the request.
     */
    private static WarningsHandler fillValueCouldNotBeAppliedTo(String... fields) {
        Set<String> expected = Set.of(fields);
        return warnings -> {
            if (warnings.size() != 1 || warnings.getFirst().contains("[FILLNULL] the fill value could not be applied") == false) {
                return true;
            }
            Matcher named = FILL_UNCHANGED_FIELDS.matcher(warnings.getFirst());
            return named.find() == false
                || Arrays.stream(named.group(1).split(",")).map(String::trim).collect(Collectors.toSet()).equals(expected) == false;
        };
    }

    protected Response runESQLCommand(String user, String command) throws IOException {
        return runESQLCommand(user, command, null);
    }

    protected Response runESQLCommand(String user, String command, @Nullable WarningsHandler warningsHandler) throws IOException {
        if (command.toLowerCase(Locale.ROOT).contains("limit") == false) {
            // add a (high) limit to avoid warnings on default limit
            command += " | limit 10000000";
        }
        XContentBuilder json = JsonXContent.contentBuilder();
        json.startObject();
        json.field("query", command);
        addRandomPragmas(json);
        json.endObject();
        Request request = new Request("POST", "_query");
        request.setJsonEntity(Strings.toString(json));
        request.setOptions(runAsUserOptions(user, warningsHandler));
        request.addParameter("error_trace", "true");
        return client().performRequest(request);
    }

    private static void setUser(Request request, String user) {
        request.setOptions(runAsUserOptions(user, null));
    }

    static RequestOptions.Builder runAsUserOptions(String user, @Nullable WarningsHandler warningsHandler) {
        RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder().addHeader("es-security-runas-user", user);
        if (warningsHandler != null) {
            options.setWarningsHandler(warningsHandler);
        }
        return options;
    }

    static void addRandomPragmas(XContentBuilder builder) throws IOException {
        if (Build.current().isSnapshot()) {
            Settings pragmas = randomPragmas();
            if (pragmas != Settings.EMPTY) {
                builder.startObject("pragma");
                builder.value(pragmas);
                builder.endObject();
            }
        }
    }

    private static Settings randomPragmas() {
        Settings.Builder settings = Settings.builder();
        if (randomBoolean()) {
            settings.put("page_size", between(1, 5));
        }
        if (randomBoolean()) {
            settings.put("exchange_buffer_size", between(1, 2));
        }
        if (randomBoolean()) {
            settings.put("data_partitioning", randomFrom("shard", "segment", "doc"));
        }
        if (randomBoolean()) {
            settings.put("enrich_max_workers", between(1, 5));
        }
        if (randomBoolean()) {
            settings.put("node_level_reduction", randomBoolean());
        }
        return settings.build();
    }

    /**
     * Deletes every data source returned by GET {@code /_query/data_source} using the default
     * test-admin client. Resets {@link #securityItDatasourcesInitialized} so
     * {@link #ensureSecurityItDatasourcesForTests()} can recreate IT datasources if this runs before those tests.
     */
    @SuppressWarnings("unchecked")
    private void deleteAllDataSourcesAsAdmin() throws IOException {
        Request listReq = new Request("GET", "/_query/data_source");
        Response listResp = client().performRequest(listReq);
        assertOK(listResp);
        Map<String, Object> map = entityAsMap(listResp);
        List<Map<String, Object>> sources = (List<Map<String, Object>>) map.get("data_sources");
        if (sources != null) {
            for (Map<String, Object> ds : sources) {
                Object nameObj = ds.get("name");
                if (nameObj != null) {
                    Request del = new Request("DELETE", "/_query/data_source/" + nameObj);
                    assertOK(client().performRequest(del));
                }
            }
        }
        securityItDatasourcesInitialized = false;
    }

    private boolean dataSourcesApiSupported() throws IOException {
        Optional<Boolean> supported = clusterHasCapability(
            adminClient(),
            "PUT",
            "/_query/data_source/{name}",
            Collections.emptyList(),
            List.of(EsqlDataSourcesCapabilities.DATA_SOURCES)
        );
        return supported.isPresent() && supported.get();
    }

    /** Registers S3 data sources used by datasource/dataset authorization tests (requires {@code esql-datasource-s3}). */
    private void ensureSecurityItDatasourcesForTests() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        if (securityItDatasourcesInitialized) {
            return;
        }
        registerSecurityItDatasource(SECURITY_IT_SHARED_DATASOURCE);
        registerSecurityItDatasource(SECURITY_IT_OTHER_DATASOURCE);
        securityItDatasourcesInitialized = true;
    }

    private void registerSecurityItDatasource(String name) throws IOException {
        Request request = new Request("PUT", "/_query/data_source/" + name);
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("type", "s3");
        builder.startObject("settings");
        builder.field("region", "us-east-1");
        builder.field("auth", "anonymous");
        builder.endObject();
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        request.setOptions(runAsUserOptions("test-admin", WarningsHandler.PERMISSIVE));
        assertOK(client().performRequest(request));
    }

    public void testPutDataSourceForbiddenWithoutManagePrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        Request request = new Request("PUT", "/_query/data_source/security_it_denied_put");
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("type", "s3");
        builder.startObject("settings");
        builder.field("region", "us-east-1");
        builder.field("auth", "anonymous");
        builder.endObject();
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, "ds_read_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/data_source/put"));
    }

    public void testGetDataSourceForbiddenWithoutDatasourcePrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("GET", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE);
        setUser(request, "user3");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/data_source/get"));
    }

    public void testGetDataSourceForbiddenWithReadOnlyDatasource() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("GET", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE);
        setUser(request, "ds_read_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/data_source/get"));
    }

    public void testGetDataSourceAllowedWithReadMetadataDatasource() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("GET", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE);
        setUser(request, "ds_read_metadata_datasource");
        assertOK(client().performRequest(request));
    }

    /** {@code ds_read_datasource} grants {@code read} on {@code security_it_*} but only {@code create} on {@code other_*}. */
    public void testGetDataSourceForbiddenOutsideGrantedNamePatterns() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("GET", "/_query/data_source/" + SECURITY_IT_OTHER_DATASOURCE);
        setUser(request, "ds_read_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/data_source/get"));
    }

    /** {@code ds_manage_datasource} grants {@code manage} on {@code security_it_*} but only {@code read} on {@code other_*}. */
    public void testPutDataSourceForbiddenWhenDatasourceOnlyMatchesReadGroup() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        final String name = "other_tenant_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        Request request = new Request("PUT", "/_query/data_source/" + name);
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("type", "s3");
        builder.startObject("settings");
        builder.field("region", "us-east-1");
        builder.field("auth", "anonymous");
        builder.endObject();
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, "ds_manage_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/data_source/put"));
    }

    public void testPutDataSourceAllowedWithManagePrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        final String name = "security_it_manage_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        Request request = new Request("PUT", "/_query/data_source/" + name);
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("type", "s3");
        builder.startObject("settings");
        builder.field("region", "us-east-1");
        builder.field("auth", "anonymous");
        builder.endObject();
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        request.setOptions(runAsUserOptions("ds_manage_datasource", WarningsHandler.PERMISSIVE));
        assertOK(client().performRequest(request));
        Request delete = new Request("DELETE", "/_query/data_source/" + name);
        setUser(delete, "test-admin");
        assertOK(client().performRequest(delete));
    }

    public void testCloseDataSourceRequiresManagePrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request forbidden = new Request("POST", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE + "/_close");
        setUser(forbidden, "ds_read_metadata_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(forbidden));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/data_source/close"));

        Request forbiddenEnable = new Request("POST", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE + "/_open");
        setUser(forbiddenEnable, "ds_read_metadata_datasource");
        ResponseException enableEx = expectThrows(ResponseException.class, () -> client().performRequest(forbiddenEnable));
        assertThat(enableEx.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(enableEx.getMessage(), containsString("cluster:admin/esql/data_source/open"));

        Request allowed = new Request("POST", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE + "/_close");
        setUser(allowed, "ds_manage_datasource");
        assertOK(client().performRequest(allowed));
        Request reenable = new Request("POST", "/_query/data_source/" + SECURITY_IT_SHARED_DATASOURCE + "/_open");
        setUser(reenable, "ds_manage_datasource");
        assertOK(client().performRequest(reenable));
    }

    public void testCloseDatasetRequiresManageDatasetPrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String datasetName = "security_it_ds_toggle_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        Request put = new Request("PUT", "/_query/dataset/" + datasetName);
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        builder.field("resource", "s3://bucket/path/*.parquet");
        builder.endObject();
        put.setJsonEntity(Strings.toString(builder));
        setUser(put, "test-admin");
        assertOK(client().performRequest(put));
        try {
            Request forbidden = new Request("POST", "/_query/dataset/" + datasetName + "/_close");
            setUser(forbidden, "ds_dataset_read_metadata");
            ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(forbidden));
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));

            Request forbiddenEnable = new Request("POST", "/_query/dataset/" + datasetName + "/_open");
            setUser(forbiddenEnable, "ds_dataset_read_metadata");
            ResponseException enableEx = expectThrows(ResponseException.class, () -> client().performRequest(forbiddenEnable));
            assertThat(enableEx.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
            assertThat(enableEx.getMessage(), containsString("indices:admin/esql/dataset/open"));

            Request allowed = new Request("POST", "/_query/dataset/" + datasetName + "/_close");
            setUser(allowed, "ds_dataset_manage");
            assertOK(client().performRequest(allowed));
            Request reenable = new Request("POST", "/_query/dataset/" + datasetName + "/_open");
            setUser(reenable, "ds_dataset_manage");
            assertOK(client().performRequest(reenable));
        } finally {
            Request delete = new Request("DELETE", "/_query/dataset/" + datasetName);
            setUser(delete, "test-admin");
            client().performRequest(delete);
        }
    }

    public void testPutDatasetForbiddenWithoutCreateDatasetPrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("PUT", "/_query/dataset/security_it_ds_denied_put");
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        builder.field("resource", "s3://bucket/path/*.parquet");
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, "user_dataset_authorize_only");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("create_dataset"));
    }

    /**
     * PUT dataset requires {@code global.data_source} on the attached datasource (via request interceptor) in addition to index
     * {@code create_dataset}.
     */
    public void testPutDatasetForbiddenWhenAuthorizeDatasourceClusterActionDenied() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("PUT", "/_query/dataset/security_it_ds_denied_authorize_ds");
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        builder.field("resource", "s3://bucket/path/*.parquet");
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, "ds_dataset_create_no_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/dataset/authorize_datasource"));
    }

    /**
     * PUT dataset requires {@code read} on the attached datasource for {@code authorize_datasource}; {@code read_metadata} alone is
     * sufficient for GET data source but not for dataset creation.
     */
    public void testPutDatasetForbiddenWithReadMetadataOnlyDatasource() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        Request request = new Request("PUT", "/_query/dataset/security_it_ds_denied_read_metadata_authorize");
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        builder.field("resource", "s3://bucket/path/*.parquet");
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, "ds_dataset_create_read_metadata_datasource");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("cluster:admin/esql/dataset/authorize_datasource"));
    }

    public void testPutDatasetAllowedWithCreateDatasetPrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String datasetName = "security_it_ds_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        Request request = new Request("PUT", "/_query/dataset/" + datasetName);
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        builder.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        builder.field("resource", "s3://bucket/path/*.parquet");
        builder.endObject();
        request.setJsonEntity(Strings.toString(builder));
        setUser(request, "ds_dataset_create");
        assertOK(client().performRequest(request));
        Request delete = new Request("DELETE", "/_query/dataset/" + datasetName);
        setUser(delete, "test-admin");
        assertOK(client().performRequest(delete));
    }

    /**
     * End-to-end regression for #152216 under security: the authorization layer expands a dataset DELETE
     * wildcard across the whole (security-narrowed) index namespace, so the match set can include real
     * indices. The transport must type-filter to datasets — deleting only the dataset, never the index,
     * and not 404ing on an index name. Reproduces the reported {@code .siem-signals-default} scenario,
     * which the no-security {@code DataSourceCrudIT} cannot exercise.
     */
    public void testDeleteDatasetWildcardResolvesOnlyDatasetsUnderSecurity() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String suffix = randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        final String datasetName = "wildcard_it_d_" + suffix;
        final String indexName = "wildcard_it_x_" + suffix;
        try {
            // A dataset and a same-prefix index that the wildcard also matches.
            Request put = new Request("PUT", "/_query/dataset/" + datasetName);
            XContentBuilder body = JsonXContent.contentBuilder();
            body.startObject();
            body.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
            body.field("resource", "s3://bucket/wildcard/*.parquet");
            body.endObject();
            put.setJsonEntity(Strings.toString(body));
            setUser(put, "test-admin");
            assertOK(client().performRequest(put));

            Request createIndex = new Request("PUT", "/" + indexName);
            setUser(createIndex, "test-admin");
            assertOK(client().performRequest(createIndex));

            // Relax the destructive guard so the wildcard resolves; the guard-rejection path is covered in DataSourceCrudIT.
            setDestructiveRequiresName("false");

            // DELETE the wildcard: resolves to datasets only — never the index, no index-named 404.
            Request delete = new Request("DELETE", "/_query/dataset/wildcard_it_*");
            setUser(delete, "test-admin");
            assertOK(client().performRequest(delete));

            // The dataset is gone...
            Request getDataset = new Request("GET", "/_query/dataset/" + datasetName);
            setUser(getDataset, "test-admin");
            ResponseException notFound = expectThrows(ResponseException.class, () -> client().performRequest(getDataset));
            assertThat(notFound.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_NOT_FOUND));

            // ...and the index is untouched.
            Request getIndex = new Request("GET", "/" + indexName);
            setUser(getIndex, "test-admin");
            assertOK(client().performRequest(getIndex));
        } finally {
            setDestructiveRequiresName(null);
            deleteIndexQuietly(indexName);
        }
    }

    /**
     * With {@code action.destructive_requires_name=true}, the production default, a wildcard close, open or delete of datasets is
     * rejected before anything changes, as it is for indices. Security rewrites the request names to the datasets the caller may
     * manage before the action runs, so this checks that the guard still sees the wildcard the caller sent, for a superuser and for
     * a user who may only manage the datasets.
     */
    public void testWildcardDatasetToggleIsGuardedByDestructiveRequiresNameUnderSecurity() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String datasetName = "security_it_ds_guard_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        Request put = new Request("PUT", "/_query/dataset/" + datasetName);
        XContentBuilder body = JsonXContent.contentBuilder();
        body.startObject();
        body.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        body.field("resource", "s3://bucket/guard/*.parquet");
        body.endObject();
        put.setJsonEntity(Strings.toString(body));
        setUser(put, "test-admin");
        assertOK(client().performRequest(put));
        try {
            setDestructiveRequiresName("true");
            // Control: the same guard rejects a wildcard delete of indices under security, so the setting is in force
            Request createControl = new Request("PUT", "/security_it_ds_guard_control_" + datasetName.substring(datasetName.length() - 6));
            setUser(createControl, "test-admin");
            assertOK(client().performRequest(createControl));
            Request wildcardIndexDelete = new Request("DELETE", "/security_it_ds_guard_control_*");
            setUser(wildcardIndexDelete, "test-admin");
            ResponseException controlEx = expectThrows(ResponseException.class, () -> client().performRequest(wildcardIndexDelete));
            assertThat(controlEx.getMessage(), containsString("Wildcard expressions or all indices are not allowed"));
            deleteIndexQuietly("security_it_ds_guard_control_" + datasetName.substring(datasetName.length() - 6));
            // Record every outcome first, so a failure shows all of the requests that got through, not only the first one
            java.util.List<String> notRejected = new java.util.ArrayList<>();
            for (String user : new String[] { "test-admin", "ds_dataset_manage" }) {
                for (String request : new String[] {
                    "POST /_query/dataset/security_it_ds_guard_*/_close",
                    "POST /_query/dataset/security_it_ds_guard_*/_open",
                    "DELETE /_query/dataset/security_it_ds_guard_*" }) {
                    String[] parts = request.split(" ");
                    Request wildcard = new Request(parts[0], parts[1]);
                    setUser(wildcard, user);
                    try {
                        client().performRequest(wildcard);
                        notRejected.add(user + " " + request + " -> accepted");
                    } catch (ResponseException ex) {
                        int status = ex.getResponse().getStatusLine().getStatusCode();
                        boolean guarded = status == HttpStatus.SC_BAD_REQUEST
                            && ex.getMessage().contains("Wildcard expressions or all indices are not allowed");
                        if (guarded == false) {
                            notRejected.add(user + " " + request + " -> " + status + " " + ex.getMessage().replace('\n', ' '));
                        }
                    }
                    // Put the dataset back, named, whatever the request did to it
                    Request restore = new Request("PUT", "/_query/dataset/" + datasetName);
                    XContentBuilder restoreBody = JsonXContent.contentBuilder();
                    restoreBody.startObject();
                    restoreBody.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
                    restoreBody.field("resource", "s3://bucket/guard/*.parquet");
                    restoreBody.endObject();
                    restore.setJsonEntity(Strings.toString(restoreBody));
                    setUser(restore, "test-admin");
                    assertOK(client().performRequest(restore));
                    Request reopen = new Request("POST", "/_query/dataset/" + datasetName + "/_open");
                    setUser(reopen, "test-admin");
                    assertOK(client().performRequest(reopen));
                }
            }
            assertThat("wildcard requests that the guard did not reject", notRejected, org.hamcrest.Matchers.empty());
            // Nothing was closed or deleted: the dataset is still there, and open
            Request get = new Request("GET", "/_query/dataset/" + datasetName);
            setUser(get, "test-admin");
            Response response = client().performRequest(get);
            assertOK(response);
            assertThat(EntityUtils.toString(response.getEntity()), containsString("\"state\":\"open\""));
        } finally {
            setDestructiveRequiresName(null);
            Request delete = new Request("DELETE", "/_query/dataset/" + datasetName);
            setUser(delete, "test-admin");
            client().performRequest(delete);
        }
    }

    /**
     * With the destructive guard off, {@code _all} closes and opens the datasets the caller may manage, as {@code *} does, instead of
     * being refused as the name of a dataset that does not exist. Security expands {@code _all} before the action runs.
     */
    public void testAllTargetClosesAndOpensDatasetsUnderSecurity() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String datasetName = "security_it_ds_all_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        Request put = new Request("PUT", "/_query/dataset/" + datasetName);
        XContentBuilder body = JsonXContent.contentBuilder();
        body.startObject();
        body.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        body.field("resource", "s3://bucket/all/*.parquet");
        body.endObject();
        put.setJsonEntity(Strings.toString(body));
        setUser(put, "test-admin");
        assertOK(client().performRequest(put));
        try {
            setDestructiveRequiresName("false");
            Request close = new Request("POST", "/_query/dataset/_all/_close");
            setUser(close, "ds_dataset_manage");
            assertOK(client().performRequest(close));
            assertThat(stateOf(datasetName), equalTo("closed"));

            Request open = new Request("POST", "/_query/dataset/_all/_open");
            setUser(open, "ds_dataset_manage");
            assertOK(client().performRequest(open));
            assertThat(stateOf(datasetName), equalTo("open"));
        } finally {
            Request reopen = new Request("POST", "/_query/dataset/_all/_open");
            setUser(reopen, "ds_dataset_manage");
            try {
                client().performRequest(reopen);
            } catch (ResponseException ignored) {
                // the datasets are reopened, or the call itself is what failed above
            }
            setDestructiveRequiresName(null);
            Request delete = new Request("DELETE", "/_query/dataset/" + datasetName);
            setUser(delete, "test-admin");
            client().performRequest(delete);
        }
    }

    /** The {@code state} of a dataset, as the administrator sees it. */
    private String stateOf(String datasetName) throws IOException {
        Request get = new Request("GET", "/_query/dataset/" + datasetName);
        setUser(get, "test-admin");
        String json = EntityUtils.toString(client().performRequest(get).getEntity());
        return json.contains("\"state\":\"closed\"") ? "closed" : json.contains("\"state\":\"open\"") ? "open" : json;
    }

    private void setDestructiveRequiresName(String value) throws IOException {
        Request request = new Request("PUT", "/_cluster/settings");
        request.setJsonEntity(
            "{\"persistent\":{\"action.destructive_requires_name\":" + (value == null ? "null" : "\"" + value + "\"") + "}}"
        );
        setUser(request, "test-admin");
        assertOK(client().performRequest(request));
    }

    private void deleteIndexQuietly(String indexName) {
        try {
            Request request = new Request("DELETE", "/" + indexName);
            setUser(request, "test-admin");
            client().performRequest(request);
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }

    public void testGetDatasetForbiddenWithoutReadDatasetMetadata() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String datasetName = "security_it_ds_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        Request put = new Request("PUT", "/_query/dataset/" + datasetName);
        XContentBuilder putBody = JsonXContent.contentBuilder();
        putBody.startObject();
        putBody.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        putBody.field("resource", "s3://bucket/readmeta/*.parquet");
        putBody.endObject();
        put.setJsonEntity(Strings.toString(putBody));
        setUser(put, "test-admin");
        assertOK(client().performRequest(put));

        Request get = new Request("GET", "/_query/dataset/" + datasetName);
        setUser(get, "user3");
        ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(get));
        assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
        assertThat(ex.getMessage(), containsString("read_dataset_metadata"));

        Request delete = new Request("DELETE", "/_query/dataset/" + datasetName);
        setUser(delete, "test-admin");
        assertOK(client().performRequest(delete));
    }

    public void testGetDatasetAllowedWithReadDatasetMetadataPrivilege() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String datasetName = "security_it_ds_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        Request put = new Request("PUT", "/_query/dataset/" + datasetName);
        XContentBuilder putBody = JsonXContent.contentBuilder();
        putBody.startObject();
        putBody.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        putBody.field("resource", "s3://bucket/readok/*.parquet");
        putBody.endObject();
        put.setJsonEntity(Strings.toString(putBody));
        setUser(put, "test-admin");
        assertOK(client().performRequest(put));

        Request get = new Request("GET", "/_query/dataset/" + datasetName);
        setUser(get, "ds_dataset_read_metadata");
        assertOK(client().performRequest(get));

        Request delete = new Request("DELETE", "/_query/dataset/" + datasetName);
        setUser(delete, "test-admin");
        assertOK(client().performRequest(delete));
    }

    /**
     * Repro for the GET _query/dataset 404 reported 2026-06-30. A non-superuser whose role can both list datasets and
     * read an unrelated (Entity-Store-style, hidden) data stream lists datasets with "*". The security layer expands
     * the wildcard against the user's authorized namespace — which includes the data stream — and the dataset
     * resolution then reads it back with data streams excluded, 404-ing on entities-updates-default. A superuser does
     * not hit this because it is authorized for "*" wholesale and never enumerates.
     */
    public void testListDatasetsAsNonSuperuserWithCoresidentHiddenDataStream() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();

        // Hidden, template-managed data stream, mirroring the Entity Store's entities-updates-default.
        Request tmpl = new Request("PUT", "/_index_template/entities-updates-tmpl");
        tmpl.setJsonEntity("{\"index_patterns\":[\"entities-updates-*\"],\"data_stream\":{\"hidden\":true}}");
        setUser(tmpl, "test-admin");
        assertOK(client().performRequest(tmpl));
        Request createDs = new Request("PUT", "/_data_stream/entities-updates-default");
        setUser(createDs, "test-admin");
        assertOK(client().performRequest(createDs));

        final String dataset = createSecurityItDatasetAsAdmin("security_it_ds_repro_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));

        try {
            // GET /_query/dataset (list all == "*") as the non-superuser.
            Request list = new Request("GET", "/_query/dataset");
            setUser(list, "ds_repro_broad_reader");
            Response resp = client().performRequest(list);
            assertOK(resp);
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> hits = (List<Map<String, Object>>) entityAsMap(resp).get("datasets");
            assertThat(hits.stream().anyMatch(h -> dataset.equals(h.get("name"))), equalTo(true));
        } finally {
            deleteDatasetAsAdmin(dataset);
            Request delDs = new Request("DELETE", "/_data_stream/entities-updates-default");
            setUser(delDs, "test-admin");
            client().performRequest(delDs);
            Request delTmpl = new Request("DELETE", "/_index_template/entities-updates-tmpl");
            setUser(delTmpl, "test-admin");
            client().performRequest(delTmpl);
        }
    }

    /**
     * Explicit-name counterpart of {@link #testListDatasetsAsNonSuperuserWithCoresidentHiddenDataStream}: a user
     * authorized on the co-resident data stream asks for it by its literal name, not via a wildcard. Dataset
     * resolution must preserve explicit-name not-found semantics instead of treating the foreign resource like a
     * wildcard-expanded value that can be silently filtered away.
     */
    public void testGetDatasetByExplicitNameOfCoresidentHiddenDataStream() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());

        Request tmpl = new Request("PUT", "/_index_template/entities-updates-tmpl");
        tmpl.setJsonEntity("{\"index_patterns\":[\"entities-updates-*\"],\"data_stream\":{\"hidden\":true}}");
        setUser(tmpl, "test-admin");
        assertOK(client().performRequest(tmpl));
        Request createDs = new Request("PUT", "/_data_stream/entities-updates-default");
        setUser(createDs, "test-admin");
        assertOK(client().performRequest(createDs));

        try {
            Request get = new Request("GET", "/_query/dataset/entities-updates-default");
            setUser(get, "ds_repro_broad_reader");
            ResponseException ex = expectThrows(ResponseException.class, () -> client().performRequest(get));
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_NOT_FOUND));
            assertThat(ex.getMessage(), containsString("dataset [entities-updates-default] not found"));
        } finally {
            Request delDs = new Request("DELETE", "/_data_stream/entities-updates-default");
            setUser(delDs, "test-admin");
            client().performRequest(delDs);
            Request delTmpl = new Request("DELETE", "/_index_template/entities-updates-tmpl");
            setUser(delTmpl, "test-admin");
            client().performRequest(delTmpl);
        }
    }

    /**
     * {@code FROM <dataset>} requires the index {@code read} privilege on the dataset name — the name is routed
     * through the security filter before the rewrite strips it from the plan. A principal without read on the name
     * gets the same {@code Unknown index} error a missing index produces — like unauthorized indices and views,
     * dataset existence is not revealed.
     */
    public void testFromDatasetDeniedWithoutReadOnName() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin();
        try {
            // user5 can run ES|QL (read on `index`) but has no privilege on `security_it_ds_*`.
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("user5", "FROM " + dataset + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            assertThat(ex.getMessage(), containsString("Unknown index [" + dataset + "]"));

            // Under a wildcard the unauthorized dataset is filtered from expansion, so the pattern matches
            // nothing — same as a wildcard over unauthorized indices: an empty success, never dataset data.
            Response wildcardResp = runESQLCommand("user5", "FROM " + dataset + "* | STATS COUNT(*)");
            assertOK(wildcardResp);
            Map<String, Object> wildcardMap = entityAsMap(wildcardResp);
            assertThat(wildcardMap.get("values"), anyOf(equalTo(List.of()), equalTo(List.of(List.of(0)))));
        } finally {
            deleteDatasetAsAdmin(dataset);
        }
    }

    /**
     * Read on the dataset name is sufficient — no datasource privilege required. The parent datasource's
     * credentials are settled at create time (PUT), not re-checked per query, so a role with index {@code read}
     * on the dataset name but no {@code global.data_source} grant passes authorization. It then fails reading the
     * (nonexistent) external resource, which must not look like an authorization failure or a hidden name.
     */
    public void testFromDatasetAllowedWithDatasetReadOnly() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin();
        try {
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_no_datasource", "FROM " + dataset + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), not(equalTo(HttpStatus.SC_FORBIDDEN)));
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), not(equalTo(HttpStatus.SC_UNAUTHORIZED)));
            assertThat(ex.getMessage(), not(containsString("Unknown index [" + dataset + "]")));
            assertThat(ex.getMessage(), not(containsString("unauthorized")));
        } finally {
            deleteDatasetAsAdmin(dataset);
        }
    }

    /** Datasets are incompatible with DLS/FLS: a DLS-restricted role targeting a dataset via FROM is rejected. */
    public void testFromDatasetDeniedWithDlsOnName() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin();
        try {
            // ds_dataset_query_dls has read on `security_it_ds_*` but that read carries a DLS query.
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_dls", "FROM " + dataset + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
            assertThat(ex.getMessage(), containsString("document or field level security"));
        } finally {
            deleteDatasetAsAdmin(dataset);
        }
    }

    /**
     * {@code FROM authorized_ds, unauthorized_ds} fails with {@code Unknown index [unauthorized_ds]} — an explicitly
     * named dataset the caller can't read errors like a missing index (400) instead of silently returning partial data
     * for the authorized one. The denial is produced by routing the names through the rbac engine.
     */
    public void testFromDatasetMixedAuthorizedAndUnauthorizedRejected() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        // ds_dataset_query_partial can read security_it_ds_keep_* but not security_it_ds_drop_*.
        final String authorized = createSecurityItDatasetAsAdmin("security_it_ds_keep_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        final String denied = createSecurityItDatasetAsAdmin("security_it_ds_drop_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        try {
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_partial", "FROM " + authorized + "," + denied + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            assertThat(ex.getMessage(), containsString("Unknown index [" + denied + "]"));
        } finally {
            deleteDatasetAsAdmin(authorized);
            deleteDatasetAsAdmin(denied);
        }
    }

    /**
     * A wildcard that would match authorized datasets, combined with an explicitly-named unauthorized dataset in the
     * same FROM. At the default the wildcard reaches no dataset at all, but the explicitly-named unauthorized one is
     * unaffected by the setting and still errors with {@code Unknown index} rather than being silently dropped.
     * <p>
     * That second half is what makes this the discriminator for where "named exactly" is computed from: it goes red
     * if the exact set is taken from the post-filter {@code indices()} instead of from {@code rawPatterns}.
     */
    public void testFromDatasetWildcardPartialWithExplicitUnauthorized() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String authorized = createSecurityItDatasetAsAdmin("security_it_ds_keep_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        final String denied = createSecurityItDatasetAsAdmin("security_it_ds_drop_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        try {
            // With wildcards_match_datasets off (the default) security_it_ds_keep_* reaches no dataset at all; the
            // explicitly-named denied one is unaffected by the setting and must still error.
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_partial", "FROM security_it_ds_keep_*," + denied + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            assertThat(ex.getMessage(), containsString("Unknown index [" + denied + "]"));
        } finally {
            deleteDatasetAsAdmin(authorized);
            deleteDatasetAsAdmin(denied);
        }
    }

    /**
     * The gate must hold on a secured cluster, where {@code IndicesAndAliasesResolver} has already replaced the
     * request's wildcards with concrete dataset names before the rewrite runs. It holds because the security filter
     * replaces {@code indices()} but leaves {@code rawPatterns} alone, so the explicit set is still derived from what
     * the user typed. Other tests here already drive the real filter; this is the first to drive the setting through it.
     *
     * <p>The dataset here is authorized, so authorization cannot be what hides it -- only the setting can. Its resource
     * points at a bucket that does not exist, which is what makes the two outcomes unambiguous: reaching the dataset
     * fails the query, so an empty success proves it was never reached.
     */
    public void testFromDatasetWildcardUnderSecurityRespectsWildcardsMatchDatasetsSetting() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String authorized = createSecurityItDatasetAsAdmin("security_it_ds_keep_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        try {
            // Off (the default): the wildcard reaches no dataset, so the query succeeds with nothing.
            Response off = runESQLCommand("ds_dataset_query_partial", "FROM security_it_ds_keep_* | STATS COUNT(*)");
            assertOK(off);
            Map<String, Object> offMap = entityAsMap(off);
            assertThat(offMap.get("values"), anyOf(equalTo(List.of()), equalTo(List.of(List.of(0)))));

            // On: the same wildcard, the same principal, now reaches the dataset and fails reading its resource.
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand(
                    "ds_dataset_query_partial",
                    "SET wildcards_match_datasets = true; FROM security_it_ds_keep_* | STATS COUNT(*)"
                )
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            // Verify the authorized dataset was actually reached, not just that any 400 occurred.
            assertThat(ex.getMessage(), containsString(authorized));
        } finally {
            deleteDatasetAsAdmin(authorized);
        }
    }

    /** Datasets are incompatible with FLS: an FLS-restricted role targeting a dataset via FROM is rejected (mirrors DLS). */
    public void testFromDatasetDeniedWithFlsOnName() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin();
        try {
            // ds_dataset_query_fls has read on security_it_ds_* but that read carries a field_security grant.
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_fls", "FROM " + dataset + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
            assertThat(ex.getMessage(), containsString("document or field level security"));
        } finally {
            deleteDatasetAsAdmin(dataset);
        }
    }

    /**
     * Narrowing to the exactly-named datasets must not narrow to nothing: with {@code wildcards_match_datasets} off, a
     * dataset the user named exactly still reaches, even when a wildcard sits beside it in the same {@code FROM} and
     * authorization has already expanded that wildcard into concrete names. Both datasets are authorized for the
     * principal, so authorization is not what decides the outcome here - only the setting is.
     * <p>
     * What this does not pin is where "named exactly" is computed from; that is
     * {@link #testFromDatasetWildcardPartialWithExplicitUnauthorized}, which goes red when the exact set is taken
     * from the post-filter {@code indices()} instead of from {@code rawPatterns}. Each dataset carries its own
     * resource so the failure names the dataset the query reached rather than a string both share.
     */
    public void testWildcardsMatchDatasetsOffKeepsExactlyNamedDatasetUnderSecurity() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String suffix = randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        final String namedExactly = createSecurityItDatasetAsAdmin(
            "security_it_ds_keep_exact_" + suffix,
            "s3://security-it-denied-bucket/exact-" + suffix + "/*.parquet"
        );
        final String wildcardOnly = createSecurityItDatasetAsAdmin(
            "security_it_ds_keep_wild_" + suffix,
            "s3://security-it-denied-bucket/wild-" + suffix + "/*.parquet"
        );
        try {
            // One exact name, plus a wildcard authorization expands to both datasets. Off (the default), the exact
            // name survives the narrowing: the query reaches that dataset and fails on its resource rather than
            // returning an empty result, which is what a narrowing that dropped everything would produce.
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_partial", "FROM " + namedExactly + ",security_it_ds_keep_* | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            // Verify the exact-named dataset was actually reached, not just that any 400 occurred.
            assertThat(ex.getMessage(), containsString(namedExactly));
        } finally {
            deleteDatasetAsAdmin(namedExactly);
            deleteDatasetAsAdmin(wildcardOnly);
        }
    }

    /**
     * A wildcard that reaches no dataset must not drag one through authorization either. With
     * {@code wildcards_match_datasets} off, {@code FROM ok_ds, dls_*} reads only {@code ok_ds}, so the DLS grant covering
     * {@code dls_*} is irrelevant to this query and must not reject it.
     * <p>
     * Before the request withheld its wildcards from the security filter, the filter expanded {@code dls_*} to the
     * DLS-carrying dataset and {@code ViewAndDatasetDlsFlsRequestInterceptor} answered 403 for a dataset the rewrite
     * would never read. The assertion is the exactly-named
     * dataset's own resource: reaching it proves the query got past authorization and narrowed to the right name.
     */
    public void testMixedExactAndDlsWildcardIsNotRejectedWhenWildcardsMatchDatasetsOff() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String suffix = randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        final String ok = createSecurityItDatasetAsAdmin(
            "security_it_ds_ok_" + suffix,
            "s3://security-it-denied-bucket/ok-" + suffix + "/*.parquet"
        );
        final String dls = createSecurityItDatasetAsAdmin(
            "security_it_ds_dls_" + suffix,
            "s3://security-it-denied-bucket/dls-" + suffix + "/*.parquet"
        );
        try {
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_ok_plus_dls", "FROM " + ok + ",security_it_ds_dls_* | STATS COUNT(*)")
            );
            assertThat(
                "the DLS dataset is only reachable through the wildcard, which reaches nothing at this default",
                ex.getResponse().getStatusLine().getStatusCode(),
                equalTo(HttpStatus.SC_BAD_REQUEST)
            );
            assertThat(ex.getMessage(), not(containsString("document or field level security")));
            // The exactly-named ok dataset must have been reached (its resource fails the query).
            assertThat(ex.getMessage(), containsString(ok));
        } finally {
            deleteDatasetAsAdmin(ok);
            deleteDatasetAsAdmin(dls);
        }
    }

    /**
     * The exclusion arm of the narrowing, which julian-elastic's report did not construct. With the setting off
     * {@code indices()} withholds every part that names nothing exactly — wildcards <em>and</em> exclusions — so
     * {@code FROM dls_ds,-dls_ds} sends only the positive part to the security filter, where the same query with the
     * setting on sends both. That asymmetry does not reach the caller: an exactly-named DLS dataset is rejected in
     * either mode, because the positive part reaches the filter either way and the interceptor fires on it before
     * any netting. Both arms are asserted so the two modes cannot silently diverge here.
     */
    public void testExactDatasetCancelledByItsOwnExclusionIsRejectedInBothModes() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String suffix = randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        final String dls = createSecurityItDatasetAsAdmin(
            "security_it_ds_dls_" + suffix,
            "s3://security-it-denied-bucket/dls-" + suffix + "/*.parquet"
        );
        try {
            ResponseException off = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_ok_plus_dls", "FROM " + dls + ",-" + dls + " | STATS COUNT(*)")
            );
            assertThat(off.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
            assertThat(off.getMessage(), containsString("document or field level security"));

            ResponseException on = expectThrows(
                ResponseException.class,
                () -> runESQLCommand(
                    "ds_dataset_query_ok_plus_dls",
                    "SET wildcards_match_datasets = true; FROM " + dls + ",-" + dls + "* | STATS COUNT(*)"
                )
            );
            assertThat(
                "the narrowing must not make the default diverge from the opted-in mode here",
                on.getResponse().getStatusLine().getStatusCode(),
                equalTo(off.getResponse().getStatusLine().getStatusCode())
            );
        } finally {
            deleteDatasetAsAdmin(dls);
        }
    }

    /**
     * A view over an authorized dataset is expanded and the inner dataset is reached. The dataset's missing S3
     * resource fails the query with 400 naming that dataset — the same discriminator as a direct {@code FROM <dataset>}.
     */
    public void testViewOverDatasetAuthorized() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin("security_it_ds_keep_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        final String view = "security_it_ds_keep_view_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        createView("test-admin", view, "FROM " + dataset);
        try {
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_partial", "FROM " + view + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            assertThat(ex.getMessage(), containsString(dataset));
        } finally {
            deleteView("test-admin", view);
            deleteDatasetAsAdmin(dataset);
        }
    }

    /**
     * {@code user1} can read {@code other-view-user1} but not the dataset in its body. The expanded name is hidden
     * the same way an unauthorized exact dataset is: 400 {@code Unknown index}, not a 403 existence leak.
     */
    public void testViewOverDatasetUnauthorizedIsUnknownIndex() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin("security_it_ds_keep_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT));
        createView("test-admin", "other-view-user1", "FROM " + dataset);
        try {
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("user1", "FROM other-view-user1 | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_BAD_REQUEST));
            assertThat(ex.getMessage(), containsString("Unknown index [" + dataset + "]"));
        } finally {
            deleteView("test-admin", "other-view-user1");
            deleteDatasetAsAdmin(dataset);
        }
    }

    /**
     * DLS on the underlying dataset (or a view name in {@code security_it_ds_*}) rejects {@code FROM <view>} the same
     * way a direct {@code FROM <dataset>} is rejected.
     */
    public void testViewOverDatasetDeniedWithDls() throws IOException {
        assumeTrue("data_sources REST API not supported by cluster", dataSourcesApiSupported());
        ensureSecurityItDatasourcesForTests();
        final String dataset = createSecurityItDatasetAsAdmin();
        final String view = "security_it_ds_view_" + randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
        createView("test-admin", view, "FROM " + dataset);
        try {
            ResponseException ex = expectThrows(
                ResponseException.class,
                () -> runESQLCommand("ds_dataset_query_dls", "FROM " + view + " | STATS COUNT(*)")
            );
            assertThat(ex.getResponse().getStatusLine().getStatusCode(), equalTo(HttpStatus.SC_FORBIDDEN));
            assertThat(ex.getMessage(), containsString("document or field level security"));
        } finally {
            deleteView("test-admin", view);
            deleteDatasetAsAdmin(dataset);
        }
    }

    /** Registers a randomly-named dataset under {@link #SECURITY_IT_SHARED_DATASOURCE} as test-admin; returns its name. */
    private String createSecurityItDatasetAsAdmin() throws IOException {
        return createSecurityItDatasetAsAdmin("security_it_ds_authz_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT));
    }

    /** Registers a dataset with the given name under {@link #SECURITY_IT_SHARED_DATASOURCE} as test-admin. */
    private String createSecurityItDatasetAsAdmin(String name) throws IOException {
        return createSecurityItDatasetAsAdmin(name, "s3://security-it-denied-bucket/denied/*.parquet");
    }

    /**
     * Registers a dataset with the given name and resource. A caller that needs to tell which of several datasets a
     * query actually reached gives each its own resource, since the resource is what the resolution failure names.
     */
    private String createSecurityItDatasetAsAdmin(String name, String resource) throws IOException {
        Request put = new Request("PUT", "/_query/dataset/" + name);
        XContentBuilder body = JsonXContent.contentBuilder();
        body.startObject();
        body.field("data_source", SECURITY_IT_SHARED_DATASOURCE);
        body.field("resource", resource);
        body.endObject();
        put.setJsonEntity(Strings.toString(body));
        setUser(put, "test-admin");
        assertOK(client().performRequest(put));
        return name;
    }

    private void deleteDatasetAsAdmin(String name) throws IOException {
        Request delete = new Request("DELETE", "/_query/dataset/" + name);
        setUser(delete, "test-admin");
        assertOK(client().performRequest(delete));
    }

    private void createDataStream() throws IOException {
        createDataStreamPolicy();
        createDataStreamComponentTemplate();
        createDataStreamIndexTemplate();
        createDataStreamDocuments();
        createDataStreamAlias();
    }

    private void createDataStreamPolicy() throws IOException {
        Request request = new Request("PUT", "_ilm/policy/my-lifecycle-policy");
        request.setJsonEntity("""
            {
              "policy": {
                "phases": {
                  "hot": {
                    "actions": {
                      "rollover": {
                        "max_primary_shard_size": "50gb"
                      }
                    }
                  },
                  "delete": {
                    "min_age": "735d",
                    "actions": {
                      "delete": {}
                    }
                  }
                }
              }
            }""");
        client().performRequest(request);
    }

    private void createDataStreamComponentTemplate() throws IOException {
        Request request = new Request("PUT", "_component_template/my-template");
        request.setJsonEntity("""
            {
                "template": {
                   "settings": {
                        "index.lifecycle.name": "my-lifecycle-policy"
                   },
                   "mappings": {
                       "properties": {
                           "@timestamp": {
                               "type": "date",
                               "format": "date_optional_time||epoch_millis"
                           },
                           "data_stream": {
                               "properties": {
                                   "namespace": {"type": "keyword"}
                               }
                           }
                       }
                   }
                }
            }""");
        client().performRequest(request);
    }

    private void createDataStreamIndexTemplate() throws IOException {
        Request request = new Request("PUT", "_index_template/my-index-template");
        request.setJsonEntity("""
            {
                "index_patterns": ["logs-*"],
                "data_stream": {},
                "composed_of": ["my-template"],
                "priority": 500
            }""");
        client().performRequest(request);
    }

    /**
     * The two documents land in different backing indices (the data stream is rolled over in between), so DLS and FLS
     * granted on the data stream name are verified against every backing index, not only the write index.
     */
    private void createDataStreamDocuments() throws IOException {
        Request request = new Request("POST", "logs-foo/_bulk");
        request.addParameter("refresh", "");
        request.setJsonEntity("""
            { "create" : {} }
            { "@timestamp": "2099-05-06T16:21:15.000Z", "data_stream": {"namespace": "16"} }
            """);
        assertMap(entityAsMap(client().performRequest(request)), matchesMap().extraOk().entry("errors", false));
        assertOK(client().performRequest(new Request("POST", "logs-foo/_rollover")));
        request = new Request("POST", "logs-foo/_bulk");
        request.addParameter("refresh", "");
        request.setJsonEntity("""
            { "create" : {} }
            { "@timestamp": "2001-05-06T16:21:15.000Z", "data_stream": {"namespace": "17"} }
            """);
        assertMap(entityAsMap(client().performRequest(request)), matchesMap().extraOk().entry("errors", false));
    }

    private void createDataStreamAlias() throws IOException {
        Request request = new Request("POST", "_aliases");
        request.setJsonEntity("""
            {
              "actions": [
                {
                  "add": {
                    "index": "logs-foo",
                    "alias": "alias-foo"
                  }
                }
              ]
            }""");
        assertMap(entityAsMap(client().performRequest(request)), matchesMap().extraOk().entry("errors", false));
    }
}
