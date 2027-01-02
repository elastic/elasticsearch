/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Field and document level security on nested fields: a role must see the same parents and children through {@code NESTED_EXPAND} and
 * {@code NESTED_ANY} as it does through {@code _search}, and no value of a field the role cannot read.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class EsqlSecurityNestedIT extends ESRestTestCase {
    private static final String INDEX = "nested_sec";
    private static final String PASSWORD = "x-pack-test-password";

    private static final String ALL = "nested_all";
    private static final String FLS_CHILD = "nested_fls_child";
    private static final String FLS_NO_NESTED = "nested_fls_no_nested";
    private static final String FLS_EXCEPT = "nested_fls_except";
    private static final String DLS_PARENT = "nested_dls_parent";
    private static final String DLS_NESTED_CHILD = "nested_dls_nested_child";
    private static final String DLS_PLAIN_CHILD = "nested_dls_plain_child";
    private static final String DLS_PARENT_FLS_CHILD = "nested_dls_parent_fls_child";

    private static final String FLS_NOTE_ONLY = "nested_fls_note_only";
    private static final String FLS_PER_INDEX = "nested_fls_per_index";
    private static final String DLS_PER_INDEX = "nested_dls_per_index";

    private static final String INDEX_GAP = "nested_sec_gap";
    private static final String INDEX_SYNTHETIC = "nested_sec_synth";
    private static final String NAMES = "\"names\": [\""
        + INDEX
        + "\", \""
        + INDEX_GAP
        + "\", \""
        + INDEX_SYNTHETIC
        + "\"], "
        + "\"privileges\": [\"read\"]";

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .feature(FeatureFlag.ESQL_NESTED)
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        .rolesFile(Resource.fromClasspath("roles.yml"))
        .user("test-admin", PASSWORD, "test-admin", true)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        String token = basicAuthHeaderValue("test-admin", new SecureString(PASSWORD.toCharArray()));
        return Settings.builder().put(ThreadContext.PREFIX + ".Authorization", token).build();
    }

    @Before
    public void createRolesAndData() throws IOException {
        role(ALL, NAMES);
        role(FLS_CHILD, NAMES + ", " + "\"field_security\": {\"grant\": [\"id\", \"org\", \"items.sku\", \"items.qty\"]}");
        role(FLS_NO_NESTED, NAMES + ", \"field_security\": {\"grant\": [\"id\", \"org\"]}");
        role(FLS_EXCEPT, NAMES + ", " + "\"field_security\": {\"grant\": [\"*\"], \"except\": [\"items.secret\", \"items.note\"]}");
        role(DLS_PARENT, NAMES + ", \"query\": \"{\\\"term\\\": {\\\"org\\\": \\\"sales\\\"}}\"");
        role(
            DLS_NESTED_CHILD,
            NAMES
                + ", \"query\": "
                + "\"{\\\"nested\\\": {\\\"path\\\": \\\"items\\\", \\\"query\\\": {\\\"term\\\": {\\\"items.sku\\\": \\\"a\\\"}}}}\""
        );
        role(DLS_PLAIN_CHILD, NAMES + ", \"query\": \"{\\\"term\\\": {\\\"items.sku\\\": \\\"a\\\"}}\"");
        role(
            DLS_PARENT_FLS_CHILD,
            NAMES
                + ", \"query\": \"{\\\"term\\\": {\\\"org\\\": \\\"eng\\\"}}\", "
                + "\"field_security\": {\"grant\": [\"id\", \"org\", \"items.sku\", \"items.qty\"]}"
        );

        role(
            FLS_PER_INDEX,
            "\"names\": [\"" + INDEX + "\"], \"privileges\": [\"read\"]",
            "\"names\": [\"" + INDEX_GAP + "\"], \"privileges\": [\"read\"], \"field_security\": {\"grant\": [\"id\", \"items.sku\"]}"
        );
        role(
            DLS_PER_INDEX,
            "\"names\": [\"" + INDEX + "\"], \"privileges\": [\"read\"], \"query\": \"{\\\"term\\\": {\\\"org\\\": \\\"sales\\\"}}\"",
            "\"names\": [\"" + INDEX_GAP + "\"], \"privileges\": [\"read\"]"
        );
        role(FLS_NOTE_ONLY, NAMES + ", \"field_security\": {\"grant\": [\"id\", \"items.note\"]}");

        String mapping = """
            "properties": {
              "id": {"type": "keyword"},
              "org": {"type": "keyword"},
              "items": {"type": "nested", "properties": {
                "sku": {"type": "keyword"},
                "qty": {"type": "long"},
                "secret": {"type": "keyword"},
                "note": {"type": "text"}
              }}
            }""";
        Settings oneShard = indexSettings(1, 0).build();
        createIndex(INDEX, oneShard, mapping);
        createIndex(INDEX_GAP, oneShard, mapping);
        createIndex(INDEX_SYNTHETIC, Settings.builder().put(oneShard).put("index.mapping.source.mode", "synthetic").build(), mapping);
        Request bulk = new Request("POST", "/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity(bulkOf(INDEX) + bulkOf(INDEX_SYNTHETIC) + """
            {"index": {"_index": "nested_sec_gap", "_id": "5"}}
            {"id": "5", "org": "eng", "items": [\
            {"sku": "x", "qty": 9, "secret": "s-x"},\
            {"sku": "y", "qty": 8, "secret": "s-y", "note": "hello"}]}
            """);
        client().performRequest(bulk);

        Request aliases = new Request("POST", "/_aliases");
        aliases.setJsonEntity("""
            {"actions": [
              {"add": {"index": "nested_sec", "alias": "nested_sec_sales", "filter": {"term": {"org": "sales"}}}},
              {"add": {"index": "nested_sec", "alias": "nested_sec_sku_a",
                "filter": {"nested": {"path": "items", "query": {"term": {"items.sku": "a"}}}}}}
            ]}""");
        client().performRequest(aliases);
    }

    private static String bulkOf(String index) {
        return """
            {"index": {"_index": "%s", "_id": "1"}}
            {"id": "1", "org": "sales", "items": [\
            {"sku": "a", "qty": 1, "secret": "s-a1", "note": "alpha red"},\
            {"sku": "b", "qty": 2, "secret": "s-b1", "note": "beta blue"}]}
            {"index": {"_index": "%s", "_id": "2"}}
            {"id": "2", "org": "eng", "items": [{"sku": "c", "qty": 5, "secret": "s-c1", "note": "gamma red"}]}
            {"index": {"_index": "%s", "_id": "3"}}
            {"id": "3", "org": "sales"}
            {"index": {"_index": "%s", "_id": "4"}}
            {"id": "4", "org": "eng", "items": [\
            {"sku": "a", "qty": 7, "secret": "s-a2", "note": "delta"},\
            {"sku": "d", "qty": 1, "secret": "s-d", "note": "epsilon"}]}
            """.formatted(index, index, index, index);
    }

    // ---- NESTED_EXPAND ----

    public void testExpandAsAnAdminSeesEverything() throws IOException {
        assertThat(rows(ALL, EXPAND_ALL), equalTo(ALL_ROWS));
    }

    public void testExpandWithHiddenChildFieldsKeepsTheVisibleOnes() throws IOException {
        assertThat(rows(FLS_CHILD, EXPAND_ALL), equalTo(ALL_ROWS));
        assertThat(rows(FLS_EXCEPT, EXPAND_ALL), equalTo(ALL_ROWS));
    }

    public void testExpandRejectsAHiddenChildField() throws IOException {
        assertRejected(FLS_CHILD, "FROM nested_sec | NESTED_EXPAND items | KEEP id, items.secret", "Unknown column [items.secret]");
        assertRejected(FLS_CHILD, "FROM nested_sec | NESTED_EXPAND items | KEEP id, items.note", "Unknown column [items.note]");
        assertRejected(FLS_EXCEPT, "FROM nested_sec | NESTED_EXPAND items | KEEP id, items.secret", "Unknown column [items.secret]");
    }

    public void testExpandWithTheWholeNestedFieldHidden() throws IOException {
        assertRejected(FLS_NO_NESTED, "FROM nested_sec | NESTED_EXPAND items | KEEP id", "Unknown column [items]");
        assertRejected(FLS_NO_NESTED, "FROM nested_sec | NESTED_EXPAND items | KEEP id, items.sku", "Unknown column [items]");
    }

    public void testExpandDoesNotLoadAHiddenChildFieldFromTheSource() throws IOException {
        for (String index : List.of(INDEX, INDEX_SYNTHETIC)) {
            String load = "SET unmapped_fields=\"load\"; FROM "
                + index
                + " | NESTED_EXPAND items | KEEP id, items.secret, items.note | SORT id, items.note";
            List<List<Object>> noValues = List.of(
                row("1", null, null),
                row("1", null, null),
                row("2", null, null),
                row("3", null, null),
                row("4", null, null),
                row("4", null, null)
            );
            assertThat(rows(FLS_CHILD, load), equalTo(noValues));
            assertThat(rows(FLS_EXCEPT, load), equalTo(noValues));
            assertThat(
                rows(FLS_NOTE_ONLY, load),
                equalTo(
                    List.of(
                        row("1", null, "alpha red"),
                        row("1", null, "beta blue"),
                        row("2", null, "gamma red"),
                        row("3", null, null),
                        row("4", null, "delta"),
                        row("4", null, "epsilon")
                    )
                )
            );
            assertRejected(FLS_NO_NESTED, load, "NESTED_EXPAND requires a mapped nested field, not [items]");
        }
    }

    public void testFromDoesNotLoadAHiddenChildFieldFromTheSource() throws IOException {
        for (String index : List.of(INDEX, INDEX_SYNTHETIC)) {
            String load = "SET unmapped_fields=\"load\"; FROM " + index + " | KEEP id, items.secret | SORT id";
            List<List<Object>> noValues = List.of(row("1", null), row("2", null), row("3", null), row("4", null));
            assertThat(rows(FLS_CHILD, load), equalTo(noValues));
            assertThat(rows(FLS_EXCEPT, load), equalTo(noValues));
        }
    }

    public void testExpandReadsTheVisibleChildOfASourceBackedFieldWhenAnObjectBeforeItHasNoValue() throws IOException {
        // No SORT: with only items.note visible, the row order is what shows that each value stayed on its own child
        String note = "FROM nested_sec_gap | NESTED_EXPAND items | KEEP id, items.note";
        assertThat(rows(ALL, note), equalTo(List.of(row("5", null), row("5", "hello"))));
        assertThat(rows(FLS_NOTE_ONLY, note), equalTo(List.of(row("5", null), row("5", "hello"))));
        assertThat(
            rows(FLS_EXCEPT, "FROM nested_sec_gap | NESTED_EXPAND items | KEEP id, items.sku | SORT items.sku"),
            equalTo(List.of(row("5", "x"), row("5", "y")))
        );
    }

    public void testExpandThroughACopyOrRenameOfTheCollectionKeepsTheRoleSecurity() throws IOException {
        for (String reference : List.of("EVAL o = items", "RENAME items AS o")) {
            String visible = "FROM nested_sec | " + reference + " | NESTED_EXPAND o | KEEP id, o.sku, o.qty | SORT id, o.sku";
            assertThat(reference, rows(FLS_CHILD, visible), equalTo(ALL_ROWS));
            assertRejected(
                FLS_CHILD,
                "FROM nested_sec | " + reference + " | NESTED_EXPAND o | KEEP id, o.secret",
                "Unknown column [o.secret]"
            );
            assertRejected(FLS_NO_NESTED, "FROM nested_sec | " + reference + " | NESTED_EXPAND o | KEEP id", "Unknown column [items]");
            assertThat(
                reference,
                rows(DLS_PARENT, "FROM nested_sec | " + reference + " | NESTED_EXPAND o | KEEP id, o.sku | SORT id, o.sku"),
                equalTo(List.of(row("1", "a"), row("1", "b"), row("3", null)))
            );
            String load = "SET unmapped_fields=\"load\"; FROM nested_sec | "
                + reference
                + " | NESTED_EXPAND o | KEEP id, o.secret | SORT id, o.secret";
            assertThat(
                reference,
                rows(ALL, load),
                equalTo(List.of(row("1", "s-a1"), row("1", "s-b1"), row("2", "s-c1"), row("3", null), row("4", "s-a2"), row("4", "s-d")))
            );
            assertThat(
                reference,
                rows(FLS_CHILD, load),
                equalTo(List.of(row("1", null), row("1", null), row("2", null), row("3", null), row("4", null), row("4", null)))
            );
        }
    }

    public void testExpandAcrossIndicesDoesNotReadAFieldOnlyOneIndexHides() throws IOException {
        String both = "FROM nested_sec,nested_sec_gap | NESTED_EXPAND items | WHERE id == \"5\""
            + " | KEEP id, items.sku, items.secret, items.note | SORT items.sku";
        assertThat(rows(ALL, both), equalTo(List.of(row("5", "x", "s-x", null), row("5", "y", "s-y", "hello"))));
        assertThat(rows(FLS_PER_INDEX, both), equalTo(List.of(row("5", "x", null, null), row("5", "y", null, null))));
        assertThat(
            rows(
                FLS_PER_INDEX,
                "FROM nested_sec,nested_sec_gap | NESTED_EXPAND items | WHERE id == \"1\" | KEEP items.secret | SORT items.secret"
            ),
            equalTo(List.of(List.of("s-a1"), List.of("s-b1")))
        );
    }

    public void testAnyAcrossIndicesDoesNotMatchAFieldOnlyOneIndexHides() throws IOException {
        String secret = "FROM nested_sec,nested_sec_gap | WHERE NESTED_ANY(items.secret == \"s-x\") | KEEP id";
        assertThat(rows(ALL, secret), equalTo(ids("5")));
        assertThat(rows(FLS_PER_INDEX, secret), equalTo(ids()));
        String match = "FROM nested_sec,nested_sec_gap | WHERE NESTED_ANY(MATCH(items.note, \"hello\")) | KEEP id";
        assertThat(rows(ALL, match), equalTo(ids("5")));
        assertThat(rows(FLS_PER_INDEX, match), equalTo(ids()));
        String unpushed = "FROM nested_sec,nested_sec_gap | WHERE NESTED_ANY(CONCAT(items.secret, \"\") == \"s-y\") | KEEP id";
        assertThat(rows(ALL, unpushed), equalTo(ids("5")));
        assertThat(rows(FLS_PER_INDEX, unpushed), equalTo(ids()));
        assertNotPushed(FLS_PER_INDEX, unpushed);
    }

    public void testExpandAcrossIndicesAppliesTheDocumentSecurityOfEachIndex() throws IOException {
        assertThat(
            rows(DLS_PER_INDEX, "FROM nested_sec,nested_sec_gap | NESTED_EXPAND items | KEEP id, items.sku | SORT id, items.sku"),
            equalTo(List.of(row("1", "a"), row("1", "b"), row("3", null), row("5", "x"), row("5", "y")))
        );
        assertThat(
            rows(DLS_PER_INDEX, "FROM nested_sec,nested_sec_gap | WHERE NESTED_ANY(items.qty > 1) | KEEP id | SORT id"),
            equalTo(ids("1", "5"))
        );
    }

    public void testAFilteredAliasShowsTheChildrenOfItsParentsOnly() throws IOException {
        String expand = "FROM %s | NESTED_EXPAND items | KEEP id, items.sku | SORT id, items.sku";
        assertThat(
            rows("test-admin", expand.formatted("nested_sec_sales")),
            equalTo(List.of(row("1", "a"), row("1", "b"), row("3", null)))
        );
        assertThat(
            rows("test-admin", expand.formatted("nested_sec_sku_a")),
            equalTo(List.of(row("1", "a"), row("1", "b"), row("4", "a"), row("4", "d")))
        );
        String any = "FROM %s | WHERE NESTED_ANY(items.qty > 1) | KEEP id | SORT id";
        assertThat(rows("test-admin", any.formatted("nested_sec_sales")), equalTo(ids("1")));
        assertThat(rows("test-admin", any.formatted("nested_sec_sku_a")), equalTo(ids("1", "4")));
    }

    public void testExpandReadsAVisibleTextChildOfAnIndexWithSyntheticSource() throws IOException {
        String note = "FROM nested_sec_synth | NESTED_EXPAND items | KEEP id, items.note | SORT id, items.note";
        List<List<Object>> expected = List.of(
            row("1", "alpha red"),
            row("1", "beta blue"),
            row("2", "gamma red"),
            row("3", null),
            row("4", "delta"),
            row("4", "epsilon")
        );
        assertThat(rows(ALL, note), equalTo(expected));
        assertThat(rows(FLS_NOTE_ONLY, note), equalTo(expected));
        assertThat(
            rows(FLS_CHILD, "FROM nested_sec_synth | NESTED_EXPAND items | KEEP id, items.sku | SORT id, items.sku"),
            equalTo(List.of(row("1", "a"), row("1", "b"), row("2", "c"), row("3", null), row("4", "a"), row("4", "d")))
        );
    }

    public void testExpandUnderDocumentLevelSecurity() throws IOException {
        assertThat(rows(DLS_PARENT, EXPAND_ALL), equalTo(List.of(row("1", "a", 1), row("1", "b", 2), row("3", null, null))));
        assertThat(
            rows(DLS_NESTED_CHILD, EXPAND_ALL),
            equalTo(List.of(row("1", "a", 1), row("1", "b", 2), row("4", "a", 7), row("4", "d", 1)))
        );
        assertThat(rows(DLS_PLAIN_CHILD, EXPAND_ALL), equalTo(List.<List<Object>>of()));
    }

    public void testExpandUnderDocumentAndFieldLevelSecurity() throws IOException {
        assertThat(rows(DLS_PARENT_FLS_CHILD, EXPAND_ALL), equalTo(List.of(row("2", "c", 5), row("4", "a", 7), row("4", "d", 1))));
        assertRejected(
            DLS_PARENT_FLS_CHILD,
            "FROM nested_sec | NESTED_EXPAND items | KEEP id, items.secret",
            "Unknown column [items.secret]"
        );
    }

    public void testExpandCountsOnlyTheChildrenOfTheVisibleParents() throws IOException {
        String count = "FROM nested_sec | NESTED_EXPAND items | STATS c = COUNT(*)";
        assertThat(rows(ALL, count), equalTo(List.of(List.of(6))));
        assertThat(rows(DLS_PARENT, count), equalTo(List.of(List.of(3))));
        assertThat(rows(DLS_NESTED_CHILD, count), equalTo(List.of(List.of(4))));
        assertThat(rows(DLS_PLAIN_CHILD, count), equalTo(List.of(List.of(0))));
        assertThat(rows(DLS_PARENT_FLS_CHILD, count), equalTo(List.of(List.of(3))));
    }

    public void testFromKeepDoesNotReturnTheNestedParentYet() throws IOException {
        assertThat(columns(ALL, "FROM nested_sec | KEEP *"), equalTo(List.of("id", "org")));
        assertThat(columns(FLS_CHILD, "FROM nested_sec | KEEP *"), equalTo(List.of("id", "org")));
        assertThat(columns(FLS_NO_NESTED, "FROM nested_sec | KEEP *"), equalTo(List.of("id", "org")));
    }

    public void testFromKeepAppliesTheFieldAndDocumentSecurityOfTheRole() throws IOException {
        assertRejected(FLS_CHILD, "FROM nested_sec | KEEP id, items.secret", "Unknown column [items.secret]");
        assertThat(rows(DLS_PARENT, "FROM nested_sec | KEEP id | SORT id"), equalTo(List.of(List.of("1"), List.of("3"))));
        assertThat(rows(DLS_PLAIN_CHILD, "FROM nested_sec | KEEP id | SORT id"), equalTo(List.<List<Object>>of()));
    }

    // ---- NESTED_ANY ----

    public void testAnyPushedPredicate() throws IOException {
        String query = "FROM nested_sec | WHERE NESTED_ANY(items.qty > 1) | KEEP id | SORT id";
        assertThat(rows(ALL, query), equalTo(ids("1", "2", "4")));
        assertThat(rows(FLS_CHILD, query), equalTo(ids("1", "2", "4")));
        assertThat(rows(DLS_PARENT, query), equalTo(ids("1")));
        assertThat(rows(DLS_NESTED_CHILD, query), equalTo(ids("1", "4")));
        assertThat(rows(DLS_PLAIN_CHILD, query), equalTo(ids()));
        assertThat(rows(DLS_PARENT_FLS_CHILD, query), equalTo(ids("2", "4")));
        for (String user : List.of(ALL, FLS_CHILD, DLS_PARENT)) {
            assertThat(
                user,
                luceneQueries(user, query),
                hasItem(allOf(containsString("ToParentBlockJoinQuery"), containsString("items.qty")))
            );
        }
    }

    public void testAnyOnAHiddenChildField() throws IOException {
        String secret = "FROM nested_sec | WHERE NESTED_ANY(items.secret == \"s-a1\") | KEEP id";
        assertThat(rows(ALL, secret), equalTo(ids("1")));
        assertRejected(FLS_CHILD, secret, "Unknown column [items.secret]");
        assertRejected(FLS_EXCEPT, secret, "Unknown column [items.secret]");
        assertRejected(FLS_NO_NESTED, secret, "Unknown column [items.secret]");
        assertRejected(DLS_PARENT_FLS_CHILD, secret, "Unknown column [items.secret]");
        assertThat(rows(DLS_PARENT, secret), equalTo(ids("1")));
        assertThat(rows(DLS_NESTED_CHILD, secret), equalTo(ids("1")));
    }

    public void testAnyWithAPredicateLucenePartlyRuns() throws IOException {
        String visible = "FROM nested_sec | WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > LENGTH(items.sku)) | KEEP id";
        assertThat(rows(ALL, visible), equalTo(ids("4")));
        assertThat(rows(FLS_CHILD, visible), equalTo(ids("4")));
        assertThat(rows(DLS_PARENT, visible), equalTo(ids()));
        assertThat(rows(DLS_NESTED_CHILD, visible), equalTo(ids("4")));
        assertThat(rows(DLS_PARENT_FLS_CHILD, visible), equalTo(ids("4")));
        for (String user : List.of(ALL, FLS_CHILD, DLS_PARENT)) {
            List<String> queries = luceneQueries(user, visible);
            assertThat(user, queries, hasItem(allOf(containsString("ToParentBlockJoinQuery"), containsString("items.sku:a"))));
            assertThat(user, queries, everyItem(not(containsString("items.qty"))));
        }

        String hidden = "FROM nested_sec | WHERE NESTED_ANY(items.secret == \"s-a2\" AND LENGTH(items.secret) > 2) | KEEP id";
        assertThat(rows(ALL, hidden), equalTo(ids("4")));
        assertRejected(FLS_CHILD, hidden, "Unknown column [items.secret]");
        assertRejected(FLS_EXCEPT, hidden, "Unknown column [items.secret]");
        assertThat(rows(DLS_PARENT, hidden), equalTo(ids()));
    }

    public void testAnyWithAPredicateLuceneCannotRun() throws IOException {
        String visible = "FROM nested_sec | WHERE NESTED_ANY(CONCAT(items.sku, \"\") == \"a\" AND items.qty > LENGTH(items.sku)) | KEEP id";
        assertThat(rows(ALL, visible), equalTo(ids("4")));
        assertThat(rows(FLS_CHILD, visible), equalTo(ids("4")));
        assertThat(rows(DLS_PARENT, visible), equalTo(ids()));
        assertThat(rows(DLS_NESTED_CHILD, visible), equalTo(ids("4")));
        assertThat(rows(DLS_PARENT_FLS_CHILD, visible), equalTo(ids("4")));
        for (String user : List.of(ALL, FLS_CHILD, DLS_PARENT)) {
            assertNotPushed(user, visible);
        }

        String hidden = "FROM nested_sec | WHERE NESTED_ANY(CONCAT(items.secret, \"\") == \"s-a2\") | KEEP id";
        assertThat(rows(ALL, hidden), equalTo(ids("4")));
        assertNotPushed(ALL, hidden);
        assertRejected(FLS_CHILD, hidden, "Unknown column [items.secret]");
        assertRejected(FLS_EXCEPT, hidden, "Unknown column [items.secret]");
        assertThat(rows(DLS_PARENT, hidden), equalTo(ids()));
    }

    private void assertNotPushed(String user, String query) throws IOException {
        List<String> queries = luceneQueries(user, query);
        assertThat(user, queries, not(empty()));
        assertThat(user, queries, everyItem(not(containsString("ToParentBlockJoinQuery"))));
    }

    public void testAnyThroughACopyOrRenameOfTheCollectionKeepsTheRoleSecurity() throws IOException {
        for (String reference : List.of("EVAL o = items", "RENAME items AS o")) {
            String secret = "FROM nested_sec | " + reference + " | WHERE NESTED_ANY(o, o.secret == \"s-a1\") | KEEP id";
            assertThat(reference, rows(ALL, secret), equalTo(ids("1")));
            assertRejected(FLS_CHILD, secret, "Unknown column [o.secret]");
            assertThat(
                reference,
                rows(DLS_PARENT, "FROM nested_sec | " + reference + " | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id | SORT id"),
                equalTo(ids("1"))
            );
        }
    }

    public void testAnyOverAHiddenChildDoesNotTellWhichParentsHoldIt() throws IOException {
        String negated = "FROM nested_sec | WHERE NOT NESTED_ANY(items.secret == \"s-a1\") | KEEP id";
        assertRejected(FLS_CHILD, negated, "Unknown column [items.secret]");
        String inEval = "FROM nested_sec | EVAL hit = NESTED_ANY(items.secret == \"s-a1\") | KEEP id, hit";
        assertRejected(FLS_CHILD, inEval, "Unknown column [items.secret]");
    }

    public void testAnyMatchOnATextChild() throws IOException {
        String match = "FROM nested_sec | WHERE NESTED_ANY(MATCH(items.note, \"red\")) | KEEP id | SORT id";
        assertThat(rows(ALL, match), equalTo(ids("1", "2")));
        assertThat(rows(DLS_PARENT, match), equalTo(ids("1")));
        assertThat(rows(DLS_NESTED_CHILD, match), equalTo(ids("1")));
        assertThat(rows(DLS_PLAIN_CHILD, match), equalTo(ids()));
        assertRejected(FLS_CHILD, match, "Unknown column [items.note]");
        assertRejected(FLS_EXCEPT, match, "Unknown column [items.note]");
        assertRejected(FLS_NO_NESTED, match, "Unknown column [items.note]");
        assertRejected(DLS_PARENT_FLS_CHILD, match, "Unknown column [items.note]");
    }

    public void testAnyMatchPhraseAndMatchOperatorOnATextChild() throws IOException {
        for (String search : List.of("MATCH_PHRASE(items.note, \"alpha red\")", "items.note : \"alpha\"")) {
            String query = "FROM nested_sec | WHERE NESTED_ANY(" + search + ") | KEEP id | SORT id";
            assertThat(rows(ALL, query), equalTo(ids("1")));
            assertThat(rows(DLS_PARENT, query), equalTo(ids("1")));
            assertThat(rows(DLS_NESTED_CHILD, query), equalTo(ids("1")));
            assertThat(rows(DLS_PLAIN_CHILD, query), equalTo(ids()));
            assertRejected(FLS_CHILD, query, "Unknown column [items.note]");
            assertRejected(FLS_EXCEPT, query, "Unknown column [items.note]");
        }
    }

    public void testAnyMatchOnAVisibleChildNextToAHiddenOne() throws IOException {
        String match = "FROM nested_sec | WHERE NESTED_ANY(MATCH(items.sku, \"a\") AND items.qty > 1) | KEEP id | SORT id";
        assertThat(rows(ALL, match), equalTo(ids("4")));
        assertThat(rows(FLS_CHILD, match), equalTo(ids("4")));
        assertThat(rows(DLS_PARENT, match), equalTo(ids()));
        String operator = "FROM nested_sec | WHERE NESTED_ANY(items.sku : \"a\") | KEEP id | SORT id";
        assertThat(rows(DLS_PARENT_FLS_CHILD, operator), equalTo(ids("4")));
    }

    public void testAnyCountsOnlyTheVisibleParents() throws IOException {
        String count = "FROM nested_sec | WHERE NESTED_ANY(items.qty > 0) | STATS c = COUNT(*)";
        assertThat(rows(ALL, count), equalTo(List.of(List.of(3))));
        assertThat(rows(DLS_PARENT, count), equalTo(List.of(List.of(1))));
        assertThat(rows(DLS_NESTED_CHILD, count), equalTo(List.of(List.of(2))));
        assertThat(rows(DLS_PLAIN_CHILD, count), equalTo(List.of(List.of(0))));
    }

    public void testSearchAndEsqlSeeTheSameParents() throws IOException {
        for (String user : List.of(ALL, FLS_CHILD, FLS_NO_NESTED, FLS_EXCEPT, DLS_PARENT, DLS_NESTED_CHILD, DLS_PLAIN_CHILD)) {
            assertThat(user, rows(user, "FROM nested_sec METADATA _id | KEEP _id | SORT _id"), equalTo(searchIds(user)));
        }
    }

    /**
     * {@code NESTED_ANY} keeps the parents a {@code nested} query finds, and {@code NESTED_EXPAND} gives the children that query's
     * inner hits return, for every role that can read {@code items.sku} and {@code items.qty} in at least one of the indices.
     */
    public void testSearchAndEsqlSeeTheSameNestedDocuments() throws IOException {
        String indices = INDEX + "," + INDEX_GAP;
        String any = "FROM " + indices + " METADATA _index, _id | WHERE NESTED_ANY(items.qty > 1) | KEEP _index, _id";
        String expand = "FROM "
            + indices
            + " METADATA _index, _id | NESTED_EXPAND items | WHERE items.sku IS NOT NULL | KEEP _index, _id, items.sku";
        for (String user : List.of(
            ALL,
            FLS_CHILD,
            FLS_EXCEPT,
            DLS_PARENT,
            DLS_NESTED_CHILD,
            DLS_PLAIN_CHILD,
            DLS_PARENT_FLS_CHILD,
            FLS_PER_INDEX,
            DLS_PER_INDEX
        )) {
            List<List<Object>> parents = new ArrayList<>();
            for (Map<String, Object> hit : nestedSearchHits(user, indices, "{\"range\": {\"items.qty\": {\"gt\": 1}}}")) {
                parents.add(row(hit.get("_index"), hit.get("_id")));
            }
            assertThat(user, rows(user, any), containsInAnyOrder(parents.toArray()));

            List<List<Object>> children = new ArrayList<>();
            for (Map<String, Object> hit : nestedSearchHits(user, indices, "{\"match_all\": {}}")) {
                for (Object sku : innerHitValues(hit, "items.sku")) {
                    children.add(row(hit.get("_index"), hit.get("_id"), sku));
                }
            }
            assertThat(user, rows(user, expand), containsInAnyOrder(children.toArray()));
        }
    }

    // ---- helpers ----

    private static final String EXPAND_ALL = "FROM nested_sec | NESTED_EXPAND items | KEEP id, items.sku, items.qty | SORT id, items.sku";

    private static final List<List<Object>> ALL_ROWS = List.of(
        row("1", "a", 1),
        row("1", "b", 2),
        row("2", "c", 5),
        row("3", null, null),
        row("4", "a", 7),
        row("4", "d", 1)
    );

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    private static List<List<Object>> ids(String... ids) {
        List<List<Object>> rows = new ArrayList<>();
        for (String id : ids) {
            rows.add(List.of(id));
        }
        return rows;
    }

    private void role(String name, String... indices) throws IOException {
        Request role = new Request("PUT", "/_security/role/" + name);
        role.setJsonEntity("{\"indices\": [{" + String.join("}, {", indices) + "}]}");
        client().performRequest(role);
        Request user = new Request("PUT", "/_security/user/" + name);
        user.setJsonEntity("{\"password\": \"" + PASSWORD + "\", \"roles\": [\"" + name + "\"]}");
        client().performRequest(user);
    }

    private Response run(String user, String query) throws IOException {
        return run(user, query, false);
    }

    private Response run(String user, String query, boolean profile) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity("{\"query\": \"" + query.replace("\\", "\\\\").replace("\"", "\\\"") + "\", \"profile\": " + profile + "}");
        request.setOptions(
            RequestOptions.DEFAULT.toBuilder().addHeader("es-security-runas-user", user).setWarningsHandler(WarningsHandler.PERMISSIVE)
        );
        return client().performRequest(request);
    }

    @SuppressWarnings("unchecked")
    private List<List<Object>> rows(String user, String query) throws IOException {
        return (List<List<Object>>) entityAsMap(run(user, query)).get("values");
    }

    /**
     * The Lucene queries the source operators ran for {@code query}, read from the profile.
     */
    @SuppressWarnings("unchecked")
    private List<String> luceneQueries(String user, String query) throws IOException {
        List<String> queries = new ArrayList<>();
        Map<String, Object> profile = (Map<String, Object>) entityAsMap(run(user, query, true)).get("profile");
        for (Map<String, Object> driver : (List<Map<String, Object>>) profile.get("drivers")) {
            for (Map<String, Object> operator : (List<Map<String, Object>>) driver.get("operators")) {
                Map<String, Object> status = (Map<String, Object>) operator.get("status");
                if (status != null && status.get("processed_queries") instanceof List<?> processed) {
                    queries.addAll((List<String>) processed);
                }
            }
        }
        return queries;
    }

    @SuppressWarnings("unchecked")
    private List<String> columns(String user, String query) throws IOException {
        List<String> names = new ArrayList<>();
        for (Map<String, Object> column : (List<Map<String, Object>>) entityAsMap(run(user, query)).get("columns")) {
            names.add((String) column.get("name"));
        }
        return names;
    }

    private void assertRejected(String user, String query, String message) throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> run(user, query));
        assertThat(user, e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(user, EntityUtils.toString(e.getResponse().getEntity()), containsString(message));
    }

    private List<List<Object>> searchIds(String user) throws IOException {
        Request request = new Request("GET", "/" + INDEX + "/_search");
        request.addParameter("size", "100");
        request.addParameter("_source", "false");
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("es-security-runas-user", user));
        TreeSet<String> ids = new TreeSet<>();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) entityAsMap(client().performRequest(request))
            .get("hits")).get("hits");
        for (Map<String, Object> hit : hits) {
            ids.add((String) hit.get("_id"));
        }
        return ids(ids.toArray(String[]::new));
    }

    /**
     * The parents a {@code nested} query on {@code items} matches, each with the {@code items.sku} doc values of its matching children
     * in its inner hits.
     */
    private List<Map<String, Object>> nestedSearchHits(String user, String indices, String childQuery) throws IOException {
        Request request = new Request("POST", "/" + indices + "/_search");
        request.addParameter("size", "100");
        request.setJsonEntity("""
            {"_source": false, "query": {"nested": {"path": "items", "query": %s,
              "inner_hits": {"size": 100, "_source": false, "docvalue_fields": ["items.sku"]}}}}""".formatted(childQuery));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("es-security-runas-user", user));
        return ObjectPath.createFromResponse(client().performRequest(request)).evaluate("hits.hits");
    }

    @SuppressWarnings("unchecked")
    private static List<Object> innerHitValues(Map<String, Object> hit, String field) throws IOException {
        List<Object> values = new ArrayList<>();
        List<Map<String, Object>> children = new ObjectPath(hit).evaluate("inner_hits.items.hits.hits");
        for (Map<String, Object> child : children) {
            Map<String, List<Object>> fields = (Map<String, List<Object>>) child.getOrDefault("fields", Map.of());
            values.addAll(fields.getOrDefault(field, List.of()));
        }
        return values;
    }
}
