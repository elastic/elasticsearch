/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.common.Strings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Notices raised while <em>resolving</em> an external source (as opposed to while reading it) must reach the client.
 * Resolution runs on the resolver's executor chain, where a response header written directly is lost, and its result is
 * cached, so a notice emitted only where it was raised would also vanish on the second run of the same query. Each case
 * here asserts through HTTP, the channel a client actually reads.
 */
// One node, so the second request in each cold-then-cached case reaches the same node and therefore the same caches; a
// randomised coordinating-only node could route it elsewhere and let that assertion pass cold.
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalSourceResolutionWarningsIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    /** The same query must warn on its second run, when the schema comes from the cache, exactly as on its first. */
    public void testNullMarkerHintWarnsOnColdAndCachedResolve() throws Exception {
        Path dir = createTempDir().resolve("null_marker_hint");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id,note\n1,\\N\n2,plain\n", StandardCharsets.UTF_8);
        String dataset = registerDataset("null_marker_hint", StoragePath.fileUri(dir.resolve("a.csv")), Map.of("mode", "plain"));
        String query = "FROM " + dataset + " | SORT id | KEEP note";

        String hint = "is read as text; set [mode] to [escaped] to read it as null";
        assertThat("cold resolve", warningsOf(query), hasItem(containsString(hint)));
        assertThat("cached resolve", warningsOf(query), hasItem(containsString(hint)));
    }

    public void testEscapedModeQuoteOverrideWarningReachesClient() throws Exception {
        Path dir = createTempDir().resolve("escaped_quote");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        String dataset = registerDataset(
            "escaped_quote",
            StoragePath.fileUri(dir.resolve("a.csv")),
            Map.of("mode", "escaped", "quote", "\"")
        );

        assertThat(warningsOf("FROM " + dataset + " | KEEP note"), hasItem(containsString("turns off the [escaped] mode")));
    }

    /**
     * A strict declared-schema dataset reads no file at resolve time, so a notice that only rode per-file metadata
     * never reached it; the config notice is raised once per path instead, on the cold run and again on the warm one.
     */
    public void testEscapedModeQuoteOverrideWarningReachesClientForStrictDataset() throws Exception {
        Path dir = createTempDir().resolve("escaped_quote_strict");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("b.csv"), "id,note\n2,y\n", StandardCharsets.UTF_8);
        Map<String, Object> settings = Map.of("mode", "escaped", "quote", "\"");
        String single = registerStrictDataset(
            "escaped_quote_strict_file",
            StoragePath.fileUri(dir.resolve("a.csv")),
            idAndNote(),
            settings
        );
        String glob = registerStrictDataset("escaped_quote_strict_glob", StoragePath.fileUri(dir) + "/*.csv", idAndNote(), settings);

        String notice = "turns off the [escaped] mode";
        for (String dataset : List.of(single, glob)) {
            String query = "FROM " + dataset + " | KEEP note";
            assertThat(dataset + " cold", warningsOf(query), hasItem(containsString(notice)));
            assertThat(dataset + " warm", warningsOf(query), hasItem(containsString(notice)));
        }
    }

    private static LinkedHashMap<String, DatasetFieldMapping> idAndNote() {
        LinkedHashMap<String, DatasetFieldMapping> columns = new LinkedHashMap<>();
        columns.put("id", new DatasetFieldMapping("integer", null));
        columns.put("note", new DatasetFieldMapping("keyword", null));
        return columns;
    }

    /** A {@code file_exclusions} drop from a listing with files is logged on the node, not added to the response. */
    public void testFileExclusionIsNotAResponseWarning() throws Exception {
        Path dir = createTempDir().resolve("exclusion");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("_SUCCESS"), "", StandardCharsets.UTF_8);
        // The bare glob has no extension to infer the format from, so name it; a Spark _SUCCESS marker never has one either.
        String dataset = registerDataset("exclusion", StoragePath.fileUri(dir) + "/*", Map.of("format", "csv"));

        assertThat(warningsOf("FROM " + dataset + " | KEEP note"), not(hasItem(containsString("[file_exclusions]"))));
    }

    /**
     * {@code first_file_wins} resolves through the listing cache, so the second run reads the cached expansion; neither
     * run adds the exclusion to the response.
     */
    public void testFileExclusionIsNotAResponseWarningOnColdOrCachedListing() throws Exception {
        Path dir = createTempDir().resolve("exclusion_cached");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("_SUCCESS"), "", StandardCharsets.UTF_8);
        String dataset = registerDataset(
            "exclusion_cached",
            StoragePath.fileUri(dir) + "/*",
            Map.of("format", "csv", "schema_resolution", "first_file_wins")
        );
        String query = "FROM " + dataset + " | KEEP note";

        assertThat("cold listing", warningsOf(query), not(hasItem(containsString("[file_exclusions]"))));
        assertThat("cached listing", warningsOf(query), not(hasItem(containsString("[file_exclusions]"))));
    }

    public void testReservedPartitionNameRenameWarningReachesClient() throws Exception {
        Path dir = createTempDir().resolve("reserved_partition");
        Path part = dir.resolve("_index=alpha");
        Files.createDirectories(part);
        Files.writeString(part.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        String glob = StoragePath.fileUri(dir) + "/*" + "*/*.csv";
        String dataset = registerDataset("reserved_partition", glob, Map.of("hive_partitioning", true));
        String query = "FROM " + dataset + " | KEEP note";

        String notice = "partition key [_index] is named [_partition._index]";
        assertThat("cold listing", warningsOf(query), hasItem(containsString(notice)));
        assertThat("cached listing", warningsOf(query), hasItem(containsString(notice)));
    }

    // docs example 9
    public void testUnmatchedPartitionSpecBindWarnsOnColdAndCachedListing() throws Exception {
        Path dir = createTempDir().resolve("spec_unmatched");
        Path part = dir.resolve("yyy=2024");
        Files.createDirectories(part);
        Files.writeString(part.resolve("a.csv"), "id:integer,ts:datetime\n1,2024-06-15T00:00:00.000Z\n", StandardCharsets.UTF_8);
        String glob = StoragePath.fileUri(dir) + "/*" + "*/*.csv";
        String dataset = registerDataset(
            "spec_unmatched",
            glob,
            Map.of("partition_detection", "hive", "partition_spec", "year(ts)", "schema_resolution", "first_file_wins")
        );
        String query = "FROM " + dataset + " | KEEP id";

        String notice = "names key [year] which was not detected";
        assertThat("cold listing", warningsOf(query), hasItem(containsString(notice)));
        assertThat("cached listing", warningsOf(query), hasItem(containsString(notice)));
    }

    // docs example 10
    public void testWrongUnitPartitionSpecWarnsOnColdAndCachedListing() throws Exception {
        Path dir = createTempDir().resolve("spec_wrong_unit");
        Path part = dir.resolve("year=2024");
        Files.createDirectories(part);
        Files.writeString(part.resolve("a.csv"), "id:integer,start:long\n1,1710000000\n", StandardCharsets.UTF_8);
        String glob = StoragePath.fileUri(dir) + "/*" + "*/*.csv";
        String dataset = registerDataset(
            "spec_wrong_unit",
            glob,
            Map.of("partition_detection", "hive", "partition_spec", "year(start)", "schema_resolution", "first_file_wins")
        );
        String query = "FROM " + dataset + " | WHERE start > 1710000000 | KEEP id";

        String notice = "the unit is likely wrong";
        assertThat("cold listing", warningsOf(query), hasItem(containsString(notice)));
        assertThat("cached listing", warningsOf(query), hasItem(containsString(notice)));
    }

    /** A folder its declared type cannot hold is reported, on a cold listing and on the cached one. */
    public void testPartitionTypesNoticesWarnOnColdAndCachedListing() throws Exception {
        Path dir = createTempDir().resolve("types_notices");
        for (String year : List.of("2024", "unknown")) {
            Path part = dir.resolve("year=" + year);
            Files.createDirectories(part);
            Files.writeString(part.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        }
        String glob = StoragePath.fileUri(dir) + "/*" + "*/*.csv";
        String dataset = registerDataset("types_notices", glob, Map.of("partition_detection", "hive", "partition_types", "year:integer"));
        String query = "FROM " + dataset + " | KEEP note";

        for (String listing : List.of("cold listing", "cached listing")) {
            assertThat(listing, warningsOf(query), hasItem(containsString("folder values such as [unknown] do not fit it")));
        }
    }

    /**
     * Hive column names are not known when the dataset is stored. A declared name no folder carries fails the query,
     * cold and cached: inferring the real column would leave a typo in place.
     */
    public void testHivePartitionTypesUnknownColumnFailsTheQuery() throws Exception {
        Path dir = createTempDir().resolve("types_unknown");
        Path part = dir.resolve("year=2024");
        Files.createDirectories(part);
        Files.writeString(part.resolve("a.csv"), "id,note\n1,x\n", StandardCharsets.UTF_8);
        String glob = StoragePath.fileUri(dir) + "/*" + "*/*.csv";
        String dataset = registerDataset("types_unknown", glob, Map.of("partition_detection", "hive", "partition_types", "yaer:keyword"));
        String query = "FROM " + dataset + " | KEEP note";

        for (String listing : List.of("cold listing", "cached listing")) {
            ResponseException e = expectThrows(ResponseException.class, () -> warningsOf(query));
            assertThat(listing, e.toString(), containsString("declares [yaer], which is not a partition column"));
        }
    }

    public void testKeywordWideningWarningReachesClient() throws Exception {
        Path dir = createTempDir().resolve("keyword_widening");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id,col\n1,100\n2,200\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("b.csv"), "id,col\n3,abc\n4,def\n", StandardCharsets.UTF_8);
        String dataset = registerDataset(
            "keyword_widening",
            StoragePath.fileUri(dir) + "/*.csv",
            Map.of("schema_resolution", "union_by_name", "error_mode", "null_field")
        );

        String query = "FROM " + dataset + " | SORT id | KEEP col";

        String notice = "are read as [keyword]";
        assertThat("cold resolve", warningsOf(query), hasItem(containsString(notice)));
        assertThat("cached resolve", warningsOf(query), hasItem(containsString(notice)));
    }

    public void testMetadataShadowWarningReachesClient() throws Exception {
        Path dir = createTempDir().resolve("metadata_shadow");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "_id,emp_no\nrow-a,1\n", StandardCharsets.UTF_8);
        String dataset = registerDataset("metadata_shadow", StoragePath.fileUri(dir.resolve("a.csv")), Map.of("format", "csv"));

        String notice = "Column [_id] in dataset ["
            + dataset
            + "] is shadowed by METADATA; the METADATA value is used; rename it in the dataset mapping to read both";
        assertThat(warningsOf("FROM " + dataset + " METADATA _id | KEEP emp_no"), hasItem(containsString(notice)));
        assertThat(warningsOf("FROM " + dataset + " | KEEP emp_no"), not(hasItem(containsString("shadowed by METADATA"))));
    }

    public void testMixedLayoutPartitionSpecWarnsOnColdAndCachedListing() throws Exception {
        Path dir = createTempDir().resolve("spec_mixed");
        Path part = dir.resolve("year=2024");
        Files.createDirectories(part);
        Files.writeString(part.resolve("a.csv"), "id:integer,ts:datetime\n1,2024-06-15T00:00:00.000Z\n", StandardCharsets.UTF_8);
        Path other = dir.resolve("other");
        Files.createDirectories(other);
        Files.writeString(other.resolve("b.csv"), "id:integer,ts:datetime\n2,2024-06-16T00:00:00.000Z\n", StandardCharsets.UTF_8);
        String glob = StoragePath.fileUri(dir) + "/*" + "*/*.csv";
        String dataset = registerDataset(
            "spec_mixed",
            glob,
            Map.of("partition_detection", "hive", "partition_spec", "year(ts)", "schema_resolution", "first_file_wins")
        );
        String query = "FROM " + dataset + " | KEEP id";
        String unmatched = "names key [year] which was not detected";
        String mixed = "the layout is mixed";
        assertThat("cold listing", warningsOf(query), hasItem(containsString(unmatched)));
        assertThat("cold listing mixed", warningsOf(query), hasItem(containsString(mixed)));
        assertThat("cached listing", warningsOf(query), hasItem(containsString(unmatched)));
        assertThat("cached listing mixed", warningsOf(query), hasItem(containsString(mixed)));
    }

    public void testPutRejectsPartitionSpecPathSourceWhenMapped() throws Exception {
        Path dir = createTempDir().resolve("spec_put_path");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id:integer,start:long\n1,1718409600\n", StandardCharsets.UTF_8);
        LinkedHashMap<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("@timestamp", new DatasetFieldMapping("date", "start"));
        Exception e = expectThrows(
            Exception.class,
            () -> registerStrictDataset(
                "spec_put_path",
                StoragePath.fileUri(dir.resolve("a.csv")),
                properties,
                Map.of("partition_spec", "year(start, epoch_second)")
            )
        );
        assertThat(e.toString(), containsString("start"));
        assertThat(e.toString(), containsString("bind [@timestamp]"));
    }

    public void testPutRejectsPartitionSpecColumnMissingFromMapping() throws Exception {
        Path dir = createTempDir().resolve("spec_put_nope");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("a.csv"), "id:integer,ts:datetime\n1,2024-06-15T00:00:00.000Z\n", StandardCharsets.UTF_8);
        LinkedHashMap<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("@timestamp", new DatasetFieldMapping("date", "ts"));
        Exception e = expectThrows(
            Exception.class,
            () -> registerStrictDataset(
                "spec_put_nope",
                StoragePath.fileUri(dir.resolve("a.csv")),
                properties,
                Map.of("partition_spec", "year(nope)")
            )
        );
        assertThat(e.toString(), containsString("nope"));
        assertThat(e.toString(), containsString("not a mapping field"));
    }

    /** Runs {@code query} over HTTP and returns the {@code Warning} header messages of the response. */
    private List<String> warningsOf(String query) throws Exception {
        Request request = new Request("POST", "/_query");
        try (XContentBuilder body = JsonXContent.contentBuilder()) {
            body.startObject().field("query", query).endObject();
            request.setJsonEntity(Strings.toString(body));
        }
        Response response = getRestClient().performRequest(request);
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        return response.getWarnings();
    }
}
