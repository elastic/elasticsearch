/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.Build;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.xpack.eql.action.EqlSearchAction;
import org.elasticsearch.xpack.eql.action.EqlSearchRequest;
import org.elasticsearch.xpack.eql.plugin.EqlPlugin;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.junit.Before;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class EqlFetchedColumnsIT extends AbstractEsqlIntegTestCase {

    private static final String INDEX = "eql_fetched_columns";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(CollectionUtils.appendToCopy(super.nodePlugins(), EqlPlugin.class), CapturePlugin.class);
    }

    @Before
    public void setupIndex() {
        assumeTrue("EQL command is snapshot-only", Build.current().isSnapshot());
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "event.category",
                    "type=keyword",
                    "user",
                    "type=keyword",
                    "pid",
                    "type=long",
                    "note",
                    "type=keyword"
                )
        );
        client().prepareBulk()
            .add(new IndexRequest(INDEX).id("p1").source(event("2026-07-22T10:00:00Z", "process", "alice", 1)))
            .add(new IndexRequest(INDEX).id("n1").source(event("2026-07-22T10:00:01Z", "network", "alice", 2)))
            .add(new IndexRequest(INDEX).id("p2").source(event("2026-07-22T10:00:02Z", "process", "bob", 3)))
            .add(new IndexRequest(INDEX).id("n2").source(event("2026-07-22T10:00:03Z", "network", "bob", 4)))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private static Map<String, Object> event(String timestamp, String category, String user, long pid) {
        return Map.of("@timestamp", timestamp, "event.category", category, "user", user, "pid", pid, "note", "note-" + pid);
    }

    public void testKeepFetchesOnlyTheKeptField() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"process where true\" | KEEP pid | SORT pid");
        assertThat(rows, equalTo(List.of(List.of(1L), List.of(3L))));
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.of("pid")));
        assertNoSourceFetched();
    }

    public void testStatsCountFetchesNoField() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"any where true\" | STATS c = COUNT(*)");
        assertThat(rows, equalTo(List.of(List.of(4L))));
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.<String>of()));
        assertNoSourceFetched();
    }

    public void testEvalOnlyFetchesNoField() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"process where true\" | EVAL x = 1 | KEEP x");
        assertThat(rows, equalTo(List.of(List.of(1), List.of(1))));
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.<String>of()));
        assertNoSourceFetched();
    }

    public void testSequenceStatsCountFetchesNoField() {
        String query = "EQL " + INDEX + " \"sequence by user [process where true] [network where true]\" | STATS c = COUNT(*)";
        assertThat(rows(query), equalTo(List.of(List.of(4L))));
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.<String>of()));
        assertNoSourceFetched();
    }

    public void testLoadedUnmappedColumnReadsASyntheticSource() {
        String index = INDEX + "_synthetic";
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.mapping.source.mode", "synthetic"))
                .setMapping("""
                    {"dynamic":false,"properties":{"@timestamp":{"type":"date"},"event.category":{"type":"keyword"},
                    "user":{"type":"keyword"},"pid":{"type":"long"}}}""")
        );
        client().prepareBulk()
            .add(new IndexRequest(index).id("p1").source(event("2026-07-22T10:00:00Z", "process", "alice", 1)))
            .add(new IndexRequest(index).id("n1").source(event("2026-07-22T10:00:01Z", "network", "alice", 2)))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        String load = "SET unmapped_fields = \"load\"; EQL " + index;
        assertThat(rows(load + " \"process where true\" | KEEP note"), equalTo(List.of(List.of("note-1"))));
        assertThat(CapturePlugin.eqlFetchSource(), contains(true));
        String sequence = " \"sequence by user [process where true] [network where true]\" | KEEP note | SORT note";
        assertThat(rows(load + sequence), equalTo(List.of(List.of("note-1"), List.of("note-2"))));
    }

    public void testInlineStatsWithoutGroupsKeepsTheRowCount() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"any where true\" | INLINE STATS c = COUNT(*) | KEEP c");
        assertThat(rows, equalTo(Collections.nCopies(4, List.of(4L))));
        assertThat(CapturePlugin.eqlFetchFields(), everyItem(equalTo(List.<String>of())));
        assertNoSourceFetched();
    }

    public void testEveryColumnIsFetchedWhenNothingDropsOne() {
        rows("EQL " + INDEX + " \"process where true\"");
        assertThat(CapturePlugin.eqlFetchFields(), hasSize(1));
        assertThat(CapturePlugin.eqlFetchFields().get(0), containsInAnyOrder("@timestamp", "event.category", "user", "pid", "note"));
        assertNoSourceFetched();
    }

    public void testSequenceFetchesOnlyTheKeptFieldAndNoSource() {
        String query = "EQL " + INDEX + " \"sequence by user [process where true] [network where true]\" | KEEP _sequence, pid";
        List<List<Object>> rows = rows(query + " | SORT _sequence, pid");
        assertThat(rows, equalTo(List.of(List.of(0L, 1L), List.of(0L, 2L), List.of(1L, 3L), List.of(1L, 4L))));
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.of("pid")));
        assertNoSourceFetched();
    }

    public void testSampleFetchesNoSource() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"sample by user [process where true] [network where true]\" | KEEP user");
        assertThat(rows, hasSize(4));
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.of("user")));
        assertNoSourceFetched();
    }

    public void testMetadataSourceIsFetched() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"process where pid == 1\" METADATA _source | KEEP _source");
        assertThat(rows, hasSize(1));
        assertThat(((Map<?, ?>) rows.get(0).get(0)).get("note"), equalTo("note-1"));
        assertThat(CapturePlugin.eqlFetchSource(), contains(true));
        assertThat(CapturePlugin.searchFetchSource(), hasItem(true));
    }

    public void testSequenceMetadataSourceIsFetched() {
        String query = "EQL " + INDEX + " \"sequence by user [process where true] [network where true]\" METADATA _source | KEEP _source";
        List<List<Object>> rows = rows(query);
        assertThat(rows, hasSize(4));
        rows.forEach(row -> assertThat(((Map<?, ?>) row.get(0)).get("note"), notNullValue()));
        assertThat(CapturePlugin.eqlFetchSource(), contains(true));
    }

    public void testMetadataSourceDroppedByKeepIsNotFetched() {
        rows("EQL " + INDEX + " \"process where true\" METADATA _source | KEEP pid");
        assertThat(CapturePlugin.eqlFetchFields(), contains(List.of("pid")));
        assertNoSourceFetched();
    }

    public void testEachForkBranchFetchesItsOwnFields() {
        rows("EQL " + INDEX + " \"process where true\" | FORK (KEEP pid) (STATS c = COUNT(*))");
        assertThat(CapturePlugin.eqlFetchFields(), containsInAnyOrder(List.of("pid"), List.<String>of()));
        assertNoSourceFetched();
    }

    public void testInlineStatsOverAPrunedRelation() {
        List<List<Object>> rows = rows("EQL " + INDEX + " \"any where true\" | INLINE STATS c = COUNT(*) BY user | KEEP pid, c | SORT pid");
        assertThat(rows, equalTo(List.of(List.of(1L, 2L), List.of(2L, 2L), List.of(3L, 2L), List.of(4L, 2L))));
        assertNoSourceFetched();
    }

    private List<List<Object>> rows(String query) {
        CapturePlugin.clear();
        try (EsqlQueryResponse response = run(query)) {
            return getValuesList(response);
        }
    }

    private static void assertNoSourceFetched() {
        assertThat("no EQL request ran", CapturePlugin.eqlFetchSource(), not(empty()));
        assertThat("the EQL request asked for _source", CapturePlugin.eqlFetchSource(), everyItem(equalTo(false)));
        assertThat("no search ran for the EQL request", CapturePlugin.searchFetchSource(), not(empty()));
        assertThat("a search loaded _source", CapturePlugin.searchFetchSource(), everyItem(equalTo(false)));
    }

    public static class CapturePlugin extends Plugin implements ActionPlugin {
        private static final List<List<String>> EQL_FETCH_FIELDS = new CopyOnWriteArrayList<>();
        private static final List<Boolean> EQL_FETCH_SOURCE = new CopyOnWriteArrayList<>();
        private static final List<Boolean> SEARCH_FETCH_SOURCE = new CopyOnWriteArrayList<>();

        static void clear() {
            EQL_FETCH_FIELDS.clear();
            EQL_FETCH_SOURCE.clear();
            SEARCH_FETCH_SOURCE.clear();
        }

        static List<List<String>> eqlFetchFields() {
            return List.copyOf(EQL_FETCH_FIELDS);
        }

        static List<Boolean> eqlFetchSource() {
            return List.copyOf(EQL_FETCH_SOURCE);
        }

        static List<Boolean> searchFetchSource() {
            return List.copyOf(SEARCH_FETCH_SOURCE);
        }

        @Override
        public Collection<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                    Task task,
                    String action,
                    Request request,
                    ActionListener<Response> listener,
                    ActionFilterChain<Request, Response> chain
                ) {
                    if (EqlSearchAction.NAME.equals(action) && request instanceof EqlSearchRequest eql) {
                        List<FieldAndFormat> fields = eql.fetchFields();
                        EQL_FETCH_FIELDS.add(fields == null ? List.of() : fields.stream().map(f -> f.field).toList());
                        EQL_FETCH_SOURCE.add(eql.fetchSource());
                    } else if (TransportSearchAction.TYPE.name().equals(action)
                        && request instanceof SearchRequest search
                        && search.source() != null
                        && (search.pointInTimeBuilder() != null || Arrays.asList(search.indices()).contains(INDEX))) {
                            FetchSourceContext source = search.source().fetchSource();
                            SEARCH_FETCH_SOURCE.add(source == null || source.fetchSource());
                        }
                    chain.proceed(task, action, request, listener);
                }
            });
        }
    }
}
