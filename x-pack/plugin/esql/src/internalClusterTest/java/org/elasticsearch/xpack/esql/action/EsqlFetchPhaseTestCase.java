/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.read.FetchDocsSourceOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorStatus;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.fetch.FetchOperator;
import org.elasticsearch.xpack.esql.fetch.FetchService;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Queries that the fetch phase plans, and queries it leaves alone, each run with the fetch phase on and off. Both runs
 * must return the same columns and rows. The profile of the run with the fetch phase then shows where each column was
 * loaded: by the drivers before the cut, or by the {@code fetch} drivers on the nodes that hold the documents of the rows
 * that survived it.
 */
public abstract class EsqlFetchPhaseTestCase extends AbstractEsqlIntegTestCase {
    private String indexName;
    /**
     * Without node-level reduction the data drivers send their documents straight to the coordinator, instead of the
     * node reduce driver. Both runs of a test use the same choice.
     */
    private final boolean nodeLevelReduction = randomBoolean();

    /**
     * The result and the profile of one run. Each column is its name and its type, like {@code payload:keyword}.
     */
    protected record Run(List<String> columns, List<List<Object>> rows, List<DriverProfile> drivers) {}

    @Before
    public void setupIndex() {
        indexName = "fetch_phase_" + getTestName().toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "_");
        assertAcked(
            indicesAdmin().prepareCreate(indexName)
                .setSettings(indexSettings(4, 0))
                .setMapping(
                    "unique_sort",
                    "type=long",
                    "sorted",
                    "type=long",
                    "tie_breaker",
                    "type=long",
                    "payload",
                    "type=keyword",
                    "source_payload",
                    "type=keyword,doc_values=false",
                    "category",
                    "type=keyword",
                    "metric",
                    "type=long"
                )
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 64; i++) {
            bulk.add(
                prepareIndex(indexName).setId(Integer.toString(i))
                    .setSource(
                        Map.of(
                            "unique_sort",
                            i,
                            "sorted",
                            i / 4,
                            "tie_breaker",
                            i % 4,
                            "payload",
                            "payload-" + i,
                            "source_payload",
                            "source-payload-" + i,
                            "category",
                            "cat-" + (i % 5),
                            "metric",
                            i * 10L
                        )
                    )
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
    }

    public void testFetchesTheColumnsOfTheWinners() {
        Run run = runBoth("FROM " + indexName + " | SORT unique_sort + 1 DESC | LIMIT 5 | KEEP unique_sort, payload, category");
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(63L, "payload-63", "cat-3"),
                    List.of(62L, "payload-62", "cat-2"),
                    List.of(61L, "payload-61", "cat-1"),
                    List.of(60L, "payload-60", "cat-0"),
                    List.of(59L, "payload-59", "cat-4")
                )
            )
        );
        assertFetched(run, 5);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
        assertFetchedOnly(run, "payload");
        assertFetchedOnly(run, "category");
    }

    /**
     * A plain {@code LIMIT}, written or the default one, loads its columns eagerly even when the query asks for the fetch
     * phase: the coordinator drops few of the rows the data nodes load. Without a sort the rows change from run to run, so
     * the test checks that each row holds the values of its own document.
     */
    public void testAPlainLimitKeepsThePlanEager() {
        Map<String, Integer> rowsOfQuery = Map.of(
            "FROM " + indexName + " | LIMIT 10 | KEEP unique_sort, payload, category",
            10,
            // the default LIMIT is above the 64 documents of the index
            "FROM " + indexName + " | KEEP unique_sort, payload, category",
            64
        );
        rowsOfQuery.forEach((query, rows) -> {
            Run run = runQuery(query, true);
            assertThat(run.rows(), hasSize(rows));
            for (List<Object> row : run.rows()) {
                long uniqueSort = (Long) row.getFirst();
                assertThat(row, equalTo(List.of(uniqueSort, "payload-" + uniqueSort, "cat-" + (uniqueSort % 5))));
            }
            assertNotFetched(run);
        });
    }

    /**
     * A name under a {@code flattened} field is a field, the key of that name. The node that loads the fetched columns reads
     * it the way the query phase does, so the key keeps its values.
     */
    public void testFetchesTheKeyOfAFlattenedField() {
        assumeTrue("a name under a flattened field is a field", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        String index = indexName + "_flattened";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(4, 0))
                .setMapping("unique_sort", "type=long", "attributes", "type=flattened")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 64; i++) {
            bulk.add(prepareIndex(index).setSource("unique_sort", i, "attributes", Map.of("host", Map.of("name", "host-" + i))));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth("FROM " + index + " | SORT unique_sort DESC | LIMIT 3 | KEEP unique_sort, attributes.host.name");

        assertThat(run.rows(), equalTo(List.of(List.of(63L, "host-63"), List.of(62L, "host-62"), List.of(61L, "host-61"))));
        assertFetched(run, 3);
    }

    /**
     * {@code MV_EXPAND} before the cut repeats the {@code _doc} of a row for each of its values. The fetch loads each
     * document once, for every row it repeats.
     */
    public void testFetchesTheDocumentsAnMvExpandRepeats() {
        String index = indexName + "_mv_expand";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(1, 0))
                .setMapping("unique_sort", "type=long", "tags", "type=keyword", "payload", "type=keyword")
        );
        client().prepareBulk()
            .add(prepareIndex(index).setId("0").setSource("unique_sort", 0, "tags", List.of("a", "b", "c"), "payload", "payload-0"))
            .add(prepareIndex(index).setId("1").setSource("unique_sort", 1, "tags", List.of("d"), "payload", "payload-1"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();

        Run run = runBoth(
            "FROM " + index + " | MV_EXPAND tags | SORT unique_sort + 0 ASC, tags ASC | LIMIT 4 | KEEP tags, unique_sort, payload"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of("a", 0L, "payload-0"),
                    List.of("b", 0L, "payload-0"),
                    List.of("c", 0L, "payload-0"),
                    List.of("d", 1L, "payload-1")
                )
            )
        );
        assertFetched(run, 2);
        assertLoadedOnlyBeforeTheCut(run, "tags");
        assertFetchedOnly(run, "payload");
    }

    /**
     * The fetch runs above the cut closest to the relation and loads its 20 rows, the key of the second sort with them.
     * The second cut runs over the fetched rows.
     */
    public void testFetchesTheRowsOfTheFirstOfChainedCuts() {
        Run run = runBoth(
            "FROM " + indexName + " | SORT unique_sort DESC | LIMIT 20 | SORT metric ASC | LIMIT 5 | KEEP unique_sort, payload"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(44L, "payload-44"),
                    List.of(45L, "payload-45"),
                    List.of(46L, "payload-46"),
                    List.of(47L, "payload-47"),
                    List.of(48L, "payload-48")
                )
            )
        );
        assertFetched(run, 20);
        assertFetchedOnly(run, "metric");
        assertFetchedOnly(run, "payload");
    }

    /**
     * {@code SORT ... | LIMIT n BY} breaks the pipeline below the {@code LIMIT} of the query, which is the cut, so the plan
     * loads its columns eagerly and returns the same rows.
     */
    public void testATopNByKeepsThePlanEager() {
        Run run = runBoth(
            "FROM "
                + indexName
                + " | SORT unique_sort DESC | LIMIT 2 BY category | SORT unique_sort DESC | KEEP unique_sort, category, payload"
        );
        List<List<Object>> expected = new ArrayList<>();
        for (int i = 63; i >= 54; i--) {
            expected.add(List.of((long) i, "cat-" + (i % 5), "payload-" + i));
        }
        assertThat(run.rows(), equalTo(expected));
        assertNotFetched(run);
    }

    /**
     * {@code LIMIT n BY} breaks the pipeline below the {@code LIMIT} of the query, so the plan loads its columns eagerly.
     * Every row of a group has the same payload, so the rows are the same whichever two of each group the cut keeps.
     */
    public void testALimitByKeepsThePlanEager() {
        String index = indexName + "_limit_by";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(2, 0))
                .setMapping("group", "type=keyword", "payload", "type=keyword")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int group = 0; group < 3; group++) {
            for (int copy = 0; copy < 3; copy++) {
                bulk.add(prepareIndex(index).setSource("group", "g-" + group, "payload", "payload-" + group));
            }
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth("FROM " + index + " | LIMIT 2 BY group | SORT group | KEEP group, payload");
        List<List<Object>> expected = new ArrayList<>();
        for (int group = 0; group < 3; group++) {
            expected.add(List.of("g-" + group, "payload-" + group));
            expected.add(List.of("g-" + group, "payload-" + group));
        }
        assertThat(run.rows(), equalTo(expected));
        assertNotFetched(run);
    }

    public void testWithoutKeepKeepsTheOutputOrder() {
        String index = indexName + "_without_keep";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(4, 0))
                .setMapping("unique_sort", "type=long", "payload", "type=keyword")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 8; i++) {
            bulk.add(prepareIndex(index).setId(Integer.toString(i)).setSource("unique_sort", i, "payload", "payload-" + i));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth("FROM " + index + " | SORT unique_sort + 1 DESC | LIMIT 3");
        assertThat(run.columns(), equalTo(List.of("payload:keyword", "unique_sort:long")));
        assertThat(run.rows(), equalTo(List.of(List.of("payload-7", 7L), List.of("payload-6", 6L), List.of("payload-5", 5L))));
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
        assertFetchedOnly(run, "payload");
    }

    public void testSeveralSortKeys() {
        Run run = runBoth(
            "FROM " + indexName + " | SORT sorted + 0 DESC, tie_breaker + 0 ASC | LIMIT 7 | KEEP sorted, tie_breaker, payload, metric"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(15L, 0L, "payload-60", 600L),
                    List.of(15L, 1L, "payload-61", 610L),
                    List.of(15L, 2L, "payload-62", 620L),
                    List.of(15L, 3L, "payload-63", 630L),
                    List.of(14L, 0L, "payload-56", 560L),
                    List.of(14L, 1L, "payload-57", 570L),
                    List.of(14L, 2L, "payload-58", 580L)
                )
            )
        );
        assertFetched(run, 7);
        assertLoadedOnlyBeforeTheCut(run, "sorted");
        assertLoadedOnlyBeforeTheCut(run, "tie_breaker");
        assertFetchedOnly(run, "payload");
        assertFetchedOnly(run, "metric");
    }

    /**
     * Hundreds of documents cross the exchange and the coordinator's {@code TopN} unchanged.
     */
    public void testManyDocumentsSurviveTheCut() {
        String index = indexName + "_many";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(1, 0))
                .setMapping("content", "type=text", "unique_sort", "type=long", "payload", "type=keyword")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 320; i++) {
            bulk.add(
                prepareIndex(index).setId(Integer.toString(i))
                    .setSource("content", "industrial revolution", "unique_sort", i, "payload", "payload-" + i)
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth(
            "FROM "
                + index
                + " METADATA _score"
                + " | WHERE MATCH(content, \"industrial revolution\")"
                + " | SORT _score DESC, unique_sort + 0 DESC"
                + " | LIMIT 300"
                + " | KEEP payload"
        );
        assertThat(run.rows(), hasSize(300));
        assertFetched(run, 300);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
        assertFetchedOnly(run, "payload");
    }

    /**
     * The cluster setting is on by default in a build with the fetch phase, so a query without the pragma fetches where
     * it is likely faster: a {@code TopN} over more than one shard that defers {@code _source}. A query that defers no
     * {@code _source} stays eager. Turning the setting off keeps the first query eager too.
     */
    public void testTheClusterSettingPlansTheFetchPhaseByDefault() {
        String withSource = "FROM " + indexName + " METADATA _source | SORT unique_sort + 1 DESC | LIMIT 5 | KEEP unique_sort, _source";
        String withoutSource = "FROM " + indexName + " | SORT unique_sort + 1 DESC | LIMIT 5 | KEEP unique_sort, payload, category";
        assertFetched(runQuery(withSource, null), 5);
        assertNotFetched(runQuery(withoutSource, null));
        updateClusterSettings(Settings.builder().put(EsqlFlags.ESQL_FETCH_PHASE.getKey(), false));
        try {
            assertNotFetched(runQuery(withSource, null));
        } finally {
            updateClusterSettings(Settings.builder().putNull(EsqlFlags.ESQL_FETCH_PHASE.getKey()));
        }
        assertFetched(runQuery(withSource, null), 5);
    }

    /**
     * Two cuts on computed keys. The fetch runs above the first cut and loads its 20 rows, the input of the second key
     * with them. The second key is computed on the coordinator over the fetched rows.
     */
    public void testFetchesTheRowsOfTwoCutsOnComputedKeys() {
        Run run = runBoth(
            "FROM "
                + indexName
                + " | SORT unique_sort + 1 DESC"
                + " | LIMIT 20"
                + " | SORT tie_breaker + 1 ASC, unique_sort + 1 DESC"
                + " | LIMIT 5"
                + " | KEEP unique_sort, tie_breaker, payload"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(60L, 0L, "payload-60"),
                    List.of(56L, 0L, "payload-56"),
                    List.of(52L, 0L, "payload-52"),
                    List.of(48L, 0L, "payload-48"),
                    List.of(44L, 0L, "payload-44")
                )
            )
        );
        assertFetched(run, 20);
        assertFetchedOnly(run, "tie_breaker");
        assertFetchedOnly(run, "payload");
    }

    /**
     * The data nodes read {@code unique_sort} to compute the sort key, so it crosses the exchange as a value. The fetch
     * doesn't read it a second time, and with nothing else to fetch the query stays eager.
     */
    public void testAColumnOfAComputedSortKeyIsReadOnce() {
        Run run = runBoth("FROM " + indexName + " | SORT unique_sort + 1 DESC | LIMIT 5 | KEEP unique_sort");
        assertThat(run.rows(), equalTo(List.of(List.of(63L), List.of(62L), List.of(61L), List.of(60L), List.of(59L))));
        assertNotFetched(run);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
    }

    public void testNothingToFetchWhenTheCutNeedsEveryColumn() {
        Run run = runBoth("FROM " + indexName + " | SORT unique_sort DESC | LIMIT 5 | KEEP unique_sort");
        assertThat(run.rows(), equalTo(List.of(List.of(63L), List.of(62L), List.of(61L), List.of(60L), List.of(59L))));
        assertNotFetched(run);
    }

    /**
     * A field without doc values loads from {@code _source}, on the fetch side too.
     */
    public void testFetchesAFieldWithoutDocValues() {
        Run run = runBoth("FROM " + indexName + " | SORT unique_sort + 1 DESC | LIMIT 3 | KEEP unique_sort, source_payload");
        assertThat(
            run.rows(),
            equalTo(List.of(List.of(63L, "source-payload-63"), List.of(62L, "source-payload-62"), List.of(61L, "source-payload-61")))
        );
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
        assertFetchedOnly(run, "source_payload");
    }

    /**
     * A column without a value in any fetched document comes back from its node as a block of nulls. The coordinator
     * releases that block with the rest of the response, so its breaker returns to zero.
     */
    public void testFetchesAColumnWithoutValuesForTheWinners() {
        String index = indexName + "_sparse";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(4, 0))
                .setMapping("unique_sort", "type=long", "payload", "type=keyword", "sparse", "type=keyword")
        );
        BulkRequestBuilder losers = client().prepareBulk();
        for (int i = 0; i < 32; i++) {
            losers.add(prepareIndex(index).setSource("unique_sort", i, "payload", "payload-" + i, "sparse", "sparse-" + i));
        }
        losers.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        // the winners get segments of their own, where sparse has no values, so every page of theirs loads it as a block of nulls
        BulkRequestBuilder winners = client().prepareBulk();
        for (int i = 32; i < 64; i++) {
            winners.add(prepareIndex(index).setSource("unique_sort", i, "payload", "payload-" + i));
        }
        winners.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        // the 32 winners span every shard, so on several nodes some come from a node other than the coordinator
        Run run = runBoth("FROM " + index + " | SORT unique_sort DESC | LIMIT 32 | KEEP unique_sort, payload, sparse");
        List<List<Object>> expected = new ArrayList<>();
        for (long i = 63; i >= 32; i--) {
            expected.add(Arrays.asList(i, "payload-" + i, null));
        }
        assertThat(run.rows(), equalTo(expected));
        assertFetched(run, 32);
        assertFetchedOnly(run, "payload");
        ensureBlocksReleased();
    }

    public void testAnExpressionAfterTheCutReadsAFetchedColumn() {
        Run run = runBoth(
            "FROM "
                + indexName
                + " | SORT unique_sort + 1 DESC"
                + " | LIMIT 3"
                + " | EVAL derived = CONCAT(payload, \"-derived\")"
                + " | KEEP unique_sort, derived"
        );
        assertThat(
            run.rows(),
            equalTo(List.of(List.of(63L, "payload-63-derived"), List.of(62L, "payload-62-derived"), List.of(61L, "payload-61-derived")))
        );
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
        assertFetchedOnly(run, "payload");
    }

    /** A filter after the cut on a fetched column needs the fetched values, so the fetch loads every row of the cut. */
    public void testAFilterOnAFetchedColumnAfterTheCutFetchesTheWholeCut() {
        Run run = runBoth(
            "FROM " + indexName + " | SORT unique_sort DESC | LIMIT 3 | WHERE payload != \"payload-62\" | KEEP unique_sort, payload"
        );
        assertThat(run.rows(), equalTo(List.of(List.of(63L, "payload-63"), List.of(61L, "payload-61"))));
        assertFetched(run, 3);
        assertFetchedOnly(run, "payload");
    }

    /**
     * An expression before the cut runs on every candidate row, so its input loads before the cut and its value crosses
     * the exchange. The input crosses too when the query returns it, instead of being read a second time. The other
     * columns are still fetched.
     */
    public void testAnExpressionBeforeTheCutStaysEager() {
        Run run = runBoth(
            "FROM "
                + indexName
                + " | EVAL derived = CONCAT(payload, \"-derived\")"
                + " | SORT unique_sort DESC"
                + " | LIMIT 3"
                + " | KEEP unique_sort, payload, derived, category"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(63L, "payload-63", "payload-63-derived", "cat-3"),
                    List.of(62L, "payload-62", "payload-62-derived", "cat-2"),
                    List.of(61L, "payload-61", "payload-61-derived", "cat-1")
                )
            )
        );
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "payload");
        assertFetchedOnly(run, "category");
    }

    public void testMetadataSortKeys() {
        Run run = runBoth("FROM " + indexName + " METADATA _id, _index | SORT _index DESC, _id DESC | LIMIT 3 | KEEP _index, _id, payload");
        assertThat(
            run.rows(),
            equalTo(
                List.of(List.of(indexName, "9", "payload-9"), List.of(indexName, "8", "payload-8"), List.of(indexName, "7", "payload-7"))
            )
        );
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "_id");
        assertFetchedOnly(run, "payload");
    }

    public void testFetchesTheId() {
        Run run = runBoth("FROM " + indexName + " METADATA _id | SORT unique_sort + 1 DESC | LIMIT 3 | KEEP _id, payload");
        assertThat(run.rows(), equalTo(List.of(List.of("63", "payload-63"), List.of("62", "payload-62"), List.of("61", "payload-61"))));
        assertFetched(run, 3);
        assertFetchedOnly(run, "_id");
        assertFetchedOnly(run, "payload");
    }

    public void testFetchesTheSource() {
        Run run = runBoth("FROM " + indexName + " METADATA _source | SORT unique_sort DESC | LIMIT 3 | KEEP _source");
        assertThat(run.rows(), hasSize(3));
        for (int row = 0; row < run.rows().size(); row++) {
            Map<?, ?> source = (Map<?, ?>) run.rows().get(row).getFirst();
            assertThat(((Number) source.get("unique_sort")).longValue(), equalTo(63L - row));
            assertThat(source.get("payload"), equalTo("payload-" + (63 - row)));
        }
        assertFetched(run, 3);
        assertFetchedOnly(run, "_source");
    }

    /**
     * A document that two branches of a {@code FORK} found stays two rows. Every branch reads the readers of the query's
     * snapshot, so both rows name the same document, and the fetch loads it once for the two of them.
     */
    public void testForkFetchesTheColumnsOfTheRowsOfEveryBranch() {
        assumeQuerySnapshot();
        Run run = runBoth(
            "FROM "
                + indexName
                + " | FORK (WHERE unique_sort % 2 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " | SORT unique_sort DESC, _fork"
                + " | LIMIT 4"
                + " | KEEP unique_sort, payload, _fork"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(63L, "payload-63", "fork2"),
                    List.of(62L, "payload-62", "fork1"),
                    List.of(60L, "payload-60", "fork1"),
                    List.of(60L, "payload-60", "fork2")
                )
            )
        );
        // the rows of 60 share one document
        assertFetched(run, 3);
        assertFetchedOnly(run, "payload");
    }

    /** {@code _source} is the column the fetch saves the most on, and a {@code FORK} loads it for the final cut only. */
    public void testForkFetchesTheSourceOfTheRowsOfEveryBranch() {
        assumeQuerySnapshot();
        Run run = runBoth(
            "FROM "
                + indexName
                + " METADATA _source"
                + " | FORK (WHERE unique_sort % 2 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " | SORT unique_sort DESC, _fork"
                + " | LIMIT 4"
                + " | KEEP unique_sort, _source, _fork"
        );
        List<Long> expected = List.of(63L, 62L, 60L, 60L);
        assertThat(run.rows(), hasSize(expected.size()));
        for (int row = 0; row < expected.size(); row++) {
            assertThat(run.rows().get(row).getFirst(), equalTo(expected.get(row)));
            Map<?, ?> source = (Map<?, ?>) run.rows().get(row).get(1);
            assertThat(source.get("payload"), equalTo("payload-" + expected.get(row)));
        }
        // the rows of 60 share one document
        assertFetched(run, 3);
        assertFetchedOnly(run, "_source");
    }

    /**
     * With one branch at a time, the first branch ends long before the cut after the merge. The snapshot keeps the readers
     * it read open until the fetch loaded the rows it found.
     */
    public void testTheBranchesOfAForkRunOneAfterTheOther() {
        assumeQuerySnapshot();
        Settings oneBranchAtATime = Settings.builder().put(QueryPragmas.BRANCH_PARALLEL_DEGREE.getKey(), 1).build();
        Run run = runBoth(
            "FROM "
                + indexName
                + " | FORK (WHERE unique_sort % 2 == 0 | SORT unique_sort DESC | LIMIT 2)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 2)"
                + " (WHERE unique_sort % 5 == 0 | SORT unique_sort DESC | LIMIT 2)"
                + " | SORT unique_sort DESC, _fork"
                + " | LIMIT 5"
                + " | KEEP unique_sort, payload, _fork",
            oneBranchAtATime
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(63L, "payload-63", "fork2"),
                    List.of(62L, "payload-62", "fork1"),
                    List.of(60L, "payload-60", "fork1"),
                    List.of(60L, "payload-60", "fork2"),
                    List.of(60L, "payload-60", "fork3")
                )
            )
        );
        // the rows of 60 share one document
        assertFetched(run, 3);
        assertFetchedOnly(run, "payload");
    }

    /**
     * {@code FUSE} merges the rows that two branches found for one document. The fetch loads the columns of the final
     * winners once each, from the readers of the query's snapshot. {@code 60} is in both branches, so its score is the
     * highest.
     */
    public void testFuseFetchesTheColumnsOfTheFinalWinners() {
        assumeQuerySnapshot();
        Run run = runBoth(
            "FROM "
                + indexName
                + " METADATA _id, _index, _score"
                + " | FORK (WHERE unique_sort % 2 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " | FUSE"
                + " | SORT _score DESC, unique_sort DESC"
                + " | LIMIT 4"
                + " | KEEP unique_sort, payload"
        );
        assertThat(
            run.rows(),
            equalTo(List.of(List.of(60L, "payload-60"), List.of(63L, "payload-63"), List.of(62L, "payload-62"), List.of(58L, "payload-58")))
        );
        assertFetched(run, 4);
        assertFetchedOnly(run, "payload");
    }

    /**
     * {@code FUSE} keeps every value of the first row of a document, and {@code null} for a document without values.
     * The fetch loads the same values. {@code 6} is in both branches, so its score is the highest.
     */
    public void testFuseFetchesMultiValuedAndMissingColumns() {
        assumeQuerySnapshot();
        String index = indexName + "_fuse_values";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(2, 0))
                .setMapping("unique_sort", "type=long", "tags", "type=keyword", "sparse", "type=keyword", "empty", "type=keyword")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 10; i++) {
            Object tags = i % 2 == 0 ? List.of("a" + i, "b" + i) : "a" + i;
            if (i % 3 == 0) {
                bulk.add(prepareIndex(index).setSource("unique_sort", i, "tags", tags, "sparse", "sparse-" + i));
            } else {
                bulk.add(prepareIndex(index).setSource("unique_sort", i, "tags", tags));
            }
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth(
            "FROM "
                + index
                + " METADATA _id, _index, _score"
                + " | FORK (WHERE unique_sort % 2 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " | FUSE"
                + " | SORT _score DESC, unique_sort DESC"
                + " | LIMIT 4"
                + " | KEEP unique_sort, tags, sparse, empty"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    Arrays.asList(6L, List.of("a6", "b6"), "sparse-6", null),
                    Arrays.asList(9L, "a9", "sparse-9", null),
                    Arrays.asList(8L, List.of("a8", "b8"), null, null),
                    Arrays.asList(4L, List.of("a4", "b4"), null, null)
                )
            )
        );
        assertFetched(run, 4);
        assertFetchedOnly(run, "tags");
        assertFetchedOnly(run, "sparse");
    }

    /**
     * {@code FUSE} returns a {@code text} column as {@code keyword}, with the fetch as without it. {@code FUSE LINEAR}
     * collects the rows of every branch before it scores them, and the {@code _doc} of each row waits with it.
     */
    public void testFuseFetchesATextColumn() {
        assumeQuerySnapshot();
        String index = createTextIndex();
        Run run = runBoth(
            "FROM "
                + index
                + " METADATA _id, _index, _score"
                + " | FORK (WHERE MATCH(content, \"jumps\") | SORT unique_sort DESC | LIMIT 3)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " | FUSE LINEAR"
                + " | SORT _score DESC, unique_sort DESC"
                + " | LIMIT 4"
                + " | KEEP unique_sort, content"
        );
        assertThat(run.columns(), equalTo(List.of("unique_sort:long", "content:keyword")));
        assertThat(run.rows(), hasSize(4));
        for (List<Object> row : run.rows()) {
            String verb = (Long) row.getFirst() % 2 == 0 ? "jumps" : "sleeps";
            assertThat(row.get(1), equalTo("The quick brown fox number " + row.getFirst() + " " + verb));
        }
        assertFetched(run, 4);
        assertFetchedOnly(run, "content");
    }

    /**
     * A {@code FIRST} under another name than its field. The fetch loads {@code payload} for the column {@code name}, and an
     * {@code EVAL} after the cut adds a column named {@code payload}, which must not hide it.
     */
    public void testAStatsByDocumentFetchesAFirstUnderAnotherName() {
        assumeQuerySnapshot();
        Run run = runBoth(
            "FROM "
                + indexName
                + " METADATA _id, _index"
                + " | FORK (WHERE unique_sort % 2 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " (WHERE unique_sort % 3 == 0 | SORT unique_sort DESC | LIMIT 3)"
                + " | STATS name = FIRST(payload, null), unique_sort = MAX(unique_sort) BY _id, _index"
                + " | SORT unique_sort DESC"
                + " | LIMIT 4"
                + " | EVAL payload = TO_UPPER(name)"
                + " | KEEP unique_sort, name, payload"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(63L, "payload-63", "PAYLOAD-63"),
                    List.of(62L, "payload-62", "PAYLOAD-62"),
                    List.of(60L, "payload-60", "PAYLOAD-60"),
                    List.of(58L, "payload-58", "PAYLOAD-58")
                )
            )
        );
        assertFetched(run, 4);
        assertFetchedOnly(run, "payload");
    }

    public void testFetchesTheSyntheticSource() {
        String index = indexName + "_synthetic";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(4, 0).put("index.mapping.source.mode", "synthetic"))
                .setMapping("unique_sort", "type=long", "payload", "type=keyword")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 8; i++) {
            bulk.add(prepareIndex(index).setId(Integer.toString(i)).setSource("unique_sort", i, "payload", "payload-" + i));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth("FROM " + index + " METADATA _source | SORT unique_sort DESC | LIMIT 3 | KEEP _source");
        assertThat(run.rows(), hasSize(3));
        for (int row = 0; row < run.rows().size(); row++) {
            Map<?, ?> source = (Map<?, ?>) run.rows().get(row).getFirst();
            assertThat(((Number) source.get("unique_sort")).longValue(), equalTo(7L - row));
            assertThat(source.get("payload"), equalTo("payload-" + (7 - row)));
        }
        assertFetched(run, 3);
        assertFetchedOnly(run, "_source");
    }

    /**
     * A logsdb index sorts by host and time and rebuilds {@code _source} from the fields. Its {@code message} is the shape
     * the loader finds hardest: a short message loads from the doc values of its keyword subfield, a long one, above
     * {@code ignore_above}, from the ignored source.
     */
    public void testALogsdbIndex() {
        String index = indexName + "_logsdb";
        assertAcked(indicesAdmin().prepareCreate(index).setSettings(indexSettings(2, 0).put("index.mode", "logsdb")).setMapping("""
            {
              "properties": {
                "@timestamp": { "type": "date" },
                "host.name": { "type": "keyword" },
                "message": { "type": "text", "fields": { "raw": { "type": "keyword", "ignore_above": 16 } } },
                "payload": { "type": "keyword" }
              }
            }
            """));
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 12; i++) {
            String message = i % 3 == 0 ? "a long message that passes ignore_above " + i : "short " + i;
            bulk.add(
                prepareIndex(index).setSource(
                    "@timestamp",
                    "2026-01-01T00:00:" + (10 + i) + "Z",
                    "host.name",
                    "host-" + (i % 3),
                    "message",
                    message,
                    "payload",
                    "payload-" + i
                )
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth(
            "FROM "
                + index
                + " METADATA _id, _source | SORT @timestamp DESC | LIMIT 6 | KEEP @timestamp, host.name, message, payload, _id, _source"
        );
        assertThat(run.rows(), hasSize(6));
        assertThat(
            run.rows().stream().map(row -> row.get(2)).toList(),
            equalTo(
                List.of(
                    "short 11",
                    "short 10",
                    "a long message that passes ignore_above 9",
                    "short 8",
                    "short 7",
                    "a long message that passes ignore_above 6"
                )
            )
        );
        for (List<Object> row : run.rows()) {
            Map<?, ?> source = (Map<?, ?>) row.get(5);
            assertThat(source.get("message"), equalTo(row.get(2)));
        }
        assertFetched(run, 6);
        assertLoadedOnlyBeforeTheCut(run, "@timestamp");
        assertFetchedOnly(run, "message");
        assertFetchedOnly(run, "_source");
    }

    public void testNothingToFetchAfterAnAggregation() {
        Run run = runBoth("FROM " + indexName + " | STATS total = SUM(metric) BY category | SORT total DESC | LIMIT 2");
        assertThat(run.rows(), hasSize(2));
        assertNotFetched(run);
    }

    public void testATimeSeriesIndex() {
        String index = indexName + "_ts";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(Settings.builder().put("mode", "time_series").putList("routing_path", List.of("host")))
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "metric",
                    "type=long,time_series_metric=gauge",
                    "payload",
                    "type=keyword"
                )
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 8; i++) {
            bulk.add(
                prepareIndex(index).setSource(
                    "@timestamp",
                    "2026-01-01T00:00:0" + i + "Z",
                    "host",
                    "host-a",
                    "metric",
                    i,
                    "payload",
                    "ts-payload-" + i
                )
            );
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth("FROM " + index + " | SORT @timestamp DESC | LIMIT 3 | KEEP @timestamp, payload");
        assertThat(run.rows().stream().map(row -> row.get(1)).toList(), equalTo(List.of("ts-payload-7", "ts-payload-6", "ts-payload-5")));
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "@timestamp");
        assertFetchedOnly(run, "payload");
    }

    /**
     * A union typed field stays eager: each index would convert its own type on the fetch side as on the data drivers,
     * but the planner keeps union types eager until that conversion is covered. With nothing else to defer, the plan loads
     * every column before the cut and returns the same rows.
     */
    public void testAUnionTypedFieldStaysEager() {
        String dates = indexName + "_date";
        String nanos = indexName + "_date_nanos";
        assertAcked(
            indicesAdmin().prepareCreate(dates)
                .setSettings(indexSettings(1, 0))
                .setMapping("unique_sort", "type=long", "union_value", "type=date")
        );
        assertAcked(
            indicesAdmin().prepareCreate(nanos)
                .setSettings(indexSettings(1, 0))
                .setMapping("unique_sort", "type=long", "union_value", "type=date_nanos")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 4; i++) {
            bulk.add(prepareIndex(dates).setSource("unique_sort", i, "union_value", "2026-01-01T00:00:0" + i + ".000Z"));
            bulk.add(prepareIndex(nanos).setSource("unique_sort", i + 4, "union_value", "2026-01-01T00:00:0" + (i + 4) + ".123456789Z"));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth("FROM " + dates + "," + nanos + " | SORT unique_sort ASC | LIMIT 6 | KEEP unique_sort, union_value");
        assertThat(run.rows().stream().map(List::getFirst).toList(), equalTo(List.of(0L, 1L, 2L, 3L, 4L, 5L)));
        assertNotFetched(run);
    }

    /**
     * {@code HIGHLIGHT} after the cut highlights the text the fetch loaded for the winners. The text is not loaded before
     * the cut.
     */
    public void testHighlightsTheFetchedText() {
        String index = createTextIndex();
        Run run = runBoth(
            "FROM "
                + index
                + " | SORT unique_sort DESC | LIMIT 3 | HIGHLIGHT \"fox jumps\" ON content | KEEP unique_sort, highlight_content"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(63L, "The quick brown <em>fox</em> number 63 sleeps"),
                    List.of(62L, "The quick brown <em>fox</em> number 62 <em>jumps</em>"),
                    List.of(61L, "The quick brown <em>fox</em> number 61 sleeps")
                )
            )
        );
        assertFetched(run, 3);
        assertLoadedOnlyBeforeTheCut(run, "unique_sort");
        assertFetchedOnly(run, "content");
    }

    /**
     * {@code HIGHLIGHT} without a query highlights the fetched text with the full-text functions of the {@code WHERE}
     * before the cut.
     */
    public void testHighlightsTheFetchedTextWithTheQueryOfTheWhere() {
        String index = createTextIndex();
        Run run = runBoth(
            "FROM "
                + index
                + " | WHERE MATCH(content, \"jumps\") | SORT unique_sort DESC | LIMIT 3 | HIGHLIGHT ON content"
                + " | KEEP unique_sort, highlight_content"
        );
        assertThat(
            run.rows(),
            equalTo(
                List.of(
                    List.of(62L, "The quick brown fox number 62 <em>jumps</em>"),
                    List.of(60L, "The quick brown fox number 60 <em>jumps</em>"),
                    List.of(58L, "The quick brown fox number 58 <em>jumps</em>")
                )
            )
        );
        assertFetched(run, 3);
        assertFetchedOnly(run, "content");
    }

    /**
     * When the highlighted field has another analyzer in each index, {@code HIGHLIGHT} reads the index of each row as
     * well, and the fetch loads it with the text. Every row is highlighted with the analyzer of its own index.
     */
    public void testHighlightsWithTheAnalyzerOfEachIndex() {
        String standard = indexName + "_standard";
        String whitespace = indexName + "_whitespace";
        for (String index : List.of(standard, whitespace)) {
            assertAcked(
                indicesAdmin().prepareCreate(index)
                    .setSettings(indexSettings(1, 0))
                    .setMapping(
                        "unique_sort",
                        "type=long",
                        "content",
                        "type=text,analyzer=" + (index.equals(standard) ? "standard" : "whitespace")
                    )
            );
        }
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 4; i++) {
            bulk.add(prepareIndex(standard).setSource("unique_sort", i, "content", "The Fox jumps " + i));
            bulk.add(prepareIndex(whitespace).setSource("unique_sort", i + 4, "content", "The Fox jumps " + (i + 4)));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();

        Run run = runBoth(
            "FROM "
                + standard
                + ","
                + whitespace
                + " | SORT unique_sort ASC | LIMIT 8 | HIGHLIGHT \"fox\" ON content | KEEP unique_sort, highlight_content"
        );
        List<List<Object>> expected = new ArrayList<>();
        for (long i = 0; i < 8; i++) {
            // the whitespace analyzer keeps "Fox" as it is, so "fox" doesn't match it
            expected.add(Arrays.asList(i, i < 4 ? "The <em>Fox</em> jumps " + i : null));
        }
        assertThat(run.rows(), equalTo(expected));
        assertFetched(run, 8);
        assertFetchedOnly(run, "content");
        assertFetchedOnly(run, "_index");
    }

    /**
     * Creates an index of 64 documents, on 4 shards, with a {@code content} text field that names the fox of each document,
     * and says that every even one jumps and every odd one sleeps.
     */
    private String createTextIndex() {
        String index = indexName + "_text";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(indexSettings(4, 0))
                .setMapping("unique_sort", "type=long", "content", "type=text")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 64; i++) {
            String verb = i % 2 == 0 ? "jumps" : "sleeps";
            bulk.add(prepareIndex(index).setSource("unique_sort", i, "content", "The quick brown fox number " + i + " " + verb));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        return index;
    }

    /** The fetch of a {@code FORK} reads the query's snapshot, which exists only behind its feature flag. */
    protected static void assumeQuerySnapshot() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
    }

    /**
     * Runs {@code query} with the fetch phase off and on, checks that both return the same columns and rows, and returns
     * the run with the fetch phase.
     */
    protected Run runBoth(String query) {
        return runBoth(query, Settings.EMPTY);
    }

    /**
     * @param extraPragmas pragmas both runs add to the ones that keep the plans deterministic
     */
    protected Run runBoth(String query, Settings extraPragmas) {
        Run eager = runQuery(query, false, extraPragmas);
        assertNotFetched(eager);
        Run fetched = runQuery(query, true, extraPragmas);
        assertThat(fetched.columns(), equalTo(eager.columns()));
        assertThat(fetched.rows(), equalTo(eager.rows()));
        return fetched;
    }

    /**
     * @param fetchPhase the {@code fetch_phase} pragma, {@code null} to follow the cluster setting
     */
    protected Run runQuery(String query, @Nullable Boolean fetchPhase) {
        return runQuery(query, fetchPhase, Settings.EMPTY);
    }

    private Run runQuery(String query, @Nullable Boolean fetchPhase, Settings extraPragmas) {
        // one driver per shard keeps the shards and the node reduction of the plans deterministic
        Settings.Builder pragmas = Settings.builder()
            .put(extraPragmas)
            .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1)
            .put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard")
            .put(QueryPragmas.NODE_LEVEL_REDUCTION.getKey(), nodeLevelReduction);
        if (fetchPhase != null) {
            pragmas.put(QueryPragmas.FETCH_PHASE.getKey(), fetchPhase);
        }
        EsqlQueryRequest request = syncEsqlQueryRequest(query).acceptedPragmaRisks(true)
            .pragmas(new QueryPragmas(pragmas.build()))
            .profile(true);
        try (EsqlQueryResponse response = client().execute(EsqlQueryAction.INSTANCE, request).actionGet(1, TimeUnit.MINUTES)) {
            return new Run(
                response.columns().stream().map(column -> column.name() + ":" + column.outputType()).toList(),
                EsqlTestUtils.getValuesList(response),
                response.profile().drivers()
            );
        }
    }

    /**
     * The query loaded {@code rows} documents in {@code fetch} drivers, the drivers of the nodes that hold them.
     */
    protected static void assertFetched(Run run, int rows) {
        List<DriverProfile> fetch = fetchDrivers(run);
        assertThat("fetch drivers", fetch, not(empty()));
        long documents = fetch.stream()
            .flatMap(driver -> driver.operators().stream())
            .map(OperatorStatus::status)
            .filter(FetchDocsSourceOperator.Status.class::isInstance)
            .mapToLong(status -> ((FetchDocsSourceOperator.Status) status).docsEmitted())
            .sum();
        assertThat("documents the fetch loaded", documents, equalTo((long) rows));

        FetchOperator.Status status = coordinatorFetch(run);
        assertThat("documents the coordinator asked for", status.documents(), equalTo((long) rows));
        assertThat(
            "documents the nodes answered",
            status.nodes().stream().mapToLong(FetchOperator.NodeFetchStats::documents).sum(),
            equalTo((long) rows)
        );
    }

    /**
     * The status of the one fetch operator of the coordinator.
     */
    private static FetchOperator.Status coordinatorFetch(Run run) {
        List<FetchOperator.Status> coordinator = run.drivers()
            .stream()
            .flatMap(driver -> driver.operators().stream())
            .map(OperatorStatus::status)
            .filter(FetchOperator.Status.class::isInstance)
            .map(FetchOperator.Status.class::cast)
            .toList();
        assertThat("one fetch on the coordinator", coordinator, hasSize(1));
        return coordinator.getFirst();
    }

    protected static void assertNotFetched(Run run) {
        assertThat("fetch drivers", fetchDrivers(run), empty());
    }

    /**
     * The field loaded before the cut, for the candidate rows, and not a second time in the {@code fetch} drivers.
     */
    protected static void assertLoadedOnlyBeforeTheCut(Run run, String field) {
        Set<String> loaded = fieldsLoadedBy(run, Set.of(ComputeService.DATA_DESCRIPTION, ComputeService.REDUCE_DESCRIPTION));
        assertTrue("expected [" + field + "] to load before the cut, loaded were " + loaded, containsField(loaded, field));
        Set<String> fetched = fieldsLoadedBy(run, Set.of(FetchService.DESCRIPTION));
        assertFalse("expected [" + field + "] not to load in the fetch, loaded were " + fetched, containsField(fetched, field));
    }

    /**
     * The field loaded in the {@code fetch} drivers, for the rows that survived the cut, and not before.
     */
    protected static void assertFetchedOnly(Run run, String field) {
        Set<String> before = fieldsLoadedBy(run, Set.of(ComputeService.DATA_DESCRIPTION, ComputeService.REDUCE_DESCRIPTION));
        assertFalse("expected [" + field + "] not to load before the cut, loaded were " + before, containsField(before, field));
        Set<String> fetched = fieldsLoadedBy(run, Set.of(FetchService.DESCRIPTION));
        assertTrue("expected [" + field + "] to load in the fetch, loaded were " + fetched, containsField(fetched, field));
    }

    private static List<DriverProfile> fetchDrivers(Run run) {
        return run.drivers().stream().filter(driver -> driver.description().equals(FetchService.DESCRIPTION)).toList();
    }

    private static Set<String> fieldsLoadedBy(Run run, Set<String> descriptions) {
        Set<String> fields = new HashSet<>();
        for (DriverProfile driver : run.drivers()) {
            if (descriptions.contains(driver.description()) == false) {
                continue;
            }
            for (OperatorStatus operator : driver.operators()) {
                if (operator.status() instanceof ValuesSourceReaderOperatorStatus status && status.valuesLoaded() > 0) {
                    fields.addAll(status.readersBuilt().keySet());
                }
            }
        }
        return fields;
    }

    /**
     * Reader keys look like {@code field:reader}, so the field is a prefix, and {@code id} doesn't match {@code docid}.
     */
    private static boolean containsField(Set<String> fields, String field) {
        return fields.stream().anyMatch(key -> key.startsWith(field + ":"));
    }
}
