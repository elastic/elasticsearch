/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.Before;

import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class WideUnionAllIT extends AbstractEsqlIntegTestCase {

    private static final int FIELD_COUNT = 5_000;

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put("esql.query.settings.wildcards_match_views", true)
            .build();
    }

    @Before
    public void createWideIndex() {
        Map<String, Object> properties = new HashMap<>();
        Map<String, Object> document = new HashMap<>();
        for (int i = 0; i < FIELD_COUNT; i++) {
            properties.put("field" + i, Map.of("type", "long"));
            document.put("field" + i, i);
        }
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("wide")
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.mapping.total_fields.limit", FIELD_COUNT)
                )
                .setMapping(Map.of("properties", properties))
        );
        ensureGreen("wide");
        prepareIndex("wide").setSource(document).get();
        refresh("wide");
    }

    public void testWideViewsLimitZero() {
        assertWideViews(false);
    }

    public void testWideViewsWithConflictingTypesLimitZero() {
        assertWideViews(true);
    }

    private void assertWideViews(boolean conflictingTypes) {
        for (int i = 0; i < 3; i++) {
            String body = "FROM wide | WHERE field0 >= " + i;
            if (conflictingTypes && i == 0) {
                body += " | EVAL field0 = TO_STRING(field0)";
            }
            assertAcked(
                client().execute(
                    PutViewAction.INSTANCE,
                    new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View("wide_view_" + i, body))
                )
            );
        }
        assertLimitZero("SET wildcards_match_views=false; FROM * | LIMIT 0", false);
        assertLimitZero("FROM * | LIMIT 0", conflictingTypes);
        assertLimitZero("FROM wide, wide_view_0 | LIMIT 0", conflictingTypes);
    }

    public void testWideSubqueriesLimitZero() {
        assertLimitZero("FROM wide, (FROM wide | WHERE field0 >= 0) | LIMIT 0", false);
    }

    public void testWideSubqueriesWithConflictingTypesLimitZero() {
        assertLimitZero("FROM wide, (FROM wide | WHERE field0 >= 0 | EVAL field0 = TO_STRING(field0)) | LIMIT 0", true);
    }

    private void assertLimitZero(String query, boolean conflictingTypes) {
        for (int i = 0; i < 3; i++) {
            try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).profile(true))) {
                assertThat(response.columns().size(), equalTo(FIELD_COUNT));
                assertThat(getValuesList(response), empty());
                ColumnInfoImpl field = response.columns().stream().filter(c -> c.name().equals("field0")).findFirst().orElseThrow();
                assertThat(field.type(), equalTo(conflictingTypes ? DataType.UNSUPPORTED : DataType.LONG));
                if (conflictingTypes) {
                    assertThat(field.originalTypes().stream().distinct().toList(), containsInAnyOrder("keyword", "long"));
                }
                logger.info(
                    "wide union query [{}], iteration [{}], total [{}], analysis [{}]",
                    query,
                    i,
                    response.getExecutionInfo().overallTook(),
                    response.getExecutionInfo().queryProfile().analysis().timeTook()
                );
            }
        }
    }
}
