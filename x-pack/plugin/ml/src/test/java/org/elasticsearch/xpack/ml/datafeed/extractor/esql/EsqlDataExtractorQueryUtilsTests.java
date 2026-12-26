/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class EsqlDataExtractorQueryUtilsTests extends ESTestCase {

    public void testAppendPipeShouldPutThePipeOnANewLine() {
        assertThat(EsqlDataExtractorQueryUtils.appendPipe("FROM logs", "LIMIT 0"), equalTo("FROM logs\n| LIMIT 0"));
    }

    public void testAppendPipeAfterTrailingLineCommentShouldNotBeSwallowedByTheComment() {
        assertThat(
            EsqlDataExtractorQueryUtils.appendPipe("FROM logs | LIMIT 20 // explanation", "DESCRIBE"),
            equalTo("FROM logs | LIMIT 20 // explanation\n| DESCRIBE")
        );
    }

    public void testWindowQueryAppendsLimitWithoutSort() {
        assertThat(EsqlDataExtractorQueryUtils.buildWindowQuery("FROM x", EsqlColumnProjection.NONE), equalTo("FROM x\n| LIMIT 10000"));
    }

    public void testWindowQueryWithProjectionShouldKeepTheColumnsBeforeTheCapWithoutSort() {
        EsqlColumnProjection projection = new EsqlColumnProjection(List.of("@timestamp", "bytes"));

        assertThat(
            EsqlDataExtractorQueryUtils.buildWindowQuery("FROM x", projection),
            equalTo("FROM x\n| KEEP ??keepColumn0, ??keepColumn1\n| LIMIT 10000")
        );
    }

    public void testOrderedQueryShouldAlwaysAppendTimeSortThenCap() {
        for (String query : new String[] {
            "FROM logs-* | KEEP @timestamp, bytes",
            "FROM logs-* | LIMIT 20",
            "FROM logs-* | SORT value DESC | LIMIT 20",
            "FROM logs-* | WHERE id IN (FROM other-logs | LIMIT 3 | KEEP id)",
            "FROM logs-* // no user limit" }) {
            assertThat(
                EsqlDataExtractorQueryUtils.buildOrderedQuery(query, EsqlColumnProjection.NONE),
                equalTo(query + "\n| SORT ??timeField ASC\n| LIMIT 10000")
            );
        }
    }

    public void testOrderedQueryWithProjectionShouldKeepTheColumnsBeforeTheTimeSortAndCap() {
        EsqlColumnProjection projection = new EsqlColumnProjection(List.of("@timestamp", "bytes"));

        assertThat(
            EsqlDataExtractorQueryUtils.buildOrderedQuery("FROM logs-* // user comment", projection),
            equalTo("FROM logs-* // user comment\n| KEEP ??keepColumn0, ??keepColumn1\n| SORT ??timeField ASC\n| LIMIT 10000")
        );
    }

    public void testInjectedCapShouldFollowTimeSortSoTheEarliestRowsSurviveTruncation() {
        String ordered = EsqlDataExtractorQueryUtils.buildOrderedQuery(
            "FROM logs-* | STATS c = COUNT(*) BY bucket = BUCKET(@timestamp, 1h)",
            EsqlColumnProjection.NONE
        );

        int sortIdx = ordered.indexOf("| SORT ??timeField ASC");
        int limitIdx = ordered.indexOf("| LIMIT 10000");
        assertThat(sortIdx, greaterThan(-1));
        assertThat(limitIdx, greaterThan(-1));
        assertThat("time sort must precede the injected cap", sortIdx, lessThan(limitIdx));
        assertThat(ordered, endsWith("\n| LIMIT 10000"));
    }

    public void testSummaryQueryShouldAppendOutputLevelStats() {
        assertThat(
            EsqlDataExtractorQueryUtils.summaryQuery("FROM logs // c"),
            equalTo("FROM logs // c\n| STATS earliest_time = MIN(??timeField), latest_time = MAX(??timeField), total_hits = COUNT(*)")
        );
    }

    public void testRequestFilterWithoutExtraFilterShouldBeTheTimeRange() {
        assertThat(
            EsqlDataExtractorQueryUtils.requestFilter("@timestamp", 1000L, 2000L, null),
            equalTo(new RangeQueryBuilder("@timestamp").gte(1000L).lt(2000L).format("epoch_millis"))
        );
    }

    public void testRequestFilterWithExtraFilterShouldRequireBothTheTimeRangeAndTheExtraFilter() {
        QueryBuilder extra = QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery("_tier", "data_frozen", "data_cold"));

        assertThat(
            EsqlDataExtractorQueryUtils.requestFilter("@timestamp", 1000L, 2000L, extra),
            equalTo(
                QueryBuilders.boolQuery()
                    .filter(new RangeQueryBuilder("@timestamp").gte(1000L).lt(2000L).format("epoch_millis"))
                    .filter(extra)
            )
        );
    }
}
