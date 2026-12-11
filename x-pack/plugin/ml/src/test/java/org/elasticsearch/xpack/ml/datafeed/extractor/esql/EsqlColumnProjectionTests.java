/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;

import java.util.Date;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;

public class EsqlColumnProjectionTests extends ESTestCase {

    private static final String TIME = "@timestamp";

    public void testNeededColumnsShouldListTheTimeFieldFirstThenTheAnalysisFieldsSorted() {
        Job job = job("host.name", "bytes", "region", null);

        assertThat(EsqlColumnProjection.neededColumns(TIME, job), equalTo(List.of(TIME, "bytes", "host.name", "region")));
    }

    public void testNeededColumnsShouldIncludeTheSummaryCountField() {
        Job job = job(null, null, null, "doc_count");

        assertThat(EsqlColumnProjection.neededColumns(TIME, job), equalTo(List.of(TIME, "doc_count")));
    }

    public void testNeededColumnsShouldKeepTheCategorizationFieldAndSkipTheGeneratedMlCategory() {
        Detector.Builder detector = new Detector.Builder("count", null);
        detector.setByFieldName(AnalysisConfig.ML_CATEGORY_FIELD);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(List.of(detector.build()));
        analysisConfig.setBucketSpan(TimeValue.timeValueMinutes(5));
        analysisConfig.setCategorizationFieldName("message");
        Job.Builder builder = new Job.Builder("job-1");
        builder.setAnalysisConfig(analysisConfig);
        builder.setDataDescription(new DataDescription.Builder().setTimeField(TIME));

        // mlcategory is created by the job, so it is never a column of the query output.
        assertThat(EsqlColumnProjection.neededColumns(TIME, builder.build(new Date())), equalTo(List.of(TIME, "message")));
    }

    public void testOfShouldKeepTheNeededColumnsWhenTheOutputHasMoreAndEveryNeededColumnIsThere() {
        List<String> needed = List.of(TIME, "bytes");

        EsqlColumnProjection projection = EsqlColumnProjection.of(needed, Set.of(TIME, "bytes", "message"));

        assertTrue(projection.isActive());
        assertThat(projection.columns(), equalTo(needed));
    }

    public void testOfShouldBeInactiveWhenTheOutputHasNoColumnBeyondTheNeededOnes() {
        assertFalse(EsqlColumnProjection.of(List.of(TIME, "bytes"), Set.of(TIME, "bytes")).isActive());
    }

    public void testOfShouldBeInactiveWhenANeededColumnIsMissingFromTheOutput() {
        // A needed column that appears later in the mapping would be dropped for the whole task, so run unprojected.
        assertFalse(EsqlColumnProjection.of(List.of(TIME, "bytes"), Set.of(TIME, "message", "host.name")).isActive());
    }

    public void testMissingColumnsShouldListOnlyAbsentNeededNames() {
        assertThat(EsqlColumnProjection.missingColumns(List.of(TIME, "bytes"), Set.of(TIME, "bytes", "message")), equalTo(List.of()));
        assertThat(
            EsqlColumnProjection.missingColumns(List.of(TIME, "bytes", "host.name"), Set.of(TIME, "message")),
            equalTo(List.of("bytes", "host.name"))
        );
        assertThat(EsqlColumnProjection.missingColumns(List.of(TIME), Set.of("message")), equalTo(List.of(TIME)));
    }

    public void testNoneShouldHaveNoColumnsAndNoParams() {
        assertFalse(EsqlColumnProjection.NONE.isActive());
        assertThat(EsqlColumnProjection.NONE.keepParams(), equalTo(List.of()));
    }

    public void testDescribeQueryShouldFilterToTheNeededColumnsAndFitOneExtraRow() {
        assertThat(
            EsqlColumnProjection.describeQuery("FROM logs // c", 2),
            equalTo(
                "FROM logs // c\n| DESCRIBE\n| EVAL isNeeded = name IN (?describeColumn0, ?describeColumn1)"
                    + "\n| SORT isNeeded DESC\n| LIMIT 3"
            )
        );
    }

    public void testDescribeParamsShouldBeOneValueParamPerColumnBecauseAnArrayParamMatchesNothing() {
        assertThat(
            EsqlColumnProjection.describeParams(List.of(TIME, "host.name")),
            equalTo(
                List.of(
                    new EsqlQueryParam("describeColumn0", TIME, ParamClassification.VALUE),
                    new EsqlQueryParam("describeColumn1", "host.name", ParamClassification.VALUE)
                )
            )
        );
    }

    public void testKeepPipeAndParamsShouldNameEveryColumnWithItsOwnIdentifierParam() {
        EsqlColumnProjection projection = new EsqlColumnProjection(List.of(TIME, "a b", "star*"));

        assertThat(projection.keepPipe(), equalTo("KEEP ??keepColumn0, ??keepColumn1, ??keepColumn2"));
        assertThat(
            projection.keepParams(),
            equalTo(
                List.of(
                    new EsqlQueryParam("keepColumn0", TIME, ParamClassification.IDENTIFIER),
                    new EsqlQueryParam("keepColumn1", "a b", ParamClassification.IDENTIFIER),
                    new EsqlQueryParam("keepColumn2", "star*", ParamClassification.IDENTIFIER)
                )
            )
        );
    }

    private static Job job(String byField, String fieldName, String influencer, String summaryCountField) {
        Detector.Builder detector = new Detector.Builder(fieldName == null ? "count" : "mean", fieldName);
        if (byField != null) {
            detector.setByFieldName(byField);
        }
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(List.of(detector.build()));
        analysisConfig.setBucketSpan(TimeValue.timeValueMinutes(5));
        if (influencer != null) {
            analysisConfig.setInfluencers(List.of(influencer));
        }
        if (summaryCountField != null) {
            analysisConfig.setSummaryCountFieldName(summaryCountField);
        }
        Job.Builder builder = new Job.Builder("job-1");
        builder.setAnalysisConfig(analysisConfig);
        builder.setDataDescription(new DataDescription.Builder().setTimeField(TIME));
        return builder.build(new Date());
    }
}
