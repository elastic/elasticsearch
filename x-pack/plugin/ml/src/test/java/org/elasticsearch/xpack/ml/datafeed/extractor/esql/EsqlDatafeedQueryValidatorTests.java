/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NoSeedNodeLeftException;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.ml.datafeed.crossproject.NoMatchingProjectTestMessages;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.core.security.cloud.CloudCredentialTestUtils.randomPersistedCloudCredential;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class EsqlDatafeedQueryValidatorTests extends ESTestCase {

    private static final String ESQL_QUERY =
        "FROM logs | STATS avg_bytes = AVG(bytes), doc_count = COUNT(*) BY @timestamp = BUCKET(@timestamp, 1 hour)";
    private static final String TIME_FIELD = "@timestamp";
    private static final String SUMMARY_COUNT_FIELD = "doc_count";

    public void testMappedTimeFieldShouldPassValidation() {
        assertValidationSucceeds(harness(row("@timestamp", "date")), validation());
    }

    public void testDateNanosTimeFieldShouldPassValidation() {
        assertValidationSucceeds(harness(row("@timestamp", "date_nanos")), validation());
    }

    public void testComputedBucketNamedAfterSourceFieldShouldPassValidation() {
        ValidatorHarness harness = harness(row("@timestamp", "date"), row(SUMMARY_COUNT_FIELD, "long"));
        assertValidationSucceeds(harness, validation().summaryCountField(SUMMARY_COUNT_FIELD));
    }

    public void testComputedDateColumnWithoutTimeRoleShouldPassValidation() {
        assertValidationSucceeds(harness(row("event.ingested", "date")), validation().timeField("event.ingested"));
    }

    public void testRemoteClusterSourceWithUnknownIndexShouldDeferValidation() {
        assertValidationSucceeds(
            new ValidatorHarness(new VerificationException("Found 1 problem\nline 1:1: Unknown index [east:logs-new]")),
            validation().query("FROM east:logs-new")
        );
    }

    public void testNonDateTimeColumnShouldFailValidation() {
        Exception failure = assertValidationFails(harness(row("@timestamp", "keyword")), validation());
        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("time column [@timestamp] has type [keyword]. It must be date or date_nanos."));
    }

    public void testRenamedTimeColumnShouldFailValidationAndNameTheSourceField() {
        Exception failure = assertValidationFails(
            harness(Arrays.asList("@timestamp", "date", null, "event.ingested", "renamed", null, null)),
            validation()
        );
        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) failure).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("time column [@timestamp] is the field [event.ingested] renamed"));
        assertThat(failure.getMessage(), containsString("set data_description.time_field to [event.ingested]"));
    }

    public void testMappedTimeColumnShouldPassValidation() {
        assertValidationSucceeds(harness(Arrays.asList("@timestamp", "date", "time", "@timestamp", "mapped", null, null)), validation());
    }

    public void testCheckDescriptionShouldReturnTheTimeColumnWithItsInterval() {
        EsqlQueryDescription description = new EsqlQueryDescription(
            Map.of("@timestamp", "date"),
            Map.of("@timestamp", "computed"),
            Map.of(),
            Map.of("@timestamp", "2 hours"),
            Map.of("@timestamp", "UTC")
        );

        TimeColumn timeColumn = EsqlDatafeedQueryValidator.checkDescription(description, "@timestamp", null, "datafeed-1");

        assertThat(timeColumn, equalTo(new TimeColumn("@timestamp", TimeValue.timeValueHours(2).millis())));
    }

    public void testCheckDescriptionWithoutOriginShouldAcceptTheTimeColumn() {
        // A DESCRIBE without the origin column (an older ES|QL) cannot show a rename, so the column is taken by its name.
        EsqlQueryDescription description = new EsqlQueryDescription(Map.of("@timestamp", "date"), Map.of(), Map.of(), Map.of(), Map.of());

        TimeColumn timeColumn = EsqlDatafeedQueryValidator.checkDescription(description, "@timestamp", null, null);

        assertThat(timeColumn, equalTo(new TimeColumn("@timestamp", 0L)));
    }

    public void testFixedIntervalTimeColumnShouldPassValidation() {
        assertValidationSucceeds(harness(row("@timestamp", "date", "90 minutes")), validation());
    }

    public void testCalendarIntervalTimeColumnShouldFailValidation() {
        for (String interval : List.of("1 week", "2 weeks", "1 month", "3 months", "1 quarter", "1 year")) {
            Exception failure = assertValidationFails(harness(row("@timestamp", "date", interval)), validation());
            assertThat(failure, instanceOf(ElasticsearchStatusException.class));
            assertThat(((ElasticsearchStatusException) failure).status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(failure.getMessage(), containsString("calendar interval [" + interval + "]"));
        }
    }

    public void testBucketInATimeZoneOtherThanUtcShouldFailValidation() {
        Exception failure = assertValidationFails(harness(row("@timestamp", "date", "1 day", "Europe/Berlin")), validation());

        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) failure).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("time zone [Europe/Berlin]"));
        assertThat(failure.getMessage(), containsString("Set the time zone of the query to UTC explicitly"));
    }

    public void testBucketWithoutReportedTimeZoneShouldPassValidation() {
        assertValidationSucceeds(harness(row("@timestamp", "date", "1 day", null)), validation());
    }

    public void testUnknownIntervalUnitShouldFailValidationWithoutCallingItCalendar() {
        Exception failure = assertValidationFails(harness(row("@timestamp", "date", "1 fortnight")), validation());

        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(failure.getMessage(), containsString("does not support this interval"));
        assertThat(failure.getMessage(), not(containsString("calendar")));
    }

    public void testFixedIntervalMillisShouldParseDescribeIntervals() {
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("1 millisecond"), equalTo(OptionalLong.of(1L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("500 milliseconds"), equalTo(OptionalLong.of(500L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("1 second"), equalTo(OptionalLong.of(1_000L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("30 seconds"), equalTo(OptionalLong.of(30_000L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("1 minute"), equalTo(OptionalLong.of(60_000L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("90 minutes"), equalTo(OptionalLong.of(5_400_000L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("1 hour"), equalTo(OptionalLong.of(3_600_000L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("1 day"), equalTo(OptionalLong.of(86_400_000L)));
        assertThat(EsqlDatafeedQueryValidator.fixedIntervalMillis("2 days"), equalTo(OptionalLong.of(172_800_000L)));
    }

    public void testFixedIntervalMillisShouldRejectCalendarAndUnknownIntervals() {
        for (String interval : List.of(
            "1 week",
            "2 weeks",
            "1 month",
            "6 months",
            "1 quarter",
            "1 year",
            "1 fortnight",
            "1h",
            "hour",
            "x hours",
            "0 hours",
            ""
        )) {
            assertThat(interval, EsqlDatafeedQueryValidator.fixedIntervalMillis(interval), equalTo(OptionalLong.empty()));
        }
    }

    public void testMissingTimeColumnShouldFailValidation() {
        Exception failure = assertValidationFails(harness(row("other_field", "keyword")), validation());

        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("final ES|QL output"));
        assertThat(failure.getMessage(), containsString("data_description.time_field [" + TIME_FIELD + "]"));
    }

    public void testMissingSummaryCountColumnShouldFailValidation() {
        Exception failure = assertValidationFails(harness(row("@timestamp", "date")), validation().summaryCountField(SUMMARY_COUNT_FIELD));

        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString(SUMMARY_COUNT_FIELD));
        assertThat(failure.getMessage(), containsString("numeric count column"));
        assertThat(failure.getMessage(), containsString("disable delayed-data checking"));
    }

    public void testNonIntegerSummaryCountColumnShouldFailValidation() {
        Exception failure = assertValidationFails(
            harness(row("@timestamp", "date"), row(SUMMARY_COUNT_FIELD, "double")),
            validation().summaryCountField(SUMMARY_COUNT_FIELD)
        );
        assertThat(failure.getMessage(), containsString("has type [double]"));
    }

    public void testRemoteClusterSourceShouldPassValidation() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL)
        );
        assertValidationSucceeds(harness, validation());
    }

    public void testUnavailableRemoteWithNoColumnsShouldDeferValidation() {
        ValidatorHarness harness = new ValidatorHarness(
            new TestEsqlQueryResponse(
                describeResponse(
                    List.of(
                        new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED),
                        new EsqlClusterInfo("west", "logs-*", EsqlClusterInfo.Status.FAILED)
                    ),
                    List.of("<no-fields>"),
                    List.of()
                )
            )
        );
        assertValidationSucceeds(harness, validation().query("FROM east:logs-*,west:logs-*"));
    }

    public void testUnreachableRemoteShouldDeferValidation() {
        assertValidationSucceeds(
            new ValidatorHarness(new ConnectTransportException(null, "connect_exception")),
            validation().query("FROM east:logs-*")
        );
    }

    public void testUnreachableProxyRemoteShouldDeferValidation() {
        assertValidationSucceeds(new ValidatorHarness(new NoSeedNodeLeftException("east")), validation().query("FROM east:logs-*"));
    }

    public void testValidateAtStartGivenUnreachableRemoteShouldFail() {
        Exception failure = validateAtStartFailure(new ValidatorHarness(new ConnectTransportException(null, "connect_exception")));
        assertThat(failure, instanceOf(ConnectTransportException.class));
    }

    public void testUnavailableRemoteWithLocalColumnsShouldPassValidation() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
        );
        assertValidationSucceeds(harness, validation());
    }

    public void testLocalSuccessfulAndRemoteSkippedWithoutDescribeColumnsShouldDeferValidation() {
        ValidatorHarness harness = new ValidatorHarness(
            new TestEsqlQueryResponse(
                describeResponse(
                    List.of(
                        new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
                        new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
                    ),
                    List.of("<no-fields>"),
                    List.of()
                )
            )
        );
        assertValidationSucceeds(harness, validation().query("FROM logs-*,east:logs-*"));
    }

    public void testValidateAtStartGivenLocalSuccessfulAndRemoteSkippedWithoutDescribeColumnsShouldNameSkippedCluster() {
        ValidatorHarness harness = new ValidatorHarness(
            new TestEsqlQueryResponse(
                describeResponse(
                    List.of(
                        new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
                        new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
                    ),
                    List.of("<no-fields>"),
                    List.of()
                )
            )
        );
        Exception failure = validateAtStartFailure(harness);
        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(failure.getMessage(), containsString("[east]"));
    }

    public void testOnlySkippedRemoteWithDescribeColumnsAndNoRowsShouldDeferValidation() {
        ValidatorHarness harness = harness().withClusters(new EsqlClusterInfo("east", "does_not_exist", EsqlClusterInfo.Status.SKIPPED));
        assertValidationSucceeds(harness, validation().query("FROM east:does_not_exist"));
    }

    public void testValidateAtStartGivenOnlySkippedRemoteWithDescribeColumnsAndNoRowsShouldNameSkippedCluster() {
        ValidatorHarness harness = harness().withClusters(new EsqlClusterInfo("east", "does_not_exist", EsqlClusterInfo.Status.SKIPPED));
        Exception failure = validateAtStartFailure(harness);
        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(failure.getMessage(), containsString("[east]"));
    }

    public void testSkippedRemoteAndLocalClusterWithoutRequiredColumnShouldFailValidation() {
        ValidatorHarness harness = harness().withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
        );
        Exception failure = assertValidationFails(harness, validation());
        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("@timestamp"));
    }

    public void testValidateAtStartGivenSkippedRemoteAndLocalClusterWithoutRequiredColumnShouldNameMissingColumn() {
        ValidatorHarness harness = harness().withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
        );
        Exception failure = validateAtStartFailure(harness);
        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("@timestamp"));
    }

    public void testValidateAtStartShouldListOnlyRemoteClusters() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("_origin", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("west", null, EsqlClusterInfo.Status.SUCCESSFUL)
        );

        assertThat(validateAtStart(harness), equalTo(List.of("east:logs-*", "west:*")));
        assertThat(
            harness.capturedQuery,
            equalTo(ESQL_QUERY + "\n| DESCRIBE\n| WHERE name IN (?describeTimeColumn, ?describeCountColumn)\n| LIMIT 2")
        );
        assertThat(harness.capturedMetadata, equalTo(ExecutionMetadata.ALWAYS));
    }

    public void testValidateAtStartGivenSkippedClustersWithoutColumnsShouldFail() {
        ValidatorHarness harness = new ValidatorHarness(
            new TestEsqlQueryResponse(
                describeResponse(List.of(new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)), List.of(), List.of())
            )
        );
        Exception failure = validateAtStartFailure(harness);
        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) failure).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("[east]"));
        assertThat(failure.getMessage(), containsString("[@timestamp]"));
    }

    public void testValidateAtStartGivenSkippedRemoteWithLocalColumnsShouldListIt() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
        );
        assertThat(validateAtStart(harness), equalTo(List.of("east:logs-*")));
    }

    public void testValidateAtStartShouldBeEmptyForLocalSource() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL)
        );
        assertThat(validateAtStart(harness), equalTo(List.of()));
    }

    public void testValidateAtStartGivenSourceThatDoesNotExistShouldFail() {
        ValidatorHarness harness = new ValidatorHarness(
            new VerificationException("Found 1 problem\nline 1:1: Unknown index [east:logs-new]")
        );
        assertThat(validateAtStartFailure(harness), instanceOf(VerificationException.class));
    }

    public void testValidateAtStartGivenNonDateTimeColumnShouldFail() {
        Exception failure = validateAtStartFailure(harness(row("@timestamp", "keyword")));
        assertThat(failure, instanceOf(IllegalArgumentException.class));
    }

    public void testValidateAtStartShouldPropagateOtherFailures() {
        assertThat(
            validateAtStartFailure(new ValidatorHarness(new IllegalStateException("boom"))),
            instanceOf(IllegalStateException.class)
        );
    }

    /** A bucket span that every fixed interval the harness responses report divides. */
    private static final TimeValue HARNESS_BUCKET_SPAN = TimeValue.timeValueDays(1);

    private List<String> validateAtStart(ValidatorHarness harness) {
        AtomicReference<List<String>> remote = new AtomicReference<>();
        harness.validator.validateAtStart(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            null,
            TIME_FIELD,
            null,
            HARNESS_BUCKET_SPAN,
            null,
            ActionListener.wrap(remote::set, e -> fail("unexpected failure " + e)),
            null
        );
        assertThat(remote.get(), notNullValue());
        return remote.get();
    }

    private Exception validateAtStartFailure(ValidatorHarness harness) {
        return validateAtStartFailure(harness, TIME_FIELD);
    }

    private Exception validateAtStartFailure(ValidatorHarness harness, String timeField) {
        AtomicReference<Exception> failure = new AtomicReference<>();
        harness.validator.validateAtStart(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            null,
            timeField,
            null,
            HARNESS_BUCKET_SPAN,
            null,
            ActionListener.wrap(remote -> fail("expected failure"), failure::set),
            null
        );
        assertThat(failure.get(), notNullValue());
        return failure.get();
    }

    public void testIndexNotFoundShouldSucceedValidation() {
        assertValidationSucceeds(new ValidatorHarness(new IndexNotFoundException("logs")), validation());
    }

    public void testEsqlUnknownIndexVerificationExceptionShouldSucceedValidation() {
        assertValidationSucceeds(new ValidatorHarness(new VerificationException("Unknown index [logs]")), validation());
    }

    public void testEsqlUnknownIndexInVerifierProblemListShouldSucceedValidation() {
        assertValidationSucceeds(
            new ValidatorHarness(new VerificationException("Found 1 problem\nline 1:1: Unknown index [logs-new]")),
            validation().query("FROM logs-new")
        );
    }

    public void testEsqlUnknownColumnVerificationExceptionShouldPropagate() {
        VerificationException unknownColumn = new VerificationException("Found 1 problem\nline 1:30: Unknown column [bucket]");
        assertThat(assertValidationFails(new ValidatorHarness(unknownColumn), validation()), equalTo(unknownColumn));
    }

    public void testNoMatchingProjectShouldDeferValidation() {
        assertValidationSucceeds(new ValidatorHarness(new NoMatchingProjectException("_alias:*")), validation().projectRouting("_alias:*"));
    }

    public void testOtherExecutionFailureShouldPropagateFromValidation() {
        Exception failure = assertValidationFails(new ValidatorHarness(new RuntimeException("query syntax error")), validation());
        assertThat(failure.getMessage(), containsString("query syntax error"));
    }

    public void testForbiddenFailureShouldPropagateStatus() {
        ElasticsearchStatusException securityFailure = new ElasticsearchStatusException("forbidden", RestStatus.FORBIDDEN);
        Exception failure = assertValidationFails(new ValidatorHarness(securityFailure), validation());
        assertThat(failure, sameInstance(securityFailure));
        assertThat(ExceptionsHelper.status(failure), equalTo(RestStatus.FORBIDDEN));
    }

    public void testValidationQueryShouldAppendDescribeWithoutClusterMetadata() {
        ValidatorHarness harness = harness(row("@timestamp", "date"));

        assertValidationSucceeds(harness, validation());

        assertThat(
            harness.capturedQuery,
            equalTo(ESQL_QUERY + "\n| DESCRIBE\n| WHERE name IN (?describeTimeColumn, ?describeCountColumn)\n| LIMIT 2")
        );
        assertThat(harness.capturedMetadata, equalTo(ExecutionMetadata.ALWAYS));
        assertThat(harness.capturedParams, equalTo(describeParams("@timestamp", "@timestamp")));
    }

    public void testValidationQueryWithSummaryCountShouldFilterBothColumns() {
        ValidatorHarness harness = harness(row("@timestamp", "date"), row("doc_count", "long"));

        assertValidationSucceeds(harness, validation().summaryCountField(SUMMARY_COUNT_FIELD));

        assertThat(
            harness.capturedQuery,
            equalTo(ESQL_QUERY + "\n| DESCRIBE\n| WHERE name IN (?describeTimeColumn, ?describeCountColumn)\n| LIMIT 2")
        );
        assertThat(harness.capturedParams, equalTo(describeParams("@timestamp", "doc_count")));
    }

    public void testColumnNameWithQuotesShouldBeBoundAsParamNotInlined() {
        String timeField = "a\"b\\c\nd";
        ValidatorHarness harness = harness(row(timeField, "date"));

        assertValidationSucceeds(harness, validation().timeField(timeField));

        assertThat(
            harness.capturedQuery,
            equalTo(ESQL_QUERY + "\n| DESCRIBE\n| WHERE name IN (?describeTimeColumn, ?describeCountColumn)\n| LIMIT 2")
        );
        assertThat(harness.capturedParams, equalTo(describeParams(timeField, timeField)));
    }

    private static List<EsqlQueryRequestBuilder.EsqlQueryParam> describeParams(String timeField, String countField) {
        return List.of(
            new EsqlQueryRequestBuilder.EsqlQueryParam(
                "describeTimeColumn",
                timeField,
                EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.VALUE
            ),
            new EsqlQueryRequestBuilder.EsqlQueryParam(
                "describeCountColumn",
                countField,
                EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.VALUE
            )
        );
    }

    public void testTrailingLineCommentShouldKeepDescribeOnNewLine() {
        ValidatorHarness harness = harness(row("@timestamp", "date"));

        assertValidationSucceeds(harness, validation().query("FROM logs | KEEP @timestamp // hourly"));

        assertThat(
            harness.capturedQuery,
            equalTo(
                "FROM logs | KEEP @timestamp // hourly\n"
                    + "| DESCRIBE\n| WHERE name IN (?describeTimeColumn, ?describeCountColumn)\n| LIMIT 2"
            )
        );
    }

    public void testProjectRoutingShouldReachValidationQuery() {
        ValidatorHarness harness = harness(row("@timestamp", "date"));

        assertValidationSucceeds(harness, validation().projectRouting("_alias:_origin"));

        assertThat(harness.capturedRouting, equalTo("_alias:_origin"));
    }

    public void testExtraDescribeColumnsShouldNotAffectValidation() {
        EsqlResponse response = describeResponse(
            List.of(),
            List.of("name", "type", "origin", "field", "role", "future_column"),
            List.of(List.of("@timestamp", "date", "mapped", "@timestamp", "time", "x"))
        );
        assertValidationSucceeds(new ValidatorHarness(new TestEsqlQueryResponse(response)), validation());
    }

    public void testMintAccessValidationShouldSucceed() {
        List<ColumnInfo> columns = List.of(mockColumn(TIME_FIELD, "date"));
        ValidatorHarness harness = new ValidatorHarness(buildResponse(columns));

        AtomicBoolean succeeded = new AtomicBoolean(false);
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            "_alias:_origin",
            ActionListener.wrap(ignored -> succeeded.set(true), e -> {
                throw new AssertionError(e);
            }),
            null
        );

        assertThat(succeeded.get(), is(true));
        assertThat(harness.capturedQuery, equalTo(ESQL_QUERY + "\n| LIMIT 0"));
        assertThat(harness.capturedRouting, equalTo("_alias:_origin"));
    }

    public void testMintAccessWithTrailingLineCommentShouldAppendLimitZeroOnNewLine() {
        ValidatorHarness harness = new ValidatorHarness(buildResponse(List.of(mockColumn(TIME_FIELD, "date"))));

        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            "FROM logs | WHERE a > 1 // filter",
            null,
            ActionListener.wrap(ignored -> {}, e -> {
                throw new AssertionError(e);
            }),
            null
        );

        assertThat(harness.capturedQuery, equalTo("FROM logs | WHERE a > 1 // filter\n| LIMIT 0"));
    }

    public void testNoProjectAfterRoutingMessageMatchesServerText() {
        NoMatchingProjectException fromServer = NoMatchingProjectTestMessages.noProjectAfterRouting("_alias:*");
        assertThat(fromServer.getMessage(), containsString(EsqlDatafeedQueryValidator.NO_PROJECT_AFTER_ROUTING_MESSAGE));
        NoMatchingProjectException explicitMissing = NoMatchingProjectTestMessages.explicitMissingQualifiedProject();
        assertThat(explicitMissing.getMessage(), containsString("No such project"));
    }

    public void testMintAccessWithNoProjectAfterRoutingShouldDefer() {
        ValidatorHarness harness = new ValidatorHarness(NoMatchingProjectTestMessages.noProjectAfterRouting("_alias:*"));

        AtomicBoolean succeeded = new AtomicBoolean(false);
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            "_alias:*",
            ActionTestUtils.assertNoFailureListener(ignored -> succeeded.set(true)),
            null
        );

        assertThat(succeeded.get(), is(true));
    }

    public void testMintAccessSuccessShouldNotReleaseBorrowedResponse() {
        TestEsqlQueryResponse response = refCountedEmptyMintProbeResponse();
        ValidatorHarness harness = new ValidatorHarness(response);

        assertThat(response.hasReferences(), is(true));
        AtomicBoolean succeeded = new AtomicBoolean(false);
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            null,
            ActionTestUtils.assertNoFailureListener(ignored -> succeeded.set(true)),
            null
        );

        assertThat(succeeded.get(), is(true));
        assertThat(response.hasReferences(), is(false));
    }

    public void testMintAccessWithExplicitMissingProjectShouldFailBeforeMint() {
        NoMatchingProjectException noMatchingProject = NoMatchingProjectTestMessages.explicitMissingQualifiedProject();
        ValidatorHarness harness = new ValidatorHarness(noMatchingProject);

        AtomicReference<Exception> failure = new AtomicReference<>();
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            "FROM project-a:logs | LIMIT 10",
            "_alias:*",
            ActionListener.wrap(ignored -> fail("an explicit missing project must not be deferred"), failure::set),
            null
        );

        assertThat(failure.get(), equalTo(noMatchingProject));
    }

    public void testMintAccessWithNoProjectAfterRoutingShouldDeferRegardlessOfQueryShape() {
        NoMatchingProjectException noProjectAfterRouting = NoMatchingProjectTestMessages.noProjectAfterRouting("_alias:*");
        List<String> queriesWithNonQualifierColons = List.of(
            "FROM project-a:logs-* | LIMIT 10",
            "FROM logs | WHERE message : \"error\"",
            "FROM logs | MATCH(f, \"q\", {\"fuzziness\": 1})",
            "FROM logs | LOOKUP JOIN idx ON k",
            "FROM (FROM logs) | LIMIT 10"
        );
        for (String query : queriesWithNonQualifierColons) {
            ValidatorHarness harness = new ValidatorHarness(noProjectAfterRouting);
            AtomicBoolean deferred = new AtomicBoolean(false);
            harness.validator.validateAccessForMint(
                null,
                Collections.emptyMap(),
                query,
                "_alias:*",
                ActionTestUtils.assertNoFailureListener(ignored -> deferred.set(true)),
                null
            );
            assertThat("query [" + query + "]", deferred.get(), is(true));
        }
    }

    public void testMintAccessWithQualifiedSourceAndIndexNotFoundShouldDefer() {
        ValidatorHarness harness = new ValidatorHarness(new IndexNotFoundException("project-a:logs"));

        AtomicBoolean succeeded = new AtomicBoolean(false);
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            "FROM project-a:logs | LIMIT 10",
            "_alias:*",
            ActionTestUtils.assertNoFailureListener(ignored -> succeeded.set(true)),
            null
        );

        assertThat(succeeded.get(), is(true));
    }

    public void testMintAccessWithIndexNotFoundShouldDefer() {
        ValidatorHarness harness = new ValidatorHarness(new IndexNotFoundException("logs"));

        AtomicBoolean succeeded = new AtomicBoolean(false);
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            null,
            ActionListener.wrap(ignored -> succeeded.set(true), e -> {
                throw new AssertionError("expected deferral", e);
            }),
            null
        );

        assertThat(succeeded.get(), is(true));
    }

    public void testMintAccessWithEsqlUnknownIndexVerificationExceptionShouldDefer() {
        ValidatorHarness harness = new ValidatorHarness(new VerificationException("Unknown index [logs]"));

        AtomicBoolean succeeded = new AtomicBoolean(false);
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            null,
            ActionListener.wrap(ignored -> succeeded.set(true), e -> {
                throw new AssertionError("expected deferral", e);
            }),
            null
        );

        assertThat(succeeded.get(), is(true));
    }

    public void testMintAccessWithOtherFailureShouldPropagate() {
        RuntimeException securityFailure = new RuntimeException("auth failure");
        ValidatorHarness harness = new ValidatorHarness(securityFailure);

        AtomicReference<Exception> failure = new AtomicReference<>();
        harness.validator.validateAccessForMint(
            null,
            Collections.emptyMap(),
            ESQL_QUERY,
            null,
            ActionListener.wrap(ignored -> fail("expected failure"), failure::set),
            null
        );

        assertThat(failure.get(), equalTo(securityFailure));
    }

    public void testLookupJoinUnknownIndexShouldDeferExistenceFailure() {
        VerificationException lookupMissing = new VerificationException("Unknown index [fake-lookup]");
        assertTrue(EsqlDatafeedQueryValidator.isDeferredExistenceFailure(lookupMissing));
    }

    public void testNullEmittedTimeInSourceWindowShouldUseMessages() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> EsqlDatafeedQueryValidator.validateEmittedTimeValueInSourceWindow("job-1", TIME_FIELD, null, 100L, 200L)
        );
        assertThat(
            e.getMessage(),
            equalTo(Messages.getMessage(Messages.DATAFEED_ESQL_EMITTED_TIME_NULL, "job-1", TIME_FIELD, 100L, 200L, null))
        );
    }

    public void testNumericEmittedTimeInSourceWindowShouldBeUnsupportedBecauseOnlyDatesAreAccepted() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> EsqlDatafeedQueryValidator.validateEmittedTimeValueInSourceWindow("job-1", TIME_FIELD, 150L, 100L, 200L)
        );
        assertThat(e.getMessage(), containsString("unsupported type"));
    }

    private static void checkColumns(List<ColumnInfo> columns, String timeField, String requiredSummaryCountField, String datafeedId) {
        Map<String, String> types = new LinkedHashMap<>();
        columns.forEach(column -> types.put(column.name(), column.outputType()));
        EsqlDatafeedQueryValidator.checkRequiredColumns(types, timeField, requiredSummaryCountField, datafeedId);
    }

    public void testAllRequiredColumnsPresentShouldSucceedCheck() {
        List<ColumnInfo> columns = List.of(
            mockColumn(TIME_FIELD, "date"),
            mockColumn(SUMMARY_COUNT_FIELD, "long"),
            mockColumn("other", "keyword")
        );
        checkColumns(columns, TIME_FIELD, SUMMARY_COUNT_FIELD, null);
    }

    public void testIntegerSummaryCountColumnShouldPassColumnCheck() {
        checkColumns(
            List.of(mockColumn(TIME_FIELD, "date"), mockColumn(SUMMARY_COUNT_FIELD, "integer")),
            TIME_FIELD,
            SUMMARY_COUNT_FIELD,
            null
        );
    }

    public void testDoubleSummaryCountColumnShouldFailColumnCheck() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> checkColumns(
                List.of(mockColumn(TIME_FIELD, "date"), mockColumn(SUMMARY_COUNT_FIELD, "double")),
                TIME_FIELD,
                SUMMARY_COUNT_FIELD,
                null
            )
        );
        assertThat(
            e.getMessage(),
            equalTo(Messages.getMessage(Messages.DATAFEED_ESQL_DELAYED_DATA_SUMMARY_COUNT_NOT_INTEGER, SUMMARY_COUNT_FIELD, "double"))
        );
    }

    public void testKeywordSummaryCountColumnShouldFailColumnCheck() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> checkColumns(
                List.of(mockColumn(TIME_FIELD, "date"), mockColumn(SUMMARY_COUNT_FIELD, "keyword")),
                TIME_FIELD,
                SUMMARY_COUNT_FIELD,
                null
            )
        );
        assertThat(
            e.getMessage(),
            equalTo(Messages.getMessage(Messages.DATAFEED_ESQL_DELAYED_DATA_SUMMARY_COUNT_NOT_INTEGER, SUMMARY_COUNT_FIELD, "keyword"))
        );
    }

    public void testNoSummaryCountFieldRequiredShouldSucceedColumnCheck() {
        List<ColumnInfo> columns = List.of(mockColumn(TIME_FIELD, "date"));
        checkColumns(columns, TIME_FIELD, null, null);
    }

    public void testMissingTimeFieldShouldThrowFromColumnCheck() {
        List<ColumnInfo> columns = List.of(mockColumn("other_field", "keyword"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> checkColumns(columns, TIME_FIELD, null, null));
        assertThat(e.getMessage(), containsString("final ES|QL output"));
        assertThat(e.getMessage(), containsString("data_description.time_field [" + TIME_FIELD + "]"));
    }

    public void testMissingTimeFieldWithDatafeedIdShouldNameDatafeedInColumnCheck() {
        List<ColumnInfo> columns = List.of(mockColumn("other_field", "keyword"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> checkColumns(columns, TIME_FIELD, null, "esql-datafeed")
        );
        assertThat(e.getMessage(), containsString("ES|QL datafeed [esql-datafeed] query"));
        assertThat(e.getMessage(), containsString("data_description.time_field [" + TIME_FIELD + "]"));
    }

    public void testMissingSummaryCountFieldShouldThrowFromColumnCheck() {
        List<ColumnInfo> columns = List.of(mockColumn(TIME_FIELD, "date"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> checkColumns(columns, TIME_FIELD, SUMMARY_COUNT_FIELD, null)
        );
        assertThat(e.getMessage(), containsString(SUMMARY_COUNT_FIELD));
        assertThat(e.getMessage(), containsString("numeric count column"));
    }

    public void testBothRequiredColumnsMissingShouldListBothInError() {
        List<ColumnInfo> columns = List.of(mockColumn("unrelated", "keyword"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> checkColumns(columns, TIME_FIELD, SUMMARY_COUNT_FIELD, null)
        );
        assertThat(e.getMessage(), containsString(TIME_FIELD));
        assertThat(e.getMessage(), containsString(SUMMARY_COUNT_FIELD));
        assertThat(e.getMessage(), containsString("final ES|QL output"));
        assertThat(e.getMessage(), containsString("numeric count column"));
    }

    public void testEmptyColumnsShouldThrowFromColumnCheck() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> checkColumns(List.of(), TIME_FIELD, null, null));
        assertThat(e.getMessage(), containsString(TIME_FIELD));
    }

    public void testRequiredSummaryCountFieldShouldStayNullUnlessDelayedCheckIsEnabled() {
        Job jobWithField = buildJob("job-1", SUMMARY_COUNT_FIELD);
        assertThat(
            EsqlDatafeedQueryValidator.requiredSummaryCountField(
                buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.defaultDelayedDataCheckConfig()),
                jobWithField
            ),
            equalTo(SUMMARY_COUNT_FIELD)
        );
        assertThat(
            EsqlDatafeedQueryValidator.requiredSummaryCountField(
                buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.disabledDelayedDataCheckConfig()),
                jobWithField
            ),
            nullValue()
        );
        Job jobWithoutField = buildJob("job-1", null);
        assertThat(
            EsqlDatafeedQueryValidator.requiredSummaryCountField(
                buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.defaultDelayedDataCheckConfig()),
                jobWithoutField
            ),
            nullValue()
        );
        assertThat(
            EsqlDatafeedQueryValidator.requiredSummaryCountField(
                buildDatafeedWithNullDelayedDataCheckConfig("datafeed-1", "job-1"),
                jobWithField
            ),
            nullValue()
        );
    }

    private static Job buildJob(String jobId, String summaryCountFieldName) {
        Detector.Builder detector = new Detector.Builder("count", null);
        AnalysisConfig.Builder ac = new AnalysisConfig.Builder(Arrays.asList(detector.build()));
        ac.setBucketSpan(TimeValue.timeValueSeconds(60));
        if (summaryCountFieldName != null) {
            ac.setSummaryCountFieldName(summaryCountFieldName);
        }
        Job.Builder builder = new Job.Builder(jobId);
        builder.setAnalysisConfig(ac);
        builder.setDataDescription(new DataDescription.Builder());
        return builder.build(new Date());
    }

    private static DatafeedConfig buildDatafeed(String datafeedId, String jobId, DelayedDataCheckConfig delayedDataCheckConfig) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder(datafeedId, jobId);
        builder.setIndices(Collections.singletonList("logs"));
        builder.setDelayedDataCheckConfig(delayedDataCheckConfig);
        return builder.build();
    }

    private static DatafeedConfig buildDatafeedWithNullDelayedDataCheckConfig(String datafeedId, String jobId) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder(datafeedId, jobId);
        builder.setIndices(Collections.singletonList("logs"));
        builder.setDelayedDataCheckConfig(null);
        return builder.build();
    }

    private ColumnInfo mockColumn(String name, String type) {
        ColumnInfo col = mock(ColumnInfo.class);
        when(col.name()).thenReturn(name);
        when(col.outputType()).thenReturn(type);
        return col;
    }

    @SuppressWarnings("unchecked")
    private EsqlResponse mockEsqlResponse(List<ColumnInfo> columns) {
        EsqlResponse response = mock(EsqlResponse.class);
        doReturn(columns).when(response).columns();
        when(response.rows()).thenReturn((Iterable<Iterable<Object>>) (Iterable<?>) Collections.emptyList());
        return response;
    }

    private TestEsqlQueryResponse buildResponse(List<ColumnInfo> columns) {
        return new TestEsqlQueryResponse(mockEsqlResponse(columns));
    }

    public void testProbeSuccessShouldNotReleaseBorrowedResponse() {
        ValidatorHarness harness = harness(row("@timestamp", "date"));

        assertThat(harness.response.hasReferences(), is(true));
        assertValidationSucceeds(harness, validation());
        assertThat(harness.response.hasReferences(), is(false));
    }

    public void testProbeFailureShouldNotReleaseBorrowedResponse() {
        ValidatorHarness harness = harness(row("other_field", "keyword"));

        assertThat(harness.response.hasReferences(), is(true));
        assertValidationFails(harness, validation());
        assertThat(harness.response.hasReferences(), is(false));
    }

    public void testProbeListenerThrowsShouldNotReleaseBorrowedResponse() {
        ValidatorHarness harness = harness(row("@timestamp", "date"));

        assertThat(harness.response.hasReferences(), is(true));
        validation().run(harness, ActionListener.wrap(ok -> { throw new IllegalStateException("listener failure"); }, e -> {}));
        assertThat(harness.response.hasReferences(), is(false));
    }

    private static final String PROBE_SETTINGS = "SET unmapped_fields=\"default\";\n";
    private static final String UNKNOWN_TIME_COLUMN_ERROR = "Found 1 problem\nline 1:20: Unknown column [%s]";

    private static EsqlClusterInfo localLogs() {
        return new EsqlClusterInfo("", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL);
    }

    public void testComputedTimeColumnWithoutSourceFieldShouldFailValidation() {
        // The shape of a PROMQL step column, or of STATS BY t = BUCKET(@timestamp, 1 hour) with time_field t.
        ValidatorHarness harness = harness(row("step", "date")).withClusters(localLogs())
            .withProbeFailure(new VerificationException(String.format(Locale.ROOT, UNKNOWN_TIME_COLUMN_ERROR, "step")));

        Exception failure = assertValidationFails(harness, validation().timeField("step"));

        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) failure).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("time column [step] is computed and is not a field of the source"));
        assertThat(harness.capturedProbeQuery, equalTo(PROBE_SETTINGS + "FROM logs-*\n| KEEP ??timeField\n| LIMIT 0"));
        assertThat(harness.capturedProbeParams.get(0).value(), equalTo("step"));
    }

    public void testBucketAliasTimeColumnWithoutSourceFieldShouldFailValidation() {
        ValidatorHarness harness = harness(row("t", "date", "1 hour")).withClusters(localLogs())
            .withProbeFailure(new VerificationException(String.format(Locale.ROOT, UNKNOWN_TIME_COLUMN_ERROR, "t")));

        Exception failure = assertValidationFails(harness, validation().timeField("t"));

        assertThat(failure.getMessage(), containsString("time column [t] is computed and is not a field of the source"));
    }

    public void testComputedTimeColumnNamedLikeSourceFieldShouldPassValidation() {
        // BY @timestamp = BUCKET(@timestamp, 1 hour) and EVAL @timestamp = step are computed, but @timestamp is a source field.
        ValidatorHarness harness = harness(row("@timestamp", "date", "1 hour")).withClusters(localLogs());

        assertValidationSucceeds(harness, validation());
        assertThat(harness.capturedProbeQuery, equalTo(PROBE_SETTINGS + "FROM logs-*\n| KEEP ??timeField\n| LIMIT 0"));
    }

    public void testMappedTimeColumnShouldRunNoSourceProbe() {
        ValidatorHarness harness = harness(Arrays.asList("@timestamp", "date", "time", "@timestamp", "mapped", null, null)).withClusters(
            localLogs()
        );

        assertValidationSucceeds(harness, validation());
        assertThat(harness.capturedProbeQuery, nullValue());
    }

    public void testSourceProbeShouldUseAllClustersAndTheDescribeRouting() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            localLogs(),
            new EsqlClusterInfo("east", "metrics-*,logs-*", EsqlClusterInfo.Status.SUCCESSFUL)
        );

        assertValidationSucceeds(harness, validation().projectRouting("_alias:*"));

        assertThat(
            harness.capturedProbeQuery,
            equalTo(PROBE_SETTINGS + "FROM logs-*,east:metrics-*,east:logs-*\n| KEEP ??timeField\n| LIMIT 0")
        );
        assertThat(harness.capturedProbeRouting, equalTo("_alias:*"));
    }

    public void testSourceProbeWithoutIndexExpressionShouldBeSkipped() {
        for (String expression : new String[] { null, "" }) {
            ValidatorHarness harness = harness(row("step", "date")).withClusters(
                localLogs(),
                new EsqlClusterInfo("east", expression, EsqlClusterInfo.Status.SUCCESSFUL)
            ).withProbeFailure(new VerificationException(String.format(Locale.ROOT, UNKNOWN_TIME_COLUMN_ERROR, "step")));

            assertValidationSucceeds(harness, validation().timeField("step"));
            assertThat(harness.capturedProbeQuery, nullValue());
        }
    }

    public void testSourceProbeShouldQuoteIndexPatternsThatNeedQuotes() {
        ValidatorHarness harness = harness(row("@timestamp", "date")).withClusters(
            new EsqlClusterInfo("", "logs(2024),plain-*", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "a(b)", EsqlClusterInfo.Status.SUCCESSFUL)
        );

        assertValidationSucceeds(harness, validation());

        assertThat(
            harness.capturedProbeQuery,
            equalTo(PROBE_SETTINGS + "FROM \"logs(2024)\",plain-*,\"east:a(b)\"\n| KEEP ??timeField\n| LIMIT 0")
        );
    }

    public void testSourceProbeKeepsExclusionsPerCluster() {
        ValidatorHarness harness = harness(row("step", "date")).withClusters(
            new EsqlClusterInfo("", "logs-*,-logs-old", EsqlClusterInfo.Status.SUCCESSFUL),
            new EsqlClusterInfo("east", "metrics-*,-metrics-old", EsqlClusterInfo.Status.SUCCESSFUL)
        ).withProbeFailure(new VerificationException(String.format(Locale.ROOT, UNKNOWN_TIME_COLUMN_ERROR, "step")));

        assertValidationFails(harness, validation().timeField("step"));
        assertThat(
            harness.capturedProbeQuery,
            equalTo(PROBE_SETTINGS + "FROM logs-*,-logs-old,east:metrics-*,-east:metrics-old\n| KEEP ??timeField\n| LIMIT 0")
        );
    }

    public void testSourceProbeWithUninspectedClusterShouldBeSkipped() {
        ValidatorHarness harness = harness(row("step", "date")).withClusters(
            localLogs(),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)
        ).withProbeFailure(new VerificationException(String.format(Locale.ROOT, UNKNOWN_TIME_COLUMN_ERROR, "step")));

        assertValidationSucceeds(harness, validation().timeField("step"));
        assertThat(harness.capturedProbeQuery, nullValue());
    }

    public void testSourceProbeFailingOtherwiseShouldAcceptTheDatafeed() {
        for (Exception probeFailure : List.of(
            new RuntimeException("remote unavailable"),
            new ElasticsearchStatusException("unauthorized", RestStatus.FORBIDDEN),
            new VerificationException("Found 1 problem\nline 1:1: Unknown column [other]"),
            new VerificationException("Found 1 problem\nline 1:1: Unknown index [logs-*]")
        )) {
            ValidatorHarness harness = harness(row("step", "date")).withClusters(localLogs()).withProbeFailure(probeFailure);

            assertValidationSucceeds(harness, validation().timeField("step"));
            assertThat(harness.capturedProbeQuery, notNullValue());
        }
    }

    public void testSourceProbeShouldRunAtStartAndReturnRemoteSources() {
        ValidatorHarness harness = harness(row("step", "date")).withClusters(
            localLogs(),
            new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SUCCESSFUL)
        ).withProbeFailure(new VerificationException(String.format(Locale.ROOT, UNKNOWN_TIME_COLUMN_ERROR, "step")));

        Exception failure = validateAtStartFailure(harness, "step");

        assertThat(failure.getMessage(), containsString("time column [step] is computed and is not a field of the source"));
    }

    private static final List<String> DESCRIBE_COLUMNS = List.of("name", "type", "role", "field", "origin", "interval", "time_zone");

    /** A DESCRIBE row of a computed column: the validator reads name, type, field, origin, interval and time zone. */
    private static List<Object> row(String name, String type) {
        return row(name, type, null);
    }

    private static List<Object> row(String name, String type, String interval) {
        return row(name, type, interval, interval == null ? null : "UTC");
    }

    private static List<Object> row(String name, String type, String interval, String timeZone) {
        return Arrays.asList(name, type, null, null, "computed", interval, timeZone);
    }

    @SafeVarargs
    @SuppressWarnings("varargs")
    private ValidatorHarness harness(List<Object>... rows) {
        return new ValidatorHarness(Arrays.asList(rows));
    }

    private ColumnInfo mockColumn(String name) {
        return mockColumn(name, "keyword");
    }

    @SuppressWarnings("unchecked")
    private EsqlResponse describeResponse(List<EsqlClusterInfo> clusters, List<String> header, List<List<Object>> rows) {
        EsqlResponse response = mock(EsqlResponse.class);
        doReturn(header.stream().map(this::mockColumn).toList()).when(response).columns();
        when(response.rows()).thenReturn((Iterable<Iterable<Object>>) (Iterable<?>) rows);
        doReturn(clusters).when(response).clusters();
        return response;
    }

    private static Validation validation() {
        return new Validation();
    }

    private void assertValidationSucceeds(ValidatorHarness harness, Validation validation) {
        AtomicBoolean succeeded = new AtomicBoolean(false);
        AtomicReference<Exception> failure = new AtomicReference<>();
        validation.run(harness, ActionListener.wrap(ok -> succeeded.set(true), failure::set));
        assertThat(failure.get(), nullValue());
        assertThat(succeeded.get(), is(true));
    }

    private Exception assertValidationFails(ValidatorHarness harness, Validation validation) {
        AtomicReference<Exception> failure = new AtomicReference<>();
        validation.run(harness, ActionListener.wrap(ok -> fail("expected validation failure"), failure::set));
        assertThat(failure.get(), notNullValue());
        return failure.get();
    }

    /** Arguments of one validateQuery call; defaults describe a datafeed whose time column is @timestamp. */
    private static final class Validation {
        private String query = ESQL_QUERY;
        private String projectRouting;
        private String timeField = TIME_FIELD;
        private String summaryCountField;

        Validation query(String query) {
            this.query = query;
            return this;
        }

        Validation projectRouting(String projectRouting) {
            this.projectRouting = projectRouting;
            return this;
        }

        Validation timeField(String timeField) {
            this.timeField = timeField;
            return this;
        }

        Validation summaryCountField(String summaryCountField) {
            this.summaryCountField = summaryCountField;
            return this;
        }

        void run(ValidatorHarness harness, ActionListener<Boolean> listener) {
            harness.validator.validateQuery(
                null,
                Collections.emptyMap(),
                query,
                projectRouting,
                timeField,
                summaryCountField,
                HARNESS_BUCKET_SPAN,
                null,
                listener,
                null
            );
        }
    }

    private final class ValidatorHarness {
        final EsqlDatafeedQueryValidator validator;
        TestEsqlQueryResponse response;
        String capturedQuery;
        String capturedRouting;
        List<EsqlQueryRequestBuilder.EsqlQueryParam> capturedParams;
        ExecutionMetadata capturedMetadata;
        String capturedProbeQuery;
        String capturedProbeRouting;
        List<EsqlQueryRequestBuilder.EsqlQueryParam> capturedProbeParams;
        private Exception probeFailure;
        private final Exception failure;
        private List<List<Object>> describeRows;

        ValidatorHarness(TestEsqlQueryResponse response) {
            this.response = response;
            this.failure = null;
            this.validator = newValidator();
        }

        ValidatorHarness(Exception failure) {
            this.failure = failure;
            this.validator = newValidator();
        }

        ValidatorHarness(List<List<Object>> describeRows) {
            this.describeRows = describeRows;
            this.failure = null;
            this.response = new TestEsqlQueryResponse(describeResponse(List.of(), DESCRIBE_COLUMNS, describeRows));
            this.validator = newValidator();
        }

        ValidatorHarness withClusters(EsqlClusterInfo... clusters) {
            response = new TestEsqlQueryResponse(describeResponse(List.of(clusters), DESCRIBE_COLUMNS, describeRows));
            return this;
        }

        ValidatorHarness withProbeFailure(Exception probeFailure) {
            this.probeFailure = probeFailure;
            return this;
        }

        private EsqlDatafeedQueryValidator newValidator() {
            return new EsqlDatafeedQueryValidator((client, query, filter, headers, projectRouting, params, metadata, listener) -> {
                if (query.endsWith("| KEEP ??timeField\n| LIMIT 0")) {
                    capturedProbeQuery = query;
                    capturedProbeRouting = projectRouting;
                    capturedProbeParams = params;
                    if (probeFailure != null) {
                        listener.onFailure(probeFailure);
                    } else {
                        @SuppressWarnings("unchecked")
                        ActionListener<RefCounted> probeListener = (ActionListener<RefCounted>) (ActionListener<?>) listener;
                        ActionListener.respondAndRelease(probeListener, refCountedEmptyMintProbeResponse());
                    }
                    return;
                }
                capturedQuery = query;
                capturedRouting = projectRouting;
                capturedParams = params;
                capturedMetadata = metadata;
                if (failure != null) {
                    listener.onFailure(failure);
                } else {
                    @SuppressWarnings("unchecked")
                    ActionListener<RefCounted> refCountedListener = (ActionListener<RefCounted>) (ActionListener<?>) listener;
                    ActionListener.respondAndRelease(refCountedListener, response);
                }
            });
        }
    }

    private static TestEsqlQueryResponse refCountedEmptyMintProbeResponse() {
        return new TestEsqlQueryResponse(mock(EsqlResponse.class));
    }

    private static final class TestEsqlQueryResponse extends EsqlQueryResponse implements RefCounted {

        private final AbstractRefCounted counted = AbstractRefCounted.of(() -> {});
        private final EsqlResponse esqlResponse;

        TestEsqlQueryResponse(EsqlResponse esqlResponse) {
            this.esqlResponse = esqlResponse;
        }

        @Override
        protected EsqlResponse responseInternal() {
            return esqlResponse;
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("not needed in tests");
        }

        @Override
        public void incRef() {
            counted.incRef();
        }

        @Override
        public boolean tryIncRef() {
            return counted.tryIncRef();
        }

        @Override
        public void mustIncRef() {
            counted.mustIncRef();
        }

        @Override
        public boolean decRef() {
            return counted.decRef();
        }

        @Override
        public boolean hasReferences() {
            return counted.hasReferences();
        }

        @Override
        public void close() {
            super.close();
            decRef();
        }
    }

    private static final String UPDATE_ESQL_QUERY = "FROM logs-* | STATS c = COUNT(*) BY time = BUCKET(@timestamp, 1h)";

    private static Job jobWithSummaryField(String summaryCountField) {
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(
            Collections.singletonList(new Detector.Builder("count", null).build())
        );
        analysisConfig.setSummaryCountFieldName(summaryCountField);
        analysisConfig.setBucketSpan(TimeValue.timeValueHours(1));
        return new Job.Builder("job").setAnalysisConfig(analysisConfig).setDataDescription(new DataDescription.Builder()).build(new Date());
    }

    private static DatafeedConfig.Builder updateDatafeed() {
        return new DatafeedConfig.Builder("df", "job").setEsqlQuery(UPDATE_ESQL_QUERY)
            .setDelayedDataCheckConfig(DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueHours(1)));
    }

    public void testOnlyCheckWindowChangedShouldRunNoProbe() {
        DatafeedConfig current = updateDatafeed().build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setDelayedDataCheckConfig(
            DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueHours(2))
        ).build();
        assertFalse(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testDelayedDataCheckEnabledWithJobSummaryFieldShouldRunProbe() {
        DatafeedConfig current = updateDatafeed().setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig())
            .build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setDelayedDataCheckConfig(
            DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueHours(1))
        ).build();
        assertTrue(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testDelayedDataCheckDisabledShouldRunNoProbe() {
        DatafeedConfig current = updateDatafeed().build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setDelayedDataCheckConfig(
            DelayedDataCheckConfig.disabledDelayedDataCheckConfig()
        ).build();
        assertFalse(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testDelayedDataCheckEnabledWithoutJobSummaryFieldShouldRunNoProbe() {
        DatafeedConfig current = updateDatafeed().setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig())
            .build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setDelayedDataCheckConfig(
            DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueHours(1))
        ).build();
        assertFalse(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField(null)));
    }

    public void testProjectRoutingChangedShouldRunProbe() {
        DatafeedConfig current = updateDatafeed().setProjectRouting("_alias:_origin").build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setProjectRouting("_alias:prod-*").build();
        assertTrue(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testCredentialReplacedWithSameRoutingShouldRunProbe() {
        DatafeedConfig current = updateDatafeed().setProjectRouting("_alias:_origin")
            .setCloudInternalCredential(randomPersistedCloudCredential("old-key"))
            .build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setCloudInternalCredential(randomPersistedCloudCredential("new-key"))
            .build();
        assertTrue(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testCredentialMintedFirstTimeShouldRunProbe() {
        DatafeedConfig current = updateDatafeed().build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setCloudInternalCredential(randomPersistedCloudCredential("new-key"))
            .build();
        assertTrue(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testCredentialClearedShouldRunProbe() {
        DatafeedConfig current = updateDatafeed().setCloudInternalCredential(randomPersistedCloudCredential("old-key")).build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setCloudInternalCredential(null).build();
        assertTrue(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testHeadersChangedWithSameCredentialShouldRunNoProbe() {
        DatafeedConfig current = updateDatafeed().setHeaders(Map.of("es-security-runas-user", "a")).build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setHeaders(Map.of("es-security-runas-user", "b")).build();
        assertFalse(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testFrequencyChangedShouldRunProbe() {
        DatafeedConfig current = updateDatafeed().build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setFrequency(TimeValue.timeValueMinutes(10)).build();
        assertTrue(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testRawTimeColumnShouldFitAnyBucketSpanAndFrequency() {
        EsqlDatafeedQueryValidator.checkTimeBucketFitsJob(0, TIME_FIELD, TimeValue.timeValueHours(1), TimeValue.timeValueSeconds(7), "df");
    }

    public void testTimeBucketDividingBucketSpanAndFrequencyShouldFit() {
        long quarterHour = TimeValue.timeValueMinutes(15).millis();
        EsqlDatafeedQueryValidator.checkTimeBucketFitsJob(quarterHour, TIME_FIELD, TimeValue.timeValueHours(1), null, "df");
        EsqlDatafeedQueryValidator.checkTimeBucketFitsJob(
            quarterHour,
            TIME_FIELD,
            TimeValue.timeValueHours(1),
            TimeValue.timeValueMinutes(30),
            "df"
        );
    }

    public void testTimeBucketNotDividingBucketSpanShouldBeRejected() {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> EsqlDatafeedQueryValidator.checkTimeBucketFitsJob(
                TimeValue.timeValueMinutes(40).millis(),
                TIME_FIELD,
                TimeValue.timeValueHours(1),
                null,
                "df"
            )
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(
            e.getMessage(),
            equalTo(
                Messages.getMessage(
                    Messages.DATAFEED_ESQL_TIME_BUCKET_NOT_DIVISOR_OF_BUCKET_SPAN,
                    Messages.getMessage(Messages.DATAFEED_ESQL_SUBJECT_WITH_ID, "df"),
                    TIME_FIELD,
                    "40m",
                    "1h"
                )
            )
        );
    }

    public void testFrequencyNotMultipleOfTimeBucketShouldBeRejected() {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> EsqlDatafeedQueryValidator.checkTimeBucketFitsJob(
                TimeValue.timeValueMinutes(15).millis(),
                TIME_FIELD,
                TimeValue.timeValueHours(1),
                TimeValue.timeValueMinutes(10),
                "df"
            )
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(
            e.getMessage(),
            equalTo(
                Messages.getMessage(
                    Messages.DATAFEED_ESQL_FREQUENCY_NOT_MULTIPLE_OF_TIME_BUCKET,
                    Messages.getMessage(Messages.DATAFEED_ESQL_SUBJECT_WITH_ID, "df"),
                    "10m",
                    "15m",
                    TIME_FIELD
                )
            )
        );
    }

    public void testOnlyQueryDelayChangedShouldRunNoProbe() {
        DatafeedConfig current = updateDatafeed().build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setQueryDelay(TimeValue.timeValueSeconds(90)).build();
        assertFalse(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }

    public void testDslDatafeedShouldRunNoProbe() {
        DatafeedConfig current = new DatafeedConfig.Builder("df", "job").setIndices(List.of("logs-*")).build();
        DatafeedConfig updated = new DatafeedConfig.Builder(current).setProjectRouting("_alias:prod-*").build();
        assertFalse(EsqlDatafeedQueryValidator.updateNeedsProbe(current, updated, jobWithSummaryField("c")));
    }
}
