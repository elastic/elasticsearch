/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.test.ESTestCase;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

/** The format is what alert rules match, so these tests assert its exact text. */
public class UsageReportingLogsTests extends ESTestCase {

    public void testALineIsTheEventAndItsFieldsInOrder() {
        assertThat(
            UsageReportingLogs.line(UsageReportingLogs.REFUSAL_STARTED, "deployment", "d-1", "detail", "forbidden"),
            equalTo("usage-reporting refusal-started: deployment=\"d-1\" detail=\"forbidden\"")
        );
        assertThat(UsageReportingLogs.line(UsageReportingLogs.REFUSAL_CLEARED), equalTo("usage-reporting refusal-cleared:"));
    }

    public void testNumbersAreFieldsToo() {
        assertThat(
            UsageReportingLogs.line(UsageReportingLogs.REPORTING_FAILING, "deployment", "d-1", "cycles", 3, "detail", "x"),
            equalTo("usage-reporting reporting-failing: deployment=\"d-1\" cycles=\"3\" detail=\"x\"")
        );
    }

    /** A value cannot close its field, open another one or start a second line, whatever the error text of the Usage API is. */
    public void testValuesCannotBreakTheFormat() {
        assertThat(
            UsageReportingLogs.line(
                UsageReportingLogs.BATCH_HELD,
                "deployment",
                "d",
                "detail",
                "status [400]: {\"a\": [1]}\nnext\r\nlines"
            ),
            equalTo("usage-reporting batch-held: deployment=\"d\" detail=\"status [400]: {'a': [1]} next  lines\"")
        );
    }

    /** The timestamp of a record is the end of its window, which is one report period long. */
    public void testTheWindowOfRecordsEndsAtTheirTimestampAndStartsOnePeriodBefore() {
        SourceIdentity identity = new SourceIdentity("n", "d", "c", "aws", "eu-west-1");
        UsageRecord first = new UsageRecord(
            "a",
            Instant.parse("2026-11-23T10:05:00Z"),
            Instant.parse("2026-11-23T10:05:00Z"),
            UsageTypes.EXTERNAL_SOURCES_CPU,
            1,
            300,
            Map.of(),
            null,
            identity
        );
        UsageRecord second = new UsageRecord(
            "b",
            Instant.parse("2026-11-23T10:10:00Z"),
            Instant.parse("2026-11-23T10:10:00Z"),
            UsageTypes.EXTERNAL_SOURCES_CPU,
            1,
            300,
            Map.of(),
            null,
            identity
        );
        assertThat(UsageReportingLogs.windowOf(List.of(first)), equalTo("2026-11-23T10:00:00Z/2026-11-23T10:05:00Z"));
        assertThat(UsageReportingLogs.windowOf(List.of(second, first)), equalTo("2026-11-23T10:00:00Z/2026-11-23T10:10:00Z"));
        assertThat(UsageReportingLogs.windowOf(List.of()), equalTo(UsageReportingLogs.NO_WINDOW));
    }

    public void testALossLineHasAllItsFieldsInOrder() {
        assertThat(
            UsageReportingLogs.loss(
                UsageReportingLogs.USAGE_LOST,
                "d-1",
                "es_esql_external_sources_cpu",
                "build_failed",
                2,
                4,
                UsageReportingLogs.window(Instant.parse("2026-11-23T10:00:00Z"), Instant.parse("2026-11-23T10:05:00Z")),
                List.of("a", "b"),
                "boom"
            ),
            equalTo(
                "usage-reporting usage-lost: deployment=\"d-1\" type=\"es_esql_external_sources_cpu\" "
                    + "reason=\"build_failed\" records=\"2\" "
                    + "quantity_ms=\"4\" window=\"2026-11-23T10:00:00Z/2026-11-23T10:05:00Z\" ids=\"a,b\" detail=\"boom\""
            )
        );
    }

    public void testAWindowlessLossHasNoWindow() {
        assertThat(UsageReportingLogs.NO_WINDOW, equalTo("n/a"));
    }

    public void testIdsAreCappedAndTheRestIsCounted() {
        assertThat(UsageReportingLogs.ids(List.of()), equalTo("none"));
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < UsageReportingLogs.MAX_IDS; i++) {
            ids.add("id-" + i);
        }
        assertThat(UsageReportingLogs.ids(ids), equalTo(String.join(",", ids)));
        ids.add("id-last");
        ids.add("id-after");
        assertThat(UsageReportingLogs.ids(ids), equalTo(String.join(",", ids.subList(0, UsageReportingLogs.MAX_IDS)) + ",+2 more"));
    }

    public void testControlCharactersAreCutAndLongValuesAreCapped() {
        assertThat(
            UsageReportingLogs.line(UsageReportingLogs.BATCH_HELD, "detail", "a\tb\u2028c\u0085d"),
            equalTo("usage-reporting batch-held: detail=\"a b c d\"")
        );
        String line = UsageReportingLogs.line(UsageReportingLogs.BATCH_HELD, "detail", "x".repeat(UsageReportingLogs.MAX_VALUE_CHARS + 50));
        assertThat(line, equalTo("usage-reporting batch-held: detail=\"" + "x".repeat(UsageReportingLogs.MAX_VALUE_CHARS) + "...\""));
    }

    /** A value that contains the start of a line cannot make a rule on that text match a line that is not one. */
    public void testAValueCannotImitateAnotherLine() {
        assertThat(
            UsageReportingLogs.line(UsageReportingLogs.BATCH_HELD, "detail", "x usage-reporting records-dropped: y"),
            equalTo("usage-reporting batch-held: detail=\"x usage-reporting_records-dropped: y\"")
        );
    }
}
