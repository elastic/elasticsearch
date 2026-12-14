/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus;

import org.apache.http.NameValuePair;
import org.apache.http.message.BasicNameValuePair;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xpack.prometheus.proto.RemoteWrite;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * The series, label and metadata endpoints read metrics with {@code METRICS_INFO} and {@code TS_INFO}, whose time range
 * {@code esql.query.metrics_info_max_time_range} limits. The time range that counts is the one that the endpoint asks for,
 * which it sets with a filter on {@code @timestamp} in its plan.
 */
public class PrometheusTimeRangeLimitRestIT extends AbstractPrometheusRestIT {

    private static final String LIMIT_SETTING = "esql.query.metrics_info_max_time_range";
    private static final String OLDER_METRIC = "limit_older_metric";
    private static final String RECENT_METRIC = "limit_recent_metric";
    private static final String HISTORICAL_METRIC = "limit_historical_metric";
    private Instant now;
    private Instant threeHoursAgo;

    @Before
    public void ingestAndLimit() throws IOException {
        now = Instant.now();
        threeHoursAgo = now.minus(3, ChronoUnit.HOURS);
        // Start from a new backing index, whose time range is set below to include the older sample
        wipeDefaultStream();
        ingestTestData(
            RemoteWrite.WriteRequest.newBuilder()
                .addTimeseries(singleSampleSeries(OLDER_METRIC, threeHoursAgo))
                .addTimeseries(singleSampleSeries(RECENT_METRIC, now))
                .build(),
            threeHoursAgo
        );
        updateClusterSettings(Settings.builder().put(LIMIT_SETTING, "1h").build());
    }

    @After
    public void resetLimit() throws IOException {
        updateClusterSettings(Settings.builder().putNull(LIMIT_SETTING).build());
    }

    /**
     * A time range no wider than the limit is read in full, however far back it is. These requests fail on any warning.
     */
    public void testPastRangeWithinTheLimitIsReadInFull() throws Exception {
        NameValuePair start = time("start", threeHoursAgo.minus(5, ChronoUnit.MINUTES));
        NameValuePair end = time("end", threeHoursAgo.plus(5, ChronoUnit.MINUTES));

        ObjectPath series = ObjectPath.createFromResponse(client().performRequest(seriesRequest(start, end)));
        assertThat(metricNames(series), contains(OLDER_METRIC));
        assertThat(series.evaluate("warnings"), nullValue());

        ObjectPath names = ObjectPath.createFromResponse(client().performRequest(metricNamesRequest(start, end)));
        List<String> values = names.evaluate("data");
        assertThat(values, hasItem(OLDER_METRIC));
        assertThat(values, not(hasItem(RECENT_METRIC)));
        assertThat(names.evaluate("warnings"), nullValue());
    }

    /**
     * The limit is on how wide the time range is, not on how old it is: with a limit of a day, a short time range that is
     * days old is read in full. These requests fail on any warning.
     */
    public void testRangeOlderThanADayIsReadInFull() throws Exception {
        updateClusterSettings(Settings.builder().put(LIMIT_SETTING, "1d").build());
        Instant threeDaysAgo = now.minus(3, ChronoUnit.DAYS);
        // A new backing index again, whose time range includes a sample that old
        wipeDefaultStream();
        ingestTestData(
            RemoteWrite.WriteRequest.newBuilder().addTimeseries(singleSampleSeries(HISTORICAL_METRIC, threeDaysAgo)).build(),
            threeDaysAgo
        );
        NameValuePair start = time("start", threeDaysAgo.minus(5, ChronoUnit.MINUTES));
        NameValuePair end = time("end", threeDaysAgo.plus(5, ChronoUnit.MINUTES));

        Request seriesRequest = prometheusReadRequest(
            "/_prometheus/api/v1/series",
            new BasicNameValuePair("match[]", HISTORICAL_METRIC),
            start,
            end
        );
        ObjectPath series = ObjectPath.createFromResponse(client().performRequest(seriesRequest));
        assertThat(metricNames(series), contains(HISTORICAL_METRIC));
        assertThat(series.evaluate("warnings"), nullValue());

        ObjectPath names = ObjectPath.createFromResponse(client().performRequest(metricNamesRequest(start, end)));
        List<String> values = names.evaluate("data");
        assertThat(values, hasItem(HISTORICAL_METRIC));
        assertThat(names.evaluate("warnings"), nullValue());
    }

    /**
     * A wider time range is narrowed to its most recent part, which the response says.
     */
    public void testRangeWiderThanTheLimitReadsItsMostRecentPart() throws Exception {
        NameValuePair start = time("start", now.minus(7, ChronoUnit.DAYS));
        NameValuePair end = time("end", now.plusSeconds(60));

        ObjectPath series = assertNarrowed(seriesRequest(start, end), "series are");
        assertThat(metricNames(series), contains(RECENT_METRIC));

        ObjectPath names = assertNarrowed(metricNamesRequest(start, end), "label values are");
        List<String> values = names.evaluate("data");
        assertThat(values, hasItem(RECENT_METRIC));
        assertThat(values, not(hasItem(OLDER_METRIC)));

        assertNarrowed(prometheusReadRequest("/_prometheus/api/v1/labels", start, end), "label names are");
    }

    /**
     * The metadata endpoint looks back 24 hours, so a lower limit shortens its lookback.
     */
    public void testLimitShortensMetadataLookback() throws Exception {
        ObjectPath metadata = assertNarrowed(prometheusGetRequest("/_prometheus/api/v1/metadata", readApiKey), "metric metadata is");
        Map<String, Object> data = metadata.evaluate("data");
        assertThat(data, hasKey(RECENT_METRIC));
        assertThat(data, not(hasKey(OLDER_METRIC)));
    }

    /**
     * The warning names what the endpoint returns, rather than the ES|QL commands that read it and that the request never
     * named. It is in the response body and in the {@code Warning} HTTP header.
     *
     * @param results what the endpoint returns, as the warning starts with it
     */
    private ObjectPath assertNarrowed(Request request, String results) throws IOException {
        String warning = results + " limited to the most recent [1h] of the time range";
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        Response response = client().performRequest(request);
        assertThat(response.getWarnings(), hasItem(warning));
        assertThat(response.getWarnings(), not(hasItem(containsString("METRICS_INFO"))));
        ObjectPath body = ObjectPath.createFromResponse(response);
        List<String> warnings = body.evaluate("warnings");
        assertThat(warnings, contains(warning));
        return body;
    }

    private Request seriesRequest(NameValuePair start, NameValuePair end) {
        return prometheusReadRequest(
            "/_prometheus/api/v1/series",
            new BasicNameValuePair("match[]", OLDER_METRIC),
            new BasicNameValuePair("match[]", RECENT_METRIC),
            start,
            end
        );
    }

    private Request metricNamesRequest(NameValuePair start, NameValuePair end) {
        // The label values endpoint only takes GET, unlike the series and label names ones
        return prometheusGetRequest("/_prometheus/api/v1/label/__name__/values", readApiKey, start, end);
    }

    private static List<String> metricNames(ObjectPath series) throws IOException {
        List<Map<String, String>> data = series.evaluate("data");
        return data.stream().map(labels -> labels.get("__name__")).toList();
    }

    private static NameValuePair time(String name, Instant instant) {
        return new BasicNameValuePair(name, String.valueOf(instant.getEpochSecond()));
    }

    private static RemoteWrite.TimeSeries singleSampleSeries(String metricName, Instant at) {
        return RemoteWrite.TimeSeries.newBuilder()
            .addLabels(label("__name__", metricName))
            .addLabels(label("job", "test"))
            .addSamples(sample(1.0, at.toEpochMilli()))
            .build();
    }
}
