/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.PageDocument;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Request;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction.Response;

import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class TransportReadStreamPagesActionRequestTests extends ESTestCase {

    public void testValid() {
        assertThat(fromSeq("r", 0).validate(), nullValue());
        assertThat(fromRow("r", 0, TimeValue.ZERO).validate(), nullValue());
    }

    public void testInvalid() {
        // seq -1 is the metadata document, not a page
        assertInvalid(fromSeq("r", -1), "[fromSeq] or [fromRow] must be at least 0");
        assertInvalid(fromRow("r", -5, TimeValue.ZERO), "got [-1] and [-5]");
        assertInvalid(fromSeq("r", randomIntBetween(Integer.MIN_VALUE, -2)), "[fromSeq]");
    }

    public void testWaitTimeoutBounds() {
        assertThat(fromRow("r", 0, Request.MAX_WAIT_TIMEOUT).validate(), nullValue());
        assertInvalid(fromRow("r", 0, TimeValue.timeValueMillis(Request.MAX_WAIT_TIMEOUT.millis() + 1)), "[waitTimeout]");
        assertInvalid(fromRow("r", 0, TimeValue.MINUS_ONE), "[waitTimeout]");
    }

    public void testWaitRequiresRefresh() {
        TimeValue wait = TimeValue.timeValueMillis(randomLongBetween(1, Request.MAX_WAIT_TIMEOUT.millis()));
        assertInvalid(Request.fromRow("r", 0, DEFAULT_MAX_BATCH_ROWS, DEFAULT_MAX_BATCH_BYTES, wait, false), "[refreshIfEmpty]");
        assertInvalid(Request.fromSeq("r", 0, DEFAULT_MAX_BATCH_ROWS, DEFAULT_MAX_BATCH_BYTES, wait, false), "[refreshIfEmpty]");
        assertThat(Request.fromSeq("r", 0, DEFAULT_MAX_BATCH_ROWS, DEFAULT_MAX_BATCH_BYTES, TimeValue.ZERO, false).validate(), nullValue());
    }

    public void testRequestRoundTrip() throws IOException {
        String streamId = randomAlphaOfLength(8);
        TimeValue waitTimeout = TimeValue.timeValueMillis(randomLongBetween(0, Request.MAX_WAIT_TIMEOUT.millis()));
        boolean refreshIfEmpty = randomBoolean();
        Request request = randomBoolean()
            ? Request.fromSeq(
                streamId,
                randomIntBetween(-1, Integer.MAX_VALUE),
                DEFAULT_MAX_BATCH_ROWS,
                DEFAULT_MAX_BATCH_BYTES,
                waitTimeout,
                refreshIfEmpty
            )
            : Request.fromRow(
                streamId,
                randomLongBetween(-1, Long.MAX_VALUE),
                DEFAULT_MAX_BATCH_ROWS,
                DEFAULT_MAX_BATCH_BYTES,
                waitTimeout,
                refreshIfEmpty
            );
        Request copy = copyWriteable(request, new NamedWriteableRegistry(List.of()), Request::new);
        assertThat(copy.waitTimeout(), equalTo(request.waitTimeout()));
        assertThat(copy.refreshIfEmpty(), equalTo(refreshIfEmpty));
        assertThat(copy.streamId(), equalTo(request.streamId()));
        assertThat(copy.fromSeq(), equalTo(request.fromSeq()));
        assertThat(copy.fromRow(), equalTo(request.fromRow()));
        assertThat(copy.maxRows(), equalTo(request.maxRows()));
        assertThat(copy.maxBytes(), equalTo(request.maxBytes()));
    }

    public void testRequestRoundTripWithoutWaitTimeoutSupport() throws IOException {
        Request request = fromRow(
            randomAlphaOfLength(8),
            randomLongBetween(-1, Long.MAX_VALUE),
            TimeValue.timeValueSeconds(between(1, 60))
        );
        Request copy = copyWriteable(
            request,
            new NamedWriteableRegistry(List.of()),
            Request::new,
            TransportVersionUtils.randomVersionNotSupporting(Request.ESQL_STREAM_READ_WAIT_TIMEOUT)
        );
        assertThat(copy.waitTimeout(), equalTo(TimeValue.ZERO));
        assertThat(copy.refreshIfEmpty(), equalTo(false));
        assertThat(copy.streamId(), equalTo(request.streamId()));
        assertThat(copy.fromSeq(), equalTo(request.fromSeq()));
        assertThat(copy.fromRow(), equalTo(request.fromRow()));
        assertThat(copy.maxRows(), equalTo(request.maxRows()));
        assertThat(copy.maxBytes(), equalTo(request.maxBytes()));
    }

    /**
     * A response read from another node holds its pages as they were written, charged to the breaker of the reading node until it
     * is released.
     */
    public void testResponseRoundTripChargesBreaker() throws IOException {
        List<PageDocument> pages = IntStream.range(0, between(0, 5)).mapToObj(i -> randomPage(between(0, 1024))).toList();
        long bytes = pages.stream().mapToLong(page -> page.bytes().length()).sum();
        boolean ended = randomBoolean();
        Response response = new Response(pages, ended, () -> {});
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        Response copy;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            response.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                copy = new Response(in, breaker);
            }
        } finally {
            response.decRef();
        }
        assertThat(copy.resultEnded(), equalTo(ended));
        assertThat(copy.pages(), equalTo(pages));
        assertThat(breaker.getUsed(), equalTo(bytes));
        copy.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Pages that trip the breaker of the reading node fail the read there, holding nothing, instead of being read again from
     * another copy.
     */
    public void testResponseThatTripsBreakerFailsRead() throws IOException {
        List<PageDocument> pages = IntStream.range(0, between(1, 5)).mapToObj(i -> randomPage(between(1, 1024))).toList();
        long bytes = pages.stream().mapToLong(page -> page.bytes().length()).sum();
        boolean ended = randomBoolean();
        Response response = new Response(pages, ended, () -> {});
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(between(0, (int) bytes - 1)));
        Response copy;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            response.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                copy = new Response(in, breaker);
            }
        } finally {
            response.decRef();
        }
        assertThat(copy.pages(), empty());
        assertThat(copy.resultEnded(), equalTo(ended));
        assertThat(breaker.getUsed(), equalTo(0L));
        PlainActionFuture<Response> future = new PlainActionFuture<>();
        TransportReadStreamPagesAction.failOnTrip(future).onResponse(copy);
        expectThrows(CircuitBreakingException.class, future::actionGet);
        copy.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static PageDocument randomPage(int bytes) {
        return new PageDocument(
            between(0, 100),
            randomNonNegativeLong(),
            between(1, 100),
            TransportVersionUtils.randomVersion(),
            new BytesArray(randomByteArrayOfLength(bytes))
        );
    }

    private static void assertInvalid(Request request, String message) {
        assertThat(request.validate().getMessage(), containsString(message));
    }

    public static final int DEFAULT_MAX_BATCH_ROWS = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING.getDefault(
        Settings.EMPTY
    );

    public static final long DEFAULT_MAX_BATCH_BYTES = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_BYTES_SETTING.getDefault(
        Settings.EMPTY
    ).getBytes();

    public static Request fromSeq(String streamId, int fromSeq) {
        return Request.fromSeq(streamId, fromSeq, DEFAULT_MAX_BATCH_ROWS, DEFAULT_MAX_BATCH_BYTES, TimeValue.ZERO, true);
    }

    public static Request fromRow(String streamId, long fromRow, TimeValue waitTimeout) {
        return Request.fromRow(streamId, fromRow, DEFAULT_MAX_BATCH_ROWS, DEFAULT_MAX_BATCH_BYTES, waitTimeout, true);
    }
}
