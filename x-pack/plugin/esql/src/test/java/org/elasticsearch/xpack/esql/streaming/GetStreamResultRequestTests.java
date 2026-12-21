/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlStreamListener;
import org.elasticsearch.xpack.esql.action.EsqlStreamSubscription;
import org.elasticsearch.xpack.esql.action.StreamHeader;
import org.elasticsearch.xpack.esql.action.StreamedQueryStats;

import java.util.List;

import static org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest.DEFAULT_WAIT_TIMEOUT;
import static org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest.MAX_WAIT_TIMEOUT;
import static org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest.NO_LIMIT;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests the parameters of {@link GetStreamResultRequest}: what is accepted, what is rejected, and the values derived from them.
 * The request runs on the node that receives it and is never sent to another node, so there is no wire serialization test.
 */
public class GetStreamResultRequestTests extends ESTestCase {

    private static final EsqlStreamListener NOOP_LISTENER = new EsqlStreamListener() {
        @Override
        public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {}

        @Override
        public void onNext(StreamedQueryStats stats, Page page) {}

        @Override
        public void onComplete(StreamFooter footer) {}

        @Override
        public void onError(StreamFooter footer, Throwable throwable) {}
    };

    private static GetStreamResultRequest request(long maxRows, long maxBytes) {
        return new GetStreamResultRequest("id", 0, maxRows, maxBytes, null, null);
    }

    // ---- construction ----

    public void testDefaults() {
        GetStreamResultRequest request = request(NO_LIMIT, NO_LIMIT);
        assertThat(request.offset(), equalTo(0L));
        assertThat(request.hasRowLimit(), equalTo(false));
        assertThat(request.hasByteLimit(), equalTo(false));
        assertThat(request.statusOnly(), equalTo(false));
        assertThat(request.waitTimeout(), equalTo(DEFAULT_WAIT_TIMEOUT));
        assertThat(request.keepAlive(), nullValue());
    }

    public void testKeepAlive() {
        TimeValue keepAlive = TimeValue.timeValueMillis(randomLongBetween(1, TimeValue.timeValueDays(30).millis()));
        assertThat(new GetStreamResultRequest("id", 0, NO_LIMIT, NO_LIMIT, null, keepAlive).keepAlive(), equalTo(keepAlive));
        assertThat(new GetStreamResultRequest("id", 0, NO_LIMIT, NO_LIMIT, null, null).keepAlive(), nullValue());
    }

    public void testValidValues() {
        long offset = randomLongBetween(0, 1_000_000);
        long maxRows = randomLongBetween(1, 1_000_000);
        long maxBytes = randomLongBetween(1, 1_000_000);
        TimeValue wait = TimeValue.timeValueMillis(randomLongBetween(1, 10_000));
        GetStreamResultRequest request = new GetStreamResultRequest("id", offset, maxRows, maxBytes, wait, null);
        assertThat(request.streamId(), equalTo("id"));
        assertThat(request.offset(), equalTo(offset));
        assertThat(request.maxRows(), equalTo(maxRows));
        assertThat(request.maxBytes(), equalTo(maxBytes));
        assertThat(request.hasRowLimit(), equalTo(true));
        assertThat(request.hasByteLimit(), equalTo(true));
        assertThat(request.waitTimeout(), equalTo(wait));
        assertThat(request.statusOnly(), equalTo(false));
    }

    // ---- the result stream listener ----

    public void testWithStreamListenerKeepsEveryOtherField() {
        TimeValue wait = TimeValue.timeValueMillis(randomLongBetween(1, 10_000));
        TimeValue keepAlive = randomBoolean() ? null : TimeValue.timeValueMinutes(randomIntBetween(1, 600));
        GetStreamResultRequest original = new GetStreamResultRequest("id", 5, 10, 20, wait, keepAlive);

        GetStreamResultRequest withListener = original.withStreamListener(NOOP_LISTENER);

        assertThat(withListener.streamSubscriber(), notNullValue());
        assertThat(withListener.streamId(), equalTo("id"));
        assertThat(withListener.offset(), equalTo(5L));
        assertThat(withListener.maxRows(), equalTo(10L));
        assertThat(withListener.maxBytes(), equalTo(20L));
        assertThat(withListener.waitTimeout(), equalTo(wait));
        assertThat(withListener.keepAlive(), equalTo(keepAlive));
        assertThat("the original is not changed", original.streamSubscriber(), nullValue());
    }

    public void testTheListenerIsNotPartOfEquality() {
        GetStreamResultRequest plain = new GetStreamResultRequest("id", 5, 10, 20, null, null);
        GetStreamResultRequest withListener = plain.withStreamListener(NOOP_LISTENER);

        assertThat(withListener, equalTo(plain));
        assertThat(withListener.hashCode(), equalTo(plain.hashCode()));
    }

    public void testKeepAliveIsPartOfEquality() {
        GetStreamResultRequest plain = new GetStreamResultRequest("id", 5, 10, 20, null, null);
        GetStreamResultRequest oneHour = new GetStreamResultRequest("id", 5, 10, 20, null, TimeValue.timeValueHours(1));

        assertThat(oneHour, not(equalTo(plain)));
        assertThat(oneHour, equalTo(new GetStreamResultRequest("id", 5, 10, 20, null, TimeValue.timeValueHours(1))));
        assertThat(oneHour.hashCode(), equalTo(new GetStreamResultRequest("id", 5, 10, 20, null, TimeValue.timeValueHours(1)).hashCode()));
        assertThat(oneHour, not(equalTo(new GetStreamResultRequest("id", 5, 10, 20, null, TimeValue.timeValueHours(2)))));
    }

    // ---- rejected values ----

    public void testKeepAliveThatIsNotPositiveIsRejected() {
        for (TimeValue notPositive : List.of(TimeValue.ZERO, TimeValue.MINUS_ONE)) {
            expectThrows(
                IllegalArgumentException.class,
                containsString("[keep_alive] must be greater than 0 but was [" + notPositive + "]"),
                () -> new GetStreamResultRequest("id", 0, 1, 1, null, notPositive)
            );
        }
    }

    public void testNegativeOffsetIsRejected() {
        expectThrows(
            IllegalArgumentException.class,
            containsString("[offset]"),
            () -> new GetStreamResultRequest("id", -1, NO_LIMIT, NO_LIMIT, null, null)
        );
    }

    /** {@link GetStreamResultRequest#NO_LIMIT} (-1) is the only negative limit allowed, as the marker for "not provided". */
    public void testNegativeLimitsOtherThanNoLimitAreRejected() {
        long negative = randomLongBetween(Long.MIN_VALUE, -2);
        expectThrows(IllegalArgumentException.class, containsString("[max_rows]"), () -> request(negative, NO_LIMIT));
        expectThrows(IllegalArgumentException.class, containsString("[max_bytes]"), () -> request(NO_LIMIT, negative));
    }

    public void testNegativeWaitTimeoutIsRejected() {
        expectThrows(
            IllegalArgumentException.class,
            containsString("[wait_timeout] must be greater than or equal to 0"),
            () -> new GetStreamResultRequest("id", 0, 1, 1, TimeValue.MINUS_ONE, null)
        );
    }

    public void testWaitTimeoutUpperLimit() {
        GetStreamResultRequest atLimit = new GetStreamResultRequest("id", 0, 1, 1, MAX_WAIT_TIMEOUT, null);
        assertThat(atLimit.waitTimeout(), equalTo(MAX_WAIT_TIMEOUT));

        TimeValue tooLong = TimeValue.timeValueMillis(MAX_WAIT_TIMEOUT.millis() + 1);
        expectThrows(
            IllegalArgumentException.class,
            containsString("[wait_timeout] must be less than or equal to [5m]"),
            () -> new GetStreamResultRequest("id", 0, 1, 1, tooLong, null)
        );
    }

    // ---- derived values ----

    /** A zero row limit or a zero byte limit, alone or together, asks for the status only. */
    public void testStatusOnly() {
        assertThat(request(0, NO_LIMIT).statusOnly(), equalTo(true));
        assertThat(request(NO_LIMIT, 0).statusOnly(), equalTo(true));
        assertThat(request(0, 0).statusOnly(), equalTo(true));
        assertThat(request(1, 1).statusOnly(), equalTo(false));
        assertThat(request(NO_LIMIT, NO_LIMIT).statusOnly(), equalTo(false));
    }

    // ---- validate() and serialization ----

    public void testValidateRequiresId() {
        assertThat(new GetStreamResultRequest("id", 0, 1, 1, null, null).validate(), nullValue());
        for (String missing : new String[] { null, "" }) {
            ActionRequestValidationException e = new GetStreamResultRequest(missing, 0, 1, 1, null, null).validate();
            assertThat(e, notNullValue());
            assertThat(e.getMessage(), containsString("id is required"));
        }
    }

    /** {@code TransportAction.localOnly()} is an assertion, as for the other local-only requests. */
    public void testWriteToIsNotSupported() {
        expectThrows(AssertionError.class, () -> new GetStreamResultRequest("id", 0, 1, 1, null, null).writeTo(null));
    }
}
