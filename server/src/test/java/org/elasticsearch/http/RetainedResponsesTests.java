/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http;

import org.apache.logging.log4j.Level;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.rest.FakeRestRequest;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;

public class RetainedResponsesTests extends ESTestCase {

    private final AtomicInteger channelCloses = new AtomicInteger();
    private final AtomicInteger limitExceeded = new AtomicInteger();

    private final HttpChannel channel = new FakeRestRequest.FakeHttpChannel(null) {
        @Override
        public void close() {
            channelCloses.incrementAndGet();
        }
    };

    public void testReservationsAddUpAndAreReleasedOnClose() {
        final RetainedResponses retainedResponses = new RetainedResponses(channel, () -> Long.MAX_VALUE, limitExceeded::incrementAndGet);
        final RetainedResponses.Reservation first = retainedResponses.newReservation();
        final RetainedResponses.Reservation second = retainedResponses.newReservation();

        first.add(10);
        second.add(5);
        first.add(1);
        assertThat(retainedResponses.retainedBytes(), equalTo(16L));

        first.close();
        assertThat(retainedResponses.retainedBytes(), equalTo(5L));
        second.close();
        assertThat(retainedResponses.retainedBytes(), equalTo(0L));
    }

    public void testClosingTwiceReleasesOnce() {
        final RetainedResponses retainedResponses = new RetainedResponses(channel, () -> Long.MAX_VALUE, limitExceeded::incrementAndGet);
        final RetainedResponses.Reservation first = retainedResponses.newReservation();
        final RetainedResponses.Reservation second = retainedResponses.newReservation();
        first.add(10);
        second.add(5);

        first.close();
        first.close();
        assertThat(retainedResponses.retainedBytes(), equalTo(5L));
        second.close();
    }

    public void testAddingAfterCloseIsIgnored() {
        final RetainedResponses retainedResponses = new RetainedResponses(channel, () -> Long.MAX_VALUE, limitExceeded::incrementAndGet);
        final RetainedResponses.Reservation reservation = retainedResponses.newReservation();
        reservation.add(10);
        reservation.close();

        reservation.add(10);
        assertThat(retainedResponses.retainedBytes(), equalTo(0L));
    }

    public void testChannelIsNotClosedAtTheLimit() {
        final long limit = between(1, 1000);
        final RetainedResponses retainedResponses = new RetainedResponses(channel, () -> limit, limitExceeded::incrementAndGet);
        final RetainedResponses.Reservation reservation = retainedResponses.newReservation();

        reservation.add(limit);

        assertThat(channelCloses.get(), equalTo(0));
        assertThat(limitExceeded.get(), equalTo(0));
    }

    public void testChannelIsClosedOnceWhenTheLimitIsExceeded() {
        final long limit = between(1, 1000);
        final RetainedResponses retainedResponses = new RetainedResponses(channel, () -> limit, limitExceeded::incrementAndGet);
        final RetainedResponses.Reservation first = retainedResponses.newReservation();
        final RetainedResponses.Reservation second = retainedResponses.newReservation();
        first.add(limit);

        try (var mockLog = MockLog.capture(RetainedResponses.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the connection is logged when it is closed",
                    RetainedResponses.class.getCanonicalName(),
                    Level.WARN,
                    "closing http channel [*] because the responses that it has not read yet retain ["
                        + (limit + 1)
                        + "] bytes, which is over the limit of ["
                        + limit
                        + "] bytes"
                )
            );
            second.add(1);
            mockLog.assertAllExpectationsMatched();
        }
        assertThat(channelCloses.get(), equalTo(1));
        assertThat(limitExceeded.get(), equalTo(1));

        // more of it does not close it again, nor does it count again
        first.add(between(1, 1000));
        second.add(between(1, 1000));
        assertThat(channelCloses.get(), equalTo(1));
        assertThat(limitExceeded.get(), equalTo(1));
    }

    public void testLimitIsReadOnEveryUse() {
        final AtomicLong limit = new AtomicLong(-1);
        final RetainedResponses retainedResponses = new RetainedResponses(channel, limit::get, limitExceeded::incrementAndGet);
        final RetainedResponses.Reservation reservation = retainedResponses.newReservation();

        // a negative limit means no limit
        reservation.add(1000);
        assertThat(channelCloses.get(), equalTo(0));

        limit.set(100);
        reservation.add(1);
        assertThat(channelCloses.get(), equalTo(1));
    }

    public void testUnlimitedNeverClosesAnything() {
        final RetainedResponses retainedResponses = RetainedResponses.unlimited();
        final RetainedResponses.Reservation reservation = retainedResponses.newReservation();

        reservation.add(Long.MAX_VALUE / 2);

        assertThat(retainedResponses.retainedBytes(), equalTo(Long.MAX_VALUE / 2));
        reservation.close();
        assertThat(retainedResponses.retainedBytes(), equalTo(0L));
    }
}
