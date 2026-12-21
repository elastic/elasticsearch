/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.transport;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.test.ESTestCase;

import java.time.LocalDate;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class GetUsageTotalsRequestTests extends ESTestCase {

    private static final LocalDate DAY = LocalDate.of(2027, 1, 1);

    public void testEitherEndOfTheRangeIsOptional() {
        assertThat(new GetUsageTotalsAction.Request(null, null).validate(), nullValue());
        assertThat(new GetUsageTotalsAction.Request(DAY, null).validate(), nullValue());
        assertThat(new GetUsageTotalsAction.Request(null, DAY).validate(), nullValue());
    }

    /** The range is {@code [since, until)}: the smallest is a single day. */
    public void testASingleDayIsValid() {
        assertThat(new GetUsageTotalsAction.Request(DAY, DAY.plusDays(1)).validate(), nullValue());
    }

    /** An {@code until} at or before {@code since} names no day at all. */
    public void testUntilMustBeAfterSince() {
        for (LocalDate until : new LocalDate[] { DAY, DAY.minusDays(1), DAY.minusYears(1) }) {
            ActionRequestValidationException e = new GetUsageTotalsAction.Request(DAY, until).validate();
            assertThat(e, notNullValue());
            assertThat(e.validationErrors(), contains("[until] must be after [since]"));
        }
    }
}
