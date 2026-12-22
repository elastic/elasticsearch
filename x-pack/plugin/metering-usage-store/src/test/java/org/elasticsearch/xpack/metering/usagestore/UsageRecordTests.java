/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.test.ESTestCase;

import java.time.Instant;

import static org.elasticsearch.xpack.metering.usagestore.StoreUsageAction.UsageRecord.Violation.EMPTY_ID;
import static org.elasticsearch.xpack.metering.usagestore.StoreUsageAction.UsageRecord.Violation.EMPTY_SUB_TYPE;
import static org.elasticsearch.xpack.metering.usagestore.StoreUsageAction.UsageRecord.Violation.ID_TOO_LONG;
import static org.elasticsearch.xpack.metering.usagestore.StoreUsageAction.UsageRecord.Violation.SUB_TYPE_TOO_LONG;
import static org.elasticsearch.xpack.metering.usagestore.StoreUsageAction.UsageRecord.Violation.TYPE_TOO_LONG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class UsageRecordTests extends ESTestCase {

    public void testAValidRecordHasNoViolation() {
        assertThat(record("workflows", "abc").violation(), nullValue());
        assertThat(new StoreUsageAction.UsageRecord("abc", Instant.EPOCH, "workflows", null, -1).violation(), nullValue());
        assertThat(new StoreUsageAction.UsageRecord("abc", Instant.EPOCH, "workflows", "managed", 1).violation(), nullValue());
    }

    public void testEmptyId() {
        assertThat(record("workflows", "").violation(), equalTo(EMPTY_ID));
    }

    public void testIdLength() {
        // the type isn't part of the id
        assertThat(record("workflows", "a".repeat(512)).violation(), nullValue());
        assertThat(record("workflows", "a".repeat(513)).violation(), equalTo(ID_TOO_LONG));
    }

    public void testTypeLength() {
        assertThat(record("a".repeat(32766), "x").violation(), nullValue());
        assertThat(record("a".repeat(32767), "x").violation(), equalTo(TYPE_TOO_LONG));
        // reported before the id, which at REST holds the type
        assertThat(record("a".repeat(32767), "a".repeat(513)).violation(), equalTo(TYPE_TOO_LONG));
    }

    /** A missing sub-type is no violation, an empty one is: absent means absent, never {@code ""}. */
    public void testEmptySubType() {
        assertThat(record("workflows", null, "x").violation(), nullValue());
        assertThat(record("workflows", "", "x").violation(), equalTo(EMPTY_SUB_TYPE));
    }

    public void testSubTypeLength() {
        assertThat(record("workflows", "a".repeat(32766), "x").violation(), nullValue());
        assertThat(record("workflows", "a".repeat(32767), "x").violation(), equalTo(SUB_TYPE_TOO_LONG));
        // the type is reported first, the id last
        assertThat(record("a".repeat(32767), "a".repeat(32767), "x").violation(), equalTo(TYPE_TOO_LONG));
        assertThat(record("workflows", "a".repeat(32767), "a".repeat(513)).violation(), equalTo(SUB_TYPE_TOO_LONG));
    }

    /** The REST rules don't apply to internal callers, but the characters do: any ASCII in the id, such as the separator. */
    public void testEmptyTypeAndControlCharactersInIdPassThrough() {
        assertThat(record("", "x").violation(), nullValue());
        assertThat(record("workflows", "workflows\u001Fid-1").violation(), nullValue());
        assertThat(record("workflows", "id-\u0000\n\u007F").violation(), nullValue());
    }

    /** A type or sub-type of anything but printable ASCII, or an id beyond ASCII, is a bug of the caller. */
    public void testOtherCharactersTripAnAssertion() {
        expectThrows(AssertionError.class, () -> record("workflows-€", "x").violation());
        expectThrows(AssertionError.class, () -> record("work\u001Fflows", "x").violation());
        expectThrows(AssertionError.class, () -> record("workflows\u007F", "x").violation());
        expectThrows(AssertionError.class, () -> record("workflows", "id-€").violation());
        expectThrows(AssertionError.class, () -> record("workflows", "id-\u0080").violation());
        expectThrows(AssertionError.class, () -> record("workflows", "id-\ud83d").violation());
        expectThrows(AssertionError.class, () -> record("workflows", "managed-€", "x").violation());
        expectThrows(AssertionError.class, () -> record("workflows", "man\u001Faged", "x").violation());
        expectThrows(AssertionError.class, () -> record("workflows", "managed\ude00", "x").violation());
    }

    private static StoreUsageAction.UsageRecord record(String type, String id) {
        return record(type, null, id);
    }

    private static StoreUsageAction.UsageRecord record(String type, String subType, String id) {
        return new StoreUsageAction.UsageRecord(id, Instant.EPOCH, type, subType, 1);
    }
}
