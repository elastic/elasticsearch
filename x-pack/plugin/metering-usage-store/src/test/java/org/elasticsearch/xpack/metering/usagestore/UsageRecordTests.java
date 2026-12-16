/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.test.ESTestCase;

import java.time.Instant;

import static org.elasticsearch.xpack.metering.usagestore.UsageRecord.Violation.EMPTY_ID;
import static org.elasticsearch.xpack.metering.usagestore.UsageRecord.Violation.ID_TOO_LONG;
import static org.elasticsearch.xpack.metering.usagestore.UsageRecord.Violation.INVALID_ID;
import static org.elasticsearch.xpack.metering.usagestore.UsageRecord.Violation.INVALID_TYPE;
import static org.elasticsearch.xpack.metering.usagestore.UsageRecord.Violation.TYPE_TOO_LONG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class UsageRecordTests extends ESTestCase {

    public void testDocumentIdIsPrefixedWithTheTypeOnce() {
        assertThat(new UsageRecord("workflows", "abc", Instant.EPOCH, 1).documentId(), equalTo("workflows:abc"));
        assertThat(new UsageRecord("workflows", "workflows:abc", Instant.EPOCH, 1).documentId(), equalTo("workflows:abc"));
        assertThat(new UsageRecord("workflows", "workflowsabc", Instant.EPOCH, 1).documentId(), equalTo("workflows:workflowsabc"));
        assertThat(new UsageRecord("workflows", "workflows", Instant.EPOCH, 1).documentId(), equalTo("workflows:workflows"));
        assertThat(new UsageRecord("workflows", "agents:abc", Instant.EPOCH, 1).documentId(), equalTo("workflows:agents:abc"));
    }

    public void testAValidRecordHasNoViolation() {
        assertThat(record("workflows", "abc").violation(), nullValue());
        assertThat(new UsageRecord("workflows", "abc", Instant.EPOCH, -1).violation(), nullValue());
    }

    public void testEmptyId() {
        assertThat(record("workflows", "").violation(), equalTo(EMPTY_ID));
    }

    public void testIdLengthIncludesThePrefix() {
        // "t:" takes 2 of the 512 characters
        assertThat(record("t", "a".repeat(510)).violation(), nullValue());
        assertThat(record("t", "a".repeat(511)).violation(), equalTo(ID_TOO_LONG));
        // a prefix of the id itself isn't added again
        assertThat(record("t", "t:" + "a".repeat(510)).violation(), nullValue());
        assertThat(record("t", "t:" + "a".repeat(511)).violation(), equalTo(ID_TOO_LONG));
    }

    public void testTypeLength() {
        // fits a term, but no type this long fits the document id
        assertThat(record("a".repeat(32766), "x").violation(), equalTo(ID_TOO_LONG));
        assertThat(record("a".repeat(32767), "x").violation(), equalTo(TYPE_TOO_LONG));
    }

    public void testOnlyPrintableAscii() {
        assertThat(record("work-flows_1.0", " !~id:/").violation(), nullValue());
        for (String invalid : new String[] { "é", "€", "\uD83D\uDE00", "\uD83D", "\uDE00", "\t", "\n", "\u0000", "\u007F" }) {
            assertThat(invalid, record("workflows", "a" + invalid + "b").violation(), equalTo(INVALID_ID));
            assertThat(invalid, record("a" + invalid + "b", "x").violation(), equalTo(INVALID_TYPE));
        }
    }

    public void testTypeMustNotContainAColon() {
        assertThat(record("workflows", "sub:1").violation(), nullValue());
        assertThat(record("workflows:sub", "1").violation(), equalTo(INVALID_TYPE));
        assertThat(record(":", "1").violation(), equalTo(INVALID_TYPE));
    }

    private static UsageRecord record(String type, String id) {
        return new UsageRecord(type, id, Instant.EPOCH, 1);
    }
}
