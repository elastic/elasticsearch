/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.eql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class EqlSourceOperatorStatusTests extends AbstractWireSerializingTestCase<EqlSourceOperatorStatus> {
    public void testToXContent() {
        EqlSourceOperatorStatus status = new EqlSourceOperatorStatus(
            "sequence",
            List.of("logs-*", "remote:logs-*"),
            10,
            true,
            new EqlSourceOperatorStatus.Search(3, 42, false, 1),
            12_000,
            1,
            6,
            null
        );
        assertThat(Strings.toString(status), equalTo("""
            {"mode":"sequence","indices":["logs-*","remote:logs-*"],"size":10,"field_caps_reused":true,\
            "search":{"matches":3,"took_millis":42,"timed_out":false,"shard_failures":1},\
            "process_nanos":12000,"pages_emitted":1,"rows_emitted":6}"""));
    }

    public void testToXContentBeforeTheSearchResponds() {
        EqlSourceOperatorStatus status = new EqlSourceOperatorStatus("event", List.of("logs"), 10, false, null, 0, 0, 0, null);
        assertThat(Strings.toString(status), equalTo("""
            {"mode":"event","indices":["logs"],"size":10,"field_caps_reused":false,\
            "process_nanos":0,"pages_emitted":0,"rows_emitted":0}"""));
    }

    public void testToXContentWithFailure() {
        EqlSourceOperatorStatus status = new EqlSourceOperatorStatus("event", List.of("logs"), 10, false, null, 0, 0, 0, "eql boom");
        assertThat(Strings.toString(status), equalTo("""
            {"mode":"event","indices":["logs"],"size":10,"field_caps_reused":false,\
            "process_nanos":0,"pages_emitted":0,"rows_emitted":0,"failure":"eql boom"}"""));
    }

    public void testHumanReadableTimes() {
        EqlSourceOperatorStatus.Search search = new EqlSourceOperatorStatus.Search(1, 1_500, false, 0);
        EqlSourceOperatorStatus status = new EqlSourceOperatorStatus("event", List.of("logs"), 10, false, search, 12_000, 1, 1, null);
        String rendered = Strings.toString(status, false, true);
        assertThat(rendered, containsString("\"process_time\":\"" + TimeValue.timeValueNanos(12_000) + "\""));
        assertThat(rendered, containsString("\"took_time\":\"" + TimeValue.timeValueMillis(1_500) + "\""));
    }

    public void testOnlyRowsCountInTheResponseTotals() {
        EqlSourceOperatorStatus status = new EqlSourceOperatorStatus("event", List.of("logs"), 10, false, null, 0, 1, 6, null);
        assertThat(status.rowsEmitted(), equalTo(6L));
        assertThat(status.documentsFound(), equalTo(0L));
    }

    public void testAProfileForAnOlderNodeLeavesTheStatusOut() throws IOException {
        OperatorStatus operator = new OperatorStatus("EqlSourceOperator[mode=EVENT, indices=logs]", createTestInstance());
        TransportVersion older = TransportVersionUtils.getPreviousVersion(EqlSourceOperatorStatus.ESQL_EQL_SOURCE_OPERATOR_STATUS);
        NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of(EqlSourceOperatorStatus.ENTRY));

        OperatorStatus copy = copyWriteable(operator, registry, OperatorStatus::readFrom, older);
        assertThat(copy.operator(), equalTo(operator.operator()));
        assertThat(copy.status(), nullValue());
    }

    @Override
    protected Writeable.Reader<EqlSourceOperatorStatus> instanceReader() {
        return EqlSourceOperatorStatus::new;
    }

    @Override
    protected EqlSourceOperatorStatus createTestInstance() {
        return new EqlSourceOperatorStatus(
            randomMode(),
            randomList(0, 3, () -> randomAlphaOfLength(5)),
            randomNonNegativeInt(),
            randomBoolean(),
            randomBoolean() ? randomSearch() : null,
            randomNonNegativeLong(),
            randomNonNegativeInt(),
            randomNonNegativeLong(),
            randomBoolean() ? randomAlphaOfLength(8) : null
        );
    }

    @Override
    protected EqlSourceOperatorStatus mutateInstance(EqlSourceOperatorStatus instance) {
        String mode = instance.mode();
        List<String> indices = instance.indices();
        int size = instance.size();
        boolean fieldCapsReused = instance.fieldCapsReused();
        EqlSourceOperatorStatus.Search search = instance.search();
        long processNanos = instance.processNanos();
        int pagesEmitted = instance.pagesEmitted();
        long rowsEmitted = instance.rowsEmitted();
        String failure = instance.failure();
        switch (between(0, 8)) {
            case 0 -> mode = randomValueOtherThan(mode, EqlSourceOperatorStatusTests::randomMode);
            case 1 -> {
                indices = new ArrayList<>(indices);
                indices.add(randomAlphaOfLength(6));
            }
            case 2 -> size = randomValueOtherThan(size, ESTestCase::randomNonNegativeInt);
            case 3 -> fieldCapsReused = fieldCapsReused == false;
            case 4 -> search = randomValueOtherThan(search, () -> randomBoolean() ? randomSearch() : null);
            case 5 -> processNanos = randomValueOtherThan(processNanos, ESTestCase::randomNonNegativeLong);
            case 6 -> pagesEmitted = randomValueOtherThan(pagesEmitted, ESTestCase::randomNonNegativeInt);
            case 7 -> rowsEmitted = randomValueOtherThan(rowsEmitted, ESTestCase::randomNonNegativeLong);
            case 8 -> failure = randomValueOtherThan(failure, () -> randomBoolean() ? randomAlphaOfLength(8) : null);
            default -> throw new IllegalArgumentException();
        }
        return new EqlSourceOperatorStatus(mode, indices, size, fieldCapsReused, search, processNanos, pagesEmitted, rowsEmitted, failure);
    }

    private static String randomMode() {
        return EqlSourceOperatorStatus.modeName(randomFrom(EqlRelation.Mode.values()));
    }

    private static EqlSourceOperatorStatus.Search randomSearch() {
        return new EqlSourceOperatorStatus.Search(
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomBoolean(),
            randomNonNegativeInt()
        );
    }
}
