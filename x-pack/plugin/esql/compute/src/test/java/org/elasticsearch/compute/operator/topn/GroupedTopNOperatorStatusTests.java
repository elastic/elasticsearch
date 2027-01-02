/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.compute.spill.SpillStatusTests;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class GroupedTopNOperatorStatusTests extends AbstractWireSerializingTestCase<GroupedTopNOperatorStatus> {
    public static GroupedTopNOperatorStatus simple() {
        return new GroupedTopNOperatorStatus(100, 40, 10, 5, 2000, 123, 123, 111, 222);
    }

    public static String simpleToJson() {
        return """
            {
              "receive_nanos" : 100,
              "receive_time" : "100nanos",
              "emit_nanos" : 40,
              "emit_time" : "40nanos",
              "occupied_rows" : 10,
              "group_count" : 5,
              "ram_bytes_used" : 2000,
              "ram_used" : "1.9kb",
              "pages_received" : 123,
              "pages_emitted" : 123,
              "rows_received" : 111,
              "rows_emitted" : 222
            }""";
    }

    public void testToXContent() {
        assertThat(Strings.toString(simple(), true, true), equalTo(simpleToJson()));
    }

    public void testToXContentAfterASpill() {
        GroupedTopNOperatorStatus status = new GroupedTopNOperatorStatus(
            100,
            40,
            10,
            5,
            2000,
            123,
            123,
            111,
            222,
            50,
            2,
            new SpillStatus(1024, 512, 1, 7),
            false
        );
        assertThat(Strings.toString(status), equalTo("""
            {"receive_nanos":100,"emit_nanos":40,"occupied_rows":10,"group_count":5,"ram_bytes_used":2000,"ram_used":"1.9kb",\
            "pages_received":123,"pages_emitted":123,"rows_received":111,"rows_emitted":222,"rows_spilled":50,\
            "partitions_replayed":2,"spilled_bytes":1024,"spilled":"1kb","read_back_bytes":512,"read_back":"512b",\
            "spill_runs":1,"spill_nanos":7}"""));
    }

    public void testToXContentOfAResidentSortedStage() {
        GroupedTopNOperatorStatus status = new GroupedTopNOperatorStatus(
            100,
            40,
            10,
            5,
            2000,
            123,
            123,
            111,
            222,
            0,
            0,
            SpillStatus.NONE,
            true
        );
        assertThat(Strings.toString(status), equalTo("""
            {"receive_nanos":100,"emit_nanos":40,"occupied_rows":10,"group_count":5,"ram_bytes_used":2000,"ram_used":"1.9kb",\
            "pages_received":123,"pages_emitted":123,"rows_received":111,"rows_emitted":222,"sorted_output_resident":true}"""));
    }

    @Override
    protected Writeable.Reader<GroupedTopNOperatorStatus> instanceReader() {
        return GroupedTopNOperatorStatus::new;
    }

    @Override
    protected GroupedTopNOperatorStatus createTestInstance() {
        return new GroupedTopNOperatorStatus(
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeLong(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeInt(),
            randomBoolean() ? SpillStatus.NONE : SpillStatusTests.randomSpillStatus(),
            randomBoolean()
        );
    }

    @Override
    protected GroupedTopNOperatorStatus mutateInstance(GroupedTopNOperatorStatus instance) {
        long receiveNanos = instance.receiveNanos();
        long emitNanos = instance.emitNanos();
        int occupiedRows = instance.occupiedRows();
        int groupCount = instance.groupCount();
        long ramBytesUsed = instance.ramBytesUsed();
        int pagesReceived = instance.pagesReceived();
        int pagesEmitted = instance.pagesEmitted();
        long rowsReceived = instance.rowsReceived();
        long rowsEmitted = instance.rowsEmitted();
        long rowsSpilled = instance.rowsSpilled();
        int partitionsReplayed = instance.partitionsReplayed();
        SpillStatus spill = instance.spill();
        boolean sortedOutputResident = instance.sortedOutputResident();
        switch (between(0, 12)) {
            case 0:
                receiveNanos = randomValueOtherThan(receiveNanos, ESTestCase::randomNonNegativeLong);
                break;
            case 1:
                emitNanos = randomValueOtherThan(emitNanos, ESTestCase::randomNonNegativeLong);
                break;
            case 2:
                occupiedRows = randomValueOtherThan(occupiedRows, ESTestCase::randomNonNegativeInt);
                break;
            case 3:
                groupCount = randomValueOtherThan(groupCount, ESTestCase::randomNonNegativeInt);
                break;
            case 4:
                ramBytesUsed = randomValueOtherThan(ramBytesUsed, ESTestCase::randomNonNegativeLong);
                break;
            case 5:
                pagesReceived = randomValueOtherThan(pagesReceived, ESTestCase::randomNonNegativeInt);
                break;
            case 6:
                pagesEmitted = randomValueOtherThan(pagesEmitted, ESTestCase::randomNonNegativeInt);
                break;
            case 7:
                rowsReceived = randomValueOtherThan(rowsReceived, ESTestCase::randomNonNegativeLong);
                break;
            case 8:
                rowsEmitted = randomValueOtherThan(rowsEmitted, ESTestCase::randomNonNegativeLong);
                break;
            case 9:
                rowsSpilled = randomValueOtherThan(rowsSpilled, ESTestCase::randomNonNegativeLong);
                break;
            case 10:
                partitionsReplayed = randomValueOtherThan(partitionsReplayed, ESTestCase::randomNonNegativeInt);
                break;
            case 11:
                spill = randomValueOtherThan(spill, SpillStatusTests::randomSpillStatus);
                break;
            case 12:
                sortedOutputResident = sortedOutputResident == false;
                break;
            default:
                throw new IllegalArgumentException();
        }
        return new GroupedTopNOperatorStatus(
            receiveNanos,
            emitNanos,
            occupiedRows,
            groupCount,
            ramBytesUsed,
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted,
            rowsSpilled,
            partitionsReplayed,
            spill,
            sortedOutputResident
        );
    }
}
