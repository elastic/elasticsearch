/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.FilterStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.randomLiteral;
import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.hamcrest.Matchers.equalTo;

public class ShowExecSerializationTests extends AbstractPhysicalPlanSerializationTests<ShowExec> {
    public static ShowExec randomShowExec() {
        Source source = randomSource();
        List<Attribute> attributes = randomList(1, 10, () -> randomReferenceAttribute(true));
        List<List<Object>> values = randomValues(attributes);
        return new ShowExec(source, attributes, values);
    }

    private static List<List<Object>> randomValues(List<Attribute> attributes) {
        int size = between(0, 1000);
        List<List<Object>> result = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            List<Object> row = new ArrayList<>(attributes.size());
            for (Attribute a : attributes) {
                row.add(randomLiteral(a.dataType()).value());
            }
            result.add(row);
        }
        return result;
    }

    @Override
    protected ShowExec createTestInstance() {
        return randomShowExec();
    }

    @Override
    protected ShowExec mutateInstance(ShowExec instance) throws IOException {
        List<Attribute> attributes = instance.output();
        List<List<Object>> values = instance.values();
        if (randomBoolean()) {
            attributes = randomValueOtherThan(attributes, () -> randomList(1, 10, () -> randomReferenceAttribute(true)));
        }
        List<Attribute> finalAttributes = attributes;
        values = randomValueOtherThan(values, () -> randomValues(finalAttributes));
        return new ShowExec(instance.source(), attributes, values);
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    /**
     * A row count larger than the bytes actually on the wire is rejected before anything is allocated, rather than pre-sizing a
     * list of ~50M rows from a header alone.
     */
    public void testRejectsRowCountLargerThanRemainingBytes() throws IOException {
        List<Attribute> attributes = List.of(randomReferenceAttribute(true));
        BytesStreamOutput bytes = new BytesStreamOutput();
        PlanStreamOutput out = showExecPrefix(bytes, attributes);
        out.writeByte(StreamOutput.GENERIC_LIST_HEADER);
        out.writeVInt(50_000_000);
        expectThrows(EOFException.class, () -> readShowExec(streamOf(bytes)));
    }

    /**
     * A well-formed read charges the heap the decoded rows keep beyond the wire to the request breaker, and the stream returns it
     * once closed. Only the cell bytes are on the wire, so the charge plus those bytes is the heap the decoded rows take.
     */
    public void testChargesDecodedRowsToBreaker() throws IOException {
        int rows = between(1, 2000);
        int cellsPerRow = between(1, 20);
        int cellLength = between(1, 8);
        StreamInput in = craftShowExec(List.of(randomReferenceAttribute(true)), rows, cellsPerRow, cellLength);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        try (ChargingStreamInput charging = new ChargingStreamInput(in, breaker)) {
            List<List<Object>> values = readShowExec(charging).values();
            long cellBytesOnWire = (long) rows * cellsPerRow * cellLength;
            assertThat(breaker.getUsed() + cellBytesOnWire, equalTo(heapSize(values)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * {@link RamUsageTester} cannot see inside {@code java.util} collections: it sizes a list without its backing array. Size
     * each list as a list sized for exactly its items, and each cell with {@link RamUsageTester}.
     */
    private static long heapSize(List<List<Object>> values) {
        long bytes = listHeapSize(values);
        for (List<Object> row : values) {
            bytes += listHeapSize(row);
            for (Object cell : row) {
                bytes += RamUsageTester.ramUsed(cell);
            }
        }
        return bytes;
    }

    private static long listHeapSize(List<?> list) {
        return RamUsageEstimator.shallowSizeOf(list) + RamUsageEstimator.shallowSizeOf(new Object[list.size()]);
    }

    /**
     * Empty cells take a few wire bytes each but tens of heap bytes once decoded, which the message size limits do not bound.
     * Charging each row as it is read trips the breaker partway through: here ~1M single-cell rows (~4MB on the wire) against a
     * 1MB breaker.
     */
    public void testManyRowsTripBreaker() throws IOException {
        assertTripsBreaker(craftShowExec(List.of(randomReferenceAttribute(true)), 1_000_000, 1, 0));
    }

    /**
     * A generic list may declare any length, so a single row can hold ~1M cells whatever the attributes say. Charging each cell
     * as it is read trips the breaker partway through the row rather than once it is complete.
     */
    public void testWideRowTripsBreaker() throws IOException {
        assertTripsBreaker(craftShowExec(List.of(randomReferenceAttribute(true)), 1, 1_000_000, 0));
    }

    private void assertTripsBreaker(StreamInput in) throws IOException {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        try (ChargingStreamInput charging = new ChargingStreamInput(in, breaker)) {
            expectThrows(CircuitBreakingException.class, () -> readShowExec(charging));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Writes the bytes {@link StreamOutput#writeGenericValue} would for {@code rows} rows of {@code cellsPerRow}
     * {@code cellLength}-byte {@link BytesRef} cells, one row at a time, so a test can send a large or malformed payload without
     * building the object graph it describes.
     */
    private StreamInput craftShowExec(List<Attribute> attributes, int rows, int cellsPerRow, int cellLength) throws IOException {
        BytesStreamOutput bytes = new BytesStreamOutput();
        PlanStreamOutput out = showExecPrefix(bytes, attributes);
        BytesRef cell = new BytesRef(randomAlphaOfLength(cellLength));
        out.writeByte(StreamOutput.GENERIC_LIST_HEADER);
        out.writeVInt(rows);
        for (int r = 0; r < rows; r++) {
            out.writeByte(StreamOutput.GENERIC_LIST_HEADER);
            out.writeVInt(cellsPerRow);
            for (int c = 0; c < cellsPerRow; c++) {
                out.writeGenericValue(cell);
            }
        }
        return streamOf(bytes);
    }

    /**
     * Writes a ShowExec up to its {@code values}: the plan name, {@code source} and {@code attributes}.
     */
    private PlanStreamOutput showExecPrefix(BytesStreamOutput bytes, List<Attribute> attributes) throws IOException {
        PlanStreamOutput out = new PlanStreamOutput(bytes, configuration());
        out.writeString(ShowExec.ENTRY.name);
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteableCollection(attributes);
        return out;
    }

    private StreamInput streamOf(BytesStreamOutput bytes) throws IOException {
        return new NamedWriteableAwareStreamInput(bytes.bytes().streamInput(), getNamedWriteableRegistry());
    }

    private ShowExec readShowExec(StreamInput in) throws IOException {
        PlanStreamInput pin = new PlanStreamInput(
            in,
            getNamedWriteableRegistry(),
            configuration(),
            new SerializationTestUtils.TestNameIdMapper()
        );
        return (ShowExec) pin.readNamedWriteable(PhysicalPlan.class);
    }

    /**
     * A stream that charges {@link StreamInput#chargeDecodedBytes} to a real breaker, standing in for the inbound transport
     * stream ({@code DecodedRequestBytes}) so a unit test can see ShowExec's deserialization charge and trip the breaker.
     * Closing it returns what it charged to the breaker, as the real stream does once the request has responded.
     */
    private static class ChargingStreamInput extends FilterStreamInput {
        private final CircuitBreaker breaker;
        private long charged;

        ChargingStreamInput(StreamInput delegate, CircuitBreaker breaker) {
            super(delegate);
            this.breaker = breaker;
        }

        @Override
        public BooleanSupplier chargeDecodedBytes(long bytes, String label) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, label);
            charged += bytes;
            return () -> true;
        }

        @Override
        public void close() throws IOException {
            breaker.addWithoutBreaking(-charged, ChildMemoryCircuitBreaker.CATEGORY_PARSED_REQUEST);
            charged = 0;
            super.close();
        }
    }
}
