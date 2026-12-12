/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils.TestNameIdMapper;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpandSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.elasticsearch.xpack.esql.plan.logical.NestedExpandSerializationTests.analyzedExpand;
import static org.elasticsearch.xpack.esql.plan.logical.NestedExpandSerializationTests.randomCollection;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

public class NestedExpandExecSerializationTests extends AbstractPhysicalPlanSerializationTests<NestedExpandExec> {
    @Override
    protected NestedExpandExec createTestInstance() {
        Source source = randomSource();
        PhysicalPlan child = randomChild(0);
        int size = between(0, 3);
        return new NestedExpandExec(
            source,
            child,
            randomAlphaOfLength(5),
            randomExpanded(size),
            randomPaths(size),
            randomCollection(),
            null
        );
    }

    @Override
    protected NestedExpandExec mutateInstance(NestedExpandExec instance) throws IOException {
        PhysicalPlan child = instance.child();
        String path = instance.path();
        List<Attribute> expanded = instance.expanded();
        List<String> paths = instance.paths();
        Attribute collection = instance.collection();
        int size = paths.size();
        switch (size == 0 ? randomFrom(0, 1, 2, 5) : between(0, 5)) {
            case 0 -> child = randomValueOtherThan(child, () -> randomChild(0));
            case 1 -> path = randomValueOtherThan(path, () -> randomAlphaOfLength(5));
            case 2 -> {
                expanded = randomExpanded(size + 1);
                paths = randomPaths(size + 1);
            }
            case 3 -> expanded = randomValueOtherThan(expanded, () -> randomExpanded(size));
            case 4 -> paths = randomValueOtherThan(paths, () -> randomPaths(size));
            case 5 -> collection = randomValueOtherThan(collection, NestedExpandSerializationTests::randomCollection);
            default -> throw new UnsupportedOperationException();
        }
        return new NestedExpandExec(instance.source(), child, path, expanded, paths, collection, null);
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    public void testWriteToRefusesNodesWithoutNestedExpand() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersionUtils.randomVersionNotSupporting(NestedExpand.VERSION));
            IOException e = expectThrows(IOException.class, () -> createTestInstance().writeTo(out));
            assertThat(e.getMessage(), containsString("NESTED_EXPAND requires nested expansion transport support"));
        }
    }

    public void testEstimatedRowSizeIsNotSent() throws IOException {
        PhysicalPlan child = randomChild(0);
        Attribute collection = randomCollection();
        NestedExpandExec instance = new NestedExpandExec(Source.EMPTY, child, "items", List.of(), List.of(), collection, between(1, 1000));

        NestedExpandExec copy = copyInstance(instance);

        assertThat(copy, equalTo(new NestedExpandExec(Source.EMPTY, child, "items", List.of(), List.of(), collection, null)));
    }

    public void testRoundTripsWithAndWithoutACollection() throws IOException {
        NestedExpandExec without = withCollection(createTestInstance(), null);
        NestedExpandExec with = withCollection(without, randomReferenceAttribute(false));
        assertThat(copyInstance(without, TransportVersion.current()), equalTo(without));
        assertThat(copyInstance(with, TransportVersion.current()), equalTo(with));
    }

    /** A peer predating collections gets exactly the bytes it read before, and reads them back whole. */
    public void testWithoutACollectionAnOlderPeerGetsThePreviousFormat() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(NestedExpandSerializationTests.COLLECTION);
        NestedExpandExec instance = withCollection(createTestInstance(), null);

        BytesStreamOutput expected = new BytesStreamOutput();
        expected.setTransportVersion(before);
        PlanStreamOutput previous = new PlanStreamOutput(expected, configuration());
        previous.writeString(instance.getWriteableName());
        Source.EMPTY.writeTo(previous);
        previous.writeNamedWriteable(instance.child());
        previous.writeString(instance.path());
        previous.writeNamedWriteableCollection(instance.expanded());
        previous.writeStringCollection(instance.paths());

        BytesReference actual = wireBytes(instance, before);
        assertThat(actual, equalTo(expected.bytes()));
        StreamInput in = new NamedWriteableAwareStreamInput(actual.streamInput(), getNamedWriteableRegistry());
        in.setTransportVersion(before);
        PlanStreamInput pin = new PlanStreamInput(in, in.namedWriteableRegistry(), configuration(), new TestNameIdMapper());
        pin.readNamedWriteable(PhysicalPlan.class);
        assertThat(pin.read(), equalTo(-1));
        assertThat(copyInstance(instance, before), equalTo(instance));
    }

    public void testOlderPeerRefusesACollection() throws IOException {
        NestedExpandExec with = withCollection(createTestInstance(), randomReferenceAttribute(false));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersionUtils.getPreviousVersion(NestedExpandSerializationTests.COLLECTION));
            Exception e = expectThrows(
                IllegalArgumentException.class,
                () -> new PlanStreamOutput(out, configuration()).writeNamedWriteable(with)
            );
            assertThat(e.getMessage(), containsString("NESTED_EXPAND over a dataset is not supported on all nodes in the cluster"));
        }
    }

    /** {@link #mutateInstance} reaches the collection only sometimes, so pin that it takes part in equality. */
    public void testCollectionTakesPartInEquality() {
        NestedExpandExec instance = createTestInstance();
        Attribute collection = randomReferenceAttribute(false);
        NestedExpandExec with = withCollection(instance, collection);
        NestedExpandExec other = withCollection(
            instance,
            randomValueOtherThan(collection, NestedExpandSerializationTests::randomCollection)
        );
        assertNotEquals(with, other);
        assertNotEquals(other, with);
    }

    /** With a collection the expansion reads that column; without one it reads the parent {@code _doc}. */
    public void testReferencesAreTheCollectionWhenSet() {
        Attribute doc = new ReferenceAttribute(Source.EMPTY, "_doc", DataType.DOC_DATA_TYPE);
        Attribute collection = new ReferenceAttribute(Source.EMPTY, "items", DataType.KEYWORD);
        Attribute sku = new ReferenceAttribute(Source.EMPTY, "items.sku", DataType.KEYWORD);
        PhysicalPlan child = new LocalSourceExec(Source.EMPTY, List.of(doc, collection), EmptyLocalSupplier.EMPTY);

        NestedExpandExec with = new NestedExpandExec(Source.EMPTY, child, "items", List.of(sku), List.of("sku"), collection, null);
        assertThat(with.references(), equalTo(AttributeSet.of(collection)));
        NestedExpandExec without = new NestedExpandExec(Source.EMPTY, child, "items", List.of(sku), List.of("sku"), null, null);
        assertThat(without.references(), equalTo(AttributeSet.of(doc)));
    }

    public void testEstimateRowSizeKeepsTheCollection() {
        Attribute collection = new ReferenceAttribute(Source.EMPTY, "items", DataType.KEYWORD);
        Attribute sku = new ReferenceAttribute(Source.EMPTY, "items.sku", DataType.KEYWORD);
        PhysicalPlan child = new LocalSourceExec(Source.EMPTY, List.of(collection), EmptyLocalSupplier.EMPTY);
        NestedExpandExec instance = new NestedExpandExec(Source.EMPTY, child, "items", List.of(sku), List.of("sku"), collection, null);
        NestedExpandExec estimated = as(EstimatesRowSize.estimateRowSize(0, instance), NestedExpandExec.class);
        assertThat(estimated.estimatedRowSize(), notNullValue());
        assertThat(estimated.collection(), equalTo(collection));
    }

    private static NestedExpandExec withCollection(NestedExpandExec instance, Attribute collection) {
        return new NestedExpandExec(
            Source.EMPTY,
            instance.child(),
            instance.path(),
            instance.expanded(),
            instance.paths(),
            collection,
            null
        );
    }

    private BytesReference wireBytes(NestedExpandExec instance, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        new PlanStreamOutput(out, configuration()).writeNamedWriteable(instance);
        return out.bytes();
    }

    public void testRoundTripsAChildTheExpansionConverts() throws IOException {
        NestedExpand logical = analyzedExpand("FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x | LIMIT 10");
        NestedExpandExec exec = new NestedExpandExec(
            logical.source(),
            randomChild(0),
            logical.path(),
            logical.expanded(),
            logical.paths(),
            null,
            null
        );
        Attribute converted = exec.expanded().stream().filter(a -> a.name().contains("converted_to")).findFirst().orElseThrow();
        assertThat(((FieldAttribute) converted).field(), instanceOf(UnionTypeEsField.class));
        SerializationTestUtils.assertSerialization(exec);
    }

    private static List<Attribute> randomExpanded(int size) {
        List<Attribute> expanded = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            expanded.add(randomReferenceAttribute(false));
        }
        return expanded;
    }

    private static List<String> randomPaths(int size) {
        List<String> paths = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            paths.add(randomAlphaOfLength(4));
        }
        return paths;
    }
}
