/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils.TestNameIdMapper;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/** Only a bound {@link NestedExpand} is serialized, and it is read back without the name the user wrote. */
public class NestedExpandSerializationTests extends AbstractLogicalPlanSerializationTests<NestedExpand> {
    public static final TransportVersion COLLECTION = TransportVersion.fromName("esql_nested_expand_collection");

    @Override
    protected NestedExpand createTestInstance() {
        Source source = randomSource();
        LogicalPlan child = randomChild(0);
        int size = between(0, 3);
        return new NestedExpand(source, child, null, randomAlphaOfLength(5), randomExpanded(size), randomPaths(size), randomCollection());
    }

    @Override
    protected NestedExpand mutateInstance(NestedExpand instance) throws IOException {
        LogicalPlan child = instance.child();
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
        return new NestedExpand(instance.source(), child, null, path, expanded, paths, collection);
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

    public void testRoundTripsWithAndWithoutACollection() throws IOException {
        NestedExpand without = createTestInstance();
        without = new NestedExpand(Source.EMPTY, without.child(), null, without.path(), without.expanded(), without.paths(), null);
        NestedExpand with = new NestedExpand(
            Source.EMPTY,
            without.child(),
            null,
            without.path(),
            without.expanded(),
            without.paths(),
            randomReferenceAttribute(false)
        );
        assertThat(copyInstance(without, TransportVersion.current()), equalTo(without));
        assertThat(copyInstance(with, TransportVersion.current()), equalTo(with));
    }

    /** A peer predating collections gets exactly the bytes it read before, and reads them back whole. */
    public void testWithoutACollectionAnOlderPeerGetsThePreviousFormat() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(COLLECTION);
        NestedExpand instance = createTestInstance();
        instance = new NestedExpand(Source.EMPTY, instance.child(), null, instance.path(), instance.expanded(), instance.paths(), null);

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
        assertFullyRead(actual, before);
        assertThat(copyInstance(instance, before), equalTo(instance));
    }

    public void testOlderPeerRefusesACollection() throws IOException {
        NestedExpand instance = createTestInstance();
        NestedExpand with = new NestedExpand(
            Source.EMPTY,
            instance.child(),
            null,
            instance.path(),
            instance.expanded(),
            instance.paths(),
            randomReferenceAttribute(false)
        );
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersionUtils.getPreviousVersion(COLLECTION));
            Exception e = expectThrows(
                IllegalArgumentException.class,
                () -> new PlanStreamOutput(out, configuration()).writeNamedWriteable(with)
            );
            assertThat(e.getMessage(), containsString("NESTED_EXPAND over a dataset is not supported on all nodes in the cluster"));
        }
    }

    /** {@link #mutateInstance} reaches the collection only sometimes, so pin that it takes part in equality. */
    public void testCollectionTakesPartInEquality() {
        NestedExpand instance = createTestInstance();
        Attribute collection = randomReferenceAttribute(false);
        NestedExpand with = new NestedExpand(
            instance.source(),
            instance.child(),
            null,
            instance.path(),
            instance.expanded(),
            instance.paths(),
            collection
        );
        NestedExpand other = new NestedExpand(
            instance.source(),
            instance.child(),
            null,
            instance.path(),
            instance.expanded(),
            instance.paths(),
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
        LogicalPlan child = new LocalRelation(Source.EMPTY, List.of(doc, collection), EmptyLocalSupplier.EMPTY);

        NestedExpand with = new NestedExpand(Source.EMPTY, child, null, "items", List.of(sku), List.of("sku"), collection);
        assertThat(with.references(), equalTo(AttributeSet.of(collection)));
        NestedExpand without = new NestedExpand(Source.EMPTY, child, null, "items", List.of(sku), List.of("sku"), null);
        assertThat(without.references(), equalTo(AttributeSet.of(doc)));
    }

    private BytesReference wireBytes(NestedExpand instance, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        new PlanStreamOutput(out, configuration()).writeNamedWriteable(instance);
        return out.bytes();
    }

    private void assertFullyRead(BytesReference bytes, TransportVersion version) throws IOException {
        StreamInput in = new NamedWriteableAwareStreamInput(bytes.streamInput(), getNamedWriteableRegistry());
        in.setTransportVersion(version);
        PlanStreamInput pin = new PlanStreamInput(in, in.namedWriteableRegistry(), configuration(), new TestNameIdMapper());
        pin.readNamedWriteable(LogicalPlan.class);
        assertThat(pin.read(), equalTo(-1));
    }

    public void testRoundTripsChildrenTheTypesOfTwoIndicesMerged() throws IOException {
        SerializationTestUtils.assertSerialization(analyzedExpand("FROM ne_types | NESTED_EXPAND items | KEEP items.small | LIMIT 10"));
    }

    public void testRoundTripsAChildTheExpansionConverts() throws IOException {
        NestedExpand expand = analyzedExpand("FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x | LIMIT 10");
        Attribute converted = expand.expanded().stream().filter(a -> a.name().contains("converted_to")).findFirst().orElseThrow();
        assertThat(((FieldAttribute) converted).field(), instanceOf(UnionTypeEsField.class));
        SerializationTestUtils.assertSerialization(expand);
    }

    public static NestedExpand analyzedExpand(String query) {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        List<NestedExpand> found = new ArrayList<>();
        nestedAnalyzer(NestedExpand.VERSION).query(query).forEachDown(NestedExpand.class, found::add);
        return found.getFirst();
    }

    private static List<Attribute> randomExpanded(int size) {
        List<Attribute> expanded = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            expanded.add(randomReferenceAttribute(false));
        }
        return expanded;
    }

    public static Attribute randomCollection() {
        return randomBoolean() ? null : randomReferenceAttribute(false);
    }

    private static List<String> randomPaths(int size) {
        List<String> paths = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            paths.add(randomAlphaOfLength(4));
        }
        return paths;
    }
}
