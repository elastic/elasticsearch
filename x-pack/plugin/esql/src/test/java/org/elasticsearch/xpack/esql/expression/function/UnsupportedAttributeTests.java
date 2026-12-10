/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.expression.AbstractNamedExpressionSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomUnsupportedEsField;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

public class UnsupportedAttributeTests extends AbstractNamedExpressionSerializationTests<UnsupportedAttribute> {
    @Override
    protected UnsupportedAttribute createTestInstance() {
        return randomUnsupportedAttribute();
    }

    public static UnsupportedAttribute randomUnsupportedAttribute() {
        String qualifier = randomBoolean() ? null : randomAlphaOfLength(3);
        String name = randomAlphaOfLength(5);
        UnsupportedEsField field = randomUnsupportedEsField(4);
        String customMessage = randomBoolean() ? null : randomAlphaOfLength(9);
        NameId id = new NameId();
        return new UnsupportedAttribute(Source.EMPTY, qualifier, name, field, customMessage, id, randomBoolean());
    }

    @Override
    protected UnsupportedAttribute mutateInstance(UnsupportedAttribute instance) {
        Source source = instance.source();
        String qualifier = instance.qualifier();
        String name = instance.name();
        UnsupportedEsField field = instance.field();
        String customMessage = instance.hasCustomMessage() ? instance.unresolvedMessage() : null;
        NameId id = instance.id();
        boolean alwaysNull = instance.isAlwaysNull();
        switch (between(0, 5)) {
            case 0 -> qualifier = randomAlphaOfLength(qualifier == null ? 3 : qualifier.length() + 1);
            case 1 -> name = randomAlphaOfLength(name.length() + 1);
            case 2 -> field = randomValueOtherThan(field, () -> randomUnsupportedEsField(4));
            case 3 -> customMessage = randomValueOtherThan(customMessage, () -> randomBoolean() ? null : randomAlphaOfLength(9));
            case 4 -> id = new NameId();
            case 5 -> alwaysNull = alwaysNull == false;
        }
        return new UnsupportedAttribute(source, qualifier, name, field, customMessage, id, alwaysNull);
    }

    @Override
    protected UnsupportedAttribute copyInstance(UnsupportedAttribute instance, TransportVersion version) throws IOException {
        // UnsupportedAttribute#isAlwaysNull is not serialized, so a deserialized attribute is never marked.
        // So, we need to manually simulate this situation.
        UnsupportedAttribute deserializedCopy = super.copyInstance(instance, version);
        return deserializedCopy.withAlwaysNull(instance.isAlwaysNull());
    }

    public void testSerializationDoesNotCarryAlwaysNull() throws IOException {
        UnsupportedAttribute attribute = randomUnsupportedAttribute().withAlwaysNull(true);
        UnsupportedAttribute copy = super.copyInstance(attribute, TransportVersion.current());
        assertThat(copy.isAlwaysNull(), is(false));
        assertThat(copy, equalTo(attribute.withAlwaysNull(false)));
    }

    public void testPlansWithAlwaysNullColumnSerializeToEqualPlans() {
        UnsupportedAttribute marked = randomUnsupportedAttribute().withAlwaysNull(true);
        LogicalPlan plan = new Project(Source.EMPTY, EsqlTestUtils.relation(), List.of(marked));
        SerializationTestUtils.assertSerialization(plan);
        SerializationTestUtils.assertSerialization(new FragmentExec(plan));
    }

    public void testCloneHelpersPreserveAlwaysNull() {
        UnsupportedAttribute attribute = randomUnsupportedAttribute().withAlwaysNull(true);
        assertThat(((UnsupportedAttribute) attribute.withName("renamed")).isAlwaysNull(), is(true));
        assertThat(((UnsupportedAttribute) attribute.withId(new NameId())).isAlwaysNull(), is(true));
        assertThat(((UnsupportedAttribute) attribute.withQualifier("q")).isAlwaysNull(), is(true));
    }

    public void testWithAlwaysNull() {
        UnsupportedAttribute attribute = randomUnsupportedAttribute();
        boolean other = attribute.isAlwaysNull() == false;
        UnsupportedAttribute changed = attribute.withAlwaysNull(other);
        assertThat(changed.isAlwaysNull(), is(other));
        assertThat(changed.withAlwaysNull(attribute.isAlwaysNull()), equalTo(attribute));
        assertThat(attribute.withAlwaysNull(attribute.isAlwaysNull()), is(sameInstance(attribute)));
    }

    public void testOfUnsupportedTypeIsAlwaysNull() {
        UnsupportedAttribute attribute = UnsupportedAttribute.ofUnsupportedType(Source.EMPTY, "x", randomUnsupportedEsField(4));
        assertThat(attribute.isAlwaysNull(), is(true));
        assertThat(attribute.hasCustomMessage(), is(false));
    }

    @Override
    protected UnsupportedAttribute mutateNameId(UnsupportedAttribute instance) {
        return (UnsupportedAttribute) instance.withId(new NameId());
    }

    @Override
    protected boolean equalityIgnoresId() {
        return false;
    }
}
