/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class DatasetFieldAttributeTests extends ESTestCase {
    private static DatasetField list(String childName) {
        return DatasetField.list(
            "answers",
            true,
            DatasetField.struct("e", true, Map.of(childName, DatasetField.value(childName, DataType.LONG, true)))
        );
    }

    private static DatasetFieldAttribute attribute(DatasetField field) {
        return new DatasetFieldAttribute(Source.EMPTY, null, field.name(), field, Nullability.TRUE, new NameId(), false);
    }

    public void testTypeAndNameComeFromTheField() {
        DatasetFieldAttribute attribute = attribute(list("ttl"));
        assertThat(attribute.dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(attribute.name(), equalTo("answers"));
    }

    public void testFieldSurvivesIdAndNameChanges() {
        DatasetFieldAttribute attribute = attribute(list("ttl"));
        assertThat(((DatasetFieldAttribute) attribute.withId(new NameId())).field(), sameInstance(attribute.field()));
        assertThat(((DatasetFieldAttribute) attribute.withName("a")).field(), sameInstance(attribute.field()));
    }

    public void testFieldTakesPartInEquality() {
        NameId id = new NameId();
        DatasetField ttl = list("ttl");
        DatasetFieldAttribute first = new DatasetFieldAttribute(Source.EMPTY, null, "answers", ttl, Nullability.TRUE, id, false);
        DatasetFieldAttribute same = new DatasetFieldAttribute(Source.EMPTY, null, "answers", list("ttl"), Nullability.TRUE, id, false);
        DatasetFieldAttribute other = new DatasetFieldAttribute(Source.EMPTY, null, "answers", list("type"), Nullability.TRUE, id, false);
        assertThat(first, equalTo(same));
        assertThat(first.hashCode(), equalTo(same.hashCode()));
        assertThat(first, not(equalTo(other)));
    }

    public void testTypeCannotBeChanged() {
        expectThrows(UnsupportedOperationException.class, () -> attribute(list("ttl")).withDataType(DataType.KEYWORD));
    }

    public void testOnlyAListHasAField() {
        DatasetField value = DatasetField.value("question", DataType.KEYWORD, true);
        expectThrows(AssertionError.class, () -> attribute(value));
    }
}
