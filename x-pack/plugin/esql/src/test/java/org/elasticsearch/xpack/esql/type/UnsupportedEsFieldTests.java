/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomProperties;
import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomUnsupportedEsField;

public class UnsupportedEsFieldTests extends AbstractEsFieldTypeTests<UnsupportedEsField> {
    @Override
    protected UnsupportedEsField createTestInstance() {
        return randomUnsupportedEsField(4);
    }

    @Override
    protected UnsupportedEsField mutateInstance(UnsupportedEsField instance) {
        String name = instance.getName();
        List<String> originalTypes = instance.getOriginalTypes();
        String inherited = instance.getInherited();
        Map<String, EsField> properties = instance.getProperties();
        switch (between(0, 3)) {
            case 0 -> name = randomAlphaOfLength(name.length() + 1);
            case 1 -> originalTypes = randomValueOtherThan(
                originalTypes,
                org.elasticsearch.xpack.esql.type.EsFieldTestUtils::randomOriginalTypes
            );
            case 2 -> inherited = randomValueOtherThan(inherited, () -> randomBoolean() ? null : randomAlphaOfLength(4));
            case 3 -> properties = randomValueOtherThan(properties, () -> randomProperties(4));
            default -> throw new IllegalArgumentException();
        }
        return new UnsupportedEsField(name, originalTypes, inherited, properties);
    }

    public void testTheParentOfNestedObjectsOnAnOlderNodeIsACollection() {
        assertTrue(new UnsupportedEsField("items", List.of("nested")).isCollection());
        assertFalse(new UnsupportedEsField("shape", List.of("geo_shape")).isCollection());
        // a column that is nested in one subquery and a value in another is a type conflict
        assertFalse(new UnsupportedEsField("items", List.of("nested", "keyword")).isCollection());
        // a field under an unsupported parent inherits its types, and is no parent itself
        assertFalse(new UnsupportedEsField("items.qty", List.of("nested"), "items", Map.of()).isCollection());
    }
}
