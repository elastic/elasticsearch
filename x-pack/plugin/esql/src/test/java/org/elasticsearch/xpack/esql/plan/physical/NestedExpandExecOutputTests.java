/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;

/** The columns a {@link NestedExpandExec} hands on: a dataset's list is replaced by its element columns, anything else stays. */
public class NestedExpandExecOutputTests extends ESTestCase {

    public void testDatasetListIsReplaced() {
        assertThat(names(output(referenceAttribute("id", KEYWORD), referenceAttribute("items", UNSUPPORTED))), contains("id", "items.qty"));
    }

    /** A relation may repeat a name; every copy of the list goes. */
    public void testEveryCopyOfTheListIsReplaced() {
        assertThat(
            names(
                output(
                    referenceAttribute("items", UNSUPPORTED),
                    referenceAttribute("id", KEYWORD),
                    referenceAttribute("items", UNSUPPORTED)
                )
            ),
            contains("id", "items.qty")
        );
    }

    /** Only an unsupported column is a list: a column of the same name and another type stays. */
    public void testSameNameOfAnotherTypeStays() {
        assertThat(
            names(output(referenceAttribute("id", KEYWORD), referenceAttribute("items", INTEGER))),
            contains("id", "items", "items.qty")
        );
    }

    /** An index's nested object is not a column, so nothing goes. */
    public void testIndexChildIsUnchanged() {
        assertThat(names(output(referenceAttribute("id", KEYWORD))), contains("id", "items.qty"));
    }

    private static List<Attribute> output(Attribute... childOutput) {
        PhysicalPlan child = new LocalSourceExec(Source.EMPTY, List.of(childOutput), EmptyLocalSupplier.EMPTY);
        return new NestedExpandExec(Source.EMPTY, child, "items", List.of(referenceAttribute("items.qty", LONG)), List.of("qty")).output();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
