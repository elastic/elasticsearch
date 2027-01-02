/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * The path of {@code FIELD_EXTRACT_FLATTENED} must name a flattened sub-field. A path that cannot, an empty one or one with
 * JSONPath syntax, is an error instead of a null that looks like a missing key. These cases are not in
 * {@link FieldExtractFlattenedTests}: its fold test passes every argument as a literal, and a literal path like these does not
 * resolve.
 */
public class FieldExtractFlattenedPathTests extends ESTestCase {
    private static final String[] BAD_PATHS = { "", "tags[0]", "['host.name']", "a]" };

    public void testValidatePathRejectsAPathThatCannotNameASubField() {
        for (String path : BAD_PATHS) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> FieldExtractFlattened.validatePath(path));
            assertThat(e.getMessage(), containsString("field_extract_flattened path must"));
        }
        FieldExtractFlattened.validatePath("a");
        FieldExtractFlattened.validatePath("a.b");
        FieldExtractFlattened.validatePath("a.");
    }

    public void testALiteralPathThatCannotNameASubFieldDoesNotResolve() {
        for (String path : BAD_PATHS) {
            Expression.TypeResolution resolution = new FieldExtractFlattened(
                Source.EMPTY,
                getFieldAttribute("f", DataType.FLATTENED),
                Literal.keyword(Source.EMPTY, path),
                null
            ).typeResolved();
            assertTrue("[" + path + "] should not resolve", resolution.unresolved());
            assertThat(resolution.message(), containsString("field_extract_flattened path must"));
        }
    }

    public void testALiteralPathThatNamesASubFieldResolves() {
        assertTrue(
            new FieldExtractFlattened(Source.EMPTY, getFieldAttribute("f", DataType.FLATTENED), Literal.keyword(Source.EMPTY, "a.b"), null)
                .typeResolved()
                .resolved()
        );
    }

    /** A path that is not a literal is checked for each row, when it is known, and the error becomes a warning and a null. */
    public void testAPathThatIsNotALiteralIsNotCheckedWhenThePlanIsResolved() {
        assertTrue(
            new FieldExtractFlattened(
                Source.EMPTY,
                getFieldAttribute("f", DataType.FLATTENED),
                getFieldAttribute("p", DataType.KEYWORD),
                null
            ).typeResolved().resolved()
        );
    }

    public void testTheEvaluatorRejectsABadPathForEachRow() {
        for (String path : BAD_PATHS) {
            try (BytesRefBlock.Builder builder = TestBlockFactory.getNonBreakingInstance().newBytesRefBlockBuilder(1)) {
                IllegalArgumentException e = expectThrows(
                    IllegalArgumentException.class,
                    () -> FieldExtractFlattened.process(builder, new BytesRef("{\"a.b.c\":1}"), new BytesRef(path))
                );
                assertThat(e.getMessage(), containsString("field_extract_flattened path must"));
            }
        }
        try (BytesRefBlock.Builder builder = TestBlockFactory.getNonBreakingInstance().newBytesRefBlockBuilder(1)) {
            FieldExtractFlattened.process(builder, new BytesRef("{\"a.b.c\":1}"), new BytesRef("a"));
            try (BytesRefBlock block = builder.build()) {
                assertThat(block.getPositionCount(), equalTo(1));
            }
        }
    }
}
