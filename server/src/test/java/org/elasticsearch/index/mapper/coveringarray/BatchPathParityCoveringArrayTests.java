/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import com.carrotsearch.randomizedtesting.RandomizedContext;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.TestCaseOrdering;
import com.carrotsearch.randomizedtesting.annotations.TestMethodProviders;

import org.elasticsearch.common.Strings;
import org.elasticsearch.index.mapper.AbstractColumnarMapperCompatibilityTestCase;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Input;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;
import org.elasticsearch.xcontent.XContentFactory;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toSet;

/**
 * The batch path parity oracle: the batch (columnar) parse path must write the same Lucene fields as the row parse path for every
 * document it accepts, and must not accept a document the row path rejects. It builds no index: the comparison is the base class's
 * {@code assertColumnarMatchesXContent}, which parses the documents on both paths against the row's mapping and settings and compares
 * the fields each path hands to Lucene. It is the only oracle that sees every Lucene field; of {@code _ignored}, the read oracles check
 * only whether it names the field.
 * <p>
 * Every value shape has a test method of its own, so a failure in one shape can be muted for a row without muting the row's other
 * shapes. The shape is not a second test parameter: that would also multiply the test methods this class inherits by the number of
 * shapes, and leaving those out of a run takes time that grows with the square of the number of tests.
 */
// tests run one method after the other: when the methods of a class are interleaved, the JUnit adapter goes through every test of every
// other started method each time a test starts
@TestCaseOrdering(TestCaseOrdering.AlphabeticOrder.class)
@TestMethodProviders(CoveringArrayTestMethods.class)
public class BatchPathParityCoveringArrayTests extends AbstractColumnarMapperCompatibilityTestCase {

    /** The shapes only some rows send; for any other row their test method sends nothing and passes. */
    private static final Set<String> SHAPES_OF_SOME_ROWS = Set.of(
        "edge",
        "malformed",
        "as_string",
        "empty_string",
        "object_array",
        "dotted_path"
    );

    /** A shape in {@code CoveringArrayDocuments.SHAPES} without a test method of its own fails every test. */
    private static final Set<String> TEST_METHODS = Arrays.stream(BatchPathParityCoveringArrayTests.class.getMethods())
        .map(Method::getName)
        .collect(toSet());

    @ParametersFactory(argumentFormatting = "%s")
    public static Iterable<Object[]> rows() {
        return CoveringArrayParameters.rows();
    }

    private final Row row;
    private final CoveringArrayIndex index;
    private final CoveringArrayDocuments documents;
    private String refusal;

    public BatchPathParityCoveringArrayTests(Row row) {
        CoveringArrayField field = new CoveringArrayField(row);
        this.row = row;
        this.index = new CoveringArrayIndex(field);
        this.documents = new CoveringArrayDocuments(field);
    }

    public void testBatchPathParityAbsent() throws Exception {
        assertShape("absent");
    }

    public void testBatchPathParityNull() throws Exception {
        assertShape("null");
    }

    public void testBatchPathParitySingle() throws Exception {
        assertShape("single");
    }

    public void testBatchPathParitySingleElementArray() throws Exception {
        assertShape("single_element_array");
    }

    public void testBatchPathParityArray() throws Exception {
        assertShape("array");
    }

    public void testBatchPathParityArrayDuplicates() throws Exception {
        assertShape("array_duplicates");
    }

    public void testBatchPathParityArrayWithNull() throws Exception {
        assertShape("array_with_null");
    }

    public void testBatchPathParityEmptyArray() throws Exception {
        assertShape("empty_array");
    }

    public void testBatchPathParityNestedArray() throws Exception {
        assertShape("nested_array");
    }

    public void testBatchPathParityLongArray() throws Exception {
        assertShape("long_array");
    }

    public void testBatchPathParityEdge() throws Exception {
        assertShape("edge");
    }

    public void testBatchPathParityMalformed() throws Exception {
        assertShape("malformed");
    }

    public void testBatchPathParityAsString() throws Exception {
        assertShape("as_string");
    }

    public void testBatchPathParityEmptyString() throws Exception {
        assertShape("empty_string");
    }

    public void testBatchPathParityObjectArray() throws Exception {
        assertShape("object_array");
    }

    public void testBatchPathParityDottedPath() throws Exception {
        assertShape("dotted_path");
    }

    public void testBatchPathParityUnmappedEmptyObjectSibling() throws Exception {
        assertShape("unmapped_empty_object_sibling");
    }

    public void testBatchPathParityUnmappedSibling() throws Exception {
        assertShape("unmapped_sibling");
    }

    /**
     * Sends one batch of two to five documents of the shape, each with its own random values, so batches of more than one document are
     * compared, and so is the harness's check of a batch with some documents removed. A batch never mixes shapes: one shape the batch
     * path cannot encode (a mixed-kind column, an unmapped leaf) makes it refuse the whole batch, which would hide what it does with
     * the others. A shape the row path rejects must be refused or fail on the batch path.
     */
    private void assertShape(String shape) throws Exception {
        for (String s : CoveringArrayDocuments.SHAPES) {
            String method = "testBatchPathParity" + Arrays.stream(s.split("_")).map(Strings::capitalize).collect(joining());
            assertTrue("shape [" + s + "] has no test method [" + method + "]", TEST_METHODS.contains(method));
        }
        // the runner seeds a test from its method name alone, so without this every row would draw the same values
        long seed = randomLong() ^ row.toString().hashCode();
        RandomizedContext.current().runWithPrivateRandomness(seed, () -> {
            List<Doc> docs = new ArrayList<>();
            int copies = between(2, 5);
            for (int copy = 0; copy < copies; copy++) {
                Input input = documents.generate(shape);
                if (input == null) {
                    assertTrue("no row sends shape [" + shape + "]", SHAPES_OF_SOME_ROWS.contains(shape));
                    return null;
                }
                String json = Strings.toString(XContentFactory.jsonBuilder().map(documents.asJson(input)));
                docs.add(doc(Integer.toString(copy), copy, json));
            }
            assertColumnarMatchesXContent(index.mapping(), index.settings(), batch(shape, 1L, docs.toArray(Doc[]::new)));
            assertWarnings(index.warnings());
            return null;
        });
        if (shape.equals("single")) {
            // a single valid value is the least the batch path must take; when it is refused, the row compares nothing about the field
            assertNull("the batch path refused the batch of single values", refusal);
        }
    }

    /**
     * A mapper that refuses a batch by throwing makes production fall back to the row path, so it counts as a refusal here too. Only the
     * exception types a mapper refuses with count; any other is a crash and fails the row.
     */
    @Override
    protected boolean mapperExceptionIsFallback() {
        return true;
    }

    /**
     * The rows generate combinations the batch path refuses; production falls back to the row path for them, so they are skipped. The
     * batch of single values is the exception: its test fails when it is refused, and is muted when the batch path does not support the
     * row yet.
     */
    @Override
    protected void batchRefused(Batch scenario, String message) {
        refusal = message;
        logger.debug("batch path refused, production falls back to the row path: {}", message);
    }
}
