/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestDriverRunner;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * An expansion that appends the document each row reads gives the same rows, and releases everything the same way, as one that
 * does not: this runs every test of {@link NestedExpandOperatorTests} with the documents appended, and checks them.
 */
public class NestedExpandChildDocsTests extends NestedExpandOperatorTests {
    @Override
    protected boolean appendsChildDocs() {
        return true;
    }

    public void testEveryRowHoldsTheDocumentOfItsChildOrOfItsParentWithoutChildren() {
        var context = driverContext();
        int[] parents = { 0, 1, 2, 3, 4, 5, 7, 8, 3 };
        List<Page> results = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), parents)))
            .run(factory(between(1, 4)).get(context));
        List<List<Integer>> expected = new ArrayList<>();
        for (int parent : parents) {
            if (parent % 4 == 0) {
                expected.add(Arrays.stream(parentDoc(parent)).boxed().toList());
            }
            for (int child = 0; child < parent % 4; child++) {
                expected.add(Arrays.stream(childDoc(parent, child)).boxed().toList());
            }
        }
        assertThat(docIdsOf(results), equalTo(expected));
        for (Page page : results) {
            page.releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testDocumentsOfAParentWithMoreChildrenThanThePageStayWithTheirRows() {
        var context = driverContext();
        List<Page> results = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), 3, 7)))
            .run(factory(2).get(context));
        List<List<Integer>> expected = new ArrayList<>();
        for (int parent : new int[] { 3, 7 }) {
            for (int child = 0; child < parent % 4; child++) {
                expected.add(Arrays.stream(childDoc(parent, child)).boxed().toList());
            }
        }
        assertThat(docIdsOf(results), equalTo(expected));
        for (Page page : results) {
            page.releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** The shard, segment and doc id of each row, read from the block after the fields. */
    private static List<List<Integer>> docIdsOf(List<Page> results) {
        List<List<Integer>> documents = new ArrayList<>();
        for (Page page : results) {
            DocVector docs = page.<DocBlock>getBlock(3).asVector();
            for (int p = 0; p < page.getPositionCount(); p++) {
                documents.add(List.of(docs.shards().getInt(p), docs.segments().getInt(p), docs.docs().getInt(p)));
            }
        }
        return documents;
    }
}
