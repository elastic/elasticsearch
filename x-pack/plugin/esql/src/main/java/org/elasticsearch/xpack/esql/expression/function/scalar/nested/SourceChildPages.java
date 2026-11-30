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
import org.elasticsearch.compute.operator.DriverContext;

import java.util.function.Consumer;
import java.util.function.IntPredicate;

/** The children stored in the index of the parents, which {@link NestedChildren} reads through the parents' {@code _doc}. */
final class SourceChildPages implements ChildPages {
    /** Reads the children of the parents given by the first {@code _doc} block of each page. */
    record Factory(NestedChildren.Factory children) implements ChildPages.Factory {
        @Override
        public ChildPages get(DriverContext context) {
            return new SourceChildPages(children.get(context));
        }
    }

    private final NestedChildren children;

    SourceChildPages(NestedChildren children) {
        this.children = children;
    }

    @Override
    public void read(Page parents, IntPredicate keepReading, Consumer<Page> consumer) {
        children.read(docs(parents), position -> true, keepReading, consumer);
    }

    private DocVector docs(Page page) {
        for (int i = 0; i < page.getBlockCount(); i++) {
            if (page.getBlock(i) instanceof DocBlock doc) {
                return doc.asVector();
            }
        }
        throw new IllegalStateException("NESTED needs the parent documents, which this page does not carry");
    }

    @Override
    public void close() {
        children.close();
    }
}
