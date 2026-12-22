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

import java.util.function.Consumer;
import java.util.function.IntPredicate;

/** The child documents of the parents' index, which {@link NestedChildren} reads through the parents' {@code _doc}. */
final class SourceChildPages implements ChildPages {
    private final NestedChildren children;

    SourceChildPages(NestedChildren children) {
        this.children = children;
    }

    @Override
    public void read(Page parents, IntPredicate keepReading, Consumer<Page> consumer) {
        children.read(docs(parents), position -> true, keepReading, consumer);
    }

    private static DocVector docs(Page page) {
        for (int i = 0; i < page.getBlockCount(); i++) {
            if (page.getBlock(i) instanceof DocBlock doc) {
                return doc.asVector();
            }
        }
        throw new IllegalStateException("NESTED_ANY needs the parent documents, which this page does not carry");
    }

    @Override
    public void close() {
        children.close();
    }
}
