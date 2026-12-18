/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec;

import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;

import java.io.IOException;

/**
 * Implementation that allows wrapping another {@link DocValuesProducer} and alter behaviour of the wrapped instance.
 */
public abstract class FilterDocValuesProducer extends DocValuesProducer implements DocValuesDiskUsage {
    private final DocValuesProducer in;

    protected FilterDocValuesProducer(DocValuesProducer in) {
        this.in = in;
    }

    @Override
    public NumericDocValues getNumeric(FieldInfo field) throws IOException {
        return in.getNumeric(field);
    }

    @Override
    public BinaryDocValues getBinary(FieldInfo field) throws IOException {
        return in.getBinary(field);
    }

    @Override
    public SortedDocValues getSorted(FieldInfo field) throws IOException {
        return in.getSorted(field);
    }

    @Override
    public SortedNumericDocValues getSortedNumeric(FieldInfo field) throws IOException {
        return in.getSortedNumeric(field);
    }

    @Override
    public SortedSetDocValues getSortedSet(FieldInfo field) throws IOException {
        return in.getSortedSet(field);
    }

    @Override
    public DocValuesSkipper getSkipper(FieldInfo field) {
        return in.getSkipper(field);
    }

    @Override
    public boolean visitDiskUsage(FieldInfo field, Visitor visitor) throws IOException {
        return in instanceof DocValuesDiskUsage diskUsage && diskUsage.visitDiskUsage(field, visitor);
    }

    @Override
<<<<<<< HEAD
    public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {
        in.checkIntegrity(merge);
=======
    public long bloomFilterBytes(FieldInfo field) throws IOException {
        return in instanceof DocValuesDiskUsage diskUsage ? diskUsage.bloomFilterBytes(field) : 0L;
    }

    @Override
    public void checkIntegrity() throws IOException {
        in.checkIntegrity();
>>>>>>> fd618fc795747c95f60a9bd1c1a61cfee4eee551
    }

    @Override
    public void close() throws IOException {
        in.close();
    }

    public DocValuesProducer getIn() {
        return in;
    }
}
