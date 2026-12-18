/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.LiveDocsFormat;
import org.apache.lucene.codecs.NormsFormat;
import org.apache.lucene.codecs.PointsFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.StoredFieldsFormat;
import org.apache.lucene.codecs.TermVectorsFormat;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.tests.codecs.asserting.AssertingDocValuesFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingKnnVectorsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingLiveDocsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingNormsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingPointsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingPostingsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingStoredFieldsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingTermVectorsFormat;
import org.elasticsearch.index.codec.ElasticsearchCodec;
import org.elasticsearch.index.codec.FilterDocValuesProducer;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;

import java.io.IOException;
import java.lang.reflect.Field;

class AssertingFormatWrapper extends ElasticsearchCodec.FormatWrapper {
    public PostingsFormat wrap(PostingsFormat format) {
        return new AssertingPostingsFormat(format);
    }

    public DocValuesFormat wrap(DocValuesFormat format) {
        // The asserting producer does not implement DocValuesDiskUsage, so disk-usage accounting would see no
        // bloom filters whenever this wrapper is installed. Keep the asserts and forward that accounting.
        return new DiskUsageAssertingDocValuesFormat(format);
    }

    public KnnVectorsFormat wrap(KnnVectorsFormat format) {
        return new AssertingKnnVectorsFormat(format);
    }

    public StoredFieldsFormat wrap(StoredFieldsFormat format) {
        return new AssertingStoredFieldsFormat(format);
    }

    public PointsFormat wrap(PointsFormat format) {
        return new AssertingPointsFormat(format);
    }

    public NormsFormat wrap(NormsFormat format) {
        return new AssertingNormsFormat(format);
    }

    public TermVectorsFormat wrap(TermVectorsFormat format) {
        return new AssertingTermVectorsFormat(format);
    }

    public LiveDocsFormat wrap(LiveDocsFormat format) {
        return new AssertingLiveDocsFormat(format);
    }

    /**
     * {@link AssertingDocValuesFormat} plus {@link DocValuesDiskUsage} forwarded to the producer it wraps.
     */
    private static final class DiskUsageAssertingDocValuesFormat extends DocValuesFormat {
        private final AssertingDocValuesFormat asserting;

        DiskUsageAssertingDocValuesFormat(DocValuesFormat in) {
            super("Asserting");
            this.asserting = new AssertingDocValuesFormat(in);
        }

        @Override
        public DocValuesConsumer fieldsConsumer(SegmentWriteState state) throws IOException {
            return asserting.fieldsConsumer(state);
        }

        @Override
        public DocValuesProducer fieldsProducer(SegmentReadState state) throws IOException {
            return new Producer(asserting.fieldsProducer(state));
        }

        private static final class Producer extends FilterDocValuesProducer {
            private final DocValuesProducer raw;

            Producer(DocValuesProducer asserted) {
                super(asserted);
                this.raw = unwrap(asserted);
            }

            @Override
            public boolean visitDiskUsage(FieldInfo field, DocValuesDiskUsage.Visitor visitor) throws IOException {
                return raw instanceof DocValuesDiskUsage diskUsage && diskUsage.visitDiskUsage(field, visitor);
            }

            @Override
            public long bloomFilterBytes(FieldInfo field) throws IOException {
                return raw instanceof DocValuesDiskUsage diskUsage ? diskUsage.bloomFilterBytes(field) : 0L;
            }

            @Override
            public DocValuesProducer getMergeInstance() {
                return new Producer(getIn().getMergeInstance());
            }

            private static DocValuesProducer unwrap(DocValuesProducer asserted) {
                try {
                    Field field = asserted.getClass().getDeclaredField("in");
                    field.setAccessible(true);
                    return (DocValuesProducer) field.get(asserted);
                } catch (ReflectiveOperationException e) {
                    throw new AssertionError("asserting doc values producer has no delegate", e);
                }
            }
        }
    }
}
