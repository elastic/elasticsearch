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
     * <p>
     * The asserting producer keeps its delegate private, and reading that field is a forbidden API. This format opens
     * the delegate itself and hands that same instance to the asserting wrapper, so disk-usage accounting can see bloom
     * filters without reflecting.
     */
    private static final class DiskUsageAssertingDocValuesFormat extends DocValuesFormat {
        private final DocValuesFormat in;

        DiskUsageAssertingDocValuesFormat(DocValuesFormat in) {
            super("Asserting");
            this.in = in;
        }

        @Override
        public DocValuesConsumer fieldsConsumer(SegmentWriteState state) throws IOException {
            return new AssertingDocValuesFormat(in).fieldsConsumer(state);
        }

        @Override
        public DocValuesProducer fieldsProducer(SegmentReadState state) throws IOException {
            OpenedProducerFormat opened = new OpenedProducerFormat(in);
            DocValuesProducer asserted = new AssertingDocValuesFormat(opened).fieldsProducer(state);
            return new Producer(asserted, opened.recording);
        }

        /**
         * Opens the real producer and returns it. {@link AssertingDocValuesFormat} only accepts a format, so this is
         * how the caller keeps the instance that the asserting producer would otherwise hide.
         */
        private static final class OpenedProducerFormat extends DocValuesFormat {
            private final DocValuesFormat in;
            private MergeRecordingProducer recording;

            OpenedProducerFormat(DocValuesFormat in) {
                super(in.getName());
                this.in = in;
            }

            @Override
            public DocValuesConsumer fieldsConsumer(SegmentWriteState state) {
                throw new UnsupportedOperationException();
            }

            @Override
            public DocValuesProducer fieldsProducer(SegmentReadState state) throws IOException {
                recording = new MergeRecordingProducer(in.fieldsProducer(state));
                return recording;
            }
        }

        /**
         * Forwards disk usage to the real producer and remembers the instance {@code getMergeInstance} returned,
         * which is the delegate the asserting merge producer wraps.
         */
        private static final class MergeRecordingProducer extends FilterDocValuesProducer {
            private MergeRecordingProducer mergeInstance;

            MergeRecordingProducer(DocValuesProducer in) {
                super(in);
            }

            @Override
            public DocValuesProducer getMergeInstance() {
                if (mergeInstance == null) {
                    mergeInstance = new MergeRecordingProducer(getIn().getMergeInstance());
                }
                return mergeInstance;
            }
        }

        private static final class Producer extends FilterDocValuesProducer {
            private final MergeRecordingProducer raw;

            Producer(DocValuesProducer asserted, MergeRecordingProducer raw) {
                super(asserted);
                this.raw = raw;
            }

            @Override
            public boolean visitDiskUsage(FieldInfo field, DocValuesDiskUsage.Visitor visitor) throws IOException {
                return raw.visitDiskUsage(field, visitor);
            }

            @Override
            public long bloomFilterBytes(FieldInfo field) throws IOException {
                return raw.bloomFilterBytes(field);
            }

            @Override
            public DocValuesProducer getMergeInstance() {
                DocValuesProducer assertedMerge = getIn().getMergeInstance();
                if (raw.getMergeInstance() instanceof MergeRecordingProducer rawMerge) {
                    return new Producer(assertedMerge, rawMerge);
                }
                throw new AssertionError("asserting merge instance has no recorded delegate");
            }
        }
    }
}
