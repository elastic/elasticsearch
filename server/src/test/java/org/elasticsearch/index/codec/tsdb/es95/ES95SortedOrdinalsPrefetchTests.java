/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterNumericDocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.codec.PrefetchRecordingDirectory;
import org.elasticsearch.index.codec.tsdb.AbstractTSDBDocValuesProducer.NumericEntry;
import org.elasticsearch.index.codec.tsdb.BinaryDVCompressionMode;
import org.elasticsearch.index.codec.tsdb.NumericReadContext;
import org.elasticsearch.index.codec.tsdb.NumericWriteContext;
import org.elasticsearch.index.codec.tsdb.OrdinalReadContext;
import org.elasticsearch.index.codec.tsdb.OrdinalsPrefetch;
import org.elasticsearch.index.codec.tsdb.SortedOrdinalCodec;
import org.elasticsearch.index.codec.tsdb.SortedOrdinalReader;
import org.elasticsearch.index.codec.tsdb.SortedOrdinalWriter;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericCodecFactory;
import org.elasticsearch.lucene.store.PrefetchableDocValues;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The prefetch of a sorted column relies only on the {@link OrdinalsPrefetch} its {@link SortedOrdinalReader} supplies, not
 * on the layout the {@link SortedOrdinalCodec} chose or the type of the doc values it opens: it must prefetch the ordinals
 * of any reader that supplies their prefetch, and prefetch nothing, rather than fail, for a reader that does not.
 *
 * <p>The sorted codec here composes {@link ES95TSDBDocValuesFormat#SORTED_CODEC}, as a codec of another layout falling
 * back to it would, and wraps the ordinals it opens in doc values of another type. A real codec of another layout would
 * make the test depend on that layout's own prefetch.
 */
public class ES95SortedOrdinalsPrefetchTests extends ESTestCase {

    private static final String KEYWORD = "keyword";

    public void testOrdinalsArePrefetchedThroughTheReader() throws IOException {
        final WrappingSortedCodec sortedCodec = new WrappingSortedCodec(true);
        final Corpus corpus = new Corpus();
        // A plain directory rather than newDirectory(): the mock wrapper runs CheckIndex on close, which resolves the doc
        // values format by name and so would read the segment without the injected codec.
        try (
            var recording = new PrefetchRecordingDirectory(new ByteBuffersDirectory(), name -> name.endsWith(".dvd"));
            IndexWriter writer = corpus.index(recording, sortedCodec)
        ) {
            // The reader must come from the writer: reopening from disk would resolve the default codecs by name.
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                final LeafReader leaf = getOnlyLeafReader(reader);
                final int[] docs = corpus.batch();
                final int split = randomIntBetween(1, docs.length);
                final SortedDocValues values = leaf.getSortedDocValues(KEYWORD);
                final PrefetchableDocValues column = prefetchable(leaf.getSortedDocValues(KEYWORD));
                recording.reset();
                for (int[] range : new int[][] { { 0, split }, { split, docs.length } }) {
                    final int from = range[0];
                    final int to = range[1];
                    if (from == to) {
                        continue;
                    }
                    final int ran = recording.assertReadsArePrefetched(
                        stage -> column.prefetch(stage, docs, from, to),
                        () -> corpus.assertValues(values, Arrays.copyOfRange(docs, from, to))
                    );
                    // What locates the ordinals and the terms, then the ordinals, then the terms.
                    assertThat(ran, lessThanOrEqualTo(3));
                }
                recording.assertPrefetched();
                assertThat(sortedCodec.prefetchesOpened, greaterThan(0));
            }
        }
    }

    public void testOrdinalsOfAReaderWithoutPrefetchAreNotPrefetched() throws IOException {
        final Corpus corpus = new Corpus();
        try (
            var recording = new PrefetchRecordingDirectory(new ByteBuffersDirectory(), name -> name.endsWith(".dvd"));
            IndexWriter writer = corpus.index(recording, new WrappingSortedCodec(false))
        ) {
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                final LeafReader leaf = getOnlyLeafReader(reader);
                final int[] docs = corpus.batch();
                final SortedDocValues values = leaf.getSortedDocValues(KEYWORD);
                recording.reset();
                assertFalse(prefetchable(values).prefetch(0, docs, 0, docs.length));
                recording.assertNothingPrefetched();
                corpus.assertValues(values, docs);
            }
        }
    }

    private static PrefetchableDocValues prefetchable(Object values) {
        assertThat(values, instanceOf(PrefetchableDocValues.class));
        return (PrefetchableDocValues) values;
    }

    /** A keyword column, dense or sparse, of one term or many. */
    private static class Corpus {
        final int numDocs = randomIntBetween(2_000, 6_000);
        final boolean dense = randomBoolean();
        final int numTerms = randomBoolean() ? 1 : randomIntBetween(2, 300);
        final Map<Integer, BytesRef> keywords = new HashMap<>();

        IndexWriter index(PrefetchRecordingDirectory dir, SortedOrdinalCodec sortedCodec) throws IOException {
            final BytesRef[] terms = IntStream.range(0, numTerms)
                .mapToObj(i -> new BytesRef(randomAlphaOfLength(randomIntBetween(4, 30))))
                .toArray(BytesRef[]::new);
            final IndexWriterConfig config = new IndexWriterConfig().setCodec(codecWith(sortedCodec)).setUseCompoundFile(false);
            config.getMergePolicy().setNoCFSRatio(0);
            final IndexWriter writer = new IndexWriter(dir, config);
            try {
                for (int doc = 0; doc < numDocs; doc++) {
                    final Document document = new Document();
                    if (dense || randomInt(2) == 0) {
                        final BytesRef value = randomFrom(terms);
                        keywords.put(doc, value);
                        document.add(new SortedDocValuesField(KEYWORD, value));
                    }
                    writer.addDocument(document);
                }
                writer.forceMerge(1);
            } catch (IOException | RuntimeException e) {
                IOUtils.closeWhileHandlingException(writer);
                throw e;
            }
            return writer;
        }

        /** Some of the documents with a value, in ascending order, at least one. */
        int[] batch() {
            final int[] docs = keywords.keySet().stream().mapToInt(Integer::intValue).filter(doc -> randomInt(9) == 0).sorted().toArray();
            return docs.length > 0 ? docs : new int[] { keywords.keySet().stream().mapToInt(Integer::intValue).min().getAsInt() };
        }

        void assertValues(SortedDocValues values, int[] docs) throws IOException {
            for (int doc : docs) {
                assertTrue(values.advanceExact(doc));
                assertThat(values.lookupOrd(values.ordValue()), equalTo(keywords.get(doc)));
            }
        }
    }

    private static Codec codecWith(final SortedOrdinalCodec sortedCodec) {
        final DocValuesFormat format = new ES95TSDBDocValuesFormat(
            ES95TSDBDocValuesFormat.CODEC_NAME,
            ES95TSDBDocValuesFormat.DEFAULT_SKIP_INDEX_INTERVAL_SIZE,
            ES95TSDBDocValuesFormat.ORDINAL_RANGE_ENCODING_MIN_DOC_PER_ORDINAL,
            randomBoolean(),
            BinaryDVCompressionMode.COMPRESSED_ZSTD_LEVEL_1,
            true,
            ES95TSDBDocValuesFormat.NUMERIC_BLOCK_SHIFT,
            false,
            ES95TSDBDocValuesFormat.BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT,
            ES95TSDBDocValuesFormat.BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT,
            NumericCodecFactory.DEFAULT,
            ES95NumericFieldReader::defaultFallbackDecoder,
            null,
            sortedCodec,
            ES95TSDBDocValuesFormat.SORTED_SET_CODEC
        );
        final Codec base = TestUtil.getDefaultCodec();
        return new FilterCodec(base.getName(), base) {
            @Override
            public DocValuesFormat docValuesFormat() {
                return format;
            }
        };
    }

    /**
     * Delegates to {@link ES95TSDBDocValuesFormat#SORTED_CODEC} and hides the type of the ordinals it opens. With
     * {@code prefetchable} its reader delegates {@link SortedOrdinalReader#ordinalsPrefetch} too; without it the reader
     * keeps the default, which supplies none.
     */
    private static final class WrappingSortedCodec implements SortedOrdinalCodec {

        private final SortedOrdinalCodec delegate = ES95TSDBDocValuesFormat.SORTED_CODEC;
        private final boolean prefetchable;
        int prefetchesOpened;

        WrappingSortedCodec(boolean prefetchable) {
            this.prefetchable = prefetchable;
        }

        @Override
        public SortedOrdinalWriter createWriter(final NumericWriteContext ctx) {
            return delegate.createWriter(ctx);
        }

        @Override
        public SortedOrdinalReader readOrdinalMeta(
            final NumericReadContext ctx,
            final IndexInput meta,
            final NumericEntry entry,
            int numericBlockShift
        ) throws IOException {
            final SortedOrdinalReader reader = delegate.readOrdinalMeta(ctx, meta, entry, numericBlockShift);
            if (prefetchable == false) {
                return (readCtx, maxOrd) -> new FilterNumericDocValues(reader.ordinals(readCtx, maxOrd)) {};
            }
            return new SortedOrdinalReader() {
                @Override
                public NumericDocValues ordinals(OrdinalReadContext readCtx, long maxOrd) throws IOException {
                    return new FilterNumericDocValues(reader.ordinals(readCtx, maxOrd)) {};
                }

                @Override
                public OrdinalsPrefetch ordinalsPrefetch(OrdinalReadContext readCtx, long maxOrd) throws IOException {
                    prefetchesOpened++;
                    return reader.ordinalsPrefetch(readCtx, maxOrd);
                }
            };
        }
    }
}
