/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermState;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Sort;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.TsidBuilder;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.MapperTestUtils;
import org.elasticsearch.index.codec.ElasticsearchStoredFieldsFormat;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.codec.bloomfilter.LazyFilterTermsEnum;
import org.elasticsearch.index.codec.bwc.ES93TSDBDefaultCompressionLucene103Codec;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdFieldsProducer.SyntheticIdTermsEnum;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.index.mapper.TsidExtractingIdFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.mapper.VersionFieldMapper;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.elasticsearch.common.time.FormatNames.STRICT_DATE_OPTIONAL_TIME;
import static org.elasticsearch.index.mapper.TsidExtractingIdFieldMapper.createSyntheticId;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class TSDBSyntheticIdPostingsFormatTests extends ESTestCase {

    private static int metricHash;

    @Before
    public void setUpMetricsNameField() throws Exception {
        metricHash = randomIntBetween(1, 255);
    }

    /**
     * Represents a time-series document
     *
     * Note: if version > 1, the document is processed as a soft-update of a previously indexed document
     */
    public record Doc(long timestamp, String hostName, String metricField, Integer metricValue, int version, int routing) {}

    public void testTerms() throws IOException {
        runTest((writer, parser) -> {

            final var now = Instant.now();
            final int routing = randomNonNegativeInt();

            final int segments = randomInt(7);
            final int[] docsPerSegments = new int[segments];

            // About documents in this test:
            // - multiple documents can have the same _tsid
            // - documents have unique timestamps within each segment, ensuring unique synthetic id terms per segment
            // - documents all have the same routing hash since they are supposed to be on the same shard
            for (int segment = 0; segment < segments; segment++) {
                docsPerSegments[segment] = randomIntBetween(1, 100);
                for (int doc = 0; doc < docsPerSegments[segment]; doc++) {
                    writer.addDocument(
                        parser.parse(
                            new Doc(
                                randomBoolean()
                                    ? now.minus(doc, ChronoUnit.MINUTES).toEpochMilli()
                                    : now.plus(doc, ChronoUnit.MINUTES).toEpochMilli(),
                                "vm-dev0" + randomInt(9),
                                "cpu-load",
                                randomInt(),
                                1,
                                routing
                            )
                        )
                    );
                }
                writer.flush();
            }

            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(segments));

                for (int i = 0; i < reader.leaves().size(); i++) {
                    var leafReader = reader.leaves().get(i).reader();
                    assertThat(leafReader, notNullValue());

                    var terms = leafReader.terms(IdFieldMapper.NAME);
                    assertThat(terms, notNullValue());

                    assertThat(terms.hasPositions(), equalTo(false));
                    assertThat(terms.hasPayloads(), equalTo(false));
                    assertThat(terms.hasOffsets(), equalTo(false));
                    assertThat(terms.hasFreqs(), equalTo(false));

                    assertThat(terms.size(), equalTo(-1L));
                    assertThat(terms.getSumTotalTermFreq(), equalTo(0L));
                    assertThat(terms.getSumDocFreq(), equalTo((long) docsPerSegments[i]));
                    assertThat(terms.getDocCount(), equalTo(docsPerSegments[i]));

                    var lazyTermsEnum = terms.iterator();
                    assertThat(lazyTermsEnum, notNullValue());
                    assertThat(lazyTermsEnum, instanceOf(LazyFilterTermsEnum.class));
                    var unwrappedTermsEnum = LazyFilterTermsEnum.unwrap(lazyTermsEnum);
                    assertThat(unwrappedTermsEnum, instanceOf(SyntheticIdTermsEnum.class));
                    var termsEnum = randomFrom(lazyTermsEnum, unwrappedTermsEnum);

                    assertThat(termsEnum.impacts(0), nullValue());
                    assertThat(termsEnum.docFreq(), equalTo(0));
                    assertThat(termsEnum.totalTermFreq(), equalTo(0L));

                    expectThrows(UnsupportedOperationException.class, termsEnum::ord);
                    expectThrows(UnsupportedOperationException.class, () -> termsEnum.seekExact(0L));

                    PostingsEnum reuse = null;
                    BytesRef previous = null;
                    BytesRef current;
                    while ((current = termsEnum.next()) != null) {
                        assertThat(current, equalTo(termsEnum.term()));
                        if (previous != null) {
                            assertThat(current.compareTo(previous), greaterThan(0));
                        }
                        // Deep copy since term() may return a reused BytesRef (scratch buffer)
                        previous = BytesRef.deepCopyOf(termsEnum.term());

                        if (randomBoolean()) {
                            var postings = termsEnum.postings(reuse);
                            assertThat(termsEnum, notNullValue());
                            assertThat(postings.docID(), equalTo(-1));

                            var docId = postings.nextDoc();
                            assertThat(postings.docID(), equalTo(docId));

                            assertThat(postings.cost(), equalTo(0L));
                            assertThat(postings.freq(), equalTo(0));
                            assertThat(postings.nextPosition(), equalTo(-1));
                            assertThat(postings.startOffset(), equalTo(-1));
                            assertThat(postings.endOffset(), equalTo(-1));
                            assertThat(postings.getPayload(), nullValue());

                            // Each term is unique within a segment, so only 1 expected posting value
                            var advance = randomBoolean() ? postings.nextDoc() : postings.advance(docId + 1);
                            assertThat(advance, equalTo(DocIdSetIterator.NO_MORE_DOCS));

                            if (randomBoolean()) {
                                reuse = postings;
                            }
                        }
                    }
                }
            }
        });
    }

    public void testSeek() throws IOException {
        runTestWithRandomDocs((writer, finalDocs) -> {
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.getDocCount(IdFieldMapper.NAME), equalTo(finalDocs.values().stream().mapToInt(Doc::version).sum()));
                assertThat(reader.getIndexCommit().getSegmentCount(), equalTo(1));
                assertThat(reader.leaves().size(), equalTo(1));
                final var leafReader = reader.leaves().getFirst().reader();

                // Shuffle docs synthetic ids before seeking
                final var docsIdsTerms = new ArrayList<>(finalDocs.keySet());
                Collections.shuffle(docsIdsTerms, random());

                final Terms terms = leafReader.terms(IdFieldMapper.NAME);
                assertNotNull(terms);
                final TermsEnum delegatingBloomTermsEnum = terms.iterator();
                final TermsEnum lazyTermsEnum = asInstanceOf(LazyFilterTermsEnum.class, delegatingBloomTermsEnum);
                final TermsEnum syntheticIdTermsEnum = asInstanceOf(SyntheticIdTermsEnum.class, LazyFilterTermsEnum.unwrap(lazyTermsEnum));

                TermsEnum termsEnum = randomFrom(syntheticIdTermsEnum, lazyTermsEnum, delegatingBloomTermsEnum);

                // Test seek the exact term
                {
                    for (var docIdTerm : docsIdsTerms) {
                        if (rarely()) {
                            termsEnum = randomFrom(
                                random(),
                                () -> syntheticIdTermsEnum,
                                () -> lazyTermsEnum,
                                () -> delegatingBloomTermsEnum,
                                () -> {
                                    try {
                                        return leafReader.terms(IdFieldMapper.NAME).iterator();
                                    } catch (IOException e) {
                                        throw new AssertionError(e);
                                    }
                                }
                            );
                        }
                        switch (randomInt(2)) {
                            case 0:
                                assertThat(termsEnum.seekCeil(docIdTerm), equalTo(TermsEnum.SeekStatus.FOUND));
                                break;
                            case 1:
                                assertThat(termsEnum.seekExact(docIdTerm), equalTo(true));
                                break;
                            case 2:
                                termsEnum.seekExact(docIdTerm, new TermState() {
                                    @Override
                                    public void copyFrom(TermState other) {
                                        // Nothing
                                    }
                                });
                                break;
                            default:
                                throw new AssertionError();
                        }
                        assertThat(termsEnum.term(), equalTo(docIdTerm));

                        var postings = termsEnum.postings(null);
                        assertThat(postings, notNullValue());
                        assertThat(postings.cost(), equalTo(0L));
                        assertThat(postings.freq(), equalTo(0));
                        assertThat(postings.nextPosition(), equalTo(-1));
                        assertThat(postings.startOffset(), equalTo(-1));
                        assertThat(postings.endOffset(), equalTo(-1));
                        assertThat(postings.getPayload(), nullValue());

                        int minDocId = 0; // inclusive
                        int maxDocId = 0; // exclusive
                        for (var entry : finalDocs.entrySet()) {
                            int compare = docIdTerm.compareTo(entry.getKey());
                            if (compare == 0) {
                                maxDocId = minDocId + entry.getValue().version();
                                break;
                            } else if (compare > 0) {
                                minDocId += entry.getValue().version();
                            } else {
                                throw new AssertionError("Should have exited the loop before");
                            }
                        }

                        int docId = -1;
                        assertThat(postings.docID(), equalTo(docId));

                        if (randomBoolean()) {
                            int expectedDocId = minDocId;
                            while ((docId = postings.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                                assertThat(docId, equalTo(expectedDocId));
                                assertThat(postings.docID(), equalTo(expectedDocId));
                                if (docId < maxDocId) {
                                    expectedDocId += 1;
                                }
                            }
                        } else {
                            int expectedDocId = minDocId;
                            while (expectedDocId < maxDocId) {
                                boolean canUseNextDoc = (docId + 1 == expectedDocId) || (docId == -1) /* first iteration */;

                                if (canUseNextDoc && randomBoolean()) {
                                    docId = postings.nextDoc();
                                } else {
                                    docId = postings.advance(expectedDocId);
                                }

                                assertThat(docId, equalTo(expectedDocId));
                                assertThat(postings.docID(), equalTo(expectedDocId));

                                if (randomBoolean() || expectedDocId + 1 >= maxDocId) {
                                    expectedDocId++;
                                } else {
                                    expectedDocId = randomIntBetween(expectedDocId + 1, maxDocId - 1);
                                }
                            }
                        }
                        assertThat(postings.nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
                        assertThat(postings.docID(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
                    }
                }

                // Test seek after the last term
                {
                    final var termAfterEnd = randomTermAfter(finalDocs.navigableKeySet().getLast());

                    // If the terms enum is a SyntheticIdTermsEnum, then seekCeil/seekExact to a term after the last term should correctly
                    // position the enum after the last term.
                    //
                    // When the enum uses a bloom filter, the exact term to seek with seekExact is not found and the result is immediately
                    // returned without positioning the delegate terms enum. In that case we cannot tell what the #next() method will
                    // return. But when seekCeil is used, the bloom filter delegates so the delegating terms enum is positioned afterwards.
                    final var isPositionedAfterSeek = termsEnum instanceof SyntheticIdTermsEnum;

                    switch (randomInt(2)) {
                        case 0:
                            assertThat(termsEnum.seekCeil(termAfterEnd), equalTo(TermsEnum.SeekStatus.END));
                            assertThat(termsEnum.next(), nullValue());
                            break;
                        case 1:
                            assertThat(termsEnum.seekExact(termAfterEnd), equalTo(false));
                            break;
                        case 2:
                            TermsEnum finalTermsEnum = termsEnum;
                            var e = expectThrows(
                                IllegalArgumentException.class,
                                () -> finalTermsEnum.seekExact(termAfterEnd, new TermState() {
                                    @Override
                                    public void copyFrom(TermState other) {
                                        // Nothing
                                    }
                                })
                            );
                            assertThat(e.getMessage(), containsString("term=" + termAfterEnd + " does not exist"));
                            break;
                        default:
                            throw new AssertionError();
                    }
                    if (isPositionedAfterSeek) {
                        assertThat(termsEnum.next(), nullValue());
                    }
                }

                // Test seek to non-existing terms
                {
                    if (finalDocs.size() > 1) {
                        final var randomDocIdsTermExceptLatest = randomSubsetOf(
                            finalDocs.navigableKeySet()
                                .stream()
                                .limit(finalDocs.size() - 1) // exclude last term
                                .collect(Collectors.toSet())
                        );

                        for (var currentTerm : randomDocIdsTermExceptLatest) {
                            // existing term right after the current term
                            var nextTerm = finalDocs.navigableKeySet().higher(currentTerm);
                            assertThat(nextTerm, notNullValue());
                            assertThat(currentTerm.compareTo(nextTerm), lessThan(0));

                            var seekTerm = randomTermBetweenOrNull(currentTerm, nextTerm);
                            if (seekTerm == null) {
                                continue;
                            }

                            assertThat(seekTerm.compareTo(currentTerm), greaterThan(0));
                            assertThat(seekTerm.compareTo(nextTerm), lessThan(0));

                            assertThat(termsEnum.seekCeil(seekTerm), equalTo(TermsEnum.SeekStatus.NOT_FOUND));
                            assertThat(termsEnum.term(), equalTo(nextTerm));

                            assertThat(termsEnum.seekExact(seekTerm), equalTo(false));
                        }
                    }
                }
            }
        });
    }

    public void testSeekCeilWithInvalidEscapedTerms() throws IOException {
        runTestWithRandomDocs((writer, finalDocs) -> {
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves().size(), equalTo(1));
                final var leafReader = reader.leaves().getFirst().reader();

                final Terms terms = leafReader.terms(IdFieldMapper.NAME);
                assertNotNull(terms);

                final TermsEnum syntheticIdTermsEnum = LazyFilterTermsEnum.unwrap(terms.iterator());
                assertThat(syntheticIdTermsEnum, instanceOf(SyntheticIdTermsEnum.class));
                // terms start with 0xFD is valid if the next byte is >= 0xFD, but either case, the seekCeil should position correctly
                {
                    byte firstByte = (byte) 0xFD;
                    var lookupTerm = new BytesRef(new byte[] { firstByte });
                    var status = syntheticIdTermsEnum.seekCeil(lookupTerm);
                    if (status == TermsEnum.SeekStatus.END) {
                        assertNull(finalDocs.ceilingKey(lookupTerm));
                    } else {
                        assertThat(status, is(TermsEnum.SeekStatus.NOT_FOUND));
                        assertThat(syntheticIdTermsEnum.term(), equalTo(finalDocs.ceilingKey(lookupTerm)));
                        assertThat(syntheticIdTermsEnum.term(), greaterThan(lookupTerm));
                    }
                    for (int secondByte = 0x00; secondByte <= 0xFF; secondByte++) {
                        lookupTerm = new BytesRef(new byte[] { firstByte, (byte) secondByte });
                        status = syntheticIdTermsEnum.seekCeil(lookupTerm);
                        if (status == TermsEnum.SeekStatus.END) {
                            assertNull(finalDocs.ceilingKey(lookupTerm));
                        } else {
                            assertThat(status, is(TermsEnum.SeekStatus.NOT_FOUND));
                            assertThat(syntheticIdTermsEnum.term(), equalTo(finalDocs.ceilingKey(lookupTerm)));
                            assertThat(syntheticIdTermsEnum.term(), greaterThan(lookupTerm));
                        }
                    }
                }
                // all terms start with 0xFE or 0xFF are not found
                for (int firstByte : List.of(0xFE, 0xFF)) {
                    assertThat(syntheticIdTermsEnum.seekCeil(new BytesRef(new byte[] { (byte) firstByte })), is(TermsEnum.SeekStatus.END));
                    for (int secondByte = 0x00; secondByte <= 0xFF; secondByte++) {
                        assertThat(
                            syntheticIdTermsEnum.seekCeil(new BytesRef(new byte[] { (byte) firstByte, (byte) secondByte })),
                            is(TermsEnum.SeekStatus.END)
                        );
                        byte thirdByte = randomByte();
                        assertThat(
                            syntheticIdTermsEnum.seekCeil(new BytesRef(new byte[] { (byte) firstByte, (byte) secondByte, thirdByte })),
                            is(TermsEnum.SeekStatus.END)
                        );
                    }
                }
                // terms start with 0x00..0xFC — these are shorter than any valid synthetic id, seekCeil should position correctly
                for (int firstByte = 0x00; firstByte < 0xFD; firstByte++) {
                    var lookupTerm = new BytesRef(new byte[] { (byte) firstByte });
                    var status = syntheticIdTermsEnum.seekCeil(lookupTerm);
                    if (status == TermsEnum.SeekStatus.END) {
                        assertNull(finalDocs.ceilingKey(lookupTerm));
                    } else {
                        assertThat(status, is(TermsEnum.SeekStatus.NOT_FOUND));
                        assertThat(syntheticIdTermsEnum.term(), equalTo(finalDocs.ceilingKey(lookupTerm)));
                        assertThat(syntheticIdTermsEnum.term(), greaterThan(lookupTerm));
                    }
                    for (int secondByte = 0x00; secondByte <= 0xFF; secondByte++) {
                        lookupTerm = new BytesRef(new byte[] { (byte) firstByte, (byte) secondByte });
                        status = syntheticIdTermsEnum.seekCeil(lookupTerm);
                        if (status == TermsEnum.SeekStatus.END) {
                            assertNull(finalDocs.ceilingKey(lookupTerm));
                        } else {
                            assertThat(status, is(TermsEnum.SeekStatus.NOT_FOUND));
                            assertThat(syntheticIdTermsEnum.term(), equalTo(finalDocs.ceilingKey(lookupTerm)));
                            assertThat(syntheticIdTermsEnum.term(), greaterThan(lookupTerm));
                        }
                    }
                }
            }
        });
    }

    public void testSeekRandomTerms() throws IOException {
        runTestWithRandomDocs((writer, finalDocs) -> {
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves().size(), equalTo(1));
                final var leafReader = reader.leaves().getFirst().reader();
                final Terms terms = leafReader.terms(IdFieldMapper.NAME);
                assertNotNull(terms);
                final TermsEnum syntheticIdTermsEnum = LazyFilterTermsEnum.unwrap(terms.iterator());
                assertThat(syntheticIdTermsEnum, instanceOf(SyntheticIdTermsEnum.class));
                for (int i = 0; i < 1000; i++) {
                    final BytesRef lookupTerm = new BytesRef(randomByteArrayOfLength(between(0, 64)));
                    final var status = syntheticIdTermsEnum.seekCeil(lookupTerm);
                    switch (status) {
                        case FOUND -> assertThat(syntheticIdTermsEnum.term(), equalTo(lookupTerm));
                        case NOT_FOUND -> assertThat(syntheticIdTermsEnum.term(), equalTo(finalDocs.ceilingKey(lookupTerm)));
                        case END -> assertNull(finalDocs.ceilingKey(lookupTerm));
                    }
                }
            }
        });
    }

    public void testSoftUpdateResolvesEveryIdAcrossSegments() throws IOException {
        // We rely on skippers being enabled
        runTest(false, (writer, parser) -> {
            final int routing = randomNonNegativeInt();
            // Matches the failing shard: ~7000 docs over consecutive milliseconds, 4 time series, flushed in irregular batches
            final int totalToIndex = randomIntBetween(5000, 8000);

            final var docs = new ArrayList<Doc>();
            long timestamp = Instant.now().toEpochMilli();
            int untilFlush = randomIntBetween(1000, 2500);
            for (int doc = 0; doc < totalToIndex; doc++) {
                var testDoc = new Doc(timestamp++, "vm-dev0" + randomInt(3), "cpu-load", randomInt(), 1, routing);
                writer.addDocument(parser.parse(testDoc));
                docs.add(testDoc);
                if (--untilFlush == 0) {
                    writer.flush();
                    untilFlush = randomIntBetween(1000, 2500);
                }
            }
            writer.flush();

            final int totalDocs = docs.size();
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.numDocs(), equalTo(totalDocs));
            }

            // Soft-update a random subset. Lucene applies the buffered delete terms in sorted order, per segment, so each of these must
            // resolve to the existing document rather than adding a second live copy.
            final var updated = randomSubsetOf(randomIntBetween(totalDocs / 2, totalDocs), docs);
            int untilRefresh = randomIntBetween(1000, 2500);
            for (var previousDoc : updated) {
                // An update keeps the fields the synthetic id derives from, so the replacement carries the same _id
                var updatedDoc = new Doc(
                    previousDoc.timestamp(),
                    previousDoc.hostName(),
                    previousDoc.metricField(),
                    previousDoc.metricValue(),
                    previousDoc.version() + 1,
                    previousDoc.routing()
                );
                writer.softUpdateDocument(
                    new Term(IdFieldMapper.NAME, uidEncodedSyntheticId(previousDoc)),
                    parser.parse(updatedDoc),
                    Lucene.newSoftDeletesField()
                );
                if (--untilRefresh == 0) {
                    // Deletes are resolved against whatever segments exist when they are applied, so flush in between
                    writer.flush();
                    untilRefresh = randomIntBetween(1000, 2500);
                }
            }

            try (var reader = DirectoryReader.open(writer)) {
                assertThat(
                    "soft updates that failed to resolve their _id term left extra live documents behind",
                    reader.numDocs(),
                    equalTo(totalDocs)
                );
            }
        });
    }

    public void testSeekCeilWithTimestampAboveTsidMaxAcrossSkipperBlocks() throws IOException {
        // We rely on skippers being enabled
        runTest(false, (writer, parser) -> {
            var segment = indexMultiBlockSegment(writer, parser);
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                var leaf = reader.leaves().getFirst().reader();

                // smallest term >= idInTimestampGap
                BytesRef expectedCeiling = null;
                var iter = leaf.terms(IdFieldMapper.NAME).iterator();
                for (BytesRef term = iter.next(); term != null; term = iter.next()) {
                    if (term.compareTo(segment.idInTimestampGap()) >= 0) {
                        expectedCeiling = BytesRef.deepCopyOf(term);
                        break;
                    }
                }
                assertThat(expectedCeiling, notNullValue());

                var termsEnum = leaf.terms(IdFieldMapper.NAME).iterator();
                assertThat(termsEnum.seekCeil(segment.idInTimestampGap()), is(TermsEnum.SeekStatus.NOT_FOUND));
                assertThat("seekCeil overshot the ceiling", termsEnum.term(), equalTo(expectedCeiling));
            }
        });
    }

    public void testGetMinAndGetMax() throws IOException {
        // Reproduces the node crash observed during a serverless primary-shard relocation. On the relocation target,
        // IndexEngine#prewarmIdLookups calls Terms#getMax() on the _id field. Lucene's default getMax() drills into the
        // terms with incomplete probe keys via seekCeil(). When a probe's _tsid matches an indexed one,
        // SyntheticIdTermsEnum#seekCeil used to call extractTimestampFromSyntheticId() on the probe, whose trailing
        // 8 bytes are not a real (Long.MAX_VALUE - timestamp) delta, so the decoded delta is negative and tripped
        // `assert timestamp >= 0`. The uncaught-exception handler turned that into a node exit.
        runTest(false, (writer, parser) -> {
            indexMultiBlockSegment(writer, parser);
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                var terms = reader.leaves().getFirst().reader().terms(IdFieldMapper.NAME);
                assertNotNull(terms);

                BytesRef expectedMin = null;
                BytesRef expectedMax = null;
                var iter = terms.iterator();
                for (BytesRef term = iter.next(); term != null; term = iter.next()) {
                    if (expectedMin == null) {
                        expectedMin = BytesRef.deepCopyOf(term);
                    }
                    expectedMax = BytesRef.deepCopyOf(term);
                }
                assertThat(expectedMin, notNullValue());
                assertThat(expectedMax, notNullValue());

                assertThat(terms.getMin(), equalTo(expectedMin));
                assertThat(terms.getMax(), equalTo(expectedMax));
            }
        });
    }

    public void testSortedDeleteTermsResolveAcrossSkipperBlocks() throws IOException {
        // We rely on skippers being enabled
        runTest(false, (writer, parser) -> {
            var segment = indexMultiBlockSegment(writer, parser);
            var deletes = new ArrayList<>(segment.ids());
            deletes.add(segment.idInTimestampGap());
            Collections.shuffle(deletes, random());
            for (var uid : deletes) {
                writer.softUpdateDocument(new Term(IdFieldMapper.NAME, uid), syntheticIdTombstone(uid), Lucene.newSoftDeletesField());
            }
            try (var reader = DirectoryReader.open(writer)) {
                assertThat("the sorted delete-term walk dropped deletes", reader.numDocs(), equalTo(0));
            }
        });
    }

    public void testSeekCeilMatchesLinearScanAcrossManySkipperBlocks() throws IOException {
        // We rely on skippers being enabled
        runTest(false, (writer, parser) -> {
            final var indexed = indexWideTsIdSegment(writer, parser);
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                final var leaf = reader.leaves().getFirst().reader();

                // Every term in the segment, in order, read through next(). This is the reference the seek is compared against.
                final var terms = new ArrayList<BytesRef>();
                final var allTerms = leaf.terms(IdFieldMapper.NAME).iterator();
                for (BytesRef t = allTerms.next(); t != null; t = allTerms.next()) {
                    terms.add(BytesRef.deepCopyOf(t));
                }
                assertThat(terms, hasSize(indexed.size()));

                // Probe with terms that exist, and with terms that fall between or beyond them.
                final var probes = new ArrayList<BytesRef>(indexed);
                for (var id : randomSubsetOf(Math.min(64, indexed.size()), indexed)) {
                    probes.add(randomTermAfter(id));
                }
                Collections.shuffle(probes, random());

                final var termsEnum = leaf.terms(IdFieldMapper.NAME).iterator();
                for (var probe : probes) {
                    // The linear scan says what seekCeil has to return: the first term at or after the probe.
                    BytesRef expectedTerm = null;
                    for (var term : terms) {
                        if (term.compareTo(probe) >= 0) {
                            expectedTerm = term;
                            break;
                        }
                    }
                    final var expectedStatus = expectedTerm == null
                        ? TermsEnum.SeekStatus.END
                        : (expectedTerm.equals(probe) ? TermsEnum.SeekStatus.FOUND : TermsEnum.SeekStatus.NOT_FOUND);

                    assertThat("seekCeil status for " + probe, termsEnum.seekCeil(probe), equalTo(expectedStatus));
                    if (expectedStatus != TermsEnum.SeekStatus.END) {
                        assertThat("seekCeil landed on the wrong term for " + probe, termsEnum.term(), equalTo(expectedTerm));
                    }
                }
            }
        });
    }

    public void testTermsEnumsOfASegmentShareOneTsIdSkipIndex() throws IOException {
        // We rely on skippers being enabled
        final var tsIdSkippers = new AtomicInteger();
        final var directory = newDirectory();
        // Synthetic _id terms report docFreq/totalTermFreq as 0 (postings are synthesized), which CheckIndex rejects.
        directory.setCheckIndexOnClose(false);
        runTest(false, directory, codec -> new TsIdSkipperCountingCodec(codec, tsIdSkippers), (writer, parser) -> {
            final var segment = indexMultiBlockSegment(writer, parser);
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                final var leaf = reader.leaves().getFirst().reader();
                for (int enums = 0; enums < 3; enums++) {
                    final var termsEnum = leaf.terms(IdFieldMapper.NAME).iterator();
                    for (var id : randomSubsetOf(20, segment.ids())) {
                        assertThat(termsEnum.seekCeil(id), is(TermsEnum.SeekStatus.FOUND));
                    }
                }
            }
            assertThat(tsIdSkippers.get(), equalTo(1));
        });
    }

    public void testSeekCeilMatchesLinearScanWithTimestampGapsAndBlockEncodedOrdinals() throws IOException {
        // Many short series keep the _tsid ordinals block encoded, so their bisection uses random access reads.
        final var layout = new int[2 + 300];
        layout[0] = 4_095;
        layout[1] = 1;
        for (int i = 2; i < layout.length; i++) {
            layout[i] = randomIntBetween(1, 5);
        }
        doTestSeekCeilWithTimestampGaps(layout, false);
    }

    public void testSeekCeilMatchesLinearScanWithTimestampGapsAndRangeEncodedOrdinals() throws IOException {
        // A few long series make the _tsid ordinals range encoded, which stores the first document of every ordinal.
        doTestSeekCeilWithTimestampGaps(new int[] { randomIntBetween(3_500, 4_000), 1, randomIntBetween(8_500, 9_000) }, true);
    }

    private void doTestSeekCeilWithTimestampGaps(int[] docsPerSeries, boolean rangeEncoded) throws IOException {
        // Seeks inside timestamp gaps and at series edges, and compares with a linear scan. We rely on skippers being enabled
        runTest(false, (writer, parser) -> {
            writer.getConfig().setRAMBufferSizeMB(64);
            final int routing = randomNonNegativeInt();
            final long baseTimestamp = Instant.now().toEpochMilli();
            // Order the hosts by their _tsid, since that is the order their series take in the segment
            final var hostsByTsId = new TreeMap<BytesRef, String>();
            for (int series = 0; series < docsPerSeries.length; series++) {
                final var host = String.format(Locale.ROOT, "vm-gap-%04d", series);
                hostsByTsId.put(buildTsId(new Doc(0L, host, "cpu-load", 0, 1, routing)), host);
            }
            final var hosts = List.copyOf(hostsByTsId.values());
            final var probes = new ArrayList<BytesRef>();
            for (int series = 0; series < docsPerSeries.length; series++) {
                final var host = hosts.get(series);
                // Staggered starts: a probe below the start of a series is not below the segment minimum, so it is bisected
                final long startTimestamp = baseTimestamp + randomIntBetween(0, 1_000);
                // Every other timestamp is missing, so seeking the one in between has to land on the next document.
                for (int i = 0; i < docsPerSeries[series]; i++) {
                    var doc = new Doc(startTimestamp + 2L * i, host, "cpu-load", randomInt(), 1, routing);
                    writer.addDocument(parser.parse(doc));
                    if (series < 2 || rarely()) {
                        probes.add(uidEncodedSyntheticId(new Doc(doc.timestamp() + 1, host, "cpu-load", randomInt(), 1, routing)));
                        probes.add(uidEncodedSyntheticId(doc));
                    }
                }
                probes.add(uidEncodedSyntheticId(new Doc(startTimestamp - 1, host, "cpu-load", randomInt(), 1, routing)));
            }
            writer.flush();
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                final var leaf = reader.leaves().getFirst().reader();
                final var ordinals = leaf.getSortedDocValues(TSDBSyntheticIdPostingsFormat.TS_ID);
                assertThat(ordinals, instanceOf(RandomAccessNumericValues.Provider.class));
                final var randomAccess = ((RandomAccessNumericValues.Provider) ordinals).tryRandomAccess();
                assertThat(randomAccess, notNullValue());
                assertThat(randomAccess instanceof AbstractTSDBDocValuesProducer.RangeEncodedRandomAccess, equalTo(rangeEncoded));

                final var iterated = leaf.getSortedDocValues(TSDBSyntheticIdPostingsFormat.TS_ID);
                final int maxDoc = leaf.maxDoc();
                int previousOrd = -1;
                for (int doc = 0; doc < maxDoc; doc++) {
                    assertThat(iterated.nextDoc(), equalTo(doc));
                    final int ord = iterated.ordValue();
                    assertThat("ordinal of doc " + doc, randomAccess.valueAt(doc), equalTo((long) ord));
                    if (ord != previousOrd) {
                        assertThat("first doc of ordinal " + ord, randomAccess.firstDocWithValueAtLeast(ord, 0, maxDoc), equalTo(doc));
                        previousOrd = ord;
                    }
                }

                final var terms = new ArrayList<BytesRef>();
                final var allTerms = leaf.terms(IdFieldMapper.NAME).iterator();
                for (BytesRef t = allTerms.next(); t != null; t = allTerms.next()) {
                    terms.add(BytesRef.deepCopyOf(t));
                }
                Collections.shuffle(probes, random());
                final var termsEnum = leaf.terms(IdFieldMapper.NAME).iterator();
                for (var probe : probes) {
                    final int index = Collections.binarySearch(terms, probe);
                    final int ceiling = index >= 0 ? index : -index - 1;
                    final var expectedStatus = index >= 0
                        ? TermsEnum.SeekStatus.FOUND
                        : (ceiling < terms.size() ? TermsEnum.SeekStatus.NOT_FOUND : TermsEnum.SeekStatus.END);
                    assertThat("seekCeil status for " + probe, termsEnum.seekCeil(probe), equalTo(expectedStatus));
                    if (expectedStatus != TermsEnum.SeekStatus.END) {
                        assertThat("seekCeil landed on the wrong term for " + probe, termsEnum.term(), equalTo(terms.get(ceiling)));
                    }
                }
            }
        });
    }

    /**
     * Indexes a segment holding one time series wider than a skipper interval, so that seeking within it covers a range that
     * spans more than one interval, alongside two narrower ones.
     */
    private static List<BytesRef> indexWideTsIdSegment(IndexWriter writer, TestDocParser parser) throws IOException {
        // Keep everything in one segment: merging must not materialize synthetic ids. Flushing by document count is already
        // disabled, and Lucene rejects disabling both triggers, so the RAM buffer is raised out of the way instead.
        writer.getConfig().setRAMBufferSizeMB(64);
        final int routing = randomNonNegativeInt();
        // Added in ascending timestamp order; the index sort stores them descending per _tsid.
        final long baseTimestamp = Instant.now().toEpochMilli();
        final var hosts = List.of("vm-wide-a", "vm-wide-b", "vm-wide-c");
        // The second time series spans a little over two skipper intervals; the others stay well inside one.
        final int[] docCounts = { randomIntBetween(50, 200), randomIntBetween(8_500, 9_000), randomIntBetween(500, 1_000) };
        final var ids = new ArrayList<BytesRef>();
        for (int tsid = 0; tsid < hosts.size(); tsid++) {
            for (int i = 0; i < docCounts[tsid]; i++) {
                var doc = new Doc(baseTimestamp + i, hosts.get(tsid), "cpu-load", randomInt(), 1, routing);
                writer.addDocument(parser.parse(doc));
                ids.add(uidEncodedSyntheticId(doc));
            }
        }
        writer.flush();
        return ids;
    }

    public void testConcurrentSeekExactNIOFSDirectory() throws IOException {
        // We test directly with a NIOFSDirectory since it uses mutable non-thread safe IndexInputs instead of MMap IndexInputs
        // that are less prone to concurrency issues.
        doTestConcurrentSeekExact(new NIOFSDirectory(createTempDir()));
    }

    public void testConcurrentSeekExactRandomDirectory() throws IOException {
        final var directory = newDirectory();
        // Synthetic _id terms report docFreq/totalTermFreq as 0 (postings are synthesized), which CheckIndex rejects.
        directory.setCheckIndexOnClose(false);
        doTestConcurrentSeekExact(directory);
    }

    private void doTestConcurrentSeekExact(Directory directory) throws IOException {
        runTestWithRandomDocs(directory, 25, 100, (writer, finalDocs) -> {
            try (var reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                final var leafReader = reader.leaves().getFirst().reader();
                final var ids = new ArrayList<>(finalDocs.keySet());

                // N threads each do terms("_id").iterator().seekExact(id), mirroring the
                // PerThreadIDVersionAndSeqNoLookup pattern: each thread has its own TermsEnum
                // but all share the same DelegatingBloomFilterFieldsProducer and its underlying BloomFilter.
                final int numThreads = 16;
                final int iterationsPerThread = 1_000;
                final var errors = new CopyOnWriteArrayList<Throwable>();
                final var startLatch = new CountDownLatch(1);
                final var doneLatch = new CountDownLatch(numThreads);

                for (int t = 0; t < numThreads; t++) {
                    final int threadIdx = t;
                    new Thread(() -> {
                        try {
                            final TermsEnum termsEnum = leafReader.terms(IdFieldMapper.NAME).iterator();
                            startLatch.await();
                            for (int i = 0; i < iterationsPerThread; i++) {
                                final BytesRef id = ids.get((i + threadIdx) % ids.size());
                                assertTrue(termsEnum.seekExact(id));
                            }
                        } catch (Throwable e) {
                            logger.error("unexpected exception", e);
                            errors.add(e);
                        } finally {
                            doneLatch.countDown();
                        }
                    }, "seek-thread-" + t).start();
                }

                startLatch.countDown();
                safeAwait(doneLatch);
                assertThat(errors, empty());
            }
        });
    }

    /**
     * Indexes random documents with synthetic id in a time-series Lucene index.
     *
     * See {@link #runTest(CheckedBiConsumer)}.
     */
    public static void runTestWithRandomDocs(CheckedBiConsumer<IndexWriter, TreeMap<BytesRef, Doc>, IOException> test) throws IOException {
        final var directory = newDirectory();
        // Synthetic _id terms report docFreq/totalTermFreq as 0 (postings are synthesized), which CheckIndex rejects.
        directory.setCheckIndexOnClose(false);
        runTestWithRandomDocs(directory, test);
    }

    public static void runTestWithRandomDocs(Directory directory, CheckedBiConsumer<IndexWriter, TreeMap<BytesRef, Doc>, IOException> test)
        throws IOException {
        runTestWithRandomDocs(directory, randomIntBetween(1, 25), randomIntBetween(1, 100), test);
    }

    private static void runTestWithRandomDocs(
        Directory directory,
        int maxHosts,
        int maxMetricsPerHost,
        CheckedBiConsumer<IndexWriter, TreeMap<BytesRef, Doc>, IOException> test
    ) throws IOException {
        final int routing = randomNonNegativeInt();

        // Generate a list of unique random documents
        // Note: some documents will be later updated to a newer version so that 1 synthetic term have more than 1 posting (doc)
        final var randomDocs = new ArrayList<Doc>();
        for (int host = 0; host < maxHosts; host++) {
            var timestamp = Instant.now();

            for (int metric = 0; metric < maxMetricsPerHost; metric++) {
                randomDocs.add(new Doc(timestamp.toEpochMilli(), "vm-prod-" + host, "cpu-load", metric, 1, routing));
                timestamp = timestamp.plus(randomIntBetween(1, 59), randomFrom(ChronoUnit.MILLIS, ChronoUnit.SECONDS, ChronoUnit.MINUTES));
            }
        }

        runTest(directory, (writer, parser) -> {
            // Last version of docs, keyed by their synthetic id term
            final var finalDocs = new TreeMap<BytesRef, Doc>();

            // Shuffle docs ordering before indexing
            final var randomlyOrderedDocs = new ArrayList<>(randomDocs);
            Collections.shuffle(randomlyOrderedDocs, random());

            for (int i = 0; i < randomlyOrderedDocs.size(); i++) {
                var doc = randomlyOrderedDocs.get(i);
                writer.addDocument(parser.parse(doc));

                var uid = uidEncodedSyntheticId(doc);
                assertThat(finalDocs.put(uid, doc), nullValue());

                if (i > 0 && rarely()) {
                    // Randomly picks a previously indexed doc and soft-update it to a newer version
                    uid = randomFrom(finalDocs.keySet());
                    var previousDoc = finalDocs.get(uid);
                    var updatedDoc = new Doc(
                        previousDoc.timestamp(),
                        previousDoc.hostName(),
                        previousDoc.metricField(),
                        previousDoc.metricValue(),
                        previousDoc.version() + 1,
                        previousDoc.routing()
                    );

                    Term uidTerm = new Term(IdFieldMapper.NAME, uid);
                    if (randomBoolean()) {
                        writer.softUpdateDocuments(uidTerm, List.of(parser.parse(updatedDoc)), Lucene.newSoftDeletesField());
                    } else {
                        writer.softUpdateDocument(uidTerm, parser.parse(updatedDoc), Lucene.newSoftDeletesField());
                    }
                    finalDocs.put(uid, updatedDoc);
                }
            }

            test.accept(writer, finalDocs);
        });
    }

    /**
     * Set up a time-series Lucene index with synthetic id.
     *
     * Note:
     * Synthetic id for time-series indices require 3 fields to be indexed for every document (_tsid, @timestamp, _ts_routing_hash) in
     * order to compute the synthetic ids.
     *
     * In the unit tests we could have added those fields explicitly for each doc, but that would mean duplicate the Lucene index
     * options/field names/sort configuration and also force us to update the unit tests if the mappings/index sort configuration change
     * (and it changed several time over the last years). So instead of adding Lucene fields explicitly as we would normally do in unit
     * tests, the tests use the default mappers and default index sort configuration to parse and to index documents. We think this is the
     * best way to stay close to the default options of time-series indices, while keeping it light enough for unit tests.
     */
    private static void runTest(CheckedBiConsumer<IndexWriter, TestDocParser, IOException> test) throws IOException {
        runTest(rarely(), test);
    }

    private static void runTest(Directory directory, CheckedBiConsumer<IndexWriter, TestDocParser, IOException> test) throws IOException {
        runTest(rarely(), directory, test);
    }

    private static void runTest(boolean disableSkippers, CheckedBiConsumer<IndexWriter, TestDocParser, IOException> test)
        throws IOException {
        final var directory = newDirectory();
        // Synthetic _id terms report docFreq/totalTermFreq as 0 (postings are synthesized), which CheckIndex rejects.
        directory.setCheckIndexOnClose(false);
        runTest(disableSkippers, directory, test);
    }

    private static void runTest(
        boolean disableSkippers,
        Directory directory,
        CheckedBiConsumer<IndexWriter, TestDocParser, IOException> test
    ) throws IOException {
        runTest(disableSkippers, directory, UnaryOperator.identity(), test);
    }

    private static void runTest(
        boolean disableSkippers,
        Directory directory,
        UnaryOperator<Codec> codecWrapper,
        CheckedBiConsumer<IndexWriter, TestDocParser, IOException> test
    ) throws IOException {
        final var indexName = randomIdentifier();
        final var indexSettings = buildIndexSettings(indexName, disableSkippers);
        final var mapperService = buildMapperService(indexSettings);
        final var documentParser = buildDocumentParser(mapperService);

        try (directory) {
            final var indexWriterConfig = newIndexWriterConfig();
            indexWriterConfig.setCodec(
                codecWrapper.apply(
                    new ES93TSDBDefaultCompressionLucene103Codec(
                        new PerFieldMapperCodec(
                            Lucene104Codec.Mode.BEST_SPEED,
                            ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                            ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                            mapperService,
                            BigArrays.NON_RECYCLING_INSTANCE,
                            null
                        )
                    )
                )
            );
            // Configure the index writer for time-series indices
            indexWriterConfig.setMergePolicy(indexSettings.getMergePolicy(true));
            indexWriterConfig.setSoftDeletesField(Lucene.SOFT_DELETES_FIELD);
            indexWriterConfig.setIndexSort(buildIndexSort(mapperService));
            // Allow tests to control flushed segments
            indexWriterConfig.setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH);

            try (var writer = new IndexWriter(directory, indexWriterConfig)) {
                test.accept(writer, documentParser);
            }
        }
    }

    /**
     * Builds time-series index settings.
     */
    private static IndexSettings buildIndexSettings(final String indexName, boolean disableSkippers) {
        final List<String> dimensions = List.of("hostname", "metric.field", "_metric_names_hash");
        var settings = indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.SYNTHETIC_ID.getKey(), true)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), dimensions);
        if (disableSkippers) {
            settings.put(IndexSettings.USE_DOC_VALUES_SKIPPER.getKey(), false);
        }
        return new IndexSettings(IndexMetadata.builder(indexName).settings(settings.build()).putMapping("""
            {
                "properties": {
                    "@timestamp": {
                        "type": "date"
                    },
                    "hostname": {
                        "type": "keyword",
                        "time_series_dimension": true
                    },
                    "metric": {
                        "properties": {
                            "field": {
                                "type": "keyword",
                                "time_series_dimension": true
                            },
                            "value": {
                                "type": "integer",
                                "time_series_metric": "counter"
                            }
                        }
                    },
                    "_metric_names_hash": {
                       "type": "integer",
                       "time_series_dimension": true
                    }
                }
            }""").build(), Settings.EMPTY);
    }

    /**
     * Builds the Lucene index sort configuration for time-series indices.
     */
    private static Sort buildIndexSort(final MapperService mapperService) {
        final var indexSortConfig = new IndexSortConfig(mapperService.getIndexSettings());
        return indexSortConfig.buildIndexSort(
            mapperService::fieldType,
            (ft, s) -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "")).build(null, null)
        );
    }

    /**
     * Builds a {@link MapperService} that can be used to parse time-series documents in test.
     */
    private static MapperService buildMapperService(final IndexSettings indexSettings) throws IOException {
        final var mapperService = MapperTestUtils.newMapperService(
            new NamedXContentRegistry(CollectionUtils.concatLists(ClusterModule.getNamedXWriteables(), IndicesModule.getNamedXContents())),
            createTempFile(),
            indexSettings.getSettings(),
            indexSettings.getIndex().getName()
        );
        var indexMode = indexSettings.getMode();
        assertThat(indexMode, equalTo(IndexMode.TIME_SERIES));
        if (indexSettings.getMode().getDefaultMapping(indexSettings) != null) {
            mapperService.merge(null, indexMode.getDefaultMapping(indexSettings), MapperService.MergeReason.MAPPING_UPDATE);
        }
        return mapperService;
    }

    @FunctionalInterface
    private interface TestDocParser {
        Iterable<? extends IndexableField> parse(Doc doc) throws IOException;
    }

    /**
     * Builds a parser for test documents that produces the required Lucene fields for synthetic id to work.
     */
    private static TestDocParser buildDocumentParser(final MapperService mapperService) {
        return doc -> {
            var documentParser = mapperService.documentParser();
            try (var builder = buildDocument(doc)) {
                var parsedDoc = documentParser.parseDocument(
                    new SourceToParse(
                        null,
                        BytesReference.bytes(builder),
                        builder.contentType(),
                        TimeSeriesRoutingHashFieldMapper.encode(doc.routing())
                    ),
                    mapperService.mappingLookup()
                );
                assertParsedDocument(parsedDoc, doc);
                return parsedDoc.docs().getFirst();
            }
        };
    }

    private static final DateFormatter DATE_FORMATTER = DateFormatter.forPattern(STRICT_DATE_OPTIONAL_TIME.getName());

    /**
     * Builds the JSON representation of a test document.
     */
    private static XContentBuilder buildDocument(final Doc document) throws IOException {
        var source = XContentFactory.jsonBuilder();
        source.startObject();
        {
            source.field("@timestamp", DATE_FORMATTER.formatMillis(document.timestamp()));
            source.field("hostname", document.hostName());
            source.startObject("metric");
            {
                source.field("field", document.metricField());
                source.field("value", document.metricValue());
            }
            source.endObject();
            source.field("_metric_names_hash", metricHash);
        }
        source.endObject();
        return source;
    }

    /**
     * Asserts that the test documents are correctly parsed in tests, producing the required Lucene fields for synthetic id to work.
     */
    private static void assertParsedDocument(ParsedDocument parsedDoc, Doc doc) {

        assertThat(parsedDoc, notNullValue());
        assertThat(parsedDoc.id(), notNullValue());
        assertThat(parsedDoc.docs().size(), equalTo(1));

        var luceneDoc = parsedDoc.docs().getFirst();

        // _tsid field
        var docTsId = luceneDoc.getField(TimeSeriesIdFieldMapper.NAME);
        assertThat(docTsId, notNullValue());
        assertThat(docTsId.binaryValue(), notNullValue());

        var expectedTsId = buildTsId(doc);
        assertThat(docTsId.binaryValue(), equalTo(expectedTsId));

        // @timestamp field
        var docTimestamp = luceneDoc.getField(DataStreamTimestampFieldMapper.DEFAULT_PATH);
        assertThat(docTimestamp, notNullValue());
        assertThat(docTimestamp.numericValue(), notNullValue());

        long expectedTimestamp = doc.timestamp();
        assertThat(docTimestamp.numericValue().longValue(), equalTo(expectedTimestamp));

        // _ts_routing_hash field
        var docRoutingHash = luceneDoc.getField(TimeSeriesRoutingHashFieldMapper.NAME);
        assertThat(docRoutingHash, notNullValue());
        assertThat(docRoutingHash.binaryValue(), notNullValue());

        var expectedRoutingHash = Uid.encodeId(TimeSeriesRoutingHashFieldMapper.encode(doc.routing()));
        assertThat(docRoutingHash.binaryValue(), equalTo(expectedRoutingHash));

        // _id (synthetic)
        var docId = luceneDoc.getField(IdFieldMapper.NAME);
        assertThat(docId, notNullValue());
        assertThat(docId.binaryValue(), notNullValue());

        var expectedDocId = TsidExtractingIdFieldMapper.createSyntheticId(expectedTsId, expectedTimestamp, doc.routing());
        assertThat(Uid.decodeId(docId.binaryValue()), equalTo(expectedDocId));

        // version field is set by the engine, not after parsing, so we set it manually here
        var docVersion = luceneDoc.getField(VersionFieldMapper.NAME);
        assertThat(docVersion, notNullValue());
        assertThat(docVersion.numericValue().longValue(), equalTo(-1L /* default value after parsing */));
        parsedDoc.version().setLongValue(doc.version());
    }

    private static BytesRef buildTsId(Doc doc) {
        return new TsidBuilder().addIntDimension("_metric_names_hash", metricHash)
            .addStringDimension("hostname", doc.hostName())
            .addStringDimension("metric.field", doc.metricField())
            .buildTsid(IndexVersion.current());
    }

    /**
     * Returns the Uid-encoded synthetic ID for a document, matching what term() returns.
     */
    private static BytesRef uidEncodedSyntheticId(Doc doc) {
        String base64Id = createSyntheticId(buildTsId(doc), doc.timestamp(), doc.routing());
        return Uid.encodeId(base64Id);
    }

    /**
     * Generate a term that would be ordered after the provided term.
     */
    private static BytesRef randomTermAfter(BytesRef value) {
        final BytesRef tsId = TsidExtractingIdFieldMapper.extractTimeSeriesIdFromSyntheticId(value);
        final long timestamp = TsidExtractingIdFieldMapper.extractTimestampFromSyntheticId(value);
        if (1 >= timestamp) {
            throw new IllegalArgumentException("Timestamp should be greater than 1 to allow generating the term");
        }

        final int choice = randomInt(2);
        boolean changeTsId = (choice == 0 || choice == 1);
        boolean changeTimestamp = (choice == 0 || choice == 2);

        final BytesRef modifiedTsId;
        if (changeTsId) {
            byte[] bytes = new byte[tsId.length];
            System.arraycopy(tsId.bytes, tsId.offset, bytes, 0, tsId.length);

            // Modify the last byte of the tsid to be greater/higher (tsid are sorted by asc order)
            boolean success = false;
            for (int i = bytes.length - 1; i >= 0; i--) {
                bytes[i]++;
                if (bytes[i] != 0) {
                    success = true;
                    break;
                }
            }
            if (success == false) {
                changeTimestamp = true;
            }
            modifiedTsId = new BytesRef(bytes);
        } else {
            modifiedTsId = tsId;
        }

        long modifiedTimestamp;
        if (changeTimestamp) {
            // Modify the timestamp to be smaller (timestamps are sorted by desc order)
            modifiedTimestamp = timestamp - 1L;
        } else {
            modifiedTimestamp = timestamp;
        }

        final var term = createSyntheticIdBytesRef(
            modifiedTsId,
            modifiedTimestamp,
            TsidExtractingIdFieldMapper.extractRoutingHashFromSyntheticId(value)
        );
        assert term.compareTo(value) > 0 : term + " <= " + value;
        return term;
    }

    /**
     * Generate a term that is greater than a {@code min} term and lower than a {@code max} term. Returns a null value if no such term can
     * be generated.
     */
    public static BytesRef randomTermBetweenOrNull(BytesRef min, BytesRef max) {
        BytesRef tsIdMin = TsidExtractingIdFieldMapper.extractTimeSeriesIdFromSyntheticId(min);
        BytesRef tsIdMax = TsidExtractingIdFieldMapper.extractTimeSeriesIdFromSyntheticId(max);

        if (tsIdMin.equals(tsIdMax) == false) {

            // tsids are not identical, find the first byte that differs
            int diffIndex = 0;
            final int minLen = Math.min(tsIdMin.length, tsIdMax.length);
            while (diffIndex < minLen && tsIdMin.bytes[tsIdMin.offset + diffIndex] == tsIdMax.bytes[tsIdMax.offset + diffIndex]) {
                diffIndex++;
            }

            // increment the first byte that differs (if there is room for doing so)
            if (diffIndex < minLen) {
                int valueMin = tsIdMin.bytes[tsIdMin.offset + diffIndex] & 0xFF;
                int valueMax = (diffIndex < tsIdMax.length) ? (tsIdMax.bytes[tsIdMax.offset + diffIndex] & 0xFF) : 256;
                if (valueMax - valueMin > 1) {
                    byte[] tsid = new byte[tsIdMin.length];
                    System.arraycopy(tsIdMin.bytes, tsIdMin.offset, tsid, 0, tsIdMin.length);
                    tsid[diffIndex] = (byte) (valueMin + randomIntBetween(1, valueMax - valueMin - 1));
                    return createSyntheticIdBytesRef(
                        new BytesRef(tsid),
                        TsidExtractingIdFieldMapper.extractTimestampFromSyntheticId(min),
                        TsidExtractingIdFieldMapper.extractRoutingHashFromSyntheticId(min)
                    );
                }
            }
        }

        long timestampMin = TsidExtractingIdFieldMapper.extractTimestampFromSyntheticId(min);
        long timestampMax = TsidExtractingIdFieldMapper.extractTimestampFromSyntheticId(max);

        long diffTimestamps = Math.abs(timestampMin - timestampMax);
        if (diffTimestamps > 1L) {
            if (timestampMin > timestampMax) {
                return createSyntheticIdBytesRef(
                    tsIdMin,
                    timestampMin - randomLongBetween(1L, diffTimestamps - 1L),
                    TsidExtractingIdFieldMapper.extractRoutingHashFromSyntheticId(min)
                );
            } else {
                return createSyntheticIdBytesRef(
                    tsIdMax,
                    timestampMax + randomLongBetween(1L, diffTimestamps - 1L),
                    TsidExtractingIdFieldMapper.extractRoutingHashFromSyntheticId(max)
                );
            }
        }
        return null; // Nothing we can do, min and max have identical _tsid and @timestamp
    }

    static BytesRef createSyntheticIdBytesRef(BytesRef tsid, long timestamp, int routingHash) {
        BytesRef id = TsidExtractingIdFieldMapper.createSyntheticIdBytesRef(tsid, timestamp, routingHash);
        if (Byte.toUnsignedInt(id.bytes[id.offset]) >= Uid.BASE64_ESCAPE) {
            byte[] newBytes = new byte[id.length + 1];
            System.arraycopy(id.bytes, id.offset, newBytes, 1, id.length);
            newBytes[0] = (byte) Uid.BASE64_ESCAPE;
            return new BytesRef(newBytes);
        }
        return id;
    }

    private static Iterable<? extends IndexableField> syntheticIdTombstone(BytesRef uid) {
        var tombstone = ParsedDocument.deleteTombstone(
            // Must match the _seq_no field shape of the parsed documents, see buildIndexSettings
            SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY,
            true,
            true,
            false,
            Uid.decodeId(uid.bytes, uid.offset, uid.length),
            uid
        );
        var doc = tombstone.docs().getFirst();
        doc.add(Lucene.newSoftDeletesField());
        return doc;
    }

    private record MultiBlockSegment(List<BytesRef> ids, BytesRef idInTimestampGap) {}

    // Counts the skippers requested for _tsid by the doc values producers of the segments it reads
    private static final class TsIdSkipperCountingCodec extends FilterCodec {
        private final AtomicInteger tsIdSkippers;

        TsIdSkipperCountingCodec(Codec delegate, AtomicInteger tsIdSkippers) {
            super(delegate.getName(), delegate);
            this.tsIdSkippers = tsIdSkippers;
        }

        @Override
        public DocValuesFormat docValuesFormat() {
            final var delegateFormat = super.docValuesFormat();
            return new DocValuesFormat(delegateFormat.getName()) {
                @Override
                public DocValuesConsumer fieldsConsumer(SegmentWriteState state) throws IOException {
                    return delegateFormat.fieldsConsumer(state);
                }

                @Override
                public DocValuesProducer fieldsProducer(SegmentReadState state) throws IOException {
                    final var delegateProducer = delegateFormat.fieldsProducer(state);
                    return new DocValuesProducer() {
                        @Override
                        public NumericDocValues getNumeric(FieldInfo field) throws IOException {
                            return delegateProducer.getNumeric(field);
                        }

                        @Override
                        public BinaryDocValues getBinary(FieldInfo field) throws IOException {
                            return delegateProducer.getBinary(field);
                        }

                        @Override
                        public SortedDocValues getSorted(FieldInfo field) throws IOException {
                            return delegateProducer.getSorted(field);
                        }

                        @Override
                        public SortedNumericDocValues getSortedNumeric(FieldInfo field) throws IOException {
                            return delegateProducer.getSortedNumeric(field);
                        }

                        @Override
                        public SortedSetDocValues getSortedSet(FieldInfo field) throws IOException {
                            return delegateProducer.getSortedSet(field);
                        }

                        @Override
                        public DocValuesSkipper getSkipper(FieldInfo field) throws IOException {
                            if (TSDBSyntheticIdPostingsFormat.TS_ID.equals(field.name)) {
                                tsIdSkippers.incrementAndGet();
                            }
                            return delegateProducer.getSkipper(field);
                        }

                        @Override
                        public void checkIntegrity() throws IOException {
                            delegateProducer.checkIntegrity();
                        }

                        @Override
                        public void close() throws IOException {
                            delegateProducer.close();
                        }
                    };
                }
            };
        }
    }

    private static MultiBlockSegment indexMultiBlockSegment(IndexWriter writer, TestDocParser parser) throws IOException {
        writer.getConfig().setRAMBufferSizeMB(64);
        final int routing = randomNonNegativeInt();
        // Order the hosts by their _tsid, since that is the order their documents take in the segment
        final var hostsByTsId = new TreeMap<BytesRef, String>();
        for (var host : List.of("vm-dev-a", "vm-dev-b", "vm-dev-c")) {
            hostsByTsId.put(buildTsId(new Doc(0L, host, "cpu-load", 0, 1, routing)), host);
        }
        final var hosts = List.copyOf(hostsByTsId.values());

        final long baseTimestamp = Instant.now().toEpochMilli();
        final long timestampGap = 10_000_000L;
        final var ids = new ArrayList<BytesRef>();
        final int[] docCounts = { randomIntBetween(50, 200), randomIntBetween(4_500, 5_000), randomIntBetween(1_000, 2_000) };
        for (int tsid = 0; tsid < hosts.size(); tsid++) {
            for (int i = 0; i < docCounts[tsid]; i++) {
                long timestamp = (tsid == 2 ? baseTimestamp + timestampGap : baseTimestamp) + i;
                var doc = new Doc(timestamp, hosts.get(tsid), "cpu-load", randomInt(), 1, routing);
                writer.addDocument(parser.parse(doc));
                ids.add(uidEncodedSyntheticId(doc));
            }
        }
        writer.flush();

        // An id of the middle time series with a timestamp above that time series' maximum in the segment, but below the segment-wide
        // maximum. It does not exist in the segment; its ceiling is the very first id of the middle time series.
        var idInTimestampGap = uidEncodedSyntheticId(new Doc(baseTimestamp + timestampGap / 2, hosts.get(1), "cpu-load", 0, 1, routing));
        return new MultiBlockSegment(ids, idInTimestampGap);
    }
}
