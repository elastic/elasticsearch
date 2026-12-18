/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.tests.store.BaseDirectoryWrapper;
import org.elasticsearch.common.io.stream.InputStreamStreamInput;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/// Tests the blob of a merged segment against the files it is made of, which are the files of a real segment of a real index writer: what
/// is read from the source is parsed back with [MergeBlobHeader#readFromBlob], and every range of it is compared with the files.
public class MergeBlobUploadSourceTests extends ESTestCase {

    /// An interval of bytes that checks the abort at every read after the first byte of a stream.
    private static final long EVERY_READ = 1;

    private final ShardId shardId = new ShardId("index", randomUUID(), 0);
    private final long primaryTerm = randomLongBetween(1, 42);
    private final AtomicBoolean aborted = new AtomicBoolean();
    private BaseDirectoryWrapper directory;
    private IndexWriter indexWriter;

    @Before
    public void createDirectory() {
        // a mock directory, which checks when it is closed that no file is left open, in any run
        directory = newMockDirectory();
    }

    @After
    public void closeDirectory() throws IOException {
        IOUtils.close(indexWriter, directory);
    }

    /// Merges several segments into one, and commits and closes the index writer, so that the files of the merged segment are not deleted
    /// and no reader of the index writer keeps them open. A test can then change or delete them, and nothing is synced when the directory
    /// is closed.
    private SegmentCommitInfo mergedSegment(boolean compound) throws IOException {
        final var mergePolicy = new TieredMergePolicy();
        // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164): CFS thresholds moved to CompoundFormat
        final var config = new IndexWriterConfig(new KeywordAnalyzer()).setMergePolicy(mergePolicy);
        config.getCodec().compoundFormat().setShouldUseCompoundFile(compound);
        indexWriter = new IndexWriter(directory, config);
        final int segments = between(2, 4);
        for (int segment = 0; segment < segments; segment++) {
            final int docs = between(1, 400);
            for (int doc = 0; doc < docs; doc++) {
                final var document = new Document();
                document.add(new StringField("field", randomAlphaOfLength(between(0, 60)), Field.Store.YES));
                indexWriter.addDocument(document);
            }
            indexWriter.flush();
        }
        indexWriter.forceMerge(1);
        final SegmentCommitInfo merged;
        try (var reader = DirectoryReader.open(indexWriter)) {
            merged = Lucene.segmentReader(reader.leaves().getFirst().reader()).getSegmentInfo();
        }
        assertThat(merged.info.getUseCompoundFile(), equalTo(compound));
        indexWriter.close();
        return merged;
    }

    private byte[] readFile(String name) throws IOException {
        try (IndexInput input = directory.openInput(name, IOContext.DEFAULT)) {
            final var bytes = new byte[Math.toIntExact(input.length())];
            input.readBytes(bytes, 0, bytes.length);
            return bytes;
        }
    }

    /// Flips a byte of the file before its footer, which has the checksum.
    private void corrupt(String name) throws IOException {
        // the directory checks the index when it is closed, which fails because of the corruption
        directory.setCheckIndexOnClose(false);
        final var bytes = readFile(name);
        bytes[between(0, bytes.length - CodecUtil.footerLength() - 1)] ^= 0x01;
        directory.deleteFile(name);
        try (var output = directory.createOutput(name, IOContext.DEFAULT)) {
            output.writeBytes(bytes, bytes.length);
        }
    }

    private MergeBlobUploadSource source(SegmentCommitInfo segment, @Nullable TimestampFieldValueRange timestampFieldValueRange)
        throws IOException {
        final boolean replicate = randomBoolean();
        return MergeBlobUploadSource.create(
            shardId,
            primaryTerm,
            segment,
            timestampFieldValueRange,
            replicate,
            replicate ? between(1, 3000) : 0,
            replicate && randomBoolean() ? between(0, 500) : 0,
            aborted::get,
            EVERY_READ
        );
    }

    private MergeBlobUploadSource source() throws IOException {
        return source(mergedSegment(randomBoolean()), null);
    }

    private static byte[] drain(InputStream stream) throws IOException {
        try (stream) {
            return stream.readAllBytes();
        }
    }

    private static MergeBlobHeader readHeader(byte[] blob) throws IOException {
        return MergeBlobHeader.readFromBlob(new InputStreamStreamInput(new ByteArrayInputStream(blob)));
    }

    /// Checks that the blob has the header, then the replicated bytes, then the files, and returns the header.
    private MergeBlobHeader assertBlobLayout(SegmentCommitInfo segment, MergeBlobUploadSource source) throws IOException {
        final byte[] blob = drain(source.openStream());

        assertThat((long) blob.length, equalTo(source.length()));
        final var header = readHeader(blob);
        assertThat(header.blobLength(), equalTo(source.length()));
        assertThat(header.blob(), equalTo(new MergeBlob(MergeBlob.blobName(segment.info.getId()), primaryTerm)));
        assertThat(header.blob(), equalTo(source.blob()));
        assertThat(header.shardId(), equalTo(shardId));
        assertThat(header.fileLocations().keySet(), equalTo(segment.info.files()));
        // the order of the files is the natural order of InternalFile, which the batched compound commits lay out their files in as well
        assertThat(header.files(), equalTo(List.copyOf(new TreeSet<>(header.files()))));
        for (var file : header.files()) {
            assertThat(file.length(), equalTo(directory.fileLength(file.name())));
        }
        for (var entry : header.fileLocations().entrySet()) {
            final var location = entry.getValue();
            assertThat(location.blob(), equalTo(header.blob()));
            assertThat(
                entry.getKey(),
                Arrays.copyOfRange(blob, Math.toIntExact(location.offset()), Math.toIntExact(location.offset() + location.fileLength())),
                equalTo(readFile(entry.getKey()))
            );
        }
        long replicatedOffset = header.headerSizeInBytes();
        for (var range : header.replicatedRanges().replicatedRanges()) {
            final int contentStart = Math.toIntExact(header.contentOffset() + range.position());
            assertThat(
                Arrays.copyOfRange(blob, Math.toIntExact(replicatedOffset), Math.toIntExact(replicatedOffset + range.length())),
                equalTo(Arrays.copyOfRange(blob, contentStart, contentStart + range.length()))
            );
            replicatedOffset += range.length();
        }
        assertThat(replicatedOffset, equalTo(header.contentOffset()));
        return header;
    }

    public void testBlobHasTheHeaderTheReplicatedBytesAndTheFiles() throws IOException {
        final var segment = mergedSegment(randomBoolean());

        final var header = assertBlobLayout(segment, source(segment, null));

        assertThat(header.timestampFieldValueRange(), nullValue());
    }

    public void testReplicatedBytesAreInTheBlobWhenTheyAreNeeded() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        // a cache region of one byte needs the replication of all the files
        final var source = MergeBlobUploadSource.create(shardId, primaryTerm, segment, null, true, 1, 0, aborted::get);

        final var header = assertBlobLayout(segment, source);

        assertThat(header.replicatedRanges().replicatedRanges(), not(empty()));
    }

    public void testNothingIsReplicatedWhenTheReplicationIsOff() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        // the cache region would need the replication of all the files if it was on
        final var source = MergeBlobUploadSource.create(shardId, primaryTerm, segment, null, false, 1, 0, aborted::get);

        final var header = assertBlobLayout(segment, source);

        assertThat(header.replicatedRanges().replicatedRanges(), empty());
        assertThat(header.contentOffset(), equalTo(header.headerSizeInBytes()));
    }

    public void testNothingIsReplicatedWhenTheCacheRegionHoldsTheWholeBlob() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        final var source = MergeBlobUploadSource.create(shardId, primaryTerm, segment, null, true, Integer.MAX_VALUE, 0, aborted::get);

        final var header = assertBlobLayout(segment, source);

        assertThat(header.replicatedRanges().replicatedRanges(), empty());
    }

    public void testTimestampRangeIsStoredInTheHeader() throws IOException {
        final long min = randomLongBetween(0, 1_000_000L);
        final var range = new TimestampFieldValueRange(min, min + randomLongBetween(0, 1_000_000L));
        final var source = source(mergedSegment(randomBoolean()), range);

        final var header = readHeader(drain(source.openStream()));

        assertThat(header.timestampFieldValueRange(), equalTo(range));
    }

    public void testRangesAreTheBytesOfTheBlob() throws IOException {
        final var source = source();
        assertTrue(source.supportsRangedStreams());
        final byte[] blob = drain(source.openStream());

        for (int i = 0; i < 20; i++) {
            final int offset = between(0, blob.length);
            final int length = between(0, blob.length - offset);
            final var expected = Arrays.copyOfRange(blob, offset, offset + length);

            assertThat("stream [" + offset + ", " + length + "]", drain(source.openRangedStream(offset, length)), equalTo(expected));

            final var output = new ByteArrayOutputStream();
            source.getBytesByRange(offset, length, output);
            assertThat("range [" + offset + ", " + length + "]", output.toByteArray(), equalTo(expected));
        }
        assertThat(drain(source.openRangedStream(0, blob.length)), equalTo(blob));
        assertTrue("every stream released its reference", source.decRef());
    }

    /// Reads some of the stream, resets it to a mark and checks that it reads the same bytes again, which are the expected ones.
    private static void assertResetReadsTheBytesAgain(InputStream stream, byte[] expected) throws IOException {
        try (stream) {
            assertTrue(stream.markSupported());
            final int skipped = between(0, expected.length);
            stream.skipNBytes(skipped);
            stream.mark(Integer.MAX_VALUE);
            final int read = between(0, expected.length - skipped);
            final var first = stream.readNBytes(read);
            stream.reset();
            assertThat(stream.readNBytes(read), equalTo(first));
            assertThat(first, equalTo(Arrays.copyOfRange(expected, skipped, skipped + read)));
        }
    }

    public void testResetReadsTheBytesAgainFromTheSource() throws IOException {
        final var source = source();
        final byte[] blob = drain(source.openStream());

        assertResetReadsTheBytesAgain(source.openStream(), blob);
    }

    public void testResetOfARangedStreamReadsTheBytesAgainFromTheSource() throws IOException {
        final var source = source();
        final byte[] blob = drain(source.openStream());
        final int offset = between(0, blob.length - 1);
        final int length = between(1, blob.length - offset);

        assertResetReadsTheBytesAgain(source.openRangedStream(offset, length), Arrays.copyOfRange(blob, offset, offset + length));
    }

    public void testRangesThatStartAndEndAtTheBoundariesOfTheParts() throws IOException {
        final var source = source();
        final byte[] blob = drain(source.openStream());
        final var header = readHeader(blob);
        final var ranges = new ArrayList<long[]>();
        ranges.add(new long[] { 0, header.headerSizeInBytes() });
        ranges.add(new long[] { header.headerSizeInBytes() - 1, 1 });
        ranges.add(new long[] { 1, header.headerSizeInBytes() });
        ranges.add(new long[] { 0, header.contentOffset() });
        ranges.add(new long[] { blob.length, 0 });
        for (var location : header.fileLocations().values()) {
            ranges.add(new long[] { location.offset(), location.fileLength() });
            ranges.add(new long[] { location.offset() - 1, 2 });
            ranges.add(new long[] { location.offset() + location.fileLength() - 1, 1 });
        }

        for (var range : ranges) {
            final int offset = Math.toIntExact(range[0]);
            final int length = Math.toIntExact(range[1]);
            final var expected = Arrays.copyOfRange(blob, offset, offset + length);
            assertThat("stream [" + offset + ", " + length + "]", drain(source.openRangedStream(offset, length)), equalTo(expected));
            final var output = new ByteArrayOutputStream();
            source.getBytesByRange(offset, length, output);
            assertThat("range [" + offset + ", " + length + "]", output.toByteArray(), equalTo(expected));
        }
    }

    public void testSkipAndResetOfAnAbortedMergeFail() throws IOException {
        final var source = source();
        // skip and reset open the slices without going through read
        final var fresh = source.openStream();
        final var freshRanged = source.openRangedStream(0, source.length());
        final var marked = source.openStream();
        marked.mark(Integer.MAX_VALUE);
        assertThat(marked.read(), not(equalTo(-1)));

        aborted.set(true);

        expectThrows(MergePolicy.MergeAbortedException.class, () -> fresh.skip(1));
        expectThrows(MergePolicy.MergeAbortedException.class, () -> freshRanged.skip(1));
        expectThrows(MergePolicy.MergeAbortedException.class, marked::reset);
        fresh.close();
        freshRanged.close();
        marked.close();
        assertTrue(source.decRef());
    }

    public void testAFileThatIsGoneFailsTheReadThatReachesItAndNotTheOpen() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        final var source = source(segment, null);
        final byte[] blob = drain(source.openStream());
        final var files = readHeader(blob).fileLocations().entrySet().stream().toList();
        directory.setCheckIndexOnClose(false);
        directory.deleteFile(files.getLast().getKey());

        final var stream = source.openStream();
        final var ranged = source.openRangedStream(0, source.length());

        expectThrows(IOException.class, () -> drain(stream));
        expectThrows(IOException.class, () -> drain(ranged));
        expectThrows(IOException.class, () -> source.getBytesByRange(0, source.length(), new ByteArrayOutputStream()));
        assertTrue("the streams released their references", source.decRef());
    }

    public void testReadsFailOnceTheMergeIsAborted() throws IOException {
        final var source = source();
        final var stream = source.openStream();
        final var ranged = source.openRangedStream(0, source.length());
        // the first read opens the part of the blob, so that the reads that follow are the ones that fail
        assertThat(stream.read(), not(equalTo(-1)));
        assertThat(ranged.read(), not(equalTo(-1)));
        final long offset = between(0, Math.toIntExact(source.length()) - 1);
        final long length = between(1, Math.toIntExact(source.length() - offset));

        aborted.set(true);

        expectThrows(MergePolicy.MergeAbortedException.class, () -> stream.read(new byte[1], 0, 1));
        expectThrows(MergePolicy.MergeAbortedException.class, ranged::read);
        expectThrows(MergePolicy.MergeAbortedException.class, source::openStream);
        expectThrows(MergePolicy.MergeAbortedException.class, () -> source.openRangedStream(offset, length));
        expectThrows(MergePolicy.MergeAbortedException.class, () -> source.getBytesByRange(offset, length, new ByteArrayOutputStream()));
        stream.close();
        ranged.close();
        assertTrue(source.decRef());
    }

    public void testAbortIsCheckedOnceEveryIntervalOfBytesRead() throws IOException {
        final long interval = between(2, 20);
        final var segment = mergedSegment(randomBoolean());
        final var source = MergeBlobUploadSource.create(shardId, primaryTerm, segment, null, false, 0, 0, aborted::get, interval);
        final long headerLength = assertBlobLayout(segment, source).headerSizeInBytes();
        assertThat("the header is longer than the interval", headerLength, greaterThan(interval + 1));
        final var stream = source.openStream();
        final var ranged = source.openRangedStream(0, source.length());

        // the first read opens the part of the blob, so that the reads that follow are the ones that are checked
        assertThat(stream.read(), not(equalTo(-1)));
        assertThat(ranged.read(), not(equalTo(-1)));

        aborted.set(true);

        for (long i = 1; i < interval; i++) {
            assertThat(stream.read(), not(equalTo(-1)));
            assertThat(ranged.read(new byte[1], 0, 1), equalTo(1));
        }
        expectThrows(MergePolicy.MergeAbortedException.class, stream::read);
        expectThrows(MergePolicy.MergeAbortedException.class, () -> ranged.read(new byte[1], 0, 1));
        stream.close();
        ranged.close();
        assertTrue(source.decRef());
    }

    public void testRangeInsideAFileOfAnAbortedMergeWhoseFilesAreDeletedFailsWithTheAbort() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        final var source = source(segment, null);
        final var header = assertBlobLayout(segment, source);
        final var file = randomFrom(header.fileLocations().entrySet());
        directory.setCheckIndexOnClose(false);
        directory.deleteFile(file.getKey());

        aborted.set(true);

        // the range starts and ends inside the file, so the file is opened for a part of it
        final long offset = file.getValue().offset() + between(0, Math.toIntExact(file.getValue().fileLength()) - 1);
        final long length = between(1, Math.toIntExact(file.getValue().offset() + file.getValue().fileLength() - offset));
        expectThrows(MergePolicy.MergeAbortedException.class, () -> source.getBytesByRange(offset, length, new ByteArrayOutputStream()));
        assertTrue(source.decRef());
    }

    public void testReplicatedBytesOfAnAbortedMergeFailToo() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        // a cache region of one byte needs the replication of all the files
        final var source = MergeBlobUploadSource.create(shardId, primaryTerm, segment, null, true, 1, 0, aborted::get, EVERY_READ);
        final var header = assertBlobLayout(segment, source);
        final long replicatedLength = header.contentOffset() - header.headerSizeInBytes();
        assertThat(replicatedLength, greaterThan(0L));
        final var ranged = source.openRangedStream(header.headerSizeInBytes(), replicatedLength);
        // the first read opens the replicated bytes, so that the read that follows is the one that fails
        assertThat(ranged.read(), not(equalTo(-1)));

        aborted.set(true);

        expectThrows(MergePolicy.MergeAbortedException.class, ranged::read);
        expectThrows(
            MergePolicy.MergeAbortedException.class,
            () -> source.getBytesByRange(header.headerSizeInBytes(), replicatedLength, new ByteArrayOutputStream())
        );
        ranged.close();
        assertTrue(source.decRef());
    }

    public void testStreamsHoldTheSourceUntilTheyAreClosedAndFailAfterTheLastReference() throws IOException {
        final var source = source();
        final var stream = source.openStream();
        final var ranged = source.openRangedStream(0, source.length());

        assertFalse(source.decRef());
        assertTrue(source.hasReferences());
        assertThat(stream.readNBytes(1).length, equalTo(1));

        stream.close();
        stream.close();
        assertTrue("the other stream still holds the source", source.hasReferences());
        ranged.close();
        ranged.close();
        assertFalse(source.hasReferences());
        expectThrows(AlreadyClosedException.class, source::openStream);
        expectThrows(AlreadyClosedException.class, () -> source.openRangedStream(0, source.length()));
        expectThrows(AlreadyClosedException.class, () -> source.getBytesByRange(0, source.length(), new ByteArrayOutputStream()));
    }

    public void testCorruptFileIsDetectedWhenItIsRead() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        final var source = source(segment, null);
        corrupt(randomFrom(segment.info.files()));

        expectThrows(CorruptIndexException.class, () -> drain(source.openStream()));
    }

    public void testCorruptFileIsDetectedAfterAResetInTheMiddleOfIt() throws IOException {
        final var segment = mergedSegment(randomBoolean());
        final var source = source(segment, null);
        final byte[] blob = drain(source.openStream());
        final var location = randomFrom(readHeader(blob).fileLocations().entrySet().stream().toList());
        final long fileOffset = location.getValue().offset();
        final long fileLength = location.getValue().fileLength();
        corrupt(location.getKey());
        final long skipped = between(1, Math.toIntExact(fileLength) - 2);

        try (var stream = source.openRangedStream(fileOffset + skipped, blob.length - fileOffset - skipped)) {
            stream.mark(Integer.MAX_VALUE);
            // the read stays inside the file, so that it is the part that is read after the reset that reaches its end
            assertThat(stream.readNBytes(between(1, Math.toIntExact(fileLength - skipped) - 1)).length, greaterThan(0));
            stream.reset();

            expectThrows(CorruptIndexException.class, () -> stream.readAllBytes());
        }
    }

    public void testRangeThatReachesTheEndOfACorruptFileDetectsItAndOneThatDoesNotReachItDoesNot() throws IOException {
        assertRangesOfACorruptFile(false);
    }

    public void testRangeThatReachesTheEndOfTheCorruptLastFileDetectsItAndOneThatDoesNotReachItDoesNot() throws IOException {
        assertRangesOfACorruptFile(true);
    }

    private void assertRangesOfACorruptFile(boolean lastFile) throws IOException {
        final var segment = mergedSegment(randomBoolean());
        final var source = source(segment, null);
        final byte[] blob = drain(source.openStream());
        final var files = readHeader(blob).fileLocations().entrySet().stream().toList();
        final var location = lastFile ? files.getLast() : randomFrom(files);
        final long fileOffset = location.getValue().offset();
        final long fileLength = location.getValue().fileLength();
        corrupt(location.getKey());

        // the range can start at the start of the file, which is not skipped, or in it
        for (long skipped : new long[] { 0, between(1, Math.toIntExact(fileLength) - 2) }) {
            expectThrows(CorruptIndexException.class, () -> drain(source.openRangedStream(fileOffset + skipped, fileLength - skipped)));
            // the range can start before the file and end exactly where it ends
            expectThrows(CorruptIndexException.class, () -> drain(source.openRangedStream(0, fileOffset + fileLength)));
            // and it can start in the file and go on after its end, as the part of a large file that has its tail
            expectThrows(
                CorruptIndexException.class,
                () -> drain(source.openRangedStream(fileOffset + skipped, blob.length - fileOffset - skipped))
            );

            // the bytes are not verified, so they are the ones of the corrupt file
            final int length = between(1, Math.toIntExact(fileLength - skipped) - 1);
            final int start = Math.toIntExact(skipped);
            assertThat(
                drain(source.openRangedStream(fileOffset + skipped, length)),
                equalTo(Arrays.copyOfRange(readFile(location.getKey()), start, start + length))
            );

            // the bytes written to an output are not verified either, also when the range reaches the end of the file
            final byte[] corruptFile = readFile(location.getKey());
            for (long writtenLength : new long[] { length, fileLength - skipped }) {
                final var output = new ByteArrayOutputStream();
                source.getBytesByRange(fileOffset + skipped, writtenLength, output);
                assertThat(output.toByteArray(), equalTo(Arrays.copyOfRange(corruptFile, start, start + Math.toIntExact(writtenLength))));
            }
        }
    }
}
