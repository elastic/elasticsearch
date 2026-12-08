/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.codecs.CodecUtil;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.XContentTestUtils;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges.InternalFileReplicatedRange;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class MergeBlobHeaderSerializationTests extends AbstractWireSerializingTestCase<MergeBlobHeader> {

    @Override
    protected Writeable.Reader<MergeBlobHeader> instanceReader() {
        return MergeBlobHeader::readFromTransport;
    }

    @Override
    protected MergeBlobHeader createTestInstance() {
        return randomHeader();
    }

    @Override
    protected MergeBlobHeader mutateInstance(MergeBlobHeader instance) {
        return switch (between(0, 5)) {
            case 0 -> new MergeBlobHeader(
                randomValueOtherThan(instance.shardId(), MergeBlobHeaderSerializationTests::randomShardId),
                instance.blob(),
                instance.files(),
                instance.replicatedRanges(),
                instance.timestampFieldValueRange(),
                instance.headerSizeInBytes()
            );
            case 1 -> new MergeBlobHeader(
                instance.shardId(),
                randomValueOtherThan(instance.blob(), MergeBlobTests::randomMergeBlob),
                instance.files(),
                instance.replicatedRanges(),
                instance.timestampFieldValueRange(),
                instance.headerSizeInBytes()
            );
            case 2 -> new MergeBlobHeader(
                instance.shardId(),
                instance.blob(),
                // one more file, which keeps the ranges in the content and the files sorted
                Stream.concat(
                    instance.files().stream(),
                    Stream.of(new InternalFile("another-file", instance.files().getLast().length() + between(0, 100)))
                ).toList(),
                instance.replicatedRanges(),
                instance.timestampFieldValueRange(),
                instance.headerSizeInBytes()
            );
            case 3 -> new MergeBlobHeader(
                instance.shardId(),
                instance.blob(),
                instance.files(),
                instance.replicatedRanges().isEmpty()
                    ? InternalFilesReplicatedRanges.from(List.of(new InternalFileReplicatedRange(0, (short) 1)))
                    : InternalFilesReplicatedRanges.EMPTY,
                instance.timestampFieldValueRange(),
                instance.headerSizeInBytes()
            );
            case 4 -> new MergeBlobHeader(
                instance.shardId(),
                instance.blob(),
                instance.files(),
                instance.replicatedRanges(),
                randomValueOtherThan(
                    instance.timestampFieldValueRange(),
                    () -> randomBoolean() ? null : new TimestampFieldValueRange(0, 10)
                ),
                instance.headerSizeInBytes()
            );
            case 5 -> new MergeBlobHeader(
                instance.shardId(),
                instance.blob(),
                instance.files(),
                instance.replicatedRanges(),
                instance.timestampFieldValueRange(),
                randomValueOtherThan(instance.headerSizeInBytes(), () -> randomLongBetween(1, 1L << 20))
            );
            default -> throw new AssertionError();
        };
    }

    private static ShardId randomShardId() {
        return new ShardId(randomAlphaOfLength(8), UUIDs.randomBase64UUID(random()), between(0, 5));
    }

    static MergeBlobHeader randomHeader() {
        final var files = new ArrayList<InternalFile>();
        long contentLength = 0;
        for (int i = 0, count = between(1, 5); i < count; i++) {
            final long length = randomLongBetween(1, 1L << 20);
            files.add(new InternalFile("file-" + i, length));
            contentLength += length;
        }
        files.sort(Comparator.comparingLong(InternalFile::length));

        final var ranges = new ArrayList<InternalFileReplicatedRange>();
        long position = 0;
        for (int i = 0, count = between(0, 5); i < count; i++) {
            final long maxLength = Math.min(2_000, contentLength - position);
            if (maxLength < 1) {
                break;
            }
            final short length = (short) between(1, Math.toIntExact(maxLength));
            ranges.add(new InternalFileReplicatedRange(position, length));
            position += length + randomLongBetween(0, (contentLength - position - length) / 2);
        }

        final long minTimestamp = randomLongBetween(0, 1L << 40);
        final var timestampRange = randomBoolean() ? null : new TimestampFieldValueRange(minTimestamp, minTimestamp + between(0, 1 << 30));
        return MergeBlobHeader.create(
            randomShardId(),
            MergeBlobTests.randomMergeBlob(),
            files,
            InternalFilesReplicatedRanges.from(ranges),
            timestampRange
        );
    }

    private static MergeBlobHeader headerWithOneFile(List<InternalFileReplicatedRange> ranges) {
        return MergeBlobHeader.create(
            randomShardId(),
            MergeBlobTests.randomMergeBlob(),
            List.of(new InternalFile("file", 100)),
            InternalFilesReplicatedRanges.from(ranges),
            null
        );
    }

    private static byte[] write(MergeBlobHeader header) throws IOException {
        final var out = new ByteArrayOutputStream();
        header.writeToBlob(out);
        assertThat(header.headerSizeInBytes(), equalTo((long) out.size()));
        return out.toByteArray();
    }

    private static MergeBlobHeader read(byte[] bytes) throws IOException {
        return MergeBlobHeader.readFromBlob(new BytesArray(bytes).streamInput());
    }

    /// What the header has after its codec header and the length, which is what the XContent is stored as.
    private static BytesReference xContentOf(byte[] header) {
        final int xContentLength = new BytesArray(header).getInt(CodecUtil.headerLength(MergeBlobHeader.CODEC));
        final int xContentStart = CodecUtil.headerLength(MergeBlobHeader.CODEC) + 2 * Integer.BYTES;
        return new BytesArray(header, xContentStart, xContentLength);
    }

    private static byte[] framed(BytesReference xContent) throws IOException {
        final var out = new ByteArrayOutputStream();
        BlobHeaders.writeHeader(out, MergeBlobHeader.CODEC, MergeBlobHeader.VERSION, xContent);
        return out.toByteArray();
    }

    /// The header as it is stored, with a change to what its XContent has.
    private static byte[] withChange(MergeBlobHeader header, Consumer<Map<String, Object>> change) throws IOException {
        final var xContent = XContentHelper.convertToMap(xContentOf(write(header)), true, XContentType.SMILE).v2();
        change.accept(xContent);
        try (var builder = XContentFactory.smileBuilder()) {
            return framed(BytesReference.bytes(builder.map(xContent)));
        }
    }

    private static void assertRejected(byte[] bytes, String reason) {
        Throwable cause = expectThrows(IOException.class, () -> read(bytes));
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertThat(cause.getMessage(), containsString(reason));
    }

    public void testRoundTrip() throws IOException {
        final var header = randomHeader();

        assertThat(read(write(header)), equalTo(header));
    }

    public void testReadingStopsAtTheEndOfTheHeader() throws IOException {
        final var header = randomHeader();
        final var rest = randomByteArrayOfLength(between(1, 1_000));
        final var blob = new ByteArrayOutputStream();
        blob.write(write(header));
        blob.write(rest);

        final var in = new BytesArray(blob.toByteArray()).streamInput();

        assertThat(MergeBlobHeader.readFromBlob(in), equalTo(header));
        assertThat(in.available(), equalTo(rest.length));
    }

    public void testDetectsCorruption() throws IOException {
        final var bytes = write(randomHeader());
        bytes[between(0, bytes.length - 1)] ^= (byte) between(1, 255);

        expectThrows(IOException.class, () -> read(bytes));
    }

    @SuppressWarnings("unchecked")
    public void testIgnoresUnknownFields() throws IOException {
        final var header = randomHeader();

        final var bytes = withChange(header, xContent -> {
            xContent.put("a_future_field", "value");
            xContent.put("a_future_object", Map.of("nested", between(0, 10)));
            for (var file : (List<Map<String, Object>>) xContent.get("files")) {
                file.put("a_future_file_field", between(0, 10));
            }
            for (var range : (List<Map<String, Object>>) xContent.get("internal_files_replicated_ranges")) {
                range.put("a_future_range_field", between(0, 10));
            }
        });
        final var parsed = read(bytes);

        // the size is the one of the header that was read, which has more fields than the one that this version writes
        assertThat(parsed.headerSizeInBytes(), equalTo((long) bytes.length));
        assertThat(parsed.shardId(), equalTo(header.shardId()));
        assertThat(parsed.blob(), equalTo(header.blob()));
        assertThat(parsed.files(), equalTo(header.files()));
        assertThat(parsed.replicatedRanges(), equalTo(header.replicatedRanges()));
        assertThat(parsed.timestampFieldValueRange(), equalTo(header.timestampFieldValueRange()));
    }

    public void testDoesNotWriteAHeaderThatChangesSize() throws IOException {
        final var parsed = read(withChange(randomHeader(), xContent -> xContent.put("a_future_field", "value")));
        final var out = new ByteArrayOutputStream();

        expectThrows(IllegalStateException.class, () -> parsed.writeToBlob(out));

        assertThat(out.size(), equalTo(0));
    }

    public void testIgnoresRandomUnknownFields() throws IOException {
        final var header = randomHeader();

        // the shard and the timestamp range are parsed by the parsers of the header of a compound commit, which are not lenient
        final var xContent = XContentTestUtils.insertRandomFields(
            XContentType.SMILE,
            xContentOf(write(header)),
            path -> path.startsWith("shard_id") || path.startsWith("timestamp_field_value_range"),
            random()
        );
        final var bytes = framed(xContent);
        final var parsed = read(bytes);

        assertThat(parsed.headerSizeInBytes(), equalTo((long) bytes.length));
        assertThat(parsed.shardId(), equalTo(header.shardId()));
        assertThat(parsed.blob(), equalTo(header.blob()));
        assertThat(parsed.files(), equalTo(header.files()));
        assertThat(parsed.replicatedRanges(), equalTo(header.replicatedRanges()));
        assertThat(parsed.timestampFieldValueRange(), equalTo(header.timestampFieldValueRange()));
    }

    public void testRejectsInvalidReplicatedRangesWhenReading() throws IOException {
        final var valid = List.of(new InternalFileReplicatedRange(0, (short) 10), new InternalFileReplicatedRange(50, (short) 10));
        assertThat(read(withChange(headerWithOneFile(valid), xContent -> {})).replicatedRanges().replicatedRanges(), equalTo(valid));

        final var cases = new Object[][] {
            { new long[][] { { 0, 0 } }, "invalid replicated range" },
            { new long[][] { { -1, 10 } }, "invalid replicated range" },
            { new long[][] { { 0, 65_546 } }, "invalid replicated range" },
            { new long[][] { { 0, 40_000 } }, "invalid replicated range" },
            { new long[][] { { 50, 10 }, { 0, 10 } }, "not sorted or overlap" },
            { new long[][] { { 0, 10 }, { 5, 10 } }, "not sorted or overlap" },
            { new long[][] { { Long.MAX_VALUE, 10 }, { 0, 10 } }, "not sorted or overlap" },
            { new long[][] { { 1_000, 10 } }, "out of the content" } };
        for (var testCase : cases) {
            final var ranges = new ArrayList<Map<String, Object>>();
            for (var range : (long[][]) testCase[0]) {
                ranges.add(Map.of("position", range[0], "length", range[1]));
            }

            assertRejected(
                withChange(headerWithOneFile(valid), xContent -> xContent.put("internal_files_replicated_ranges", ranges)),
                (String) testCase[1]
            );
        }
    }

    public void testRejectsFractionalReplicatedRangeValues() throws IOException {
        final var header = headerWithOneFile(List.of());

        assertRejected(
            withChange(
                header,
                xContent -> xContent.put("internal_files_replicated_ranges", List.of(Map.of("position", -0.5, "length", 10)))
            ),
            "-0.5"
        );
        assertRejected(
            withChange(
                header,
                xContent -> xContent.put("internal_files_replicated_ranges", List.of(Map.of("position", 0, "length", 10.5)))
            ),
            "10.5"
        );
    }

    public void testReplicatedRangesAreMandatory() throws IOException {
        final var header = headerWithOneFile(List.of());
        assertThat(read(withChange(header, xContent -> {})), equalTo(header));

        assertRejected(
            withChange(header, xContent -> xContent.remove("internal_files_replicated_ranges")),
            "internal_files_replicated_ranges"
        );
    }

    public void testRejectsBlobNamesThatAreNotOfMergeBlobs() throws IOException {
        final var header = randomHeader();
        assertThat(read(withChange(header, xContent -> {})), equalTo(header));

        assertRejected(withChange(header, xContent -> xContent.put("blob_name", MergeBlob.PREFIX + "not-a-segment-id")), "segment id");
        assertRejected(withChange(header, xContent -> xContent.put("blob_name", "not-a-blob-name")), "unrecognized blob name");
        final var commit = new BccBlob(new PrimaryTermAndGeneration(header.blob().primaryTerm(), between(1, 100)));
        assertRejected(withChange(header, xContent -> xContent.put("blob_name", commit.blobName())), "is not the name of a merge blob");
    }

    public void testRejectsNegativePrimaryTerms() throws IOException {
        final var header = randomHeader();

        assertRejected(withChange(header, xContent -> xContent.put("primary_term", -1)), "negative primary term");
    }

    @SuppressWarnings("unchecked")
    public void testRejectsDuplicateFileNamesWhenReading() throws IOException {
        final var header = randomHeader();

        assertRejected(withChange(header, xContent -> {
            final var files = (List<Map<String, Object>>) xContent.get("files");
            files.add(files.getFirst());
        }), "duplicate file");
    }

    @SuppressWarnings("unchecked")
    public void testRejectsFilesThatAreNotSortedByLengthWhenReading() throws IOException {
        final var header = MergeBlobHeader.create(
            randomShardId(),
            MergeBlobTests.randomMergeBlob(),
            List.of(new InternalFile("small", 10), new InternalFile("same", 10), new InternalFile("large", 20)),
            InternalFilesReplicatedRanges.EMPTY,
            null
        );
        assertThat(read(withChange(header, xContent -> {})), equalTo(header));

        assertRejected(
            withChange(header, xContent -> Collections.reverse((List<Map<String, Object>>) xContent.get("files"))),
            "not sorted"
        );
    }

    public void testRejectsTruncatedAndUnsupportedHeaders() throws IOException {
        final var bytes = write(randomHeader());
        expectThrows(IOException.class, () -> read(Arrays.copyOf(bytes, between(0, bytes.length - 1))));

        final int xContentStart = CodecUtil.headerLength(MergeBlobHeader.CODEC) + 2 * Integer.BYTES;
        final var xContent = new BytesArray(bytes, xContentStart, bytes.length - xContentStart - Integer.BYTES);
        final var newer = new ByteArrayOutputStream();
        BlobHeaders.writeHeader(newer, MergeBlobHeader.CODEC, MergeBlobHeader.VERSION + 1, xContent);
        expectThrows(IOException.class, () -> read(newer.toByteArray()));
    }

    public void testHeaderSizeFromPrefix() throws IOException {
        final var bytes = write(randomHeader());

        assertThat(
            MergeBlobHeader.headerSizeFromPrefix(new BytesArray(bytes, 0, MergeBlobHeader.prefixLength())),
            equalTo((long) bytes.length)
        );
        // more than the prefix is fine
        assertThat(MergeBlobHeader.headerSizeFromPrefix(new BytesArray(bytes)), equalTo((long) bytes.length));
        // too short
        expectThrows(
            IOException.class,
            () -> MergeBlobHeader.headerSizeFromPrefix(new BytesArray(bytes, 0, between(0, MergeBlobHeader.prefixLength() - 1)))
        );
        // not the start of a merge blob header
        expectThrows(
            IOException.class,
            () -> MergeBlobHeader.headerSizeFromPrefix(new BytesArray(randomByteArrayOfLength(MergeBlobHeader.prefixLength())))
        );
        // a corrupted length
        final var corrupted = bytes.clone();
        corrupted[between(CodecUtil.headerLength(MergeBlobHeader.CODEC), MergeBlobHeader.prefixLength() - 1)] ^= (byte) between(1, 255);
        expectThrows(
            IOException.class,
            () -> MergeBlobHeader.headerSizeFromPrefix(new BytesArray(corrupted, 0, MergeBlobHeader.prefixLength()))
        );
    }

    public void testBlobLength() {
        final var header = randomHeader();

        assertThat(
            header.blobLength(),
            equalTo(header.headerSizeInBytes() + header.replicatedRanges().dataSizeInBytes() + header.contentLength())
        );
    }

    public void testFileLocations() {
        final var header = randomHeader();

        final var locations = header.fileLocations();

        assertThat(List.copyOf(locations.keySet()), equalTo(header.files().stream().map(InternalFile::name).toList()));
        long offset = header.contentOffset();
        for (var file : header.files()) {
            final var location = locations.get(file.name());
            assertThat(location.blob(), equalTo(header.blob()));
            assertThat(location.offset(), equalTo(offset));
            assertThat(location.fileLength(), equalTo(file.length()));
            offset += file.length();
        }
        assertThat(offset, equalTo(header.blobLength()));
    }

    public void testRejectsInvalidHeaders() {
        final var shardId = randomShardId();
        final var blob = MergeBlobTests.randomMergeBlob();
        final var noRanges = InternalFilesReplicatedRanges.EMPTY;

        // no files, and files that are empty
        expectThrows(IllegalArgumentException.class, () -> MergeBlobHeader.create(shardId, blob, List.of(), noRanges, null));
        expectThrows(
            IllegalArgumentException.class,
            () -> MergeBlobHeader.create(shardId, blob, List.of(new InternalFile("file", 0)), noRanges, null)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> MergeBlobHeader.create(shardId, blob, List.of(new InternalFile("file", -1)), noRanges, null)
        );
        // files that are not sorted by length
        expectThrows(
            IllegalArgumentException.class,
            () -> MergeBlobHeader.create(shardId, blob, List.of(new InternalFile("a", 20), new InternalFile("b", 10)), noRanges, null)
        );
        // the same file twice
        expectThrows(
            IllegalArgumentException.class,
            () -> MergeBlobHeader.create(shardId, blob, List.of(new InternalFile("file", 10), new InternalFile("file", 20)), noRanges, null)
        );
        // files that are too long to add
        expectThrows(
            ArithmeticException.class,
            () -> MergeBlobHeader.create(
                shardId,
                blob,
                List.of(new InternalFile("a", 1), new InternalFile("b", Long.MAX_VALUE)),
                noRanges,
                null
            )
        );
        // a blob that is too long once the header is added
        expectThrows(
            ArithmeticException.class,
            () -> new MergeBlobHeader(shardId, blob, List.of(new InternalFile("file", Long.MAX_VALUE)), noRanges, null, 1)
        );
        // a range out of the content
        expectThrows(
            IllegalArgumentException.class,
            () -> MergeBlobHeader.create(
                shardId,
                blob,
                List.of(new InternalFile("file", 100)),
                InternalFilesReplicatedRanges.from(List.of(new InternalFileReplicatedRange(95, (short) 6))),
                null
            )
        );
        // a negative primary term, and a size that is not positive
        expectThrows(
            IllegalArgumentException.class,
            () -> MergeBlobHeader.create(
                shardId,
                new MergeBlob(blob.blobName(), -1),
                List.of(new InternalFile("file", 100)),
                noRanges,
                null
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new MergeBlobHeader(shardId, blob, List.of(new InternalFile("file", 100)), noRanges, null, 0)
        );
    }
}
