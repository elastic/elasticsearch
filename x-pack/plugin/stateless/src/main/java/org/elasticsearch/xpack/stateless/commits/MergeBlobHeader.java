/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.InputStreamDataInput;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.BufferedChecksumStreamInput;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges.InternalFileReplicatedRange;

import java.io.IOException;
import java.io.OutputStream;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.SequencedMap;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;
import static org.elasticsearch.xpack.stateless.commits.BlobHeaders.SHARD_ID;
import static org.elasticsearch.xpack.stateless.commits.BlobHeaders.SHARD_ID_PARSER;
import static org.elasticsearch.xpack.stateless.commits.BlobHeaders.shardIdXContent;
import static org.elasticsearch.xpack.stateless.commits.BlobHeaders.verifyChecksum;

/// The header of a [merge blob][MergeBlob]: a blob that is uploaded independently of the batched compound commits (BCCs) and that
/// commits reference through [BlobLocation]s. A merge blob has the files of one merged segment, and only of one.
///
/// A blob is laid out like a compound commit without the commit information (the generation of the commit, the translog recovery start
/// file, the node that wrote it, and the files that it references from other blobs):
///
/// ```
/// +--------+-----------------------------+--------------------------------------------+
/// | header | replicated bytes            | content                                    |
/// |        | (copies of ranges of the    | +--------+--------+-----+--------+         |
/// |        |  content, in range order)   | | file 1 | file 2 | ... | file n |         |
/// |        |                             | +--------+--------+-----+--------+         |
/// +--------+-----------------------------+--------------------------------------------+
/// ```
///
/// - The content is made of the files, back to back from its start, sorted by length with the smallest first, which is the order of
///   `files`. The header only has their lengths. A merge blob is self-contained: its files are all in its own content, and the header
///   cannot refer to another blob.
/// - The replicated bytes are copies of ranges of the content, so that the headers and footers of large files can be read from the first
///   cache region of the blob, see [InternalFilesReplicatedRanges] and [BlobFileRanges]. The copies follow one another in the order of the
///   ranges.
///
/// The positions of the replicated ranges are relative to the start of the content, so that the header does not depend on its own size.
/// The content starts after the header and the replicated bytes.
///
/// ## The format of the header
///
/// The header is framed like the header of a compound commit, with a codec specific to merge blobs, like the file extension and the codec
/// of a Lucene file identify its format:
///
/// ```
/// +--------------+----------+------------+------------------------+------------+
/// | codec header | XContent | checksum 1 | XContent               | checksum 2 |
/// |              | length   |            |                        |            |
/// +--------------+----------+------------+------------------------+------------+
/// |<----------------------->|
///       covered by checksum 1
/// |<------------------------------------------------------------->|
///       covered by checksum 2
/// ```
///
/// - The codec header is Lucene's: a magic number, the name of the codec `stateless_merge_blob`, and the version of the format.
/// - The length of the XContent is an int, which is the number of bytes of the XContent.
/// - The checksum 1 is the CRC32 of the codec header and the length, as an int. It is verified before the length is used, because it is
///   what tells how many bytes to allocate and read, and to compute the size of the header from its prefix, see [#headerSizeFromPrefix].
/// - The XContent is a SMILE object, see below. The header is always XContent, whose parser ignores unknown fields so that fields can be
///   added later, except in the shard and in the timestamp range, which are parsed the same way as in the header of a compound commit.
///   Unlike that header, there is no older encoding to read.
/// - The checksum 2 is the CRC32 of everything that precedes it: the codec header, the length, the checksum 1 and the XContent. It is
///   verified before parsing, so that a change in a value that would still parse is detected.
///
/// The ints are big-endian. The size of the header is the one of the codec header, plus 4 bytes for each of the length and the two
/// checksums, plus the length of the XContent.
///
/// All the fields of the header except `headerSizeInBytes` are stored in the XContent. The size is derived on read from the codec header
/// and the length of the XContent:
///
/// ```json
/// {
///   "shard_id": { "index": { "index_name": ..., "index_uuid": ... }, "id": ... },
///   "blob_name": "stateless_merge_<segment id>",
///   "primary_term": ...,
///   "files": [ { "name": ..., "length": ... }, ... ],
///   "internal_files_replicated_ranges": [ { "position": ..., "length": ... }, ... ],
///   "timestamp_field_value_range": { "min_millis": ..., "max_millis": ... }   // only with a @timestamp field, otherwise absent
/// }
/// ```
///
/// @param shardId                   the shard that wrote the blob
/// @param blob                      the blob that this is the header of, which gives the [BlobLocation]s of its files, see [#fileLocations]
/// @param files                     the files stored in the content, in the order they appear in it, which is sorted by length with the
///                                  smallest first. There is at least one
/// @param replicatedRanges          the ranges of the content that are copied after the header
/// @param timestampFieldValueRange  the range of the values of the `@timestamp` field in the files, which is used to timestamp the cache
///                                  regions of the blob. It is `null` if there is no such field.
/// @param headerSizeInBytes         the size of the header in the blob, as it is stored. Use [#create] to have it computed.
public record MergeBlobHeader(
    ShardId shardId,
    MergeBlob blob,
    List<InternalFile> files,
    InternalFilesReplicatedRanges replicatedRanges,
    @Nullable TimestampFieldValueRange timestampFieldValueRange,
    long headerSizeInBytes
) implements Writeable {

    static final String CODEC = "stateless_merge_blob";
    static final int VERSION = 0;

    private static final ParseField BLOB_NAME = new ParseField("blob_name");
    private static final ParseField PRIMARY_TERM = new ParseField("primary_term");
    private static final ParseField FILES = new ParseField("files");
    private static final ParseField REPLICATED_RANGES = new ParseField("internal_files_replicated_ranges");
    private static final ParseField TIMESTAMP_FIELD_VALUE_RANGE = new ParseField("timestamp_field_value_range");

    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<MergeBlobHeader, Long> PARSER = new ConstructingObjectParser<>(
        "merge_blob_header",
        true,
        (args, headerSizeInBytes) -> new MergeBlobHeader(
            (ShardId) args[0],
            mergeBlob((String) args[1], (long) args[2]),
            (List<InternalFile>) args[3],
            replicatedRanges((List<InternalFileReplicatedRange>) args[4]),
            (TimestampFieldValueRange) args[5],
            headerSizeInBytes
        )
    );

    static {
        PARSER.declareObject(constructorArg(), (p, c) -> SHARD_ID_PARSER.parse(p, null), SHARD_ID);
        PARSER.declareString(constructorArg(), BLOB_NAME);
        PARSER.declareLong(constructorArg(), PRIMARY_TERM);
        PARSER.declareObjectArray(constructorArg(), (p, c) -> InternalFile.PARSER.parse(p, null), FILES);
        PARSER.declareObjectArray(constructorArg(), (p, c) -> InternalFileReplicatedRange.PARSER.parse(p, null), REPLICATED_RANGES);
        PARSER.declareObject(
            optionalConstructorArg(),
            (p, c) -> TimestampFieldValueRange.TIMESTAMP_FIELD_VALUE_RANGE_PARSER.parse(p, null),
            TIMESTAMP_FIELD_VALUE_RANGE
        );
    }

    public MergeBlobHeader {
        if (headerSizeInBytes <= 0) {
            throw new IllegalArgumentException("invalid header size [" + headerSizeInBytes + ']');
        }
        if (blob.primaryTerm() < 0) {
            throw new IllegalArgumentException("negative primary term in [" + blob + ']');
        }
        files = List.copyOf(files);
        replicatedRanges = InternalFilesReplicatedRanges.from(List.copyOf(replicatedRanges.replicatedRanges()));
        if (files.isEmpty()) {
            throw new IllegalArgumentException("a merge blob has no files");
        }
        final var names = new HashSet<String>();
        long contentLength = 0;
        InternalFile previousFile = null;
        for (var file : files) {
            if (file.length() <= 0) {
                throw new IllegalArgumentException("file [" + file.name() + "] has a length that is not positive [" + file.length() + ']');
            }
            if (names.add(file.name()) == false) {
                throw new IllegalArgumentException("duplicate file [" + file.name() + ']');
            }
            if (previousFile != null && previousFile.length() > file.length()) {
                throw new IllegalArgumentException("files are not sorted by length: " + previousFile + " is followed by " + file);
            }
            previousFile = file;
            contentLength = Math.addExact(contentLength, file.length());
        }
        // the length of the blob has to fit in a long
        Math.addExact(Math.addExact(headerSizeInBytes, replicatedRanges.dataSizeInBytes()), contentLength);
        for (var range : replicatedRanges.replicatedRanges()) {
            if (range.position() < 0 || range.length() <= 0 || range.position() > contentLength - range.length()) {
                throw new IllegalArgumentException("replicated range " + range + " is out of the content of length " + contentLength);
            }
        }
    }

    /// Creates the header of a blob that has the given files, computing the size of the header. The size is the length of the framed
    /// XContent, so this materializes the whole XContent of the header in memory to get it.
    public static MergeBlobHeader create(
        ShardId shardId,
        MergeBlob blob,
        List<InternalFile> files,
        InternalFilesReplicatedRanges replicatedRanges,
        @Nullable TimestampFieldValueRange timestampFieldValueRange
    ) {
        final int xContentLength;
        try {
            xContentLength = writeXContentHeader(shardId, blob, files, replicatedRanges, timestampFieldValueRange).length();
        } catch (IOException e) {
            throw new AssertionError("writing to memory does not fail", e);
        }
        return new MergeBlobHeader(shardId, blob, files, replicatedRanges, timestampFieldValueRange, headerSize(xContentLength));
    }

    private static InternalFilesReplicatedRanges replicatedRanges(List<InternalFileReplicatedRange> ranges) {
        InternalFileReplicatedRange previous = null;
        for (var range : ranges) {
            if (previous != null && previous.position() > range.position() - previous.length()) {
                throw new IllegalArgumentException("replicated ranges are not sorted or overlap: " + previous + " and " + range);
            }
            previous = range;
        }
        return InternalFilesReplicatedRanges.from(ranges);
    }

    private static MergeBlob mergeBlob(String blobName, long primaryTerm) {
        if (Blob.of(blobName, primaryTerm) instanceof MergeBlob blob) {
            return blob;
        }
        throw new IllegalArgumentException("[" + blobName + "] is not the name of a merge blob");
    }

    private static BytesReference writeXContentHeader(
        ShardId shardId,
        MergeBlob blob,
        List<InternalFile> files,
        InternalFilesReplicatedRanges replicatedRanges,
        @Nullable TimestampFieldValueRange timestampFieldValueRange
    ) throws IOException {
        final var bytesStreamOutput = new BytesStreamOutput();
        try (var b = new XContentBuilder(XContentType.SMILE.xContent(), bytesStreamOutput)) {
            b.startObject();
            shardIdXContent(shardId, b);
            b.field(BLOB_NAME.getPreferredName(), blob.blobName());
            b.field(PRIMARY_TERM.getPreferredName(), blob.primaryTerm());
            b.startArray(FILES.getPreferredName());
            for (var file : files) {
                file.toXContent(b, ToXContent.EMPTY_PARAMS);
            }
            b.endArray();
            replicatedRanges.toXContent(b, ToXContent.EMPTY_PARAMS);
            if (timestampFieldValueRange != null) {
                b.field(TIMESTAMP_FIELD_VALUE_RANGE.getPreferredName());
                timestampFieldValueRange.toXContent(b, ToXContent.EMPTY_PARAMS);
            }
            b.endObject();
        }
        return bytesStreamOutput.bytes();
    }

    /// Reads a header written by [#writeTo(StreamOutput)]. [#readFromBlob] reads a different format.
    public static MergeBlobHeader readFromTransport(StreamInput in) throws IOException {
        return new MergeBlobHeader(
            new ShardId(in),
            Blob.readFrom(in, MergeBlob.class),
            in.readCollectionAsImmutableList(InternalFile::new),
            replicatedRanges(in.readCollectionAsImmutableList(InternalFileReplicatedRange::fromStream)),
            in.readOptionalWriteable(TimestampFieldValueRange::new),
            in.readVLong()
        );
    }

    /// The prefix of a header is its first bytes, which have what is needed to know the size of the whole header: the codec header, the
    /// length of the XContent, and the checksum 1 that verifies them. See [#headerSizeFromPrefix].
    ///
    /// @return the length of the prefix of a header
    public static int prefixLength() {
        // the codec header, and two ints: the length of the XContent and the checksum 1
        return CodecUtil.headerLength(CODEC) + 2 * Integer.BYTES;
    }

    // the prefix + XContent + checksum
    private static long headerSize(int xContentLength) {
        return (long) prefixLength() + xContentLength + Integer.BYTES;
    }

    /// Gives the size of a header from its prefix, so that the size does not have to be known before reading a header. The prefix has the
    /// length of the rest of the header, which is all that is needed to compute the size.
    ///
    /// @param prefix the prefix of a header, which has [#prefixLength()] bytes. It can be followed by more bytes, which are not read.
    /// @return the size of the whole header, including the bytes of the prefix
    /// @throws IOException if the bytes are not the prefix of a header, there are too few of them, or the length in them is corrupted
    public static long headerSizeFromPrefix(BytesReference prefix) throws IOException {
        try {
            final int xContentLength = readXContentLength(new BufferedChecksumStreamInput(prefix.streamInput(), CODEC));
            if (xContentLength <= 0) {
                throw new IOException("XContent length that is not positive [" + xContentLength + ']');
            }
            return headerSize(xContentLength);
        } catch (Exception e) {
            throw new IOException("Failed to read the size of the merge blob header", e);
        }
    }

    /// Reads a header written by [#writeToBlob]. It reads exactly the bytes of the header from the stream, and does not close it.
    ///
    /// The header has two checksums. The first one is of the codec header and the length of the XContent, and is verified before the
    /// length is used, see [#readXContentLength]. The second one is of everything that precedes it, and is verified before the XContent
    /// is parsed, so that a change in a value that would still parse is detected.
    ///
    /// @throws IOException if the header cannot be read, is corrupted, or has an unsupported version
    public static MergeBlobHeader readFromBlob(StreamInput in) throws IOException {
        try {
            final var input = new BufferedChecksumStreamInput(in, CODEC);
            final int xContentLength = readXContentLength(input);
            final byte[] xContent = new byte[xContentLength];
            input.readBytes(xContent, 0, xContentLength);
            verifyChecksum(input);
            try (XContentParser parser = XContentType.SMILE.xContent().createParser(XContentParserConfiguration.EMPTY, xContent)) {
                return PARSER.parse(parser, headerSize(xContentLength));
            }
        } catch (Exception e) {
            throw new IOException("Failed to read merge blob header", e);
        }
    }

    /// Reads the codec header and the length of the XContent, and verifies the checksum that follows them.
    ///
    /// The length is what tells how many bytes the rest of the header has, so it is used before anything else of the header can be
    /// verified: to allocate the bytes of the XContent, and to compute the size of the header in [#headerSizeFromPrefix]. The checksum is
    /// what makes it safe to use, as otherwise a corrupted length would be a request for a huge allocation, or a huge read.
    ///
    /// @return the length of the XContent. It can still be zero or negative if it was written like that, which the callers have to handle.
    private static int readXContentLength(BufferedChecksumStreamInput input) throws IOException {
        CodecUtil.checkHeader(new InputStreamDataInput(input), CODEC, VERSION, VERSION);
        final int xContentLength = input.readInt();
        verifyChecksum(input);
        return xContentLength;
    }

    /// Writes the header with a codec header and checksums, which [#readFromBlob] verifies. The transport layer has its own format, see
    /// [#writeTo(StreamOutput)].
    ///
    /// @throws IllegalStateException before writing anything, if the header would not have its size once written, as it happens to a
    ///                               header that was read with fields that this version does not write
    public void writeToBlob(OutputStream outputStream) throws IOException {
        final var xContent = writeXContentHeader(shardId, blob, files, replicatedRanges, timestampFieldValueRange);
        final long size = headerSize(xContent.length());
        if (size != headerSizeInBytes) {
            throw new IllegalStateException("header of [" + headerSizeInBytes + "] bytes would be written as [" + size + "] bytes");
        }
        BlobHeaders.writeHeader(outputStream, CODEC, VERSION, xContent);
    }

    /// @return the length of the content, which is the total length of the files
    public long contentLength() {
        long contentLength = 0;
        for (var file : files) {
            contentLength = Math.addExact(contentLength, file.length());
        }
        return contentLength;
    }

    /// @return the length of the blob: the header, the replicated bytes and the content. A blob of any other length is truncated or
    /// corrupted.
    public long blobLength() {
        return Math.addExact(contentOffset(), contentLength());
    }

    /// @return the offset of the content in the blob
    public long contentOffset() {
        return Math.addExact(headerSizeInBytes, replicatedRanges.dataSizeInBytes());
    }

    /// @return the location in the blob of each of its files, in the order of the content
    public SequencedMap<String, BlobLocation> fileLocations() {
        long offset = contentOffset();
        final var locations = new LinkedHashMap<String, BlobLocation>();
        for (var file : files) {
            locations.put(file.name(), new BlobLocation(blob, offset, file.length()));
            offset += file.length();
        }
        return locations;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        shardId.writeTo(out);
        blob.writeTo(out);
        out.writeCollection(files);
        out.writeCollection(replicatedRanges.replicatedRanges());
        out.writeOptionalWriteable(timestampFieldValueRange);
        out.writeVLong(headerSizeInBytes);
    }
}
