/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.OutputStreamDataOutput;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.OutputStreamStreamOutput;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.BufferedChecksumStreamInput;
import org.elasticsearch.index.translog.BufferedChecksumStreamOutput;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.io.OutputStream;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;

/// What the headers of the blobs of a shard have in common: how the shard is written to and read from the XContent of a header, and the
/// checksums that frame it.
final class BlobHeaders {

    private BlobHeaders() {}

    /// Writes a codec header, the length of the XContent, a checksum, the XContent, and a checksum.
    ///
    /// @return the size in bytes of what was written
    static long writeHeader(OutputStream outputStream, String codec, int version, BytesReference xContent) throws IOException {
        final var positionTracking = new OutputStreamStreamOutput(outputStream);
        final var out = new BufferedChecksumStreamOutput(positionTracking);
        CodecUtil.writeHeader(new OutputStreamDataOutput(out), codec, version);
        out.writeInt(xContent.length());
        out.writeInt((int) out.getChecksum());
        xContent.writeTo(out);
        out.writeInt((int) out.getChecksum());
        out.flush();
        return positionTracking.position();
    }

    /// Reads the checksum that follows what was read so far from the input and verifies it.
    ///
    /// @throws CorruptIndexException if the checksum does not match
    static void verifyChecksum(BufferedChecksumStreamInput input) throws IOException {
        long actualChecksum = input.getChecksum();
        long expectedChecksum = Integer.toUnsignedLong(input.readInt());
        if (actualChecksum != expectedChecksum) {
            throw new CorruptIndexException(
                "checksum verification failed - expected: 0x"
                    + Long.toHexString(expectedChecksum)
                    + ", got: 0x"
                    + Long.toHexString(actualChecksum),
                input.getSource()
            );
        }
    }

    static final ParseField SHARD_ID = new ParseField("shard_id");

    static void shardIdXContent(ShardId shardId, XContentBuilder b) throws IOException {
        // Can't use ShardId#toXContent because it loses index_uuid
        b.startObject(SHARD_ID.getPreferredName()).field("index", shardId.getIndex()).field("id", shardId.id()).endObject();
    }

    static final ConstructingObjectParser<ShardId, Void> SHARD_ID_PARSER = new ConstructingObjectParser<>(
        SHARD_ID.getPreferredName(),
        args -> new ShardId((Index) args[0], (int) args[1])
    );

    static {
        SHARD_ID_PARSER.declareObject(constructorArg(), (p, c) -> Index.fromXContent(p), new ParseField("index"));
        SHARD_ID_PARSER.declareInt(constructorArg(), new ParseField("id"));
    }
}
