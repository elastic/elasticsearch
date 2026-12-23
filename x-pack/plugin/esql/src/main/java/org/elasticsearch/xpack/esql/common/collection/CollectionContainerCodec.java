/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.ByteBufferStreamInput;
import org.elasticsearch.common.io.stream.ReleasableBytesStreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Stores a {@link CollectionContainer} as a single bytes value: the name and type of each field, then the page of objects. The
 * page uses the blocks' own wire format, so every type and multivalue a block holds survives, and the names and types let any
 * node turn the value into objects without the plan that wrote it. Producer and consumer can be nodes of different versions, so
 * both read and write the value at {@link #VERSION}.
 * <p>
 * The value travels as plain bytes, so nothing checks it against the version of the node that will read it. A producer must only
 * write what every node that may read the value supports:
 * </p>
 * <ul>
 *     <li>A field's type must be {@linkplain DataType#supportedVersion() supported} by the oldest of those nodes. An older node
 *     fails to {@link #decode} a type it does not know. Fields of an index are checked when they are resolved, and an unsupported
 *     one becomes {@link DataType#UNSUPPORTED}. A producer that takes its types from elsewhere has to check them itself.</li>
 *     <li>A leading format byte names the layout of the rest, so a reader rejects a layout it does not know instead of misreading
 *     it. That does not make a new layout safe to write: it needs a transport version of its own, and the layout before it has to
 *     be written until every node supports that version.</li>
 * </ul>
 */
public final class CollectionContainerCodec {
    private CollectionContainerCodec() {}

    public static final TransportVersion VERSION = TransportVersion.fromName("esql_collection_container");

    /** The most bytes the encoding of a single collection may take, which bounds one value of a column of collections. */
    public static final int MAX_ENCODED_BYTES = 1 << 20;

    /** The first byte of every encoding, which names how the rest is laid out. */
    static final byte FORMAT = 1;

    /**
     * The bytes of the variable length values {@code block} holds from {@code beginInclusive} to {@code endExclusive}, or 0 for
     * a block of another type. The encoding of a block built from these positions takes at least as many. A collection whose
     * fields hold more than the limit can be {@linkplain #checkValueBytes rejected} before its objects are copied and encoded.
     */
    public static long valueBytes(Block block, int beginInclusive, int endExclusive) {
        if (block.elementType() != ElementType.BYTES_REF) {
            return 0;
        }
        BytesRefBlock values = (BytesRefBlock) block;
        BytesRef scratch = new BytesRef();
        long bytes = 0;
        for (int p = beginInclusive; p < endExclusive; p++) {
            int first = values.getFirstValueIndex(p);
            for (int v = first; v < first + values.getValueCount(p); v++) {
                bytes += values.getBytesRef(v, scratch).length;
            }
        }
        return bytes;
    }

    /**
     * Fails if the {@link #valueBytes} of a collection alone are more than {@code maxBytes}. This never rejects a collection that
     * {@link #append} would take. The memory of the blocks being built is not limited here but by the circuit breaker: it can be
     * many times the encoding, because each block builder allocates whole memory pages.
     *
     * @param description names the collection in the error, for example {@code nested field [items] in one document}
     * @throws IllegalArgumentException if {@code valueBytes} is more than {@code maxBytes}
     */
    public static void checkValueBytes(long valueBytes, int maxBytes, String description) {
        if (valueBytes > maxBytes) {
            throw new IllegalArgumentException(
                "the objects of " + description + " hold at least [" + valueBytes + "] bytes, more than [" + maxBytes + "] bytes"
            );
        }
    }

    /**
     * Appends the encoded {@code collection} as one value of {@code target} and returns the bytes it takes. The encoding is
     * charged to the circuit breaker while it is built.
     *
     * @param description names the collection in the error, for example {@code nested field [items] in one document}
     * @throws IllegalArgumentException if the encoding takes more than {@code maxBytes}
     */
    public static int append(
        BytesRefBlock.Builder target,
        CollectionContainer collection,
        BlockFactory blockFactory,
        int maxBytes,
        String description
    ) {
        try (ReleasableBytesStreamOutput out = new ReleasableBytesStreamOutput(1024, blockFactory.bigArrays())) {
            out.setTransportVersion(VERSION);
            out.writeByte(FORMAT);
            out.writeStringCollection(collection.names());
            // Not DataType#writeTo: it checks each type against the stream's version, which is pinned to VERSION.
            out.writeCollection(collection.types(), (o, type) -> o.writeString(type.typeName()));
            collection.page().writeTo(out);
            int length = out.size();
            if (length > maxBytes) {
                throw new IllegalArgumentException(
                    "the objects of " + description + " take [" + length + "] bytes, more than [" + maxBytes + "] bytes"
                );
            }
            target.appendBytesReference(out.bytes());
            return length;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reads a value written by {@link #append} back into a {@link CollectionContainer} whose blocks are allocated from
     * {@code blockFactory}. The caller owns the result and must close it.
     *
     * @throws IllegalArgumentException if the value has an unknown format, or is not a valid {@link CollectionContainer}
     * @throws IOException if the value is malformed or names a type this node does not know
     */
    public static CollectionContainer decode(BlockFactory blockFactory, BytesRef bytes) throws IOException {
        try (
            BlockStreamInput in = new BlockStreamInput(
                new ByteBufferStreamInput(ByteBuffer.wrap(bytes.bytes, bytes.offset, bytes.length)),
                blockFactory
            )
        ) {
            in.setTransportVersion(VERSION);
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IllegalArgumentException("unknown collection container format [" + format + "]");
            }
            List<String> names = in.readStringCollectionAsImmutableList();
            List<DataType> types = new ArrayList<>(names.size());
            for (int i = in.readVInt(); i > 0; i--) {
                types.add(DataType.readFrom(in.readString()));
            }
            Page page = new Page(in);
            CollectionContainer collection = null;
            try {
                collection = new CollectionContainer(names, types, page);
                return collection;
            } finally {
                if (collection == null) {
                    page.releaseBlocks();
                }
            }
        }
    }
}
