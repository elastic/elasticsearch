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

/**
 * Stores a {@link CollectionContainer} as a single bytes value: a format byte, then the page of objects. The page uses the blocks'
 * own wire format, so every type and multivalue a block holds survives, written by {@link Page#writeValuesTo}: collections with
 * the same values give the same bytes, however the blocks that hold them are stored, which {@code DEDUP} and {@code LIMIT BY}
 * rely on as they compare and group the values of a column by their bytes. A child of a type whose blocks have no such encoding,
 * see {@link Block#writeValuesTo}, is written by its storage. The value holds no schema: the reader passes the
 * {@link CollectionSchema} the value was written with, which the plan knows. Producer and consumer can be nodes of different
 * versions, so both read and write the value at {@link #VERSION}.
 * <p>
 * A {@link DataType#NESTED} child holds, for each object, its own collection stored the same way, so a value can hold
 * collections inside collections. Decoding a value doesn't decode those: each is read, and checked against the child's schema,
 * only when it is decoded itself.
 * </p>
 * <p>
 * The value travels as plain bytes, so nothing checks it against the version of the node that will read it. A producer must only
 * write what every node that may read the value supports:
 * </p>
 * <ul>
 *     <li>A child's type must be {@linkplain DataType#supportedVersion() supported} by the oldest of those nodes. Fields of an
 *     index are checked when they are resolved, and an unsupported one becomes {@link DataType#UNSUPPORTED}. A producer that
 *     takes its types from elsewhere has to check them itself.</li>
 *     <li>A leading format byte names the layout of the rest, so a reader rejects a layout it does not know instead of misreading
 *     it. That does not make a new layout safe to write: it needs a transport version of its own, and the layout before it has to
 *     be written until every node supports that version.</li>
 *     <li>Every value of a column must be written in one layout, as values are compared by their bytes.</li>
 * </ul>
 */
public final class CollectionContainerCodec {
    private CollectionContainerCodec() {}

    public static final TransportVersion VERSION = TransportVersion.fromName("esql_collection_container");

    /** The first byte of every encoding, which names how the rest is laid out. */
    static final byte FORMAT = 1;

    /**
     * Appends the encoded {@code collection} as one value of {@code target} and returns the bytes it takes. The encoding is
     * charged to the circuit breaker while it is built.
     */
    public static int append(BytesRefBlock.Builder target, CollectionContainer collection, BlockFactory blockFactory) {
        try (ReleasableBytesStreamOutput out = new ReleasableBytesStreamOutput(1024, blockFactory.bigArrays())) {
            out.setTransportVersion(VERSION);
            out.writeByte(FORMAT);
            collection.page().writeValuesTo(out);
            int length = out.size();
            target.appendBytesReference(out.bytes());
            return length;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reads a value written by {@link #append} with {@code schema} back into a {@link CollectionContainer} whose blocks are
     * allocated from {@code blockFactory}. The collections a {@link DataType#NESTED} child holds stay bytes. The caller owns the
     * result and must close it.
     * <p>
     * {@code schema} must be the exact schema the value was written with, children in the same order: the value can't be checked
     * against it beyond the number of blocks and their {@link ElementType}s. Children whose types share an element type, such as
     * {@link DataType#LONG} and {@link DataType#DATETIME}, {@link DataType#KEYWORD} and {@link DataType#IP}, or
     * {@link DataType#NESTED} and any type held as bytes, are not told apart, nor are two such children in swapped order.
     * </p>
     *
     * @throws IllegalArgumentException if the value has an unknown format, or a block count or element type that doesn't match
     *                                  {@code schema}
     * @throws IOException if the value is malformed
     */
    public static CollectionContainer decode(BlockFactory blockFactory, BytesRef bytes, CollectionSchema schema) throws IOException {
        Page page;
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
            page = new Page(in);
        }
        CollectionContainer collection = null;
        try {
            collection = new CollectionContainer(schema, page);
            return collection;
        } finally {
            if (collection == null) {
                page.releaseBlocks();
            }
        }
    }
}
