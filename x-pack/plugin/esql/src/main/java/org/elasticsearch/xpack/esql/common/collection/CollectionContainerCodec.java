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
 * own wire format, so every type and multivalue a block holds survives. The value holds no schema: the reader passes the
 * {@link CollectionSchema} the value was written with, which the plan knows, and the value is checked against it. Producer and
 * consumer can be nodes of different versions, so both read and write the value at {@link #VERSION}.
 * <p>
 * A {@link DataType#NESTED} child holds, for each object, its own collection stored the same way, so a value can hold
 * collections inside collections.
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
            collection.page().writeTo(out);
            int length = out.size();
            target.appendBytesReference(out.bytes());
            return length;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reads a value written by {@link #append} with {@code schema} back into a {@link CollectionContainer} whose blocks are
     * allocated from {@code blockFactory}. The collections of a {@link DataType#NESTED} child are read too, to check them against
     * the child's schema, and released. The caller owns the result and must close it.
     *
     * @throws IllegalArgumentException if the value, or a collection inside it, has an unknown format or doesn't match its schema
     * @throws IOException if the value, or a collection inside it, is malformed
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
        boolean success = false;
        try {
            CollectionContainer collection = new CollectionContainer(schema, page);
            checkNestedChildren(blockFactory, collection);
            success = true;
            return collection;
        } finally {
            if (success == false) {
                page.releaseBlocks();
            }
        }
    }

    private static void checkNestedChildren(BlockFactory blockFactory, CollectionContainer collection) throws IOException {
        for (int c = 0; c < collection.schema().children().size(); c++) {
            CollectionSchema.Child child = collection.schema().children().get(c);
            if (child.schema() == null || collection.page().getBlock(c).elementType() != ElementType.BYTES_REF) {
                continue;
            }
            BytesRefBlock block = collection.page().getBlock(c);
            BytesRef scratch = new BytesRef();
            for (int p = 0; p < block.getPositionCount(); p++) {
                int first = block.getFirstValueIndex(p);
                for (int v = first; v < first + block.getValueCount(p); v++) {
                    try (CollectionContainer ignored = decode(blockFactory, block.getBytesRef(v, scratch), child.schema())) {
                        // decoding is the check
                    } catch (IllegalArgumentException e) {
                        throw new IllegalArgumentException(invalidChild(child, p) + e.getMessage(), e);
                    } catch (IOException e) {
                        throw new IOException(invalidChild(child, p) + e.getMessage(), e);
                    }
                }
            }
        }
    }

    private static String invalidChild(CollectionSchema.Child child, int position) {
        return "the collection of child [" + child.name() + "] at [" + position + "] is invalid: ";
    }
}
