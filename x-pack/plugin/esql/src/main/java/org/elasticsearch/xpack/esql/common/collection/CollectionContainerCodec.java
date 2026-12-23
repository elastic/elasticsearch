/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.ByteBufferStreamInput;
import org.elasticsearch.common.io.stream.ReleasableBytesStreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.BytesRefBlock;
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
 * both read and write the value at {@link #VERSION}. A leading format byte names the layout of the rest, so a later layout can be
 * told from this one without a new transport version.
 */
public final class CollectionContainerCodec {
    private CollectionContainerCodec() {}

    public static final TransportVersion VERSION = TransportVersion.fromName("esql_collection_container");

    /**
     * The most bytes a single collection may take, which bounds one value of a column of collections. It is measured on the
     * encoding, and while the objects are copied on the memory of the blocks that hold them, which can be more.
     */
    public static final int MAX_ENCODED_BYTES = 1 << 20;

    static final String BREAKER_LABEL = "collection_container";

    /** The first byte of every encoding, which names how the rest is laid out. */
    static final byte FORMAT = 1;

    /**
     * Fails as soon as the blocks being built for one collection take more than {@code maxBytes}, before the collection's
     * remaining objects are copied. The blocks' size estimate counts memory, which can be more than the encoding takes, so this is
     * a guard in front of the exact check {@link #append} makes on the encoding.
     *
     * @param description names the collection in the error, for example {@code nested field [items] in one document}
     * @throws IllegalArgumentException if the builders' estimated size is more than {@code maxBytes}
     */
    public static void checkBuilt(Block.Builder[] builders, int maxBytes, String description) {
        long estimated = 0;
        for (Block.Builder builder : builders) {
            estimated += builder.estimatedBytes();
        }
        if (estimated > maxBytes) {
            throw new IllegalArgumentException(
                "the objects of " + description + " use about [" + estimated + "] bytes of memory, more than [" + maxBytes + "] bytes"
            );
        }
    }

    /**
     * Appends the encoded {@code collection} as one value of {@code target}. The encoding is charged to the circuit breaker while
     * it is built, and the copy handed to {@code target} is charged until {@code target} has taken it.
     *
     * @param description names the collection in the error, for example {@code nested field [items] in one document}
     * @throws IllegalArgumentException if the encoding takes more than {@code maxBytes}
     */
    public static void append(
        BytesRefBlock.Builder target,
        CollectionContainer collection,
        BlockFactory blockFactory,
        int maxBytes,
        String description
    ) {
        Page page = collection.page();
        assert collection.names().size() == collection.types().size() && collection.types().size() == page.getBlockCount()
            : "a name and a type for each of the [" + page.getBlockCount() + "] fields";
        try (ReleasableBytesStreamOutput out = new ReleasableBytesStreamOutput(1024, blockFactory.bigArrays())) {
            out.setTransportVersion(VERSION);
            out.writeByte(FORMAT);
            out.writeStringCollection(collection.names());
            // Not DataType#writeTo: it checks each type against the stream's version, which is pinned to VERSION.
            out.writeCollection(collection.types(), (o, type) -> o.writeString(type.typeName()));
            page.writeTo(out);
            int length = out.size();
            if (length > maxBytes) {
                throw new IllegalArgumentException(
                    "the objects of " + description + " take [" + length + "] bytes, more than [" + maxBytes + "] bytes"
                );
            }
            CircuitBreaker breaker = blockFactory.breaker();
            breaker.addEstimateBytesAndMaybeBreak(length, BREAKER_LABEL);
            try {
                target.appendBytesRef(new BytesRef(BytesReference.toBytes(out.bytes())));
            } finally {
                breaker.addWithoutBreaking(-length);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reads a value written by {@link #append} back into a {@link CollectionContainer} whose blocks are allocated from
     * {@code blockFactory}. The caller owns the result and must close it.
     *
     * @throws IllegalArgumentException if the value has an unknown format, or a different number of names, types and blocks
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
            if (names.size() != types.size() || types.size() != page.getBlockCount()) {
                page.releaseBlocks();
                throw new IllegalArgumentException(
                    "a collection container names ["
                        + names.size()
                        + "] fields of ["
                        + types.size()
                        + "] types for ["
                        + page.getBlockCount()
                        + "] blocks"
                );
            }
            return new CollectionContainer(names, List.copyOf(types), page);
        }
    }
}
