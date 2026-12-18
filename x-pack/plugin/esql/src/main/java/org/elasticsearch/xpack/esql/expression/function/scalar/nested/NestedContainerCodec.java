/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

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
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Stores the child documents of one parent as the single value of a column of the {@link DataType#NESTED} type: the name and type
 * of each child field, then a page with one position per child and one block per child field. The page uses the blocks' own wire
 * format, so every type and multivalue a block holds survives, and the names and types let any node turn the value into objects
 * without the plan that read it. Producer and consumer can be nodes of different versions, so both read and write the value at
 * {@link #VERSION}. A leading format byte names the layout of the rest, so a later layout can be told from this one without a new
 * transport version.
 */
public final class NestedContainerCodec {
    private NestedContainerCodec() {}

    public static final TransportVersion VERSION = NestedEsField.ESQL_NESTED_CONTAINER;

    /**
     * The most bytes a single parent's children may take, which bounds the value of one position of a container column. It is
     * measured on the encoding, and while the children are copied on the memory of the blocks that hold them, which can be more.
     */
    public static final int MAX_ENCODED_BYTES = 1 << 20;

    static final String BREAKER_LABEL = "nested_container";

    /** The first byte of every encoding, which names how the rest is laid out. */
    static final byte FORMAT = 1;

    /** The children of one parent: the {@link #names} and {@link #types} of the child fields, and one block per field in {@link #page}. */
    public record Children(List<String> names, List<DataType> types, Page page) implements Releasable {
        @Override
        public void close() {
            page.releaseBlocks();
        }
    }

    /**
     * Fails as soon as the blocks being built for one parent take more than {@code maxBytes}, before the parent's remaining
     * children are copied. The blocks' size estimate counts memory, which can be more than the encoding takes, so this is a
     * guard in front of the exact check {@link #append} makes on the encoding.
     *
     * @throws IllegalArgumentException if the builders' estimated size is more than {@code maxBytes}
     */
    static void checkBuilt(Block.Builder[] builders, int maxBytes) {
        long estimated = 0;
        for (Block.Builder builder : builders) {
            estimated += builder.estimatedBytes();
        }
        if (estimated > maxBytes) {
            throw new IllegalArgumentException(
                "the child documents of a nested object use about [" + estimated + "] bytes of memory, more than [" + maxBytes + "] bytes"
            );
        }
    }

    /**
     * Appends the encoded {@code children}, whose blocks hold the fields {@code names} of {@code types}, as one value of
     * {@code target}. The encoding is charged to the circuit breaker while it is built, and the copy handed to {@code target} is
     * charged until {@code target} has taken it.
     *
     * @throws IllegalArgumentException if the encoding takes more than {@code maxBytes}
     */
    public static void append(
        BytesRefBlock.Builder target,
        List<String> names,
        List<DataType> types,
        Page children,
        BlockFactory blockFactory,
        int maxBytes
    ) {
        assert names.size() == types.size() && types.size() == children.getBlockCount()
            : "a name and a type for each of the [" + children.getBlockCount() + "] child fields";
        try (ReleasableBytesStreamOutput out = new ReleasableBytesStreamOutput(1024, blockFactory.bigArrays())) {
            out.setTransportVersion(VERSION);
            out.writeByte(FORMAT);
            out.writeStringCollection(names);
            out.writeCollection(types, (o, type) -> o.writeString(type.typeName()));
            children.writeTo(out);
            int length = out.size();
            if (length > maxBytes) {
                throw new IllegalArgumentException(
                    "the child documents of a nested object take [" + length + "] bytes, more than [" + maxBytes + "] bytes"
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

    public static Children decode(BlockFactory blockFactory, BytesRef bytes) throws IOException {
        try (
            BlockStreamInput in = new BlockStreamInput(
                new ByteBufferStreamInput(ByteBuffer.wrap(bytes.bytes, bytes.offset, bytes.length)),
                blockFactory
            )
        ) {
            in.setTransportVersion(VERSION);
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IllegalArgumentException("unknown nested container format [" + format + "]");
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
                    "a nested container names ["
                        + names.size()
                        + "] fields of ["
                        + types.size()
                        + "] types for ["
                        + page.getBlockCount()
                        + "] blocks"
                );
            }
            return new Children(names, List.copyOf(types), page);
        }
    }
}
