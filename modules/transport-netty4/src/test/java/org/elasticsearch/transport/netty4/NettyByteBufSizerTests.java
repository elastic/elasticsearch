/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport.netty4;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;

import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class NettyByteBufSizerTests extends ESTestCase {

    public void testShrinksLargeBuffers() {
        final EmbeddedChannel channel = new EmbeddedChannel(NettyByteBufSizer.INSTANCE);
        final ByteBuf buffer = UnpooledByteBufAllocator.DEFAULT.heapBuffer(4096);
        buffer.writeBytes(randomByteArrayOfLength(10));
        assertTrue(channel.writeInbound(buffer));
        final ByteBuf received = channel.readInbound();
        assertThat(received.capacity(), equalTo(10));
        received.release();
        channel.finishAndReleaseAll();
    }

    /** If resizing fails then nothing downstream owns the buffer yet, so the sizer must release it. */
    public void testReleasesBufferWhenResizingFails() {
        final EmbeddedChannel channel = new EmbeddedChannel(NettyByteBufSizer.INSTANCE);
        final ByteBuf buffer = new UnpooledHeapByteBuf(UnpooledByteBufAllocator.DEFAULT, 4096, 4096) {
            @Override
            public ByteBuf capacity(int newCapacity) {
                throw new IllegalStateException("simulated resize failure");
            }
        };
        buffer.writeBytes(randomByteArrayOfLength(10));
        expectThrows(IllegalStateException.class, () -> channel.writeInbound(buffer));
        assertThat("buffer was leaked", buffer.refCnt(), equalTo(0));
        channel.finishAndReleaseAll();
    }
}
