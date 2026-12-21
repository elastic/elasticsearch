/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson.internal;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.foreign.LibraryProvider;
import org.elasticsearch.foreign.Platform;
import org.elasticsearch.foreign.testing.GuardPageAllocator;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;

/**
 * Direct FFM binding tests for {@link SimdJsonUtf8Library#validateUtf8}, parameterized with
 * {@link GuardPageAllocator} to catch any SIMD tail read past {@code offset + len} or before
 * {@code offset}.
 */
public class SimdJsonUtf8LibraryTests extends ESTestCase {

    private static final int[] OFFSETS = { 0, 1, 7, 15, 16, 31 };
    private static final int[] LENGTHS = { 0, 1, 2, 3, 4, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129 };

    private final Supplier<Arena> arenaSupplier;
    private SimdJsonUtf8Library lib;

    public SimdJsonUtf8LibraryTests(Supplier<Arena> arenaSupplier) {
        this.arenaSupplier = arenaSupplier;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<Object[]> params = new ArrayList<>();
        params.add(new Object[] { named("Arena.ofConfined", Arena::ofConfined) });
        if (GuardPageAllocator.isSupported()) {
            params.add(new Object[] { named("GuardPageAllocator.ofConfined", GuardPageAllocator::ofConfined) });
        }
        return params;
    }

    @Before
    public void initLibrary() {
        assumeTrue(
            "Native simdjson UTF-8 validation requires JDK 22+ (got JDK " + Runtime.version().feature() + ")",
            Runtime.version().feature() >= 22
        );
        assumeTrue(
            "Native simdjson UTF-8 validation not supported on [" + Platform.current() + "]",
            LibraryProvider.isAvailableOnCurrentPlatform(SimdJsonUtf8Library.class)
        );
        try {
            lib = LibraryProvider.lookupLibrary(SimdJsonUtf8Library.class);
        } catch (UnsatisfiedLinkError e) {
            assumeTrue("libsimdjson lacks es_simdjson_validate_utf8: " + e.getMessage(), false);
            return;
        }
        String impl = lib.activeImplementation();
        assumeTrue("simdjson active implementation is unsupported", impl != null && "unsupported".equals(impl) == false);
    }

    public void testValidateUtf8GuardPageOffsetsAndBoundaries() {
        for (int off : OFFSETS) {
            for (int len : LENGTHS) {
                byte[] valid = new byte[off + len];
                if (off > 0) {
                    Arrays.fill(valid, 0, off, (byte) 0xFF);
                }
                Arrays.fill(valid, off, off + len, (byte) 'a');
                assertValidate(valid, off, len, true, "ascii");

                if (len >= 4) {
                    byte[] emojiTail = valid.clone();
                    emojiTail[off + len - 4] = (byte) 0xF0;
                    emojiTail[off + len - 3] = (byte) 0x9F;
                    emojiTail[off + len - 2] = (byte) 0x98;
                    emojiTail[off + len - 1] = (byte) 0x80;
                    assertValidate(emojiTail, off, len, true, "emoji-tail");
                }

                if (len >= 1) {
                    byte[] badTail = valid.clone();
                    badTail[off + len - 1] = (byte) 0xC3;
                    assertValidate(badTail, off, len, false, "truncated-2byte-tail");
                }

                if (len >= 2) {
                    byte[] badLead = valid.clone();
                    badLead[off] = (byte) 0xFF;
                    assertValidate(badLead, off, len, false, "invalid-lead");
                }
            }
        }
    }

    private void assertValidate(byte[] data, int off, int len, boolean expected, String label) {
        try (Arena arena = arenaSupplier.get()) {
            MemorySegment seg = arena.allocate(data.length, 1);
            MemorySegment.copy(data, 0, seg, ValueLayout.JAVA_BYTE, 0, data.length);
            boolean actual = lib.validateUtf8(seg, off, len);
            assertEquals(label + " off=" + off + " len=" + len, expected, actual);
        }
    }

    private static Supplier<Arena> named(String name, Supplier<Arena> delegate) {
        return new Supplier<>() {
            @Override
            public Arena get() {
                return delegate.get();
            }

            @Override
            public String toString() {
                return name;
            }
        };
    }
}
