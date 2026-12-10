/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

/** Typed scalar sink so column decoders write directly into ES|QL block builders without boxing or copying row bytes. */
interface LanceColumnSink {
    void appendNull();

    default void appendBoolean(boolean value) {
        throw new UnsupportedOperationException();
    }

    default void appendInt(int value) {
        throw new UnsupportedOperationException();
    }

    default void appendLong(long value) {
        throw new UnsupportedOperationException();
    }

    default void appendDouble(double value) {
        throw new UnsupportedOperationException();
    }

    default void appendBytes(byte[] bytes, int offset, int length) {
        throw new UnsupportedOperationException();
    }

    default void appendBytes(byte[] bytes) {
        appendBytes(bytes, 0, bytes.length);
    }

    default boolean sharesTermArray() {
        return false;
    }

    static LanceColumnSink objects(Object[] out) {
        return new LanceColumnSink() {
            private int index;

            @Override
            public boolean sharesTermArray() {
                return true;
            }

            @Override
            public void appendNull() {
                out[index++] = null;
            }

            @Override
            public void appendBoolean(boolean value) {
                out[index++] = value;
            }

            @Override
            public void appendInt(int value) {
                out[index++] = value;
            }

            @Override
            public void appendLong(long value) {
                out[index++] = value;
            }

            @Override
            public void appendDouble(double value) {
                out[index++] = value;
            }

            @Override
            public void appendBytes(byte[] bytes, int offset, int length) {
                byte[] copy = new byte[length];
                System.arraycopy(bytes, offset, copy, 0, length);
                out[index++] = copy;
            }

            @Override
            public void appendBytes(byte[] bytes) {
                out[index++] = bytes;
            }
        };
    }
}
