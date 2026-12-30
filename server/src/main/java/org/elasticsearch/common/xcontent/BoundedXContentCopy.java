/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.xcontent;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressorFactory;
import org.elasticsearch.common.compress.DeflateCompressor;
import org.elasticsearch.common.compress.NotXContentException;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.Supplier;

/**
 * Copies an already serialised value into a response in bounded steps.
 * <p>
 * A value that cannot be copied as raw bytes (because the response is pretty printed or filtered, or is in another format) is parsed and
 * written again event by event. Written by a single {@link ToXContent#toXContent} that takes time in proportion to the size of the value,
 * and when the value is a {@code _source} of several MB that is a chunk of tens of milliseconds on a network thread, in which nothing else
 * is served. Written by the fragments of this iterator it is the same bytes, but the response is encoded one short fragment at a time, so
 * a chunk ends soon after the size hint is reached and the thread is free between chunks.
 * <p>
 * The fragments share one parser and write to the builder of the response, so they must be consumed in order and by one thread at a time,
 * which is what a chunked response does. Only a single event can still be as large as it is: a huge string is not split.
 * <p>
 * The iterators can be composed with {@link org.elasticsearch.common.collect.Iterators#flatMap}, which asks {@code hasNext()} of the
 * iterator it has just taken a fragment from before that fragment has been written. A fragment only learns that it was the last one
 * while it is written, so {@code hasNext()} stays {@code true} for one more call after the last fragment, and the {@code next()} that
 * follows returns a fragment that writes nothing. A consumer that loops {@code while (hasNext()) next().toXContent(...)} needs no
 * special handling.
 */
public final class BoundedXContentCopy {

    /** The fragment that ends every iterator of this class, see the class documentation. */
    private static final ToXContent NOTHING = (builder, params) -> builder;

    private BoundedXContentCopy() {}

    /**
     * @param parser         positioned on the first token of the value to copy, which may be a scalar, an object or an array. It is closed
     *                       when the value has been copied. A value that is never copied completely leaves it open, so a parser that
     *                       holds more than its buffer, such as one reading from a pooled per-thread resource, must not be passed.
     * @param maxEvents      how many parser events a single fragment copies, at least one
     * @return fragments that write the value, in order. There is always at least one.
     */
    public static Iterator<ToXContent> copyValue(XContentParser parser, int maxEvents) {
        if (maxEvents < 1) {
            throw new IllegalArgumentException("maxEvents must be at least 1 but was [" + maxEvents + "]");
        }
        if (parser.currentToken() == null) {
            throw new IllegalArgumentException("the parser must be positioned on the first token of the value");
        }
        return new Fragments(parser, maxEvents);
    }

    /**
     * Copies a value that is held as serialised bytes. What is cheapest is decided when the first fragment is written, because only then
     * is the builder known: a part that a {@code filter_path} drops is skipped without being read, bytes that the builder can copy as
     * they are (compact JSON into compact JSON) are copied in one piece, and anything else is parsed and written again in steps of at most
     * {@code maxEvents} events.
     *
     * @param bytes      the value, which may be compressed. Its type is detected as for any stored {@code _source}.
     * @param maxEvents  how many parser events a single fragment copies, at least one
     * @param allowRaw   whether the bytes may be copied as they are when the builder can. A caller whose values must always be written
     *                   again, so that the output is normalised, passes {@code false}.
     * @return fragments that write the value, in order. There is always at least one.
     */
    public static Iterator<ToXContent> copySerialized(BytesReference bytes, int maxEvents, boolean allowRaw) {
        return copySerialized(() -> bytes, maxEvents, allowRaw);
    }

    /**
     * Like {@link #copySerialized(BytesReference, int, boolean)}, but the bytes are fetched when the first fragment is written, and only
     * if the value is going to be written: a part that a {@code filter_path} drops never calls {@code bytes}. Where fetching the bytes
     * copies them (a value that spans the pages of a block), that copy is then not made for a value that is discarded, and a fetch is not
     * made ahead of the fragments of the values before it.
     *
     * @param bytes      supplies the value. It is called at most once, on the thread that writes the first fragment, and what it returns
     *                   must stay unchanged until the last fragment has been written, so it must not be a view of a buffer that is reused.
     */
    public static Iterator<ToXContent> copySerialized(Supplier<? extends BytesReference> bytes, int maxEvents, boolean allowRaw) {
        if (maxEvents < 1) {
            throw new IllegalArgumentException("maxEvents must be at least 1 but was [" + maxEvents + "]");
        }
        return new SerializedValue(bytes, maxEvents, allowRaw, false);
    }

    /**
     * Like {@link #copySerialized} for a stored {@code _source}, which is read as {@link XContentHelper#xContentTypeOfSource} reads it
     * and not as other content is. YAML stored without its leading {@code ---} and JSON that starts with a comment are still read, and
     * are always written again, never copied as they are. Bytes that are no xcontent at all, such as a corrupt {@code _source}, are
     * written as {@code null}: the value is written after the response has started, so an exception here would give the client neither
     * a result nor an error.
     *
     * @param bytes      the {@code _source}, which may be compressed
     * @param maxEvents  how many parser events a single fragment copies, at least one
     * @return fragments that write the value, in order. There is always at least one.
     */
    public static Iterator<ToXContent> copySource(BytesReference bytes, int maxEvents) {
        return copySource(() -> bytes, maxEvents);
    }

    /**
     * Like {@link #copySource(BytesReference, int)}, with the bytes fetched when the first fragment is written as described for
     * {@link #copySerialized(Supplier, int, boolean)}.
     */
    public static Iterator<ToXContent> copySource(Supplier<? extends BytesReference> bytes, int maxEvents) {
        if (maxEvents < 1) {
            throw new IllegalArgumentException("maxEvents must be at least 1 but was [" + maxEvents + "]");
        }
        return new SerializedValue(bytes, maxEvents, true, true);
    }

    private static final class SerializedValue implements Iterator<ToXContent>, ToXContent {
        private final Supplier<? extends BytesReference> bytesSupplier;
        private final int maxEvents;
        private final boolean allowRaw;
        /** The bytes are a stored {@code _source}, see {@link #copySource}. */
        private final boolean source;
        /** Set by the first fragment when the value is copied in steps. */
        private Fragments steps;
        /** The value has been written completely. */
        private boolean done;
        /** {@link #next} has returned the fragment that follows the last one. */
        private boolean drained;

        SerializedValue(Supplier<? extends BytesReference> bytesSupplier, int maxEvents, boolean allowRaw, boolean source) {
            this.bytesSupplier = bytesSupplier;
            this.maxEvents = maxEvents;
            this.allowRaw = allowRaw;
            this.source = source;
        }

        @Override
        public boolean hasNext() {
            return drained == false;
        }

        @Override
        public ToXContent next() {
            if (drained) {
                throw new NoSuchElementException();
            }
            if (done) {
                drained = true;
                return NOTHING;
            }
            return this;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            assert done == false;
            if (steps == null) {
                if (builder.isFilteredOut()) {
                    done = true;
                    return builder;
                }
                final BytesReference bytes = bytesSupplier.get();
                if (allowRaw) {
                    final XContentType type = XContentHelper.xContentType(bytes);
                    if (type != null && builder.mayWriteRawValue(type)) {
                        done = true;
                        return builder.rawValue(bytes.streamInput(), type);
                    }
                }
                final XContentParser parser;
                if (source) {
                    if (XContentHelper.xContentType(bytes) == null) {
                        final XContentType fallback = XContentHelper.xContentTypeOfSource(bytes);
                        if (fallback != null) {
                            parser = XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, bytes, fallback);
                        } else {
                            try {
                                parser = createParser(bytes);
                            } catch (NotXContentException e) {
                                done = true;
                                return builder.nullValue();
                            }
                        }
                    } else {
                        parser = createParser(bytes);
                    }
                } else {
                    parser = createParser(bytes);
                }
                boolean started = false;
                try {
                    parser.nextToken();
                    steps = (Fragments) copyValue(parser, maxEvents);
                    started = true;
                } finally {
                    if (started == false) {
                        parser.close();
                    }
                }
            }
            steps.toXContent(builder, params);
            done = steps.done;
            return builder;
        }
    }

    /**
     * Like {@link XContentHelper#createParser(XContentParserConfiguration, BytesReference)} for the bytes of a value, except that
     * compressed bytes are not read through the pooled per-thread {@code Inflater}. That stream is for a single call on one thread, and
     * the parser of a value that is written in fragments stays open while other responses run on the same thread. If the response is
     * abandoned part way, as when the client disconnects, the parser is never closed, and the pooled {@code Inflater} would stay marked as
     * in use, so that every later decompression on the thread allocated a new one. A fresh {@code Inflater} that is dropped is reclaimed
     * by the garbage collector.
     */
    private static XContentParser createParser(BytesReference bytes) throws IOException {
        if (CompressorFactory.compressor(bytes) == null) {
            return XContentHelper.createParser(XContentParserConfiguration.EMPTY, bytes);
        }
        final InputStream decompressed = new BufferedInputStream(DeflateCompressor.inputStream(bytes.streamInput(), false));
        try {
            final XContentType type = XContentFactory.xContentType(decompressed);
            if (type == null) {
                throw new NotXContentException("compressed bytes that are not xcontent");
            }
            return XContentFactory.xContent(type).createParser(XContentParserConfiguration.EMPTY, decompressed);
        } catch (IOException | RuntimeException e) {
            decompressed.close();
            throw e;
        }
    }

    private static final class Fragments implements Iterator<ToXContent>, ToXContent {
        private final XContentParser parser;
        private final int maxEvents;
        private int depth;
        /** The last event of the value has been written. */
        private boolean done;
        /** {@link #next} has returned the fragment that follows the last one. */
        private boolean drained;

        Fragments(XContentParser parser, int maxEvents) {
            this.parser = parser;
            this.maxEvents = maxEvents;
        }

        @Override
        public boolean hasNext() {
            return drained == false;
        }

        @Override
        public ToXContent next() {
            if (drained) {
                throw new NoSuchElementException();
            }
            if (done) {
                drained = true;
                return NOTHING;
            }
            // One object serves every fragment: it keeps the position in the value, and the consumer uses a fragment once, in order.
            return this;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            assert done == false;
            for (int events = 0; events < maxEvents; events++) {
                final XContentParser.Token token = parser.currentToken();
                if (token == null) {
                    throw new EOFException("the value ended before its structure was complete");
                }
                if (token == XContentParser.Token.VALUE_NUMBER && parser.numberType() == XContentParser.NumberType.BIG_DECIMAL) {
                    // copyCurrentEvent does not write these, but the structural copy that this replaces did, in SMILE and CBOR
                    builder.value((BigDecimal) parser.numberValue());
                } else {
                    builder.copyCurrentEvent(parser);
                }
                switch (token) {
                    case START_OBJECT, START_ARRAY -> depth++;
                    case END_OBJECT, END_ARRAY -> depth--;
                    case FIELD_NAME, VALUE_STRING, VALUE_NUMBER, VALUE_BOOLEAN, VALUE_EMBEDDED_OBJECT, VALUE_NULL -> {
                    }
                    default -> throw new IllegalStateException("unexpected token [" + token + "]");
                }
                // A field name is always followed by its value, so only a token that is not one can end the value.
                if (depth == 0 && token != XContentParser.Token.FIELD_NAME) {
                    done = true;
                    parser.close();
                    return builder;
                }
                parser.nextToken();
            }
            return builder;
        }
    }
}
