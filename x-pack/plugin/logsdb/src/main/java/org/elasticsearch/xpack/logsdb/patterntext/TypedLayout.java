/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

import java.util.Arrays;

/**
 * Decides where every part of one {@code typed_pattern_text} message is stored, from the producer's spans and typed values,
 * without parsing any argument text.
 * <p>
 * The literal text and the argument kinds form the template: literal {@code %} is doubled and each argument becomes {@code %}
 * followed by the type byte of its {@link Kind}, so the template determines the argument count and kinds. The {@code n}-th
 * argument of a kind (its occurrence among the arguments of that kind, counting from 0) goes to slot {@code n} of that kind, so
 * a slot means the same thing in all documents of a template. An argument goes to the overflow column instead when it has no
 * slot (more arguments of its kind than slots) or when it has no value a slot can hold (an unresolved time, a time before 1970,
 * which a nanosecond date cannot hold, a non-finite float, text over the slot length limit). Overflow records are
 * {@code uvarint(argument index) uvarint(text length) text}, in argument order.
 * <p>
 * {@code I}, {@code F} and {@code 4} slots hold the value only, so that every such argument is visible to queries on its slot.
 * A number written in a form other than its canonical rendering ({@code Long.toString}, {@code Double.toString}, the dotted
 * quad), such as {@code 007}, {@code +3} or {@code 1.50}, is therefore rebuilt in its canonical form.
 * <p>
 * The first resolved {@code T} argument is compared with the document's {@code @timestamp}. When they agree at the
 * {@code @timestamp} resolution the argument is not stored, its slot staying empty, and the template names it
 * {@link #TIMESTAMP_MILLIS} or {@link #TIMESTAMP_NANOS} instead of {@code T}, so that the message can be rebuilt from
 * {@code @timestamp} alone; for a millisecond {@code @timestamp}, a non-zero sub-millisecond part is kept as {@link #subMillis}.
 * Time slots hold the instant only, not the text it was written as.
 * <p>
 * An instance reuses its buffers across messages and is not thread-safe.
 */
final class TypedLayout {

    /** The kind of an argument, from its type byte, with the name of its slot fields. */
    enum Kind {
        LONG('I', "i"),
        DOUBLE('F', "f"),
        IP('4', "ip"),
        TIME('T', "t"),
        TIME_OF_DAY('L', "l"),
        HEX('H', "h"),
        UUID('U', "u"),
        TEXT('A', "s");

        static final Kind[] VALUES = values();

        final byte typeByte;
        final String slotPrefix;

        Kind(char typeByte, String slotPrefix) {
            this.typeByte = (byte) typeByte;
            this.slotPrefix = slotPrefix;
        }

        /** The kind of a type byte; unknown type bytes are plain text. */
        static Kind of(int typeByte) {
            return switch (typeByte) {
                case 'I' -> LONG;
                case 'F' -> DOUBLE;
                case '4' -> IP;
                case 'T' -> TIME;
                case 'L' -> TIME_OF_DAY;
                case 'H' -> HEX;
                case 'U' -> UUID;
                default -> TEXT;
            };
        }
    }

    /** No slot holds the argument. */
    static final int NO_ARG = -1;
    /** The template type byte of the {@code T} argument that equals a millisecond {@code @timestamp}. */
    static final byte TIMESTAMP_MILLIS = 't';
    /** The template type byte of the {@code T} argument that equals a nanosecond {@code @timestamp}. */
    static final byte TIMESTAMP_NANOS = 'n';

    private final int[] slotCounts;
    private final int maxTextBytes;
    private final int[][] slotArgs;
    private final int[] occurrences = new int[Kind.VALUES.length];
    private final BytesRefBuilder template = new BytesRefBuilder();
    private final BytesRefBuilder overflow = new BytesRefBuilder();
    private int timestampArg;
    private int subMillis;

    /**
     * @param slotCounts the number of slots of each {@link Kind}, by ordinal
     * @param maxTextBytes the longest text, in UTF-8 bytes, that a {@code H}, {@code U} or {@code A} slot can hold
     */
    TypedLayout(int[] slotCounts, int maxTextBytes) {
        if (slotCounts.length != Kind.VALUES.length) {
            throw new IllegalArgumentException("expected [" + Kind.VALUES.length + "] slot counts but got [" + slotCounts.length + "]");
        }
        this.slotCounts = slotCounts.clone();
        this.maxTextBytes = maxTextBytes;
        this.slotArgs = new int[slotCounts.length][];
        for (int k = 0; k < slotCounts.length; k++) {
            slotArgs[k] = new int[slotCounts[k]];
        }
    }

    /**
     * Lays out one message.
     *
     * @param message the message, UTF-8
     * @param spans the decoded spans of {@code message}
     * @param values the decoded values of {@code spans}
     * @param hasTimestamp whether the document has a {@code @timestamp}
     * @param timestamp the document's {@code @timestamp}, in nanoseconds when {@code timestampNanos} and milliseconds otherwise
     */
    void layout(
        BytesRef message,
        PreParsedSpans spans,
        PreParsedValues values,
        boolean hasTimestamp,
        long timestamp,
        boolean timestampNanos
    ) {
        template.clear();
        overflow.clear();
        Arrays.fill(occurrences, 0);
        for (int[] args : slotArgs) {
            Arrays.fill(args, NO_ARG);
        }
        timestampArg = NO_ARG;
        subMillis = 0;
        boolean timestampChecked = hasTimestamp == false;
        int literalStart = 0;
        for (int arg = 0; arg < spans.count(); arg++) {
            final int start = spans.start(arg);
            final int end = spans.end(arg);
            appendLiteral(message, literalStart, start);
            literalStart = end;
            final Kind kind = Kind.of(spans.type(arg));
            template.append((byte) '%');
            final int slot = occurrences[kind.ordinal()]++;
            if (kind == Kind.TIME && values.resolved(arg) && timestampChecked == false) {
                timestampChecked = true;
                if (matchesTimestamp(values.longValue(arg), timestamp, timestampNanos)) {
                    timestampArg = arg;
                    template.append(timestampNanos ? TIMESTAMP_NANOS : TIMESTAMP_MILLIS);
                    continue;
                }
            }
            template.append(kind.typeByte);
            final boolean slotValue = switch (kind) {
                case LONG, IP -> true;
                case DOUBLE -> Double.isFinite(values.doubleValue(arg));
                case TIME -> values.resolved(arg) && values.longValue(arg) >= 0;
                case TIME_OF_DAY -> values.resolved(arg);
                case HEX, UUID, TEXT -> end - start <= maxTextBytes;
            };
            if (slotValue && slot < slotCounts[kind.ordinal()]) {
                slotArgs[kind.ordinal()][slot] = arg;
            } else {
                appendOverflow(message, arg, start, end);
            }
        }
        appendLiteral(message, literalStart, message.length);
    }

    /** The template of the last message, valid until the next {@link #layout}. */
    BytesRef template() {
        return template.get();
    }

    /** The argument held by slot {@code slot} of {@code kind}, or {@link #NO_ARG}. */
    int slotArg(Kind kind, int slot) {
        return slotArgs[kind.ordinal()][slot];
    }

    /** The overflow records of the last message, empty when every argument has a slot; valid until the next {@link #layout}. */
    BytesRef overflow() {
        return overflow.get();
    }

    /** The {@code T} argument that equals {@code @timestamp}, or {@link #NO_ARG}. */
    int timestampArg() {
        return timestampArg;
    }

    /** The nanoseconds within the millisecond of {@link #timestampArg} that a millisecond {@code @timestamp} lacks, or 0. */
    int subMillis() {
        return subMillis;
    }

    private boolean matchesTimestamp(long nanos, long timestamp, boolean timestampNanos) {
        if (timestampNanos) {
            return nanos == timestamp;
        }
        if (Math.floorDiv(nanos, 1_000_000L) != timestamp) {
            return false;
        }
        subMillis = (int) Math.floorMod(nanos, 1_000_000L);
        return true;
    }

    private void appendLiteral(BytesRef message, int from, int to) {
        final byte[] bytes = message.bytes;
        int runStart = message.offset + from;
        final int end = message.offset + to;
        for (int i = runStart; i < end; i++) {
            if (bytes[i] == '%') {
                template.append(bytes, runStart, i + 1 - runStart);
                template.append((byte) '%');
                runStart = i + 1;
            }
        }
        template.append(bytes, runStart, end - runStart);
    }

    private void appendOverflow(BytesRef message, int arg, int start, int end) {
        appendUvarint(overflow, arg);
        appendUvarint(overflow, end - start);
        overflow.append(message.bytes, message.offset + start, end - start);
    }

    static void appendUvarint(BytesRefBuilder out, int value) {
        while ((value & ~0x7F) != 0) {
            out.append((byte) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        out.append((byte) value);
    }
}
