/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.io.stream.ByteArrayStreamInput;
import org.elasticsearch.common.io.stream.BytesStreamOutput;

import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

public enum BinaryRangeUtil {

    ;

    /** The most bytes the vint count of ranges takes. */
    private static final int MAX_RANGE_COUNT_BYTES = 5;
    /** The most bytes {@link #encodeLong} returns. */
    private static final int MAX_ENCODED_LONG_BYTES = 9;

    /** Room for the range count and the {@code from} and {@code to} of every range. */
    private static int maxEncodedLength(int numRanges, int maxBoundBytes) {
        return MAX_RANGE_COUNT_BYTES + 2 * maxBoundBytes * numRanges;
    }

    static BytesRef encodeIPRanges(Collection<RangeFieldMapper.Range> ranges) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput(maxEncodedLength(ranges.size(), InetAddressPoint.BYTES));
        out.writeVInt(ranges.size());
        for (RangeFieldMapper.Range range : ranges) {
            InetAddress fromValue = (InetAddress) range.from;
            byte[] encodedFromValue = InetAddressPoint.encode(fromValue);
            out.writeBytes(encodedFromValue, 0, encodedFromValue.length);

            InetAddress toValue = (InetAddress) range.to;
            byte[] encodedToValue = InetAddressPoint.encode(toValue);
            out.writeBytes(encodedToValue, 0, encodedToValue.length);
        }
        return out.bytes().toBytesRef();
    }

    static List<RangeFieldMapper.Range> decodeIPRanges(BytesRef encodedRanges) throws IOException {
        return decodeRanges(encodedRanges, RangeType.IP, BinaryRangeUtil::decodeIP);
    }

    private static InetAddress decodeIP(byte[] bytes, int offset, int length) {
        // offset + length because copyOfRange wants a from and a to, not an offset & length
        byte[] slice = Arrays.copyOfRange(bytes, offset, offset + length);
        return InetAddressPoint.decode(slice);
    }

    static BytesRef encodeLongRanges(Set<RangeFieldMapper.Range> ranges) throws IOException {
        List<RangeFieldMapper.Range> sortedRanges = new ArrayList<>(ranges);
        Comparator<RangeFieldMapper.Range> fromComparator = Comparator.comparingLong(range -> ((Number) range.from).longValue());
        Comparator<RangeFieldMapper.Range> toComparator = Comparator.comparingLong(range -> ((Number) range.to).longValue());
        sortedRanges.sort(fromComparator.thenComparing(toComparator));
        return encodeLongRangesInOrder(sortedRanges);
    }

    /** Encodes the ranges in the order given, keeping duplicates, where {@link #encodeLongRanges} sorts them. */
    static BytesRef encodeLongRangesInOrder(List<RangeFieldMapper.Range> ranges) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput(maxEncodedLength(ranges.size(), MAX_ENCODED_LONG_BYTES));
        out.writeVInt(ranges.size());
        for (RangeFieldMapper.Range range : ranges) {
            byte[] encodedFrom = encodeLong(((Number) range.from).longValue());
            out.writeBytes(encodedFrom, encodedFrom.length);
            byte[] encodedTo = encodeLong(((Number) range.to).longValue());
            out.writeBytes(encodedTo, encodedTo.length);
        }
        return out.bytes().toBytesRef();
    }

    public static List<RangeFieldMapper.Range> decodeLongRanges(BytesRef encodedRanges) throws IOException {
        return decodeRanges(encodedRanges, RangeType.LONG, BinaryRangeUtil::decodeLong);
    }

    static BytesRef encodeDoubleRanges(Set<RangeFieldMapper.Range> ranges) throws IOException {
        List<RangeFieldMapper.Range> sortedRanges = new ArrayList<>(ranges);
        Comparator<RangeFieldMapper.Range> fromComparator = Comparator.comparingDouble(range -> ((Number) range.from).doubleValue());
        Comparator<RangeFieldMapper.Range> toComparator = Comparator.comparingDouble(range -> ((Number) range.to).doubleValue());
        sortedRanges.sort(fromComparator.thenComparing(toComparator));
        return encodeDoubleRangesInOrder(sortedRanges);
    }

    /** Encodes the ranges in the order given, keeping duplicates, where {@link #encodeDoubleRanges} sorts them. */
    static BytesRef encodeDoubleRangesInOrder(List<RangeFieldMapper.Range> ranges) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput(maxEncodedLength(ranges.size(), Double.BYTES));
        out.writeVInt(ranges.size());
        for (RangeFieldMapper.Range range : ranges) {
            byte[] encodedFrom = encodeDouble(((Number) range.from).doubleValue());
            out.writeBytes(encodedFrom, encodedFrom.length);
            byte[] encodedTo = encodeDouble(((Number) range.to).doubleValue());
            out.writeBytes(encodedTo, encodedTo.length);
        }
        return out.bytes().toBytesRef();
    }

    public static List<RangeFieldMapper.Range> decodeDoubleRanges(BytesRef encodedRanges) throws IOException {
        return decodeRanges(encodedRanges, RangeType.DOUBLE, BinaryRangeUtil::decodeDouble);
    }

    static List<RangeFieldMapper.Range> decodeFloatRanges(BytesRef encodedRanges) throws IOException {
        return decodeRanges(encodedRanges, RangeType.FLOAT, BinaryRangeUtil::decodeFloat);
    }

    static List<RangeFieldMapper.Range> decodeDateRanges(BytesRef encodedRanges) throws IOException {
        return decodeRanges(encodedRanges, RangeType.DATE, BinaryRangeUtil::decodeLong);
    }

    static List<RangeFieldMapper.Range> decodeIntegerRanges(BytesRef encodedRanges) throws IOException {
        return decodeRanges(encodedRanges, RangeType.INTEGER, BinaryRangeUtil::decodeInt);
    }

    static List<RangeFieldMapper.Range> decodeRanges(
        BytesRef encodedRanges,
        RangeType rangeType,
        TriFunction<byte[], Integer, Integer, Object> decodeBytes
    ) throws IOException {

        RangeType.LengthType lengthType = rangeType.lengthType;
        ByteArrayStreamInput in = new ByteArrayStreamInput();
        in.reset(encodedRanges.bytes, encodedRanges.offset, encodedRanges.length);

        int numRanges = in.readVInt();
        List<RangeFieldMapper.Range> ranges = new ArrayList<>(numRanges);

        final byte[] bytes = encodedRanges.bytes;
        int offset = in.getPosition();
        for (int i = 0; i < numRanges; i++) {
            int length = lengthType.readLength(bytes, offset);
            Object from = decodeBytes.apply(bytes, offset, length);
            offset += length;

            length = lengthType.readLength(bytes, offset);
            Object to = decodeBytes.apply(bytes, offset, length);
            offset += length;
            // TODO: Support for exclusive ranges, pending resolution of #40601
            RangeFieldMapper.Range decodedRange = new RangeFieldMapper.Range(rangeType, from, to, true, true);
            ranges.add(decodedRange);
        }
        return ranges;
    }

    /**
     * Sorts the encoded ranges of a document and removes duplicates, without decoding them. Strict columnar indices store ranges in
     * source order, and every index stores {@code ip_range} ranges in hash set order, so aggregations read them through this to see
     * the same bytes for the same ranges in every index.
     *
     * <p>Every bound encoding sorts like the value it encodes, and a variable-length bound encodes its length in its first byte, so no
     * bound is a prefix of another. Comparing the bytes of {@code [from][to]} therefore orders ranges by {@code from} and then by
     * {@code to}, as {@link RangeType#encodeRanges} does for numeric ranges. {@code ip_range} ranges, which that method leaves unsorted,
     * come back sorted too.
     *
     * @return {@code encoded} itself when its ranges are already sorted without duplicates
     */
    static BytesRef sortAndDedupEncodedRanges(BytesRef encoded, RangeType.LengthType lengthType) throws IOException {
        ByteArrayStreamInput in = new ByteArrayStreamInput();
        in.reset(encoded.bytes, encoded.offset, encoded.length);
        final int numRanges = in.readVInt();
        if (numRanges < 2) {
            return encoded;
        }
        final byte[] bytes = encoded.bytes;
        final BytesRef[] ranges = new BytesRef[numRanges];
        boolean sortedAndUnique = true;
        int offset = in.getPosition();
        for (int i = 0; i < numRanges; i++) {
            int start = offset;
            offset += lengthType.readLength(bytes, offset);
            offset += lengthType.readLength(bytes, offset);
            ranges[i] = new BytesRef(bytes, start, offset - start);
            if (i > 0 && ranges[i - 1].compareTo(ranges[i]) >= 0) {
                sortedAndUnique = false;
            }
        }
        assert offset == encoded.offset + encoded.length : "expected to read to the end of the encoded ranges";
        if (sortedAndUnique) {
            return encoded;
        }
        Arrays.sort(ranges);
        int unique = 1;
        for (int i = 1; i < numRanges; i++) {
            if (ranges[i].bytesEquals(ranges[i - 1]) == false) {
                unique++;
            }
        }
        BytesStreamOutput out = new BytesStreamOutput(encoded.length);
        out.writeVInt(unique);
        for (int i = 0; i < numRanges; i++) {
            if (i == 0 || ranges[i].bytesEquals(ranges[i - 1]) == false) {
                out.writeBytes(ranges[i].bytes, ranges[i].offset, ranges[i].length);
            }
        }
        return out.bytes().toBytesRef();
    }

    static BytesRef encodeFloatRanges(Set<RangeFieldMapper.Range> ranges) throws IOException {
        List<RangeFieldMapper.Range> sortedRanges = new ArrayList<>(ranges);
        Comparator<RangeFieldMapper.Range> fromComparator = Comparator.comparingDouble(range -> ((Number) range.from).floatValue());
        Comparator<RangeFieldMapper.Range> toComparator = Comparator.comparingDouble(range -> ((Number) range.to).floatValue());
        sortedRanges.sort(fromComparator.thenComparing(toComparator));
        return encodeFloatRangesInOrder(sortedRanges);
    }

    /** Encodes the ranges in the order given, keeping duplicates, where {@link #encodeFloatRanges} sorts them. */
    static BytesRef encodeFloatRangesInOrder(List<RangeFieldMapper.Range> ranges) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput(maxEncodedLength(ranges.size(), Float.BYTES));
        out.writeVInt(ranges.size());
        for (RangeFieldMapper.Range range : ranges) {
            byte[] encodedFrom = encodeFloat(((Number) range.from).floatValue());
            out.writeBytes(encodedFrom, encodedFrom.length);
            byte[] encodedTo = encodeFloat(((Number) range.to).floatValue());
            out.writeBytes(encodedTo, encodedTo.length);
        }
        return out.bytes().toBytesRef();
    }

    static byte[] encodeDouble(double number) {
        byte[] encoded = new byte[8];
        NumericUtils.longToSortableBytes(NumericUtils.doubleToSortableLong(number), encoded, 0);
        return encoded;
    }

    static double decodeDouble(byte[] bytes, int offset, int length) {
        return NumericUtils.sortableLongToDouble(NumericUtils.sortableBytesToLong(bytes, offset));
    }

    static byte[] encodeFloat(float number) {
        byte[] encoded = new byte[4];
        NumericUtils.intToSortableBytes(NumericUtils.floatToSortableInt(number), encoded, 0);
        return encoded;
    }

    static float decodeFloat(byte[] bytes, int offset, int length) {
        return NumericUtils.sortableIntToFloat(NumericUtils.sortableBytesToInt(bytes, offset));
    }

    /**
     * Encodes the specified number of type long in a variable-length byte format.
     * The byte format preserves ordering, which means the returned byte array can be used for comparing as is.
     * The first bit stores the sign and the 4 subsequent bits encode the number of bytes that are used to
     * represent the long value, in addition to the first one.
     */
    static byte[] encodeLong(long number) {
        int sign = 1; // means positive
        if (number < 0) {
            number = -1 - number;
            sign = 0;
        }
        return encode(number, sign);
    }

    static int decodeInt(byte[] bytes, int offset, int length) {
        // We encode integers same as longs but we know
        // that during parsing we got actual integers.
        // So every decoded long should be inside the range of integers.
        long longValue = decodeLong(bytes, offset, length);
        return Math.toIntExact(longValue);
    }

    static long decodeLong(byte[] bytes, int offset, int length) {
        boolean isNegative = (bytes[offset] & 128) == 0;
        // Start by masking off the last three bits of the first byte - that's the start of our number
        long decoded;
        if (isNegative) {
            decoded = -8 | bytes[offset];
        } else {
            decoded = bytes[offset] & 7;
        }
        for (int i = 1; i < length; i++) {
            decoded <<= 8;
            decoded += Byte.toUnsignedInt(bytes[offset + i]);
        }

        return decoded;
    }

    private static byte[] encode(long l, int sign) {
        assert l >= 0;

        // the header is formed of:
        // - 1 bit for the sign
        // - 4 bits for the number of additional bytes
        // - up to 3 bits of the value
        // additional bytes are data bytes

        int numBits = 64 - Long.numberOfLeadingZeros(l);
        int numAdditionalBytes = (numBits + 7 - 3) / 8;

        byte[] encoded = new byte[1 + numAdditionalBytes];

        // write data bytes
        int i = encoded.length;
        while (numBits > 0) {
            int index = --i;
            assert index > 0 || numBits <= 3; // byte 0 can't encode more than 3 bits
            encoded[index] = (byte) l;
            l >>>= 8;
            numBits -= 8;
        }
        assert Byte.toUnsignedInt(encoded[0]) <= 0x07;
        assert encoded.length == 1 || encoded[0] != 0 || Byte.toUnsignedInt(encoded[1]) > 0x07;

        if (sign == 0) {
            // reverse the order
            for (int j = 0; j < encoded.length; ++j) {
                encoded[j] = (byte) ~Byte.toUnsignedInt(encoded[j]);
            }
            // the first byte only uses 3 bits, we need the 5 upper bits for the header
            encoded[0] &= 0x07;
        }

        // write the header
        encoded[0] |= (byte) (sign << 7);
        if (sign > 0) {
            encoded[0] |= (byte) (numAdditionalBytes << 3);
        } else {
            encoded[0] |= (byte) ((15 - numAdditionalBytes) << 3);
        }
        return encoded;
    }

}
