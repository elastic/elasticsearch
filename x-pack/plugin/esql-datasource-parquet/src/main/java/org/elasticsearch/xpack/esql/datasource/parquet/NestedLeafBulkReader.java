/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.BitSet;

/**
 * Reads one leaf of a list of structs a page at a time: both level streams decode into {@code int[]}, and the values of a page decode
 * in bulk with the decoders the flat columns use, instead of one call into parquet-mr for every value. It produces what
 * {@link ParquetNestedMaskBuilder#read} produces: the index of the first element of each row, and a block with one position per
 * element, null where the element or its field is absent.
 * <p>
 * It covers keyword leaves stored as BINARY and long leaves stored as INT64, in PLAIN and dictionary encoded pages of either page
 * version. It does not recover from a page it cannot read, because the pages it has read are gone: callers must test {@link #supports}
 * first, and an encoding outside that list fails the read.
 */
final class NestedLeafBulkReader {
    private NestedLeafBulkReader() {}

    static boolean supports(DataType type, PrimitiveTypeName physical) {
        return (type == DataType.KEYWORD && physical == PrimitiveTypeName.BINARY)
            || (type == DataType.LONG && physical == PrimitiveTypeName.INT64);
    }

    static ParquetNestedMaskBuilder.LeafRead read(
        PageReader pages,
        ColumnDescriptor leaf,
        int slotDefinition,
        int rows,
        DataType type,
        String path,
        BlockFactory blockFactory
    ) throws IOException {
        int maxRepetition = leaf.getMaxRepetitionLevel();
        int maxDefinition = leaf.getMaxDefinitionLevel();
        boolean keyword = type == DataType.KEYWORD;
        PlainValueDecoder plain = new PlainValueDecoder();
        DictionaryValueDecoder dictionaryDecoder = new DictionaryValueDecoder();
        Dictionary dictionary = null;

        int[] first = new int[rows + 1];
        int[] repetitions = new int[0];
        int[] definitions = new int[0];
        BitSet nulls = new BitSet();
        long[] longs = keyword ? null : new long[Math.max(16, rows)];
        long[] longScratch = keyword ? null : new long[0];
        byte[] bytes = keyword ? new byte[Math.max(64, rows * 8)] : null;
        int[] ends = keyword ? new int[Math.max(16, rows)] : null;
        BytesRef[] valueScratch = keyword ? new BytesRef[0] : null;
        int bytesLength = 0;
        int row = -1;
        int elements = 0;

        DataPage page;
        while ((page = pages.readPage()) != null) {
            int count = page.getValueCount();
            if (repetitions.length < count) {
                repetitions = new int[count];
                definitions = new int[count];
            }
            ByteBuffer values;
            Encoding encoding;
            if (page instanceof DataPageV1 v1) {
                requireRle(v1.getRlEncoding(), path);
                requireRle(v1.getDlEncoding(), path);
                ByteBuffer all = v1.getBytes().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
                int position = all.position();
                if (maxRepetition > 0) {
                    int length = all.getInt(position);
                    decodeLevels(all, position + Integer.BYTES, length, maxRepetition, count, repetitions);
                    position += Integer.BYTES + length;
                } else {
                    Arrays.fill(repetitions, 0, count, 0);
                }
                if (maxDefinition > 0) {
                    int length = all.getInt(position);
                    decodeLevels(all, position + Integer.BYTES, length, maxDefinition, count, definitions);
                    position += Integer.BYTES + length;
                } else {
                    Arrays.fill(definitions, 0, count, 0);
                }
                values = all.duplicate().order(ByteOrder.LITTLE_ENDIAN);
                values.position(position);
                values = values.slice().order(ByteOrder.LITTLE_ENDIAN);
                encoding = v1.getValueEncoding();
            } else if (page instanceof DataPageV2 v2) {
                if (maxRepetition > 0) {
                    ByteBuffer levels = levelBytes(v2.getRepetitionLevels());
                    decodeLevels(levels, levels.position(), levels.remaining(), maxRepetition, count, repetitions);
                } else {
                    Arrays.fill(repetitions, 0, count, 0);
                }
                if (maxDefinition > 0) {
                    ByteBuffer levels = levelBytes(v2.getDefinitionLevels());
                    decodeLevels(levels, levels.position(), levels.remaining(), maxDefinition, count, definitions);
                } else {
                    Arrays.fill(definitions, 0, count, 0);
                }
                values = v2.getData().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
                encoding = v2.getDataEncoding();
            } else {
                throw new IllegalStateException("unexpected page type [" + page.getClass().getName() + "]");
            }

            int elementsBefore = elements;
            int present = 0;
            for (int i = 0; i < count; i++) {
                int repetition = repetitions[i];
                int definition = definitions[i];
                if (repetition > maxRepetition || definition > maxDefinition) {
                    throw new IllegalStateException("NESTED_ANY over [" + path + "] read a level above its maximum");
                }
                if (repetition == 0) {
                    row++;
                    if (row >= rows) {
                        throw new IllegalStateException("NESTED_ANY over [" + path + "] read more rows than the row group holds");
                    }
                    first[row] = elements;
                } else if (row < 0) {
                    throw new IllegalStateException("NESTED_ANY over [" + path + "] starts with a value that continues a row");
                }
                if (definition >= slotDefinition) {
                    elements++;
                } else if (definition == maxDefinition) {
                    throw new IllegalStateException("definition level of a value is below its list element");
                }
                if (definition == maxDefinition) {
                    present++;
                }
            }

            if (present > 0) {
                if (encoding.usesDictionary()) {
                    if (dictionary == null) {
                        DictionaryPage dictionaryPage = pages.readDictionaryPage();
                        if (dictionaryPage == null) {
                            throw new IllegalStateException("NESTED_ANY over [" + path + "] found a dictionary page missing");
                        }
                        dictionary = dictionaryPage.decode(leaf);
                    }
                    dictionaryDecoder.init(values);
                } else if (encoding == Encoding.PLAIN) {
                    plain.init(values);
                } else {
                    throw new IllegalStateException("NESTED_ANY over [" + path + "] cannot bulk read the [" + encoding + "] encoding");
                }
            }
            if (keyword) {
                if (valueScratch.length < present) {
                    valueScratch = new BytesRef[present];
                }
                if (present > 0) {
                    if (encoding.usesDictionary()) {
                        dictionaryDecoder.readBinaries(valueScratch, 0, present, dictionary);
                    } else {
                        plain.readBinaries(valueScratch, 0, present);
                    }
                }
                if (ends.length < elements) {
                    ends = Arrays.copyOf(ends, Math.max(elements, ends.length * 2));
                }
                int element = elementsBefore;
                int value = 0;
                for (int i = 0; i < count; i++) {
                    int definition = definitions[i];
                    if (definition < slotDefinition) {
                        continue;
                    }
                    if (definition == maxDefinition) {
                        BytesRef ref = valueScratch[value++];
                        if (bytes.length - bytesLength < ref.length) {
                            bytes = Arrays.copyOf(bytes, Math.max(bytesLength + ref.length, bytes.length * 2));
                        }
                        System.arraycopy(ref.bytes, ref.offset, bytes, bytesLength, ref.length);
                        bytesLength += ref.length;
                    } else {
                        nulls.set(element);
                    }
                    ends[element++] = bytesLength;
                }
            } else {
                if (longScratch.length < present) {
                    longScratch = new long[present];
                }
                if (present > 0) {
                    if (encoding.usesDictionary()) {
                        dictionaryDecoder.readLongs(longScratch, 0, present, dictionary);
                    } else {
                        plain.readLongs(longScratch, 0, present);
                    }
                }
                if (longs.length < elements) {
                    longs = Arrays.copyOf(longs, Math.max(elements, longs.length * 2));
                }
                int element = elementsBefore;
                int value = 0;
                for (int i = 0; i < count; i++) {
                    int definition = definitions[i];
                    if (definition < slotDefinition) {
                        continue;
                    }
                    if (definition == maxDefinition) {
                        longs[element] = longScratch[value++];
                    } else {
                        nulls.set(element);
                    }
                    element++;
                }
            }
        }
        if (row + 1 != rows) {
            throw new IllegalStateException("NESTED_ANY over [" + path + "] read [" + (row + 1) + "] rows, expected [" + rows + "]");
        }
        first[rows] = elements;

        Block block;
        if (keyword) {
            BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(elements);
            try {
                BytesRef scratch = new BytesRef();
                scratch.bytes = bytes;
                int start = 0;
                for (int e = 0; e < elements; e++) {
                    if (nulls.get(e)) {
                        builder.appendNull();
                    } else {
                        scratch.offset = start;
                        scratch.length = ends[e] - start;
                        builder.appendBytesRef(scratch);
                    }
                    start = ends[e];
                }
                block = builder.build();
            } catch (RuntimeException e) {
                Releasables.closeWhileHandlingException(builder);
                throw e;
            }
        } else if (nulls.isEmpty()) {
            block = blockFactory.newLongArrayVector(longs, elements).asBlock();
        } else {
            block = blockFactory.newLongArrayBlock(longs, elements, null, nulls, Block.MvOrdering.UNORDERED);
        }
        return new ParquetNestedMaskBuilder.LeafRead(first, block);
    }

    private static void requireRle(Encoding encoding, String path) {
        if (encoding != Encoding.RLE) {
            throw new IllegalStateException("NESTED_ANY over [" + path + "] cannot read levels stored as [" + encoding + "]");
        }
    }

    private static ByteBuffer levelBytes(BytesInput input) throws IOException {
        return input.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * Decodes {@code count} levels of the RLE and bit-packed hybrid encoding that starts at {@code start} and runs for
     * {@code length} bytes. A run of equal levels is one fill; a bit-packed run holds groups of eight levels, least significant bits
     * first.
     */
    private static void decodeLevels(ByteBuffer source, int start, int length, int maxLevel, int count, int[] out) {
        int bitWidth = 32 - Integer.numberOfLeadingZeros(maxLevel);
        byte[] data;
        int position;
        int end;
        if (source.hasArray()) {
            data = source.array();
            position = source.arrayOffset() + start;
            end = position + length;
        } else {
            data = new byte[length];
            source.get(start, data, 0, length);
            position = 0;
            end = length;
        }
        int mask = (1 << bitWidth) - 1;
        int valueBytes = (bitWidth + 7) / 8;
        int produced = 0;
        while (produced < count) {
            if (position >= end) {
                throw new IllegalStateException("truncated level data: decoded [" + produced + "] of [" + count + "] levels");
            }
            int header = 0;
            int shift = 0;
            while (true) {
                int b = data[position++] & 0xFF;
                header |= (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    break;
                }
                shift += 7;
            }
            if ((header & 1) == 0) {
                int run = header >>> 1;
                int value = 0;
                for (int b = 0; b < valueBytes; b++) {
                    value |= (data[position++] & 0xFF) << (8 * b);
                }
                int stop = Math.min(count, produced + run);
                Arrays.fill(out, produced, stop, value & mask);
                produced = stop;
            } else {
                int groups = header >>> 1;
                int groupEnd = position + groups * bitWidth;
                long accumulator = 0;
                int bits = 0;
                int total = groups * 8;
                for (int k = 0; k < total; k++) {
                    while (bits < bitWidth) {
                        accumulator |= (long) (data[position++] & 0xFF) << bits;
                        bits += 8;
                    }
                    int value = (int) (accumulator & mask);
                    accumulator >>>= bitWidth;
                    bits -= bitWidth;
                    if (produced < count) {
                        out[produced++] = value;
                    }
                }
                position = groupEnd;
            }
        }
    }
}
