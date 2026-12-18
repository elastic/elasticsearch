/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.estimator;

import org.apache.lucene.backward_codecs.lucene101.Lucene101PostingsFormat;
import org.apache.lucene.backward_codecs.lucene103.Lucene103PostingsFormat;
import org.apache.lucene.backward_codecs.lucene90.Lucene90PostingsFormat;
import org.apache.lucene.backward_codecs.lucene912.Lucene912PostingsFormat;
import org.apache.lucene.backward_codecs.lucene99.Lucene99PostingsFormat;
import org.apache.lucene.codecs.lucene103.blocktree.FieldReader;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsFormat;
import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.suggest.document.Completion104PostingsFormat;
import org.apache.lucene.search.suggest.document.CompletionsTermsReader;
import org.apache.lucene.search.suggest.document.NRTSuggester;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.fst.FST;
import org.apache.lucene.util.fst.OffHeapFSTStore;
import org.apache.lucene.util.fst.PairOutputs;
import org.elasticsearch.index.codec.TrackingPostingsInMemoryBytesCodec;
import org.elasticsearch.index.codec.bloomfilter.DelegatingBloomFilterFieldsProducer;
import org.elasticsearch.index.codec.bloomfilter.ES85BloomFilterPostingsFormat;
import org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat;
import org.elasticsearch.index.codec.bloomfilter.IdBloomFilterSupplier;
import org.elasticsearch.index.codec.postings.ES812PostingsFormat;
import org.elasticsearch.index.codec.postings.Lucene90BlockTreeTermsWriter;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdFieldsProducer;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat;

import java.io.IOException;
import java.util.Map;

/**
 * Estimates the heap that the postings readers of a segment retain: the min and max term bytes that
 * {@link TrackingPostingsInMemoryBytesCodec} records in a segment attribute at flush time, plus the reader objects kept per
 * indexed field, which the attribute does not cover.
 * <p>
 * Every block tree based postings format keeps one {@code FieldReader} per indexed field on heap for the lifetime of the
 * segment reader, with the {@link BytesRef} holders of its min and max terms and its slots in the per-field maps. That
 * overhead depends on the reader classes of the Lucene version that opens the segment, so it is composed here from their
 * shallow sizes and added at read time, which also covers segments written before it was accounted for. Object sizes come
 * from the running JVM through {@link RamUsageEstimator}: an object costs a header plus its fields rounded up to the
 * alignment, and a reference costs 4 bytes with compressed references or 8 bytes otherwise. Where a size spans a range,
 * such as the share of a hash table that one entry owns or the root code of a Lucene 9.0 block tree, the upper end is used
 * so that the estimate errs high.
 * <p>
 * The estimate runs on every refresh, so it must not read the index. It uses the field infos and, only for the reader
 * families that keep them on heap, the term count and the min and max terms of a field.
 * <p>
 * Only per-field heap is estimated. The reader objects that a segment keeps once per format and the {@code IndexInput}
 * wrappers are not included, following the points estimate in {@code Engine#shardFieldStats}. The synthetic {@code _id}
 * format additionally opens a second doc values producer per segment, which is doc values memory and is not accounted for
 * here either.
 */
public final class PostingsReaderHeapEstimator {

    /** Sizes of the building blocks that every {@link ReaderFamily} is composed of. */
    static final class ObjectLayout {

        static final long REFERENCE_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
        /**
         * The most that rounding an array up to the alignment adds. A one byte term pays it in full, so the upper end is charged
         * where the length is not known in advance, like every other size that spans a range.
         */
        static final long MAX_ARRAY_PADDING_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_ALIGNMENT - 1;

        /**
         * A {@code HashMap} entry, sized as the tree node that a bucket of eight entries with colliding hashes turns its nodes
         * into: the {@code int} hash, the key, value and next references, the two links of a linked entry, the parent, left,
         * right and prev references and the color flag, plus its share of the table, which is sized to the power of two above
         * size / 0.75 and so holds between 1.3 and 2.7 references per entry. A plain node is six references and a boolean
         * smaller, so a map whose keys do not collide is overestimated by that much per entry.
         */
        static final long HASH_MAP_ENTRY_BYTES = objectBytes(Integer.BYTES + 9 * REFERENCE_BYTES + 1) + 3 * REFERENCE_BYTES;
        /** A {@code TreeMap} entry: the key, value, left, right and parent references and the {@code boolean} color. */
        static final long TREE_MAP_ENTRY_BYTES = objectBytes(5 * REFERENCE_BYTES + 1);
        /**
         * An entry of Lucene's {@code IntObjectHashMap}, which keeps an {@code int[]} of keys and an {@code Object[]} of values
         * sized like a {@code HashMap} table and no entry objects.
         */
        static final long INT_OBJECT_HASH_MAP_SLOT_BYTES = 3 * (Integer.BYTES + REFERENCE_BYTES);
        /**
         * A term kept on heap: the {@link BytesRef} and the header and padding of its {@code byte[]}. The term bytes themselves
         * are the unpadded length that {@link TrackingPostingsInMemoryBytesCodec} records in the segment attribute.
         */
        static final long BYTES_REF_HOLDER_BYTES = RamUsageEstimator.shallowSizeOfInstance(BytesRef.class)
            + RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + MAX_ARRAY_PADDING_BYTES;
        /**
         * The start of the Lucene 9.0 block tree root code, the FST empty output: a vlong with the file pointer of the root block
         * and its two flag bits. A vlong takes at most 9 bytes.
         */
        static final long FST_ROOT_POINTER_BYTES = 9;
        /**
         * The most floor blocks that can follow the root block. Each one starts at a new leading byte, after the first block
         * that holds at least the empty term or the lowest leading byte.
         */
        static final long FST_ROOT_MAX_FLOOR_BLOCKS = 256;
        /** The vint in the root code with the number of floor blocks that follow the root block, which takes at most 2 bytes. */
        static final long FST_ROOT_FLOOR_COUNT_BYTES = 2;
        /**
         * One floor block listed in the root code: its leading byte and a vlong with the distance from the root block to it in
         * the terms file, shifted left by one for the has-terms flag. The vlong takes at most 5 bytes for a distance below
         * 16 GiB, which is assumed here.
         */
        static final long FST_ROOT_FLOOR_BLOCK_BYTES = Byte.BYTES + 5;
        /** The root code of a root block that is split at every leading byte. */
        static final long FST_ROOT_CODE_MAX_BYTES = FST_ROOT_POINTER_BYTES + FST_ROOT_FLOOR_COUNT_BYTES + FST_ROOT_MAX_FLOOR_BLOCKS
            * FST_ROOT_FLOOR_BLOCK_BYTES;
        /** The {@code TreeMap} entry through which {@link PerFieldPostingsFormat} routes every field to its format's reader. */
        static final long PER_FIELD_ROUTING_BYTES = TREE_MAP_ENTRY_BYTES;
        /** A slot in the sorted field name list that a block tree terms reader builds when it opens. */
        static final long FIELD_LIST_SLOT_BYTES = REFERENCE_BYTES;
        /**
         * The {@code FieldReader} of the Lucene 9.0 block tree, which lives in the backward codecs module under the same simple
         * name as the Lucene 10.3 one imported above, so it is the one place where the class is spelled out.
         */
        static final long FST_BLOCK_TREE_FIELD_READER_BYTES = RamUsageEstimator.shallowSizeOfInstance(
            org.apache.lucene.backward_codecs.lucene90.blocktree.FieldReader.class
        );
        /** The record the bloom filter formats keep per field: the field name reference, the {@code long} file pointer and its size. */
        static final long BLOOM_FILTER_RECORD_BYTES = objectBytes(REFERENCE_BYTES + Long.BYTES + Integer.BYTES);
        /**
         * The suggester that a completion field loads on its first suggest request and keeps for the lifetime of the reader: the
         * {@link NRTSuggester}, its {@link FST} with the {@link FST.FSTMetadata} and the {@link OffHeapFSTStore} through which the
         * FST bytes are read from the index file, and the {@link PairOutputs} created for it with its no-output pair. The sliced
         * {@code IndexInput} it reads from is not included, like every other input.
         */
        static final long LOADED_SUGGESTER_BYTES = RamUsageEstimator.shallowSizeOfInstance(NRTSuggester.class) + RamUsageEstimator
            .shallowSizeOfInstance(FST.class) + RamUsageEstimator.shallowSizeOfInstance(FST.FSTMetadata.class) + RamUsageEstimator
                .shallowSizeOfInstance(OffHeapFSTStore.class) + RamUsageEstimator.shallowSizeOfInstance(PairOutputs.class)
            + RamUsageEstimator.shallowSizeOfInstance(PairOutputs.Pair.class);

        private ObjectLayout() {}

        /** Returns the aligned size of an object whose fields take the given bytes. */
        static long objectBytes(long fieldBytes) {
            return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_OBJECT_HEADER + fieldBytes);
        }

        /**
         * Bounds the content of the Lucene 9.0 block tree root code of a field. The root code is at most 9 bytes unless the
         * writer split the root block into floor blocks, which it does only above {@code DEFAULT_MAX_BLOCK_SIZE} entries, cutting a
         * new block where the leading byte changes once the current one holds {@code DEFAULT_MIN_BLOCK_SIZE} entries. The
         * number of floor blocks is therefore bounded both by the term count and by the leading bytes between the min and the
         * max term, which the field reader keeps on heap.
         *
         * @param terms the terms of the field
         * @return an upper bound of the root code bytes
         */
        static long fstRootCodeBytes(Terms terms) throws IOException {
            long numTerms = terms.size();
            if (numTerms <= Lucene90BlockTreeTermsWriter.DEFAULT_MAX_BLOCK_SIZE) {
                return FST_ROOT_POINTER_BYTES;
            }
            long blocksByTermCount = Math.ceilDiv(numTerms, Lucene90BlockTreeTermsWriter.DEFAULT_MIN_BLOCK_SIZE);
            long blocksByLeadingByte = leadingByte(terms.getMax()) - leadingByte(terms.getMin()) + 1;
            long followingFloorBlocks = Math.min(blocksByTermCount, blocksByLeadingByte) - 1;
            return FST_ROOT_POINTER_BYTES + FST_ROOT_FLOOR_COUNT_BYTES + followingFloorBlocks * FST_ROOT_FLOOR_BLOCK_BYTES;
        }

        // NOTE: the empty term has no leading byte and the writer labels it -1, below every real byte value.
        private static int leadingByte(BytesRef term) {
            return term.length == 0 ? -1 : term.bytes[term.offset] & 0xFF;
        }
    }

    /** What the estimate takes from the terms of a field. Terms are opened only where the reader keeps on heap what is asked. */
    enum TermsUse {
        /** The terms are not opened. Every field routed to the format is charged. */
        NOT_OPENED,
        /** The terms are opened to tell whether the field has a reader. */
        PRESENCE,
        /** As {@link #PRESENCE}, and the term count and the min and max terms bound the root code. */
        ROOT_CODE
    }

    /**
     * The reader structures that a postings format keeps on heap per indexed field. Formats that share the same reader
     * classes share a family, so a new format usually only needs an entry in {@link #FAMILY_BY_FORMAT}.
     */
    enum ReaderFamily {

        /**
         * Lucene 10.3 block tree, used by the {@code Lucene103} and {@code Lucene104} postings formats: one {@link FieldReader}
         * per field with its min and max terms, registered in the terms reader's {@code IntObjectHashMap} and sorted field name
         * list and in the {@link PerFieldPostingsFormat} routing map. The terms index trie stays in the index file.
         */
        BLOCK_TREE(
            ObjectLayout.PER_FIELD_ROUTING_BYTES + RamUsageEstimator.shallowSizeOfInstance(FieldReader.class) + 2
                * ObjectLayout.BYTES_REF_HOLDER_BYTES + ObjectLayout.INT_OBJECT_HASH_MAP_SLOT_BYTES + ObjectLayout.FIELD_LIST_SLOT_BYTES,
            TermsUse.PRESENCE
        ),

        /**
         * Lucene 9.0 block tree, used by {@link ES812PostingsFormat} and by the Lucene 9 default postings formats: as
         * {@link #BLOCK_TREE} with the older {@code FieldReader}, plus the on-heap {@link FST} object of its terms index, the
         * {@link FST.FSTMetadata} with the root code as the empty output {@link BytesRef}, whose content is bounded per field by
         * {@link ObjectLayout#fstRootCodeBytes}, and the {@link OffHeapFSTStore} wrapper through which the FST bytes are read
         * from the index file.
         */
        FST_BLOCK_TREE(
            ObjectLayout.PER_FIELD_ROUTING_BYTES + ObjectLayout.FST_BLOCK_TREE_FIELD_READER_BYTES + 2 * ObjectLayout.BYTES_REF_HOLDER_BYTES
                + ObjectLayout.INT_OBJECT_HASH_MAP_SLOT_BYTES + ObjectLayout.FIELD_LIST_SLOT_BYTES + RamUsageEstimator
                    .shallowSizeOfInstance(FST.class) + RamUsageEstimator.shallowSizeOfInstance(FST.FSTMetadata.class)
                + ObjectLayout.BYTES_REF_HOLDER_BYTES + RamUsageEstimator.shallowSizeOfInstance(OffHeapFSTStore.class),
            TermsUse.ROOT_CODE
        ),

        /**
         * {@link ES87BloomFilterPostingsFormat} and {@link ES85BloomFilterPostingsFormat}, which wrap a block tree delegate
         * that the field attributes do not record, so the larger {@link #FST_BLOCK_TREE} is assumed. On top of it the reader
         * keeps a record per field and registers the field in its bloom filter and delegate reader maps. The filter bits are
         * read from the index file. Its terms return the min and max terms of the delegate.
         */
        BLOOM_FILTER(
            FST_BLOCK_TREE.fixedBytes + ObjectLayout.BLOOM_FILTER_RECORD_BYTES + 2 * ObjectLayout.HASH_MAP_ENTRY_BYTES,
            TermsUse.ROOT_CODE
        ),

        /**
         * The completion postings format, which wraps the {@link #BLOCK_TREE} of the current default format and keeps a
         * {@link CompletionsTermsReader} per field in a map. The reader loads its suggester on the first suggest request and
         * keeps it until the segment reader closes. The estimate does not know whether a field has been queried and must not
         * load the suggester itself, so every field is charged {@link ObjectLayout#LOADED_SUGGESTER_BYTES}: a field that is
         * never queried is overestimated by that amount.
         */
        COMPLETION(
            BLOCK_TREE.fixedBytes + RamUsageEstimator.shallowSizeOfInstance(CompletionsTermsReader.class)
                + ObjectLayout.HASH_MAP_ENTRY_BYTES + ObjectLayout.LOADED_SUGGESTER_BYTES,
            TermsUse.PRESENCE
        ),

        /**
         * {@link TSDBSyntheticIdPostingsFormat}, which only handles {@code _id} and synthesizes its terms from doc values, so
         * there is no {@code FieldReader}: only the routing map entry and the three wrapper objects created when the segment
         * is opened. Opening its terms instantiates its bloom filter, which prefetches the filter bytes and on stateless nodes
         * may fetch them from the object store. Every document has a synthetic {@code _id}, so the field infos are enough.
         */
        SYNTHETIC_ID(
            ObjectLayout.PER_FIELD_ROUTING_BYTES + RamUsageEstimator.shallowSizeOfInstance(TSDBSyntheticIdFieldsProducer.class)
                + RamUsageEstimator.shallowSizeOfInstance(DelegatingBloomFilterFieldsProducer.class) + RamUsageEstimator
                    .shallowSizeOfInstance(IdBloomFilterSupplier.class),
            TermsUse.NOT_OPENED
        ),

        /**
         * A format without an entry in {@link #FAMILY_BY_FORMAT}, such as the completion formats of earlier Lucene versions.
         * Its terms are not known to answer from the heap: the completion terms, for one, seek through the terms dictionary to
         * find their max term. Every field routed to such a format is therefore charged the largest family with the largest
         * root code. That covers the block tree based readers of Lucene. For any other reader it is a heuristic, not a bound.
         */
        UNKNOWN(BLOOM_FILTER.fixedBytes + ObjectLayout.FST_ROOT_CODE_MAX_BYTES, TermsUse.NOT_OPENED);

        /**
         * The heap retained for an indexed field that has a reader, excluding the term bytes that the segment attribute tracks
         * and the root code that {@link TermsUse#ROOT_CODE} adds.
         */
        final long fixedBytes;
        final TermsUse termsUse;

        ReaderFamily(long fixedBytes, TermsUse termsUse) {
            this.fixedBytes = fixedBytes;
            this.termsUse = termsUse;
        }

        /**
         * Returns the heap retained for one field.
         *
         * @param terms the terms of the field, which bound the root code when the family keeps one
         * @return the fixed bytes plus the root code bound
         */
        long fieldBytes(Terms terms) throws IOException {
            return termsUse == TermsUse.ROOT_CODE ? fixedBytes + ObjectLayout.fstRootCodeBytes(terms) : fixedBytes;
        }
    }

    /**
     * Reader family keyed by the postings format name that {@link PerFieldPostingsFormat} records in the field attributes. The
     * names are taken from the format classes so that a Lucene upgrade that drops a format fails to compile here.
     */
    static final Map<String, ReaderFamily> FAMILY_BY_FORMAT = Map.ofEntries(
        Map.entry(new Lucene104PostingsFormat().getName(), ReaderFamily.BLOCK_TREE),
        Map.entry(new Lucene103PostingsFormat().getName(), ReaderFamily.BLOCK_TREE),
        Map.entry(new Lucene101PostingsFormat().getName(), ReaderFamily.FST_BLOCK_TREE),
        Map.entry(new Lucene912PostingsFormat().getName(), ReaderFamily.FST_BLOCK_TREE),
        Map.entry(new Lucene99PostingsFormat().getName(), ReaderFamily.FST_BLOCK_TREE),
        Map.entry(new Lucene90PostingsFormat().getName(), ReaderFamily.FST_BLOCK_TREE),
        Map.entry(new ES812PostingsFormat().getName(), ReaderFamily.FST_BLOCK_TREE),
        Map.entry(new ES87BloomFilterPostingsFormat().getName(), ReaderFamily.BLOOM_FILTER),
        Map.entry(new ES85BloomFilterPostingsFormat().getName(), ReaderFamily.BLOOM_FILTER),
        Map.entry(new Completion104PostingsFormat().getName(), ReaderFamily.COMPLETION),
        Map.entry(new TSDBSyntheticIdPostingsFormat().getName(), ReaderFamily.SYNTHETIC_ID)
    );

    private PostingsReaderHeapEstimator() {}

    /**
     * Estimates the heap retained by the postings readers of one segment. A segment written without the tracking codec
     * contributes only the reader overhead.
     *
     * @param segmentReader the segment, whose attributes carry the term bytes tracked at flush time when it was written with
     *                      {@link TrackingPostingsInMemoryBytesCodec}
     * @return the tracked term bytes plus the estimated reader overhead of the indexed fields
     */
    public static long estimateBytes(SegmentReader segmentReader) throws IOException {
        return trackedTermBytes(segmentReader.getSegmentInfo().info) + estimateFieldOverheadBytes(segmentReader);
    }

    /**
     * Estimates the heap retained by the postings readers of one segment for its fields, excluding the term bytes that the
     * segment attribute tracks. {@link PerFieldPostingsFormat} routes every indexed field that records a format, which a field
     * does once it has had terms. A merge that drops the last document of such a field leaves it routed but without a reader,
     * so it is charged its routing entry alone. An indexed field whose values never produced a token records no format and is
     * charged nothing.
     *
     * @param segmentReader the segment
     * @return the estimated bytes, zero when no indexed field records a format
     */
    static long estimateFieldOverheadBytes(SegmentReader segmentReader) throws IOException {
        long bytes = 0;
        for (FieldInfo fieldInfo : segmentReader.getFieldInfos()) {
            String postingsFormatName = fieldInfo.getAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY);
            if (fieldInfo.getIndexOptions() == IndexOptions.NONE || postingsFormatName == null) {
                continue;
            }
            ReaderFamily family = familyFor(postingsFormatName);
            if (family.termsUse == TermsUse.NOT_OPENED) {
                bytes += family.fixedBytes;
                continue;
            }
            Terms terms = segmentReader.terms(fieldInfo.name);
            bytes += terms == null ? ObjectLayout.PER_FIELD_ROUTING_BYTES : family.fieldBytes(terms);
        }
        return bytes;
    }

    /**
     * Returns the min and max term bytes that {@link TrackingPostingsInMemoryBytesCodec} recorded for a segment.
     *
     * @param segmentInfo the segment
     * @return the tracked bytes, zero when the segment was written without the tracking codec
     */
    static long trackedTermBytes(SegmentInfo segmentInfo) {
        String trackedBytes = segmentInfo.getAttribute(TrackingPostingsInMemoryBytesCodec.IN_MEMORY_POSTINGS_BYTES_KEY);
        return trackedBytes == null ? 0 : Long.parseLong(trackedBytes);
    }

    /**
     * Returns the reader family of a postings format.
     *
     * @param postingsFormatName the format name recorded in the field attributes, not null
     * @return the family, {@link ReaderFamily#UNKNOWN} for a name without an entry
     */
    static ReaderFamily familyFor(String postingsFormatName) {
        return FAMILY_BY_FORMAT.getOrDefault(postingsFormatName, ReaderFamily.UNKNOWN);
    }
}
