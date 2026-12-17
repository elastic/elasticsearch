/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.LogicalInverseRewriter;
import org.apache.parquet.format.BloomFilterHeader;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Speculative single-block Bloom probe for flat, signed {@code INT64} equality conjuncts. */
final class ParquetBloomProbe {

    private static final Logger logger = LogManager.getLogger(ParquetBloomProbe.class);

    /**
     * Minimum Bloom bitset size eligible for selective header+block probing. Using exact footer
     * {@code getBloomFilterLength()}, at S3 ~100 MB/s a 256 KiB filter transfers in ~2.5 ms vs
     * 20–50 ms RTT, avoiding 2x GETs on small Blooms while still cutting 99.9%+ of bytes on
     * 512 KiB–2 MiB high-cardinality Blooms.
     */
    static final int MIN_SELECTIVE_BLOOM_BITSET_BYTES = 256 * 1024;

    /** Maximum selective Bloom probes planned per file open to bound speculative GET fanout. */
    static final int MAX_SELECTIVE_BLOOM_PROBES = 16;

    enum ProbeResult {
        DEFINITE_MISS,
        MIGHT_MATCH,
        NOT_APPLICABLE
    }

    record Candidate(ColumnPath columnPath, long value, long hash) {}

    record SpeculativeLayout(int headerLength, int bitsetBytes, long blockRelativeOffset) {}

    record PlannedProbe(Candidate candidate, SpeculativeLayout layout) {}

    record Request(List<Candidate> candidates, @Nullable FilterPredicate filterPredicate, long upperBound) {
        Request {
            candidates = List.copyOf(candidates);
            filterPredicate = filterPredicate == null ? null : LogicalInverseRewriter.rewrite(filterPredicate);
        }
    }

    static List<Candidate> extractCandidates(
        @Nullable ParquetPushedExpressions p,
        @Nullable MessageType s,
        @Nullable Map<String, String> df
    ) {
        if (p == null || s == null) {
            return List.of();
        }
        List<Candidate> out = new ArrayList<>();
        for (Expression expr : p.expressions()) {
            if (ParquetFilterPushdownSupport.canConvert(expr)) {
                collectAndCandidates(expr, s, df, out);
            }
        }
        return out;
    }

    private static void collectAndCandidates(Expression expr, MessageType schema, @Nullable Map<String, String> dfs, List<Candidate> out) {
        if (expr instanceof And and) {
            collectAndCandidates(and.left(), schema, dfs, out);
            collectAndCandidates(and.right(), schema, dfs, out);
            return;
        }
        String[] path;
        if (!(expr instanceof Equals eq)
            || !(eq.left() instanceof NamedExpression ne)
            || !eq.right().foldable()
            || ne.dataType() != DataType.LONG
            || (dfs != null && dfs.containsKey(ne.name()))
            || !(Foldables.literalValueOf(eq.right()) instanceof Number raw)
            || !(raw instanceof Long || raw instanceof Integer || raw instanceof Short || raw instanceof Byte)
            || (path = ParquetPushedExpressions.resolveUnambiguousFlatPath(schema, ne.name())) == null) {
            return;
        }
        PrimitiveType pt = schema.getColumnDescription(path).getPrimitiveType();
        var lta = pt.getLogicalTypeAnnotation();
        if (pt.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64
            || (lta != null && (!(lta instanceof IntLogicalTypeAnnotation il) || !il.isSigned() || il.getBitWidth() != 64))) {
            return;
        }
        long lit = raw.longValue();
        out.add(new Candidate(ColumnPath.get(path), lit, new BlockSplitBloomFilter(new byte[32]).hash(lit)));
    }

    @Nullable
    static PlannedProbe tryPlan(StorageObject s, @Nullable FooterByteCache fc, BlockMetaData b, ColumnChunkMetaData c, Request req) {
        long off = c.getBloomFilterOffset();
        int len = c.getBloomFilterLength();
        if (req.upperBound() <= 0L
            || req.filterPredicate() == null
            || c.isEncrypted()
            || off < 4L
            || len <= 0
            || off > req.upperBound() - len) {
            return null;
        }
        Candidate match = null;
        for (Candidate cand : req.candidates()) {
            if (c.getPath().equals(cand.columnPath())) {
                match = cand;
                break;
            }
        }
        if (match == null || CoalescedRangeReader.isCoveredByFooterCache(s, off, len, fc)) {
            return null;
        }
        SpeculativeLayout l = plan(len, match.hash());
        if (l != null
            && l.bitsetBytes() >= MIN_SELECTIVE_BLOOM_BITSET_BYTES
            && FilterLevelUsefulness.isSingleMatchingBloomLeaf(req.filterPredicate(), b, match.columnPath(), match.value())) {
            return new PlannedProbe(match, l);
        }
        return null;
    }

    @Nullable
    static SpeculativeLayout plan(int bloomLength, long hash) {
        int hdr = 15 + ((bloomLength - 15) & 31);
        long bs = (long) bloomLength - hdr;
        if (hdr > 19
            || bs < BlockSplitBloomFilter.LOWER_BOUND_BYTES
            || bs > BlockSplitBloomFilter.UPPER_BOUND_BYTES
            || ((32 - Integer.numberOfLeadingZeros((int) bs)) / 7) + 1 != hdr - 14) {
            return null;
        }
        return new SpeculativeLayout(hdr, (int) bs, hdr + (((hash >>> 32) * (bs / 32)) >>> 32) * 32);
    }

    static ProbeResult probe(@Nullable ByteBuffer headerBuf, SpeculativeLayout layout, @Nullable ByteBuffer block32Buf, long hash) {
        if (headerBuf != null && block32Buf != null && headerBuf.remaining() == layout.headerLength() && block32Buf.remaining() == 32) {
            try {
                byte[] headerBytes = new byte[layout.headerLength()], block32 = new byte[32];
                headerBuf.duplicate().get(headerBytes);
                var in = new ByteArrayInputStream(headerBytes);
                BloomFilterHeader h = Util.readBloomFilterHeader(in);
                if (in.available() == 0
                    && h != null
                    && h.getNumBytes() == layout.bitsetBytes()
                    && h.getAlgorithm().isSetBLOCK()
                    && h.getHash().isSetXXHASH()
                    && h.getCompression().isSetUNCOMPRESSED()) {
                    block32Buf.duplicate().get(block32);
                    return new BlockSplitBloomFilter(block32).findHash(hash) ? ProbeResult.MIGHT_MATCH : ProbeResult.DEFINITE_MISS;
                }
                logger.debug("Selective Bloom header mismatch/error; falling back to no Bloom pruning");
            } catch (IOException | RuntimeException e) {
                logger.debug("Selective Bloom header mismatch/error; falling back to no Bloom pruning", e);
            }
        }
        return ProbeResult.NOT_APPLICABLE;
    }
}
