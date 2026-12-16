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
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.format.BloomFilterHeader;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.core.Nullable;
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
import java.util.Map;

/** Speculative single-block Bloom probe for flat, signed {@code INT64} equality conjuncts. */
final class ParquetBloomProbe {

    enum ProbeResult {
        DEFINITE_MISS,
        MIGHT_MATCH,
        NOT_APPLICABLE
    }

    record Candidate(ColumnPath columnPath, long value, long hash) {}

    record SpeculativeLayout(int headerLength, int bitsetBytes, long blockRelativeOffset) {}

    record Request(Candidate candidate, @Nullable FilterPredicate filterPredicate, long upperBound) {
        Request {
            filterPredicate = filterPredicate == null ? null : LogicalInverseRewriter.rewrite(filterPredicate);
        }
    }

    @Nullable
    static Candidate extractCandidate(@Nullable ParquetPushedExpressions p, @Nullable MessageType s, @Nullable Map<String, String> df) {
        if (p != null && s != null) {
            for (Expression expr : p.expressions()) {
                if (ParquetFilterPushdownSupport.canConvert(expr) && findAndCandidate(expr, s, df) instanceof Candidate c) {
                    return c;
                }
            }
        }
        return null;
    }

    @Nullable
    private static Candidate findAndCandidate(Expression expr, MessageType schema, @Nullable Map<String, String> dfs) {
        if (expr instanceof And and) {
            Candidate left = findAndCandidate(and.left(), schema, dfs);
            return left != null ? left : findAndCandidate(and.right(), schema, dfs);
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
            return null;
        }
        PrimitiveType pt = schema.getColumnDescription(path).getPrimitiveType();
        var lta = pt.getLogicalTypeAnnotation();
        if (pt.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64
            || (lta != null && (!(lta instanceof IntLogicalTypeAnnotation il) || !il.isSigned() || il.getBitWidth() != 64))) {
            return null;
        }
        long lit = raw.longValue();
        return new Candidate(ColumnPath.get(path), lit, new BlockSplitBloomFilter(new byte[32]).hash(lit));
    }

    @Nullable
    static SpeculativeLayout tryPlan(StorageObject s, @Nullable FooterByteCache fc, BlockMetaData b, ColumnChunkMetaData c, Request req) {
        long off = c.getBloomFilterOffset();
        int len = c.getBloomFilterLength();
        if (req.upperBound() <= 0L
            || c.isEncrypted()
            || off < 4L
            || len <= 0
            || off > req.upperBound() - len
            || !c.getPath().equals(req.candidate().columnPath())
            || CoalescedRangeReader.isCoveredByFooterCache(s, off, len, fc)) {
            return null;
        }
        SpeculativeLayout l = plan(len, req.candidate().hash());
        return l != null
            && l.bitsetBytes() >= 64 * 1024
            && req.filterPredicate() != null
            && countBloomLeaves(req.filterPredicate(), b, req.candidate()) == 1 ? l : null;
    }

    static int countBloomLeaves(FilterPredicate p, BlockMetaData b, Candidate cand) {
        if (p instanceof Operators.Eq<?> eq && eq.getValue() != null && hasBloom(b, eq.getColumn().getColumnPath())) {
            return eq.getColumn().getColumnPath().equals(cand.columnPath()) && eq.getValue() instanceof Long l && l == cand.value() ? 1 : 2;
        }
        if (p instanceof Operators.In<?> in && in.getValues() != null && !in.getValues().contains(null)) {
            return hasBloom(b, in.getColumn().getColumnPath()) ? 2 : 0;
        }
        if (p instanceof Operators.Not not) {
            return countBloomLeaves(not.getPredicate(), b, cand);
        }
        FilterPredicate l = p instanceof Operators.And a ? a.getLeft() : p instanceof Operators.Or o ? o.getLeft() : null;
        FilterPredicate r = p instanceof Operators.And a ? a.getRight() : p instanceof Operators.Or o ? o.getRight() : null;
        int n = l == null ? 0 : countBloomLeaves(l, b, cand);
        return l == null || n > 1 ? n : n + countBloomLeaves(r, b, cand);
    }

    private static boolean hasBloom(BlockMetaData b, ColumnPath p) {
        return b.getColumns()
            .stream()
            .anyMatch(c -> c.getPath().equals(p) && c.getBloomFilterOffset() > 0L && c.getBloomFilterLength() > 0);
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
            } catch (IOException | RuntimeException ignored) {}
        }
        return ProbeResult.NOT_APPLICABLE;
    }
}
