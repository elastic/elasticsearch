/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.query.LeafQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Base64;
import java.util.Objects;

/**
 * A query that matches documents whose numeric field value is present in a RoaringBitmap,
 * supplied as a base64-encoded serialized bitmap in little-endian byte order.
 * <p>
 * Only supported on indexed {@code integer} and {@code long} fields ({@code index: true}), and only
 * for non-negative values &mdash; 0 to 2,147,483,647 for {@code integer}, 0 to
 * 9,223,372,036,854,775,807 for {@code long}. The field's type selects the bitmap format:
 * <ul>
 *   <li>{@code integer} expects a 32-bit RoaringBitmap, as produced by
 *       {@code RoaringBitmap#serialize} or pyroaring's {@code BitMap#serialize}.</li>
 *   <li>{@code long} expects a 64-bit bitmap in the portable format, as produced by
 *       {@code Roaring64NavigableMap#serializePortable} or pyroaring's {@code BitMap64#serialize}
 *       (see {@link LongBitmap}). Java clients must call {@code serializePortable} rather than
 *       {@code serialize}, which defaults to a different layout.</li>
 * </ul>
 * Example:
 * <pre>{@code
 * {
 *   "bitmap_terms": {
 *     "field": "my_long_field",
 *     "value": "<base64-encoded bitmap>"
 *   }
 * }
 * }</pre>
 */
public class BitmapTermsQueryBuilder extends LeafQueryBuilder<BitmapTermsQueryBuilder> {

    public static final String NAME = "bitmap_terms";

    static final TransportVersion BITMAP_TERMS_QUERY_ADDED = TransportVersion.fromName("bitmap_terms_query_added");

    private final String fieldName;
    private final String value;

    public BitmapTermsQueryBuilder(String fieldName, String value) {
        if (fieldName == null || fieldName.isBlank()) {
            throw new IllegalArgumentException("[bitmap_terms] field name cannot be null or empty");
        }
        if (value == null) {
            throw new IllegalArgumentException("[bitmap_terms] value cannot be null");
        }
        this.fieldName = fieldName;
        this.value = value;
    }

    public BitmapTermsQueryBuilder(StreamInput in) throws IOException {
        super(in);
        this.fieldName = in.readString();
        this.value = in.readString();
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeString(fieldName);
        out.writeString(value);
    }

    public String fieldName() {
        return fieldName;
    }

    public String value() {
        return value;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.field("field", fieldName);
        builder.field("value", value);
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    public static BitmapTermsQueryBuilder fromXContent(XContentParser parser) throws IOException {
        String fieldName = null;
        String value = null;
        float boost = DEFAULT_BOOST;
        String queryName = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token.isValue()) {
                if ("field".equals(currentFieldName)) {
                    fieldName = parser.text();
                } else if ("value".equals(currentFieldName)) {
                    value = parser.text();
                } else if (BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    boost = parser.floatValue();
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = parser.text();
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] query does not support [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[" + NAME + "] unknown token [" + token + "] after [" + currentFieldName + "]"
                );
            }
        }
        if (fieldName == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires a [field]");
        }
        if (value == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires a [value]");
        }
        return new BitmapTermsQueryBuilder(fieldName, value).boost(boost).queryName(queryName);
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    protected QueryBuilder doIndexMetadataRewrite(QueryRewriteContext context) {
        if (context.getFieldType(fieldName) == null) {
            return new MatchNoneQueryBuilder("The \"" + getName() + "\" query is against a field that does not exist");
        }
        return this;
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) throws IOException {
        MappedFieldType fieldType = context.getFieldType(fieldName);
        if (fieldType == null) {
            throw new IllegalStateException(
                "[bitmap_terms] query on unmapped field [" + fieldName + "] must be rewritten before it is converted to a Lucene query."
            );
        }
        if (!(fieldType instanceof NumberFieldMapper.NumberFieldType numberFieldType)
            || (numberFieldType.numberType() != NumberFieldMapper.NumberType.INTEGER
                && numberFieldType.numberType() != NumberFieldMapper.NumberType.LONG)
            || (numberFieldType.isIndexedWithPoints() == false && numberFieldType.isIndexedWithTerms() == false)) {
            throw new IllegalArgumentException(
                "[bitmap_terms] query is not supported on field ["
                    + fieldName
                    + "]: only supported on [integer] and [long] fields indexed with points or terms"
            );
        }
        byte[] bitmapBytes;
        try {
            bitmapBytes = Base64.getDecoder().decode(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("[bitmap_terms] query expects a base64-encoded RoaringBitmap value", e);
        }
        BitmapValues values = switch (numberFieldType.numberType()) {
            case INTEGER -> integerValues(bitmapBytes);
            case LONG -> longValues(bitmapBytes, shardHighRange(context.getIndexReader(), numberFieldType));
            default -> throw new AssertionError("unexpected number type [" + numberFieldType.numberType() + "]");
        };
        if (values.isEmpty()) {
            // For a long field, this includes a bitmap whose values all lie outside the shard's range.
            return new MatchNoDocsQuery("no [bitmap_terms] value can match field [" + fieldName + "] on this shard");
        }
        // The two queries differ only in which index structure they merge against; the field's width
        // is carried by the BitmapValues.
        if (numberFieldType.isIndexedWithTerms()) {
            return new BitmapTermsQuery(numberFieldType.name(), values);
        }
        return new BitmapBKDQuery(numberFieldType.name(), values);
    }

    private static IntBitmap integerValues(byte[] bitmapBytes) {
        IntBitmap bitmap;
        try {
            bitmap = IntBitmap.deserialize(bitmapBytes);
        } catch (Exception e) {
            throw new IllegalArgumentException("[bitmap_terms] query value is not a valid serialized RoaringBitmap", e);
        }
        if (bitmap.hasNegativeValues()) {
            throw new IllegalArgumentException(
                "[bitmap_terms] query on [integer] field only supports non-negative values (0 to 2147483647)"
            );
        }
        return bitmap;
    }

    /**
     * The unsigned range of high 32 bits a long value needs to be able to match anything in a shard.
     * A {@code min} above {@code max} in unsigned order makes the range empty.
     */
    record HighRange(int min, int max) {
        static final HighRange ALL = new HighRange(0, -1);
        /** Holds no high half, yet the bitmap is still walked end to end, so malformed input fails as on any other shard. */
        static final HighRange NONE = new HighRange(1, 0);

        /** The high halves of the non-negative values in {@code [min, max]}; {@link #NONE} if there are none. */
        static HighRange of(long min, long max) {
            if (max < 0) {
                return NONE;
            }
            return new HighRange((int) (Math.max(min, 0) >>> 32), (int) (max >>> 32));
        }

        /** The high halves the values of a field indexed with terms span, from each segment's min and max term. */
        static HighRange ofTerms(IndexReader reader, String field) throws IOException {
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (LeafReaderContext leaf : reader.leaves()) {
                Terms terms = leaf.reader().terms(field);
                BytesRef first = terms == null ? null : terms.getMin();
                if (first == null) {
                    continue;
                }
                BytesRef last = terms.getMax();
                min = Math.min(min, NumericUtils.sortableBytesToLong(first.bytes, first.offset));
                max = Math.max(max, NumericUtils.sortableBytesToLong(last.bytes, last.offset));
            }
            return of(min, max);
        }

        /** The high halves the values of a field indexed with points span, from each segment's min and max point. */
        static HighRange ofPoints(IndexReader reader, String field) throws IOException {
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (LeafReaderContext leaf : reader.leaves()) {
                PointValues points = leaf.reader().getPointValues(field);
                if (points == null) {
                    continue;
                }
                min = Math.min(min, NumericUtils.sortableBytesToLong(points.getMinPackedValue(), 0));
                max = Math.max(max, NumericUtils.sortableBytesToLong(points.getMaxPackedValue(), 0));
            }
            return of(min, max);
        }
    }

    /**
     * The high halves the shard's non-negative values span, read from per-segment min/max terms or
     * points, which the index keeps without visiting any document. A bitmap value outside this range
     * cannot match a document of this shard, so its bucket need not be decoded. {@link HighRange#NONE}
     * when the shard holds no non-negative value; {@link HighRange#ALL} when there is no reader to ask,
     * as for percolator queries and document-level security filters.
     */
    static HighRange shardHighRange(IndexReader reader, NumberFieldMapper.NumberFieldType fieldType) throws IOException {
        if (reader == null) {
            return HighRange.ALL;
        }
        return fieldType.isIndexedWithTerms() ? HighRange.ofTerms(reader, fieldType.name()) : HighRange.ofPoints(reader, fieldType.name());
    }

    private static LongBitmap longValues(byte[] bitmapBytes, HighRange highs) {
        LongBitmap bitmap;
        try {
            bitmap = LongBitmap.deserializePortable(bitmapBytes, highs.min(), highs.max());
        } catch (Exception e) {
            throw new IllegalArgumentException(
                "[bitmap_terms] query value is not a valid serialized 64-bit RoaringBitmap in the portable format",
                e
            );
        }
        if (bitmap.hasNegativeValues()) {
            throw new IllegalArgumentException(
                "[bitmap_terms] query on [long] field only supports non-negative values (0 to 9223372036854775807)"
            );
        }
        return bitmap;
    }

    @Override
    protected int doHashCode() {
        return Objects.hash(fieldName, value);
    }

    @Override
    protected boolean doEquals(BitmapTermsQueryBuilder other) {
        return Objects.equals(fieldName, other.fieldName) && Objects.equals(value, other.value);
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return BITMAP_TERMS_QUERY_ADDED;
    }
}
