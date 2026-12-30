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
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.query.DocumentLookupQueryBuilder;
import org.elasticsearch.index.query.LeafQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;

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
 * Instead of an inline {@code value}, the bitmap can be read from a {@code binary} field of a document in another index with a
 * {@code lookup}, as for the {@code terms} query:
 * <pre>{@code
 * {
 *   "bitmap_terms": {
 *     "field": "my_long_field",
 *     "lookup": { "index": "saved-sets", "id": "set-1", "path": "members" }
 *   }
 * }
 * }</pre>
 * The lookup is resolved while the query is rewritten on the coordinating node (see {@link BitmapLookupFetch}), which replaces it
 * with the base64 string read from the document, so data nodes only ever receive the inline form.
 */
public class BitmapTermsQueryBuilder extends LeafQueryBuilder<BitmapTermsQueryBuilder> implements DocumentLookupQueryBuilder {

    public static final String NAME = "bitmap_terms";

    static final TransportVersion BITMAP_TERMS_QUERY_ADDED = TransportVersion.fromName("bitmap_terms_query_added");
    static final TransportVersion BITMAP_TERMS_LOOKUP = TransportVersion.fromName("bitmap_terms_lookup");

    static final String VALUE_FIELD = "value";
    static final String LOOKUP_FIELD = "lookup";

    private final String fieldName;
    /** The base64-encoded bitmap, given inline. {@code null} while the bitmap is given by {@link #lookup}. */
    private final String value;
    /** Where to read the bitmap from. {@code null} when the bitmap is given inline, or once the fetch has been registered. */
    private final TermsLookup lookup;
    /**
     * A lookup whose fetch has been registered and has not been applied yet. This state is transient: it exists only on the
     * coordinating node during rewrite and is never serialized.
     */
    private final PendingLookup pending;

    public BitmapTermsQueryBuilder(String fieldName, String value) {
        this(fieldName, requireValue(value), null, null);
    }

    /**
     * Creates a query that reads its bitmap from the {@code binary} field {@link TermsLookup#path()} of the document
     * {@link TermsLookup#id()} in {@link TermsLookup#index()}.
     */
    public BitmapTermsQueryBuilder(String fieldName, TermsLookup lookup) {
        this(fieldName, null, requireLookup(lookup), null);
    }

    private BitmapTermsQueryBuilder(String fieldName, PendingLookup pending) {
        this(fieldName, null, null, Objects.requireNonNull(pending));
    }

    private BitmapTermsQueryBuilder(String fieldName, String value, TermsLookup lookup, PendingLookup pending) {
        if (fieldName == null || fieldName.isBlank()) {
            throw new IllegalArgumentException("[bitmap_terms] field name cannot be null or empty");
        }
        assert (value != null ? 1 : 0) + (lookup != null ? 1 : 0) + (pending != null ? 1 : 0) == 1
            : "exactly one of value, lookup and pending must be set";
        this.fieldName = fieldName;
        this.value = value;
        this.lookup = lookup;
        this.pending = pending;
    }

    private static String requireValue(String value) {
        if (value == null) {
            throw new IllegalArgumentException("[bitmap_terms] value cannot be null");
        }
        return value;
    }

    private static TermsLookup requireLookup(TermsLookup lookup) {
        if (lookup == null) {
            throw new IllegalArgumentException("[bitmap_terms] lookup cannot be null");
        }
        return lookup;
    }

    public BitmapTermsQueryBuilder(StreamInput in) throws IOException {
        super(in);
        this.fieldName = in.readString();
        if (in.getTransportVersion().supports(BITMAP_TERMS_LOOKUP)) {
            this.value = in.readOptionalString();
            this.lookup = in.readOptionalWriteable(TermsLookup::new);
        } else {
            this.value = in.readString();
            this.lookup = null;
        }
        this.pending = null;
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        if (pending != null) {
            throw new IllegalStateException("supplier must be null, can't serialize suppliers, missing a rewriteAndFetch?");
        }
        out.writeString(fieldName);
        if (out.getTransportVersion().supports(BITMAP_TERMS_LOOKUP)) {
            out.writeOptionalString(value);
            out.writeOptionalWriteable(lookup);
        } else {
            if (lookup != null) {
                // getMinimalSupportedVersion keeps an unresolved lookup away from such nodes; this guards against a missed check
                throw new IllegalArgumentException(
                    "[bitmap_terms] query with a [lookup] can't be sent to a node on transport version ["
                        + out.getTransportVersion().toReleaseVersion()
                        + "]"
                );
            }
            out.writeString(value);
        }
    }

    public String fieldName() {
        return fieldName;
    }

    /**
     * The base64-encoded bitmap, or {@code null} if this query reads its bitmap with a {@link #lookup()}.
     */
    public String value() {
        return value;
    }

    /**
     * Where this query reads its bitmap from, or {@code null} if the bitmap is given inline as a {@link #value()}.
     */
    public TermsLookup lookup() {
        return lookup;
    }

    @Override
    public boolean usesDocumentLookup() {
        return lookup != null || pending != null;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.field("field", fieldName);
        if (value != null) {
            builder.field(VALUE_FIELD, value);
        } else if (lookup != null) {
            builder.startObject(LOOKUP_FIELD);
            lookup.toXContent(builder, params);
            builder.endObject();
        }
        // a pending fetch has no value to print yet
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    public static BitmapTermsQueryBuilder fromXContent(XContentParser parser) throws IOException {
        String fieldName = null;
        String value = null;
        TermsLookup lookup = null;
        float boost = DEFAULT_BOOST;
        String queryName = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_OBJECT && LOOKUP_FIELD.equals(currentFieldName)) {
                lookup = TermsLookup.parseTermsLookup(parser, NAME);
            } else if (token.isValue()) {
                if ("field".equals(currentFieldName)) {
                    fieldName = parser.text();
                } else if (VALUE_FIELD.equals(currentFieldName)) {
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
        if (value != null && lookup != null) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] requires either a [" + VALUE_FIELD + "] or a [" + LOOKUP_FIELD + "], but not both"
            );
        }
        if (value == null && lookup == null) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] requires either a [" + VALUE_FIELD + "] or a [" + LOOKUP_FIELD + "]"
            );
        }
        BitmapTermsQueryBuilder builder = value != null
            ? new BitmapTermsQueryBuilder(fieldName, value)
            : new BitmapTermsQueryBuilder(fieldName, lookup);
        return builder.boost(boost).queryName(queryName);
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    protected QueryBuilder doRewrite(QueryRewriteContext queryRewriteContext) throws IOException {
        if (pending != null) {
            Optional<String> fetched = pending.fetched.get();
            if (fetched == null) {
                return this; // the fetch has not completed yet
            }
            return resolved(fetched);
        }
        if (lookup != null) {
            if (RemoteClusterAware.isRemoteIndexName(lookup.index())) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] lookup does not support remote indices, but got [" + lookup.index() + "]"
                );
            }
            // shared by the whole request, whatever rewrite round its lookups are fetched in
            BitmapLookups lookups = queryRewriteContext.getOrCreateSharedState(BitmapLookups.class, BitmapLookups::new);
            // Every clause sends its own copy of the bitmap to the shards, so each one is charged, even when it shares the fetch.
            Optional<String> fetchedBefore = lookups.fetched(lookup);
            if (fetchedBefore != null) {
                // fetched in an earlier round, such as for a retriever before the aggregations: use the same bitmap
                fetchedBefore.ifPresent(lookups::charge);
                return resolved(fetchedBefore);
            }
            PendingLookup newPending = new PendingLookup();
            queryRewriteContext.registerUniqueAsyncAction(new BitmapLookupFetch(lookup, lookups), fetched -> {
                fetched.ifPresent(lookups::charge);
                newPending.fetched.set(fetched);
            });
            return new BitmapTermsQueryBuilder(fieldName, newPending);
        }
        return super.doRewrite(queryRewriteContext);
    }

    /** The query once its lookup has been fetched: the inline form, as if the request had carried the value. */
    private QueryBuilder resolved(Optional<String> fetched) {
        if (fetched.isEmpty()) {
            return new MatchNoneQueryBuilder(
                "The \"" + getName() + "\" query was rewritten to a \"match_none\" query because its lookup found no bitmap."
            );
        }
        // boost and name are inherited
        return new BitmapTermsQueryBuilder(fieldName, fetched.get());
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
        if (lookup != null || pending != null) {
            throw new UnsupportedOperationException("query must be rewritten first");
        }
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
            // The validation explanation includes the bitmap summary or a match-none shortcut. Neither
            // may depend on term or point bounds that include documents hidden by document-level security.
            case LONG -> longValues(
                bitmapBytes,
                context.isValidatingWithoutRewrite() ? HighRange.ALL : shardHighRange(context.getIndexReader(), numberFieldType)
            );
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
        return Objects.hash(fieldName, value, lookup, pending);
    }

    @Override
    protected boolean doEquals(BitmapTermsQueryBuilder other) {
        return Objects.equals(fieldName, other.fieldName)
            && Objects.equals(value, other.value)
            && Objects.equals(lookup, other.lookup)
            && Objects.equals(pending, other.pending);
    }

    /**
     * The result a clause waits for once it has registered its fetch. Compared by identity, so a pending clause equals only itself.
     */
    private static final class PendingLookup {
        /** The fetched bitmap, empty if the document or its value is missing. */
        private final SetOnce<Optional<String>> fetched = new SetOnce<>();
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        // A lookup is resolved into the inline form on the coordinating node, so only an unresolved lookup needs the newer version.
        return lookup != null ? BITMAP_TERMS_LOOKUP : BITMAP_TERMS_QUERY_ADDED;
    }
}
