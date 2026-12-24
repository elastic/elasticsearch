/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.SetOnce;
import org.apache.lucene.util.UnicodeUtil;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.CountingStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.XContentParserUtils;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.ConstantFieldType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * A filter for a field based on several terms matching on any of them.
 */
public class TermsQueryBuilder extends LeafQueryBuilder<TermsQueryBuilder> {
    public static final String NAME = "terms";

    private final String fieldName;
    private final BinaryValues values;
    private final TermsLookup termsLookup;
    private final Supplier<BinaryValues> supplier;

    public TermsQueryBuilder(String fieldName, TermsLookup termsLookup) {
        this(fieldName, null, termsLookup);
    }

    /**
     * constructor used internally for serialization of both value / termslookup variants
     */
    private TermsQueryBuilder(String fieldName, List<Object> values, TermsLookup termsLookup) {
        if (Strings.isEmpty(fieldName)) {
            throw new IllegalArgumentException("field name cannot be null.");
        }
        if (values == null && termsLookup == null) {
            throw new IllegalArgumentException("No value or termsLookup specified for terms query");
        }
        if (values != null && termsLookup != null) {
            throw new IllegalArgumentException("Both values and termsLookup specified for terms query");
        }
        this.fieldName = fieldName;
        // already converted in {@link fromXContent}
        this.values = values == null ? null : new BinaryValues(values, false);
        this.termsLookup = termsLookup;
        this.supplier = null;
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, String... values) {
        this(fieldName, values != null ? Arrays.asList(values) : null);
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, int... values) {
        this(fieldName, values != null ? Arrays.stream(values).boxed().toList() : null);
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, long... values) {
        this(fieldName, values != null ? Arrays.stream(values).boxed().toList() : null);
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, float... values) {
        this(fieldName, values != null ? IntStream.range(0, values.length).mapToObj(i -> values[i]).toList() : null);
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, double... values) {
        this(fieldName, values != null ? Arrays.stream(values).boxed().toList() : null);
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, Object... values) {
        this(fieldName, values != null ? Arrays.asList(values) : null);
    }

    /**
     * A filter for a field based on several terms matching on any of them.
     *
     * @param fieldName The field name
     * @param values The terms
     */
    public TermsQueryBuilder(String fieldName, Collection<?> values) {
        if (Strings.isEmpty(fieldName)) {
            throw new IllegalArgumentException("field name cannot be null.");
        }
        if (values == null) {
            throw new IllegalArgumentException("No value specified for terms query");
        }
        this.fieldName = fieldName;
        if (values instanceof BinaryValues binaryValues) {
            this.values = binaryValues;
        } else {
            this.values = new BinaryValues(values, true);
        }
        this.termsLookup = null;
        this.supplier = null;
    }

    private TermsQueryBuilder(String fieldName, Supplier<BinaryValues> supplier) {
        this.fieldName = fieldName;
        this.values = null;
        this.termsLookup = null;
        this.supplier = supplier;
    }

    /**
     * Read from a stream.
     */
    public TermsQueryBuilder(StreamInput in) throws IOException {
        super(in);
        this.fieldName = in.readString();
        this.termsLookup = in.readOptionalWriteable(TermsLookup::new);
        this.values = in.readOptionalWriteable(BinaryValues::new);
        this.supplier = null;
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        if (supplier != null) {
            throw new IllegalStateException("supplier must be null, can't serialize suppliers, missing a rewriteAndFetch?");
        }
        out.writeString(fieldName);
        out.writeOptionalWriteable(termsLookup);
        out.writeOptionalWriteable(values);
    }

    public String fieldName() {
        return this.fieldName;
    }

    public BinaryValues getValues() {
        return values;
    }

    /**
     * get readable values
     * only for {@link #toXContent} and tests, don't use this to construct a query.
     * use {@link #getValues()} instead.
     */
    public List<Object> values() {
        List<Object> readableValues = new ArrayList<>();
        for (Object value : values) {
            readableValues.add(AbstractQueryBuilder.maybeConvertToString(value));
        }
        return readableValues;
    }

    public TermsLookup termsLookup() {
        return this.termsLookup;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        if (this.termsLookup != null) {
            builder.startObject(fieldName);
            termsLookup.toXContent(builder, params);
            builder.endObject();
        } else {
            builder.field(fieldName, values());
        }
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    public static TermsQueryBuilder fromXContent(XContentParser parser) throws IOException {
        String fieldName = null;
        List<Object> values = null;
        TermsLookup termsLookup = null;

        String queryName = null;
        float boost = AbstractQueryBuilder.DEFAULT_BOOST;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (fieldName != null) {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + TermsQueryBuilder.NAME + "] query does not support multiple fields"
                    );
                }
                fieldName = currentFieldName;
                values = parseValues(parser);
            } else if (token == XContentParser.Token.START_OBJECT) {
                if (fieldName != null) {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "["
                            + TermsQueryBuilder.NAME
                            + "] query does not support more than one field. "
                            + "Already got: ["
                            + fieldName
                            + "] but also found ["
                            + currentFieldName
                            + "]"
                    );
                }
                fieldName = currentFieldName;
                termsLookup = TermsLookup.parseTermsLookup(parser);
            } else if (token.isValue()) {
                if (AbstractQueryBuilder.BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    boost = parser.floatValue();
                } else if (AbstractQueryBuilder.NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = parser.text();
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + TermsQueryBuilder.NAME + "] query does not support [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[" + TermsQueryBuilder.NAME + "] unknown token [" + token + "] after [" + currentFieldName + "]"
                );
            }
        }

        if (fieldName == null) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "["
                    + TermsQueryBuilder.NAME
                    + "] query requires a field name, "
                    + "followed by array of terms or a document lookup specification"
            );
        }

        TermsQueryBuilder builder = new TermsQueryBuilder(fieldName, values, termsLookup).boost(boost).queryName(queryName);

        return builder;
    }

    static List<Object> parseValues(XContentParser parser) throws IOException {
        List<Object> values = new ArrayList<>();
        while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
            Object value = maybeConvertToBytesRef(parser.objectBytes());
            if (value == null) {
                throw new ParsingException(parser.getTokenLocation(), "No value specified for terms query");
            }
            values.add(value);
        }
        return values;
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) throws IOException {
        if (termsLookup != null || supplier != null || values == null || values.isEmpty()) {
            throw new UnsupportedOperationException("query must be rewritten first");
        }
        // Checked on the shard against this index's own max_terms_count. Inline terms values are only capped
        // here; lookup values are also capped earlier, while the lookup is resolved.
        int maxTermsCount = context.getIndexSettings().getMaxTermsCount();
        if (values.size() > maxTermsCount) {
            throw tooManyTermsException(values.size(), maxTermsCount);
        }
        MappedFieldType fieldType = context.getFieldType(fieldName);
        if (fieldType == null) {
            throw new IllegalStateException("Rewrite first");
        }
        return fieldType.termsQuery(values, context);
    }

    private static IllegalArgumentException tooManyTermsException(int termsCount, int maxTermsCount) {
        return new IllegalArgumentException(
            "The number of terms ["
                + termsCount
                + "] used in the Terms Query request has exceeded "
                + "the allowed maximum of ["
                + maxTermsCount
                + "]. "
                + "This maximum can be set by changing the ["
                + IndexSettings.MAX_TERMS_COUNT_SETTING.getKey()
                + "] index level setting."
        );
    }

    private static IllegalArgumentException tooManyLookupTermsException(long termsCount, int maxTermsCount) {
        return new IllegalArgumentException(
            "The number of terms ["
                + termsCount
                + "] fetched by the terms lookups of the request has exceeded "
                + "the allowed maximum of ["
                + maxTermsCount
                + "]. "
                + "This maximum can be set by changing the ["
                + IndexSettings.MAX_TERMS_COUNT_SETTING.getKey()
                + "] index level setting."
        );
    }

    /**
     * Resolves the {@code index.max_terms_count} limit to apply while rewriting on the coordinating node, which has no single
     * index scope, to each lookup and to all the lookups of a request together. The most permissive limit across the resolved local
     * indices is returned so this early check never rejects a value list that a target shard would accept; each shard still enforces
     * its own limit when the query is built. When there is no local target index, such as for a search of remote indices only, the
     * default of the setting is returned, since the lookups are still resolved and copied into the requests here.
     */
    private static int resolveMaxTermsCount(QueryRewriteContext context) {
        ResolvedIndices resolvedIndices = context.getResolvedIndices();
        if (resolvedIndices == null) {
            return IndexSettings.MAX_TERMS_COUNT_SETTING.getDefault(Settings.EMPTY);
        }
        Collection<IndexMetadata> localIndices = resolvedIndices.getConcreteLocalIndicesMetadata().values();
        if (localIndices.isEmpty()) {
            return IndexSettings.MAX_TERMS_COUNT_SETTING.getDefault(Settings.EMPTY);
        }
        int maxTermsCount = 0;
        for (IndexMetadata indexMetadata : localIndices) {
            maxTermsCount = Math.max(maxTermsCount, IndexSettings.MAX_TERMS_COUNT_SETTING.get(indexMetadata.getSettings()));
        }
        return maxTermsCount;
    }

    /**
     * Reads the values at {@code path} from the source of a document into {@code values}, and returns how many values the path holds.
     * No more values than the limit of {@code values} are read into it, however many the path holds. By the time it returns, the values
     * read into {@code values} are charged in full, see {@link LookupValues#chargeRest()}.
     * <p>
     * The values are those that {@link XContentMapValues#extractRawValues(String, Map)} returns for the parsed source. The source is not
     * parsed into a map though, which takes several times the size of the whole source on the heap whatever the path selects. Only
     * the values at the path are read, and the rest of the document is skipped.
     */
    // Package-private for testing.
    static int readLookupValues(BytesReference source, String path, LookupValues values) throws IOException {
        final String[] pathElements = path.split("\\.");
        int count = 0;
        if (pathElements.length > 0) {
            // It is safe to use EMPTY here because this never uses namedObject
            try (
                XContentParser parser = XContentHelper.createParser(NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE, source)
            ) {
                XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
                count = readLookupValues(parser, pathElements, 0, values);
            }
        }
        values.chargeRest();
        return count;
    }

    /**
     * Reads the values of the object that the parser is positioned at the start of, which the first {@code index} elements of the path
     * lead to.
     */
    private static int readLookupValues(XContentParser parser, String[] path, int index, LookupValues values) throws IOException {
        int count = 0;
        for (XContentParser.Token token = parser.nextToken(); token != XContentParser.Token.END_OBJECT; token = parser.nextToken()) {
            XContentParserUtils.ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, parser);
            final int nextIndex = nextPathIndex(parser.currentName(), path, index);
            token = parser.nextToken();
            if (nextIndex == -1) {
                parser.skipChildren();
            } else {
                count += readLookupValues(parser, token, path, nextIndex, values);
            }
        }
        return count;
    }

    /**
     * Reads the values of the field value or array element that the parser is positioned at, which the first {@code index} elements of
     * the path lead to. Only a path that is fully consumed leads to values: an object at the end of the path holds none, and neither
     * does anything but an object or an array short of it.
     */
    private static int readLookupValues(XContentParser parser, XContentParser.Token token, String[] path, int index, LookupValues values)
        throws IOException {
        return switch (token) {
            case START_OBJECT -> {
                if (index == path.length) {
                    parser.skipChildren();
                    yield 0;
                }
                yield readLookupValues(parser, path, index, values);
            }
            case START_ARRAY -> {
                int count = 0;
                for (var element = parser.nextToken(); element != XContentParser.Token.END_ARRAY; element = parser.nextToken()) {
                    count += readLookupValues(parser, element, path, index, values);
                }
                yield count;
            }
            case VALUE_NULL -> 0;
            case VALUE_STRING, VALUE_NUMBER, VALUE_BOOLEAN, VALUE_EMBEDDED_OBJECT -> {
                if (index < path.length) {
                    yield 0;
                }
                if (values.isFull() == false) {
                    values.add(lookupValue(parser, token));
                }
                yield 1;
            }
            case FIELD_NAME, END_OBJECT, END_ARRAY -> throw new ParsingException(
                parser.getTokenLocation(),
                "Unexpected token [" + token + "]"
            );
        };
    }

    /**
     * Reads the value that the parser is positioned at into the object that {@link XContentParser#map()} reads it into.
     */
    private static Object lookupValue(XContentParser parser, XContentParser.Token token) throws IOException {
        return switch (token) {
            case VALUE_STRING -> parser.text();
            case VALUE_NUMBER -> parser.numberValue();
            case VALUE_BOOLEAN -> parser.booleanValue();
            case VALUE_EMBEDDED_OBJECT -> parser.binaryValue();
            case START_OBJECT, END_OBJECT, START_ARRAY, END_ARRAY, FIELD_NAME, VALUE_NULL -> throw new AssertionError(token);
        };
    }

    /**
     * Returns the number of path elements that a field named {@code field} leads to, in an object that the first {@code index}
     * elements lead to, or {@code -1} if the field is not on the path. A field whose name contains dots leads past several elements at
     * once, as {@code a.b} does for the path {@code a.b.c}.
     */
    private static int nextPathIndex(String field, String[] path, int index) {
        int offset = 0;
        for (int i = index; i < path.length; i++) {
            if (field.startsWith(path[i], offset) == false) {
                return -1;
            }
            offset += path[i].length();
            if (offset == field.length()) {
                return i + 1;
            }
            if (field.charAt(offset) != '.') {
                return -1;
            }
            offset++;
        }
        return -1;
    }

    /**
     * The values that a lookup reads from a document, charged to the {@link LookupReservation} of the rewrite while they are read. A
     * document can hold more values than the breaker has room for, so the breaker is checked as they are read, and the lookup stops at
     * the chunk that goes over the breaker's limit. The breaker is checked once per {@link #CHARGE_CHUNK_BYTES} of values, since a check
     * of the request breaker also checks the parent breaker, which can read the heap usage of the JVM.
     * <p>
     * Each value is also charged for its part of the serialized copy of the values, which the query keeps once it is sent to another
     * node. That copy is charged with the values, while the breaker can still refuse it.
     */
    // Package-private for testing.
    static final class LookupValues {
        static final long CHARGE_CHUNK_BYTES = ByteSizeUnit.MB.toBytes(1);

        private final List<Object> values = new ArrayList<>();
        private final int limit;
        @Nullable
        private final LookupReservation reservation;
        private final CountingStreamOutput counter = new CountingStreamOutput();
        /** What the values and their serialized copy take, besides the list that holds them and its header. */
        private long valueBytes;
        private long chargedBytes;

        /**
         * @param limit the most values to keep
         * @param reservation what the values are charged to, or {@code null} if they are not charged
         */
        LookupValues(int limit, @Nullable LookupReservation reservation) {
            this.limit = limit;
            this.reservation = reservation;
        }

        boolean isFull() {
            return values.size() >= limit;
        }

        /**
         * Keeps {@code value}, and once the values kept since the last charge take a chunk, charges them.
         *
         * @throws CircuitBreakingException if the breaker has no room for the chunk
         */
        void add(Object value) throws IOException {
            assert isFull() == false;
            values.add(value);
            if (value instanceof String string) {
                int utf8Length = UnicodeUtil.calcUTF16toUTF8Length(string, 0, string.length());
                // A string with as many UTF-8 bytes as characters is all ASCII, so Latin-1 without reading its characters again.
                boolean latin1 = utf8Length == string.length() || BinaryValues.isLatin1(string);
                valueBytes += BinaryValues.stringRamBytesUsed(string.length(), latin1);
                valueBytes += BinaryValues.stringSerializedBytes(utf8Length, counter);
            } else {
                valueBytes += BinaryValues.valueRamBytesUsed(value) + BinaryValues.valueSerializedBytes(value, counter);
            }
            if (valueBytes - chargedBytes >= CHARGE_CHUNK_BYTES) {
                charge(valueBytes - chargedBytes);
            }
        }

        /**
         * Charges what {@link #add} has not: the list and its serialized header, and the values kept since the last charge. The values
         * are then charged {@link BinaryValues#ramBytesUsed(List)} and {@link BinaryValues#serializedBytes(List)} in total.
         *
         * @throws CircuitBreakingException if the breaker has no room for it
         */
        void chargeRest() {
            int size = values.size();
            charge(BinaryValues.shallowRamBytesUsed(size) + BinaryValues.shallowSerializedBytes(size, counter) + valueBytes - chargedBytes);
        }

        private void charge(long bytes) {
            if (reservation != null) {
                reservation.reserve(bytes);
            }
            chargedBytes += bytes;
        }

        List<Object> list() {
            return values;
        }
    }

    /**
     * Resolves a {@code terms} lookup: fetches the referenced document and extracts the values at the lookup path.
     * <p>
     * Registered as a unique async action ({@link QueryRewriteContext#registerUniqueAsyncAction}) so that clauses pointing at
     * the same document (same index, id, path and routing) share one fetch instead of fetching per clause. The
     * {@code index.max_terms_count} limit is applied here, so an oversized lookup is rejected before the query is built.
     * <p>
     * The values it resolves are part of the rewritten query until the request completes, and a request can resolve any number of
     * lookups, so they are charged to the {@link LookupReservation} of the rewrite as they are read, see {@link LookupValues}, and again
     * for every copy written into a message that carries the query, see {@link BinaryValues#writeTo}.
     */
    private static final class TermsLookupFetch extends QueryRewriteAsyncAction<BinaryValues, TermsLookupFetch> {
        private final TermsLookup termsLookup;
        // The limit and the reservation are the same for every clause of a request, so they are not part of the dedup identity below.
        private final int maxTermsCount;
        @Nullable
        private final LookupReservation reservation;

        TermsLookupFetch(TermsLookup termsLookup, int maxTermsCount, @Nullable LookupReservation reservation) {
            this.termsLookup = termsLookup;
            this.maxTermsCount = maxTermsCount;
            this.reservation = reservation;
        }

        @Override
        protected boolean fetchesDocument() {
            return true;
        }

        @Override
        protected void execute(Client client, ActionListener<BinaryValues> listener) {
            GetRequest getRequest = new GetRequest(termsLookup.index(), termsLookup.id());
            getRequest.preference("_local").routing(termsLookup.routing());
            client.get(getRequest, listener.map(getResponse -> {
                if (getResponse.isSourceEmpty()) {
                    return new BinaryValues(List.of(), false);
                }
                // extracted values come straight from the document source, so they still need converting (unlike inline values,
                // which are already converted while parsing the query)
                LookupValues extractedValues = new LookupValues(maxTermsCount, reservation);
                int termsCount = readLookupValues(getResponse.getSourceAsBytesRef(), termsLookup.path(), extractedValues);
                if (termsCount > maxTermsCount) {
                    // reject here, during rewrite, before the values are copied into every clause and serialized to the data nodes
                    throw tooManyTermsException(termsCount, maxTermsCount);
                }
                return new BinaryValues(extractedValues.list(), true, reservation);
            }));
        }

        @Override
        public int doHashCode() {
            return termsLookup.hashCode();
        }

        @Override
        public boolean doEquals(TermsLookupFetch other) {
            return termsLookup.equals(other.termsLookup);
        }
    }

    @Override
    protected int doHashCode() {
        return Objects.hash(fieldName, values, termsLookup, supplier);
    }

    @Override
    protected boolean doEquals(TermsQueryBuilder other) {
        return Objects.equals(fieldName, other.fieldName)
            && Objects.equals(values, other.values)
            && Objects.equals(termsLookup, other.termsLookup)
            && Objects.equals(supplier, other.supplier);
    }

    @Override
    protected QueryBuilder doRewrite(QueryRewriteContext queryRewriteContext) throws IOException {
        if (supplier != null) {
            return supplier.get() == null ? this : new TermsQueryBuilder(this.fieldName, supplier.get());
        } else if (this.termsLookup != null) {
            SetOnce<BinaryValues> supplier = new SetOnce<>();
            int maxTermsCount = resolveMaxTermsCount(queryRewriteContext);
            // Clauses that look up the same document share one fetch, but each keeps its own copy of the values in the rewritten
            // query, so each counts them against the limit for all the lookups of the request.
            queryRewriteContext.registerUniqueAsyncAction(
                new TermsLookupFetch(termsLookup, maxTermsCount, queryRewriteContext.lookupReservation()),
                values -> {
                    long lookupTermsCount = queryRewriteContext.addLookupTerms(values.size());
                    if (lookupTermsCount > maxTermsCount) {
                        throw tooManyLookupTermsException(lookupTermsCount, maxTermsCount);
                    }
                    supplier.set(values);
                }
            );
            return new TermsQueryBuilder(this.fieldName, supplier::get);
        }

        if (values == null || values.isEmpty()) {
            return new MatchNoneQueryBuilder("The \"" + getName() + "\" query was rewritten to a \"match_none\" query.");
        }
        return super.doRewrite(queryRewriteContext);
    }

    @Override
    protected QueryBuilder doIndexMetadataRewrite(QueryRewriteContext context) {
        MappedFieldType fieldType = context.getFieldType(this.fieldName);
        if (fieldType == null) {
            return new MatchNoneQueryBuilder("The \"" + getName() + "\" query is against a field that does not exist");
        }
        return maybeRewriteBasedOnConstantFields(fieldType, context);
    }

    @Override
    protected QueryBuilder doCoordinatorRewrite(CoordinatorRewriteContext coordinatorRewriteContext) {
        MappedFieldType fieldType = coordinatorRewriteContext.getFieldType(this.fieldName);
        // we don't rewrite a null field type to `match_none` on the coordinator because the coordinator has access
        // to only a subset of fields see {@link CoordinatorRewriteContext#getFieldType}
        return maybeRewriteBasedOnConstantFields(fieldType, coordinatorRewriteContext);
    }

    private QueryBuilder maybeRewriteBasedOnConstantFields(@Nullable MappedFieldType fieldType, QueryRewriteContext context) {
        if (fieldType instanceof ConstantFieldType constantFieldType) {
            // This logic is correct for all field types, but by only applying it to constant
            // fields we also have the guarantee that it doesn't perform I/O, which is important
            // since rewrites might happen on a network thread.
            Query query = constantFieldType.innerTermsQuery(values, context);
            if (query instanceof MatchAllDocsQuery) {
                return new MatchAllQueryBuilder();
            } else if (query instanceof MatchNoDocsQuery) {
                return new MatchNoneQueryBuilder("The \"" + getName() + "\" query was rewritten to a \"match_none\" query.");
            } else {
                assert false : "Constant fields must produce match-all or match-none queries, got " + query;
            }
        }
        return this;
    }

    /**
     * Store terms as a {@link BytesReference}.
     * <p>
     * When users send a query contain a lot of terms, A {@link BytesReference} can help
     * gc and reduce the cost of {@link #doWriteTo}, which can be slow for lots of terms.
     */
    @SuppressWarnings("rawtypes")
    public static final class BinaryValues extends AbstractCollection implements Writeable {

        private static final long BYTES_REF_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(BytesRef.class);
        private static final long STRING_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(String.class);

        @Nullable
        private BytesReference valueRef;

        private final boolean convert;

        private final Collection<?> values;

        /**
         * The reservation of the rewrite whose lookup resolved these values, charged by {@link #writeTo} for every copy it writes, or
         * {@code null} if copies are not charged, as for inline values and values read from a stream.
         */
        @Nullable
        private final LookupReservation lookupReservation;

        private BinaryValues(StreamInput in) throws IOException {
            this.valueRef = null;
            this.convert = false;
            int ignored = in.readVInt();
            int ignored2 = in.readByte();
            assert ignored2 == StreamOutput.GENERIC_LIST_HEADER;
            values = in.readCollectionAsImmutableList(StreamInput::readGenericValue);
            lookupReservation = null;
        }

        private BinaryValues(Collection<?> values, boolean convert) {
            this(values, convert, null);
        }

        private BinaryValues(Collection<?> values, boolean convert, @Nullable LookupReservation lookupReservation) {
            this.convert = convert;
            this.values = values;
            this.lookupReservation = lookupReservation;
        }

        // Package-private for testing.
        static long ramBytesUsed(List<Object> values) {
            long bytes = shallowRamBytesUsed(values.size());
            for (Object value : values) {
                bytes += valueRamBytesUsed(value);
            }
            return bytes;
        }

        /**
         * What a list of {@code size} values takes, besides the values.
         */
        private static long shallowRamBytesUsed(int size) {
            return RamUsageEstimator.alignObjectSize(
                RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * size
            );
        }

        // Package-private for testing.
        static long valueRamBytesUsed(Object value) {
            if (value instanceof BytesRef bytesRef) {
                return BYTES_REF_SHALLOW_SIZE + RamUsageEstimator.sizeOf(bytesRef.bytes);
            }
            if (value instanceof String string) {
                return stringRamBytesUsed(string.length(), isLatin1(string));
            }
            return RamUsageEstimator.sizeOfObject(value, 0);
        }

        /**
         * What a string of {@code length} characters takes. A String keeps a byte a character when they are all Latin-1 and two
         * otherwise, while RamUsageEstimator#sizeOf(String) always counts two.
         */
        private static long stringRamBytesUsed(int length, boolean latin1) {
            long characterBytes = latin1 ? length : 2L * length;
            return STRING_SHALLOW_SIZE + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + characterBytes);
        }

        private static boolean isLatin1(String string) {
            for (int i = 0; i < string.length(); i++) {
                if (string.charAt(i) > 0xFF) {
                    return false;
                }
            }
            return true;
        }

        /**
         * What the serialized copy of {@code values} takes, which {@link #writeTo} keeps alongside them once it has written them, such as
         * when a query is sent to another node.
         */
        // Package-private for testing.
        static long serializedBytes(List<Object> values) throws IOException {
            CountingStreamOutput counter = new CountingStreamOutput();
            long bytes = shallowSerializedBytes(values.size(), counter);
            for (Object value : values) {
                bytes += valueSerializedBytes(value, counter);
            }
            return bytes;
        }

        /**
         * What {@link #serialize} writes for a list of {@code size} values, besides the values.
         */
        private static long shallowSerializedBytes(int size, CountingStreamOutput counter) {
            counter.reset();
            counter.writeByte(StreamOutput.GENERIC_LIST_HEADER);
            counter.writeVInt(size);
            return counter.position();
        }

        /**
         * What {@link #serialize} writes for {@code value}, which it converts first.
         */
        private static long valueSerializedBytes(Object value, CountingStreamOutput counter) throws IOException {
            if (value instanceof String string) {
                return stringSerializedBytes(UnicodeUtil.calcUTF16toUTF8Length(string, 0, string.length()), counter);
            }
            if (value instanceof BigDecimal) {
                // StreamOutput cannot write a BigDecimal, so no copy of one is made
                return 0;
            }
            counter.reset();
            counter.writeGenericValue(AbstractQueryBuilder.maybeConvertToBytesRef(value));
            return counter.position();
        }

        /**
         * What {@link #serialize} writes for a string of {@code utf8Length} UTF-8 bytes, as an exact-sized BytesRef of them: a type byte,
         * their length, and the bytes.
         */
        private static long stringSerializedBytes(int utf8Length, CountingStreamOutput counter) {
            counter.reset();
            counter.writeVInt(utf8Length);
            return 1 + counter.position() + utf8Length;
        }

        // Package-private for testing.
        static BytesReference serialize(Collection<?> values, boolean convert) {
            try (BytesStreamOutput output = new BytesStreamOutput()) {
                output.writeByte(StreamOutput.GENERIC_LIST_HEADER);
                output.writeVInt(values.size());
                if (convert) {
                    for (Object value : values) {
                        output.writeGenericValue(AbstractQueryBuilder.maybeConvertToBytesRef(value));
                    }
                } else {
                    for (Object value : values) {
                        output.writeGenericValue(value);
                    }
                }
                return output.bytes();
            } catch (IOException e) {
                throw new UncheckedIOException("failed to serialize TermsQueryBuilder", e);
            }
        }

        @Override
        public boolean remove(Object o) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean containsAll(Collection c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean addAll(Collection c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean removeAll(Collection c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean retainAll(Collection c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void clear() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int size() {
            return values.size();
        }

        @Override
        public Iterator<?> iterator() {
            var iter = values.iterator();
            return convert ? Iterators.map(iter, AbstractQueryBuilder::maybeConvertToBytesRef) : iter;
        }

        /**
         * Writes the serialized values. A message that carries the query holds a copy of them for every clause that has them, and the
         * coordinating node sends such a message to each node it fans the query out to. Values a lookup resolved are charged to its
         * reservation for each copy before it is written, and the copy stays charged until the request that holds the reservation
         * completes, so a breaker with no room for the copy fails the send rather than the copy running the node out of memory.
         */
        @Override
        public void writeTo(StreamOutput out) throws IOException {
            BytesReference bytes = asBytes();
            if (lookupReservation != null) {
                lookupReservation.reserveCopy(bytes.length());
            }
            out.writeBytesReference(bytes);
        }

        private BytesReference asBytes() {
            var ref = valueRef;
            if (ref == null) {
                ref = serialize(values, convert);
                valueRef = ref;
            }
            return ref;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            return Iterators.equals(iterator(), ((BinaryValues) o).iterator(), Objects::equals);
        }

        @Override
        public int hashCode() {
            int hash = 1;
            for (Object o : this) {
                hash = 31 * hash + o.hashCode();
            }
            return hash;
        }

    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.zero();
    }
}
