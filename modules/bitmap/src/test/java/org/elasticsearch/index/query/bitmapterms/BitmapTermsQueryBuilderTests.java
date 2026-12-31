/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesBuilder;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.AbstractQueryTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;
import org.roaringbitmap.RoaringBitmap;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Builds queries on an integer field, its alias, and an unmapped field: the alias must query the field it
 * points at, and the unmapped field must match nothing.
 * <p>
 * Queries with a {@code lookup} read their bitmap from a simulated lookup document: {@link #executeGet} serves the document
 * described by {@link #lookupDocument}, and field capabilities requests report {@link #lookupFieldType} for the lookup path.
 */
public class BitmapTermsQueryBuilderTests extends AbstractQueryTestCase<BitmapTermsQueryBuilder> {

    private static final String UNMAPPED_FIELD_NAME = "unmapped_field";
    private static final String LOOKUP_PATH = "members";

    /** What the simulated lookup document holds at {@link #LOOKUP_PATH}. */
    private enum LookupDocument {
        MISSING_DOCUMENT,
        MISSING_PATH,
        EMPTY_ARRAY,
        BITMAP,
        ARRAY,
        NUMBER,
        NOT_BASE64
    }

    private LookupDocument lookupDocument;
    /** The bitmap served when {@link #lookupDocument} is {@link LookupDocument#BITMAP}. */
    private String lookupBitmap;
    /**
     * The content type of the lookup document. JSON and YAML hold the bitmap as a base64 string; CBOR and SMILE hold it as raw bytes.
     */
    private XContentType lookupSourceType;
    /** Whether the bitmap is the only element of an array, as it is at a path through an array of objects. */
    private boolean lookupBitmapInArray;
    /** The mapped type of the lookup path that field capabilities report, or {@code null} for an unmapped path. */
    private String lookupFieldType;
    /** The concrete index the GET reports reading from, if not the requested one, as when an alias moves after field caps. */
    private String getIndex;
    /** The concrete indices that field caps report the lookup index resolved to, if not just the requested one. */
    private String[] fieldCapsIndices;
    /** The settings of the simulated coordinating node. */
    private Settings nodeSettings;
    private final AtomicInteger getCount = new AtomicInteger();
    private final AtomicInteger fieldCapsCount = new AtomicInteger();

    @Before
    public void initLookupDocument() {
        lookupDocument = randomFrom(
            LookupDocument.MISSING_DOCUMENT,
            LookupDocument.MISSING_PATH,
            LookupDocument.EMPTY_ARRAY,
            LookupDocument.BITMAP
        );
        lookupBitmap = randomBitmap();
        lookupSourceType = randomFrom(XContentType.values()).canonical();
        lookupBitmapInArray = randomBoolean();
        lookupFieldType = "binary";
        getIndex = null;
        fieldCapsIndices = null;
        nodeSettings = Settings.EMPTY;
        getCount.set(0);
        fieldCapsCount.set(0);
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(BitmapPlugin.class);
    }

    @Override
    protected BitmapTermsQueryBuilder doCreateTestQueryBuilder() {
        String fieldName = randomFrom(INT_FIELD_NAME, INT_ALIAS_FIELD_NAME, UNMAPPED_FIELD_NAME);
        if (randomBoolean()) {
            return new BitmapTermsQueryBuilder(fieldName, randomLookup());
        }
        return new BitmapTermsQueryBuilder(fieldName, randomBitmap());
    }

    private static String randomBitmap() {
        return bitmap(IntStream.generate(() -> randomNonNegativeInt()).limit(randomIntBetween(0, 20)).toArray());
    }

    private static TermsLookup randomLookup() {
        TermsLookup lookup = new TermsLookup(randomAlphaOfLength(10), randomAlphaOfLength(10), LOOKUP_PATH, BitmapTermsQueryBuilder.NAME);
        return lookup.routing(randomBoolean() ? randomAlphaOfLength(10) : null);
    }

    @Override
    protected void doAssertLuceneQuery(BitmapTermsQueryBuilder queryBuilder, Query query, SearchExecutionContext context)
        throws IOException {
        String value = queryBuilder.lookup() == null ? queryBuilder.value() : lookupDocument == LookupDocument.BITMAP ? lookupBitmap : null;
        if (queryBuilder.fieldName().equals(UNMAPPED_FIELD_NAME) || value == null) {
            assertThat(query, instanceOf(MatchNoDocsQuery.class));
            return;
        }
        IntBitmap values = IntBitmap.deserialize(Base64.getDecoder().decode(value));
        if (values.isEmpty()) {
            assertThat(query, instanceOf(MatchNoDocsQuery.class));
        } else {
            assertThat(query, equalTo(new BitmapBKDQuery(expectedFieldName(queryBuilder.fieldName()), values)));
        }
    }

    @Override
    protected GetResponse executeGet(GetRequest getRequest) {
        getCount.incrementAndGet();
        // the fetch reads the local copy, with the lookup's routing, and only the lookup path of the source
        assertThat(getRequest.preference(), equalTo("_local"));
        assertThat(getRequest.fetchSourceContext().includes(), arrayContaining(LOOKUP_PATH));
        if (lookupDocument == LookupDocument.MISSING_DOCUMENT) {
            return new GetResponse(new GetResult(getRequest.index(), getRequest.id(), -2, 0, -1, false, null, null, null));
        }
        BytesReference source;
        try {
            XContentBuilder builder = XContentFactory.contentBuilder(lookupSourceType).startObject();
            switch (lookupDocument) {
                case MISSING_PATH -> builder.field("other", "value");
                // as a client indexes a binary value: base64 in JSON and YAML, raw bytes in CBOR and SMILE
                case EMPTY_ARRAY -> builder.startArray(LOOKUP_PATH).endArray();
                case BITMAP -> {
                    byte[] bitmap = Base64.getDecoder().decode(lookupBitmap);
                    if (lookupBitmapInArray) {
                        builder.startArray(LOOKUP_PATH).value(bitmap).endArray();
                    } else {
                        builder.field(LOOKUP_PATH, bitmap);
                    }
                }
                case ARRAY -> builder.array(LOOKUP_PATH, lookupBitmap, lookupBitmap);
                case NUMBER -> builder.field(LOOKUP_PATH, 42);
                case NOT_BASE64 -> builder.field(LOOKUP_PATH, "bitmap\u00e9");
                case MISSING_DOCUMENT -> throw new AssertionError("handled above");
            }
            source = BytesReference.bytes(builder.endObject());
        } catch (IOException e) {
            throw new ElasticsearchException("failed to build the lookup document", e);
        }
        String index = getIndex == null ? getRequest.index() : getIndex;
        return new GetResponse(new GetResult(index, getRequest.id(), 0, 1, 0, true, source, null, null));
    }

    @Override
    protected boolean canSimulateMethod(Method method, Object[] args) throws NoSuchMethodException {
        return method.equals(Client.class.getMethod("fieldCaps", FieldCapabilitiesRequest.class, ActionListener.class))
            || method.equals(Client.class.getMethod("settings"));
    }

    @Override
    protected Object simulateMethod(Method method, Object[] args) {
        if (method.getName().equals("settings")) {
            // the node settings, which the lookup budget reads http.max_content_length from
            return nodeSettings;
        }
        fieldCapsCount.incrementAndGet();
        FieldCapabilitiesRequest request = (FieldCapabilitiesRequest) args[0];
        assertThat(request.fields(), arrayContaining(LOOKUP_PATH));
        String index = request.indices()[0];
        Map<String, Map<String, FieldCapabilities>> fields = lookupFieldType == null
            ? Map.of()
            : Map.of(LOOKUP_PATH, Map.of(lookupFieldType, new FieldCapabilitiesBuilder(LOOKUP_PATH, lookupFieldType).build()));
        @SuppressWarnings("unchecked")  // matched in canSimulateMethod
        ActionListener<FieldCapabilitiesResponse> listener = (ActionListener<FieldCapabilitiesResponse>) args[1];
        listener.onResponse(new FieldCapabilitiesResponse(fieldCapsIndices == null ? new String[] { index } : fieldCapsIndices, fields));
        return null;
    }

    @Override
    public void testMustRewrite() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext();
        context.setAllowUnmappedFields(true);
        BitmapTermsQueryBuilder queryBuilder = new BitmapTermsQueryBuilder(UNMAPPED_FIELD_NAME, bitmap(1));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> queryBuilder.toQuery(context));
        assertEquals(
            "[bitmap_terms] query on unmapped field ["
                + UNMAPPED_FIELD_NAME
                + "] must be rewritten before it is converted to a Lucene query.",
            e.getMessage()
        );
        assertThat(queryBuilder.rewrite(createQueryRewriteContext()), instanceOf(MatchNoneQueryBuilder.class));

        BitmapTermsQueryBuilder lookupQuery = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup());
        UnsupportedOperationException uoe = expectThrows(UnsupportedOperationException.class, () -> lookupQuery.toQuery(context));
        assertEquals("query must be rewritten first", uoe.getMessage());
    }

    public void testLookupIsRewrittenIntoInlineValue() {
        lookupDocument = LookupDocument.BITMAP;
        float boost = randomFloat();
        String queryName = randomAlphaOfLength(5);
        QueryBuilder query = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup()).boost(boost).queryName(queryName);
        QueryBuilder rewritten = rewriteAndFetch(query, createQueryRewriteContext());
        assertEquals(new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookupBitmap).boost(boost).queryName(queryName), rewritten);
    }

    public void testIdenticalLookupsAreFetchedOnce() {
        lookupDocument = LookupDocument.BITMAP;
        TermsLookup lookup = randomLookup();
        BoolQueryBuilder query = new BoolQueryBuilder();
        int clauses = randomIntBetween(2, 8);
        for (int i = 0; i < clauses; i++) {
            query.should(new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookup));
        }
        BoolQueryBuilder rewritten = (BoolQueryBuilder) rewriteAndFetch(query, createQueryRewriteContext());
        assertEquals("identical lookups must be fetched once", 1, getCount.get());
        assertEquals("identical lookups must check the lookup field once", 1, fieldCapsCount.get());
        // every clause receives the same string, not a copy
        String first = ((BitmapTermsQueryBuilder) rewritten.should().get(0)).value();
        for (QueryBuilder clause : rewritten.should()) {
            assertSame(first, ((BitmapTermsQueryBuilder) clause).value());
        }

        getCount.set(0);
        BoolQueryBuilder distinct = new BoolQueryBuilder().should(
            new BitmapTermsQueryBuilder(INT_FIELD_NAME, new TermsLookup("lookup", "1", LOOKUP_PATH, BitmapTermsQueryBuilder.NAME))
        ).should(new BitmapTermsQueryBuilder(INT_FIELD_NAME, new TermsLookup("lookup", "2", LOOKUP_PATH, BitmapTermsQueryBuilder.NAME)));
        rewriteAndFetch(distinct, createQueryRewriteContext());
        assertEquals("distinct lookups must be fetched separately", 2, getCount.get());
    }

    public void testFetchesStopOnceTheLimitIsExceeded() {
        lookupDocument = LookupDocument.BITMAP;
        // none fitting: the first bitmap alone exceeds the limit
        int fitting = randomIntBetween(0, 5);
        long limit = fitting == 0 ? lookupBitmap.length() - 1 : (long) lookupBitmap.length() * fitting;
        nodeSettings = Settings.builder().put("http.max_content_length", limit + "b").build();
        BoolQueryBuilder query = new BoolQueryBuilder();
        int distinct = fitting + randomIntBetween(2, 10);
        for (int i = 0; i < distinct; i++) {
            query.should(new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup()));
        }
        expectThrows(IllegalArgumentException.class, () -> rewriteAndFetch(query, createQueryRewriteContext()));
        // fetches run one at a time, each charged before the next starts, so the one that exceeded the limit is the last
        assertEquals(fitting + 1, getCount.get());
    }

    /** The per-clause charge runs after caching, so only the check on raw bytes can keep an oversized bitmap out of the cache. */
    public void testOversizedRawBitmapIsNotCached() {
        lookupDocument = LookupDocument.BITMAP;
        lookupBitmap = bitmap(5, 15);
        nodeSettings = Settings.builder().put("http.max_content_length", (2 * lookupBitmap.length() - 1) + "b").build();
        for (XContentType type : List.of(XContentType.CBOR, XContentType.SMILE)) {
            lookupSourceType = type;
            QueryRewriteContext context = createQueryRewriteContext();
            BitmapLookups lookups = context.getOrCreateSharedState(BitmapLookups.class, BitmapLookups::new);
            TermsLookup first = randomLookup();
            TermsLookup second = randomLookup();
            rewriteAndFetch(new BitmapTermsQueryBuilder(INT_FIELD_NAME, first), context);
            assertEquals(lookupBitmap, lookups.fetched(first).orElseThrow());
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> rewriteAndFetch(new BitmapTermsQueryBuilder(INT_FIELD_NAME, second), context)
            );
            assertThat(e.getMessage(), containsString("[http.max_content_length]"));
            assertNull(lookups.fetched(second));
        }
    }

    /**
     * A search rewrites its parts in turn, such as a retriever and then the aggregations, with one context. A lookup used in several
     * rounds is fetched once, so they all use the same bitmap even if the document changes in between. Every clause is charged the
     * whole bitmap, also when it shares a fetch, against one limit for the whole search.
     */
    public void testLookupIsSharedByEveryRewriteRound() {
        lookupDocument = LookupDocument.BITMAP;
        String firstBitmap = lookupBitmap;
        int clauses = randomIntBetween(2, 5);
        long limit = (long) firstBitmap.length() * (clauses + 1);
        nodeSettings = Settings.builder().put("http.max_content_length", limit + "b").build();
        TermsLookup lookup = randomLookup();
        BoolQueryBuilder query = new BoolQueryBuilder();
        for (int i = 0; i < clauses; i++) {
            query.should(new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookup));
        }
        QueryRewriteContext context = createQueryRewriteContext();
        rewriteAndFetch(query, context);

        lookupBitmap = randomValueOtherThan(firstBitmap, BitmapTermsQueryBuilderTests::randomBitmap);
        QueryBuilder laterRound = new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookup);
        assertEquals(new BitmapTermsQueryBuilder(INT_FIELD_NAME, firstBitmap), rewriteAndFetch(laterRound, context));
        assertEquals("a lookup must be fetched once per request", 1, getCount.get());

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookup), context)
        );
        assertThat(
            e.getMessage(),
            containsString("[bitmap_terms] lookups in this request expand to more than [" + ByteSizeValue.ofBytes(limit) + "] of bitmaps")
        );
        assertThat(e.getMessage(), containsString("[http.max_content_length]"));
    }

    public void testFetchesStopAfterAFailure() {
        lookupFieldType = randomFrom("keyword", null);
        BoolQueryBuilder query = new BoolQueryBuilder();
        int lookups = randomIntBetween(2, 10);
        for (int i = 0; i < lookups; i++) {
            query.should(new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup()));
        }
        expectThrows(IllegalArgumentException.class, () -> rewriteAndFetch(query, createQueryRewriteContext()));
        assertEquals("no fetch may start once one has failed the request", 1, fieldCapsCount.get());
    }

    public void testLookupIndexMustNotChangeAfterTheMappingCheck() {
        lookupDocument = LookupDocument.BITMAP;
        TermsLookup lookup = randomLookup();
        getIndex = randomValueOtherThan(lookup.index(), () -> randomAlphaOfLength(10));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookup), createQueryRewriteContext())
        );
        assertThat(e.getMessage(), containsString("but to [" + getIndex + "] when the document was read"));
    }

    public void testLookupIndexMustResolveToOneIndex() {
        lookupDocument = LookupDocument.BITMAP;
        TermsLookup lookup = randomLookup();
        fieldCapsIndices = new String[] { lookup.index() + "-1", lookup.index() + "-2" };
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(new BitmapTermsQueryBuilder(INT_FIELD_NAME, lookup), createQueryRewriteContext())
        );
        assertThat(e.getMessage(), containsString("must resolve to a single index, but resolved to [" + fieldCapsIndices[0] + ", "));
        assertEquals("the document must not be read", 0, getCount.get());
    }

    public void testLookupPathMustBeBinary() {
        lookupDocument = LookupDocument.BITMAP;
        // null for an unmapped path
        lookupFieldType = randomFrom("keyword", "text", "object", "long", null);
        BitmapTermsQueryBuilder query = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(query, createQueryRewriteContext())
        );
        String index = query.lookup().index();
        assertThat(
            e.getMessage(),
            equalTo(
                lookupFieldType == null
                    ? "[bitmap_terms] lookup path [members] is not mapped in index [" + index + "]; it must be mapped as a [binary] field"
                    : "[bitmap_terms] lookup path [members] in index ["
                        + index
                        + "] must be mapped as a [binary] field, but is mapped as ["
                        + lookupFieldType
                        + "]"
            )
        );
        assertEquals("the document must not be read when the lookup field is rejected", 0, getCount.get());
    }

    public void testLookupValueMustBeSingleString() {
        lookupDocument = randomFrom(LookupDocument.ARRAY, LookupDocument.NUMBER, LookupDocument.NOT_BASE64);
        BitmapTermsQueryBuilder query = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(query, createQueryRewriteContext())
        );
        assertThat(e.getMessage(), containsString("must hold a single base64-encoded bitmap, but holds "));
        assertThat(e.getMessage(), containsString(switch (lookupDocument) {
            case ARRAY -> "an array";
            case NUMBER -> "a value of type [Integer]";
            case NOT_BASE64 -> "a string that is not base64";
            case MISSING_DOCUMENT, MISSING_PATH, EMPTY_ARRAY, BITMAP -> throw new AssertionError(lookupDocument);
        }));
    }

    public void testRemoteLookupIndexIsRejected() {
        BitmapTermsQueryBuilder query = new BitmapTermsQueryBuilder(
            INT_FIELD_NAME,
            new TermsLookup("remote:lookup", "1", LOOKUP_PATH, BitmapTermsQueryBuilder.NAME)
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(query, createQueryRewriteContext())
        );
        assertEquals("[bitmap_terms] lookup does not support remote indices, but got [remote:lookup]", e.getMessage());
    }

    public void testSerializationFailsUnlessFetched() throws IOException {
        lookupDocument = LookupDocument.BITMAP;
        QueryBuilder query = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup());
        QueryBuilder pending = Rewriteable.rewrite(query, createQueryRewriteContext());
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> pending.writeTo(new BytesStreamOutput()));
        assertEquals("supplier must be null, can't serialize suppliers, missing a rewriteAndFetch?", e.getMessage());
        rewriteAndFetch(query, createQueryRewriteContext()).writeTo(new BytesStreamOutput());
    }

    public void testSerializationAcrossVersions() throws IOException {
        TransportVersion beforeLookup = TransportVersionUtils.getPreviousVersion(BitmapTermsQueryBuilder.BITMAP_TERMS_LOOKUP);
        assertTrue(beforeLookup.supports(BitmapTermsQueryBuilder.BITMAP_TERMS_QUERY_ADDED));
        TransportVersion withLookup = TransportVersionUtils.randomVersionSupporting(BitmapTermsQueryBuilder.BITMAP_TERMS_LOOKUP);

        BitmapTermsQueryBuilder inline = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomBitmap());
        assertEquals(BitmapTermsQueryBuilder.BITMAP_TERMS_QUERY_ADDED, inline.getMinimalSupportedVersion());
        assertEquals(inline, assertSerialization(inline, beforeLookup));
        assertEquals(inline, assertSerialization(inline, withLookup));

        BitmapTermsQueryBuilder lookup = new BitmapTermsQueryBuilder(INT_FIELD_NAME, randomLookup());
        assertEquals(BitmapTermsQueryBuilder.BITMAP_TERMS_LOOKUP, lookup.getMinimalSupportedVersion());
        assertEquals(lookup, assertSerialization(lookup, withLookup));
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(beforeLookup);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> lookup.writeTo(out));
        assertThat(e.getMessage(), containsString("[bitmap_terms] query with a [lookup] can't be sent to a node on transport version"));
    }

    public void testFromJsonWithLookup() throws IOException {
        String json = """
            {
              "bitmap_terms" : {
                "field" : "mapped_int",
                "lookup" : {
                  "index" : "saved-sets",
                  "id" : "set-1",
                  "path" : "members",
                  "routing" : "r1"
                },
                "boost" : 1.0
              }
            }""";
        BitmapTermsQueryBuilder parsed = (BitmapTermsQueryBuilder) parseQuery(json);
        checkGeneratedJson(json, parsed);
        assertNull(parsed.value());
        assertEquals(new TermsLookup("saved-sets", "set-1", "members").routing("r1"), parsed.lookup());
    }

    public void testValueAndLookupAreExclusive() {
        String both = """
            {
              "bitmap_terms" : {
                "field" : "mapped_int",
                "value" : "OjAAAAEAAAAAAAAAEAAAAAEA",
                "lookup" : { "index" : "saved-sets", "id" : "set-1", "path" : "members" }
              }
            }""";
        ParsingException e = expectThrows(ParsingException.class, () -> parseQuery(both));
        assertEquals("[bitmap_terms] requires either a [value] or a [lookup], but not both", e.getMessage());

        String neither = """
            {
              "bitmap_terms" : {
                "field" : "mapped_int"
              }
            }""";
        e = expectThrows(ParsingException.class, () -> parseQuery(neither));
        assertEquals("[bitmap_terms] requires either a [value] or a [lookup]", e.getMessage());
    }

    private static String bitmap(int... values) {
        RoaringBitmap bitmap = RoaringBitmap.bitmapOf(values);
        ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
        bitmap.serialize(buffer);
        return Base64.getEncoder().encodeToString(buffer.array());
    }
}
