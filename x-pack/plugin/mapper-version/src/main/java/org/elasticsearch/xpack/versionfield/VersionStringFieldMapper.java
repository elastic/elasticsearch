/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.versionfield;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.FilteredTermsEnum;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.MultiTerms;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.AutomatonQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.util.AttributeSource;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton.AUTOMATON_TYPE;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.AutomatonQueries;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.ColumnarOffsetsBuilder;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfColumnTransforms;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.plain.SortedSetOrdinalsIndexFieldData;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldArrayContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.ImmenseTerms;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.SearchAfterTermsEnum;
import org.elasticsearch.index.mapper.SortedSetDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SortedSetWithOffsetsDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.SourceValueFetcher;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TermBasedFieldType;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.versionfield.VersionEncoder.EncodedVersion;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.lucene.search.MultiTermQuery.CONSTANT_SCORE_REWRITE;
import static org.elasticsearch.search.SearchService.ALLOW_EXPENSIVE_QUERIES;
import static org.elasticsearch.xpack.versionfield.VersionEncoder.encodeVersion;

/**
 * A {@link FieldMapper} for indexing fields with version strings.
 *
 * The binary encoding of these strings will sort without decoding, according to semver.  See {@link VersionEncoder}
 *
 * NB: If you are looking for the document version field _version, you want {@link org.elasticsearch.index.mapper.VersionFieldMapper}
 */
public class VersionStringFieldMapper extends FieldMapper {

    private static final byte[] MIN_VALUE = new byte[16];
    private static final byte[] MAX_VALUE = new byte[16];
    static {
        Arrays.fill(MIN_VALUE, (byte) 0);
        Arrays.fill(MAX_VALUE, (byte) -1);
    }

    public static final String CONTENT_TYPE = "version";

    public static class Defaults {
        public static final FieldType FIELD_TYPE;

        static {
            FieldType ft = new FieldType();
            ft.setTokenized(false);
            ft.setOmitNorms(true);
            ft.setIndexOptions(IndexOptions.DOCS);
            FIELD_TYPE = freezeAndDeduplicateFieldType(ft);
        }
    }

    static class Builder extends FieldMapper.Builder {

        private final Parameter<Map<String, String>> meta = Parameter.metaParam();
        private final IndexSettings indexSettings;

        Builder(String name, IndexSettings indexSettings) {
            super(name);
            this.indexSettings = indexSettings;
        }

        private VersionStringFieldType buildFieldType(MapperBuilderContext context, FieldType fieldtype) {
            return new VersionStringFieldType(context.buildFullName(leafName()), fieldtype, meta.getValue());
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public VersionStringFieldMapper build(MapperBuilderContext context) {
            FieldType fieldtype = new FieldType(Defaults.FIELD_TYPE);
            return new VersionStringFieldMapper(
                leafName(),
                fieldtype,
                buildFieldType(context, fieldtype),
                builderParams(this, context),
                offsetsFieldName(context)
            );
        }

        @Nullable
        private String offsetsFieldName(MapperBuilderContext context) {
            if (indexSettings.getIndexVersionCreated().before(IndexVersions.COLUMNAR_VERSION_AND_POINT_ARRAY_ORDER)) {
                return null;
            }
            // Version fields have no multi_value parameter, so they always accept arrays.
            return FieldArrayContext.getOffsetsFieldName(context, indexSettings.getMode().isStrictColumnar(), true, true, this);
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { meta };
        }
    }

    public static final TypeParser PARSER = new TypeParser((n, c) -> new Builder(n, c.getIndexSettings()));

    public static final class VersionStringFieldType extends TermBasedFieldType {

        private VersionStringFieldType(String name, FieldType fieldType, Map<String, String> meta) {
            super(
                name,
                IndexType.terms(true, true),
                false,
                new TextSearchInfo(fieldType, null, Lucene.KEYWORD_ANALYZER, Lucene.KEYWORD_ANALYZER),
                meta
            );
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            return SourceValueFetcher.toString(name(), context, format);
        }

        @Override
        public Query existsQuery(SearchExecutionContext context) {
            return new FieldExistsQuery(name());
        }

        @Override
        public Query prefixQuery(
            String value,
            MultiTermQuery.RewriteMethod method,
            boolean caseInsensitive,
            SearchExecutionContext context
        ) {
            return wildcardQuery(value + "*", method, caseInsensitive, context);
        }

        /**
         * We cannot simply use RegexpQuery directly since we use the encoded terms from the dictionary, but the
         * automaton in the query will assume unencoded terms. We are running through all terms, decode them and
         * then run them through the automaton manually instead. This is not as efficient as intersecting the original
         * Terms with the compiled automaton, but we expect the number of distinct version terms indexed into this field
         * to be low enough and the use of "regexp" queries on this field rare enough to brute-force this
         */
        @Override
        public Query regexpQuery(
            String value,
            int syntaxFlags,
            int matchFlags,
            int maxDeterminizedStates,
            @Nullable MultiTermQuery.RewriteMethod method,
            SearchExecutionContext context
        ) {
            if (context.allowExpensiveQueries() == false) {
                throw new ElasticsearchException(
                    "[regexp] queries cannot be executed when '" + ALLOW_EXPENSIVE_QUERIES.getKey() + "' is set to false."
                );
            }
            Term term = new Term(name(), new BytesRef(value));
            CircuitBreaker breaker = context.getCircuitBreaker();
            Automaton automaton = AutomatonQueries.toRegexpAutomaton(term, syntaxFlags, matchFlags, maxDeterminizedStates, breaker);
            // An AutomatonQuery compiles the DFA into its UTF-8 run form as it is constructed, which peaks well above the DFA.
            AutomatonQuery query = AutomatonQueries.reservingCompile(
                automaton,
                breaker,
                ChildMemoryCircuitBreaker.CATEGORY_REGEXP,
                () -> decodingRegexpQuery(term, automaton, method)
            );
            if (breaker != null) {
                // Charged now rather than by the walk over the finished query, which other clauses may be built before.
                context.addCircuitBreakerMemory(query.ramBytesUsed(), ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
                context.markQueryMemoryPreCharged(query);
            }
            return query;
        }

        private static AutomatonQuery decodingRegexpQuery(Term term, Automaton automaton, @Nullable MultiTermQuery.RewriteMethod method) {
            return new AutomatonQuery(term, automaton, false, method == null ? CONSTANT_SCORE_REWRITE : method) {

                @Override
                public String toString(String field) {
                    return (term.field().equals(field) ? "" : term.field() + ":") + "/" + term.text() + "/";
                }

                @Override
                protected TermsEnum getTermsEnum(Terms terms, AttributeSource atts) throws IOException {
                    return new FilteredTermsEnum(terms.iterator(), false) {

                        @Override
                        protected AcceptStatus accept(BytesRef term) throws IOException {
                            BytesRef decoded = VersionEncoder.decodeVersion(term);
                            if (compiled.runAutomaton == null) {
                                return switch (compiled.type) {
                                    case SINGLE -> decoded.equals(compiled.term) ? AcceptStatus.YES : AcceptStatus.NO;
                                    case ALL -> AcceptStatus.YES;
                                    case NONE -> AcceptStatus.NO;
                                    default -> {
                                        assert false : "Unexpected automaton type: " + compiled.type;
                                        yield AcceptStatus.NO;
                                    }
                                };
                            }
                            boolean accepted = compiled.runAutomaton.run(decoded.bytes, decoded.offset, decoded.length);
                            if (accepted) {
                                return AcceptStatus.YES;
                            }
                            return AcceptStatus.NO;
                        }
                    };
                }
            };
        }

        /**
         * We cannot simply use FuzzyQuery directly since we use the encoded terms from the dictionary, but the
         * automaton in the query will assume unencoded terms. We are running through all terms, decode them and
         * then run them through the automaton manually instead. This is not as efficient as intersecting the original
         * Terms with the compiled automaton, but we expect the number of distinct version terms indexed into this field
         * to be low enough and the use of "fuzzy" queries on this field rare enough to brute-force this
         */
        @Override
        public Query fuzzyQuery(
            Object value,
            Fuzziness fuzziness,
            int prefixLength,
            int maxExpansions,
            boolean transpositions,
            SearchExecutionContext context,
            @Nullable MultiTermQuery.RewriteMethod rewriteMethod
        ) {
            if (context.allowExpensiveQueries() == false) {
                throw new ElasticsearchException(
                    "[fuzzy] queries cannot be executed when '" + ALLOW_EXPENSIVE_QUERIES.getKey() + "' is set to false."
                );
            }
            MultiTermQuery.RewriteMethod effectiveRewrite = rewriteMethod != null
                ? rewriteMethod
                : FuzzyQuery.defaultRewriteMethod(maxExpansions);
            FuzzyQuery query = new FuzzyQuery(
                new Term(name(), BytesRefs.toBytesRef(value)),
                fuzziness.asDistance(BytesRefs.toString(value)),
                prefixLength,
                maxExpansions,
                transpositions,
                effectiveRewrite
            ) {
                @Override
                protected TermsEnum getTermsEnum(Terms terms, AttributeSource atts) throws IOException {
                    ByteRunAutomaton runAutomaton = getAutomata().runAutomaton;

                    return new FilteredTermsEnum(terms.iterator(), false) {

                        @Override
                        protected AcceptStatus accept(BytesRef term) throws IOException {
                            BytesRef decoded = VersionEncoder.decodeVersion(term);
                            boolean accepted = runAutomaton.run(decoded.bytes, decoded.offset, decoded.length);
                            if (accepted) {
                                return AcceptStatus.YES;
                            }
                            return AcceptStatus.NO;
                        }
                    };
                }
            };
            return query;
        }

        @Override
        public Query wildcardQuery(
            String value,
            MultiTermQuery.RewriteMethod method,
            boolean caseInsensitive,
            SearchExecutionContext context
        ) {
            if (context.allowExpensiveQueries() == false) {
                throw new ElasticsearchException(
                    "[wildcard] queries cannot be executed when '" + ALLOW_EXPENSIVE_QUERIES.getKey() + "' is set to false."
                );
            }

            return method == null
                ? new VersionFieldWildcardQuery(new Term(name(), value), caseInsensitive)
                : new VersionFieldWildcardQuery(new Term(name(), value), caseInsensitive, method);
        }

        @Override
        protected BytesRef indexedValueForSearch(Object value) {
            String valueAsString;
            if (value instanceof String) {
                valueAsString = (String) value;
            } else if (value instanceof BytesRef) {
                // encoded string, need to re-encode
                valueAsString = ((BytesRef) value).utf8ToString();
            } else {
                throw new IllegalArgumentException("Illegal value type: " + value.getClass() + ", value: " + value);
            }
            return encodeVersion(valueAsString).bytesRef;
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            failIfNoDocValues();
            return new BytesRefsFromOrdsBlockLoader(name(), blContext.ordinalsByteSize());
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            return new SortedSetOrdinalsIndexFieldData.Builder(name(), CoreValuesSourceType.KEYWORD, VersionStringDocValuesField::new);
        }

        @Override
        public Object valueForDisplay(Object value) {
            if (value == null) {
                return null;
            }
            return VERSION_DOCVALUE.format((BytesRef) value);
        }

        @Override
        public DocValueFormat docValueFormat(@Nullable String format, ZoneId timeZone) {
            checkNoFormat(format);
            checkNoTimeZone(timeZone);
            return VERSION_DOCVALUE;
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            SearchExecutionContext context
        ) {
            BytesRef lower = lowerTerm == null ? null : indexedValueForSearch(lowerTerm);
            BytesRef upper = upperTerm == null ? null : indexedValueForSearch(upperTerm);
            return new TermRangeQuery(name(), lower, upper, includeLower, includeUpper);
        }

        @Override
        public TermsEnum getTerms(IndexReader reader, String prefix, boolean caseInsensitive, String searchAfter) throws IOException {

            Terms terms = MultiTerms.getTerms(reader, name());
            if (terms == null) {
                // Field does not exist on this shard.
                return null;
            }
            CompiledAutomaton prefixAutomaton = VersionEncoder.prefixAutomaton(prefix, caseInsensitive);
            BytesRef searchBytes = searchAfter == null ? null : VersionEncoder.encodeVersion(searchAfter).bytesRef;

            if (prefixAutomaton.type == AUTOMATON_TYPE.ALL) {
                TermsEnum iterator = terms.iterator();
                TermsEnum result = iterator;
                if (searchAfter != null) {
                    result = new SearchAfterTermsEnum(result, searchBytes);
                }
                return result;
            }
            return terms.intersect(prefixAutomaton, searchBytes);
        }
    }

    private final FieldType fieldType;
    @Nullable
    private final String offsetsFieldName;

    private VersionStringFieldMapper(
        String simpleName,
        FieldType fieldType,
        MappedFieldType mappedFieldType,
        BuilderParams buildParams,
        @Nullable String offsetsFieldName
    ) {
        super(simpleName, mappedFieldType, buildParams);
        this.fieldType = freezeAndDeduplicateFieldType(fieldType);
        this.offsetsFieldName = offsetsFieldName;
    }

    @Override
    public String getOffsetFieldName() {
        return offsetsFieldName;
    }

    @Override
    public Map<String, NamedAnalyzer> indexAnalyzers() {
        return Map.of(mappedFieldType.name(), Lucene.KEYWORD_ANALYZER);
    }

    @Override
    public VersionStringFieldType fieldType() {
        return (VersionStringFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        // version fields have no store/null_value/ignore_malformed/dimension parameters and are always
        // both indexed and doc-valued. script, copy_to, mode gate, and legacy-version gate are handled
        // by the base class. TIME_SERIES is allowed by the mode gate: the emitted doc-values field is
        // always plain SortedSetDocValuesField.TYPE (see mapColumnBatch and parseCreateField), with no
        // doc-values-skipper variant, so the Lucene output does not vary with the index mode.
        return true;
    }

    /**
     * Encodes one UTF-8 version value into the sortable binary form used by both the inverted index
     * and doc values. Wraps {@link IllegalArgumentException} (digit group longer than 127 characters)
     * in {@link UnsupportedOperationException} so that {@code ShardBatchMapper} falls back to the row
     * path, which raises the correct per-document error.
     * <p>
     * TODO: {@link VersionEncoder#encodeVersion(String)} is String/regex based end to end, so this
     * costs one String allocation per value. A future byte-level encoder entry point would remove it.
     */
    private static BytesRef encodeVersionValue(BytesRef utf8) {
        try {
            return encodeVersion(utf8.utf8ToString()).bytesRef;
        } catch (IllegalArgumentException e) {
            throw new UnsupportedOperationException("mapColumnBatch: cannot encode version [" + utf8.utf8ToString() + "]", e);
        }
    }

    /**
     * Columnar bulk-indexing path for {@code version} fields.
     *
     * <p>The source column is stringified via {@link EscfColumnTransforms#utf8Cursor}: strings pass
     * through as-is, JSON arrays are flattened to one tuple per element (with the same doc-id
     * repeated), absent rows and empty arrays emit nothing, and JSON {@code null} emits a tuple whose
     * {@code value()} is {@code null}.
     *
     * <p><b>IMPORTANT — non-canonical numeric literals diverge from the row path.</b>
     * {@code utf8Cursor} converts non-STRING ESCF leaves (longs, doubles, booleans) using their
     * canonical {@code toString} form. This means a source document written as {@code {"f": 1.50}}
     * produces the columnar term {@code "1.5"}, whereas the row path captures the original source
     * text {@code "1.50"} via {@code parser.getText()} — indexing a <em>different</em> term for the
     * same document. Similarly, {@code 1e3} → {@code "1000.0"} on the columnar path. The fix requires
     * a future option that keeps source columns as raw strings instead of re-parsing them. A test for
     * this case is muted with {@code @AwaitsFix} until that option is available.
     */
    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        final int docCount = ctx.docCount();
        // retainValues=false: every value is encoded within one loop iteration, before the cursor advances.
        final ObjectTupleCursor<BytesRef> cursor = EscfColumnTransforms.utf8Cursor(source, false);
        try (EscfColumnBuilder encoded = new EscfColumnBuilder(CollisionPolicy.MERGE, ctx.recycler())) {
            encoded.lockScalar(EscfColumnKind.STRING);

            int doc;
            while ((doc = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                final BytesRef utf8Value = cursor.value();
                if (utf8Value == null) {
                    // JSON null emits nothing, mirroring parseCreateField's VALUE_NULL / textOrNull() == null
                    // early returns. version has no null_value parameter.
                    continue;
                }
                // Repeated setString for the same doc promotes the row to an ARRAY cell (CollisionPolicy.MERGE),
                // which becomes a SPARSE column emitting one tuple per element — matching the row path, which
                // adds one Field + one SortedSetDocValuesField per array element.
                final BytesRef encodedValue = encodeVersionValue(utf8Value);
                ImmenseTerms.checkTerm(fullPath(), encodedValue);
                encoded.setString(doc, encodedValue);
            }

            if (encoded.isEmpty() == false) {
                // One serialization, two field-type wrappers with disjoint Lucene feature masks: the frozen
                // mapper FieldType carries inversion (docValuesType == NONE) and SortedSetDocValuesField.TYPE
                // carries doc values (indexOptions == NONE). Ownership is registered once for the two wrappers.
                final EscfColumnData data = encoded.finish(docCount);
                ctx.addResource(data);
                ctx.addColumn(LuceneBinaryColumn.of(data, fieldType().name(), fieldType));
                ctx.addColumn(LuceneBinaryColumn.of(data, fieldType().name(), SortedSetDocValuesField.TYPE));
                if (offsetsFieldName != null && data.kind() == EscfColumnKind.ARRAY) {
                    // The encoded versions sort by their bytes, like the SORTED_SET doc values the ordinals point into.
                    LuceneBinaryColumn offsets = ColumnarOffsetsBuilder.build(
                        EscfColumn.from(data),
                        offsetsFieldName,
                        ctx.recycler(),
                        ctx::addResource
                    );
                    if (offsets != null) {
                        ctx.addColumn(offsets);
                    }
                }
            }
        }
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        String versionString;
        XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            return;
        } else {
            versionString = parser.textOrNull();
        }

        if (versionString == null) {
            return;
        }

        EncodedVersion encoding = encodeVersion(versionString);
        BytesRef encodedVersion = encoding.bytesRef;
        // An invalid version is indexed as is, so it can be as long as the input.
        ImmenseTerms.checkTerm(fieldType().name(), encodedVersion);
        context.doc().add(new Field(fieldType().name(), encodedVersion, fieldType));
        context.doc().add(new SortedSetDocValuesField(fieldType().name(), encodedVersion));
        if (FieldArrayContext.shouldRecordOffsets(context, offsetsFieldName, true)) {
            context.getOffSetContext().recordOffset(offsetsFieldName, encodedVersion);
        }
    }

    @Override
    public Iterator<Mapper> iterator() {
        List<Mapper> subIterators = new ArrayList<>();
        @SuppressWarnings("unchecked")
        Iterator<Mapper> concat = Iterators.concat(super.iterator(), subIterators.iterator());
        return concat;
    }

    public static final DocValueFormat VERSION_DOCVALUE = new DocValueFormat() {

        @Override
        public String getWriteableName() {
            return "version";
        }

        @Override
        public void writeTo(StreamOutput out) {}

        @Override
        public String format(BytesRef value) {
            return VersionEncoder.decodeVersion(value).utf8ToString();
        }

        @Override
        public BytesRef parseBytesRef(Object value) {
            return VersionEncoder.encodeVersion(value.toString()).bytesRef;
        }

        @Override
        public String toString() {
            return getWriteableName();
        }
    };

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (offsetsFieldName != null) {
            return new SyntheticSourceSupport.Native(
                () -> new CompositeSyntheticFieldLoader(
                    leafName(),
                    fullPath(),
                    new SortedSetWithOffsetsDocValuesSyntheticFieldLoaderLayer(fullPath(), offsetsFieldName, VersionEncoder::decodeVersion)
                )
            );
        }
        return new SyntheticSourceSupport.Native(
            () -> new CompositeSyntheticFieldLoader(leafName(), fullPath(), new SortedSetDocValuesSyntheticFieldLoaderLayer(fullPath()) {
                @Override
                protected BytesRef convert(BytesRef value) {
                    return VersionEncoder.decodeVersion(value);
                }

                @Override
                protected BytesRef preserve(BytesRef value) {
                    // Convert copies the underlying bytes
                    return value;
                }
            })
        );
    }
}
