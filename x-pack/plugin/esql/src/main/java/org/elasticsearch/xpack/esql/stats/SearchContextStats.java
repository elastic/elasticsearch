/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.stats;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.lucene.DocValuesSkippers;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.codec.tsdb.PartitionedDocValues;
import org.elasticsearch.index.mapper.AbstractGeometryFieldMapper;
import org.elasticsearch.index.mapper.AbstractScriptFieldType;
import org.elasticsearch.index.mapper.ConstantFieldType;
import org.elasticsearch.index.mapper.DocCountFieldMapper.DocCountFieldType;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NestedLookup;
import org.elasticsearch.index.mapper.NumberFieldMapper.NumberFieldType;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.DocumentSubsetReader;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute.FieldName;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.DefaultShardContext;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeRegistry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Supplier;

import static org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper.TimestampFieldType;
import static org.elasticsearch.index.mapper.DateFieldMapper.DateFieldType;
import static org.elasticsearch.index.mapper.KeywordFieldMapper.KeywordFieldType;

/**
 * This class provides <code>SearchStats</code> from a list of <code>SearchExecutionContext</code>'s.
 * It contains primarily a cache of <code>FieldStats</code> which is dynamically updated as needed.
 * Each <code>FieldStats</code> contains <code>FieldConfig</code> information which is populated once at creation time.
 * The remaining statistics are lazily computed and cached only on demand.
 * This cache is not thread-safe.
 */
public class SearchContextStats implements SearchStats {

    private final List<SearchExecutionContext> contexts;

    /**
     * Whether a shard applies a filter to its queries that the segments of {@link #contexts} do not reflect, such as an index alias
     * filter. Statistics read from the segments then describe more documents than a query sees.
     */
    private final boolean shardFilters;

    /** Computed on first use: it inspects the segments of every shard. */
    private Boolean mayHoldUnmappedFields;

    private record FieldConfig(boolean exists, boolean hasExactSubfield, boolean indexed, boolean hasDocValues, MappedFieldType fieldType) {
        FieldConfig(boolean exists, boolean hasExactSubfield, boolean indexed, boolean hasDocValues) {
            this(exists, hasExactSubfield, indexed, hasDocValues, null);
        }
    }

    private static class FieldStats {
        private Long count;
        private Object min, max;
        private ExactMinMax exactMinMax;
        private boolean exactMinMaxComputed;
        private Boolean singleValue;
        private FieldConfig config;
    }

    private static final int CACHE_SIZE = 32;

    // simple non-thread-safe cache for avoiding unnecessary IO (which while fast is still I/O)
    private final Map<String, FieldStats> cache = new LinkedHashMap<>(CACHE_SIZE, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, FieldStats> eldest) {
            return size() > CACHE_SIZE;
        }
    };

    /**
     * Statistics over {@code contexts}, which cannot tell whether a shard applies a filter to its queries, such as an index alias
     * filter, so nothing that such a filter would invalidate is reported as exact. Use {@link #fromShards} when that is known.
     */
    public static SearchStats from(List<SearchExecutionContext> contexts) {
        return from(contexts, true);
    }

    /**
     * Statistics over the shards a node searches. A shard filter, such as an index alias filter, is applied to the queries of a shard
     * but not to its segments, so statistics that would otherwise describe documents the filter hides are not reported as exact.
     */
    public static SearchStats fromShards(Iterable<? extends ShardContext> shards) {
        List<SearchExecutionContext> contexts = new ArrayList<>();
        boolean shardFilters = false;
        for (ShardContext shard : shards) {
            DefaultShardContext defaultShard = (DefaultShardContext) shard;
            contexts.add(defaultShard.executionContext());
            shardFilters |= defaultShard.hasAliasFilter();
        }
        return from(contexts, shardFilters);
    }

    static SearchStats from(List<SearchExecutionContext> contexts, boolean shardFilters) {
        if (contexts == null || contexts.isEmpty()) {
            return SearchStats.EMPTY;
        }
        return new SearchContextStats(contexts, shardFilters);
    }

    private SearchContextStats(List<SearchExecutionContext> contexts, boolean shardFilters) {
        this.contexts = contexts;
        this.shardFilters = shardFilters;
        assert contexts != null && contexts.isEmpty() == false;
    }

    private FieldStats makeFieldStats(String field) {
        var stat = new FieldStats();
        stat.config = makeFieldConfig(field);
        return stat;
    }

    private FieldConfig makeFieldConfig(String field) {
        boolean exists = false;
        boolean hasExactSubfield = true;
        boolean indexed = true;
        boolean hasDocValues = true;
        boolean mixedFieldType = false;
        MappedFieldType fieldType = null; // Extract the field type, it will be used by min/max later.
        // even if there are deleted documents, check the existence of a field
        // since if it's missing, deleted documents won't change that
        for (SearchExecutionContext context : contexts) {
            if (isExtractableMappedField(context, field)) {
                MappedFieldType type = context.getFieldType(field);
                if (fieldType == null) {
                    fieldType = type;
                } else if (mixedFieldType == false && fieldType.typeName().equals(type.typeName()) == false) {
                    mixedFieldType = true;
                }
                exists |= true;
                indexed &= type.indexType().hasDenseIndex();
                hasDocValues &= type.hasDocValues();
                hasExactSubfield &= type instanceof TextFieldMapper.TextFieldType t && t.canUseSyntheticSourceDelegateForQuerying();
            } else {
                indexed = false;
                hasDocValues = false;
                hasExactSubfield = false;
            }
            if (exists && indexed == false && hasDocValues == false && hasExactSubfield == false) {
                break;
            }
        }
        if (exists == false) {
            // if it does not exist on any context, no other settings are valid
            return new FieldConfig(false, false, false, false);
        } else {
            return new FieldConfig(exists, hasExactSubfield, indexed, hasDocValues, mixedFieldType ? null : fieldType);
        }
    }

    private boolean fastNoCacheFieldExists(String field) {
        for (SearchExecutionContext context : contexts) {
            if (isExtractableMappedField(context, field)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A field ES|QL can extract from this shard: present in the mapping and not under a nested
     * parent. {@link org.elasticsearch.xpack.esql.session.IndexResolver} applies {@code -nested}
     * on the field-caps request, so treating nested subfields as present here would make
     * {@code exists}/{@code count} or pushed-down predicates disagree with extraction. A runtime field is defined at the
     * root of the mapping, so one named under a nested object is a field of the parent documents and extractable.
     */
    public static boolean isExtractableMappedField(SearchExecutionContext context, String field) {
        return context.isMappedField(field)
            && (isNestedSubfield(context, field) == false || context.isRuntimeField(field, context.getFieldType(field)));
    }

    private static boolean isNestedSubfield(SearchExecutionContext context, String field) {
        return isNestedSubfield(context.nestedLookup(), field);
    }

    private static boolean isNestedSubfield(NestedLookup nestedLookup, String field) {
        return nestedLookup.hasNestedParent(field);
    }

    @Override
    public boolean mayHoldUnmappedFields() {
        if (mayHoldUnmappedFields == null) {
            boolean mayHold = false;
            for (SearchExecutionContext context : contexts) {
                if (context.unmappedFields().mayExist()) {
                    mayHold = true;
                    break;
                }
            }
            mayHoldUnmappedFields = mayHold;
        }
        return mayHoldUnmappedFields;
    }

    @Override
    public boolean mayHoldUnmappedField(FieldName field) {
        for (SearchExecutionContext context : contexts) {
            if (context.unmappedFields().mayExist(field.string())) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean exists(FieldName field) {
        var stat = cache.get(field.string());
        return stat != null ? stat.config.exists : fastNoCacheFieldExists(field.string());
    }

    @Override
    public boolean isIndexed(FieldName field) {
        return cache.computeIfAbsent(field.string(), this::makeFieldStats).config.indexed;
    }

    @Override
    public boolean hasDocValues(FieldName field) {
        return cache.computeIfAbsent(field.string(), this::makeFieldStats).config.hasDocValues;
    }

    @Override
    public boolean hasDocValuesOrBKD(FieldName field) {
        boolean mapped = false;
        for (SearchExecutionContext context : contexts) {
            if (context.isMappedField(field.string())) {
                MappedFieldType type = context.getFieldType(field.string());
                if (type.hasDocValues() == false && type.indexType().hasPoints() == false) {
                    return false;
                }
                mapped = true;
            }
        }
        return mapped;
    }

    @Override
    public boolean nestedQueriesAllowed() {
        for (SearchExecutionContext context : contexts) {
            if (context.allowExpensiveQueries() == false) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean nestedFieldHasDocValues(FieldName field) {
        boolean mapped = false;
        for (SearchExecutionContext context : contexts) {
            if (context.isMappedField(field.string())) {
                if (context.getFieldType(field.string()).hasDocValues() == false) {
                    return false;
                }
                mapped = true;
            }
        }
        return mapped;
    }

    @Override
    public boolean nestedFieldIsSearchable(FieldName field) {
        boolean mapped = false;
        for (SearchExecutionContext context : contexts) {
            if (context.isMappedField(field.string())) {
                MappedFieldType fieldType = context.getFieldType(field.string());
                // A runtime field under a nested path is computed from the parent document, so the child documents cannot run it.
                if (fieldType instanceof AbstractScriptFieldType || fieldType.isSearchable() == false) {
                    return false;
                }
                mapped = true;
            } else if (context.nestedLookup().hasNestedParent(field.string())) {
                return false;
            }
        }
        return mapped;
    }

    @Override
    public boolean nestedFieldIsQueryable(FieldName field, DataType type) {
        if (nestedFieldIsSearchable(field) == false || nestedFieldHasDocValues(field) == false) {
            return false;
        }
        for (SearchExecutionContext context : contexts) {
            MappedFieldType fieldType = context.getFieldType(field.string());
            if (fieldType != null
                && (dataType(fieldType) != type
                    || fieldType instanceof KeywordFieldMapper.KeywordFieldType keyword && keyword.hasNormalizer())) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean nestedFieldIsSearchableAs(FieldName field, DataType type) {
        if (nestedFieldIsSearchable(field) == false) {
            return false;
        }
        for (SearchExecutionContext context : contexts) {
            MappedFieldType fieldType = context.getFieldType(field.string());
            if (fieldType != null && dataType(fieldType) != type) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean readsKey(FieldName field) {
        for (SearchExecutionContext context : contexts) {
            if (context instanceof EsqlSearchExecutionContext esql && esql.readsKey(field.string())) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isQueryable(FieldName field, DataType type, boolean comparesValuesAsRead) {
        boolean held = false;
        for (SearchExecutionContext context : contexts) {
            if (isQueryable(context, field.string(), type, comparesValuesAsRead) == false) {
                return false;
            }
            held |= isExtractableMappedField(context, field.string());
        }
        return held;
    }

    /**
     * Whether the shard of {@code context} can query {@code field} as ES|QL reads it, as {@code type}: from its doc values, or from a
     * runtime field where expensive queries are allowed. A shard that cannot hold the field can query it too, as nothing matches.
     * A shard that reads the field from {@code _source} checks the values it reads instead.
     *
     * @param comparesValuesAsRead whether the query compares the values as read, which a {@code keyword} with a normalizer does not
     */
    public static boolean isQueryable(SearchExecutionContext context, String field, DataType type, boolean comparesValuesAsRead) {
        MappedFieldType fieldType = context.getFieldType(field);
        if (isExtractableMappedField(context, field) == false) {
            // A sub-field of a nested object, say, is a field ES|QL does not read, but a query on it could match
            return fieldType == null;
        }
        if (context instanceof EsqlSearchExecutionContext esql && esql.readsFromSource(field)) {
            return false;
        }
        return fieldType.isAggregatable()
            && (fieldType instanceof AbstractScriptFieldType<?> == false || context.allowExpensiveQueries())
            && dataType(fieldType) == type
            && (comparesValuesAsRead == false
                || (fieldType instanceof KeywordFieldMapper.KeywordFieldType k && k.hasNormalizer()) == false);
    }

    /** The type ES|QL reads a field of {@code fieldType} as. A key of a {@code flattened} field is a {@code keyword}. */
    public static DataType dataType(MappedFieldType fieldType) {
        if (fieldType instanceof FlattenedFieldMapper.KeyedFlattenedFieldType) {
            return DataType.KEYWORD;
        }
        return EsqlDataTypeRegistry.INSTANCE.fromEs(fieldType.familyTypeName(), fieldType.getMetricType()).widenSmallNumeric();
    }

    @Override
    public boolean supportsLoaderConfig(
        FieldName name,
        BlockLoaderFunctionConfig config,
        MappedFieldType.FieldExtractPreference preference
    ) {
        if (config == null) {
            throw new UnsupportedOperationException("config must be provided");
        }
        for (SearchExecutionContext context : contexts) {
            if (supportsLoaderConfig(
                context.nestedLookup(),
                name.string(),
                () -> context.getFieldType(name.string()),
                config,
                preference
            ) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the block loader of {@code fieldType} can compute {@code config}. Shared by the planning of a batch of shards
     * (here) and the planning of the node-level reduction ({@link MapperServiceStats}), which must agree: the reduction only
     * defers a field that every shard of the node can push the function for.
     *
     * @param fieldType resolves the type of {@code field} in one index, or {@code null} if the index does not map it. It is a supplier
     *                  because a field below a nested path cannot push, and that answer must not resolve the type first: resolving a
     *                  field the index does not map throws when the index does not allow unmapped fields. It is called at most once.
     */
    static boolean supportsLoaderConfig(
        NestedLookup nestedLookup,
        String field,
        Supplier<MappedFieldType> fieldType,
        BlockLoaderFunctionConfig config,
        MappedFieldType.FieldExtractPreference preference
    ) {
        if (isNestedSubfield(nestedLookup, field)) {
            return false;
        }
        MappedFieldType type = fieldType.get();
        if (type == null) {
            /*
             * Missing fields are always null no matter what we try to push so they
             * should work, but we need this check here to prevent actually pushing
             * to a LOOKUP JOIN. If the field comes from a LOOKUP JOIN  then it'll
             * show up as missing here. And we can't push to those fields. Yet.
             */
            return false;
        }
        // If any one field doesn't support the loader config we'll disable pushing the expression to the field
        return type.supportsBlockLoaderConfig(config, preference);
    }

    @Override
    public boolean hasExactSubfield(FieldName field) {
        return cache.computeIfAbsent(field.string(), this::makeFieldStats).config.hasExactSubfield;
    }

    @Override
    public long count() {
        long count = 0;
        for (SearchExecutionContext context : contexts) {
            for (LeafReaderContext leafContext : context.searcher().getLeafContexts()) {
                LeafReader reader = leafContext.reader();
                if (reader.hasDeletions()) {
                    return -1L;
                }
                count += reader.numDocs();
            }
        }
        return count;
    }

    @Override
    public long count(FieldName field) {
        var stat = cache.computeIfAbsent(field.string(), this::makeFieldStats);
        if (stat.count != null) {
            return stat.count;
        }
        long count = 0;
        for (SearchExecutionContext context : contexts) {
            // Skip shards where this field is a dynamic flattened sub-key (terms exist in Lucene
            // but field caps does not report it — see #154508) or a nested subfield (IndexResolver
            // applies -nested on the field-caps request; counting nested Lucene docs would disagree
            // with extraction — #154011).
            if (isExtractableMappedField(context, field.string()) == false) {
                continue;
            }
            for (LeafReaderContext leafContext : context.searcher().getLeafContexts()) {
                LeafReader reader = leafContext.reader();
                if (reader.hasDeletions()) {
                    // Can't use the count
                    return stat.count = -1L;
                }
                long c = countEntries(reader, field.string());
                if (c < 0) {
                    // Can't use the count
                    return stat.count = -1L;
                }
                count += c;
            }
        }
        return stat.count = count;
    }

    @Override
    public long count(FieldName field, BytesRef value) {
        Term term = new Term(field.string(), value);
        long count = 0;
        try {
            for (SearchExecutionContext context : contexts) {
                for (LeafReaderContext leafContext : context.searcher().getLeafContexts()) {
                    LeafReader reader = leafContext.reader();
                    if (reader.hasDeletions()) {
                        return -1L;
                    }
                    count += reader.docFreq(term);
                }
            }
        } catch (IOException ex) {
            throw new EsqlIllegalArgumentException("Cannot access data storage", ex);
        }
        return count;
    }

    private static final BytesRef EMPTY_STRING = new BytesRef();

    @Override
    public List<BytesRef> distinctKeywordValues(FieldName field, int limit) {
        if (shardFilters) {
            // The terms include the values of the documents that a filter hides, which must not show in a plan
            return null;
        }
        String name = field.string();
        TreeSet<BytesRef> values = new TreeSet<>();
        boolean emptyStringReadsAsNull = false;
        try {
            for (SearchExecutionContext context : contexts) {
                MappedFieldType fieldType = context.getFieldType(name);
                if (fieldType == null) {
                    // No document of this shard holds a value
                    continue;
                }
                // The terms of the index are the values that are read only for a plain keyword: a normalizer indexes other terms
                // than the values. The values that ignore_above skips are neither indexed nor read from the doc values.
                if (isExtractableMappedField(context, name) == false
                    || fieldType instanceof KeywordFieldType == false
                    || isQueryable(context, name, DataType.KEYWORD, true) == false) {
                    return null;
                }
                KeywordFieldType keyword = (KeywordFieldType) fieldType;
                if (keyword.indexType().hasTerms() == false || keyword.hasDocValues() == false) {
                    return null;
                }
                if (hidesDocuments(context.searcher().getIndexReader())) {
                    return null;
                }
                emptyStringReadsAsNull |= keyword.emptyStringReadsAsNull();
                for (LeafReaderContext leafContext : context.searcher().getLeafContexts()) {
                    Terms terms = leafContext.reader().terms(keyword.name());
                    if (terms == null) {
                        continue;
                    }
                    if (terms.size() > limit) {
                        return null;
                    }
                    TermsEnum termsEnum = terms.iterator();
                    for (BytesRef term = termsEnum.next(); term != null; term = termsEnum.next()) {
                        if (values.contains(term) == false) {
                            if (values.size() == limit) {
                                return null;
                            }
                            values.add(BytesRef.deepCopyOf(term));
                        }
                    }
                }
            }
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
        if (emptyStringReadsAsNull && values.contains(EMPTY_STRING)) {
            // A term query for the empty string of one shard matches the documents with no value of a shard that reads it as null
            return null;
        }
        return new ArrayList<>(values);
    }

    /**
     * Whether document level security hides documents of this reader from the user. The terms of the index still include the
     * values of the hidden documents, which the user must not see, not even as the keys of counts that turn out to be zero.
     */
    private static boolean hidesDocuments(IndexReader reader) {
        while (reader instanceof FilterDirectoryReader filter) {
            if (filter instanceof DocumentSubsetReader.DocumentSubsetDirectoryReader) {
                return true;
            }
            reader = filter.getDelegate();
        }
        return false;
    }

    @Override
    public Object min(FieldName field) {
        final var stat = cache.computeIfAbsent(field.string(), this::makeFieldStats);
        final MappedFieldType fieldType = stat.config.fieldType;
        if (fieldType instanceof DateFieldType == false) {
            return null;
        }
        if (stat.min == null) {
            final Long[] result = new Long[] { null };
            doWithFieldLeafReaders(field.string(), (ctxFieldType, reader) -> {
                final Long minValue = ctxFieldType.indexType().hasDocValuesSkipper()
                    ? docValuesSkipperMinValue(reader, field.string())
                    : pointMinValue(reader, field.string());
                result[0] = nullableMin(result[0], minValue);
                return true;
            });
            stat.min = result[0];
        }
        return stat.min;
    }

    @Override
    public Object max(FieldName field) {
        final var stat = cache.computeIfAbsent(field.string(), this::makeFieldStats);
        final MappedFieldType fieldType = stat.config.fieldType;
        if (fieldType instanceof DateFieldType == false) {
            return null;
        }
        if (stat.max == null) {
            final Long[] result = new Long[] { null };
            doWithFieldLeafReaders(field.string(), (ctxFieldType, reader) -> {
                final Long maxValue = ctxFieldType.indexType().hasDocValuesSkipper()
                    ? docValuesSkipperMaxValue(reader, field.string())
                    : pointMaxValue(reader, field.string());
                result[0] = nullableMax(result[0], maxValue);
                return true;
            });
            stat.max = result[0];
        }
        return stat.max;
    }

    @Override
    public ExactMinMax exactMinMax(FieldName field) {
        if (shardFilters) {
            return null;
        }
        var stat = cache.computeIfAbsent(field.string(), this::makeFieldStats);
        if (stat.exactMinMaxComputed == false) {
            stat.exactMinMax = computeExactMinMax(field);
            stat.exactMinMaxComputed = true;
        }
        return stat.exactMinMax;
    }

    private ExactMinMax computeExactMinMax(FieldName field) {
        final String name = field.string();
        // Before any segment is read: a shard that does not map the field may still hold it in its source, where a scan reads it
        for (SearchExecutionContext context : contexts) {
            if (context.isMappedField(name) == false && context.unmappedFields().mayExist(name)) {
                return null;
            }
        }
        DataType dataType = null;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        try {
            for (SearchExecutionContext context : contexts) {
                if (isExtractableMappedField(context, name) == false) {
                    // reads as null in this shard, as it does in a scan
                    continue;
                }
                MappedFieldType type = context.getFieldType(name);
                DataType shardType = exactMinMaxDataType(type);
                if (shardType == null || type.hasDocValues() == false) {
                    return null;
                }
                var indexType = type.indexType();
                if (indexType.hasSkipIndex() == false && indexType.hasPoints() == false) {
                    return null;
                }
                if (dataType == null) {
                    dataType = shardType;
                } else if (dataType != shardType) {
                    // the shards disagree on how to read the field
                    return null;
                }
                for (LeafReaderContext leafContext : context.searcher().getLeafContexts()) {
                    LeafReader reader = leafContext.reader();
                    if (reader.hasDeletions()) {
                        return null;
                    }
                    // the segments hold the field under its own name, which differs from the one asked for when that is an alias
                    long[] leafBounds = leafBounds(indexType.hasSkipIndex(), reader, type.name());
                    if (leafBounds == null) {
                        return null;
                    }
                    if (leafBounds.length > 0) {
                        min = Math.min(min, leafBounds[0]);
                        max = Math.max(max, leafBounds[1]);
                    }
                }
            }
        } catch (IOException ex) {
            throw new EsqlIllegalArgumentException("Cannot access data storage", ex);
        }
        return min > max ? ExactMinMax.noValues(dataType) : new ExactMinMax(true, min, max, dataType);
    }

    /**
     * The type a field is read as, for the types whose segment metadata is the sortable form of a {@code long}, which is the value
     * itself, and {@code null} for any other. The floating point types encode theirs differently and are not supported.
     */
    private static DataType exactMinMaxDataType(MappedFieldType type) {
        if (type instanceof DateFieldType dateType) {
            return switch (dateType.resolution()) {
                case MILLISECONDS -> DataType.DATETIME;
                case NANOSECONDS -> DataType.DATE_NANOS;
            };
        }
        if (type instanceof NumberFieldType numberType) {
            return switch (numberType.numberType()) {
                case LONG -> DataType.LONG;
                case INTEGER, SHORT, BYTE -> DataType.INTEGER;
                case HALF_FLOAT, FLOAT, DOUBLE -> null;
            };
        }
        return null;
    }

    /**
     * The smallest and largest value of the field in the segment, an empty array if no document of it holds a value, or
     * {@code null} if the metadata of the segment cannot tell.
     */
    private static long[] leafBounds(boolean skipper, LeafReader reader, String name) throws IOException {
        final long[] noValues = new long[0];
        if (skipper) {
            DocValuesSkipper docValuesSkipper = DocValuesSkippers.get(reader, name);
            if (docValuesSkipper == null) {
                return reader.getFieldInfos().fieldInfo(name) == null ? noValues : null;
            }
            return docValuesSkipper.docCount() == 0 ? noValues : new long[] { docValuesSkipper.minValue(), docValuesSkipper.maxValue() };
        }
        PointValues points = reader.getPointValues(name);
        if (points == null) {
            return reader.getFieldInfos().fieldInfo(name) == null ? noValues : null;
        }
        if (points.getNumDimensions() != 1) {
            return null;
        }
        if (points.size() == 0) {
            return noValues;
        }
        byte[] minPacked = points.getMinPackedValue();
        byte[] maxPacked = points.getMaxPackedValue();
        return switch (points.getBytesPerDimension()) {
            case Long.BYTES -> new long[] {
                NumericUtils.sortableBytesToLong(minPacked, 0),
                NumericUtils.sortableBytesToLong(maxPacked, 0) };
            case Integer.BYTES -> new long[] {
                NumericUtils.sortableBytesToInt(minPacked, 0),
                NumericUtils.sortableBytesToInt(maxPacked, 0) };
            default -> throw new IllegalStateException(
                "the points of [" + name + "] are [" + points.getBytesPerDimension() + "] bytes wide, which no supported type uses"
            );
        };
    }

    private static Long nullableMin(final Long a, final Long b) {
        if (a == null) return b;
        if (b == null) return a;
        return Math.min(a, b);
    }

    private static Long nullableMax(final Long a, final Long b) {
        if (a == null) return b;
        if (b == null) return a;
        return Math.max(a, b);
    }

    // TODO: replace these helpers with a unified Lucene min/max API once https://github.com/apache/lucene/issues/15740 is resolved
    private static Long docValuesSkipperMinValue(final LeafReader reader, final String field) throws IOException {
        long value = DocValuesSkipper.globalMinValue(reader, field);
        return (value == Long.MAX_VALUE || value == Long.MIN_VALUE) ? null : value;
    }

    private static Long docValuesSkipperMaxValue(final LeafReader reader, final String field) throws IOException {
        long value = DocValuesSkipper.globalMaxValue(reader, field);
        return (value == Long.MAX_VALUE || value == Long.MIN_VALUE) ? null : value;
    }

    private static Long pointMinValue(final LeafReader reader, final String field) throws IOException {
        final byte[] minPackedValue = PointValues.getMinPackedValue(reader, field);
        return (minPackedValue != null && minPackedValue.length == 8) ? NumericUtils.sortableBytesToLong(minPackedValue, 0) : null;
    }

    private static Long pointMaxValue(final LeafReader reader, final String field) throws IOException {
        final byte[] maxPackedValue = PointValues.getMaxPackedValue(reader, field);
        return (maxPackedValue != null && maxPackedValue.length == 8) ? NumericUtils.sortableBytesToLong(maxPackedValue, 0) : null;
    }

    @Override
    public boolean isSingleValue(FieldName field) {
        String fieldName = field.string();
        var stat = cache.computeIfAbsent(fieldName, this::makeFieldStats);
        if (stat.singleValue == null) {
            // a missing field is trivially single-valued; otherwise every leaf must prove it
            stat.singleValue = stat.config.exists == false
                // Lucene only knows the concrete field, so read its metadata under the resolved name: an alias would find none and
                // a missing skipper or points index is treated as "no values".
                || doWithFieldLeafReaders(fieldName, (fieldType, reader) -> isSingleValueLeaf(fieldType, reader, fieldType.name()));
        }
        return stat.singleValue;
    }

    private boolean isSingleValueLeaf(MappedFieldType fieldType, LeafReader reader, String name) throws IOException {
        // types that are always single value (and are accessible through instanceof)
        if (fieldType instanceof ConstantFieldType || fieldType instanceof DocCountFieldType || fieldType instanceof TimestampFieldType) {
            return true;
        }

        final String typeName = fieldType.typeName();
        if (typeName.equals(IdFieldMapper.NAME) || typeName.equals(SeqNoFieldMapper.NAME)) {
            return true;
        }

        if (fieldType instanceof DateFieldType || fieldType instanceof NumberFieldType) {
            if (fieldType.indexType().hasPoints()) {
                final PointValues values = reader.getPointValues(name);
                return values == null || values.size() == values.getDocCount();
            }
            if (fieldType.indexType().hasSkipIndex()) {
                final DocValuesSkipper skipper = DocValuesSkippers.get(reader, name);
                // Without a skipper, the segment is only known to have no values if it doesn't have the field
                return skipper == null ? reader.getFieldInfos().fieldInfo(name) == null : skipper.maxValueCount() == 1;
            }
            return false;
        }

        if (fieldType instanceof KeywordFieldType keywordFieldType) {
            if (keywordFieldType.usesMultivaluedBinaryDocValues()) {
                // NOTE: The binary multivalued format can store duplicate values per doc (e.g. ["A", "A", "B"]).
                // The terms index deduplicates per doc, so sumDocFreq would undercount and cannot prove SV.
                return false;
            }
            if (keywordFieldType.indexType().hasDocValuesSkipper()) {
                final DocValuesSkipper skipper = reader.getDocValuesSkipper(name);
                return skipper == null || skipper.maxValueCount() == 1;
            }
            if (keywordFieldType.indexType().hasTerms()) {
                final Terms terms = reader.terms(name);
                return terms == null || terms.getSumDocFreq() == terms.getDocCount();
            }
            return false;
        }

        // unsupported type - default to MV
        return false;
    }

    @Override
    public boolean holdsValuesAsTerms(FieldName field) {
        for (SearchExecutionContext context : contexts) {
            if (holdsValuesAsTerms(context.getFieldType(field.string())) == false) {
                return false;
            }
        }
        return contexts.isEmpty() == false;
    }

    /**
     * Whether seeking a value under the name of {@code fieldType} in the terms dictionary finds the documents a term query
     * for it would: an indexed {@code keyword} with no normalizer. A runtime field or a {@code keyword} with
     * {@code index: false} has no terms, and a normalizer changes the value before indexing it.
     * <p>
     * A normalized {@code keyword} without doc values counts too, although only values that are already normalized are
     * found: the lookup can't run term queries on it, because it needs doc values to leave out multivalued keys.
     */
    public static boolean holdsValuesAsTerms(@Nullable MappedFieldType fieldType) {
        return fieldType instanceof KeywordFieldMapper.KeywordFieldType keyword
            && keyword.indexType().hasTerms()
            && (keyword.hasNormalizer() == false || keyword.hasDocValues() == false);
    }

    @Override
    public boolean hasValueQueries(FieldAttribute.FieldName name) {
        for (SearchExecutionContext ctx : contexts) {
            if (isNestedSubfield(ctx, name.string())) {
                return false;
            }
            MappedFieldType type = ctx.getFieldType(name.string());
            if (type instanceof TextFamilyFieldType textFamily) {
                if (textFamily.valueQueries() == null) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return contexts.isEmpty() == false;
    }

    @Override
    public boolean canUseEqualityOnSyntheticSourceDelegate(FieldAttribute.FieldName name, String value) {
        for (SearchExecutionContext ctx : contexts) {
            if (isNestedSubfield(ctx, name.string())) {
                return false;
            }
            MappedFieldType type = ctx.getFieldType(name.string());
            if (type == null) {
                return false;
            }
            if (type instanceof TextFieldMapper.TextFieldType t) {
                if (t.canUseSyntheticSourceDelegateForQueryingEquality(value) == false) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean emptyStringReadsAsNull(FieldAttribute.FieldName name) {
        if (contexts.isEmpty()) {
            return false;
        }
        for (SearchExecutionContext ctx : contexts) {
            final MappedFieldType type = ctx.getFieldType(name.string());
            if ((type instanceof KeywordFieldMapper.KeywordFieldType keyword && keyword.emptyStringReadsAsNull()) == false) {
                return false;
            }
        }
        return true;
    }

    @Override
    public String constantValue(FieldAttribute.FieldName name) {
        String val = null;
        for (SearchExecutionContext ctx : contexts) {
            if (isNestedSubfield(ctx, name.string())) {
                return null;
            }
            MappedFieldType f = ctx.getFieldType(name.string());
            if (f == null) {
                return null;
            }
            if (f instanceof ConstantFieldType cf) {
                var fetcher = cf.valueFetcher(ctx, null);
                String thisVal = null;
                try {
                    // since the value is a constant, the doc _should_ be irrelevant
                    List<Object> vals = fetcher.fetchValues(null, -1, null);
                    Object objVal = vals.size() == 1 ? vals.get(0) : null;
                    // we are considering only string values for now, since this can return "strange" things,
                    // see IndexModeFieldType
                    thisVal = objVal instanceof String ? (String) objVal : null;
                } catch (IOException iox) {}

                if (thisVal == null) {
                    // Value not yet set
                    return null;
                }
                if (val == null) {
                    val = thisVal;
                } else if (thisVal.equals(val) == false) {
                    return null;
                }
            } else {
                return null;
            }
        }
        return val;
    }

    @Override
    public MappedFieldType fieldType(FieldName field) {
        return cache.computeIfAbsent(field.string(), this::makeFieldStats).config.fieldType;
    }

    /**
     * Returns true if any shard supports reconstruction, since each shard's block loader falls back to loading from
     * source when its own doc-values cannot reconstruct the geometry, for example in indices created before the V2
     * doc-values format.
     */
    @Override
    public boolean supportsGeometryDocValueReconstruction(FieldName field) {
        for (SearchExecutionContext context : contexts) {
            if (isExtractableMappedField(context, field.string())
                && context.getFieldType(field.string()) instanceof AbstractGeometryFieldMapper.AbstractGeometryFieldType<?> geoFieldType
                && geoFieldType.supportsGeometryDocValueReconstruction()) {
                return true;
            }
        }
        return false;
    }

    //
    // @see org.elasticsearch.search.query.QueryPhaseCollectorManager#shortcutTotalHitCount(IndexReader, Query)
    //
    private static long countEntries(IndexReader indexReader, String field) {
        long count = 0;
        try {
            for (LeafReaderContext context : indexReader.leaves()) {
                LeafReader reader = context.reader();
                FieldInfos fieldInfos = reader.getFieldInfos();
                FieldInfo fieldInfo = fieldInfos.fieldInfo(field);

                if (fieldInfo != null) {
                    if (fieldInfo.getDocValuesType() == DocValuesType.NONE) {
                        // no shortcut possible: it's a text field, empty values are counted as no value.
                        return -1;
                    }
                    if (fieldInfo.getPointIndexDimensionCount() > 0) {
                        PointValues points = reader.getPointValues(field);
                        if (points != null) {
                            count += points.size();
                        }
                    } else if (fieldInfo.getIndexOptions() != IndexOptions.NONE) {
                        Terms terms = reader.terms(field);
                        if (terms != null) {
                            count += terms.getSumTotalTermFreq();
                        }
                    } else {
                        return -1; // no shortcut possible for fields that are not indexed
                    }
                }
            }
        } catch (IOException ex) {
            throw new EsqlIllegalArgumentException("Cannot access data storage", ex);
        }
        return count;
    }

    @FunctionalInterface
    private interface FieldLeafReaderTester {
        /**
         * Returns true if iteration should continue, false to stop early. The field type is the one
         * mapped by the context the leaf belongs to, so a decision is always made against the field
         * type of the shard that produced the leaf.
         */
        boolean test(MappedFieldType fieldType, LeafReader reader) throws IOException;
    }

    private boolean doWithFieldLeafReaders(String field, FieldLeafReaderTester tester) {
        try {
            for (SearchExecutionContext context : contexts) {
                if (isExtractableMappedField(context, field) == false) {
                    continue;
                }
                MappedFieldType fieldType = context.getFieldType(field);
                for (LeafReaderContext leafContext : context.searcher().getLeafContexts()) {
                    if (tester.test(fieldType, leafContext.reader()) == false) {
                        return false;
                    }
                }
            }
            return true;
        } catch (IOException ex) {
            throw new EsqlIllegalArgumentException("Cannot access data storage", ex);
        }
    }

    @Override
    public Map<ShardId, IndexMetadata> targetShards() {
        Map<ShardId, IndexMetadata> shards = Maps.newHashMapWithExpectedSize(contexts.size());
        for (SearchExecutionContext context : contexts) {
            IndexMetadata indexMetadata = context.getIndexSettings().getIndexMetadata();
            ShardId shardId = new ShardId(context.index(), context.getShardId());
            shards.putIfAbsent(shardId, indexMetadata);
        }
        return shards;
    }

    @Override
    public boolean canPartitionByTsidPrefix() {
        for (SearchExecutionContext context : contexts) {
            if (PartitionedDocValues.canPartitionByTsidPrefix(context.getIndexSettings().getIndexVersionCreated()) == false) {
                return false;
            }
        }
        return true;
    }
}
