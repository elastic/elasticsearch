/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.SourceFieldMapper.Mode;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.support.AbstractXContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.elasticsearch.core.Strings.format;

public abstract class FieldMapper extends Mapper {
    private static final Logger logger = LogManager.getLogger(FieldMapper.class);
    public static final Setting<Boolean> IGNORE_MALFORMED_SETTING = Setting.boolSetting("index.mapping.ignore_malformed", settings -> {
        IndexMode mode = IndexSettings.MODE.get(settings);
        if ((mode == IndexMode.LOGSDB || mode == IndexMode.LOGSDB_COLUMNAR)
            && IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(settings).onOrAfter(IndexVersions.ENABLE_IGNORE_MALFORMED_LOGSDB)) {
            return "true";
        } else {
            return "false";
        }
    }, Property.IndexScope, Property.ServerlessPublic);

    public static final Setting<Boolean> COERCE_SETTING = Setting.boolSetting(
        "index.mapping.coerce",
        false,
        Property.IndexScope,
        Property.ServerlessPublic
    );

    /**
     * Index-level rule for how a {@code keyword} field reads an empty string. When {@code true}, a field given
     * {@code ""} is parsed as though the document had given it {@code null}: {@code null_value} applies where the
     * field configures one, and otherwise the field holds no value there. A search for an empty string then asks
     * for the documents that hold no value.
     *
     * <p>It is final because it governs what is written rather than how what is written is read, so a document
     * indexed under one setting cannot be reinterpreted under the other.
     */
    public static final Setting<Boolean> EMPTY_KEYWORD_STRING_AS_NULL_SETTING = Setting.boolSetting(
        "index.mapping.empty_keyword_string_as_null",
        false,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Index-level default for the {@code doc_values.multi_value} field mapping parameter. When {@code false}, all fields in the index
     * default to single-valued doc values (rejecting documents that supply more than one value), unless a field explicitly sets its own
     * {@code doc_values.multi_value}.
     */
    public static final Setting<Boolean> DOC_VALUES_MULTI_VALUE_SETTING = Setting.boolSetting(
        "index.mapping.doc_values.multi_value",
        true,
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    /**
     * Index-level default for the {@code doc_values.nullability} field mapping parameter. When {@code false}, all fields in the index
     * default to requiring a non-null value in every document (rejecting documents that omit the field or supply null), unless a field
     * explicitly sets its own {@code doc_values.nullability}.
     */
    public static final Setting<Boolean> DOC_VALUES_NULLABILITY_SETTING = Setting.boolSetting(
        "index.mapping.doc_values.nullability",
        true,
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    /**
     * Index-level default for the {@code doc_values.on_failure} field mapping parameter. Controls what happens when a document violates
     * a strict doc_values constraint (ie. {@code multi_value=false} or {@code nullability=false}), unless a field explicitly sets its own
     * {@code doc_values.on_failure}.
     */
    public static final Setting<DocValuesParameter.Values.OnFailure> DOC_VALUES_ON_FAILURE_SETTING = Setting.enumSetting(
        DocValuesParameter.Values.OnFailure.class,
        "index.mapping.doc_values.on_failure",
        DocValuesParameter.Values.OnFailure.FAIL,
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    /**
     * Guards {@code doc_values.updatable=true}, which lets a field's doc-values column be mutated in place via the bulk API instead of
     * reindexing the whole document.
     */
    public static final FeatureFlag DOC_VALUES_UPDATABLE_FEATURE_FLAG = new FeatureFlag("doc_values_updatable");

    /**
     * The per-field characteristics {@link #validateUpdatableDocValues} checks the updatable constraint against. They are passed in rather
     * than read from the field because each field type exposes them on its own builder. Build with {@link #builder()}, which lets a caller
     * set only what applies and leaves the rest {@code false}.
     *
     * @param indexed          the field also builds an inverted index or points
     * @param hasSkipper       the field builds a doc-values skip index
     * @param allowMultiValue  the field type can be updated when it is multi-valued (a binary keyword column, not a sorted-numeric one)
     * @param hasMultiFields   the field has multi-fields
     * @param ignoreMalformed  the field has {@code ignore_malformed} enabled
     * @param hasScript        the field has an index-time script
     */
    public record UpdatableDocValuesChecks(
        boolean indexed,
        boolean hasSkipper,
        boolean allowMultiValue,
        boolean hasMultiFields,
        boolean ignoreMalformed,
        boolean hasScript
    ) {
        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private boolean indexed;
            private boolean hasSkipper;
            private boolean allowMultiValue;
            private boolean hasMultiFields;
            private boolean ignoreMalformed;
            private boolean hasScript;

            public Builder indexed(boolean indexed) {
                this.indexed = indexed;
                return this;
            }

            public Builder hasSkipper(boolean hasSkipper) {
                this.hasSkipper = hasSkipper;
                return this;
            }

            public Builder allowMultiValue(boolean allowMultiValue) {
                this.allowMultiValue = allowMultiValue;
                return this;
            }

            public Builder hasMultiFields(boolean hasMultiFields) {
                this.hasMultiFields = hasMultiFields;
                return this;
            }

            public Builder ignoreMalformed(boolean ignoreMalformed) {
                this.ignoreMalformed = ignoreMalformed;
                return this;
            }

            public Builder hasScript(boolean hasScript) {
                this.hasScript = hasScript;
                return this;
            }

            public UpdatableDocValuesChecks build() {
                return new UpdatableDocValuesChecks(indexed, hasSkipper, allowMultiValue, hasMultiFields, ignoreMalformed, hasScript);
            }
        }
    }

    /**
     * Validates the constraints Lucene places on a field whose doc values are updated in place via {@code IndexWriter#updateDocValues}:
     * the field must be doc-values-only (no postings, points or vectors), must carry no doc-values skip index, and must not participate
     * in the index sort. Lucene enforces these at update time; failing here turns a runtime error into a mapping error. The field's other
     * characteristics that rule out an in-place update are carried in {@code checks}.
     */
    public static void validateUpdatableDocValues(
        String field,
        DocValuesParameter.Values docValues,
        UpdatableDocValuesChecks checks,
        IndexSettings indexSettings
    ) {
        if (docValues.updatable() == false) {
            return;
        }
        if (indexSettings.getIndexVersionCreated().before(IndexVersions.DOC_VALUES_UPDATABLE)) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] is not supported on field [" + field + "] on indices created before this version"
            );
        }
        if (docValues.enabled() == false) {
            throw new IllegalArgumentException("[doc_values.updatable] requires doc values on field [" + field + "]");
        }
        if (checks.indexed()) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] requires [index:false] on field ["
                    + field
                    + "]: only fields stored purely as doc values can be updated in place"
            );
        }
        if (checks.hasSkipper()) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] cannot be combined with a doc values skip index on field ["
                    + field
                    + "]: the skip index stores per-range value bounds computed at index time that an in-place update would leave stale"
            );
        }
        if (checks.allowMultiValue() == false && docValues.multiValue()) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] requires [doc_values.multi_value:false] on field ["
                    + field
                    + "]: this field type can only update a single value at a time"
            );
        }
        if (checks.hasMultiFields()) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] cannot be set on field ["
                    + field
                    + "] because it has multi-fields: an in-place update rewrites only this field's doc values and would leave its "
                    + "sub-fields stale"
            );
        }
        var sortConfig = indexSettings.getIndexSortConfig();
        // fields() covers both a direct sort key and a field read by a computed sort key (an expression over the field); the latter
        // hasSortOnField deliberately misses, yet an in-place update to such a field still leaves the segment out of index-sort order.
        if (sortConfig != null && sortConfig.fields().contains(field)) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] cannot be set on field ["
                    + field
                    + "] because it is used in the index sort: documents are physically ordered by this field at index time "
                    + "and an in-place update cannot reorder them"
            );
        }
        if (checks.ignoreMalformed()) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] cannot be combined with [ignore_malformed] on field ["
                    + field
                    + "]: a malformed value is kept outside the field's column, which an in-place update rewrites only in part"
            );
        }
        if (docValues.onFailure() == DocValuesParameter.Values.OnFailure.IGNORE) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] cannot be combined with [doc_values.on_failure:ignore] on field ["
                    + field
                    + "]: values kept outside the field's column on failure would be left stale by an in-place update"
            );
        }
        if (checks.hasScript()) {
            throw new IllegalArgumentException(
                "[doc_values.updatable] cannot be set on field ["
                    + field
                    + "] because it has a script: the field's value is computed at index time and an in-place update would bypass it"
            );
        }
        if (indexSettings.sequenceNumbersDisabled()) {
            // updatable needs the update API, which requires sequence numbers; reject at mapping time with a clear reason.
            throw new IllegalArgumentException(
                "[doc_values.updatable] on field ["
                    + field
                    + "] requires sequence numbers: a doc-values update is a partial update and needs the update API, which is disabled "
                    + "when [index.disable_sequence_numbers] is [true] (the index is then append/overwrite-only). "
                    + "Set [index.disable_sequence_numbers: false] to allow updates."
            );
        }
    }

    protected static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(FieldMapper.class);

    /**
     * Whether {@code doc_values} is a no-op for an index: it is strict-columnar and was created on or after {@code since}.
     * A {@code null} {@code indexSettings} (parsing without an index) is treated as non-columnar.
     */
    static boolean ignoresDocValuesAttribute(IndexSettings indexSettings, IndexVersion since) {
        return indexSettings != null
            && indexSettings.getMode().isStrictColumnar()
            && indexSettings.getIndexVersionCreated().onOrAfter(since);
    }

    static void warnDocValuesIgnoredInColumnar(String field) {
        // Fixed key so the logger deduplicates: dynamic templates re-parse their mapping for every new field.
        deprecationLogger.warn(
            DeprecationCategory.MAPPINGS,
            "doc_values_ignored_in_columnar",
            "The [doc_values] parameter of field [{}] is ignored in columnar index modes, because doc values are "
                + "always enabled. Remove the parameter.",
            field
        );
    }

    @SuppressWarnings("rawtypes")
    static final Parameter<?>[] EMPTY_PARAMETERS = new Parameter[0];

    /**
     * @param multiFields       sub fields of this mapper
     * @param copyTo            copyTo fields of this mapper
     * @param sourceKeepMode   mode for storing the field source in synthetic source mode
     * @param hasScript         whether a script is defined for the field
     * @param onScriptError     the behaviour for when the defined script fails at runtime
     */
    protected record BuilderParams(
        MultiFields multiFields,
        CopyTo copyTo,
        Optional<SourceKeepMode> sourceKeepMode,
        boolean hasScript,
        OnScriptError onScriptError
    ) {
        public static BuilderParams empty() {
            return empty;
        }

        private static final BuilderParams empty = new BuilderParams(MultiFields.empty(), CopyTo.empty(), Optional.empty(), false, null);
    }

    protected final MappedFieldType mappedFieldType;
    protected final BuilderParams builderParams;

    // cache fields that are accessed frequently (and which would result in megamorphic callsites at runtime)
    private SyntheticSourceMode syntheticSourceMode; // lazily cached
    private final String fullPath; // eagerly cached

    /**
     * @param simpleName        the leaf name of the mapper
     * @param params            initialization params for this field mapper
     */
    protected FieldMapper(String simpleName, MappedFieldType mappedFieldType, BuilderParams params) {
        super(simpleName);
        this.mappedFieldType = mappedFieldType;
        this.builderParams = params;
        this.syntheticSourceMode = null;
        this.fullPath = mappedFieldType.name();

        // could be blank but not empty on indices created < 8.6.0
        assert mappedFieldType.name().isEmpty() == false;
        assert params.copyTo != null;
    }

    @Override
    public String fullPath() {
        return fullPath;
    }

    @Override
    public String typeName() {
        return mappedFieldType.typeName();
    }

    public MappedFieldType fieldType() {
        return mappedFieldType;
    }

    /**
     * List of fields where this field should be copied to
     */
    public CopyTo copyTo() {
        return builderParams.copyTo;
    }

    public MultiFields multiFields() {
        return builderParams.multiFields;
    }

    public Optional<SourceKeepMode> sourceKeepMode() {
        return builderParams.sourceKeepMode;
    }

    /**
     * Will this field ignore malformed values for this field and accept the
     * document ({@code true}) or will it reject documents with malformed
     * values for this field ({@code false}). Some fields don't have a concept
     * of "malformed" and will return {@code false} here.
     */
    public boolean ignoreMalformed() {
        return false;
    }

    /**
     * Whether this mapper can handle an array value during document parsing. If true,
     * when an array is encountered during parsing, the document parser will pass the
     * whole array to the mapper. If false, the array is split into individual values
     * and each value is passed to the mapper for parsing.
     */
    public boolean parsesArrayValue() {
        return false;
    }

    /**
     * Whether this mapper can handle an object value during document parsing.
     * When the subobjects property is set to false, and we encounter an object while
     * parsing we need a way to understand if its fieldMapper is able to parse an object.
     * If that's the case we can provide the entire object to the FieldMapper otherwise its
     * name becomes the part of the dotted field name of each internal value.
     */
    protected boolean supportsParsingObject() {
        return false;
    }

    /**
     * Whether this mapper including its multi-fields can be driven through the columnar bulk batch-mapping path (see
     * {@code ShardBatchMapper}), which invokes each mapper once per batch over whole columns rather
     * than once per document. Defaults to {@code false}; supported mappers override once they
     * implement the columnar mapping entry point.
     *
     * @param indexSettings the settings of the index being mapped, for mappers whose columnar
     *                       support depends on index-level configuration
     * @param relativePaths  for a {@link #resolvesColumnGroup() group mapper}, the distinct relative paths of its leaves in one batch,
     *                       as passed to {@link #mapColumnGroupBatch}, so that it can refuse paths its row parser would reject before
     *                       any of the batch is mapped. Empty when only the mapping is checked, and always for other mappers.
     */
    public final boolean supportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        assert relativePaths.isEmpty() || resolvesColumnGroup() != ColumnGroup.NONE : "[" + fullPath() + "] is not a group mapper";
        // Cross-cutting pre-conditions that apply to every mapper, mirroring how parse() handles script
        // enforcement and copyTo before delegating to parseCreateField().
        if (hasScript() || copyTo().copyToFields().isEmpty() == false) {
            return false;
        }
        // The mode and legacy-version gates are data-field concerns only: metadata mappers (_id, _seq_no,
        // _routing, etc.) must support the columnar path in any index mode that the shard batch mapper runs.
        if (isMetadataFieldMapper() == false) {
            if (indexSettings.getMode().isStrictColumnar() == false && indexSettings.getMode().isTsdb() == false) {
                return false;
            }
            if (indexSettings.getIndexVersionCreated().isLegacyIndexVersion()) {
                return false;
            }
            // Outside strict-columnar modes (which reject the setting), the row path copies every value of a field under
            // synthetic_source_keep: all, scalars included, into _ignored_source, as it does for a field with no synthetic source of its
            // own (SYNTHETIC_FALLBACK). The batch path writes neither, so such a field must stay on the row path. A keyword field whose
            // normalizer keeps the original value reports FALLBACK, and this is the check that refuses it; copy_to and scripts are
            // refused above.
            if (indexSettings.getMode().isStrictColumnar() == false
                && FallbackPostMapper.capturesScalarValues(
                    syntheticSourceMode() == SyntheticSourceMode.FALLBACK,
                    FallbackPostMapper.effectiveKeepMode(sourceKeepMode(), indexSettings)
                )) {
                return false;
            }
        }
        if (doSupportsColumnarParse(indexSettings, relativePaths) == false) {
            return false;
        }
        if (resolvesColumnGroup() != ColumnGroup.NONE) {
            // A group mapper is dispatched through mapColumnGroupBatch, which — unlike mapColumnBatch below —
            // never fans out to multi-fields, so a group mapper carrying [fields] would index the parent column
            // and silently skip every sub-field. Load-bearing for geo_point, which accepts [fields] at
            // mapping-parse time; flattened rejects them there already (FlattenedFieldMapper.Builder#build).
            return builderParams.multiFields.mappers.length == 0;
        }
        for (FieldMapper subMapper : builderParams.multiFields) {
            // The recursive call covers mul.
            if (subMapper.resolvesColumnGroup() != ColumnGroup.NONE || subMapper.supportsColumnarParse(indexSettings, Set.of()) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * The mapper-specific part of {@link #supportsColumnarParse(IndexSettings, Set)}.
     *
     * @param relativePaths for a {@link #resolvesColumnGroup() group mapper}, the distinct relative paths of its leaves in one batch,
     *                      or empty when only the mapping is checked; always empty for other mappers. Refusing a path here falls the
     *                      batch back to the row path once, at resolution time, whereas a path rejected only in
     *                      {@link #mapColumnGroupBatch} falls back per chunk, after other mappers have already mapped it.
     */
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        return false;
    }

    /**
     * Whether {@link #mapColumnBatch} takes a source column of this {@link EscfColumnKind}. A batch with a column the mapper does
     * not take falls back to the row path before any column is mapped. Not asked for a column without values, which is not mapped.
     */
    public boolean supportsColumnKind(byte kind) {
        return true;
    }

    /**
     * How this field's values are written when the ColumNAR codec stores them as a string column, or
     * {@code null} when this field's doc values are not stored as one.
     *
     * <p>Answering both at once keeps the two in step: a field is routed to the codec exactly when it writes
     * the payload the codec reads, and the options it is routed with are the ones it asked for. What suits a
     * field of a handful of repeated terms is not what suits one whose values are long and all different, and
     * the field is what tells them apart.
     */
    @Nullable
    public StringColumnOptions columnarStringOptions() {
        return null;
    }

    /**
     * How an internal doc-values field this mapper writes under its own path, such as {@code <field>.input}, is written as a
     * ColumNAR string column, or {@code null} when it is not one. Such a field has no mapper of its own, so its owner answers.
     */
    @Nullable
    public StringColumnOptions internalColumnarStringOptions(String fieldName) {
        return null;
    }

    /**
     * Returns {@code true} for metadata field mappers ({@link MetadataFieldMapper} subclasses),
     * {@code false} for all user-defined data field mappers. Used by {@link #supportsColumnarParse}
     * to skip the index-mode and legacy-version gates, which are data-field concerns only.
     */
    protected boolean isMetadataFieldMapper() {
        return false;
    }

    /**
     * Returns {@code true} when the field's dimension status does not block the columnar parse path. A dimension
     * field that writes routing ({@code writeDimensionRouting=true}) must fall back to the row path because the
     * routing hash is computed incrementally during row-level parse and is not available in the batch path.
     */
    protected static boolean dimensionAllowsColumnarParse(MappedFieldType fieldType, boolean writeDimensionRouting) {
        return fieldType.isDimension() == false || writeDimensionRouting == false;
    }

    /**
     * Maps all documents in a batch for this field from the supplied ESCF source column, then hands the same column to each
     * multi-field sub-mapper. Called by the columnar bulk batch driver once per field per batch, only for mappers whose
     * {@link #supportsColumnarParse(IndexSettings, Set)} returned {@code true}. Attaches the resulting
     * output columns to {@code ctx} via {@link BatchMappingContext#addColumn}.
     *
     * @param ctx    the batch mapping context; receives output columns via {@code addColumn}
     * @param source the Escf column holding the field's source values for the batch
     */
    public final void mapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        if (shouldEnforceSingleValueBatch() && source.hasMultiValueDoc(nullCountsAsValueBatch())) {
            throw new UnsupportedOperationException(
                "mapColumnBatch: multi_value=false field [" + fullPath() + "] has more than one value per document"
            );
        }
        if (isNullable() == false) {
            final boolean ignore = onFailureBehavior() == DocValuesParameter.Values.OnFailure.IGNORE;
            if (ignore == false && source.hasNullOrAbsentDoc()) {
                throw new UnsupportedOperationException(
                    "mapColumnBatch: nullability=false field [" + fullPath() + "] has a null or absent value"
                );
            }
            // A document holds no value when the field is missing or null, an array with no value in it, or an empty string read as a
            // null. The row path's enforceRequiredFields either records the field in _ignored for it or rejects it, so do the same: record
            // it, or throw so the batch falls back. Only a sparse column has missing documents, only ARRAY and UNION columns hold arrays
            // or nulls, and only those and STRING columns hold strings, so any other column needs no scan.
            if (source.isDense() == false
                || source.kind() == EscfColumnKind.ARRAY
                || source.kind() == EscfColumnKind.UNION
                || (source.kind() == EscfColumnKind.STRING && readsEmptyStringAsNull())) {
                final EscfColumnCursor cursor = source.cursor();
                while (cursor.next()) {
                    if (holdsRequiredValue(cursor) == false) {
                        if (ignore) {
                            ctx.addIgnoredFieldColumnar(cursor.row(), fullPath());
                        } else {
                            throw new UnsupportedOperationException(
                                "mapColumnBatch: nullability=false field ["
                                    + fullPath()
                                    + "] has no value in document ["
                                    + cursor.row()
                                    + "]"
                            );
                        }
                    }
                }
            }
        }
        // No document of this chunk has the field, so there is nothing to map, as on the row path. The column still has the kind that
        // other chunks of the batch gave it, which this mapper possibly does not take.
        if (source.hasPresentDoc() == false) {
            // A multi-field has no other caller, and can be nullability=false when this field is not.
            for (FieldMapper subMapper : builderParams.multiFields) {
                subMapper.mapColumnBatch(ctx, source);
            }
            return;
        }
        // Outside strict-columnar modes (which reject the setting), a non-default synthetic_source_keep makes the row path keep array
        // source as-is, either as positional offsets or in _ignored_source, neither of which the batch path writes.
        // Fields under keep: all are kept off the batch path by supportsColumnarParse, and ShardBatchMapper does the same for
        // objects with keep: all; arrays under keep: arrays are the case that can only be recognised per batch, here.
        if (source.kind() == EscfColumnKind.ARRAY
            && ctx.indexSettings().getMode().isStrictColumnar() == false
            && FallbackPostMapper.mayKeepArraySource(
                syntheticSourceMode() == SyntheticSourceMode.FALLBACK,
                FallbackPostMapper.effectiveKeepMode(sourceKeepMode(), ctx.indexSettings())
            )) {
            throw new UnsupportedOperationException(
                "mapColumnBatch: field [" + fullPath() + "] may keep array source outside a strict-columnar index mode"
            );
        }
        doMapColumnBatch(ctx, source);
        for (FieldMapper subMapper : builderParams.multiFields) {
            subMapper.mapColumnBatch(ctx, source);
        }
    }

    /**
     * Whether the document {@code cursor} is on holds a value that satisfies {@code nullability=false}, by the row path's rule: it
     * parses an array element by element, at any depth, and only a non-null value counts, bar an empty string per
     * {@link #readsEmptyStringAsNull}.
     */
    private boolean holdsRequiredValue(EscfColumnCursor cursor) {
        final byte type = cursor.typeByte();
        if (type == SourceValueType.UNION_ARRAY || type == SourceValueType.FIXED_ARRAY) {
            return holdsRequiredValue(cursor.arrayValue());
        }
        return type != SourceValueType.ABSENT
            && type != SourceValueType.NULL
            && (type != SourceValueType.STRING || readsEmptyStringAsNull() == false || cursor.stringValue().bytes().length() > 0);
    }

    private boolean holdsRequiredValue(ArrayReader array) {
        while (array.next()) {
            final byte type = array.type();
            final boolean value = type == SourceValueType.UNION_ARRAY || type == SourceValueType.FIXED_ARRAY
                ? holdsRequiredValue(array.nestedArray())
                : type != SourceValueType.NULL
                    && (type != SourceValueType.STRING || readsEmptyStringAsNull() == false || array.textValue().bytes().length() > 0);
            if (value) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether this mapper reads an empty string as null, so that it does not satisfy {@code nullability=false}: keyword does under
     * {@code index.mapping.empty_keyword_string_as_null}, number and scaled_float fields do with {@code coerce}, and unsigned_long always
     * does. A mapper that reads it as null without overriding this counts it as a value. Together with the rule
     * that any other non-null value does, this is the single definition of a value that both the row path ({@link #parse}) and the batch
     * path ({@link #mapColumnBatch}) apply.
     */
    protected boolean readsEmptyStringAsNull() {
        return false;
    }

    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        throw new UnsupportedOperationException(
            "mapColumnBatch not implemented for mapper [" + typeName() + "] on field [" + fullPath() + "]"
        );
    }

    /**
     * Whether this mapper consumes the whole group of schema leaves rooted at its own path rather than a single leaf of its own, and if
     * so, which source shapes of that group it takes. Mappers whose source value is an object that the columnar encoder explodes into one
     * dotted leaf per key — {@code flattened} is the first — cannot be resolved leaf by leaf, because no mapper exists at those descendant
     * paths. A mapper returning anything but {@link ColumnGroup#NONE} receives every such leaf in one call to {@link #mapColumnGroupBatch},
     * and those leaves are never handed to a leaf mapper.
     * <p>
     * This is orthogonal to {@link #supportsColumnarParse(IndexSettings, Set)}: a group mapper must also return {@code true} from it to
     * participate in the columnar path.
     */
    public ColumnGroup resolvesColumnGroup() {
        return ColumnGroup.NONE;
    }

    /** Whether a mapper {@link #resolvesColumnGroup() resolves a column group}, and which source shapes that group may have. */
    public enum ColumnGroup {
        /** Not a group mapper: the mapper resolves the single leaf at its own path. */
        NONE,
        /**
         * The row path parses exactly one object at this field's path, so the batch path only takes a group whose leaves all come
         * from one such object. A dotted key spanning the field's path like {@code {"h.values":[1]}}, or the field split across two
         * objects, falls back. Below that object, the mapper decides which {@link SubFieldPath relative paths} it takes.
         */
        SINGLE_OBJECT,
        /** The mapper merges any number of objects at its path, with keys nested at any depth, as {@code flattened} does. */
        ANY_SHAPE
    }

    /**
     * Maps all documents in a batch for a mapper that {@link #resolvesColumnGroup() resolves a column group}. Called once per field per
     * batch in place of {@link #mapColumnBatch}, covering every schema leaf rooted below this field's path. Output columns are attached
     * to {@code ctx} via {@link BatchMappingContext#addColumn}, exactly as for {@link #mapColumnBatch}.
     *
     * @param ctx          the batch mapping context; receives output columns via {@code addColumn}
     * @param columns      the ESCF source columns owned by this mapper, in schema-leaf order
     * @param relativePaths {@code relativePaths[i]} is {@code columns[i]}'s path below this field, as the source spelled it — for
     *                      {@code flattened}, {@link SubFieldPath#joined()} is exactly the flattened key
     */
    public void mapColumnGroupBatch(BatchMappingContext ctx, EscfColumn[] columns, SubFieldPath[] relativePaths) {
        throw new UnsupportedOperationException(
            "mapColumnGroupBatch not implemented for mapper [" + typeName() + "] on field [" + fullPath() + "]"
        );
    }

    /**
     * Parse the field value using the provided {@link DocumentParserContext}.
     *
     * @return {@link ParseResult.Indexed} on success, {@link ParseResult.Ignored} when the field was ignored
     *         (e.g. {@code ignore_malformed} or {@code ignore_above}), or {@link ParseResult.MultiValueViolation} with
     *         {@code multi_value=false, on_failure=ignore}.
     */
    public ParseResult parse(DocumentParserContext context) throws IOException {
        boolean wasAlreadyIgnored = context.isFieldIgnored(fullPath());
        boolean redirectedToFailureColumn = false;
        try {
            if (builderParams.hasScript) {
                throwIndexingWithScriptParam();
            }
            if (shouldEnforceSingleValue(context.parser().currentToken())) {
                redirectedToFailureColumn = context.enforceSingleValue(fullPath(), onFailureBehavior());
            }
            if (redirectedToFailureColumn == false) {
                final XContentParser.Token token = context.parser().currentToken();
                if (isNullable() == false
                    && token.isValue()
                    && (readsEmptyStringAsNull() == false
                        || token != XContentParser.Token.VALUE_STRING
                        || context.parser().textLength() > 0)) {
                    // A non-null value satisfies the [nullability=false] requirement for this Lucene doc.
                    context.markRequiredSatisfied(fullPath());
                }
                parseCreateField(context);
            }
        } catch (Exception e) {
            rethrowAsDocumentParsingException(context, e);
        }
        // Multi-fields run even when redirectedToFailureColumn is true: each sub-field applies its own
        // doc_values configuration, the same way it does for ignore_above and ignore_malformed.
        // TODO: multi fields are really just copy fields, we just need to expose "sub fields" or something that can be part
        // of the mappings
        if (builderParams.multiFields.mappers.length != 0) {
            doParseMultiFields(context);
        }
        BytesRef mvvStash = context.takePendingMultiValueViolation(fullPath());
        if (mvvStash != null) {
            return new ParseResult.MultiValueViolation(mvvStash);
        }
        return resolveIgnoredResult(context, wasAlreadyIgnored);
    }

    /**
     * Returns {@link ParseResult.Ignored} if the field was newly added to the ignored-fields set
     * during parse (i.e. was not already there before), {@link ParseResult.Indexed} otherwise.
     * Subclasses that override {@link #parse} directly should call this instead of duplicating the check.
     */
    protected final ParseResult resolveIgnoredResult(DocumentParserContext context, boolean wasAlreadyIgnored) {
        if (wasAlreadyIgnored == false && context.isFieldIgnored(fullPath())) {
            return ParseResult.IGNORED;
        }
        return ParseResult.INDEXED;
    }

    protected void doParseMultiFields(DocumentParserContext context) throws IOException {
        context.path().add(leafName());
        for (FieldMapper mapper : builderParams.multiFields.mappers) {
            ParseResult result = mapper.parse(context);
            if (result instanceof ParseResult.MultiValueViolation mvv
                && (context.mappingLookup().isSourceSynthetic() || context.mappingLookup().isSourceColumnarStored())) {
                OnFailureStoredValues.storeEncoded(context, mapper.fullPath(), mvv.capturedValue());
            }
        }
        context.path().remove();
    }

    protected static void throwIndexingWithScriptParam() {
        throw new IllegalArgumentException("Cannot index data directly into a field with a [script] parameter");
    }

    private void rethrowAsDocumentParsingException(DocumentParserContext context, Exception e) {
        String valuePreview;
        try {
            XContentParser parser = context.parser();
            Object complexValue = AbstractXContentParser.readValue(parser, HashMap::new);
            if (complexValue == null) {
                valuePreview = "null";
            } else {
                valuePreview = complexValue.toString();
            }
        } catch (Exception innerException) {
            throw new DocumentParsingException(
                context.parser().getTokenLocation(),
                String.format(
                    Locale.ROOT,
                    "failed to parse field [%s] of type [%s] in %s. Could not parse field value preview,",
                    fieldType().name(),
                    fieldType().typeName(),
                    context.documentDescription()
                ),
                e
            );
        }

        throw new DocumentParsingException(
            context.parser().getTokenLocation(),
            String.format(
                Locale.ROOT,
                "failed to parse field [%s] of type [%s] in %s. Preview of field's value: '%s'",
                fieldType().name(),
                fieldType().typeName(),
                context.documentDescription(),
                valuePreview
            ),
            e
        );
    }

    /**
     * Parse the field value and populate the fields on {@link DocumentParserContext#doc()}.
     *
     * Implementations of this method should ensure that on failing to parse parser.currentToken() must be the
     * current failing token
     */
    protected abstract void parseCreateField(DocumentParserContext context) throws IOException;

    /**
     * Whether the current token should consume the single-value slot enforced by {@link #onFailureBehavior()}. Returns {@code true}
     * when single-value semantics are active (ie. {@code multi_value=false}) and the token is a genuine value. Mappers that support a
     * {@code null_value} parameter must override this to exempt {@link XContentParser.Token#VALUE_NULL} when no {@code null_value} is
     * configured — a bare null is silently discarded and must not occupy the slot so that {@code [null, value]} is treated as
     * {@code [value]}. Mappers without {@code null_value} support (eg. text) should exempt {@code VALUE_NULL} unconditionally.
     */
    protected boolean shouldEnforceSingleValue(XContentParser.Token token) {
        return false;
    }

    /**
     * Whether this mapper enforces single-value semantics on the columnar batch path, analogous to
     * {@link #shouldEnforceSingleValue(XContentParser.Token)} for the row path. When {@code true},
     * {@link #mapColumnBatch} scans the source column upfront and throws {@link UnsupportedOperationException}
     * if any document carries more than one value, causing {@code ShardBatchMapper} to fall back the whole
     * batch to the row path.
     */
    protected boolean shouldEnforceSingleValueBatch() {
        return false;
    }

    /** Whether a {@code null} array element counts as a value in the {@code multi_value=false} check; true unless the mapper drops it. */
    protected boolean nullCountsAsValueBatch() {
        return true;
    }

    /**
     * Controls what happens when this field violates a strict doc_values constraint (ie. {@code multi_value=false}), as configured by
     * the {@code doc_values.on_failure} mapping parameter. Defaults to {@link DocValuesParameter.Values.OnFailure#FAIL}. Override on
     * mappers that expose the {@code on_failure} doc values mapping parameter.
     */
    protected DocValuesParameter.Values.OnFailure onFailureBehavior() {
        return DocValuesParameter.Values.OnFailure.FAIL;
    }

    /**
     * Whether this mapper writes extra values to the {@code ._on_failure} sidecar column; when {@code true}, append
     * {@link CompositeSyntheticFieldLoader#onFailureValuesLayer} <em>last</em> so encounter order is preserved.
     * Uses {@link #onFailureBehavior()} not {@link #shouldEnforceSingleValue(XContentParser.Token)} because {@code NumberFieldMapper}
     * diverges the two;
     * FALLBACK excluded because those fields reconstruct from {@code _ignored_source} and have no composite loader.
     */
    protected final boolean onFailureColumnEnabled() {
        return onFailureBehavior() == DocValuesParameter.Values.OnFailure.IGNORE && syntheticSourceMode() != SyntheticSourceMode.FALLBACK;
    }

    /**
     * Whether this field accepts documents that omit it or supply null (ie. {@code nullability=true}). When {@code false}, every Lucene
     * doc must carry a non-null value or parsing fails. A configured {@code null_value} always exempts the field (it is never required),
     * so mappers exposing {@code nullability} override this to {@code return docValuesParameters.nullability() || <hasNullValue>}.
     */
    public boolean isNullable() {
        return true;
    }

    /**
     * @return whether this field mapper uses a script to generate its values
     */
    public final boolean hasScript() {
        return builderParams.hasScript;
    }

    /**
     * Execute the index-time script associated with this field mapper.
     *
     * This method should only be called if {@link #hasScript()} has returned {@code true}
     * @param searchLookup  a SearchLookup to be passed the script
     * @param readerContext a LeafReaderContext exposing values from an incoming document
     * @param doc           the id of the document to execute the script against
     * @param documentParserContext  the ParseContext over the incoming document
     */
    public final void executeScript(
        SearchLookup searchLookup,
        LeafReaderContext readerContext,
        int doc,
        DocumentParserContext documentParserContext
    ) {
        try {
            indexScriptValues(searchLookup, readerContext, doc, documentParserContext);
        } catch (Exception e) {
            if (builderParams.onScriptError == OnScriptError.CONTINUE) {
                documentParserContext.addIgnoredField(fullPath());
            } else {
                throw new DocumentParsingException(XContentLocation.UNKNOWN, "Error executing script on field [" + fullPath() + "]", e);
            }
        }
    }

    /**
     * Run the script associated with the field and index the values that it emits
     *
     * This method should only be called if {@link #hasScript()} has returned {@code true}
     * @param searchLookup  a SearchLookup to be passed the script
     * @param readerContext a LeafReaderContext exposing values from an incoming document
     * @param doc           the id of the document to execute the script against
     * @param documentParserContext  the ParseContext over the incoming document
     */
    protected void indexScriptValues(
        SearchLookup searchLookup,
        LeafReaderContext readerContext,
        int doc,
        DocumentParserContext documentParserContext
    ) {
        throw new UnsupportedOperationException("FieldMapper " + fullPath() + " does not support [script]");
    }

    @Override
    public Iterator<Mapper> iterator() {
        return multiFieldsIterator();
    }

    protected Iterator<Mapper> multiFieldsIterator() {
        return Iterators.forArray(builderParams.multiFields.mappers);
    }

    /**
     * @return a mapper iterator of all fields that use this field's source path as their source path
     */
    public Iterator<Mapper> sourcePathUsedBy() {
        return multiFieldsIterator();
    }

    @Override
    public final void validate(MappingLookup mappers) {
        if (this.copyTo() != null && this.copyTo().copyToFields().isEmpty() == false) {
            if (mappers.isMultiField(this.fullPath())) {
                throw new IllegalArgumentException("[copy_to] may not be used to copy from a multi-field: [" + this.fullPath() + "]");
            }

            final String sourceScope = mappers.nestedLookup().getNestedParent(this.fullPath());
            for (String copyTo : this.copyTo().copyToFields()) {
                if (mappers.isMultiField(copyTo)) {
                    throw new IllegalArgumentException("[copy_to] may not be used to copy to a multi-field: [" + copyTo + "]");
                }
                if (mappers.isObjectField(copyTo)) {
                    throw new IllegalArgumentException("Cannot copy to field [" + copyTo + "] since it is mapped as an object");
                }

                final String targetScope = mappers.nestedLookup().getNestedParent(copyTo);
                checkNestedScopeCompatibility(sourceScope, targetScope);
            }
        }
        for (Mapper multiField : multiFields().mappers) {
            multiField.validate(mappers);
        }
        doValidate(mappers);
    }

    protected void doValidate(MappingLookup mappers) {}

    private static void checkNestedScopeCompatibility(String source, String target) {
        boolean targetIsParentOfSource;
        if (source == null || target == null) {
            targetIsParentOfSource = target == null;
        } else {
            targetIsParentOfSource = source.equals(target) || source.startsWith(target + ".");
        }
        if (targetIsParentOfSource == false) {
            throw new IllegalArgumentException(
                "Illegal combination of [copy_to] and [nested] mappings: [copy_to] may only copy data to the current nested "
                    + "document or any of its parents, however one [copy_to] directive is trying to copy data from nested object ["
                    + source
                    + "] to ["
                    + target
                    + "]"
            );
        }
    }

    protected abstract String contentType();

    @Override
    public int getTotalFieldsCount() {
        int sum = 1;
        for (FieldMapper mapper : builderParams.multiFields.mappers) {
            sum += mapper.getTotalFieldsCount();
        }
        return sum;
    }

    public Map<String, NamedAnalyzer> indexAnalyzers() {
        return Map.of();
    }

    /**
     * Returns a {@link SourceLoader.SyntheticVectorsLoader} instance responsible for loading
     * synthetic vector values from the index.
     *
     * @return a {@link SourceLoader.SyntheticVectorsLoader} used to extract synthetic vectors,
     *         or {@code null} if no loader is provided or applicable in this context
     */
    public SourceLoader.SyntheticVectorsLoader syntheticVectorsLoader() {
        return null;
    }

    /**
     * Whether this field's doc-values column can be updated in place through the bulk API instead of reindexing the whole document (the
     * {@code doc_values.updatable} mapping parameter). Overridden by the field types that support it.
     */
    public boolean isDocValuesUpdatable() {
        return false;
    }

    /**
     * Receives the doc-values representation of a single field update produced by {@link #encodeDocValuesUpdate}. Modelled as a plain
     * numeric-or-binary sink, decoupled from the translog's serializable update type.
     */
    public interface DocValuesUpdateSink {
        void numeric(String field, long value);

        void binary(String field, BytesRef value);
    }

    /**
     * Encode {@code values} (the values taken from an update request's partial document for this field, in document order) into this
     * field's doc-values representation and hand it to {@code sink}. The encoding MUST be identical to what indexing the same values would
     * store, so that an in-place doc-values update is indistinguishable from a full reindex of the field. A single-element list is a
     * single-valued update; more than one element is only passed when {@link #supportsMultiValueDocValuesUpdate()} is true. Only supported
     * when {@link #isDocValuesUpdatable()} is true.
     */
    public void encodeDocValuesUpdate(List<Object> values, DocValuesUpdateSink sink) {
        throw new UnsupportedOperationException("field [" + fullPath() + "] does not support doc values updates");
    }

    /**
     * Whether an in-place update may carry more than one value for this field. Lucene replaces a whole {@code BINARY} value in one call,
     * so a multi-valued binary column (keyword) can be updated with several values; a {@code SORTED_NUMERIC} column can only have a single
     * value set per update, so numeric and date fields do not override this.
     */
    public boolean supportsMultiValueDocValuesUpdate() {
        return false;
    }

    /**
     * A per-leaf reader that decodes this updatable field's current doc-values value back to a {@code _source} value, i.e. the read-time
     * inverse of {@link #encodeDocValuesUpdate}. Used to overlay an in-place doc-values update onto {@code columnar_stored} source. Only
     * supported when {@link #isDocValuesUpdatable()} is true.
     */
    public interface DocValuesUpdateSourceReader {
        /**
         * The current {@code _source} value of the field for {@code doc}, or {@code null} if the document has no value for it.
         */
        Object read(int doc) throws IOException;
    }

    /**
     * Creates a {@link DocValuesUpdateSourceReader} over {@code reader} for this field. Only supported when
     * {@link #isDocValuesUpdatable()} is true.
     */
    public DocValuesUpdateSourceReader docValuesUpdateSourceReader(LeafReader reader) throws IOException {
        throw new UnsupportedOperationException("field [" + fullPath() + "] does not support doc values updates");
    }

    /**
     * <p>
     * Specifies the mode of synthetic source support by the mapper.
     * <br>
     * This is used to determine if a field mapper has support for
     * constructing synthetic source.
     * In case it doesn't (meaning {@link SyntheticSourceMode#FALLBACK}),
     * we will store raw source data for this field as is
     * and then use it for synthetic source.
     * </p>
     * <p>
     * This method is final in order to support common use cases like fallback synthetic source and copy_to.
     * Mappers that need custom support of synthetic source should override {@link #syntheticSourceSupport()}.
     * </p>
     * @return {@link SyntheticSourceMode}
     */
    private SyntheticSourceMode calculateSyntheticSourceMode() {
        if (hasScript()) {
            return SyntheticSourceMode.NATIVE;
        }

        if (builderParams.copyTo.copyToFields().isEmpty() == false) {
            // When copy_to is used, we need to use fallback logic to store source of the field exactly.
            // Otherwise, due to possible differences between synthetic source and stored source,
            // values of fields that are destinations of copy_to would be different after reindexing.
            return SyntheticSourceMode.FALLBACK;
        }

        return syntheticSourceSupport().mode();
    }

    final SyntheticSourceMode syntheticSourceMode() {
        if (syntheticSourceMode == null) {
            this.syntheticSourceMode = calculateSyntheticSourceMode();
        }
        return syntheticSourceMode;
    }

    /**
     * Returns synthetic field loader for the mapper.
     * If mapper does not support synthetic source, it is handled using generic implementation
     * in {@link DocumentParser#parseObjectOrField} and {@link ObjectMapper#syntheticFieldLoader(SourceFilter)}.
     * <br>
     *
     * This method is final in order to support common use cases like fallback synthetic source.
     * Mappers that need custom support of synthetic source should override {@link #syntheticSourceSupport()}.
     *
     * @return implementation of {@link SourceLoader.SyntheticFieldLoader}
     */
    public final SourceLoader.SyntheticFieldLoader syntheticFieldLoader() {
        if (hasScript()) {
            return SourceLoader.SyntheticFieldLoader.NOTHING;
        }

        if (syntheticSourceMode() == SyntheticSourceMode.FALLBACK) {
            // Nothing because it is handled at `DocumentParser/ObjectMapper` level.
            return SourceLoader.SyntheticFieldLoader.NOTHING;
        }

        return syntheticSourceSupport().loader();
    }

    /**
     * <p>
     * Returns implementation of synthetic source support for the mapper.
     * <br>
     * By default (meaning {@link SyntheticSourceSupport.Fallback}),
     * an exact full copy of parsed field value is stored separately
     * and used for synthetic source.
     * </p>
     * <p>
     * Field mappers must override this method if they provide
     * a more efficient field-specific implementation of synthetic source.
     * </p>
     * <p>
     * This also determines columnar support. Columnar index modes ({@code columnar}, {@code logsdb_columnar}) rebuild
     * {@code _source} from doc-value columns only and keep no generic source fallback: a mapper that returns
     * {@link SyntheticSourceSupport.Native} (its {@code _source} is reconstructable from its own doc values) is
     * supported, while one that falls back is rejected at mapping time.
     * </p>
     * @return {@link SyntheticSourceMode}
     */
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return SyntheticSourceSupport.FALLBACK;
    }

    /**
     * Specifies the mode of synthetic source support by the mapper.
     *
     * <pre>
     * {@link SyntheticSourceMode#NATIVE} - mapper natively supports synthetic source, f.e. by constructing it from doc values.
     *
     * {@link SyntheticSourceMode#FALLBACK} - mapper does not have native support and uses generic fallback implementation
     * that stores raw input source data as is.
     * </pre>
     */
    protected enum SyntheticSourceMode {
        NATIVE,
        FALLBACK
    }

    /**
     * Interface that defines how a field supports synthetic source.
     */
    protected sealed interface SyntheticSourceSupport permits SyntheticSourceSupport.Fallback, SyntheticSourceSupport.Native {
        final class Fallback implements SyntheticSourceSupport {
            @Override
            public SyntheticSourceMode mode() {
                return SyntheticSourceMode.FALLBACK;
            }

            @Override
            public SourceLoader.SyntheticFieldLoader loader() {
                return null;
            }
        }

        SyntheticSourceSupport FALLBACK = new Fallback();

        final class Native implements SyntheticSourceSupport {
            Supplier<SourceLoader.SyntheticFieldLoader> loaderSupplier;
            private SourceLoader.SyntheticFieldLoader loader;

            @SuppressWarnings("checkstyle:RedundantModifier")
            public Native(Supplier<SourceLoader.SyntheticFieldLoader> loaderSupplier) {
                this.loaderSupplier = loaderSupplier;
            }

            @Override
            public SyntheticSourceMode mode() {
                return SyntheticSourceMode.NATIVE;
            }

            @Override
            public SourceLoader.SyntheticFieldLoader loader() {
                if (loader == null) {
                    loader = loaderSupplier.get();
                }
                return loader;
            }
        }

        SyntheticSourceMode mode();

        SourceLoader.SyntheticFieldLoader loader();
    }

    public static final class MultiFields implements Iterable<FieldMapper> {

        private static final MultiFields EMPTY = new MultiFields(new FieldMapper[0]);

        public static MultiFields empty() {
            return EMPTY;
        }

        public static class Builder {

            private final Map<String, FieldMapper.Builder> fieldBuilders = new HashMap<>();

            private boolean hasSyntheticSourceCompatibleKeywordField;

            /**
             * The same question as {@link #hasSyntheticSourceCompatibleKeywordField}, answered the way mappers did before a
             * normalizer that skips storing the original value counted. Persisted mappings were written with that answer, so
             * it decides how a default {@code store} is serialized.
             */
            private boolean hasLegacySyntheticSourceCompatibleKeywordField;

            public Builder add(FieldMapper.Builder builder) {
                fieldBuilders.put(builder.leafName(), builder);
                updateSyntheticSourceCompatibleKeywordField(builder);
                return this;
            }

            void mergeFrom(Builder incoming, MapperMergeContext mergeContext) {
                for (var entry : incoming.fieldBuilders.entrySet()) {
                    FieldMapper.Builder incomingBuilder = entry.getValue();
                    FieldMapper.Builder existingBuilder = fieldBuilders.get(entry.getKey());
                    if (existingBuilder == null) {
                        if (mergeContext.decrementFieldBudgetIfPossible(incomingBuilder.getTotalFieldsCount())) {
                            fieldBuilders.put(entry.getKey(), incomingBuilder);
                            updateSyntheticSourceCompatibleKeywordField(incomingBuilder);
                        }
                    } else {
                        MapperMergeContext childContext = mergeContext.withUnlimitedParseFieldLimitsBudget();
                        Mapper.Builder merged = existingBuilder.mergeWith(incomingBuilder, childContext);
                        fieldBuilders.put(entry.getKey(), (FieldMapper.Builder) merged);
                    }
                }
            }

            private void updateSyntheticSourceCompatibleKeywordField(FieldMapper.Builder builder) {
                if (builder instanceof KeywordFieldMapper.Builder kwd) {
                    if ((kwd.hasNormalizer() == false || kwd.isNormalizerSkipStoreOriginalValue())
                        && (kwd.docValuesParameters().enabled || kwd.isStored())) {
                        hasSyntheticSourceCompatibleKeywordField = true;
                    }
                    if (kwd.hasNormalizer() == false && (kwd.docValuesParameters().enabled || kwd.isStored())) {
                        hasLegacySyntheticSourceCompatibleKeywordField = true;
                    }
                }
            }

            public boolean hasMultiFields() {
                return fieldBuilders.isEmpty() == false;
            }

            int size() {
                return fieldBuilders.size();
            }

            public boolean hasSyntheticSourceCompatibleKeywordField() {
                return hasSyntheticSourceCompatibleKeywordField;
            }

            public boolean hasLegacySyntheticSourceCompatibleKeywordField() {
                return hasLegacySyntheticSourceCompatibleKeywordField;
            }

            void normalize(MapperBuilderContext context) {
                for (FieldMapper.Builder fieldBuilder : fieldBuilders.values()) {
                    fieldBuilder.normalize(context);
                }
            }

            void collectFieldBuilders(String parentPath, BiConsumer<String, Mapper.Builder> consumer) {
                for (FieldMapper.Builder fieldBuilder : fieldBuilders.values()) {
                    fieldBuilder.collectFieldBuilders(parentPath, consumer);
                }
            }

            /**
             * Writes the {@code fields} block, sorted by name exactly as {@link MultiFields} sorts its built mappers.
             */
            void toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
                if (fieldBuilders.isEmpty() == false) {
                    builder.startObject("fields");
                    for (FieldMapper.Builder fieldBuilder : new TreeMap<>(fieldBuilders).values()) {
                        fieldBuilder.toXContent(builder, params);
                    }
                    builder.endObject();
                }
            }

            public MultiFields build(Mapper.Builder mainFieldBuilder, MapperBuilderContext context) {
                if (fieldBuilders.isEmpty()) {
                    return empty();
                } else {
                    FieldMapper[] mappers = new FieldMapper[fieldBuilders.size()];
                    context = context.createChildContext(mainFieldBuilder.leafName(), null);
                    int i = 0;
                    for (FieldMapper.Builder builder : fieldBuilders.values()) {
                        mappers[i++] = builder.build(context);
                    }
                    return new MultiFields(mappers);
                }
            }
        }

        private final FieldMapper[] mappers;

        private MultiFields(FieldMapper[] mappers) {
            this.mappers = mappers;
            // sort for consistent iteration order + serialization
            Arrays.sort(this.mappers, Comparator.comparing(FieldMapper::fullPath));
        }

        public void parse(FieldMapper mainField, DocumentParserContext context, Supplier<DocumentParserContext> multiFieldContextSupplier)
            throws IOException {
            // TODO: multi fields are really just copy fields, we just need to expose "sub fields" or something that can be part
            // of the mappings
            if (mappers.length == 0) {
                return;
            }
            context.path().add(mainField.leafName());
            for (FieldMapper mapper : mappers) {
                ParseResult result = mapper.parse(multiFieldContextSupplier.get());
                if (result instanceof ParseResult.MultiValueViolation mvv
                    && (context.mappingLookup().isSourceSynthetic() || context.mappingLookup().isSourceColumnarStored())) {
                    OnFailureStoredValues.storeEncoded(context, mapper.fullPath(), mvv.capturedValue());
                }
            }
            context.path().remove();
        }

        @Override
        public Iterator<FieldMapper> iterator() {
            return Iterators.forArray(mappers);
        }

    }

    /**
     * Represents a list of fields with optional boost factor where the current field should be copied to
     */
    public static class CopyTo {

        private static final CopyTo EMPTY = new CopyTo(List.of());

        public static CopyTo empty() {
            return EMPTY;
        }

        private final List<String> copyToFields;

        private CopyTo(List<String> copyToFields) {
            this.copyToFields = List.copyOf(copyToFields);
        }

        public CopyTo withAddedFields(List<String> fields) {
            if (fields.isEmpty()) {
                return this;
            }
            return new CopyTo(CollectionUtils.concatLists(copyToFields, fields));
        }

        public XContentBuilder toXContent(XContentBuilder builder) throws IOException {
            if (copyToFields.isEmpty() == false) {
                builder.startArray("copy_to");
                for (String field : copyToFields) {
                    builder.value(field);
                }
                builder.endArray();
            }
            return builder;
        }

        public List<String> copyToFields() {
            return copyToFields;
        }
    }

    /**
     * Serializes a parameter
     */
    public interface Serializer<T> {
        void serialize(XContentBuilder builder, String name, T value) throws IOException;
    }

    protected interface MergeValidator<T> {
        boolean canMerge(T previous, T current, Conflicts conflicts);
    }

    /**
     * Check on whether or not a parameter should be serialized
     */
    public interface SerializerCheck<T> {
        /**
         * Check on whether or not a parameter should be serialized
         * @param includeDefaults   if defaults have been requested
         * @param isConfigured      if the parameter has a different value to the default
         * @param value             the parameter value
         * @return {@code true} if the value should be serialized
         */
        boolean check(boolean includeDefaults, boolean isConfigured, T value);
    }

    /**
     * A configurable parameter for a field mapper
     * @param <T> the type of the value the parameter holds
     */
    public static class Parameter<T> implements Supplier<T> {

        public final String name;
        private List<String> deprecatedNames = List.of();
        private final Supplier<T> defaultValue;
        private final TriFunction<String, MappingParserContext, Object, T> parser;
        private boolean acceptsNull = false;
        private Consumer<T> validator;
        private final Serializer<T> serializer;
        private SerializerCheck<T> serializerCheck = (includeDefaults, isConfigured, value) -> includeDefaults || isConfigured;
        private final Function<T, String> conflictSerializer;
        private boolean deprecated;
        private List<NodeFeature> requiredFeatures = List.of();
        private MergeValidator<T> mergeValidator;
        private T value;
        private boolean isSet;
        private List<Parameter<?>> requires = List.of();
        private List<Parameter<?>> precludes = List.of();

        /**
         * Creates a new Parameter
         * @param name          the parameter name, used in parsing and serialization
         * @param updateable    whether the parameter can be updated with a new value during a mapping update
         * @param defaultValue  the default value for the parameter, used if unspecified in mappings
         * @param parser        a function that converts an object to a parameter value
         * @param serializer    a function that serializes a parameter value, prefer type specific x-content generation methods here for
         *                      good performance as this is used on the hot-path during cluster state updates.
         *                      This should explicitly not be linked with {@link XContentBuilder#field(String, Object)} by callers through
         *                      the use of default values or other indirection to this constructor.
         * @param conflictSerializer a function that serializes a parameter value on conflict
         */
        public Parameter(
            String name,
            boolean updateable,
            Supplier<T> defaultValue,
            TriFunction<String, MappingParserContext, Object, T> parser,
            Serializer<T> serializer,
            Function<T, String> conflictSerializer
        ) {
            this.name = name;
            this.defaultValue = Objects.requireNonNull(defaultValue);
            this.value = null;
            this.parser = parser;
            this.mergeValidator = updateable
                ? (previous, toMerge, conflicts) -> true
                : (previous, toMerge, conflicts) -> Objects.equals(previous, toMerge);
            this.serializer = serializer;
            this.conflictSerializer = conflictSerializer;
        }

        /**
         * Returns the current value of the parameter
         */
        public T getValue() {
            return isSet ? value : getDefaultValue();
        }

        @Override
        public T get() {
            return getValue();
        }

        /**
         * Returns the default value of the parameter
         */
        public T getDefaultValue() {
            return defaultValue.get();
        }

        /**
         * Sets the current value of the parameter
         */
        public void setValue(T value) {
            this.isSet = true;
            this.value = value;
        }

        public boolean isConfigured() {
            return isSet && Objects.equals(value, getDefaultValue()) == false;
        }

        public boolean isSet() {
            return isSet;
        }

        /**
         * Allows the parameter to accept a {@code null} value
         */
        public Parameter<T> acceptsNull() {
            this.acceptsNull = true;
            return this;
        }

        public boolean canAcceptNull() {
            return acceptsNull;
        }

        /**
         * Adds a deprecated parameter name.
         *
         * If this parameter name is encountered during parsing, a deprecation warning will
         * be emitted.  The parameter will be serialized with its main name.
         */
        public Parameter<T> addDeprecatedName(String deprecatedName) {
            this.deprecatedNames = CollectionUtils.appendToCopyNoNullElements(this.deprecatedNames, deprecatedName);
            return this;
        }

        /**
         * Deprecates the entire parameter.
         *
         * If this parameter is encountered during parsing, a deprecation warning will
         * be emitted.
         */
        public Parameter<T> deprecated() {
            this.deprecated = true;
            return this;
        }

        /**
         * Only allows a value to be set for this parameter once all nodes in the cluster support all of {@code features}.
         */
        public Parameter<T> requiresFeatures(NodeFeature... features) {
            this.requiredFeatures = CollectionUtils.appendToCopyNoNullElements(this.requiredFeatures, features);
            return this;
        }

        List<NodeFeature> requiredFeatures() {
            return requiredFeatures;
        }

        /**
         * Adds validation to a parameter, called after parsing and merging. Multiple
         * validators can be added and all of them will be executed.
         */
        public Parameter<T> addValidator(Consumer<T> validator) {
            this.validator = this.validator == null ? validator : this.validator.andThen(validator);
            return this;
        }

        /**
         * Configure a custom serialization check for this parameter
         */
        public Parameter<T> setSerializerCheck(SerializerCheck<T> check) {
            this.serializerCheck = check;
            return this;
        }

        /**
         * Always serialize this parameter, no matter its value
         */
        public Parameter<T> alwaysSerialize() {
            this.serializerCheck = (id, ic, v) -> true;
            return this;
        }

        /**
         * Never serialize this parameter, no matter its value
         */
        public Parameter<T> neverSerialize() {
            this.serializerCheck = (id, ic, v) -> false;
            return this;
        }

        /**
         * Sets a custom merge validator.  By default, merges are accepted if the
         * parameter is updateable, or if the previous and new values are equal
         */
        public Parameter<T> setMergeValidator(MergeValidator<T> mergeValidator) {
            this.mergeValidator = mergeValidator;
            return this;
        }

        public Parameter<T> requiresParameter(Parameter<?> ps) {
            this.requires = CollectionUtils.appendToCopyNoNullElements(this.requires, ps);
            return this;
        }

        public Parameter<T> precludesParameters(Parameter<?>... ps) {
            this.precludes = CollectionUtils.appendToCopyNoNullElements(this.precludes, ps);
            return this;
        }

        void validate() {
            // Iterate over the list of validators and execute them one by one.
            if (validator != null) {
                validator.accept(getValue());
            }
            if (this.isConfigured()) {
                for (Parameter<?> p : requires) {
                    if (p.isConfigured() == false) {
                        throw new IllegalArgumentException("Field [" + name + "] requires field [" + p.name + "] to be configured");
                    }
                }
                for (Parameter<?> p : precludes) {
                    if (p.isConfigured()) {
                        throw new IllegalArgumentException("Field [" + p.name + "] cannot be set in conjunction with field [" + name + "]");
                    }
                }
            }
        }

        /**
         * Parse the field value from an Object
         * @param field     the field name
         * @param context   the parser context
         * @param in        the object
         */
        public void parse(String field, MappingParserContext context, Object in) {
            setValue(parser.apply(field, context, in));
        }

        @SuppressWarnings("unchecked")
        void mergeFrom(Parameter<?> other, Conflicts conflicts) {
            mergeValue((T) other.getValue(), conflicts);
        }

        void freezeValue() {
            setValue(getValue());
        }

        void setMergedValue(T value) {
            setValue(value);
        }

        private void mergeValue(T value, Conflicts conflicts) {
            T current = getValue();
            if (mergeValidator.canMerge(current, value, conflicts)) {
                setMergedValue(value);
            } else {
                conflicts.addConflict(name, conflictSerializer.apply(current), conflictSerializer.apply(value));
            }
        }

        protected void toXContent(XContentBuilder builder, boolean includeDefaults) throws IOException {
            T value = getValue();
            if (serializerCheck.check(includeDefaults, isConfigured(), value)) {
                serializer.serialize(builder, name, value);
            }
        }

        /**
         * Defines a parameter that takes the values {@code true} or {@code false}
         * @param name          the parameter name
         * @param updateable    whether the parameter can be changed by a mapping update
         * @param defaultValue  the default value, to be used if the parameter is undefined in a mapping
         */
        public static Parameter<Boolean> boolParam(String name, boolean updateable, boolean defaultValue) {
            return new Parameter<>(
                name,
                updateable,
                defaultValue ? () -> true : () -> false,
                (n, c, o) -> XContentMapValues.nodeBooleanValue(o),
                XContentBuilder::field,
                Objects::toString
            );
        }

        public static Parameter<Boolean> boolParam(String name, boolean updateable, Supplier<Boolean> defaultValue) {
            return new Parameter<>(
                name,
                updateable,
                defaultValue,
                (n, c, o) -> XContentMapValues.nodeBooleanValue(o),
                XContentBuilder::field,
                Objects::toString
            );
        }

        /**
         * Defines a parameter that takes the values {@code true} or {@code false}, and will always serialize
         * its value if configured.
         * @param name          the parameter name
         * @param updateable    whether the parameter can be changed by a mapping update
         * @param defaultValue  the default value, to be used if the parameter is undefined in a mapping
         */
        public static Parameter<Explicit<Boolean>> explicitBoolParam(String name, boolean updateable, boolean defaultValue) {
            return new Parameter<>(
                name,
                updateable,
                defaultValue ? () -> Explicit.IMPLICIT_TRUE : () -> Explicit.IMPLICIT_FALSE,
                (n, c, o) -> Explicit.explicitBoolean(XContentMapValues.nodeBooleanValue(o)),
                (b, n, v) -> b.field(n, v.value()),
                v -> Boolean.toString(v.value())
            );
        }

        /**
         * Defines a parameter that takes an integer value
         * @param name          the parameter name
         * @param updateable    whether the parameter can be changed by a mapping update
         * @param defaultValue  the default value, to be used if the parameter is undefined in a mapping
         */
        public static Parameter<Integer> intParam(String name, boolean updateable, int defaultValue) {
            return new Parameter<>(
                name,
                updateable,
                () -> defaultValue,
                (n, c, o) -> XContentMapValues.nodeIntegerValue(o),
                XContentBuilder::field,
                Objects::toString
            );
        }

        /**
         * Defines a parameter that takes a string value
         * @param name          the parameter name
         * @param updateable    whether the parameter can be changed by a mapping update
         * @param defaultValue  the default value, to be used if the parameter is undefined in a mapping
         */
        public static Parameter<String> stringParam(String name, boolean updateable, String defaultValue) {
            return stringParam(name, updateable, defaultValue, XContentBuilder::field);
        }

        public static Parameter<String> stringParam(String name, boolean updateable, String defaultValue, Serializer<String> serializer) {
            return new Parameter<>(
                name,
                updateable,
                defaultValue == null ? () -> null : () -> defaultValue,
                (n, c, o) -> XContentMapValues.nodeStringValue(o),
                serializer,
                Function.identity()
            );
        }

        @SuppressWarnings("unchecked")
        public static Parameter<List<String>> stringArrayParam(String name, boolean updateable) {
            return new Parameter<>(name, updateable, List::of, (n, c, o) -> {
                List<Object> values = (List<Object>) o;
                List<String> strValues = new ArrayList<>();
                for (Object item : values) {
                    strValues.add(item.toString());
                }
                return strValues;
            }, XContentBuilder::stringListField, Objects::toString);
        }

        /**
         * Defines a parameter that takes any of the values of an enumeration.
         *
         * @param name          the parameter name
         * @param updateable    whether the parameter can be changed by a mapping update
         * @param defaultValue  the default value, to be used if the parameter is undefined in a mapping
         * @param enumClass     the enumeration class the parameter takes values from
         */
        public static <T extends Enum<T>> Parameter<T> enumParam(String name, boolean updateable, T defaultValue, Class<T> enumClass) {
            return enumParam(name, updateable, (Supplier<T>) () -> defaultValue, enumClass);
        }

        /**
         * Defines a parameter that takes any of the values of an enumeration.
         *
         * @param name          the parameter name
         * @param updateable    whether the parameter can be changed by a mapping update
         * @param defaultValue  a supplier for the default value, to be used if the parameter is undefined in a mapping
         * @param enumClass     the enumeration class the parameter takes values from
         */
        public static <T extends Enum<T>> Parameter<T> enumParam(
            String name,
            boolean updateable,
            Supplier<T> defaultValue,
            Class<T> enumClass
        ) {
            Set<T> acceptedValues = EnumSet.allOf(enumClass);
            return restrictedEnumParam(name, updateable, defaultValue, enumClass, acceptedValues);
        }

        /**
         * Defines a parameter that takes one of a restricted set of values from an enumeration.
         *
         * @param name            the parameter name
         * @param updateable      whether the parameter can be changed by a mapping update
         * @param defaultValue    the default value, to be used if the parameter is undefined in a mapping
         * @param enumClass       the enumeration class the parameter takes values from
         * @param acceptedValues  the set of values that the parameter can take
         */
        public static <T extends Enum<T>> Parameter<T> restrictedEnumParam(
            String name,
            boolean updateable,
            T defaultValue,
            Class<T> enumClass,
            Set<T> acceptedValues
        ) {
            return restrictedEnumParam(name, updateable, (Supplier<T>) () -> defaultValue, enumClass, acceptedValues);
        }

        /**
         * Defines a parameter that takes one of a restricted set of values from an enumeration.
         *
         * @param name            the parameter name
         * @param updateable      whether the parameter can be changed by a mapping update
         * @param defaultValue    a supplier for the default value, to be used if the parameter is undefined in a mapping
         * @param enumClass       the enumeration class the parameter takes values from
         * @param acceptedValues  the set of values that the parameter can take
         */
        public static <T extends Enum<T>> Parameter<T> restrictedEnumParam(
            String name,
            boolean updateable,
            Supplier<T> defaultValue,
            Class<T> enumClass,
            Set<T> acceptedValues
        ) {
            assert acceptedValues.size() > 0;
            assert defaultValue != null;
            return new Parameter<>(name, updateable, defaultValue, (n, c, o) -> {
                if (o == null) {
                    return defaultValue.get();
                }
                EnumSet<T> enumSet = EnumSet.allOf(enumClass);
                for (T t : enumSet) {
                    // the string representation may differ from the actual name of the enum type (e.g. lowercase vs uppercase)
                    if (t.toString().equals(o.toString())) {
                        if (acceptedValues.contains(t) == false) {
                            throw new MapperParsingException(
                                "Unknown value [" + o + "] for field [" + name + "] - accepted values are " + acceptedValues
                            );
                        }
                        return t;
                    }
                }
                throw new MapperParsingException(
                    "Unknown value [" + o + "] for field [" + name + "] - accepted values are " + acceptedValues
                );
            }, XContentBuilder::field, Objects::toString).addValidator(v -> {
                if (v != null && acceptedValues.contains(v) == false) {
                    throw new MapperParsingException(
                        "Unknown value [" + v + "] for field [" + name + "] - accepted values are " + acceptedValues
                    );
                }
            });
        }

        /**
         * Defines a parameter that takes an analyzer name
         * @param name              the parameter name
         * @param updateable        whether the parameter can be changed by a mapping update
         * @param defaultAnalyzer   the default value, to be used if the parameter is undefined in a mapping
         * @param indexCreatedVersion the version on which this index was created
         */
        public static Parameter<NamedAnalyzer> analyzerParam(
            String name,
            boolean updateable,
            Supplier<NamedAnalyzer> defaultAnalyzer,
            IndexVersion indexCreatedVersion
        ) {
            return new Parameter<>(name, updateable, defaultAnalyzer, (n, c, o) -> {
                String analyzerName = o.toString();
                NamedAnalyzer a = c.getIndexAnalyzers().get(analyzerName);
                if (a == null) {
                    if (indexCreatedVersion.isLegacyIndexVersion()) {
                        logger.warn(() -> format("Could not find analyzer [%s] of legacy index, falling back to default", analyzerName));
                        a = defaultAnalyzer.get();
                    } else {
                        throw new IllegalArgumentException("analyzer [" + analyzerName + "] has not been configured in mappings");
                    }
                }
                return a;
            }, (b, n, v) -> b.field(n, v.name()), NamedAnalyzer::name);
        }

        /**
         * Defines a parameter that takes an analyzer name
         * @param name              the parameter name
         * @param updateable        whether the parameter can be changed by a mapping update
         * @param defaultAnalyzer   the default value, to be used if the parameter is undefined in a mapping
         */
        public static Parameter<NamedAnalyzer> analyzerParam(String name, boolean updateable, Supplier<NamedAnalyzer> defaultAnalyzer) {
            return analyzerParam(name, updateable, defaultAnalyzer, IndexVersion.current());
        }

        /**
         * Declares a metadata parameter
         */
        public static Parameter<Map<String, String>> metaParam() {
            return new Parameter<>(
                "meta",
                true,
                Map::of,
                (n, c, o) -> TypeParsers.parseMeta(n, o),
                XContentBuilder::stringStringMap,
                Objects::toString
            );
        }

        public static Parameter<Boolean> indexParam(boolean defaultValue) {
            return Parameter.boolParam("index", false, defaultValue);
        }

        public static Parameter<Boolean> indexParam(Supplier<Boolean> defaultValue) {
            return Parameter.boolParam("index", false, defaultValue);
        }

        public static Parameter<Boolean> indexParam(IndexSettings indexSettings, Supplier<Boolean> isDimension) {
            return Parameter.boolParam("index", false, () -> defaultIndexed(indexSettings, isDimension.get()));
        }

        public static boolean defaultIndexed(IndexSettings indexSettings, boolean isDimension) {
            if (indexSettings.isIndexDisabledByDefault()) {
                return false;
            }
            return useTimeSeriesDocValuesSkippers(indexSettings, isDimension) == false;
        }

        public static boolean useTimeSeriesDocValuesSkippers(IndexSettings indexSettings, boolean isDimension) {
            if (indexSettings.useDocValuesSkipper() == false) {
                return false;
            }
            if (indexSettings.getMode().isTsdb()) {
                if (isDimension) {
                    return indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.TIME_SERIES_DIMENSIONS_USE_SKIPPERS);
                }
                return indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.TIME_SERIES_ALL_FIELDS_USE_SKIPPERS);
            }
            return false;
        }

        public static Parameter<Boolean> storeParam(boolean defaultValue) {
            return new Parameter<>("store", false, defaultValue ? () -> true : () -> false, (n, c, o) -> {
                boolean store = XContentMapValues.nodeBooleanValue(o);
                if (store && c.getIndexSettings().getMode().isStrictColumnar()) {
                    throw new IllegalArgumentException(
                        "[store] cannot be enabled on field [" + n + "] in [" + c.getIndexSettings().getMode() + "] index mode"
                    );
                }
                return store;
            }, XContentBuilder::field, Objects::toString);
        }

        public static Parameter<Boolean> storeParam(Supplier<Boolean> defaultValue) {
            return new Parameter<>("store", false, defaultValue, (n, c, o) -> {
                boolean store = XContentMapValues.nodeBooleanValue(o);
                if (store && c.getIndexSettings().getMode().isStrictColumnar()) {
                    throw new IllegalArgumentException(
                        "[store] cannot be enabled on field [" + n + "] in [" + c.getIndexSettings().getMode() + "] index mode"
                    );
                }
                return store;
            }, XContentBuilder::field, Objects::toString);
        }

        /**
         * Plain {@code doc_values}. For default-{@code true} mappers in strict-columnar indices since
         * {@link IndexVersions#DOC_VALUES_NO_OP_IN_COLUMNAR_ALL_MAPPERS} the value is ignored, warning on {@code false}.
         */
        public static Parameter<Boolean> docValuesParam(boolean defaultValue) {
            return docValuesParam(defaultValue, IndexVersions.DOC_VALUES_NO_OP_IN_COLUMNAR_ALL_MAPPERS);
        }

        /**
         * Like {@link #docValuesParam(boolean)} but the value is ignored in strict-columnar indices only since {@code since}, for mappers
         * that adopted the no-op behavior after {@link IndexVersions#DOC_VALUES_NO_OP_IN_COLUMNAR_ALL_MAPPERS}.
         */
        public static Parameter<Boolean> docValuesParam(boolean defaultValue, IndexVersion since) {
            return new Parameter<>("doc_values", false, defaultValue ? () -> true : () -> false, (n, c, o) -> {
                boolean enabled = XContentMapValues.nodeBooleanValue(o, "doc_values");
                if (defaultValue && ignoresDocValuesAttribute(c.getIndexSettings(), since)) {
                    if (enabled == false) {
                        warnDocValuesIgnoredInColumnar(n);
                    }
                    return true;
                }
                return enabled;
            }, XContentBuilder::field, Objects::toString);
        }

        public static Parameter<Boolean> normsParam(boolean defaultValue) {
            return Parameter.boolParam("norms", false, defaultValue);
        }

        public static Parameter<Boolean> normsParam(Supplier<Boolean> defaultValueSupplier) {
            return Parameter.boolParam("norms", false, defaultValueSupplier);
        }

        public static Parameter<Integer> ignoreAboveParam(int defaultValue) {
            return Parameter.intParam("ignore_above", true, defaultValue).addValidator(v -> {
                if (v < 0) {
                    throw new IllegalArgumentException("[ignore_above] must be positive, got [" + v + "]");
                }
            });
        }

        /**
         * Defines a script parameter
         * @return a script parameter
         */
        public static Parameter<Script> scriptParam() {
            return new FieldMapper.Parameter<>("script", false, () -> null, (n, c, o) -> {
                if (o == null) {
                    return null;
                }
                Script script = Script.parse(o);
                if (script.getType() == ScriptType.STORED) {
                    throw new IllegalArgumentException("stored scripts are not supported on field [" + n + "]");
                }
                return script;
            }, XContentBuilder::field, Objects::toString).acceptsNull();
        }

        /**
         * Defines an on_script_error parameter
         * @param dependentScriptParam the corresponding required script parameter
         * @return a new on_error_script parameter
         */
        public static Parameter<OnScriptError> onScriptErrorParam(Parameter<Script> dependentScriptParam) {
            return Parameter.enumParam("on_script_error", true, OnScriptError.FAIL, OnScriptError.class)
                .requiresParameter(dependentScriptParam);
        }
    }

    public static final class DocValuesParameter extends Parameter<DocValuesParameter.Values> {
        public static final String PARAMETER_NAME = "doc_values";

        public record Values(
            boolean enabled,
            Cardinality cardinality,
            boolean multiValue,
            boolean nullability,
            OnFailure onFailure,
            boolean updatable
        ) {
            /**
             * Convenience constructor for a non-updatable field, letting call sites omit the {@code updatable} default.
             */
            public Values(boolean enabled, Cardinality cardinality, boolean multiValue, boolean nullability, OnFailure onFailure) {
                this(enabled, cardinality, multiValue, nullability, onFailure, false);
            }

            public enum Cardinality {
                LOW,
                HIGH;

                @Override
                public String toString() {
                    return name().toLowerCase(Locale.ROOT);
                }
            }

            /**
             * Controls what happens when a document violates a strict doc_values constraint (ie. {@code multi_value=false} or
             * {@code nullability=false}). {@code FAIL} rejects the document (the only behavior today); {@code IGNORE} is reserved for
             * future work that will route the offending value to a per-field failure column instead of failing the document.
             */
            public enum OnFailure {
                FAIL,
                IGNORE;

                @Override
                public String toString() {
                    return name().toLowerCase(Locale.ROOT);
                }
            }

            public static final Values DISABLED_LOW_CARDINALITY = new Values(false, Cardinality.LOW, true, true, OnFailure.FAIL);
            public static final Values DISABLED_HIGH_CARDINALITY = new Values(false, Cardinality.HIGH, true, true, OnFailure.FAIL);
            public static final Values ENABLED_LOW_CARDINALITY = new Values(true, Cardinality.LOW, true, true, OnFailure.FAIL);
            public static final Values ENABLED_HIGH_CARDINALITY = new Values(true, Cardinality.HIGH, true, true, OnFailure.FAIL);
        }

        private final Parameter<Boolean> multiValueParameter;
        private final Parameter<Boolean> nullabilityParameter;
        private final boolean supportsExtendedDocValues;
        /** True when this index supports the top-level {@code multi_value}, {@code nullability}, and {@code on_failure} attributes. */
        private final boolean supportsTopLevelAttributes;
        /**
         * True when the {@code doc_values} attribute itself is inert: strict-columnar indices always store doc values, so an explicit
         * {@code true} or {@code false} is parsed and then dropped, and never reaches the persisted mapping.
         */
        private final boolean ignoresDocValuesAttribute;
        private final Parameter<Values.OnFailure> onFailureParameter;
        private boolean nestedFormParsed;
        /** Also set by the nested form (it delegates to the sub-parameters' parse); use {@link #nestedFormParsed} to tell them apart. */
        private boolean topLevelFormParsed;
        private Values composedValue;
        public final Parameter<Boolean> updatableParameter;
        private boolean supportsUpdatable = false;

        public Parameter<Boolean> multiValue() {
            return multiValueParameter;
        }

        public Parameter<Boolean> nullability() {
            return nullabilityParameter;
        }

        public Parameter<Values.OnFailure> onFailure() {
            return onFailureParameter;
        }

        /**
         * Factory for field types whose default doc_values configuration is known eagerly at construction time (numerics, dates, booleans,
         * IP, keyword family, etc.).
         */
        public static DocValuesParameter of(Values defaultValue, IndexSettings indexSettings) {
            return new DocValuesParameter(defaultValue, indexSettings);
        }

        /**
         * Computes the default {@link Values} for a field given the index settings. Outside strict-columnar mode returns
         * {@code nonColumnarDefault}; in strict-columnar mode returns enabled values with {@code columnarCardinality} and reads
         * {@code multiValue}, {@code nullability}, and {@code onFailure} from the index-level settings.
         */
        public static Values defaultValues(IndexSettings indexSettings, Values nonColumnarDefault, Values.Cardinality columnarCardinality) {
            if (indexSettings.getMode().isStrictColumnar() == false) {
                return nonColumnarDefault;
            }
            boolean multiValue = DOC_VALUES_MULTI_VALUE_SETTING.get(indexSettings.getSettings());
            boolean nullability = DOC_VALUES_NULLABILITY_SETTING.get(indexSettings.getSettings());
            var onFailure = DOC_VALUES_ON_FAILURE_SETTING.get(indexSettings.getSettings());
            return new Values(true, columnarCardinality, multiValue, nullability, onFailure);
        }

        /**
         * Variant of {@link #defaultValues(IndexSettings, Values, Values.Cardinality)} for the field types that only began
         * honoring the index-level doc_values settings in {@code settingsHonoredSince}. Indices created before that version
         * retain the legacy default (the settings are ignored: strict-columnar indices are enabled with permissive
         * sub-parameter defaults), so their persisted mappings stay stable across re-parse and upgrade.
         */
        public static Values defaultValues(
            IndexSettings indexSettings,
            Values nonColumnarDefault,
            Values.Cardinality columnarCardinality,
            IndexVersion settingsHonoredSince
        ) {
            // 9.5 backported a later index version without the change gated on DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS, so a stateful 9.5 index
            // can be above that gate without ever having honored the settings. This only holds for that gate: other gates may have been
            // backported.
            boolean ignoredOnStateful95 = settingsHonoredSince.equals(IndexVersions.DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS)
                && IndexSettings.createdInStateful95(indexSettings.getIndexVersionCreated(), indexSettings.isStateless());
            if (indexSettings.getIndexVersionCreated().onOrAfter(settingsHonoredSince) && ignoredOnStateful95 == false) {
                return defaultValues(indexSettings, nonColumnarDefault, columnarCardinality);
            }
            if (indexSettings.getMode().isStrictColumnar() == false) {
                return nonColumnarDefault;
            }
            return new Values(true, columnarCardinality, true, true, Values.OnFailure.FAIL);
        }

        private DocValuesParameter(Values defaultValue, IndexSettings indexSettings) {
            this(() -> defaultValue, defaultValue, indexSettings);
        }

        private DocValuesParameter(Supplier<Values> defaultValueSupplier, Values subParameterDefaults, IndexSettings indexSettings) {
            super(PARAMETER_NAME, false, defaultValueSupplier, null, null, Values::toString);
            this.supportsExtendedDocValues = indexSettings != null && indexSettings.getMode().isStrictColumnar();
            this.supportsTopLevelAttributes = supportsExtendedDocValues
                && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.DOC_VALUES_TOP_LEVEL_ATTRIBUTES);
            this.ignoresDocValuesAttribute = ignoresDocValuesAttribute(indexSettings, IndexVersions.DOC_VALUES_NO_OP_IN_COLUMNAR);

            multiValueParameter = new Parameter<>(
                "multi_value",
                false,
                subParameterDefaults.multiValue ? () -> true : () -> false,
                (field, context, o) -> {
                    checkTopLevelParse("multi_value");
                    return XContentMapValues.nodeBooleanValue(o);
                },
                XContentBuilder::field,
                Objects::toString
            );
            // nullability is not updateable in order to maintain density guarantees inside segments
            nullabilityParameter = new Parameter<>(
                "nullability",
                false,
                subParameterDefaults.nullability ? () -> true : () -> false,
                (field, context, o) -> {
                    checkTopLevelParse("nullability");
                    return XContentMapValues.nodeBooleanValue(o);
                },
                XContentBuilder::field,
                Objects::toString
            );
            onFailureParameter = new Parameter<>("on_failure", false, () -> subParameterDefaults.onFailure, (field, context, o) -> {
                checkTopLevelParse("on_failure");
                return parseOnFailure(o, subParameterDefaults.onFailure);
            }, XContentBuilder::field, Objects::toString);

            // updatable is not updateable in the mapping-merge sense: flipping it would change the Lucene doc-values type of a field
            // that already has values on disk.
            updatableParameter = Parameter.boolParam("updatable", false, subParameterDefaults.updatable);

            // An updatable field has no top-level form: it serializes multi_value/nullability/on_failure together with updatable inside
            // the doc_values object, so suppress their top-level emission while updatable is configured.
            multiValueParameter.setSerializerCheck(
                (incl, conf, v) -> supportsTopLevelAttributes && getValue().enabled && updatableConfigured() == false && (incl || conf)
            );
            nullabilityParameter.setSerializerCheck(
                (incl, conf, v) -> supportsTopLevelAttributes && getValue().enabled && updatableConfigured() == false && (incl || conf)
            );
            onFailureParameter.setSerializerCheck(
                (incl, conf, v) -> supportsTopLevelAttributes && getValue().enabled && updatableConfigured() == false && (incl || conf)
            );

            this.addValidator(v -> {
                if (v.updatable && DOC_VALUES_UPDATABLE_FEATURE_FLAG.isEnabled() == false) {
                    throw new MapperParsingException("[doc_values.updatable=true] is not yet supported");
                }
                if (v.enabled == false
                    && (multiValueParameter.isConfigured() || nullabilityParameter.isConfigured() || onFailureParameter.isConfigured())) {
                    throw new IllegalArgumentException(
                        "parameters [multi_value], [nullability], and [on_failure] cannot be set when [doc_values] is disabled"
                    );
                }
            });

            this.setMergeValidator((previous, toMerge, mergeConflicts) -> {
                assert previous != null && toMerge != null;
                // updatable is excluded from the top-level attribute machinery, so it is checked here: flipping it would change the
                // field's on-disk doc-values type and must be rejected like a change to enabled or cardinality.
                return previous.enabled == toMerge.enabled
                    && previous.cardinality == toMerge.cardinality
                    && previous.updatable == toMerge.updatable;
            });
        }

        /**
         * Opts this field type into {@code doc_values.updatable}. Only types whose doc values land on a Lucene type that
         * {@code IndexWriter#updateDocValues} accepts (NUMERIC or BINARY, doc-values-only, no skip index) may do so; every other type
         * rejects the sub-parameter outright.
         */
        public DocValuesParameter withUpdatableSupport() {
            this.supportsUpdatable = true;
            return this;
        }

        /** Whether this field type supports updatable doc values and the {@code updatable} sub-parameter has been explicitly set. */
        private boolean updatableConfigured() {
            return supportsUpdatable && updatableParameter.isConfigured();
        }

        /**
         * Deliberately gated on {@code supportsExtendedDocValues} only, not {@code supportsTopLevelAttributes}: columnar indices
         * created before {@link IndexVersions#DOC_VALUES_TOP_LEVEL_ATTRIBUTES} accept the top-level form as input, but
         * {@code toXContent} still persists them in the legacy nested form so older nodes can read the mapping.
         */
        private void checkTopLevelParse(String parameterName) {
            if (supportsExtendedDocValues == false) {
                throw new MapperParsingException("parameter [" + parameterName + "] can only be used in columnar index modes");
            }
            if (nestedFormParsed) {
                throw new MapperParsingException(
                    "parameter [" + parameterName + "] cannot be set at top level when [doc_values] is an object"
                );
            }
            topLevelFormParsed = true;
        }

        private static Values.OnFailure parseOnFailure(Object o, Values.OnFailure defaultValue) {
            if (o == null) {
                return defaultValue;
            }
            for (Values.OnFailure v : Values.OnFailure.values()) {
                if (v.toString().equals(o.toString())) {
                    return v;
                }
            }
            throw new MapperParsingException(
                "Unknown value [" + o + "] for field [on_failure] - accepted values are " + EnumSet.allOf(Values.OnFailure.class)
            );
        }

        private Values backingValue(boolean enabled, Values.Cardinality cardinality, boolean updatable) {
            Values defaults = getDefaultValue();
            return new Values(enabled, cardinality, defaults.multiValue, defaults.nullability, defaults.onFailure, updatable);
        }

        @Override
        public Values getValue() {
            Values base = super.getValue();
            if (base.enabled == false) {
                return base;
            }
            boolean multiValue = multiValueParameter.getValue();
            boolean nullability = nullabilityParameter.getValue();
            Values.OnFailure onFailure = onFailureParameter.getValue();
            boolean updatable = base.updatable;
            Values composed = composedValue;
            if (composed == null
                || composed.cardinality != base.cardinality
                || composed.multiValue != multiValue
                || composed.nullability != nullability
                || composed.onFailure != onFailure
                || composed.updatable != updatable) {
                composed = new Values(true, base.cardinality, multiValue, nullability, onFailure, updatable);
                composedValue = composed;
            }
            return composed;
        }

        @Override
        public boolean isConfigured() {
            return super.isConfigured()
                || multiValueParameter.isConfigured()
                || nullabilityParameter.isConfigured()
                || onFailureParameter.isConfigured()
                || updatableConfigured();
        }

        /**
         * Parses the doc_values parameter from the field mapping.
         * <p>
         * Doc values can be configured in the following ways:
         * <ul>
         *   <li>{@code "doc_values": false} - doc_values disabled (ignored in strict-columnar indices created on or after
         *       {@link IndexVersions#DOC_VALUES_NO_OP_IN_COLUMNAR}, where doc values are always enabled)</li>
         *   <li>{@code "doc_values": true} - doc_values enabled with defaults (dropped, like {@code false}, in the indices above)</li>
         *   <li>{@code "multi_value": true} - allow multiple values per document (default; columnar only)</li>
         *   <li>{@code "multi_value": false} - reject any document that has more than one value for the field (columnar only)</li>
         *   <li>{@code "nullability": true} - allow documents to omit the field or supply null (default; columnar only)</li>
         *   <li>{@code "nullability": false} - reject any document that omits the field or supplies null (columnar only)</li>
         *   <li>{@code "on_failure": "fail"} - reject the document if it violates multi_value/nullability (default; columnar only)</li>
         *   <li>{@code "on_failure": "ignore"} - route the offending value to a per-field failure column
         *       (columnar only; see {@link DocumentParserContext#enforceSingleValue}). The value stays in {@code _source}.</li>
         *   <li>{@code "doc_values": { "updatable": true }} - the field's doc-values column may be mutated in place rather than by
         *       reindexing the document. Only offered by field types that call {@link #withUpdatableSupport()}, gated by
         *       {@link #DOC_VALUES_UPDATABLE_FEATURE_FLAG}, and expressible only in the nested form.</li>
         *   <li>Legacy nested form: {@code "doc_values": { "multi_value": false }} etc. — still accepted for backwards
         *       compatibility but no longer emitted for new indices.</li>
         * </ul>
         * <p>
         * The map branch (nested {@code doc_values: {...}}) delegates to the sub-parameters' {@code parse}, which sets
         * {@code topLevelFormParsed} too; {@code nestedFormParsed} is set afterwards.
         * Cardinality is decided internally and is not user-configurable.
         */
        @Override
        public void parse(String field, MappingParserContext context, Object value) {
            if (value instanceof Map<?, ?> valueMap) {
                if (supportsExtendedDocValues == false) {
                    throw new MapperParsingException(
                        "unsupported doc_values configuration for field ["
                            + field
                            + "] in non-columnar index; supported values: [true, false]"
                    );
                }
                if (topLevelFormParsed) {
                    throw new MapperParsingException(
                        "parameters [multi_value], [nullability] and [on_failure] cannot be set both at top level and inside [doc_values]"
                    );
                }
                boolean anyNestedAttribute = false;
                for (Parameter<?> sub : List.of(multiValueParameter, nullabilityParameter, onFailureParameter)) {
                    if (valueMap.containsKey(sub.name)) {
                        sub.parse(field, context, valueMap.get(sub.name));
                        anyNestedAttribute = true;
                    }
                }
                if (valueMap.containsKey(updatableParameter.name)) {
                    if (supportsUpdatable == false) {
                        throw new MapperParsingException("[doc_values.updatable] is not supported for field [" + field + "]");
                    }
                    updatableParameter.parse(field, context, valueMap.get(updatableParameter.name));
                    // updatable implies single-valued: default multi_value to false, but leave an explicit multi_value=true for
                    // validateUpdatableDocValues to reject.
                    if (updatableParameter.getValue() && multiValueParameter.isSet() == false) {
                        multiValueParameter.setValue(false);
                    }
                }
                nestedFormParsed = true;
                // updatable has no top-level form, so an updatable field must carry its sub-attributes inside [doc_values]: the nested
                // form is not deprecated there, only when it is used on its own.
                if (anyNestedAttribute && supportsTopLevelAttributes && valueMap.containsKey(updatableParameter.name) == false) {
                    deprecationLogger.warn(
                        DeprecationCategory.MAPPINGS,
                        "doc_values_nested_attributes",
                        "Specifying [multi_value], [nullability] or [on_failure] inside [doc_values] for field [{}] is deprecated, "
                            + "set them at the top level of the field mapping instead",
                        field
                    );
                }
                super.setValue(backingValue(true, getDefaultValue().cardinality, updatableParameter.getValue()));
            } else {
                boolean enabled = XContentMapValues.nodeBooleanValue(value, name);
                if (ignoresDocValuesAttribute) {
                    if (enabled == false) {
                        warnDocValuesIgnoredInColumnar(field);
                    }
                    // Leaving the value unset keeps it out of the persisted mapping.
                    return;
                }
                if (enabled) {
                    super.setValue(backingValue(true, getDefaultValue().cardinality, getDefaultValue().updatable()));
                } else {
                    // Cardinality has no meaning when doc values are disabled. If the default is itself disabled, an explicit
                    // false must equal it so that it merges with an omitted doc_values and is not serialized.
                    Values defaultValue = getDefaultValue();
                    super.setValue(defaultValue.enabled ? Values.DISABLED_LOW_CARDINALITY : defaultValue);
                }
            }
        }

        @Override
        public void setValue(Values value) {
            super.setValue(value);
            multiValueParameter.setValue(value.multiValue);
            nullabilityParameter.setValue(value.nullability);
            onFailureParameter.setValue(value.onFailure);
            updatableParameter.setValue(value.updatable);
        }

        @Override
        void setMergedValue(Values value) {
            super.setValue(backingValue(value.enabled, value.cardinality, value.updatable));
        }

        protected void toXContent(XContentBuilder builder, boolean includeDefaults) throws IOException {
            Values value = getValue();
            if (updatableConfigured()) {
                // updatable is only expressible inside the doc_values object, so emit the full nested form (the top-level
                // multi_value/nullability/on_failure are suppressed for an updatable field) so that it round-trips.
                builder.startObject(name);
                builder.field(multiValueParameter.name, value.multiValue);
                builder.field(nullabilityParameter.name, value.nullability);
                builder.field(onFailureParameter.name, value.onFailure);
                builder.field(updatableParameter.name, value.updatable);
                builder.endObject();
            } else if (supportsTopLevelAttributes) {
                if (includeDefaults || value.enabled != getDefaultValue().enabled) {
                    builder.field(name, value.enabled);
                }
            } else if (includeDefaults || isConfigured()) {
                if (value.enabled == false) {
                    builder.field(name, false);
                } else if (supportsExtendedDocValues == false) {
                    // the object form is only available in columnar index modes, so it must never be emitted here
                    builder.field(name, true);
                } else {
                    boolean multiValueConfigured = multiValueParameter.isConfigured();
                    boolean nullabilityConfigured = nullabilityParameter.isConfigured();
                    boolean onFailureConfigured = onFailureParameter.isConfigured();
                    if (includeDefaults == false
                        && multiValueConfigured == false
                        && nullabilityConfigured == false
                        && onFailureConfigured == false) {
                        // no sub-parameters were explicitly set; use the boolean shorthand to match the original source
                        builder.field(name, true);
                    } else {
                        builder.startObject(name);
                        builder.field(multiValueParameter.name, value.multiValue);
                        builder.field(nullabilityParameter.name, value.nullability);
                        builder.field(onFailureParameter.name, value.onFailure);
                        builder.endObject();
                    }
                }
            }
        }
    }

    public static final class Conflicts {

        private final String mapperName;
        private final List<String> conflicts = new ArrayList<>();

        public Conflicts(String mapperName) {
            this.mapperName = mapperName;
        }

        public void addConflict(String parameter, String conflict) {
            conflicts.add("Conflict in parameter [" + parameter + "]: " + conflict);
        }

        void addConflict(String parameter, String existing, String toMerge) {
            conflicts.add("Cannot update parameter [" + parameter + "] from [" + existing + "] to [" + toMerge + "]");
        }

        public void check() {
            if (conflicts.isEmpty()) {
                return;
            }
            String message = "Mapper for [" + mapperName + "] conflicts with existing mapper:\n\t" + String.join("\n\t", conflicts);
            throw new IllegalArgumentException(message);
        }

    }

    /**
     * A Builder for a ParametrizedFieldMapper
     */
    public abstract static class Builder extends Mapper.Builder implements ToXContentFragment {

        protected final MultiFields.Builder multiFieldsBuilder = new MultiFields.Builder();
        protected CopyTo copyTo = CopyTo.EMPTY;
        protected Optional<SourceKeepMode> sourceKeepMode = Optional.empty();
        protected boolean hasScript = false;
        protected OnScriptError onScriptError = null;

        /**
         * Creates a new Builder with a field name
         */
        protected Builder(String name) {
            super(name);
        }

        @Override
        int getTotalFieldsCount() {
            return 1 + multiFieldsBuilder.size();
        }

        public Builder addMultiField(FieldMapper.Builder builder) {
            this.multiFieldsBuilder.add(builder);
            return this;
        }

        @Override
        public void normalize(MapperBuilderContext context) {
            multiFieldsBuilder.normalize(context.createChildContext(leafName(), null));
        }

        @Override
        public void collectFieldBuilders(@Nullable String parentPath, BiConsumer<String, Mapper.Builder> consumer) {
            String fullPath = fullPath(parentPath);
            consumer.accept(fullPath, this);
            multiFieldsBuilder.collectFieldBuilders(fullPath, consumer);
        }

        protected BuilderParams builderParams(Mapper.Builder mainFieldBuilder, MapperBuilderContext context) {
            return new BuilderParams(multiFieldsBuilder.build(mainFieldBuilder, context), copyTo, sourceKeepMode, hasScript, onScriptError);
        }

        protected final void validate() {
            Parameter<?>[] params = getParameters();
            for (int i = 0; i < params.length; i++) {
                params[i].validate();
                if (params[i] instanceof DocValuesParameter dv) {
                    boolean registered = i + 3 < params.length
                        && params[i + 1] == dv.multiValue()
                        && params[i + 2] == dv.nullability()
                        && params[i + 3] == dv.onFailure();
                    if (registered == false) {
                        throw new IllegalStateException(
                            "[doc_values] sub-parameters must follow [doc_values] in getParameters() of [" + contentType() + "]"
                        );
                    }
                }
            }
        }

        /**
         * @return the list of parameters defined for this mapper
         */
        protected abstract Parameter<?>[] getParameters();

        /**
         * @return the content type name for this field mapper builder, matching the value
         *         returned by {@link FieldMapper#contentType()} on the built mapper
         */
        public abstract String contentType();

        @Override
        public Mapper.Builder mergeWith(Mapper.Builder incoming, MapperMergeContext mergeContext) {
            MapperBuilderContext builderContext = mergeContext.getMapperBuilderContext();
            if (incoming instanceof NestedObjectMapper.Builder) {
                MapperErrors.throwNestedMappingConflictError(builderContext.buildFullName(incoming.leafName()));
            } else if (incoming instanceof ObjectMapper.Builder) {
                MapperErrors.throwObjectMappingConflictError(builderContext.buildFullName(incoming.leafName()));
            }
            if (builderContext.getMergeReason() == MapperService.MergeReason.INDEX_TEMPLATE) {
                return incoming;
            }
            if (incoming instanceof FieldMapper.Builder == false) {
                throw new IllegalArgumentException(
                    "mapper ["
                        + builderContext.buildFullName(leafName())
                        + "] cannot be changed from type ["
                        + contentType()
                        + "] to ["
                        + incoming.getClass().getSimpleName()
                        + "]"
                );
            }
            FieldMapper.Builder incomingField = (FieldMapper.Builder) incoming;
            String fullName = builderContext.buildFullName(leafName());
            if (Objects.equals(this.getClass(), incomingField.getClass()) == false
                || Objects.equals(contentType(), incomingField.contentType()) == false) {
                if (builderContext.getMergeReason().isAutoUpdate()) {
                    return this;
                }
                throwMergeTypeConflict(incomingField, fullName);
            }
            Conflicts conflicts = new Conflicts(fullName);
            mergeFromBuilder(incomingField, conflicts, mergeContext);
            conflicts.check();
            return this;
        }

        /**
         * Throws an error when the incoming builder has a different class or content type.
         * Subclasses can override to provide more specific error messages.
         */
        protected void throwMergeTypeConflict(FieldMapper.Builder incoming, String fullName) {
            throw new IllegalArgumentException(
                "mapper [" + fullName + "] cannot be changed from type [" + contentType() + "] to [" + incoming.contentType() + "]"
            );
        }

        protected void mergeFromBuilder(FieldMapper.Builder incoming, Conflicts conflicts, MapperMergeContext mergeContext) {
            Parameter<?>[] myParams = getParameters();
            Parameter<?>[] theirParams = incoming.getParameters();
            // Freeze parameter values before merging to prevent dynamic defaults from
            // changing mid-merge when earlier parameters are updated (e.g., normalizer
            // changing affects normalizer_skip_store_original_value's default)
            for (Parameter<?> param : myParams) {
                param.freezeValue();
            }
            for (int i = 0; i < myParams.length; i++) {
                myParams[i].mergeFrom(theirParams[i], conflicts);
            }
            MapperMergeContext childContext = mergeContext.createChildContext(incoming.leafName(), null);
            multiFieldsBuilder.mergeFrom(incoming.multiFieldsBuilder, childContext);
            this.copyTo = incoming.copyTo;
            this.sourceKeepMode = incoming.sourceKeepMode;
            validate();
        }

        @Override
        public abstract FieldMapper build(MapperBuilderContext context);

        protected void addScriptValidation(Parameter<Script> scriptParam, Parameter<Boolean> indexParam, Supplier<Boolean> docValuesParam) {
            scriptParam.addValidator(s -> {
                if (s != null && indexParam.get() == false && docValuesParam.get() == false) {
                    throw new MapperParsingException("Cannot define script on field with index:false and doc_values:false");
                }
                if (s != null && multiFieldsBuilder.hasMultiFields()) {
                    throw new MapperParsingException("Cannot define multifields on a field with a script");
                }
                if (s != null && copyTo.copyToFields().isEmpty() == false) {
                    throw new MapperParsingException("Cannot define copy_to parameter on a field with a script");
                }
            });
        }

        /**
         * Writes this field as {@code "<name>": {...}}, exactly as the {@link FieldMapper} built from it does. The
         * result does not depend on whether the builder has been built: nothing {@code build} derives is serialized.
         */
        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(leafName());
            doXContentBody(builder, params);
            return builder.endObject();
        }

        /**
         * Writes the contents of the field's object: its type, parameters, multi-fields, {@code copy_to} and
         * {@code synthetic_source_keep}, in the order the mapping source has always carried them. Builders with a
         * fixed legacy order of their own override this.
         */
        protected void doXContentBody(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", contentType());
            serializeParameters(builder, params);
            multiFieldsBuilder.toXContent(builder, params);
            copyTo.toXContent(builder);
            if (sourceKeepMode.isPresent()) {
                sourceKeepMode.get().toXContent(builder);
            }
        }

        /**
         * Writes the current builder parameter values as XContent
         */
        protected void serializeParameters(XContentBuilder builder, Params params) throws IOException {
            boolean includeDefaults = params.paramAsBoolean("include_defaults", false);
            for (Parameter<?> parameter : getParameters()) {
                parameter.toXContent(builder, includeDefaults);
            }
        }

        /**
         * Parse mapping parameters from a map of mappings
         * @param name              the field mapper name
         * @param parserContext     the parser context
         * @param fieldNode         the root node of the map of mappings for this field
         */
        public final void parse(String name, MappingParserContext parserContext, Map<String, Object> fieldNode) {
            final Parameter<?>[] params = getParameters();
            // we know the paramsMap size up-front
            Map<String, Parameter<?>> paramsMap = Maps.newHashMapWithExpectedSize(params.length);
            // don't know this map's size up-front
            Map<String, Parameter<?>> deprecatedParamsMap = new HashMap<>();
            for (Parameter<?> param : params) {
                paramsMap.put(param.name, param);
                for (String deprecatedName : param.deprecatedNames) {
                    deprecatedParamsMap.put(deprecatedName, param);
                }
            }
            String type = (String) fieldNode.remove("type");
            for (Iterator<Map.Entry<String, Object>> iterator = fieldNode.entrySet().iterator(); iterator.hasNext();) {
                Map.Entry<String, Object> entry = iterator.next();
                final String propName = entry.getKey();
                final Object propNode = entry.getValue();
                switch (propName) {
                    case "fields" -> {
                        TypeParsers.parseMultiField(multiFieldsBuilder::add, name, parserContext, propName, propNode);
                        iterator.remove();
                        continue;
                    }
                    case "copy_to" -> {
                        if (parserContext.getIndexSettings().getMode().isStrictColumnar()) {
                            throw new IllegalArgumentException(
                                "[copy_to] is not allowed on field ["
                                    + name
                                    + "] in ["
                                    + parserContext.getIndexSettings().getMode()
                                    + "] index mode"
                            );
                        }
                        if (parserContext.getIndexSettings().getIndexMappingSourceMode() == Mode.COLUMNAR_STORED) {
                            throw new IllegalArgumentException(
                                "[copy_to] is not allowed on field [" + name + "] in [columnar_stored] source mode"
                            );
                        }
                        copyTo = copyTo.withAddedFields(TypeParsers.parseCopyFields(propNode));
                        iterator.remove();
                        continue;
                    }
                    case "boost" -> {
                        if (parserContext.indexVersionCreated().onOrAfter(IndexVersions.V_8_0_0)) {
                            throw new MapperParsingException("Unknown parameter [boost] on mapper [" + name + "]");
                        }
                        deprecationLogger.warn(
                            DeprecationCategory.API,
                            "boost",
                            "Parameter [boost] on field [{}] is deprecated and has no effect",
                            name
                        );
                        iterator.remove();
                        continue;
                    }
                    case SYNTHETIC_SOURCE_KEEP_PARAM -> {
                        if (parserContext.getIndexSettings().getMode().isStrictColumnar()) {
                            throw new MapperParsingException(
                                "parameter ["
                                    + SYNTHETIC_SOURCE_KEEP_PARAM
                                    + "] is not allowed on field ["
                                    + name
                                    + "] in index using ["
                                    + parserContext.getIndexSettings().getMode()
                                    + "] index mode"
                            );
                        }
                        sourceKeepMode = Optional.of(SourceKeepMode.from(XContentMapValues.nodeStringValue(propNode)));
                        iterator.remove();
                        continue;
                    }
                }
                Parameter<?> parameter = deprecatedParamsMap.get(propName);
                if (parameter != null) {
                    deprecationLogger.warn(
                        DeprecationCategory.API,
                        propName,
                        "Parameter [{}] on mapper [{}] is deprecated, use [{}]",
                        propName,
                        name,
                        parameter.name
                    );
                } else {
                    parameter = paramsMap.get(propName);
                }
                if (parameter == null) {
                    if (parserContext.indexVersionCreated().isLegacyIndexVersion()) {
                        // ignore unknown parameters on legacy indices
                        handleUnknownParamOnLegacyIndex(propName, propNode);
                        iterator.remove();
                        continue;
                    }
                    if (isDeprecatedParameter(propName, parserContext.indexVersionCreated())) {
                        deprecationLogger.warn(
                            DeprecationCategory.API,
                            propName,
                            "Parameter [{}] has no effect on type [{}] and will be removed in future",
                            propName,
                            type
                        );
                        iterator.remove();
                        continue;
                    }
                    if (parserContext.isFromDynamicTemplate() && parserContext.indexVersionCreated().before(IndexVersions.V_8_0_0)) {
                        // The parameter is unknown, but this mapping is from a dynamic template.
                        // Until 7.x it was possible to use unknown parameters there, so for bwc we need to ignore it
                        deprecationLogger.warn(
                            DeprecationCategory.API,
                            propName,
                            "Parameter [{}] is used in a dynamic template mapping and has no effect on type [{}]. "
                                + "Usage will result in an error in future major versions and should be removed.",
                            propName,
                            type
                        );
                        iterator.remove();
                        continue;
                    }
                    throw new MapperParsingException(
                        "unknown parameter [" + propName + "] on mapper [" + name + "] of type [" + type + "]"
                    );
                }
                if (parameter.deprecated) {
                    deprecationLogger.warn(
                        DeprecationCategory.API,
                        propName,
                        "Parameter [{}] is deprecated and will be removed in a future version",
                        propName
                    );
                }
                for (NodeFeature feature : parameter.requiredFeatures) {
                    if (parserContext.clusterHasFeature(feature) == false) {
                        throw new MapperParsingException(
                            "parameter ["
                                + propName
                                + "] on mapper ["
                                + name
                                + "] of type ["
                                + type
                                + "] is not supported until all nodes in the cluster support it"
                        );
                    }
                }
                if (propNode == null && parameter.acceptsNull == false) {
                    throw new MapperParsingException(
                        "[" + propName + "] on mapper [" + name + "] of type [" + type + "] must not have a [null] value"
                    );
                }
                parameter.parse(name, parserContext, propNode);
                iterator.remove();
            }
            validate();
        }

        protected void handleUnknownParamOnLegacyIndex(String propName, Object propNode) {
            // ignore
        }

        // These parameters were previously *always* parsed by TypeParsers#parseField(), even if they
        // made no sense; if we've got here, that means that they're not declared on a current mapper,
        // and so we emit a deprecation warning rather than failing a previously working mapping.
        private static final Set<String> DEPRECATED_PARAMS = Set.of("store", "meta", "index", "doc_values", "index_options", "similarity");

        private static boolean isDeprecatedParameter(String propName, IndexVersion indexCreatedVersion) {
            if (indexCreatedVersion.onOrAfter(IndexVersions.V_8_0_0)) {
                return false;
            }
            return DEPRECATED_PARAMS.contains(propName);
        }

    }

    /**
     * Creates mappers for fields that can act as time-series dimensions.
     */
    public abstract static class DimensionBuilder extends Builder {

        private boolean inheritDimensionParameterFromParentObject = false;

        public DimensionBuilder(String name) {
            super(name);
        }

        void setInheritDimensionParameterFromParentObject() {
            this.inheritDimensionParameterFromParentObject = true;
        }

        protected boolean inheritDimensionParameterFromParentObject(MapperBuilderContext context) {
            return inheritDimensionParameterFromParentObject || context.parentObjectContainsDimensions();
        }

        public abstract DimensionBuilder dimension(boolean dimension);

        @Override
        public void normalize(MapperBuilderContext context) {
            super.normalize(context);
            if (inheritDimensionParameterFromParentObject(context)) {
                dimension(true);
            }
        }
    }

    /**
     * Creates mappers for fields that require additional context for supporting synthetic source.
     */
    public abstract static class TextFamilyBuilder extends Builder {

        private final IndexVersion indexCreatedVersion;
        private final boolean isWithinMultiField;

        protected TextFamilyBuilder(String name, IndexVersion indexCreatedVersion, boolean isWithinMultiField) {
            super(name);
            this.indexCreatedVersion = indexCreatedVersion;
            this.isWithinMultiField = isWithinMultiField;
        }

        public IndexVersion indexCreatedVersion() {
            return indexCreatedVersion;
        }

        public boolean isWithinMultiField() {
            return isWithinMultiField;
        }

    }

    public static BiConsumer<String, MappingParserContext> notInMultiFields(String type) {
        return (n, c) -> {
            if (c.isWithinMultiField()) {
                throw new MapperParsingException("Field [" + n + "] of type [" + type + "] can't be used in multifields");
            }
        };
    }

    public static BiConsumer<String, MappingParserContext> notFromDynamicTemplates(String type) {
        return (n, c) -> {
            if (c.isFromDynamicTemplate()) {
                throw new MapperParsingException("Field [" + n + "] of type [" + type + "] can't be used in dynamic templates");
            }
        };
    }

    private static final IndexVersion MINIMUM_LEGACY_COMPATIBILITY_VERSION = IndexVersion.fromId(5000099);

    public static TypeParser createTypeParserWithLegacySupport(BiFunction<String, MappingParserContext, Builder> builderFunction) {
        return new TypeParser(builderFunction, MINIMUM_LEGACY_COMPATIBILITY_VERSION);
    }

    /**
     * TypeParser implementation that automatically handles parsing
     */
    public static final class TypeParser implements Mapper.TypeParser {

        private final BiFunction<String, MappingParserContext, Builder> builderFunction;
        private final BiConsumer<String, MappingParserContext> contextValidator;
        private final IndexVersion minimumCompatibilityVersion; // see Mapper.TypeParser#supportsVersion()

        /**
         * Creates a new TypeParser
         * @param builderFunction a function that produces a Builder from a name and parsercontext
         */
        public TypeParser(BiFunction<String, MappingParserContext, Builder> builderFunction) {
            this(builderFunction, (n, c) -> {}, IndexVersions.MINIMUM_READONLY_COMPATIBLE);
        }

        /**
         * Variant of {@link #TypeParser(BiFunction)} that allows to define a minimumCompatibilityVersion to
         * allow parsing mapping definitions of legacy indices (see {@link Mapper.TypeParser#supportsVersion(IndexVersion)}).
         */
        private TypeParser(BiFunction<String, MappingParserContext, Builder> builderFunction, IndexVersion minimumCompatibilityVersion) {
            this(builderFunction, (n, c) -> {}, minimumCompatibilityVersion);
        }

        public TypeParser(
            BiFunction<String, MappingParserContext, Builder> builderFunction,
            BiConsumer<String, MappingParserContext> contextValidator
        ) {
            this(builderFunction, contextValidator, IndexVersions.MINIMUM_READONLY_COMPATIBLE);
        }

        public TypeParser(
            BiFunction<String, MappingParserContext, Builder> builderFunction,
            List<BiConsumer<String, MappingParserContext>> contextValidator
        ) {
            this(builderFunction, (n, c) -> contextValidator.forEach(v -> v.accept(n, c)), IndexVersions.MINIMUM_READONLY_COMPATIBLE);
        }

        private TypeParser(
            BiFunction<String, MappingParserContext, Builder> builderFunction,
            BiConsumer<String, MappingParserContext> contextValidator,
            IndexVersion minimumCompatibilityVersion
        ) {
            this.builderFunction = builderFunction;
            this.contextValidator = contextValidator;
            this.minimumCompatibilityVersion = minimumCompatibilityVersion;
        }

        @Override
        public Builder parse(String name, Map<String, Object> node, MappingParserContext parserContext) throws MapperParsingException {
            contextValidator.accept(name, parserContext);
            Builder builder = builderFunction.apply(name, parserContext);
            builder.parse(name, parserContext, node);
            return builder;
        }

        @Override
        public boolean supportsVersion(IndexVersion indexCreatedVersion) {
            return indexCreatedVersion.onOrAfter(minimumCompatibilityVersion);
        }
    }

    /**
     * The outcome of a {@link FieldMapper#parse} call. {@link FallbackPostMapper} switches exhaustively on this to route to
     * exactly one fallback destination.
     */
    public sealed interface ParseResult permits ParseResult.Indexed, ParseResult.Ignored, ParseResult.MultiValueViolation {

        /** The value was parsed and indexed successfully; no fallback write is needed. */
        record Indexed() implements ParseResult {}

        /**
         * The field was ignored during parsing (e.g. {@code ignore_malformed} or {@code ignore_above});
         * the mapper wrote to its own fallback destination.
         */
        record Ignored() implements ParseResult {}

        /**
         * A {@code multi_value=false} constraint was violated. {@code capturedValue} holds the encoded
         * violating token for storage in {@code ._on_failure}.
         */
        record MultiValueViolation(BytesRef capturedValue) implements ParseResult {}

        /** Singleton for the common indexed result; avoids repeated allocation of a zero-field record. */
        Indexed INDEXED = new Indexed();
        /** Singleton for the common ignored result; avoids repeated allocation of a zero-field record. */
        Ignored IGNORED = new Ignored();
    }
}
