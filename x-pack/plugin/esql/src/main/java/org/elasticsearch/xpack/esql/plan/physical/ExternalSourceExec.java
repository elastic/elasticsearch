/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.NodeUtils;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumns;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Generic physical plan node for reading from external data sources (e.g., Iceberg tables, Parquet files).
 * <p>
 * This is the unified physical plan node for all external sources, replacing source-specific nodes.
 * It uses generic maps for configuration and metadata to avoid leaking
 * source-specific types (like S3Configuration) into core ESQL code.
 * <p>
 * Key design principles:
 * <ul>
 *   <li><b>Generic configuration</b>: Uses {@code Map<String, Object>} for config instead of
 *       source-specific classes like S3Configuration</li>
 *   <li><b>Opaque metadata</b>: Source-specific data (native schema, etc.) is stored in
 *       {@link #sourceMetadata()} and passed through without core understanding it</li>
 *   <li><b>Coordinator plan never holds it</b>: the coordinator {@code Mapper} leaves the source as
 *       {@code FragmentExec(ExternalRelation)}; this exec is materialized per-node by
 *       {@code LocalMapper} from
 *       {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation#toPhysicalExec()} during
 *       {@code PlannerUtils.localPlan()}, on whichever node runs the compute. It is a serializable
 *       {@code NamedWriteable} (see {@link #writeTo} / {@link #readFrom}) so it can ride the wire,
 *       but only its execution inputs survive that round trip; see the field categories below.</li>
 * </ul>
 * <p>
 * Field categories. The fields fall into three groups, and only the first is serialized:
 * <ul>
 *   <li><b>Execution inputs (serialized):</b> {@code sourcePath}, {@code sourceType},
 *       {@code attributes}, {@code config}, {@code sourceMetadata}, {@code estimatedRowSize},
 *       {@code splits}, {@code datasetName}, {@code pagedListing}. These are what a data-node operator
 *       needs to read; in the distributed path the data node reads the files via the serialized
 *       {@code splits}. {@code pagedListing} is the serialized stand-in for the coordinator-only
 *       continuation: if it is true and the continuation is missing, the receiver fails closed.
 *       {@code declaredReadSpec} and {@code pruningConditions} are serialized too. {@code expandedColumns} belongs in this
 *       group, but it has no wire format yet, so {@link #writeTo} refuses a scan that expands any column.</li>
 *   <li><b>Build-time state (not serialized):</b> {@code fileList}, {@code schemaMap},
 *       {@code unifiedSchema}, {@code listingContinuation}. These are coordinator-resolved and read
 *       off the exec by split discovery and {@code planExternalSource}. {@code fileList},
 *       {@code schemaMap}, and {@code listingContinuation} originate on {@code ExternalRelation} and
 *       are coordinator-only (a data node deserializes the relation with {@code FileList.UNRESOLVED}
 *       / an empty {@code schemaMap} / a null continuation, so {@code toPhysicalExec()} does not
 *       rebuild them there); the data node relies on the serialized {@code splits} instead.
 *       {@code unifiedSchema} is the exception: {@code toPhysicalExec()} rebuilds it on every node
 *       from the serialized {@code metadata.schema()}.</li>
     *   <li><b>Local-execution pushdown hints (not serialized):</b> {@code pushedFilter},
     *       {@code pushedExpressions}, {@code pushedLimit}, {@code pushedTopN},
     *       {@code deferredExtraction}, {@code matchInitialPage}. These are decisions produced by
     *       {@code LocalPhysicalPlanOptimizer} rules that run <em>after</em> this exec is created,
     *       independently on each node. They are intentionally re-derived per-node and must not be serialized.</li>
 * </ul>
 * When adding a field: if a data-node operator consumes it directly, it is an execution input and
 * must be serialized; if it derives from the relation or from local physical optimization, it is
 * transient and stays out of {@link #writeTo}.
 */
public class ExternalSourceExec extends LeafExec implements EstimatesRowSize, DataSourceExec, PrunableSource {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "ExternalSourceExec",
        ExternalSourceExec::readFrom
    );

    private static final TransportVersion ESQL_EXTERNAL_SOURCE_SPLITS = TransportVersion.fromName("esql_external_source_splits");
    private static final TransportVersion ESQL_EXTERNAL_DATASET_NAME = TransportVersion.fromName("esql_external_dataset_name");
    private static final TransportVersion DATA_SOURCE_ENCRYPTED_DATA = TransportVersion.fromName("data_source_encrypted_data");
    private static final TransportVersion DATASET_DECLARED_SCHEMA = TransportVersion.fromName("dataset_declared_schema");
    private static final TransportVersion ESQL_EXTERNAL_PAGED_LISTING = TransportVersion.fromName("esql_external_paged_listing");

    // --- Execution inputs (serialized; see class Javadoc) ---
    private final String sourcePath;
    private final String sourceType;
    private final List<Attribute> attributes;
    private final Map<String, Object> config;
    private final Map<String, Object> sourceMetadata;
    private final Integer estimatedRowSize;
    private final List<ExternalSplit> splits;
    // Registered dataset identifier when this exec came from FROM <dataset>, null for a bare glob.
    // A label for _name, errors and telemetry; the executing node reads sourcePath and config as
    // carried. A 9.5 data node also composes _index from this slot.
    @Nullable
    private final String datasetName;
    // Declared read-instructions (renames, per-column date formats), or DeclaredReadSpec.NONE. An execution input:
    // the data-node operator physicalizes reader-facing names from it. Serialized (TV-gated) so the data
    // node needs no cluster-state re-derivation, and carried in info() (like datasetName) so a generic node-reflection
    // rebuild does not silently drop it — the renames used to ride the reflected `config` map and must stay as safe.
    private final DeclaredReadSpec declaredReadSpec;

    // --- Build-time state (not serialized; see class Javadoc) ---
    // Coordinator-resolved; on a data node toPhysicalExec() leaves these empty and the read goes
    // through the serialized splits instead.
    private final FileList fileList;
    // Drives FileSplit.readSchema + UBN SchemaAdaptingIterator.
    private final Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap;
    // The pre-prune Unified schema, rebuilt on every node by toPhysicalExec() from the serialized
    // metadata.schema(). Survives the optimizer's projection prune of `attributes` so split
    // discovery can narrow per-file ColumnMappings to the post-prune Query schema without rebuilding
    // Unified names from per-file mappings.
    @Nullable
    private final ExternalSchema unifiedSchema;

    // --- Local-execution pushdown hints (not serialized; set per-node by LocalPhysicalPlanOptimizer) ---
    private final Object pushedFilter; // Opaque filter, interpreted only by the source-specific operator factory.
    private final List<Expression> pushedExpressions; // ESQL expressions for per-file re-translation.
    private final int pushedLimit;
    /**
     * Hint that the data above this source is a STATS aggregation followed by a TopN over a single
     * grouping key. When present, the {@link BlockHash} can prune non-competitive groups during
     * aggregation. Set locally on each node by {@code PushTopNIntoExternalSource}.
     */
    @Nullable
    private final BlockHash.TopNDef pushedTopN;
    /**
     * Flag set by {@code InsertExternalFieldExtraction} when (and only when) a paired
     * {@code ExternalFieldExtractExec} sits downstream to consume deferred-encoded columns. The
     * operator factory keys deferred extraction off this flag — NOT off {@code _rowPosition}
     * presence in the projection, which {@code InjectRowPositionForRecordRef} also produces for
     * plain {@code _file.record_ref} composition with no extract operator (enabling deferred mode there would
     * create a SourceExtractors registry that nothing ever closes).
     */
    private final boolean deferredExtraction;
    /**
     * INITIAL-shaped page for MATCH splits folded from footer stats while AMBIGUOUS splits stay
     * on {@link #splits()} for a scan. Plan-local (not serialized); the local optimizer re-derives
     * it from assigned split stats. Null when there is no hybrid MATCH arm.
     */
    @Nullable
    private final LocalSupplier matchInitialPage;
    /**
     * Coordinator-only — not serialized. Seed listing context plus resume token so a LIMIT query can
     * fetch later pages after the first-page splits have been consumed. {@code null} on the eager
     * path and on a data node.
     */
    @Nullable
    private final ListingContinuation listingContinuation;
    /**
     * Serialized stand-in for {@link #listingContinuation}. The continuation object is coordinator-only
     * and omitted from {@link #writeTo}; this bit survives a copy that serializes the plan so the
     * receiver can fail closed instead of scanning page 1 only.
     */
    private final boolean pagedListing;
    private final PruningConditions pruningConditions;
    /**
     * The columns this scan expands, in a fixed order. Empty when the scan expands nothing.
     * <p>
     * Each is a list of structs, such as {@code items}, under its full name in the file. Its element keeps only the fields
     * the scan reads. Each of those fields is a column of the scan, named by its name in the file, such as {@code items.qty}.
     * The scan has no other column below it. See {@link ExpandedColumns#check}.
     * <p>
     * A reader that expands returns one row per element. A file row whose list is empty or missing gives one row of nulls.
     * So the number of rows a file gives is not its row count.
     */
    private final List<DatasetField> expandedColumns;

    /**
     * Public 13-arg ctor used by {@link #info()} (via constructor reference) and by tree tests.
     * Passes {@code null} for {@code unifiedSchema}; callers that need to carry the Unified schema
     * (e.g. {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation#toPhysicalExec})
     * apply it afterwards via {@link #withUnifiedSchema(ExternalSchema)}.
     */
    public ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        List<ExternalSplit> splits
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            null,
            estimatedRowSize,
            fileList,
            schemaMap,
            null,
            splits
        );
    }

    /**
     * Public ctor used by tree tests and older call sites: the 13-arg shape plus {@code datasetName}
     * and {@code declaredReadSpec}. Delegates with a null hybrid MATCH page; {@link #info()} uses the
     * longer overload so a generic rewrite keeps that page.
     */
    public ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        List<ExternalSplit> splits,
        @Nullable String datasetName,
        DeclaredReadSpec declaredReadSpec
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            estimatedRowSize,
            fileList,
            schemaMap,
            splits,
            datasetName,
            declaredReadSpec,
            null
        );
    }

    /**
     * Longest public ctor: {@link #info()} (via constructor reference) and {@code EsqlNodeSubclassTests}
     * key the required arity off it. Adds {@code matchInitialPage} to the datasetName/declaredReadSpec
     * shape so a DEFAULT-batch {@code transformExpressions} rebuild cannot drop a hybrid MATCH page.
     * {@code pushedTopN}, {@code unifiedSchema}, and {@code pruningConditions} stay defaulted here and
     * ride {@code with*} methods.
     */
    public ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        List<ExternalSplit> splits,
        @Nullable String datasetName,
        DeclaredReadSpec declaredReadSpec,
        @Nullable LocalSupplier matchInitialPage
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            null,
            estimatedRowSize,
            fileList,
            schemaMap,
            null,
            splits,
            datasetName,
            false,
            declaredReadSpec,
            matchInitialPage,
            null,
            false,
            PruningConditions.EMPTY,
            List.of()
        );
    }

    /**
     * Primary constructor that also accepts the transient {@link BlockHash.TopNDef} hint for in-hash TopN pruning
     * and the coordinator-only {@link ExternalSchema} that carries the pre-prune Unified schema. Package-private on purpose
     * so the public, longest constructor (used by tooling and tree tests — {@code EsqlNodeSubclassTests} keys the info()
     * arity off it) remains the {@code matchInitialPage}-carrying one, not this transient-hint shape.
     * Use {@link #withPushedTopN(BlockHash.TopNDef)} and {@link #withUnifiedSchema(ExternalSchema)} from outside the package.
     */
    ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        @Nullable BlockHash.TopNDef pushedTopN,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        @Nullable ExternalSchema unifiedSchema,
        List<ExternalSplit> splits
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            null,
            false,
            DeclaredReadSpec.NONE
        );
    }

    ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        @Nullable BlockHash.TopNDef pushedTopN,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        @Nullable ExternalSchema unifiedSchema,
        List<ExternalSplit> splits,
        @Nullable String datasetName,
        boolean deferredExtraction,
        DeclaredReadSpec declaredReadSpec
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            null
        );
    }

    ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        @Nullable BlockHash.TopNDef pushedTopN,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        @Nullable ExternalSchema unifiedSchema,
        List<ExternalSplit> splits,
        @Nullable String datasetName,
        boolean deferredExtraction,
        DeclaredReadSpec declaredReadSpec,
        @Nullable LocalSupplier matchInitialPage
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            null,
            false,
            PruningConditions.EMPTY,
            List.of()
        );
    }

    ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        List<Expression> pushedExpressions,
        int pushedLimit,
        @Nullable BlockHash.TopNDef pushedTopN,
        Integer estimatedRowSize,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        @Nullable ExternalSchema unifiedSchema,
        List<ExternalSplit> splits,
        @Nullable String datasetName,
        boolean deferredExtraction,
        DeclaredReadSpec declaredReadSpec,
        @Nullable LocalSupplier matchInitialPage,
        @Nullable ListingContinuation listingContinuation,
        boolean pagedListing,
        PruningConditions pruningConditions,
        List<DatasetField> expandedColumns
    ) {
        super(source);
        if (sourcePath == null) {
            throw new IllegalArgumentException("sourcePath must not be null");
        }
        if (sourceType == null) {
            throw new IllegalArgumentException("sourceType must not be null");
        }
        if (attributes == null) {
            throw new IllegalArgumentException("attributes must not be null");
        }
        this.sourcePath = sourcePath;
        this.sourceType = sourceType;
        this.attributes = attributes;
        this.config = config != null ? Map.copyOf(config) : Map.of();
        this.sourceMetadata = sourceMetadata != null ? Map.copyOf(sourceMetadata) : Map.of();
        this.pushedFilter = pushedFilter;
        this.pushedExpressions = pushedExpressions != null ? List.copyOf(pushedExpressions) : List.of();
        this.pushedLimit = pushedLimit;
        this.pushedTopN = pushedTopN;
        this.estimatedRowSize = estimatedRowSize;
        this.fileList = fileList;
        this.schemaMap = schemaMap != null ? schemaMap : Map.of();
        this.unifiedSchema = unifiedSchema;
        this.splits = splits != null ? List.copyOf(splits) : List.of();
        this.datasetName = datasetName;
        this.deferredExtraction = deferredExtraction;
        this.declaredReadSpec = declaredReadSpec != null ? declaredReadSpec : DeclaredReadSpec.NONE;
        this.matchInitialPage = matchInitialPage;
        this.listingContinuation = listingContinuation;
        this.pagedListing = pagedListing || listingContinuation != null;
        this.pruningConditions = Objects.requireNonNull(pruningConditions);
        this.expandedColumns = List.copyOf(expandedColumns);
        ExpandedColumns.check(this.expandedColumns, attributes, this.declaredReadSpec.renames());
        // Each refuses a planner mistake, whichever rule ran first. A scan that expands gives the reader no filter on the
        // column or an element field, nor a filter without its expressions, which cannot then be checked. It answers nothing
        // from footer statistics, which count file rows, not elements, and reads no column late.
        ExpandedColumns.checkNoFilterOnExpanded(this.expandedColumns, this.pushedExpressions, this.declaredReadSpec.renames());
        if (this.expandedColumns.isEmpty() == false && pushedFilter != null && this.pushedExpressions.isEmpty()) {
            throw new IllegalStateException(
                "a scan that expands " + expandedColumnNames() + " cannot give the reader a filter without its expressions"
            );
        }
        if (this.expandedColumns.isEmpty() == false && answersFromFileStatistics(matchInitialPage, listingContinuation)) {
            throw new IllegalStateException("a scan that expands " + expandedColumnNames() + " cannot answer from file statistics");
        }
        if (this.expandedColumns.isEmpty() == false && deferredExtraction) {
            throw new IllegalStateException("a scan that expands " + expandedColumnNames() + " cannot read a column late");
        }
    }

    /**
     * Convenience ctor (no splits/fileList/schema). Use {@link #withFileList(FileList)},
     * {@link #withSplits(List)}, and the other {@code with*} builders to attach the build-time and
     * pushdown state. Primarily for tests.
     */
    public ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Object pushedFilter,
        Integer estimatedRowSize
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            List.of(),
            FormatReader.NO_LIMIT,
            estimatedRowSize,
            null,
            Map.of(),
            List.of()
        );
    }

    /** Convenience ctor with no pushed filter; see {@link #ExternalSourceExec(Source, String, String, List, Map, Map, Object, Integer)}. */
    public ExternalSourceExec(
        Source source,
        String sourcePath,
        String sourceType,
        List<Attribute> attributes,
        Map<String, Object> config,
        Map<String, Object> sourceMetadata,
        Integer estimatedRowSize
    ) {
        this(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            null,
            List.of(),
            FormatReader.NO_LIMIT,
            estimatedRowSize,
            null,
            Map.of(),
            List.of()
        );
    }

    private static ExternalSourceExec readFrom(StreamInput in) throws IOException {
        var source = Source.readFrom((PlanStreamInput) in);
        String sourcePath = in.readString();
        String sourceType = in.readString();
        var attributes = in.readNamedWriteableCollectionAsList(Attribute.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> config = (Map<String, Object>) in.readGenericValue();
        @SuppressWarnings("unchecked")
        Map<String, Object> sourceMetadata = (Map<String, Object>) in.readGenericValue();
        Integer estimatedRowSize = in.readOptionalVInt();
        List<ExternalSplit> splits = in.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_SPLITS)
            ? in.readNamedWriteableCollectionAsList(ExternalSplit.class)
            : List.of();
        String datasetName = in.getTransportVersion().supports(ESQL_EXTERNAL_DATASET_NAME) ? in.readOptionalString() : null;
        DeclaredReadSpec declaredReadSpec = in.getTransportVersion().supports(DATASET_DECLARED_SCHEMA)
            ? DeclaredReadSpec.readFrom(in)
            : DeclaredReadSpec.NONE;
        boolean pagedListing = in.getTransportVersion().supports(ESQL_EXTERNAL_PAGED_LISTING) && in.readBoolean();
        PruningConditions pruningConditions = in.getTransportVersion().supports(ESQL_SOURCE_PRUNING_CONDITIONS)
            ? PruningConditions.readFrom(in)
            : PruningConditions.EMPTY;

        ExternalSourceExec exec = new ExternalSourceExec(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            null,
            List.of(),
            FormatReader.NO_LIMIT,
            null,
            estimatedRowSize,
            null,
            Map.of(),
            null,
            splits,
            datasetName,
            false,
            declaredReadSpec,
            null,
            null,
            pagedListing,
            pruningConditions,
            List.of()
        );
        return exec;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (rowsAreElements()) {
            // The wire format has no slot for the columns to expand. The receiving node would read one row per file row.
            throw new IllegalStateException("a scan that expands " + expandedColumnNames() + " cannot be sent to another node");
        }
        Source.EMPTY.writeTo(out);
        out.writeString(sourcePath);
        out.writeString(sourceType);
        out.writeNamedWriteableCollection(attributes);
        // Encrypted secrets in _datasource ride to data nodes that support the carrier; strip them for
        // older targets, which cannot deserialize the carrier and revert to prior behavior.
        out.writeGenericValue(
            out.getTransportVersion().supports(DATA_SOURCE_ENCRYPTED_DATA) ? config : ExternalSourceResolver.planConfig(config)
        );
        out.writeGenericValue(sourceMetadata);
        out.writeOptionalVInt(estimatedRowSize);
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_SPLITS)) {
            out.writeNamedWriteableCollection(splits);
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_DATASET_NAME)) {
            out.writeOptionalString(datasetName);
        }
        if (out.getTransportVersion().supports(DATASET_DECLARED_SCHEMA)) {
            declaredReadSpec.writeTo(out);
        } else if (declaredReadSpec.isEmpty() == false) {
            // Silently dropping a non-empty spec toward an older data node would return wrong rows (physical names,
            // unparsed dates). Reject loudly instead — mirrors PutDatasetAction's older-master reject.
            throw new IllegalArgumentException(
                "declared dataset read-instructions are not supported on all nodes in the cluster; retry after the upgrade"
            );
        }
        boolean paged = pagedListing || listingContinuation != null;
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_PAGED_LISTING)) {
            out.writeBoolean(paged);
        } else if (paged) {
            throw new IllegalArgumentException("paged listing is not supported on all nodes in the cluster; retry after the upgrade");
        }
        if (out.getTransportVersion().supports(ESQL_SOURCE_PRUNING_CONDITIONS)) {
            pruningConditions.writeTo(out);
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String sourcePath() {
        return sourcePath;
    }

    public String sourceType() {
        return sourceType;
    }

    @Override
    public List<Attribute> output() {
        return attributes;
    }

    public Map<String, Object> config() {
        return config;
    }

    public Map<String, Object> sourceMetadata() {
        return sourceMetadata;
    }

    /**
     * Names of the Hive-partition (path-derived) columns, read from the serialized stamp in
     * {@link #sourceMetadata()} — never from {@link #fileList()}, so the answer is correct on any node (the
     * fileList is {@code UNRESOLVED} on a data node). Empty when the source is not partitioned. This is the
     * single chokepoint every node-agnostic consumer uses to recognize path-derived columns.
     */
    public Set<String> partitionColumnNames() {
        return SourceStatisticsSerializer.partitionColumnNames(sourceMetadata);
    }

    /**
     * The subset of {@code candidates} that at least one file read by this exec stores at a type other than the
     * query's, i.e. columns whose values a reconciliation cast ({@code union_by_name} widening) produces
     * <em>above</em> the reader, in {@code SchemaAdaptingIterator}. A reader sees such a column at the file's
     * type, so any predicate it is handed on it is at best a hint, never an exact answer; the filter pushdown
     * rule keeps those conjuncts in the {@code FilterExec} on top of pushing them.
     * <p>
     * Decided per node from the splits stamped on this exec: each {@link FileSplit#readSchema()} carries the
     * file's own (declared-overlaid, logical-named) column types, while {@link #output()} carries the query's
     * reconciled types -- the same by-name comparison {@code ColumnMapping.alignToQuery} casts on at read
     * time. Falls back to the coordinator-only {@link #schemaMap()} when no split carries a read schema (the
     * zero-split multi-file read; also what a data node sees when an older coordinator sent splits without a
     * read schema -- its {@code schemaMap} is empty, so nothing is held back, as before). When only some splits
     * carry a read schema, an unstamped file's types are unknown on this node (the coordinator stamps from the
     * same {@code schemaMap} entry it lacks), so it might be cast and every candidate in {@link #output()} is reported.
     * A column a file lacks altogether is null-filled, not cast, and is not reported. Declared types and
     * {@code first_file_wins} pins put the planner type on the read schema and coerce inside the reader, so they
     * never show up here.
     */
    public Set<String> reconciliationCastColumnNames(Set<String> candidates) {
        if (candidates.isEmpty() || (splits.isEmpty() && schemaMap.isEmpty())) {
            return Set.of();
        }
        Map<String, DataType> queryTypes = Maps.newHashMapWithExpectedSize(candidates.size());
        for (Attribute attribute : attributes) {
            if (candidates.contains(attribute.name())) {
                queryTypes.put(attribute.name(), attribute.dataType());
            }
        }
        if (queryTypes.isEmpty()) {
            return Set.of();
        }
        Set<String> cast = new HashSet<>();
        ReadSchemaStamps stamps = new ReadSchemaStamps();
        collectCastColumnsFromSplits(splits, queryTypes, cast, stamps);
        if (stamps.stamped == false) {
            for (SchemaReconciliation.FileSchemaInfo info : schemaMap.values()) {
                collectCastColumns(info.fileSchema().attributes(), queryTypes, cast);
            }
        } else if (stamps.unstamped) {
            return Set.copyOf(queryTypes.keySet());
        }
        return cast;
    }

    /** Whether any split leaf walked carried a read schema, and whether any lacked one. */
    private static final class ReadSchemaStamps {
        private boolean stamped;
        private boolean unstamped;
    }

    /** Walks the splits, through any (possibly nested) {@link CoalescedSplit}, recording on {@code stamps} what it saw. */
    private static void collectCastColumnsFromSplits(
        List<ExternalSplit> splits,
        Map<String, DataType> queryTypes,
        Set<String> cast,
        ReadSchemaStamps stamps
    ) {
        for (ExternalSplit split : splits) {
            if (split instanceof CoalescedSplit coalesced) {
                collectCastColumnsFromSplits(coalesced.children(), queryTypes, cast, stamps);
            } else if (split instanceof FileSplit fileSplit && fileSplit.readSchema() != null) {
                stamps.stamped = true;
                collectCastColumns(fileSplit.readSchema(), queryTypes, cast);
            } else {
                stamps.unstamped = true;
            }
        }
    }

    private static void collectCastColumns(List<DatasetField> fileSchema, Map<String, DataType> queryTypes, Set<String> cast) {
        for (DatasetField fileAttribute : fileSchema) {
            DataType queryType = queryTypes.get(fileAttribute.name());
            if (queryType != null && queryType != fileAttribute.dataType()) {
                cast.add(fileAttribute.name());
            }
        }
    }

    /**
     * The effective per-source statistics for this exec, resolved from the typed per-split
     * {@link org.elasticsearch.xpack.esql.datasources.spi.SplitStats} carried on {@link #splits()} when
     * available, falling back to the whole-file / anchor-file stats embedded in {@link #sourceMetadata()}
     * (the legacy flat {@code _stats.*} map). Returns {@code null} when no complete stats are available
     * (e.g. a multi-file glob marked {@code _stats.partial}, or a split missing stats).
     * <p>
     * Centralizes the {@code SplitStats.resolveEffectiveStats(splits(), sourceMetadata())} call so the
     * optimizer's push rules read statistics through one typed accessor on the plan node rather than each
     * re-deriving them from the flat map. This is the read-side seam for migrating stats off the flat map.
     */
    @Nullable
    public org.elasticsearch.xpack.esql.datasources.spi.SplitStats effectiveSplitStats() {
        return SplitStats.resolveEffectiveStats(splits, sourceMetadata);
    }

    /**
     * The whole-file / anchor-file statistics parsed from {@link #sourceMetadata()}'s flat {@code _stats.*}
     * keys, or {@code null} when the map carries none. Distinct from {@link #effectiveSplitStats()} in that
     * it ignores per-split stats: callers use it only in the degenerate single-/no-split branch where the
     * split itself carries no typed stats. Centralizes the {@code SplitStats.of(sourceMetadata())} read.
     */
    @Nullable
    public org.elasticsearch.xpack.esql.datasources.spi.SplitStats sourceMetadataStats() {
        return SplitStats.of(sourceMetadata);
    }

    public Object pushedFilter() {
        return pushedFilter;
    }

    public List<Expression> pushedExpressions() {
        return pushedExpressions;
    }

    public int pushedLimit() {
        return pushedLimit;
    }

    /**
     * INITIAL-shaped MATCH page from hybrid STATS fold, or {@code null} when every remaining
     * split is scanned. Plan-local; see the field Javadoc.
     */
    @Nullable
    public LocalSupplier matchInitialPage() {
        return matchInitialPage;
    }

    /**
     * True when splits are answered from footer statistics rather than read: through {@link #matchInitialPage()}, or through
     * the paged fold of {@link ListingContinuation#pagedStatsFoldSpec()}.
     */
    public boolean answersFromFileStatistics() {
        return answersFromFileStatistics(matchInitialPage, listingContinuation);
    }

    private static boolean answersFromFileStatistics(
        @Nullable LocalSupplier matchInitialPage,
        @Nullable ListingContinuation listingContinuation
    ) {
        return matchInitialPage != null || (listingContinuation != null && listingContinuation.pagedStatsFoldSpec() != null);
    }

    /**
     * Returns a copy carrying an INITIAL MATCH page for hybrid STATS. See {@link #matchInitialPage()}.
     */
    public ExternalSourceExec withMatchInitialPage(LocalSupplier newMatchInitialPage) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            newMatchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    public Integer estimatedRowSize() {
        return estimatedRowSize;
    }

    public FileList fileList() {
        return fileList;
    }

    public Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap() {
        return schemaMap;
    }

    @Nullable
    public ExternalSchema unifiedSchema() {
        return unifiedSchema;
    }

    public List<ExternalSplit> splits() {
        return splits;
    }

    public ExternalSourceExec withSplits(List<ExternalSplit> newSplits) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            newSplits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * Returns a copy carrying the given (coordinator-resolved) {@link FileList}. {@code fileList} is
     * build-time state copied from {@code ExternalRelation}; it is read off the exec by split
     * discovery and {@code planExternalSource} and is never serialized. See the class Javadoc.
     */
    public ExternalSourceExec withFileList(FileList newFileList) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            newFileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * Returns a copy with {@link #schemaMap()} replaced. Once splits have been copied, the coordinator
     * drops the listing map; per-split {@code readSchema} and {@code columnMapping} already carry what
     * the read needs. An empty map here is not an exhaustive prune — {@link #splits()} is unchanged.
     */
    public ExternalSourceExec withSchemaMap(Map<StoragePath, SchemaReconciliation.FileSchemaInfo> newSchemaMap) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            newSchemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    @Nullable
    public ListingContinuation listingContinuation() {
        return listingContinuation;
    }

    /**
     * Whether this exec was planned with a paged listing. True whenever a continuation is attached,
     * and still true after {@link #writeTo} dropped that continuation.
     */
    public boolean pagedListing() {
        return pagedListing;
    }

    /**
     * Returns a copy with the serialized paged-listing flag. Does not clear an existing flag.
     */
    public ExternalSourceExec withPagedListing(boolean newPagedListing) {
        if (pagedListing == (pagedListing || newPagedListing)) {
            return this;
        }
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing || newPagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * Returns a copy carrying a listing continuation. Coordinator-only; omitted from {@link #writeTo}
     * and left {@code null} by {@link #readFrom}. {@link #pagedListing()} is serialized so a copied
     * request cannot silently become a page-1-only scan. Copied by the other {@code with*} methods
     * so a later pushdown rewrite does not drop it.
     */
    public ExternalSourceExec withListingContinuation(@Nullable ListingContinuation newListingContinuation) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            newListingContinuation,
            pagedListing || newListingContinuation != null,
            pruningConditions,
            expandedColumns
        );
    }

    /** Returns a copy with both {@code listingContinuation} and {@code pagedListing} cleared. */
    public ExternalSourceExec withoutPagedListing() {
        if (listingContinuation == null && pagedListing == false) {
            return this;
        }
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            null,
            false,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * A copy with {@code newFilter} and no expressions, so a filter never keeps the expressions of the one it replaces. To
     * keep the expressions it was built from, use {@link #withPushedFilterAndExpressions}.
     */
    public ExternalSourceExec withPushedFilter(Object newFilter) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            newFilter,
            List.of(),
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    public ExternalSourceExec withPushedFilterAndExpressions(Object newFilter, List<Expression> newPushedExpressions) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            newFilter,
            newPushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    public ExternalSourceExec withPushedLimit(int newLimit) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            newLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * Returns a copy of this source with the given output attributes. {@code InsertExternalFieldExtraction} uses it to narrow
     * the projection to the sort keys and predicate columns, and to add the synthetic {@code _rowPosition} column that the
     * paired {@link ExternalFieldExtractExec} reads.
     * <p>
     * The other fields are kept, including the pushed filter, the pushed limit, the splits and the source path. The columns
     * to expand are the exception: each keeps only the element fields that still have a column in {@code newAttributes}. For
     * example, dropping the column {@code items.qty} drops {@code qty} from {@code items}. Adding the column back in a later
     * call is refused, since {@code items} no longer has that field.
     * <p>
     * The copy is refused when {@code newAttributes} names a column to expand itself, such as {@code items}, or a column below
     * it that is not one of its fields, such as {@code items.sku} when {@code items} has only {@code qty}. The new
     * attributes are not validated against the reader's schema. The caller, an optimizer rule, makes sure they are a valid
     * subset plus {@code _rowPosition}. Serialization is unaffected because the attributes are already part of the wire
     * format.
     */
    public ExternalSourceExec withAttributes(List<Attribute> newAttributes) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            newAttributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            ExpandedColumns.narrowTo(expandedColumns, newAttributes, declaredReadSpec.renames())
        );
    }

    /**
     * Returns a copy of this source annotated with the given Top-N grouping hint. See {@link #pushedTopN()}.
     */
    public ExternalSourceExec withPushedTopN(@Nullable BlockHash.TopNDef newPushedTopN) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            newPushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * The Top-N grouping hint set by {@code PushTopNIntoExternalSource}, or {@code null} if no Top-N pruning
     * should be performed during hash aggregation. This is a transient local-execution hint; it is never
     * serialized and is re-derived independently on each node.
     */
    @Nullable
    public BlockHash.TopNDef pushedTopN() {
        return pushedTopN;
    }

    /**
     * Returns a copy of this source carrying the given pre-prune Unified schema. See {@link #unifiedSchema()}.
     * Applied by {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation#toPhysicalExec()} after
     * construction so the Unified schema does not appear in {@link #info()} (which would let the optimizer's
     * attribute-rewriting rules prune it along with {@code attributes}).
     */
    public ExternalSourceExec withUnifiedSchema(@Nullable ExternalSchema newUnifiedSchema) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            newUnifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * Registered dataset identifier carried from {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation},
     * or {@code null} if this exec reads a path rather than a dataset. See
     * {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation#datasetName()}.
     */
    @Nullable
    public String datasetName() {
        return datasetName;
    }

    /**
     * Whether a paired {@code ExternalFieldExtractExec} sits downstream consuming deferred-encoded
     * columns. See the field Javadoc for why this is its own signal rather than inferred from the
     * projection.
     */
    public boolean deferredExtraction() {
        return deferredExtraction;
    }

    /** Returns a copy of this source flagged for deferred extraction. See {@link #deferredExtraction()}. */
    public ExternalSourceExec withDeferredExtraction() {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            true,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * Returns a copy of this source carrying the given dataset name. Applied by
     * {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation#toPhysicalExec()} after
     * construction; {@code datasetName} also flows through {@link #info()} so node-reflection
     * reconstruction preserves it.
     */
    public ExternalSourceExec withDatasetName(@Nullable String newDatasetName) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            newDatasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    /**
     * The declared read-instructions (renames, per-column date formats), or {@link DeclaredReadSpec#NONE}. Consumed on the data
     * node by {@code FileSourceFactory} (physicalization) and the pushdown rules; see the field Javadoc.
     */
    public DeclaredReadSpec declaredReadSpec() {
        return declaredReadSpec;
    }

    /**
     * Returns a copy of this source carrying the given declared read-instructions. Applied by
     * {@link org.elasticsearch.xpack.esql.plan.logical.ExternalRelation#toPhysicalExec()} after construction;
     * {@code declaredReadSpec} also flows through {@link #info()} so node-reflection reconstruction preserves it.
     */
    public ExternalSourceExec withDeclaredReadSpec(DeclaredReadSpec newDeclaredReadSpec) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            newDeclaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    @Override
    public PruningConditions pruningConditionsHolder() {
        return pruningConditions;
    }

    @Override
    public ExternalSourceExec withPruningConditions(List<Expression> conditions) {
        PruningConditions next = pruningConditions.append(conditions);
        if (next == pruningConditions) {
            return this;
        }
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            next,
            expandedColumns
        );
    }

    /** The columns this scan expands. Never {@code null}; empty when the scan expands nothing. */
    public List<DatasetField> expandedColumns() {
        return expandedColumns;
    }

    /**
     * True when this scan gives one row per element of a list it expands, not one row per file row. A rule that counts rows,
     * reads them from file statistics or reads columns by file row asks this first.
     */
    public boolean rowsAreElements() {
        return ExpandedColumns.rowsAreElements(expandedColumns);
    }

    private List<String> expandedColumnNames() {
        return expandedColumns.stream().map(DatasetField::name).toList();
    }

    /**
     * True when the column's name in the file is a column this scan expands, or is below one, such as {@code items} or
     * {@code items.qty} under {@code items}. The scan returns neither as the file holds it. See
     * {@link ExpandedColumns#isExpandedOrBelow}.
     */
    public boolean isExpandedColumnOrBelow(String columnName) {
        return ExpandedColumns.isExpandedOrBelow(expandedColumns, columnName, declaredReadSpec.renames());
    }

    /** A copy of this scan that expands {@code newExpandedColumns}. The constructor checks them against the scan. */
    public ExternalSourceExec withExpandedColumns(List<DatasetField> newExpandedColumns) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            newExpandedColumns
        );
    }

    @Override
    public PhysicalPlan estimateRowSize(EstimatesRowSize.State state) {
        int size = state.consumeAllFields(false);
        state.add(false, attributes);
        return Objects.equals(this.estimatedRowSize, size) ? this : withEstimatedRowSize(size);
    }

    protected ExternalSourceExec withEstimatedRowSize(Integer newEstimatedRowSize) {
        return new ExternalSourceExec(
            source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            newEstimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            listingContinuation,
            pagedListing,
            pruningConditions,
            expandedColumns
        );
    }

    @Override
    protected NodeInfo<? extends PhysicalPlan> info() {
        // pushedTopN: excluded — transient local-execution hint; including it would break the
        // node-reflection invariant in EsqlNodeSubclassTests#testInfoParameters. Preserved via
        // explicit with* methods; rendered in nodeString() for debuggability.
        // unifiedSchema: also excluded — the optimizer's attribute-rewriting rules walk every arg
        // in info() and would prune the Unified schema along with `attributes`, defeating its
        // whole purpose. Preserved through with* methods which carry it explicitly.
        // datasetName: INCLUDED — it is a plain String (attribute rewriting cannot prune it); a 9.5
        // data node reads it to compose _index during a rolling upgrade, and an older data node
        // rebinds config and sourcePath from the definition it names. Excluding it would drop the slot
        // whenever a generic rule reconstructs this node via node reflection. _name itself is folded on the logical relation by
        // MaterializeRelationClassAndName, and _index is a null constant here.
        // Mirrors ExternalRelation#info.
        // declaredReadSpec: INCLUDED for the same reason — it carries no Attributes (attribute
        // rewriting cannot prune it) and holds the declared renames; the renames used
        // to ride the reflected `config` map, so dropping them on a generic reflection rebuild
        // would be a silent regression. Mirrors datasetName.
        // deferredExtraction: excluded — transient local-execution signal like pushedTopN, set by
        // InsertExternalFieldExtraction after every reflection-driven rewrite has run; preserved
        // via withDeferredExtraction().
        // matchInitialPage: INCLUDED — PushStatsToExternalSource writes it during the looping DEFAULT
        // batch (unlike pushedTopN / deferredExtraction, which are set after that batch). A later
        // transformExpressions rebuild would otherwise drop MATCH rows from COUNT. Not an Attribute,
        // so expression rewriting leaves the page alone. Mirrors pushedFilter.
        // pruningConditions: excluded from NodeInfo properties (15-arg NodeCtor15 cap is already saturated
        // by matchInitialPage; adding a 16th arg would either bloat NodeInfo or leak planner state into
        // datasources.spi.DeclaredReadSpec) and preserved via the closure's withPruningConditions(...),
        // matching listingContinuation. PruningConditions stays opaque to Expression/Attribute traversals.
        // expandedColumns: also excluded and preserved. The rebuild narrows it to the rebuilt attributes, as withAttributes does.
        return NodeInfo.create(
            this,
            (src, path, type, attrs, cfg, meta, filter, exprs, limit, size, files, schemas, splitList, ds, spec, page) -> {
                ExternalSourceExec rebuilt = new ExternalSourceExec(
                    src,
                    path,
                    type,
                    attrs,
                    cfg,
                    meta,
                    filter,
                    exprs,
                    limit,
                    size,
                    files,
                    schemas,
                    splitList,
                    ds,
                    spec,
                    page
                ).withListingContinuation(listingContinuation).withPruningConditions(pruningConditions.conditions());
                return rebuilt.withExpandedColumns(ExpandedColumns.narrowTo(expandedColumns, attrs, rebuilt.declaredReadSpec().renames()));
            },
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            estimatedRowSize,
            fileList,
            schemaMap,
            splits,
            datasetName,
            declaredReadSpec,
            matchInitialPage
        );
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            pushedFilter,
            pushedExpressions,
            pushedLimit,
            pushedTopN,
            estimatedRowSize,
            fileList,
            schemaMap,
            unifiedSchema,
            splits,
            datasetName,
            deferredExtraction,
            declaredReadSpec,
            matchInitialPage,
            pruningConditions,
            expandedColumns
        );
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        ExternalSourceExec other = (ExternalSourceExec) obj;
        return Objects.equals(sourcePath, other.sourcePath)
            && Objects.equals(sourceType, other.sourceType)
            && Objects.equals(attributes, other.attributes)
            && Objects.equals(config, other.config)
            && Objects.equals(sourceMetadata, other.sourceMetadata)
            && Objects.equals(pushedFilter, other.pushedFilter)
            && Objects.equals(pushedExpressions, other.pushedExpressions)
            && pushedLimit == other.pushedLimit
            && Objects.equals(pushedTopN, other.pushedTopN)
            && Objects.equals(estimatedRowSize, other.estimatedRowSize)
            && Objects.equals(fileList, other.fileList)
            && Objects.equals(schemaMap, other.schemaMap)
            && Objects.equals(unifiedSchema, other.unifiedSchema)
            && Objects.equals(splits, other.splits)
            && Objects.equals(datasetName, other.datasetName)
            && deferredExtraction == other.deferredExtraction
            && Objects.equals(declaredReadSpec, other.declaredReadSpec)
            && Objects.equals(matchInitialPage, other.matchInitialPage)
            && listingContinuation == other.listingContinuation
            && pagedListing == other.pagedListing
            && Objects.equals(pruningConditions, other.pruningConditions)
            && Objects.equals(expandedColumns, other.expandedColumns);
    }

    @Override
    public List<Object> nodeProperties() {
        // config and sourceMetadata may carry SecureString (dataset path) or plaintext String
        // (a source read by path) secrets. Keep them out of EXPLAIN /
        // debug-log output.
        return List.of(sourcePath, sourceType, attributes);
    }

    @Override
    public Object jsonPropertyValue(Object property) {
        // The same as nodeString shows: the plan JSON must not reveal the bucket and prefix either
        return sourcePath.equals(property) ? StoragePath.objectName(sourcePath) : property;
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        // sourcePath is an external storage location — only the object name (last path segment) is
        // included; bucket, prefix, and full URI are always omitted. pushedFilter is a predicate the
        // caller wrote themselves — redact under anonymization only.
        // sourceType is a low-cardinality format enum, never redacted.
        sb.append(nodeName())
            .append("[")
            .append(mapper.location(StoragePath.objectName(sourcePath)))
            .append("][")
            .append(sourceType)
            .append("]");
        if (pushedFilter != null) {
            sb.append("[filter=").append(mapper.opaque(String.valueOf(pushedFilter))).append("]");
        }
        if (pushedLimit != FormatReader.NO_LIMIT) {
            sb.append("[limit=").append(pushedLimit).append("]");
        }
        if (pushedTopN != null) {
            sb.append("[topN=keys:").append(pushedTopN.sortKeys().size()).append(",limit:").append(pushedTopN.limit()).append("]");
        }
        if (splits.isEmpty() == false) {
            sb.append("[splits=").append(splits.size()).append("]");
        }
        if (matchInitialPage != null) {
            sb.append("[matchInitial]");
        }
        if (listingContinuation != null && listingContinuation.pagedStatsFoldSpec() != null) {
            sb.append("[pagedStatsFold]");
        }
        if (datasetName != null) {
            sb.append("[dataset=").append(mapper.location(datasetName)).append("]");
        }
        if (pruningConditions.isEmpty() == false) {
            sb.append("[pruning=").append(mapper.opaque(pruningConditions.toString())).append("]");
        }
        for (DatasetField expanded : expandedColumns) {
            sb.append("[expand=").append(mapper.column(expanded.name())).append("]");
        }
        NodeUtils.toString(sb, attributes, format, mapper);
    }

}
