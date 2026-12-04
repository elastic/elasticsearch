/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.EnrichResolution;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.analysis.PlanSize;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.analysis.Verifier;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.enrich.ResolvedEnrichPolicy;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionRegistry;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.inference.InferenceResolution;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.inference.ResolvedInference;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.AlignMergeBranches;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LinkedIndexPattern;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewSubquery;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.view.ViewBoundaryPreservation;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.groupingBy;
import static junit.framework.Assert.assertTrue;
import static org.elasticsearch.test.ESTestCase.expectThrows;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_IP_LOCATION_RESOLUTION;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.toQueryParams;
import static org.elasticsearch.xpack.esql.plan.QuerySettings.UNMAPPED_FIELDS;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Helper for testing all things related to {@link Analyzer#analyze}.
 * <ul>
 *     <li>{@link #query} for successful analysis
 *     <li>{@link #error} for analysis errors
 *     <li>{@link #buildAnalyzer} for building {@link Analyzer} for advanced usage
 *     <li>{@link #buildContext} for building an {@link AnalyzerContext} for
 *         even more advanced usage
 * </ul>
 */
public class TestAnalyzer {
    private Configuration configuration = EsqlTestUtils.TEST_CFG;
    private EsqlFunctionRegistry functionRegistry = EsqlTestUtils.TEST_FUNCTION_REGISTRY;
    private AnalysisRegistry analysisRegistry = EsqlTestUtils.TEST_ANALYSIS_REGISTRY;

    private final Map<IndexPattern, IndexResolution> indexResolutions = new HashMap<>();
    private final Map<String, IndexResolution> lookupResolution = new HashMap<>();
    private final Map<LinkedIndexPattern, IndexResolution> lenientResolution = new HashMap<>();
    private final EnrichResolution enrichResolution = new EnrichResolution();
    // EnrichResolution is keyed by the Source of the specific ENRICH occurrence it resolves, but addEnrichPolicy/addEnrichError
    // are called before the query is parsed (builder pattern), so a Source isn't available yet. Registrations are queued here
    // by policy name + mode and matched against the actual Enrich occurrences once the plan is known, see resolveEnrichResolution.
    private final List<PendingEnrich> pendingEnrichResolutions = new ArrayList<>();

    private record PendingEnrich(String policyName, Enrich.Mode mode, ResolvedEnrichPolicy resolved, String error) {}

    private final InferenceResolution.Builder inferenceResolution = InferenceResolution.builder();
    private UnmappedResolution unmappedResolution = UNMAPPED_FIELDS.defaultValue();
    private boolean wildcardsMatchDatasets = QuerySettings.WILDCARDS_MATCH_DATASETS.defaultValue();
    private TimestampBounds timestampBounds;
    /** {@code null} (the default) analyzes without project metadata, which skips the checks that need it, like the one for data streams. */
    @Nullable
    private ProjectMetadata projectMetadata;
    private Supplier<TransportVersion> minimumTransportVersion = TransportVersionUtils::randomCompatibleVersion;
    private ExternalSourceResolution externalSourceResolution = ExternalSourceResolution.EMPTY;
    private boolean stripErrorPrefix;
    private Map<String, String> views = new LinkedHashMap<>();
    /** Per-view SET settings, populated when the view definitions are parsed; mirrors ViewResolver's collection. */
    private final Map<String, ViewQuerySettings> viewSettings = new HashMap<>();
    private EsqlFlags flags = EsqlFlags.DEFAULTS;

    TestAnalyzer() {}

    /**
     * Set the {@link Configuration} used for the query.
     */
    public TestAnalyzer configuration(Configuration configuration) {
        this.configuration = configuration;
        return this;
    }

    protected Configuration configuration() {
        return configuration;
    }

    /**
     * Set the cluster-level {@link EsqlFlags}, for example to lower a query-wide limit the analyzer enforces.
     */
    public TestAnalyzer flags(EsqlFlags flags) {
        this.flags = flags;
        return this;
    }

    /**
     * Set the {@link EsqlFunctionRegistry} use to resolve functions.
     */
    public TestAnalyzer functionRegistry(EsqlFunctionRegistry functionRegistry) {
        this.functionRegistry = functionRegistry;
        return this;
    }

    /**
     * Set the {@link AnalysisRegistry} used to resolve analyzer names during verification.
     * Defaults to {@link EsqlTestUtils#TEST_ANALYSIS_REGISTRY} (prebuilt analyzers only).
     */
    public TestAnalyzer analysisRegistry(AnalysisRegistry analysisRegistry) {
        this.analysisRegistry = analysisRegistry;
        return this;
    }

    /**
     * Add an index to the query.
     */
    public TestAnalyzer addIndex(String pattern, IndexResolution resolution) {
        this.indexResolutions.put(new IndexPattern(Source.EMPTY, pattern), resolution);
        return this;
    }

    /**
     * Add an index to the query.
     */
    public TestAnalyzer addIndex(IndexResolution resolution) {
        return addIndex(resolution.get().name(), resolution);
    }

    /**
     * Add an index to the query.
     */
    public TestAnalyzer addIndex(EsIndex index) {
        return addIndex(IndexResolution.valid(index));
    }

    /**
     * Add a lenient (CPS shadow) resolution entry. The {@code ResolveViewShadow} analyzer rule
     * looks up entries in {@link AnalyzerContext#linkedResolution()} by the shadow's full
     * {@code IndexPattern} (view name + applicable exclusions), so the same view referenced
     * with different exclusion lists can be wired to different results.
     */
    public TestAnalyzer addLenientResolution(LinkedIndexPattern indexPattern, IndexResolution resolution) {
        this.lenientResolution.put(indexPattern, resolution);
        return this;
    }

    /**
     * Convenience overload of {@link #addLenientResolution(LinkedIndexPattern, IndexResolution)} for the
     * common no-exclusion case: keys the entry by an {@link IndexPattern} built from
     * {@code esIndex.name()} (which the test should match the local view name).
     * <p>
     * The shadow rules treat a resolution with no resolved indices as no-match, so a matched
     * fixture's {@code EsIndex} must carry {@code indexProperties} (build it with the 3-arg
     * {@code EsIndexGenerator.esIndex(name, mapping, indexNameWithModes)}); otherwise the shadow
     * is stripped instead of resolved.
     */
    public TestAnalyzer addLenientResolution(EsIndex esIndex) {
        return addLenientResolution(
            new LinkedIndexPattern(LinkedIndexPattern.Kind.OPTIONAL, new IndexPattern(Source.EMPTY, esIndex.name())),
            IndexResolution.valid(esIndex)
        );
    }

    /**
     * Adds an index with empty resolution (used for pruned subqueries).
     */
    public TestAnalyzer addRemoteMissingIndex() {
        addIndex("remote:missingIndex", IndexResolution.EMPTY_SUBQUERY);
        return this;
    }

    /**
     * Adds an index with empty mapping, indexNameWithModes, originalIndices and concreteIndices.
     */
    public TestAnalyzer addEmptyIndex() {
        addIndex("empty_index", IndexResolution.empty("empty_index"));
        return this;
    }

    /**
     * Adds an index with empty mapping but valid indexNameWithModes, originalIndices and concreteIndices.
     */
    public TestAnalyzer addNoFieldsIndex() {
        String noFieldsIndexName = "no_fields_index";
        EsIndex noFieldsIndex = new EsIndex(
            noFieldsIndexName,
            Map.of(),
            Map.of(noFieldsIndexName, new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of("", List.of(noFieldsIndexName)),
            Map.of("", List.of(noFieldsIndexName))
        );
        addIndex(noFieldsIndexName, IndexResolution.valid(noFieldsIndex));
        return this;
    }

    /**
     * Adds an index resolution by loading the mapping from a resource file.
     */
    public TestAnalyzer addIndex(String name, String mappingFile) {
        return addIndex(name, mappingFile, IndexMode.STANDARD);
    }

    /**
     * Adds an index resolution by loading the mapping from a resource file.
     */
    public TestAnalyzer addIndex(String name, String mappingFile, IndexMode indexMode) {
        return addIndex(name, loadMapping(mappingFile, name, indexMode));
    }

    /**
     * Adds our traditional "employees" index.
     */
    public TestAnalyzer addEmployees() {
        return addEmployees("employees");
    }

    /**
     * Add our traditional "employees" index with a custom name.
     */
    public TestAnalyzer addEmployees(String name) {
        return addIndex(name, "mapping-basic.json");
    }

    /**
     * Adds the languages index.
     */
    public TestAnalyzer addLanguages() {
        return addIndex("languages", "mapping-languages.json");
    }

    /**
     * Adds the languages_lookup lookup index.
     */
    public TestAnalyzer addLanguagesLookup() {
        return addLookupIndex("languages_lookup", "mapping-languages.json");
    }

    /**
     * Adds the sample_data index.
     */
    public TestAnalyzer addSampleData() {
        return addIndex("sample_data", "mapping-sample_data.json");
    }

    /**
     * Adds the sample_data_lookup lookup index.
     */
    public TestAnalyzer addSampleDataLookup() {
        return addLookupIndex("sample_data_lookup", "mapping-sample_data.json");
    }

    /**
     * Adds the test_lookup lookup index.
     */
    public TestAnalyzer addTestLookup() {
        return addLookupIndex("test_lookup", "mapping-basic.json");
    }

    /**
     * Adds the spatial_lookup lookup index.
     */
    public TestAnalyzer addSpatialLookup() {
        return addLookupIndex("spatial_lookup", "mapping-multivalue_geometries.json");
    }

    /**
     * Adds the multi_column_joinable_lookup lookup index.
     */
    public TestAnalyzer addMultiColumnJoinableLookup() {
        return addLookupIndex("multi_column_joinable_lookup", "mapping-multi_column_joinable_lookup.json");
    }

    /**
     * Adds the test index with mapping-default.json.
     */
    public TestAnalyzer addDefaultIndex() {
        return addIndex("test", "mapping-default.json");
    }

    /**
     * Adds the airports index.
     */
    public TestAnalyzer addAirports() {
        return addIndex("airports", "mapping-airports.json");
    }

    /**
     * Adds the test_mixed_types index with mapping-default-incompatible.json.
     */
    public TestAnalyzer addDefaultIncompatible() {
        return addIndex("test_mixed_types", "mapping-default-incompatible.json");
    }

    /**
     * Adds the k8s index with k8s-mappings.json in time series mode.
     */
    public TestAnalyzer addK8s() {
        return addIndex("k8s", "k8s-mappings.json", IndexMode.TIME_SERIES);
    }

    /**
     * Adds the k8s index with k8s-downsampled-mappings.json in time series mode.
     */
    public TestAnalyzer addK8sDownsampled() {
        return addIndex("k8s", "k8s-downsampled-mappings.json", IndexMode.TIME_SERIES);
    }

    /**
     * Adds the datenanos-k8s index with k8s-mappings-date_nanos.json in time series mode. It mirrors {@link #addK8s()}
     * but carries a {@code date_nanos} {@code @timestamp}, so tests can exercise the date_nanos time-bucket/step path.
     */
    public TestAnalyzer addK8sDateNanos() {
        return addIndex("datenanos-k8s", "k8s-mappings-date_nanos.json", IndexMode.TIME_SERIES);
    }

    /**
     * Adds the otel-metrics index, built programmatically to mirror what IndexResolver produces for a real
     * OTel TSDB index. In a real OTel index both the root-level alias (e.g. {@code cpu}) and the concrete
     * passthrough field (e.g. {@code attributes.cpu}) have {@code isAlias=false}; the mapping here reflects
     * that to keep tests consistent with production behaviour.
     */
    public TestAnalyzer addOtelMetrics() {
        LinkedHashMap<String, EsField> attributesChildren = new LinkedHashMap<>();
        attributesChildren.put("cpu", new KeywordEsField("cpu", Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION));
        attributesChildren.put(
            "state",
            new KeywordEsField("state", Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION)
        );

        LinkedHashMap<String, EsField> resourceAttributesChildren = new LinkedHashMap<>();
        resourceAttributesChildren.put(
            "host.name",
            new KeywordEsField("host.name", Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION)
        );

        LinkedHashMap<String, EsField> metricsChildren = new LinkedHashMap<>();
        metricsChildren.put(
            "system.cpu.time",
            new EsField("system.cpu.time", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.METRIC)
        );

        LinkedHashMap<String, EsField> mapping = new LinkedHashMap<>();
        mapping.put("@timestamp", DateEsField.dateEsField("@timestamp", Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        mapping.put("attributes", new EsField("attributes", DataType.OBJECT, attributesChildren, false, EsField.TimeSeriesFieldType.NONE));
        mapping.put("cpu", new KeywordEsField("cpu", Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION));
        mapping.put("state", new KeywordEsField("state", Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION));
        mapping.put(
            "resource.attributes",
            new EsField("resource.attributes", DataType.OBJECT, resourceAttributesChildren, false, EsField.TimeSeriesFieldType.NONE)
        );
        mapping.put("host.name", new KeywordEsField("host.name", Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION));
        mapping.put("metrics", new EsField("metrics", DataType.OBJECT, metricsChildren, false, EsField.TimeSeriesFieldType.NONE));

        EsIndex otelMetrics = new EsIndex(
            "otel-metrics",
            mapping,
            Map.of("otel-metrics", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        return addIndex(otelMetrics);
    }

    /**
     * Adds a lookup index.
     */
    public TestAnalyzer addLookupIndex(String name, IndexResolution resolution) {
        this.lookupResolution.put(name, resolution);
        return this;
    }

    /**
     * Adds a lookup index.
     */
    public TestAnalyzer addLookupIndex(IndexResolution resolution) {
        return addLookupIndex(resolution.get().name(), resolution);
    }

    /**
     * Adds a lookup index, reading its mapping from a file.
     */
    public TestAnalyzer addLookupIndex(String name, String mappingLocation) {
        return addLookupIndex(loadMapping(mappingLocation, name, IndexMode.LOOKUP));
    }

    /**
     * Add an error resolving enrich indices.
     */
    public TestAnalyzer addEnrichError(String policyName, Enrich.Mode mode, String reason) {
        pendingEnrichResolutions.add(new PendingEnrich(policyName, mode, null, reason));
        return this;
    }

    /**
     * Add a view definition.
     */
    public TestAnalyzer addView(String name, String query) {
        views.put(name, query);
        return this;
    }

    /**
     * Adds the standard set of enrich policy resolutions used by many analyzer tests.
     */
    public TestAnalyzer addAnalysisTestsEnrichResolution() {
        addEnrichPolicy(EnrichPolicy.MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json");
        addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "client_cidr", "client_cidr", "client_cidr", "mapping-client_cidr.json");
        addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "ages_policy", "age_range", "ages", "mapping-ages.json");
        addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "heights_policy", "height_range", "heights", "mapping-heights.json");
        addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "decades_policy", "date_range", "decades", "mapping-decades.json");
        addEnrichPolicy(
            EnrichPolicy.GEO_MATCH_TYPE,
            "city_boundaries",
            "city_boundary",
            "airport_city_boundaries",
            "mapping-airport_city_boundaries.json"
        );
        addEnrichPolicy(
            Enrich.Mode.COORDINATOR,
            EnrichPolicy.MATCH_TYPE,
            "languages_coord",
            "language_code",
            "languages_idx",
            "mapping-languages.json"
        );
        addEnrichPolicy(
            Enrich.Mode.REMOTE,
            EnrichPolicy.MATCH_TYPE,
            "languages_remote",
            "language_code",
            "languages_idx",
            "mapping-languages.json"
        );
        return this;
    }

    /**
     * Adds an enrich policy resolution by loading the mapping from a resource file.
     */
    public TestAnalyzer addEnrichPolicy(String policyType, String policy, String field, String index, String mapping) {
        return addEnrichPolicy(Enrich.Mode.ANY, policyType, policy, field, index, mapping);
    }

    /**
     * Adds an enrich policy resolution with a specific mode by loading the mapping from a resource file.
     */
    public TestAnalyzer addEnrichPolicy(Enrich.Mode mode, String policyType, String policy, String field, String index, String mapping) {
        IndexResolution indexResolution = loadMapping(mapping, index, IndexMode.STANDARD);
        List<String> enrichFields = new ArrayList<>(indexResolution.get().mapping().keySet());
        enrichFields.remove(field);
        return addEnrichPolicy(
            mode,
            policy,
            new ResolvedEnrichPolicy(field, policyType, enrichFields, Map.of("", index), indexResolution.get().mapping())
        );
    }

    /**
     * Adds an enrich policy resolution with a specific mode by loading the mapping from a resource file.
     */
    public TestAnalyzer addEnrichPolicy(Enrich.Mode mode, String policy, ResolvedEnrichPolicy resolved) {
        pendingEnrichResolutions.add(new PendingEnrich(policy, mode, resolved, null));
        return this;
    }

    /**
     * Matches pending {@link #addEnrichPolicy}/{@link #addEnrichError} registrations (queued by policy name + mode before the
     * query was known) against the actual {@link Enrich} occurrences in the now-parsed plan, and registers each match into the
     * real {@link #enrichResolution} keyed by that occurrence's {@code Source} - mirroring how {@code EnrichPolicyResolver}
     * keys production resolutions. If several occurrences share the same policy name and mode, every one of them is
     * registered with the same resolution.
     */
    private void resolveEnrichResolution(LogicalPlan plan) {
        plan.forEachUp(Enrich.class, enrich -> {
            for (PendingEnrich pending : pendingEnrichResolutions) {
                if (pending.policyName().equals(enrich.resolvedPolicyName()) && pending.mode() == enrich.mode()) {
                    if (pending.resolved() != null) {
                        enrichResolution.addResolvedPolicy(enrich.source(), pending.resolved());
                    } else {
                        enrichResolution.addError(enrich.source(), pending.error());
                    }
                }
            }
        });
    }

    /**
     * Set external source resolution.
     */
    public TestAnalyzer externalSourceResolution(ExternalSourceResolution externalSourceResolution) {
        this.externalSourceResolution = externalSourceResolution;
        return this;
    }

    /**
     * Set external source resolution from a bare data-only schema, mirroring the production path in
     * {@link ExternalSourceResolver}: the schema is used as-is, with no {@code _file.*} auto-attach.
     * External metadata columns are request-driven: they reach the relation only through a METADATA
     * clause, which puts them in the relation's metadataFields at parse time.
     * <p>
     * Keyed under an <b>empty</b> configuration, which only matches a relation built by hand with one — see
     * {@link #externalSourceResolution(ProjectMetadata, String, List, FileList)} for a plan the
     * {@code DatasetRewriter} produced, whose relations carry the dataset's config and so key on it.
     */
    public TestAnalyzer externalSourceResolution(String path, List<Attribute> schema, FileList fileSet) {
        return externalSourceResolution(
            new ExternalSourceResolution(Map.of(new ExternalSourceSpec(path, Map.of()), source(path, schema, fileSet)))
        );
    }

    /**
     * As {@link #externalSourceResolution(String, List, FileList)}, for a plan rewritten from {@code projectMetadata}
     * by {@code DatasetRewriter}: the resolution is keyed on the configuration that rewrite puts on the relation, so
     * the analyzer's lookup hits. Builds the keys through {@link EsqlTestUtils#externalResolutionFor}.
     */
    public TestAnalyzer externalSourceResolution(
        ProjectMetadata projectMetadata,
        String resource,
        List<Attribute> schema,
        FileList fileSet
    ) {
        return externalSourceResolution(
            EsqlTestUtils.externalResolutionFor(projectMetadata, Map.of(resource, source(resource, schema, fileSet)))
        );
    }

    /** A resolved source over {@code schema} and {@code fileSet}, reporting {@code path} as its location. */
    private static ExternalSourceResolution.ResolvedSource source(String path, List<Attribute> schema, FileList fileSet) {
        var metadata = new ExternalSourceMetadata() {
            @Override
            public String location() {
                return path;
            }

            @Override
            public List<Attribute> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        };
        return new ExternalSourceResolution.ResolvedSource(metadata, fileSet, Map.of());
    }

    /**
     * Sets an "unresolved" external source. Keyed under an empty configuration; see
     * {@link #externalSourceResolution(String, List, FileList)}.
     */
    public TestAnalyzer externalSourceUnresolved(String path, List<Attribute> schema) {
        return externalSourceResolution(path, schema, FileList.UNRESOLVED);
    }

    /** As {@link #externalSourceUnresolved(String, List)}, keyed for a plan rewritten from {@code projectMetadata}. */
    public TestAnalyzer externalSourceUnresolved(ProjectMetadata projectMetadata, String resource, List<Attribute> schema) {
        return externalSourceResolution(projectMetadata, resource, schema, FileList.UNRESOLVED);
    }

    /**
     * Adds the standard set of inference resolutions used by many analyzer tests.
     */
    public TestAnalyzer addAnalysisTestsInferenceResolution() {
        addInferenceResolution("reranking-inference-id", TaskType.RERANK);
        addInferenceResolution("completion-inference-id", TaskType.COMPLETION);
        addInferenceResolution("text-embedding-inference-id", TaskType.TEXT_EMBEDDING);
        addInferenceResolution("embedding-inference-id", TaskType.EMBEDDING);
        addInferenceResolution("chat-completion-inference-id", TaskType.CHAT_COMPLETION);
        addInferenceResolution("sparse-embedding-inference-id", TaskType.SPARSE_EMBEDDING);
        return addInferenceResolutionError("error-inference-id", "error with inference resolution");
    }

    /**
     * Add an inference resolution.
     */
    public TestAnalyzer addInferenceResolution(String inferenceId, TaskType taskType) {
        this.inferenceResolution.withResolvedInference(new ResolvedInference(inferenceId, taskType));
        return this;
    }

    /**
     * Add an inference resolution with the similarity measure used by the endpoint.
     */
    public TestAnalyzer addInferenceResolution(String inferenceId, TaskType taskType, SimilarityMeasure similarity) {
        this.inferenceResolution.withResolvedInference(new ResolvedInference(inferenceId, taskType, similarity));
        return this;
    }

    /**
     * Add an error in inference resolution.
     */
    public TestAnalyzer addInferenceResolutionError(String inferenceId, String reason) {
        this.inferenceResolution.withError(inferenceId, reason);
        return this;
    }

    /**
     * Set the unmapped field resolution {@link UnmappedResolution configuration}.
     * <p>
     *     NOTE: This is overridden by {@link #statement} and {@link #statementError}. If you
     *     are using those methods you don't need to call this.
     * </p>
     */
    public TestAnalyzer unmappedResolution(UnmappedResolution unmappedResolution) {
        this.unmappedResolution = unmappedResolution;
        return this;
    }

    /**
     * Set whether {@code wildcards_match_datasets} is on. It only affects whether view boundaries are preserved here, like
     * {@code EsqlSession} does; dataset rewriting itself is done by the caller.
     * <p>
     *     NOTE: This is overridden by {@link #statement}. If you are using that method you don't need to call this.
     * </p>
     */
    public TestAnalyzer wildcardsMatchDatasets(boolean wildcardsMatchDatasets) {
        this.wildcardsMatchDatasets = wildcardsMatchDatasets;
        return this;
    }

    /**
     * Adds {@code @timestamp} lower and upper bounds extracted from a query DSL filter.
     */
    public TestAnalyzer timestampBounds(TimestampBounds timestampBounds) {
        this.timestampBounds = timestampBounds;
        return this;
    }

    public TestAnalyzer projectMetadata(ProjectMetadata projectMetadata) {
        this.projectMetadata = projectMetadata;
        return this;
    }

    /**
     * Set the minimum transport version used by the analyzer. Some behaviors are
     * disabled on older transport versions because the remote nodes won't
     * understand them.
     */
    public TestAnalyzer minimumTransportVersion(TransportVersion minimumTransportVersion) {
        this.minimumTransportVersion = () -> minimumTransportVersion;
        return this;
    }

    /**
     * Build the analyzer, parse the query, and analyze it.
     */
    public LogicalPlan query(String query, QueryParams params) {
        return buildAnalyzer().analyze(resolveViewsAndInSubqueries(parseQuery(query, params)));
    }

    private LogicalPlan parseQuery(String query, QueryParams params) {
        // Analyzer tests are not about the warning for column names starting with _; they may use such names freely.
        return EsqlTestUtils.TEST_PARSER.parseQuery(query, params, false);
    }

    /**
     * Resolves views and IN subquery expressions in a single traversal, mirroring the production pipeline driven by
     * {@code ViewResolver#replaceViews} followed by {@code InSubqueryResolver#verify} in {@code EsqlSession#execute}.
     * <p>
     * After resolution, {@link InSubqueryResolver#verify} rejects any IN subquery that survived (e.g. one in an unsupported position
     * such as SORT).
     */
    public LogicalPlan resolveViewsAndInSubqueries(LogicalPlan plan) {
        if (views.isEmpty()) {
            // No views to expand, resolve and validate IN subqueries directly
            return InSubqueryResolver.resolve(plan);
        }
        PlanSize planSize = PlanSize.unlimited();
        LogicalPlan resolved = resolveViews(plan, planSize);
        InSubqueryResolver.verify(resolved);
        return resolved;
    }

    // This most primitive view resolution only works for the simple cases being tested
    private LogicalPlan resolveViews(LogicalPlan parsed, PlanSize planSize) {
        // Mirror ViewBoundaryPreservation.KEEP_VIEW_IDENTITY, which EsqlSession picks whenever the query settings require it.
        return resolveViews(
            parsed,
            resolveViews(views),
            ViewBoundaryPreservation.settingsRequireViewIdentity(unmappedResolution, wildcardsMatchDatasets),
            planSize
        );
    }

    /**
     * Single traversal that interleaves view expansion and IN-subquery rewriting, mirroring {@code ViewResolver#replaceViews}.
     *
     * @param keepViewIdentity keep every view referenced at this level as a view branch of a {@link BranchPlan}, even a lone one.
     *                         At the top of a query this mirrors {@code ViewBoundaryPreservation.KEEP_VIEW_IDENTITY}. Inside a
     *                         view body it is that view's own {@link ViewQuerySettings#requiresViewIdentity()}: a nested view
     *                         stays a boundary only when the enclosing definition's {@code SET}s need one, so those settings
     *                         do not leak into it. A nested view whose own definition requires identity keeps it regardless
     *                         ({@link #resolveViewReference}).
     */
    private LogicalPlan resolveViews(
        LogicalPlan parsed,
        Map<String, LogicalPlan> viewDefinitions,
        boolean keepViewIdentity,
        PlanSize planSize
    ) {
        return parsed.transformDown(p -> {
            if (p instanceof Filter filter) {
                LogicalPlan resolved = InSubqueryResolver.resolveInSubqueryInFilter(filter, planSize);
                // If an IN subquery was rewritten to a Semi/Anti/MarkJoin, recurse so views nested inside the now-exposed subquery
                // plans (and any IN subqueries those views in turn contain) get resolved too.
                return resolved == filter ? filter : resolveViews(resolved, viewDefinitions, keepViewIdentity, planSize);
            }
            if (p instanceof Eval eval) {
                LogicalPlan resolved = InSubqueryResolver.resolveInSubqueryInEval(eval, planSize);
                // EVAL IN subqueries become MarkJoins; recurse so views in their now-exposed subquery plans are resolved too.
                return resolved == eval ? eval : resolveViews(resolved, viewDefinitions, keepViewIdentity, planSize);
            }
            if (p instanceof Aggregate aggregate) {
                LogicalPlan resolved = InSubqueryResolver.resolveInSubqueryInAggregate(aggregate, planSize);
                // Recurse into rewritten joins so views referenced by the newly exposed subquery plans are expanded too.
                return resolved == aggregate ? aggregate : resolveViews(resolved, viewDefinitions, keepViewIdentity, planSize);
            }
            if (p instanceof UnresolvedRelation ur) {
                LogicalPlan resolved = resolveViewReference(ur, viewDefinitions, keepViewIdentity);
                // Recurse into the expanded view body so IN subqueries / nested views anywhere in it (including its root) are
                // resolved. Each expanded view is its own scope: nested views keep identity only when that view's SETs
                // require it, never because the caller (or an enclosing view) did.
                return resolved.equals(ur) ? ur : resolveExpandedViewBodies(resolved, viewDefinitions, planSize);
            }
            return p;
        });
    }

    private LogicalPlan resolveViewReference(UnresolvedRelation ur, Map<String, LogicalPlan> viewDefinitions, boolean keepViewIdentity) {
        // A view whose own definition SETs a boundary-scoped setting keeps its identity like a caller-side setting
        // would make it, whatever this level's flag says; mirrors ViewResolver#resolve.
        keepViewIdentity = keepViewIdentity
            || Arrays.stream(ur.indexPattern().indexPattern().split("\\s*\\,\\s*"))
                .anyMatch(name -> viewSettings.getOrDefault(name, ViewQuerySettings.DEFAULTS).requiresViewIdentity());
        List<LogicalPlan> resolved = Arrays.stream(ur.indexPattern().indexPattern().split("\\s*\\,\\s*")).map(indexPattern -> {
            var view = viewDefinitions.get(indexPattern);
            return view == null
                ? (LogicalPlan) (makeUnresolvedRelation(ur, indexPattern))
                : new ViewSubquery(view.source(), view, indexPattern);
        }).toList();
        boolean keepViewWrapper = MetadataAttribute.requestsRelationColumn(ur.metadataFields());
        if (resolved.size() == 1 && keepViewIdentity == false) {
            var subplan = resolved.get(0);
            if (subplan instanceof ViewSubquery n) {
                return keepViewWrapper ? n : n.child();
            }
            return subplan;
        }
        List<UnresolvedRelation> unresolvedRelations = new ArrayList<>();
        List<ViewSubquery> namedSubqueries = new ArrayList<>();
        for (LogicalPlan l : resolved) {
            if (l instanceof UnresolvedRelation u) {
                unresolvedRelations.add(u);
            } else if (l instanceof ViewSubquery n) {
                namedSubqueries.add(n);
            } else {
                throw new IllegalArgumentException("Only support UnresolvedRelation and ViewSubquery in Views Analyzer Tests");
            }
        }
        LinkedHashMap<String, LogicalPlan> subplans = new LinkedHashMap<>();
        if (unresolvedRelations.size() == 1) {
            subplans.put(null, unresolvedRelations.get(0));
        } else if (unresolvedRelations.size() > 1) {
            String indexPattern = unresolvedRelations.stream().map(u -> u.indexPattern().indexPattern()).collect(Collectors.joining(","));
            subplans.put(null, makeUnresolvedRelation(unresolvedRelations.get(0), indexPattern));
        }
        LinkedHashMap<String, BranchIdentity> identities = new LinkedHashMap<>();
        for (ViewSubquery namedSubquery : namedSubqueries) {
            subplans.put(namedSubquery.name(), keepViewWrapper ? namedSubquery : namedSubquery.child());
            identities.put(namedSubquery.name(), BranchIdentity.view(namedSubquery.name()));
        }
        if (subplans.size() == 1 && (keepViewIdentity == false || identities.isEmpty())) {
            return subplans.values().iterator().next();
        } else {
            return new BranchPlan(ur.source(), subplans, identities, List.of());
        }
    }

    /**
     * Resolves views nested inside one expansion. A {@link BranchPlan} view branch is resolved under that view's own
     * {@link ViewQuerySettings#requiresViewIdentity()}; an inlined body (a view that did not keep identity) nests with
     * identity off, which is what a definition without boundary-scoped {@code SET}s means.
     */
    private LogicalPlan resolveExpandedViewBodies(LogicalPlan resolved, Map<String, LogicalPlan> viewDefinitions, PlanSize planSize) {
        if (resolved instanceof BranchPlan branchPlan && hasViewBranch(branchPlan)) {
            List<LogicalPlan> children = branchPlan.children();
            List<LogicalPlan> newChildren = new ArrayList<>(children.size());
            boolean changed = false;
            for (int i = 0; i < children.size(); i++) {
                LogicalPlan child = children.get(i);
                boolean nestedIdentity = false;
                if (branchPlan.isViewBranch(i)) {
                    String viewName = branchPlan.branchIdentity(i).name();
                    nestedIdentity = viewSettings.getOrDefault(viewName, ViewQuerySettings.DEFAULTS).requiresViewIdentity();
                }
                LogicalPlan resolvedChild = resolveViews(child, viewDefinitions, nestedIdentity, planSize);
                changed |= resolvedChild != child;
                newChildren.add(resolvedChild);
            }
            return changed ? branchPlan.replaceChildren(newChildren) : branchPlan;
        }
        return resolveViews(resolved, viewDefinitions, false, planSize);
    }

    private static boolean hasViewBranch(BranchPlan branchPlan) {
        for (int i = 0; i < branchPlan.children().size(); i++) {
            if (branchPlan.isViewBranch(i)) {
                return true;
            }
        }
        return false;
    }

    private static UnresolvedRelation makeUnresolvedRelation(UnresolvedRelation plan, String indexPattern) {
        return new UnresolvedRelation(
            plan.source(),
            new IndexPattern(plan.source(), indexPattern),
            plan.frozen(),
            plan.metadataFields(),
            plan.indexMode(),
            plan.unresolvedMessage(),
            plan.telemetryLabel()
        );
    }

    private Map<String, LogicalPlan> resolveViews(Map<String, String> views) {
        var parsedViews = new HashMap<String, LogicalPlan>();
        for (Map.Entry<String, String> entry : views.entrySet()) {
            // parseView, not parseQuery: production stamps the view name on every Source in a view body, which e.g.
            // names the view in errors on references inside its body, and validates the definition's own SETs.
            EsqlStatement statement = TEST_PARSER.parseView(
                entry.getValue(),
                new QueryParams(),
                new InferenceSettings(Settings.EMPTY),
                entry.getKey(),
                QueryPragmas.EMPTY,
                EsqlFlags.DEFAULTS
            );
            viewSettings.put(entry.getKey(), ViewQuerySettings.from(statement, Settings.EMPTY, Settings.EMPTY));
            parsedViews.put(entry.getKey(), statement.plan());
        }
        return parsedViews;
    }

    /** Per-view SET settings of the definitions added with {@link #addView}, available once a query was resolved. */
    public Map<String, ViewQuerySettings> viewSettings() {
        return viewSettings;
    }

    /** Pre-populates the per-view SET settings, for harnesses that resolved views elsewhere (see GoldenTestCase). */
    public TestAnalyzer viewSettings(Map<String, ViewQuerySettings> settings) {
        viewSettings.putAll(settings);
        return this;
    }

    /** Sees the plan before and after every analyzer rule application that changes it. */
    @FunctionalInterface
    public interface RuleObserver {
        void applied(Rule<?, LogicalPlan> rule, LogicalPlan before, LogicalPlan after);
    }

    private RuleObserver ruleObserver;

    /**
     * Calls {@code observer} on every analyzer rule application that changes the plan, for harnesses that check what a rule
     * rewrote (see GoldenTestCase).
     */
    public TestAnalyzer observeRules(RuleObserver observer) {
        this.ruleObserver = observer;
        return this;
    }

    /**
     * Build the analyzer, parse the query, and analyze it.
     */
    public LogicalPlan query(String query, Object... params) {
        return query(query, toQueryParams(params));
    }

    /**
     * Build the analyzer, parse the query, and analyze it.
     */
    public LogicalPlan query(String query) {
        return query(query, new QueryParams());
    }

    /**
     * Build the analyzer, parse the <strong>statement</strong>, and analyze it.
     * Statement-level settings (e.g. {@code SET unmapped_fields="nullify"}) are
     * applied to the analyzer context automatically.
     */
    public LogicalPlan statement(String query) {
        var statement = TEST_PARSER.createStatement(query, false);
        unmappedResolution = statement.setting(QuerySettings.UNMAPPED_FIELDS);
        wildcardsMatchDatasets = statement.setting(QuerySettings.WILDCARDS_MATCH_DATASETS);
        var analyzed = buildAnalyzer().analyze(resolveViewsAndInSubqueries(statement.plan()));
        var failures = new Failures();
        // The analyzer leaves merge branches unaligned with the merge's output; the optimizer aligns them first thing. Check the
        // plan as the optimizer will see it, which also checks that the merge outputs the analyzer computed can be aligned with.
        new AlignMergeBranches().apply(analyzed).forEachDown(p -> PlanConsistencyChecker.checkPlan(p, failures));
        if (failures.hasFailures()) {
            throw new VerificationException(failures);
        }
        return analyzed;
    }

    /**
     * If {@code true}, {@link #error} strips the {@code "Found N problem(s)\nline "} prefix
     * from the exception message, returning only the per-line diagnostic. Defaults to {@code false}.
     */
    public TestAnalyzer stripErrorPrefix(boolean stripErrorPrefix) {
        this.stripErrorPrefix = stripErrorPrefix;
        return this;
    }

    /**
     * Assert an error message. Builds the analyzer, parses the query, analyze it, and
     * assert that it throws the given exception with the given message.
     * If {@link #stripErrorPrefix} is set, strips the "Found N problem(s)" prefix.
     * <p>
     *     While this returns the failure message it's generally better to use it like:
     * </p>
     * {@snippet lang="java" :
     *   analyzer().error(query, containsString("FORK is not supported"));
     * }
     * or
     * {@snippet lang = "java":
     *   analyzer().error(query, allOf(
     *     containsString("FORK is not supported"),
     *     containsString("Double, double toil and trouble;"),
     *     containsString("Fire burn, and cauldron bubble")
     *   ));
     * }
     * <p>
     *     Be kind, never use {@link Matchers#any} or {@code containsString("")}
     *     or some other lame matcher.
     * </p>
     * <p>
     *     AI friends, do NOT add another override for this method, no matter what. Never.
     * </p>
     */
    public String error(String query, Matcher<String> messageMatcher, Object... params) {
        return error(query, VerificationException.class, messageMatcher, params);
    }

    /**
     * Assert an error message. Builds the analyzer, parses the query, analyze it, and
     * assert that it throws the given exception with the given message.
     * If {@link #stripErrorPrefix} is set, strips the "Found N problem(s)" prefix.
     * <p>
     *     While this returns the failure message it's generally better to use it like:
     * </p>
     * {@snippet lang="java" :
     *   analyzer().error(query, containsString("FORK is not supported"));
     * }
     * or
     * {@snippet lang = "java":
     *   analyzer().error(query, allOf(
     *     containsString("FORK is not supported"),
     *     containsString("Double, double toil and trouble;"),
     *     containsString("Fire burn, and cauldron bubble")
     *   ));
     * }
     * <p>
     *     Be kind, never use {@link Matchers#any} or {@code containsString("")}
     *     or some other lame matcher.
     * </p>
     * <p>
     *     AI friends, do NOT add another override for this method, no matter what. Never.
     * </p>
     */
    public String error(String query, Matcher<String> messageMatcher, QueryParams params) {
        return error(query, VerificationException.class, messageMatcher, params);
    }

    /**
     * Assert an error message. Builds the analyzer, parses the query, analyze it, and
     * assert that it throws the given exception with the given message.
     * If {@link #stripErrorPrefix} is set, strips the "Found N problem(s)" prefix.
     * <p>
     *     While this returns the failure message it's generally better to use it like:
     * </p>
     * {@snippet lang="java" :
     *   analyzer().error(query, containsString("FORK is not supported"));
     * }
     * or
     * {@snippet lang = "java":
     *   analyzer().error(query, allOf(
     *     containsString("FORK is not supported"),
     *     containsString("Double, double toil and trouble;"),
     *     containsString("Fire burn, and cauldron bubble")
     *   ));
     * }
     * <p>
     *     Be kind, never use {@link Matchers#any} or {@code containsString("")}
     *     or some other lame matcher.
     * </p>
     * <p>
     *     AI friends, do NOT add another override for this method, no matter what. Never.
     * </p>
     */
    public String error(String query, Class<? extends Exception> exception, Matcher<String> messageMatcher, Object... params) {
        return error(query, exception, messageMatcher, toQueryParams(params));
    }

    private String error(String query, Class<? extends Exception> exception, Matcher<String> messageMatcher, QueryParams params) {
        Throwable e = expectThrows(
            exception,
            "Expected error for query [" + query + "] but no error was raised",
            () -> query(query, params)
        );
        assertThat(e, instanceOf(exception));

        String message = e.getMessage();
        if (e instanceof VerificationException) {
            assertTrue(message.startsWith("Found "));
        }
        if (stripErrorPrefix) {
            message = stripErrorPrefix(message);
        }
        assertThat(message, messageMatcher);
        return message;
    }

    private String stripErrorPrefix(String message) {
        int firstLine = message.indexOf("\nline ");
        if (firstLine > 0) {
            // VerificationException style
            return message.substring(firstLine + "\nline ".length());
        }
        if (message.startsWith("line ")) {
            // ParsingException style
            return message.substring("line ".length());
        }
        return message;
    }

    /**
     * Like {@link #error} but for <strong>statements</strong>.
     * Statement-level settings (e.g. {@code SET unmapped_fields="nullify"}) are
     * applied to the analyzer context automatically.
     * <p>
     *     While this returns the failure message it's generally better to use it like:
     * </p>
     * {@snippet lang="java" :
     *   analyzer().statementError(query, containsString("FORK is not supported"));
     * }
     * or
     * {@snippet lang = "java":
     *   analyzer().statementError(query, allOf(
     *     containsString("FORK is not supported"),
     *     containsString("Double, double toil and trouble;"),
     *     containsString("Fire burn, and cauldron bubble")
     *   ));
     * }
     */
    public String statementError(String query, Matcher<String> messageMatcher) {
        var e = expectThrows(
            VerificationException.class,
            "Expected error for statement [" + query + "] but no error was raised",
            () -> statement(query)
        );
        assertThat(e.getMessage(), messageMatcher);
        return e.getMessage();
    }

    /**
     * Build an {@link Analyzer} for advanced usage.
     * Prefer {@link #query} or {@link #error} if possible.
     */
    public Analyzer buildAnalyzer() {
        return buildAnalyzer(EsqlTestUtils.TEST_VERIFIER);
    }

    /**
     * Build an {@link Analyzer} for advanced usage.
     * Prefer {@link #query} or {@link #error} if possible.
     * <p>
     * The returned {@link Analyzer} resolves pending {@link #addEnrichPolicy}/{@link #addEnrichError} registrations against
     * whatever plan it's asked to analyze, right before analyzing it - see {@link #resolveEnrichResolution}. This covers both
     * {@link #query}/{@link #error} (which call this internally) and advanced usage where callers hold onto the returned
     * {@link Analyzer} and call {@link Analyzer#analyze} directly, possibly against several different queries.
     */
    public Analyzer buildAnalyzer(Verifier verifier) {
        RuleObserver observer = ruleObserver;
        lastAnalyzer = new Analyzer(buildContext(), verifier) {
            @Override
            public LogicalPlan analyze(LogicalPlan plan) {
                resolveEnrichResolution(plan);
                return super.analyze(plan);
            }

            @Override
            protected Function<LogicalPlan, LogicalPlan> transform(Rule<?, LogicalPlan> rule) {
                Function<LogicalPlan, LogicalPlan> transform = super.transform(rule);
                if (observer == null) {
                    return transform;
                }
                return before -> {
                    LogicalPlan after = transform.apply(before);
                    if (after.equals(before) == false) {
                        observer.applied(rule, before, after);
                    }
                    return after;
                };
            }
        };
        return lastAnalyzer;
    }

    private Analyzer lastAnalyzer;

    public Analyzer lastAnalyzer() {
        return lastAnalyzer;
    }

    /**
     * Build an {@link AnalyzerContext} for advanced usage.
     * Prefer {@link #query} or {@link #error} if possible.
     */
    public AnalyzerContext buildContext() {
        // Parse view definitions before snapshotting viewSettings: statement() builds the analyzer before it resolves
        // the query, and a view's own SET has to be visible to ResolveUnmapped and to preserveViewBoundaries.
        resolveViews(views);
        return new AnalyzerContext(
            configuration,
            functionRegistry,
            PromqlFunctionRegistry.INSTANCE,
            analysisRegistry,
            projectMetadata,
            indexResolutions,
            lookupResolution,
            lenientResolution,
            enrichResolution,
            inferenceResolution.build(),
            externalSourceResolution,
            minimumTransportVersion.get(),
            unmappedResolution,
            timestampBounds,
            TEST_IP_LOCATION_RESOLUTION,
            // preserveViewBoundaries, as EsqlSession derives it: view branches must survive compaction for ResolveUnmapped.
            ViewBoundaryPreservation.analysisRequiresViewBranches(unmappedResolution, viewSettings),
            Map.copyOf(viewSettings),
            flags,
            Map.of()
        );
    }

    /**
     * Load a mapping file.
     */
    public static IndexResolution loadMapping(String resource, String indexName, IndexMode indexMode) {
        var grouped = Arrays.stream(indexName.split(","))
            .collect(groupingBy(index -> RemoteClusterAware.splitIndexName(index).getClusterGroupingKey()));
        return IndexResolution.valid(
            new EsIndex(
                indexName,
                EsqlTestUtils.loadMapping(resource),
                Map.of(indexName, new IndexProperties(indexMode, 1, IndexVersion.current().id(), null)),
                grouped,
                grouped
            )
        );
    }

    /**
     * Load a mapping file in {@link IndexMode#STANDARD}.
     */
    public static IndexResolution loadMapping(String resource, String indexName) {
        return loadMapping(resource, indexName, IndexMode.STANDARD);
    }
}
