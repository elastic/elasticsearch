/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.knn;

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfAutoCalibrationProfile;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorAutoCalibrate;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.test.knn.data.DatasetConfig;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.zip.CRC32C;

import static org.elasticsearch.test.knn.data.DatasetConfig.RandomGenerated;

/**
 * Command line arguments for the KNN index tester.
 * This class encapsulates all the parameters required to run the KNN index tests.
 */
public record TestConfiguration(
    List<Path> docVectors,
    Path queryVectors,
    int numDocs,
    int numQueries,
    KnnIndexTester.IndexType indexType,
    int ivfClusterSize,
    int hnswM,
    int hnswEfConstruction,
    int indexThreads,
    boolean reindex,
    boolean forceMerge,
    VectorSimilarityFunction vectorSpace,
    boolean normalizeVectors,
    Integer quantizeBits,
    Integer queryQuantizeBits,
    KnnIndexTester.VectorEncoding vectorEncoding,
    int dimensions,
    KnnIndexTester.MergePolicyType mergePolicy,
    double writerBufferSizeInMb,
    int writerMaxBufferedDocs,
    int forceMergeMaxNumSegments,
    boolean onDiskRescore,
    boolean onDiskMerge,
    List<SearchParameters> searchParams,
    int numMergeWorkers,
    int numQuantizerWorkers,
    boolean doPrecondition,
    int preconditioningBlockDims,
    int flatVectorThreshold,
    int secondaryClusterSize,
    IvfAutoCalibrationProfile autoCalibrationProfile,
    String directoryType,
    DatasetConfig datasetConfig,
    int numDeletedDocs,
    long deleteSeed,
    Float projectedDimsFraction,
    Integer maxProjectedDims,
    String quantizationType
) {

    /** Whether this configuration uses the sliced IVF on-disk layout and query path. */
    public boolean usesSlicedIvf() {
        return indexType == KnnIndexTester.IndexType.IVF && datasetConfig.isSliced();
    }

    static final ParseField DATASET_FIELD = new ParseField("dataset");
    static final ParseField DATA_DIR_FIELD = new ParseField("data_dir");
    static final ParseField DOC_VECTORS_FIELD = new ParseField("doc_vectors");
    static final ParseField QUERY_VECTORS_FIELD = new ParseField("query_vectors");
    static final ParseField NUM_DOCS_FIELD = new ParseField("num_docs");
    static final ParseField NUM_QUERIES_FIELD = new ParseField("num_queries");
    static final ParseField INDEX_TYPE_FIELD = new ParseField("index_type");
    static final ParseField NUM_CANDIDATES_FIELD = new ParseField("num_candidates");
    static final ParseField K_FIELD = new ParseField("k");
    static final ParseField VISIT_PERCENTAGE_FIELD = new ParseField("visit_percentage");
    static final ParseField IVF_CLUSTER_SIZE_FIELD = new ParseField("ivf_cluster_size");
    static final ParseField SECONDARY_CLUSTER_SIZE = new ParseField("secondary_cluster_size");
    static final ParseField OVER_SAMPLING_FACTOR_FIELD = new ParseField("over_sampling_factor");
    static final ParseField HNSW_M_FIELD = new ParseField("hnsw_m");
    static final ParseField HNSW_EF_CONSTRUCTION_FIELD = new ParseField("hnsw_ef_construction");
    static final ParseField NUM_SEARCHERS_FIELD = new ParseField("num_searchers");
    static final ParseField SEARCH_THREADS_FIELD = new ParseField("search_threads");
    static final ParseField INDEX_THREADS_FIELD = new ParseField("index_threads");
    static final ParseField REINDEX_FIELD = new ParseField("reindex");
    static final ParseField FORCE_MERGE_FIELD = new ParseField("force_merge");
    static final ParseField FORCE_MERGE_MAX_NUM_SEGMENTS_FIELD = new ParseField("force_merge_max_num_segments");
    static final ParseField VECTOR_SPACE_FIELD = new ParseField("vector_space");
    static final ParseField QUANTIZE_BITS_FIELD = new ParseField("quantize_bits");
    static final ParseField QUERY_QUANTIZE_BITS_FIELD = new ParseField("query_quantize_bits");
    static final ParseField VECTOR_ENCODING_FIELD = new ParseField("vector_encoding");
    static final ParseField DIMENSIONS_FIELD = new ParseField("dimensions");
    static final ParseField EARLY_TERMINATION_FIELD = new ParseField("early_termination");
    static final ParseField POST_FILTER_FIELD = new ParseField("post_filter");
    static final ParseField FILTER_SELECTIVITY_FIELD = new ParseField("filter_selectivity");
    static final ParseField SEED_FIELD = new ParseField("seed");
    static final ParseField MERGE_POLICY_FIELD = new ParseField("merge_policy");
    static final ParseField MERGE_WORKERS_FIELD = new ParseField("merge_workers");
    static final ParseField WRITER_BUFFER_MB_FIELD = new ParseField("writer_buffer_mb");
    static final ParseField WRITER_BUFFER_DOCS_FIELD = new ParseField("writer_buffer_docs");
    static final ParseField ON_DISK_RESCORE_FIELD = new ParseField("on_disk_rescore");
    static final ParseField ON_DISK_MERGE_FIELD = new ParseField("on_disk_merge");
    static final ParseField DO_PRECONDITION = new ParseField("precondition");
    static final ParseField PRECONDITIONING_BLOCK_DIMS = new ParseField("preconditioning_block_dims");
    static final ParseField FILTER_CACHED = new ParseField("filter_cache");
    static final ParseField SEARCH_PARAMS = new ParseField("search_params");
    static final ParseField FLAT_VECTOR_THRESHOLD = new ParseField("flat_vector_threshold");
    static final ParseField AUTO_CALIBRATE_FIELD = new ParseField("auto_calibrate");
    static final ParseField DIRECTORY_TYPE_FIELD = new ParseField("directory_type");
    static final ParseField NUM_DELETED_DOCS_FIELD = new ParseField("num_deleted_docs");
    static final ParseField DELETE_SEED_FIELD = new ParseField("delete_seed");
    static final ParseField EXACT_FIELD = new ParseField("exact");
    static final ParseField EXACT_QUANTIZED_FIELD = new ParseField("exact_quantized");
    private static final ParseField PROJECTED_DIMS_FRACTION_FIELD = new ParseField("projected_dims_fraction");
    private static final ParseField MAX_PROJECTED_DIMS_FIELD = new ParseField("max_projected_dims");
    private static final ParseField QUANTIZATION_TYPE_FIELD = new ParseField("quantization_type");

    /** By default, in ES the default writer buffer size is 10% of the heap space
     * (see {@code IndexingMemoryController.INDEX_BUFFER_SIZE_SETTING}).
     * We configure the Java heap size for this tool in {@code build.gradle}; currently we default to 16GB, so in that case
     * the buffer size would be 1.6GB.
     */
    static final double DEFAULT_WRITER_BUFFER_MB = (JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() / (1024.0 * 1024.0)) * 0.1;

    static TestConfiguration fromXContent(XContentParser parser) throws Exception {
        Builder builder = PARSER.apply(parser, null);
        return builder.build();
    }

    static final ObjectParser<TestConfiguration.Builder, Void> PARSER = new ObjectParser<>("test_configuration", false, Builder::new);

    static {
        PARSER.declareField(Builder::setDatasetConfig, DatasetConfig::parse, DATASET_FIELD, ObjectParser.ValueType.OBJECT);
        PARSER.declareString(Builder::setDataDir, DATA_DIR_FIELD);
        PARSER.declareStringArray(Builder::setDocVectors, DOC_VECTORS_FIELD);
        PARSER.declareString(Builder::setQueryVectors, QUERY_VECTORS_FIELD);
        PARSER.declareInt(Builder::setNumDocs, NUM_DOCS_FIELD);
        PARSER.declareInt(Builder::setNumQueries, NUM_QUERIES_FIELD);
        PARSER.declareString(Builder::setIndexType, INDEX_TYPE_FIELD);
        PARSER.declareIntArray(Builder::setNumCandidates, NUM_CANDIDATES_FIELD);
        PARSER.declareIntArray(Builder::setK, K_FIELD);
        PARSER.declareDoubleArray(Builder::setVisitPercentages, VISIT_PERCENTAGE_FIELD);
        PARSER.declareInt(Builder::setIvfClusterSize, IVF_CLUSTER_SIZE_FIELD);
        PARSER.declareFloatArray(Builder::setOverSamplingFactor, OVER_SAMPLING_FACTOR_FIELD);
        PARSER.declareInt(Builder::setHnswM, HNSW_M_FIELD);
        PARSER.declareInt(Builder::setHnswEfConstruction, HNSW_EF_CONSTRUCTION_FIELD);
        PARSER.declareIntArray(Builder::setSearchThreads, SEARCH_THREADS_FIELD);
        PARSER.declareIntArray(Builder::setNumSearchers, NUM_SEARCHERS_FIELD);
        PARSER.declareInt(Builder::setIndexThreads, INDEX_THREADS_FIELD);
        PARSER.declareBoolean(Builder::setReindex, REINDEX_FIELD);
        PARSER.declareBoolean(Builder::setForceMerge, FORCE_MERGE_FIELD);
        PARSER.declareString(Builder::setVectorSpace, VECTOR_SPACE_FIELD);
        PARSER.declareField(
            Builder::setQuantizeBits,
            p -> p.currentToken() == XContentParser.Token.VALUE_NULL ? null : p.intValue(),
            QUANTIZE_BITS_FIELD,
            ObjectParser.ValueType.INT_OR_NULL
        );
        PARSER.declareField(
            Builder::setQueryQuantizeBits,
            p -> p.currentToken() == XContentParser.Token.VALUE_NULL ? null : p.intValue(),
            QUERY_QUANTIZE_BITS_FIELD,
            ObjectParser.ValueType.INT_OR_NULL
        );
        PARSER.declareString(Builder::setVectorEncoding, VECTOR_ENCODING_FIELD);
        PARSER.declareInt(Builder::setDimensions, DIMENSIONS_FIELD);
        PARSER.declareFieldArray(
            Builder::setEarlyTermination,
            (p, c) -> p.booleanValue(),
            EARLY_TERMINATION_FIELD,
            ObjectParser.ValueType.VALUE_ARRAY
        );
        PARSER.declareFieldArray(Builder::setPostFilter, (p, c) -> p.booleanValue(), POST_FILTER_FIELD, ObjectParser.ValueType.VALUE_ARRAY);
        PARSER.declareFloatArray(Builder::setFilterSelectivity, FILTER_SELECTIVITY_FIELD);
        PARSER.declareLongArray(Builder::setSeed, SEED_FIELD);
        PARSER.declareString(Builder::setMergePolicy, MERGE_POLICY_FIELD);
        PARSER.declareDouble(Builder::setWriterBufferMb, WRITER_BUFFER_MB_FIELD);
        PARSER.declareInt(Builder::setWriterMaxBufferedDocs, WRITER_BUFFER_DOCS_FIELD);
        PARSER.declareInt(Builder::setForceMergeMaxNumSegments, FORCE_MERGE_MAX_NUM_SEGMENTS_FIELD);
        PARSER.declareBoolean(Builder::setOnDiskRescore, ON_DISK_RESCORE_FIELD);
        PARSER.declareBoolean(Builder::setOnDiskMerge, ON_DISK_MERGE_FIELD);
        PARSER.declareBoolean(Builder::setDoPrecondition, DO_PRECONDITION);
        PARSER.declareInt(Builder::setPreconditioningBlockDims, PRECONDITIONING_BLOCK_DIMS);
        PARSER.declareFieldArray(Builder::setFilterCached, (p, c) -> p.booleanValue(), FILTER_CACHED, ObjectParser.ValueType.VALUE_ARRAY);
        PARSER.declareObjectArray(Builder::setSearchParams, (p, c) -> SearchParameters.fromXContent(p), SEARCH_PARAMS);
        PARSER.declareInt(Builder::setMergeWorkers, MERGE_WORKERS_FIELD);
        PARSER.declareInt(Builder::setFlatVectorThreshold, FLAT_VECTOR_THRESHOLD);
        PARSER.declareInt(Builder::setSecondaryClusterSize, SECONDARY_CLUSTER_SIZE);
        PARSER.declareField(Builder::setAutoCalibrate, XContentParser::text, AUTO_CALIBRATE_FIELD, ObjectParser.ValueType.BOOLEAN);
        PARSER.declareString(Builder::setDirectoryType, DIRECTORY_TYPE_FIELD);
        PARSER.declareInt(Builder::setNumDeletedDocs, NUM_DELETED_DOCS_FIELD);
        PARSER.declareLong(Builder::setDeleteSeed, DELETE_SEED_FIELD);
        PARSER.declareFieldArray(Builder::setExact, (p, c) -> p.booleanValue(), EXACT_FIELD, ObjectParser.ValueType.VALUE_ARRAY);
        PARSER.declareFieldArray(
            Builder::setExactQuantized,
            (p, c) -> p.booleanValue(),
            EXACT_QUANTIZED_FIELD,
            ObjectParser.ValueType.VALUE_ARRAY
        );
        PARSER.declareFloat(Builder::setProjectedDimsFraction, PROJECTED_DIMS_FRACTION_FIELD);
        PARSER.declareInt(Builder::setMaxProjectedDims, MAX_PROJECTED_DIMS_FIELD);
        PARSER.declareString(Builder::setQuantizationType, QUANTIZATION_TYPE_FIELD);
    }

    public boolean autoCalibrate() {
        return autoCalibrationProfile != IvfAutoCalibrationProfile.DISABLED;
    }

    public int numberOfSearchRuns() {
        return searchParams.size();
    }

    public static String exampleFormatForHelp() {
        var b = new TestConfiguration.Builder().setDimensions(64)
            .setDocVectors(List.of("/doc/vectors/path"))
            .setQueryVectors("/query/vectors/path")
            .setNumCandidates(List.of(100, 1000))
            .setEarlyTermination(List.of(Boolean.TRUE, Boolean.FALSE));

        return Strings.toString(b, true, false);
    }

    public static String formattedParameterHelp() {
        List<ParameterHelp> params = List.of(
            new ParameterHelp(
                "dataset",
                "object",
                "Optional. {\"gcp\": {\"name\": \"...\"}}, "
                    + "{\"file\": {\"doc_vectors\": [...], \"query_vectors\": \"...\"}}, "
                    + "or {\"partition_generated\": {\"num_partitions\": N, "
                    + "\"partition_distribution\": \"uniform|zipf\", \"generator_seed\": L}}."
            ),
            new ParameterHelp("doc_vectors", "array[string]", "Required. Paths to document vectors files used for indexing."),
            new ParameterHelp("query_vectors", "string", "Optional. Path to query vectors file; omit to skip searches."),
            new ParameterHelp("num_docs", "int", "Number of documents to index."),
            new ParameterHelp(
                "num_deleted_docs",
                "int",
                "Number of indexed documents to delete after indexing (0 by default). Uses delete_seed to pick which documents."
            ),
            new ParameterHelp("delete_seed", "long", "Random seed used to select which documents are deleted."),
            new ParameterHelp("num_queries", "int", "Number of queries to run from the query vectors file."),
            new ParameterHelp("index_type", "string", "Index type: hnsw, flat, ivf, or gpu_hnsw."),
            new ParameterHelp("ivf_cluster_size", "int", "IVF: number of clusters."),
            new ParameterHelp("secondary_cluster_size", "int", "IVF: centroids per parent cluster; -1 uses the format default."),
            new ParameterHelp("hnsw_m", "int", "HNSW: M parameter (graph degree)."),
            new ParameterHelp("hnsw_ef_construction", "int", "HNSW: efConstruction parameter."),
            new ParameterHelp("index_threads", "int", "Number of threads used for indexing."),
            new ParameterHelp("reindex", "boolean", "Whether to build a new index from the document vectors."),
            new ParameterHelp("force_merge", "boolean", "Whether to force-merge the index after indexing."),
            new ParameterHelp("force_merge_max_num_segments", "int", "Force-merge target number of segments."),
            new ParameterHelp(
                "vector_space",
                "string",
                "Similarity: euclidean, maximum_inner_product, dot_product, or cosine. "
                    + "If cosine is selected with float vectors, vectors are L2-normalized and dot_product is used internally."
            ),
            new ParameterHelp("quantize_bits", "int", "Quantization bits; valid values depend on index_type."),
            new ParameterHelp(
                "query_quantize_bits",
                "int",
                "Optional IVF query quantization bits. For quantize_bits=1, use 1 for symmetric 1-bit query "
                    + "(default when omitted is 4-bit asymmetric query)."
            ),
            new ParameterHelp("vector_encoding", "string", "Vector encoding: byte, float32, or bfloat16."),
            new ParameterHelp("dimensions", "int", "Vector dimensions; -1 uses dimensions from the vector file."),
            new ParameterHelp("merge_policy", "string", "Merge policy: tiered, log_byte, log_doc, or no."),
            new ParameterHelp("merge_workers", "int", "Number of merge worker threads for vector formats."),
            new ParameterHelp("writer_buffer_mb", "double", "Index writer RAM buffer size in MB."),
            new ParameterHelp("writer_buffer_docs", "int", "Max buffered docs before flush; -1 disables auto flush by docs."),
            new ParameterHelp("on_disk_rescore", "boolean", "Search: enable on-disk rescore for search."),
            new ParameterHelp("on_disk_merge", "boolean", "GPU HNSW bbq: read the source raw vectors with direct I/O on merge."),
            new ParameterHelp("precondition", "boolean", "IVF: apply preconditioning prior to indexing."),
            new ParameterHelp("preconditioning_block_dims", "int", "IVF: block dimensions used for preconditioning."),
            new ParameterHelp(
                "auto_calibrate",
                "boolean|string",
                "ivf only: enable per-segment manifold calibration on merge (experimental; "
                    + "requires sufficient vectors per segment for calibration to take effect). "
                    + "true uses the default profile for the current index version; or one of disabled, iso_sizing, quality."
            ),
            new ParameterHelp("num_candidates", "array[int]", "HNSW: number of candidates (efSearch) to consider per query."),
            new ParameterHelp("k", "array[int]", "Search: top K results to return."),
            new ParameterHelp("visit_percentage", "array[double]", "IVF: percentage of IVF index to visit (0.0-100.0)."),
            new ParameterHelp("over_sampling_factor", "array[float]", "Search: oversampling factor for approximate search."),
            new ParameterHelp("search_threads", "array[int]", "Search: threads per searcher."),
            new ParameterHelp("num_searchers", "array[int]", "Search: number of parallel searchers."),
            new ParameterHelp("filter_selectivity", "array[float]", "Search: filter selectivity (0.0-1.0)."),
            new ParameterHelp("filter_cache", "array[boolean]", "Search: whether filters are cached."),
            new ParameterHelp("early_termination", "array[boolean]", "Search: allow early termination when possible."),
            new ParameterHelp("seed", "array[long]", "Search: random seed used random filters."),
            new ParameterHelp(
                "exact",
                "array[boolean]",
                "Search: run exact (brute-force) search via DenseVectorQuery instead of the index's "
                    + "approximate search, regardless of index_type."
            ),
            new ParameterHelp(
                "exact_quantized",
                "array[boolean]",
                "Search: when exact is true, score quantized vectors. Requires quantize_bits and is not supported for IVF."
            ),
            new ParameterHelp(
                "search_params",
                "array[object]",
                "Explicit per-search settings; each object may include search fields like num_candidates, k, and visit_percentage."
            ),
            new ParameterHelp(
                "directory_type",
                "string",
                "Directory type: default (mmap), frozen (searchable snapshot), stateless (stateless search-node read path), "
                    + "stateless-index (stateless indexing-node read path; requires reindex=true and rebuilds its own index path "
                    + "on every run), or custom types registered by external wrappers."
            )
        );

        int[] lengths = new int[] { "parameter".length(), "type".length(), "description".length() };
        for (ParameterHelp param : params) {
            lengths[0] = Math.max(lengths[0], param.name.length());
            lengths[1] = Math.max(lengths[1], param.type.length());
        }

        StringBuilder sb = new StringBuilder();
        sb.append("Configuration parameters:");
        sb.append("\n");
        sb.append(formatParamRow(lengths, "parameter", "type", "description"));
        sb.append("\n");
        sb.append(formatParamRow(lengths, Arrays.stream(lengths).mapToObj("-"::repeat).toArray(String[]::new)));
        sb.append("\n");
        for (ParameterHelp param : params) {
            sb.append(formatParamRow(lengths, param.name, param.type, param.description));
            sb.append("\n");
        }
        sb.append("\n");
        sb.append(
            "Notes: array parameters are combined as a cartesian product to define multiple search runs. "
                + "If you use search_params, do not provide multiple values for array parameters."
        );
        return sb.toString();
    }

    private static String formatParamRow(int[] entryLengths, String... entries) {
        assert entries.length == entryLengths.length;
        return Strings.format(
            Arrays.stream(entryLengths).mapToObj(l -> "%-" + l + "s").collect(Collectors.joining("  ")),
            (Object[]) entries
        );
    }

    private record ParameterHelp(String name, String type, String description) {}

    public static String listDatasets() throws IOException {
        var datasets = datasets();

        int[] lengths = new int[] { "dataset".length(), "docs".length(), "queries".length(), "dims".length(), "space".length() };
        for (Map.Entry<String, String[]> entry : datasets.entrySet()) {
            lengths[0] = Math.max(lengths[0], entry.getKey().length());
            lengths[1] = Math.max(lengths[1], entry.getValue()[0].length());
            lengths[2] = Math.max(lengths[2], entry.getValue()[1].length());
            lengths[3] = Math.max(lengths[3], entry.getValue()[2].length());
            lengths[4] = Math.max(lengths[4], entry.getValue()[3].length());
        }

        System.out.println(formatParamRow(lengths, "Dataset", "docs", "queries", "dims", "space"));
        System.out.println(formatParamRow(lengths, Arrays.stream(lengths).mapToObj("-"::repeat).toArray(String[]::new)));
        return datasets.entrySet()
            .stream()
            .map(e -> formatParamRow(lengths, e.getKey(), e.getValue()[0], e.getValue()[1], e.getValue()[2], e.getValue()[3]))
            .collect(Collectors.joining("\n"));
    }

    private static Map<String, String[]> datasets() throws IOException {
        final String cloudProjectId = "benchmarking";
        final String datasetBucket = "knnindextester";

        try (Storage storage = StorageOptions.newBuilder().setProjectId(cloudProjectId).build().getService()) {
            Map<String, String[]> datasets = new TreeMap<>();
            var page = storage.list(datasetBucket);

            while (true) {
                for (Blob blob : page.iterateAll()) {
                    String name = blob.getName();
                    int slash = name.indexOf('/');

                    String dataset = name.substring(0, slash);
                    String descriptor = name.substring(slash + 1);
                    if (descriptor.equals(dataset + ".json")) {
                        Map<?, ?> dsData;
                        try (
                            XContentParser parser = XContentType.JSON.xContent()
                                .createParser(XContentParserConfiguration.EMPTY, blob.getContent())
                        ) {
                            dsData = parser.map();
                        }

                        datasets.put(
                            dataset,
                            new String[] {
                                String.valueOf(dsData.get("num_doc_vectors")),
                                String.valueOf(dsData.get("num_query_vectors")),
                                String.valueOf(dsData.get("dimensions")),
                                String.valueOf(dsData.get("vector_space")) }
                        );
                    }
                }

                if (page.hasNextPage() == false) {
                    break;
                }
                page = page.getNextPage();
            }

            return datasets;
        } catch (Exception e) {
            throw new IOException("Failed to list datasets from gs://" + datasetBucket, e);
        }
    }

    static class Builder implements ToXContentObject {
        private DatasetConfig datasetConfig;
        private String dataDir = ".data";
        private List<Path> docVectors;
        private Path queryVectors;
        private Integer numDocs;
        private Integer numQueries;
        private KnnIndexTester.IndexType indexType = KnnIndexTester.IndexType.HNSW;
        private List<Integer> numCandidates = List.of(1000);
        private List<Integer> k = List.of(10);
        private List<Double> visitPercentages = List.of(1.0);
        private int ivfClusterSize = ESNextDiskBBQVectorsFormat.DEFAULT_VECTORS_PER_CLUSTER;
        private List<Float> overSamplingFactor = List.of(0f);
        private int hnswM = 16;
        private int hnswEfConstruction = 200;
        private List<Integer> searchThreads = List.of(1);
        private List<Integer> numSearchers = List.of(1);
        private int indexThreads = 1;
        private boolean reindex = false;
        private boolean forceMerge = false;
        private int forceMergeMaxNumSegments = 1;
        private VectorSimilarityFunction vectorSpace;
        private Integer quantizeBits = null;
        private Integer queryQuantizeBits = null;
        private KnnIndexTester.VectorEncoding vectorEncoding = KnnIndexTester.VectorEncoding.FLOAT32;
        private int dimensions;
        private List<Boolean> earlyTermination = List.of(Boolean.FALSE);
        private List<Boolean> postFilter = List.of(Boolean.FALSE);
        private List<Float> filterSelectivity = List.of(1f);
        private List<Long> seed = List.of(1751900822751L);
        private KnnIndexTester.MergePolicyType mergePolicy = null;
        private double writerBufferSizeInMb = DEFAULT_WRITER_BUFFER_MB;
        private boolean onDiskRescore = false;
        private boolean onDiskMerge = false;
        private boolean doPrecondition = false;
        private int preconditioningBlockDims = 64;
        private List<Boolean> filterCached = List.of(Boolean.TRUE);
        private List<SearchParameters.Builder> searchParams = null;
        private int numMergeWorkers = 1;
        private int numQuantizerWorkers = Runtime.getRuntime().availableProcessors() / 2;
        private int flatVectorThreshold = -1; // -1 mean use default (vectorPerCluster * 3)
        private int secondaryClusterSize = -1;
        private IvfAutoCalibrationProfile autoCalibrationProfile = IvfAutoCalibrationProfile.DISABLED;
        private int flatIndexThreshold = -1; // use format's default threshold
        private String directoryType = "default";
        private int numDeletedDocs = 0;
        private long deleteSeed = 1751900822751L;
        private List<Boolean> exact = List.of(Boolean.FALSE);
        private List<Boolean> exactQuantized = List.of(Boolean.FALSE);
        // unset means ASH derives the bits and projected dims from the vector dimension, as the mapping does by default
        private Float projectedDimsFraction = null;
        private Integer maxProjectedDims = null;
        private String quantizationType = "osq";

        /**
         * Elasticsearch does not set this explicitly, and in Lucene this setting is
         * disabled by default (writer flushes by RAM usage).
         */
        private int writerMaxBufferedDocs = IndexWriterConfig.DISABLE_AUTO_FLUSH;

        public Builder setDatasetConfig(DatasetConfig datasetConfig) {
            this.datasetConfig = datasetConfig;
            return this;
        }

        DatasetConfig datasetConfig() {
            return datasetConfig;
        }

        public Builder setDataDir(String dataDir) {
            this.dataDir = dataDir;
            return this;
        }

        public Builder setDocVectors(List<String> docVectors) {
            if (docVectors == null || docVectors.isEmpty()) {
                throw new IllegalArgumentException("Document vectors path must be provided");
            }
            // Convert list of strings to list of Paths
            this.docVectors = docVectors.stream().map(PathUtils::get).toList();
            return this;
        }

        public Builder setMergeWorkers(int numMergeWorkers) {
            this.numMergeWorkers = numMergeWorkers;
            return this;
        }

        public Builder setFlatVectorThreshold(int flatVectorThreshold) {
            this.flatVectorThreshold = flatVectorThreshold;
            return this;
        }

        public Builder setQueryVectors(String queryVectors) {
            this.queryVectors = PathUtils.get(queryVectors);
            return this;
        }

        public Builder setNumDocs(int numDocs) {
            this.numDocs = numDocs;
            return this;
        }

        public Builder setNumQueries(int numQueries) {
            this.numQueries = numQueries;
            return this;
        }

        public Builder setIndexType(String indexType) {
            this.indexType = KnnIndexTester.IndexType.valueOf(indexType.toUpperCase(Locale.ROOT));
            return this;
        }

        public Builder setNumCandidates(List<Integer> numCandidates) {
            this.numCandidates = numCandidates;
            return this;
        }

        public Builder setK(List<Integer> k) {
            this.k = k;
            return this;
        }

        public Builder setVisitPercentages(List<Double> visitPercentages) {
            this.visitPercentages = visitPercentages;
            return this;
        }

        public Builder setIvfClusterSize(int ivfClusterSize) {
            this.ivfClusterSize = ivfClusterSize;
            return this;
        }

        public Builder setOverSamplingFactor(List<Float> overSamplingFactor) {
            this.overSamplingFactor = overSamplingFactor;
            return this;
        }

        public Builder setHnswM(int hnswM) {
            this.hnswM = hnswM;
            return this;
        }

        public Builder setHnswEfConstruction(int hnswEfConstruction) {
            this.hnswEfConstruction = hnswEfConstruction;
            return this;
        }

        public Builder setFlatIndexThreshold(int flatIndexThreshold) {
            this.flatIndexThreshold = flatIndexThreshold;
            return this;
        }

        public Builder setSearchThreads(List<Integer> searchThreads) {
            this.searchThreads = searchThreads;
            return this;
        }

        public Builder setNumSearchers(List<Integer> numSearchers) {
            this.numSearchers = numSearchers;
            return this;
        }

        public Builder setIndexThreads(int indexThreads) {
            this.indexThreads = indexThreads;
            return this;
        }

        public Builder setReindex(boolean reindex) {
            this.reindex = reindex;
            return this;
        }

        public Builder setForceMerge(boolean forceMerge) {
            this.forceMerge = forceMerge;
            return this;
        }

        public Builder setVectorSpace(String vectorSpace) {
            this.vectorSpace = VectorSimilarityFunction.valueOf(vectorSpace.toUpperCase(Locale.ROOT));
            return this;
        }

        public Builder setQuantizeBits(Integer quantizeBits) {
            this.quantizeBits = quantizeBits;
            return this;
        }

        public Builder setQueryQuantizeBits(Integer queryQuantizeBits) {
            this.queryQuantizeBits = queryQuantizeBits;
            return this;
        }

        public Builder setVectorEncoding(String vectorEncoding) {
            this.vectorEncoding = KnnIndexTester.VectorEncoding.valueOf(vectorEncoding.toUpperCase(Locale.ROOT));
            return this;
        }

        public Builder setDimensions(int dimensions) {
            this.dimensions = dimensions;
            return this;
        }

        public Builder setEarlyTermination(List<Boolean> patience) {
            this.earlyTermination = patience;
            return this;
        }

        public Builder setPostFilter(List<Boolean> postFilter) {
            this.postFilter = postFilter;
            return this;
        }

        public Builder setFilterSelectivity(List<Float> filterSelectivity) {
            this.filterSelectivity = filterSelectivity;
            return this;
        }

        public Builder setSeed(List<Long> seed) {
            this.seed = seed;
            return this;
        }

        public Builder setMergePolicy(String mergePolicy) {
            this.mergePolicy = KnnIndexTester.MergePolicyType.valueOf(mergePolicy.toUpperCase(Locale.ROOT));
            return this;
        }

        public Builder setWriterBufferMb(double writerBufferSizeInMb) {
            this.writerBufferSizeInMb = writerBufferSizeInMb;
            return this;
        }

        public Builder setWriterMaxBufferedDocs(int writerMaxBufferedDocs) {
            this.writerMaxBufferedDocs = writerMaxBufferedDocs;
            return this;
        }

        public Builder setForceMergeMaxNumSegments(int forceMergeMaxNumSegments) {
            this.forceMergeMaxNumSegments = forceMergeMaxNumSegments;
            return this;
        }

        public Builder setOnDiskRescore(boolean onDiskRescore) {
            this.onDiskRescore = onDiskRescore;
            return this;
        }

        public Builder setOnDiskMerge(boolean onDiskMerge) {
            this.onDiskMerge = onDiskMerge;
            return this;
        }

        public Builder setDoPrecondition(boolean doPrecondition) {
            this.doPrecondition = doPrecondition;
            return this;
        }

        public Builder setPreconditioningBlockDims(int preconditioningBlockDims) {
            this.preconditioningBlockDims = preconditioningBlockDims;
            return this;
        }

        public Builder setFilterCached(List<Boolean> filterCached) {
            this.filterCached = filterCached;
            return this;
        }

        public Builder setSearchParams(List<SearchParameters.Builder> searchParams) {
            this.searchParams = searchParams;
            return this;
        }

        public Builder setSecondaryClusterSize(int secondaryClusterSize) {
            this.secondaryClusterSize = secondaryClusterSize;
            return this;
        }

        public Builder setAutoCalibrate(String autoCalibrate) {
            this.autoCalibrationProfile = DenseVectorAutoCalibrate.parse(
                autoCalibrate,
                IndexVersion.current(),
                feature -> true,
                KnnIndexer.VECTOR_FIELD
            ).profile();
            return this;
        }

        public Builder setDirectoryType(String directoryType) {
            this.directoryType = directoryType.toLowerCase(Locale.ROOT);
            return this;
        }

        public Builder setNumDeletedDocs(int numDeletedDocs) {
            this.numDeletedDocs = numDeletedDocs;
            return this;
        }

        public Builder setDeleteSeed(long deleteSeed) {
            this.deleteSeed = deleteSeed;
            return this;
        }

        public Builder setExact(List<Boolean> exact) {
            this.exact = exact;
            return this;
        }

        public Builder setExactQuantized(List<Boolean> exactQuantized) {
            this.exactQuantized = exactQuantized;
            return this;
        }

        public void setProjectedDimsFraction(float projectedDimsFraction) {
            this.projectedDimsFraction = projectedDimsFraction;
        }

        public void setMaxProjectedDims(int maxProjectedDims) {
            this.maxProjectedDims = maxProjectedDims;
        }

        public void setQuantizationType(String quantizationType) {
            this.quantizationType = quantizationType;
        }

        /*
         * Each dataset has a descriptor file, expected to be at gs://<bucket>/<dataset>/<dataset>.json, with contents of:
           {
             "data": [
               "<corpus_1>.fvec",
               "<corpus_2>.fvec"
             ],
             "queries": "<queries>.fvec",
             "vector_encoding": "float32", // optional, default float32
             "dimensions": 512,
             "vector_space": "cosine",
             "num_doc_vectors": 10000000,
             "num_query_vectors": 5000
           }
         */
        private void resolveDataset(String dataset) throws Exception {
            final String cloudProjectId = "benchmarking";
            final String datasetBucket = "knnindextester";

            Path dataDir = PathUtils.get(this.dataDir).toAbsolutePath();
            Map<?, ?> dsData;
            List<Path> data;
            Path queries;

            try (Storage storage = StorageOptions.newBuilder().setProjectId(cloudProjectId).build().getService()) {
                // get the dataset descriptor file
                BlobId id = BlobId.fromGsUtilUri(Strings.format("gs://%s/%s/%2$s.json", datasetBucket, dataset));
                KnnIndexTester.logger.info("Loading dataset descriptor {}...", id.toGsUtilUri());
                Blob blob = storage.get(id);
                if (blob == null) {
                    throw new IllegalArgumentException("Dataset descriptor " + id.toGsUtilUri() + " not found");
                }

                try (
                    XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, blob.getContent())
                ) {
                    dsData = parser.map();
                }

                // grab the data files from storage if needed
                List<String> dsFiles = ((List<?>) dsData.get("data")).stream()
                    .map(f -> Strings.format("gs://%s/%s/%s", datasetBucket, dataset, f))
                    .toList();
                data = downloadFromGoogleCloud(storage, dsFiles, dataDir);
                queries = downloadFromGoogleCloud(
                    storage,
                    List.of(Strings.format("gs://%s/%s/%s", datasetBucket, dataset, dsData.get("queries"))),
                    dataDir
                ).getFirst();
            }

            Object vectorEncoding = dsData.get("vector_encoding");
            String vectorSpace = dsData.get("vector_space").toString();
            int numDocVectors = ((Number) dsData.get("num_doc_vectors")).intValue();
            int numQueryVectors = ((Number) dsData.get("num_query_vectors")).intValue();

            if (numDocs == null) {
                numDocs = numDocVectors;
            }
            if (numQueries == null) {
                numQueries = numQueryVectors;
            }

            if (numDocs > numDocVectors) {
                throw new IllegalArgumentException(numDocs + " docs requested, but only " + numDocVectors + " available");
            }
            KnnIndexTester.logger.info("Using {}/{} docs", numDocs, numDocVectors);
            if (numQueries > numQueryVectors) {
                throw new IllegalArgumentException(numQueries + " queries requested, but only " + numQueryVectors + " available");
            }
            KnnIndexTester.logger.info("Using {}/{} queries", numQueries, numQueryVectors);

            docVectors = data;
            queryVectors = queries;
            // vector encoding is optional (default float32)
            if (vectorEncoding != null) {
                setVectorEncoding(vectorEncoding.toString());
            }
            setDimensions(-1);  // dataset dimensions is documentation, the tester reads the dimensions from the fvec files
            // vector space might already be set explicitly from the config file
            if (this.vectorSpace == null) {
                setVectorSpace(vectorSpace);
            }
        }

        private static List<Path> downloadFromGoogleCloud(Storage storage, List<String> files, Path dest) throws Exception {
            if (Files.exists(dest) && !Files.isDirectory(dest)) {
                throw new IllegalArgumentException("Data path must be a directory");
            }

            List<Path> dataFiles = new ArrayList<>();
            for (String gsFile : files) {
                BlobId id = BlobId.fromGsUtilUri(gsFile);
                Blob blob = storage.get(id);
                if (blob == null) {
                    throw new IllegalArgumentException("Blob " + gsFile + " not found");
                }

                Path destFile = dest.resolve(id.getName());
                dataFiles.add(destFile);
                if (!Files.exists(destFile)) {
                    long totalBytes = blob.getSize();
                    KnnIndexTester.logger.info(
                        "Downloading {} to {} ({} MB)...",
                        gsFile,
                        destFile,
                        String.format(Locale.ROOT, "%.1f", totalBytes / (1024.0 * 1024.0))
                    );

                    // may need to create a subdirectory
                    Files.createDirectories(destFile.getParent());
                    try (OutputStream out = new ProgressOutputStream(Files.newOutputStream(destFile), totalBytes)) {
                        blob.downloadTo(out);
                    }
                } else {
                    KnnIndexTester.logger.info("Checking CRC32C for {}...", destFile.getFileName());
                    // check CRC32
                    String blobCrc32c = blob.getCrc32c();
                    if (blobCrc32c == null) {
                        KnnIndexTester.logger.warn("Skipping CRC32C check for {} (blob CRC32C not available)", gsFile);
                        continue;
                    }

                    String localCrc32c = computeFileCrc32cBase64(destFile);
                    if (!blobCrc32c.equals(localCrc32c)) {
                        throw new IllegalArgumentException(
                            "CRC32C mismatch on local file " + destFile + ". Check file, then delete to re-download"
                        );
                    }
                }
            }
            return dataFiles;
        }

        /**
         * Google Cloud Storage exposes CRC32C as base64-encoded big-endian 4 bytes.
         * This computes the CRC32C of the local file and encodes it in the same format.
         */
        private static String computeFileCrc32cBase64(Path file) throws IOException {
            final CRC32C crc32c = new CRC32C();
            final byte[] buffer = new byte[1024 * 1024];

            try (InputStream in = Files.newInputStream(file)) {
                for (int read; (read = in.read(buffer)) != -1;) {
                    crc32c.update(buffer, 0, read);
                }
            }

            long value = crc32c.getValue();
            byte[] be = new byte[] {
                (byte) ((value >>> 24) & 0xff),
                (byte) ((value >>> 16) & 0xff),
                (byte) ((value >>> 8) & 0xff),
                (byte) (value & 0xff) };
            return Base64.getEncoder().encodeToString(be);
        }

        public TestConfiguration build() throws Exception {
            switch (datasetConfig) {
                case DatasetConfig.GcpDataset gcpDataset -> resolveDataset(gcpDataset.name());
                case DatasetConfig.FileDataset fileDataset -> {
                    docVectors = fileDataset.docVectors().stream().map(PathUtils::get).toList();
                    if (fileDataset.queryVectors() != null) {
                        queryVectors = PathUtils.get(fileDataset.queryVectors());
                    }
                }
                case null, default -> {
                }
            }
            // specify some defaults here, so they can be set by the config file or dataset first
            if (vectorSpace == null) {
                vectorSpace = VectorSimilarityFunction.EUCLIDEAN;
            }
            boolean normalizeVectors = false;
            if (vectorSpace == VectorSimilarityFunction.COSINE && vectorEncoding != KnnIndexTester.VectorEncoding.BYTE) {
                KnnIndexTester.logger.info("vector_space=cosine: normalizing float vectors and using dot_product internally");
                vectorSpace = VectorSimilarityFunction.DOT_PRODUCT;
                normalizeVectors = true;
            }
            if (numDocs == null) {
                numDocs = 1000;
            }
            if (numQueries == null) {
                numQueries = 100;
            }

            switch (datasetConfig) {
                case RandomGenerated pg -> {
                    if (dimensions <= 0) {
                        throw new IllegalArgumentException("dimensions must be specified when using data generator");
                    }
                    if (docVectors == null) {
                        docVectors = List.of(PathUtils.get("generated-" + pg.numPartitions() + "-partitions"));
                    }
                }
                case null, default -> {
                    if (docVectors == null) {
                        throw new IllegalArgumentException("Dataset or document vectors path must be provided");
                    }
                }
            }
            if (dimensions <= 0 && dimensions != -1) {
                throw new IllegalArgumentException(
                    "dimensions must be a positive integer or -1 for when dimension is available in the vector file"
                );
            }
            if (vectorSpace == VectorSimilarityFunction.COSINE && vectorEncoding == KnnIndexTester.VectorEncoding.BYTE) {
                KnnIndexTester.logger.info("vector_space=cosine with byte vectors: using cosine directly (no normalization)");
            }
            if (autoCalibrationProfile != IvfAutoCalibrationProfile.DISABLED && indexType != KnnIndexTester.IndexType.IVF) {
                throw new IllegalArgumentException("auto_calibrate is only supported when index_type is ivf");
            }
            if (numDeletedDocs < 0) {
                throw new IllegalArgumentException("num_deleted_docs must be >= 0, but got: " + numDeletedDocs);
            }
            if (numDeletedDocs >= numDocs) {
                throw new IllegalArgumentException(
                    "num_deleted_docs must be less than num_docs, but got num_deleted_docs=" + numDeletedDocs + " and num_docs=" + numDocs
                );
            }

            // length of the longest array parameter
            int longestParam = longestParameter();
            if (longestParam > 1 && (searchParams != null && searchParams.isEmpty() == false)) {
                throw new IllegalArgumentException(
                    Strings.format(
                        "The %1$s option is incompatible with setting multiple values of %2$s. Use %1$s to control %2$s",
                        SEARCH_PARAMS,
                        VISIT_PERCENTAGE_FIELD
                    )
                );
            }

            List<SearchParameters> searchRuns = new ArrayList<>();
            if (searchParams == null || searchParams.isEmpty()) {
                validateExactQuantized(exactQuantized.contains(Boolean.TRUE));
                searchRuns.addAll(allCombinations());
            } else {
                // Using the search_param format.
                // Create a search run for each search param object
                var baseSearchParams = new SearchParameters(
                    numCandidates.getFirst(),
                    k.getFirst(),
                    visitPercentages.getFirst(),
                    overSamplingFactor.getFirst(),
                    searchThreads.getFirst(),
                    numSearchers.getFirst(),
                    filterSelectivity.getFirst(),
                    filterCached.getFirst(),
                    earlyTermination.getFirst(),
                    postFilter.getFirst(),
                    seed.getFirst(),
                    exact.getFirst(),
                    exactQuantized.getFirst()
                );

                for (var so : searchParams) {
                    var searchRun = so.buildWithDefaults(baseSearchParams);
                    validateExactQuantized(searchRun.exactQuantized());
                    searchRuns.add(searchRun);
                }
            }

            return new TestConfiguration(
                docVectors,
                queryVectors,
                numDocs,
                numQueries,
                indexType,
                ivfClusterSize,
                hnswM,
                hnswEfConstruction,
                indexThreads,
                reindex,
                forceMerge,
                vectorSpace,
                normalizeVectors,
                quantizeBits,
                queryQuantizeBits,
                vectorEncoding,
                dimensions,
                mergePolicy,
                writerBufferSizeInMb,
                writerMaxBufferedDocs,
                forceMergeMaxNumSegments,
                onDiskRescore,
                onDiskMerge,
                searchRuns,
                numMergeWorkers,
                numQuantizerWorkers,
                doPrecondition,
                preconditioningBlockDims,
                flatVectorThreshold,
                secondaryClusterSize,
                autoCalibrationProfile,
                directoryType,
                datasetConfig,
                numDeletedDocs,
                deleteSeed,
                projectedDimsFraction,
                maxProjectedDims,
                quantizationType
            );
        }

        private void validateExactQuantized(boolean enabled) {
            if (enabled == false) {
                return;
            }
            // IVF stores quantized codes in posting lists, so the codec's flat vector scorer reads raw vectors.
            if (indexType == KnnIndexTester.IndexType.IVF) {
                throw new IllegalArgumentException(
                    "exact_quantized is not supported for index_type: ivf because exact search scores raw vectors"
                );
            }
            if (quantizeBits == null) {
                throw new IllegalArgumentException("exact_quantized requires a quantized index with quantize_bits set");
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (datasetConfig != null) {
                datasetConfig.toXContent(builder, params);
            }
            if (!dataDir.equals(".data")) {
                builder.field(DATA_DIR_FIELD.getPreferredName(), dataDir);
            }
            if (docVectors != null) {
                List<String> docVectorsStrings = docVectors.stream().map(Path::toString).toList();
                builder.field(DOC_VECTORS_FIELD.getPreferredName(), docVectorsStrings);
            }
            if (queryVectors != null) {
                builder.field(QUERY_VECTORS_FIELD.getPreferredName(), queryVectors.toString());
            }
            builder.field(NUM_DOCS_FIELD.getPreferredName(), numDocs);
            builder.field(NUM_QUERIES_FIELD.getPreferredName(), numQueries);
            builder.field(INDEX_TYPE_FIELD.getPreferredName(), indexType.name().toLowerCase(Locale.ROOT));
            builder.field(NUM_CANDIDATES_FIELD.getPreferredName(), numCandidates);
            builder.field(K_FIELD.getPreferredName(), k);
            builder.field(VISIT_PERCENTAGE_FIELD.getPreferredName(), visitPercentages);
            builder.field(IVF_CLUSTER_SIZE_FIELD.getPreferredName(), ivfClusterSize);
            builder.field(OVER_SAMPLING_FACTOR_FIELD.getPreferredName(), overSamplingFactor);
            builder.field(HNSW_M_FIELD.getPreferredName(), hnswM);
            builder.field(HNSW_EF_CONSTRUCTION_FIELD.getPreferredName(), hnswEfConstruction);
            builder.field(SEARCH_THREADS_FIELD.getPreferredName(), searchThreads);
            builder.field(NUM_SEARCHERS_FIELD.getPreferredName(), numSearchers);
            builder.field(INDEX_THREADS_FIELD.getPreferredName(), indexThreads);
            builder.field(REINDEX_FIELD.getPreferredName(), reindex);
            builder.field(FORCE_MERGE_FIELD.getPreferredName(), forceMerge);
            if (vectorSpace != null) {
                builder.field(VECTOR_SPACE_FIELD.getPreferredName(), vectorSpace.name().toLowerCase(Locale.ROOT));
            }
            if (quantizeBits != null) {
                builder.field(QUANTIZE_BITS_FIELD.getPreferredName(), quantizeBits);
            }
            if (queryQuantizeBits != null) {
                builder.field(QUERY_QUANTIZE_BITS_FIELD.getPreferredName(), queryQuantizeBits);
            }
            builder.field(VECTOR_ENCODING_FIELD.getPreferredName(), vectorEncoding.name().toLowerCase(Locale.ROOT));
            builder.field(DIMENSIONS_FIELD.getPreferredName(), dimensions);
            builder.field(EARLY_TERMINATION_FIELD.getPreferredName(), earlyTermination);
            builder.field(POST_FILTER_FIELD.getPreferredName(), postFilter);
            builder.field(FILTER_SELECTIVITY_FIELD.getPreferredName(), filterSelectivity);
            builder.field(SEED_FIELD.getPreferredName(), seed);
            builder.field(WRITER_BUFFER_MB_FIELD.getPreferredName(), writerBufferSizeInMb);
            builder.field(WRITER_BUFFER_DOCS_FIELD.getPreferredName(), writerMaxBufferedDocs);
            builder.field(FORCE_MERGE_MAX_NUM_SEGMENTS_FIELD.getPreferredName(), forceMergeMaxNumSegments);
            builder.field(ON_DISK_RESCORE_FIELD.getPreferredName(), onDiskRescore);
            builder.field(ON_DISK_MERGE_FIELD.getPreferredName(), onDiskMerge);
            builder.field(FILTER_CACHED.getPreferredName(), filterCached);
            if (mergePolicy != null) {
                builder.field(MERGE_POLICY_FIELD.getPreferredName(), mergePolicy.name().toLowerCase(Locale.ROOT));
            }
            if (searchParams != null) {
                builder.field(SEARCH_PARAMS.getPreferredName(), searchParams);
            }
            builder.field(FLAT_VECTOR_THRESHOLD.getPreferredName(), flatVectorThreshold);
            builder.field(AUTO_CALIBRATE_FIELD.getPreferredName(), autoCalibrationProfile.toString());
            builder.field(DIRECTORY_TYPE_FIELD.getPreferredName(), directoryType);
            if (numDeletedDocs > 0) {
                builder.field(NUM_DELETED_DOCS_FIELD.getPreferredName(), numDeletedDocs);
            }
            if (deleteSeed != 1751900822751L) {
                builder.field(DELETE_SEED_FIELD.getPreferredName(), deleteSeed);
            }
            builder.field(EXACT_FIELD.getPreferredName(), exact);
            builder.field(EXACT_QUANTIZED_FIELD.getPreferredName(), exactQuantized);
            return builder.endObject();
        }

        int longestParameter() {
            var lengths = List.of(
                numCandidates.size(),
                k.size(),
                visitPercentages.size(),
                overSamplingFactor.size(),
                searchThreads.size(),
                numSearchers.size(),
                filterSelectivity.size(),
                filterCached.size(),
                earlyTermination.size(),
                postFilter.size(),
                seed.size(),
                exact.size(),
                exactQuantized.size()
            );
            return lengths.stream().max(Integer::compareTo).get();
        }

        List<SearchParameters> allCombinations() {
            return cartesianProduct(
                List.of(
                    numCandidates,
                    k,
                    visitPercentages,
                    overSamplingFactor,
                    searchThreads,
                    numSearchers,
                    filterSelectivity,
                    filterCached,
                    earlyTermination,
                    postFilter,
                    seed,
                    exact,
                    exactQuantized
                )
            ).stream()
                .map(
                    params -> new SearchParameters(
                        (Integer) params.get(0),
                        (Integer) params.get(1),
                        (Double) params.get(2),
                        (Float) params.get(3),
                        (Integer) params.get(4),
                        (Integer) params.get(5),
                        (Float) params.get(6),
                        (Boolean) params.get(7),
                        (Boolean) params.get(8),
                        (Boolean) params.get(9),
                        (Long) params.get(10),
                        (Boolean) params.get(11),
                        (Boolean) params.get(12)
                    )
                )
                .filter(sp -> sp.exact() || sp.exactQuantized() == false)
                .toList();
        }

        private static List<List<Object>> cartesianProduct(List<List<?>> lists) {
            List<List<Object>> result = new ArrayList<>();
            result.add(new ArrayList<>());

            for (List<?> list : lists) {
                List<List<Object>> temp = new ArrayList<>();
                for (List<Object> res : result) {
                    for (Object item : list) {
                        List<Object> newRes = new ArrayList<>(res);
                        newRes.add(item);
                        temp.add(newRes);
                    }
                }
                result = temp;
            }
            return result;
        }
    }

    /** An OutputStream wrapper that logs download progress at every 10% increment. */
    private static class ProgressOutputStream extends OutputStream {
        private final OutputStream delegate;
        private final long totalBytes;
        private long bytesWritten;
        private int lastReportedPct = -1;

        ProgressOutputStream(OutputStream delegate, long totalBytes) {
            this.delegate = delegate;
            this.totalBytes = totalBytes;
        }

        @Override
        public void write(int b) throws IOException {
            delegate.write(b);
            bytesWritten++;
            reportProgress();
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            delegate.write(b, off, len);
            bytesWritten += len;
            reportProgress();
        }

        private void reportProgress() {
            if (totalBytes <= 0) return;
            int pct = (int) (bytesWritten * 100 / totalBytes);
            if (pct / 10 > lastReportedPct / 10) {
                lastReportedPct = pct;
                KnnIndexTester.logger.info(
                    "  {}% ({} / {} MB)",
                    pct,
                    String.format(Locale.ROOT, "%.1f", bytesWritten / (1024.0 * 1024.0)),
                    String.format(Locale.ROOT, "%.1f", totalBytes / (1024.0 * 1024.0))
                );
            }
        }

        @Override
        public void flush() throws IOException {
            delegate.flush();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
