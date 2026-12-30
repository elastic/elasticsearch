/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.view.RestPutViewAction;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toMap;
import static org.elasticsearch.common.logging.LoggerMessageFormat.format;
import static org.elasticsearch.xpack.esql.CsvTestUtils.COMMA_ESCAPING_REGEX;
import static org.elasticsearch.xpack.esql.CsvTestUtils.ESCAPED_COMMA_SEQUENCE;
import static org.elasticsearch.xpack.esql.CsvTestUtils.multiValuesAwareCsvToStringArray;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.reader;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.EVAL_IN_SUBQUERY;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.METADATA_CLASS_AND_NAME;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.OUTER_METADATA_NULL_INJECTION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITHOUT_VIEW;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITH_VIEW;

public class CsvTestsDataLoader {

    static {
        // Ensure the logging factory is initialized before the static logger field below. When running standalone (via main() or
        // Gradle's loadCsvSpecData task), nothing has initialized the ES logging system before this class is loaded.
        LogConfigurator.configureESLogging();
    }

    private static final Logger logger = LogManager.getLogger(CsvTestsDataLoader.class);

    private static final int BULK_DATA_SIZE = 100_000;
    static final String DATA_STREAM_TEMPLATE_PREFIX = "csv-tests-";

    private static final RequestOptions DEPRECATED_DEFAULT_METRIC_WARNING_HANDLER = RequestOptions.DEFAULT.toBuilder()
        .setWarningsHandler(
            warnings -> warnings.stream()
                .anyMatch(
                    warning -> "Parameter [default_metric] is deprecated and will be removed in a future version".equals(warning) == false
                )
        )
        .build();

    /**
     * Every field of mapping-all-types.json that all-types.csv actually carries data for, except {@code keyword}, which the
     * {@code all_types_unmapped*} datasets keep mapped as an anchor. {@code semantic_text} and {@code dense_vector} stay mapped because
     * the CSV has no column for either.
     */
    private static final Map<String, String> ALL_TYPES_UNMAPPED_FIELDS = removeFields(
        "alias_integer",
        "boolean",
        "byte",
        "constant_keyword-foo",
        "date",
        "date_nanos",
        "double",
        "float",
        "half_float",
        "integer",
        "ip",
        "long",
        "scaled_float",
        "short",
        "text",
        "unsigned_long",
        "version",
        "wildcard"
    );

    public static final Map<String, TestDataset> CSV_DATASET = Stream.of(
        new TestDataset("employees", "mapping-default.json", "employees.csv").noSubfields(),
        new TestDataset("conv_from_keyword", "mapping-conv_from_keyword.json", "conv_from_keyword.csv"),
        new TestDataset("voyager", "mapping-voyager.json", "voyager.csv").noSubfields(),
        new TestDataset("employees_incompatible", "mapping-default-incompatible.json", "employees_incompatible.csv").noSubfields(),
        new TestDataset("employees_no_names", "mapping-default.json", "employees.csv").withTypeMapping(
            removeFields("first_name", "last_name")
        ).withDynamic("false").noSubfields(),
        new TestDataset("employees_gender_text", "mapping-default.json", "employees.csv").withTypeMapping(Map.of("gender", "text"))
            .noSubfields(),
        new TestDataset("employees_no_gender", "mapping-default.json", "employees.csv").withTypeMapping(removeFields("gender"))
            .withDynamic("false")
            .noSubfields(),
        new TestDataset("all_types", "mapping-all-types.json", "all-types.csv"),
        new TestDataset("all_types_no_short", "mapping-all-types.json", "all-types.csv").withTypeMapping(removeFields("short"))
            .withDynamic("false"),
        new TestDataset("all_types_short_as_long", "mapping-all-types.json", "all-types.csv").withTypeMapping(Map.of("short", "long")),
        // all_types_unmapped* : the all_types index with every typed column dropped from the mapping so each ES type appears
        // only as a _source key.
        new TestDataset("all_types_unmapped", "mapping-all-types.json", "all-types.csv").withTypeMapping(ALL_TYPES_UNMAPPED_FIELDS)
            .withDynamic("false"),
        new TestDataset("all_types_unmapped", "mapping-all-types.json", "all-types.csv").withIndex("all_types_unmapped_synthetic")
            .withTypeMapping(ALL_TYPES_UNMAPPED_FIELDS)
            .withDynamic("false")
            .withSetting("synthetic-source-settings.json"),
        new TestDataset("all_types_mv", "mapping-all-types.json", "all-types-mv.csv"),
        new TestDataset("hosts"),
        new TestDataset("hosts").withIndex("hosts_ip_is_kwd").withTypeMapping(Map.of("ip0", "keyword", "ip1", "keyword")),
        new TestDataset("apps"),
        new TestDataset("apps").withIndex("apps_short").withTypeMapping(Map.of("id", "short")),
        new TestDataset("languages"),
        new TestDataset("languages").withIndex("languages_lookup").withSetting("lookup-settings.json"),
        new TestDataset("languages").withIndex("languages_lookup_non_unique_key")
            .withSetting("lookup-settings.json")
            .withData("languages_non_unique_key.csv")
            .withDynamicTypeMapping(Map.of("country", "text")),
        new TestDataset(
            "languages_nested_fields",
            "mapping-languages_nested_fields.json",
            "languages_nested_fields.csv",
            "lookup-settings.json"
        ),
        new TestDataset("languages_mixed_numerics").withSetting("lookup-settings.json"),
        new TestDataset(
            "keyword_languages_lookup",
            "mapping-keyword_languages_lookup.json",
            "keyword_languages_lookup.csv",
            "lookup-settings.json"
        ),
        new TestDataset("ul_logs"),
        new TestDataset("mv_ports"),
        new TestDataset("sample_data"),
        new TestDataset("sample_data").withIndex("cloned_sample_data"),
        new TestDataset("partial_mapping_sample_data"),
        new TestDataset("partial_mapping_mv_sample_data", "mapping-partial_mapping_sample_data.json", "partial_mapping_mv_sample_data.csv"),
        new TestDataset("no_mapping_date_extract_fields", "mapping-no_mapping_sample_data.json", "date_extract_fields.csv"),
        new TestDataset(
            "partial_mapping_mv_no_source_sample_data",
            "mapping-partial_mapping_no_source_sample_data.json",
            "partial_mapping_mv_sample_data.csv"
        ),
        new TestDataset(
            "partial_message_types_lookup",
            "mapping-partial_message_types_lookup.json",
            "partial_message_types_lookup.csv",
            "lookup-settings.json"
        ),
        new TestDataset(
            "message_language_code_lookup",
            "mapping-message_language_code_lookup.json",
            "message_language_code_lookup.csv",
            "lookup-settings.json"
        ),
        new TestDataset("no_mapping_sample_data", "mapping-no_mapping_sample_data.json", "partial_mapping_sample_data.csv"),
        new TestDataset("unmapped_array_data", "mapping-unmapped_array_data.json", "unmapped_array_data.csv"),
        new TestDataset("unmapped_object_data", "mapping-unmapped_object_data.json", "unmapped_object_data.csv"),
        new TestDataset("nested_paths_mapped", "mapping-nested_paths_mapped.json", "nested_paths_mapped.csv"),
        new TestDataset("nested_paths_unmapped", "mapping-nested_paths_unmapped.json", "nested_paths_unmapped.csv"),
        new TestDataset("nested_orders", "mapping-nested_orders.json", "nested_orders.csv"),
        new TestDataset("nested_notes", "mapping-nested_notes.json", "nested_notes.csv"),
        new TestDataset("nested_dates_millis", "mapping-nested_dates_millis.json", "nested_dates_millis.csv"),
        new TestDataset("nested_dates_nanos", "mapping-nested_dates_nanos.json", "nested_dates_nanos.csv"),
        new TestDataset("nested_any_nulls", "mapping-nested_any_nulls.json", "nested_any_nulls.csv"),
        new TestDataset("mv_expand_mapped", "mapping-mv_expand_mapped.json", "mv_expand_mapped.csv"),
        new TestDataset("mv_expand_unmapped", "mapping-mv_expand_unmapped.json", "mv_expand_unmapped.csv"),
        new TestDataset("change_point_mapped", "mapping-change_point_mapped.json", "change_point_mapped.csv"),
        new TestDataset("change_point_unmapped", "mapping-change_point_unmapped.json", "change_point_unmapped.csv"),
        new TestDataset("flattened_paths_mapped", "mapping-flattened_paths_mapped.json", "flattened_paths_mapped.csv"),
        new TestDataset("flattened_paths_unmapped", "mapping-flattened_paths_unmapped.json", "flattened_paths_unmapped.csv"),
        new TestDataset("flattened_paths_keyword", "mapping-flattened_paths_keyword.json", "flattened_paths_keyword.csv"),
        new TestDataset("flattened_paths_lookup", "mapping-flattened_paths_lookup.json", "flattened_paths_lookup.csv").withSetting(
            "lookup-settings.json"
        ),
        new TestDataset("flattened_odd_keys", "mapping-flattened_odd_keys.json", "flattened_odd_keys.csv"),
        new TestDataset("unmapped_compound_outputs", "mapping-unmapped_compound_outputs.json", "unmapped_compound_outputs.csv"),
        new TestDataset("unmapped_compound_inputs", "mapping-unmapped_compound_inputs.json", "unmapped_compound_inputs.csv"),
        // Four indices that give the same conceptual "unmapped" field a different shape each, for LOAD_ALL multi-index expansion:
        // a foo leaf only, a bar leaf only, foo / bar / deep.leaf across separate documents (synthetic source), and a bare scalar plus a
        // foo array. All share mapping-unmapped_multi.json (dynamic:false, only id mapped) so the rest lands in _source / _ignored_source.
        new TestDataset("unmapped_multi_stored_foo", "mapping-unmapped_multi.json", "unmapped_multi_stored_foo.csv"),
        new TestDataset("unmapped_multi_stored_bar", "mapping-unmapped_multi.json", "unmapped_multi_stored_bar.csv"),
        new TestDataset(
            "unmapped_multi_synthetic",
            "mapping-unmapped_multi.json",
            "unmapped_multi_synthetic.csv",
            "synthetic-source-settings.json"
        ),
        new TestDataset("unmapped_multi_stored_mixed", "mapping-unmapped_multi.json", "unmapped_multi_stored_mixed.csv"),
        // Mapped sibling of the unmapped_multi_* indices: here unmapped.foo, unmapped.bar and unmapped.deep.leaf are keyword-mapped rather
        // than left in _source, so FROM unmapped_multi_* makes them partially mapped and LOAD_ALL merges the mapped and _source legs into
        // one column, while the bare scalar unmapped is an object here and stays fully unmapped (only its expansion can surface it).
        new TestDataset("unmapped_multi_mapped", "mapping-unmapped_multi_mapped.json", "unmapped_multi_mapped.csv"),
        new TestDataset("unmapped_multi_mapped_mixed", "mapping-unmapped_multi_mapped_mixed.json", "unmapped_multi_mapped_mixed.csv"),
        // unmapped_source* family: indices used to test LOAD_ALL with arrays of data inside _source, synthetic source, _source includes
        // and _source excludes, _source disabled
        // Indices whose mapping JSON carries a top-level "_source" block (disabled, excludes, includes) are skipped by the data loader
        // when supportsSourceFieldMapping=false (BWC / mixed-cluster runs); csv-spec tests against those indices must therefore also
        // gate on required_capability: source_field_mapping.
        new TestDataset("unmapped_source_stored", "mapping-unmapped_source.json", "unmapped_source.csv"),
        new TestDataset("unmapped_source_stored", "mapping-unmapped_source.json", "unmapped_source.csv").withIndex(
            "unmapped_source_synthetic"
        ).withSetting("synthetic-source-settings.json"),
        new TestDataset("unmapped_source_stored", "mapping-unmapped_source.json", "unmapped_source.csv").withIndex(
            "unmapped_source_synth_keep_arrays"
        ).withSetting("synthetic-source-keep-arrays-settings.json"),
        new TestDataset("unmapped_source_disabled", "mapping-unmapped_source_disabled.json", "unmapped_source.csv"),
        new TestDataset("unmapped_source_excludes", "mapping-unmapped_source_excludes.json", "unmapped_source.csv"),
        new TestDataset("unmapped_source_includes", "mapping-unmapped_source_includes.json", "unmapped_source.csv"),
        new TestDataset("unmapped_source_mapped", "mapping-unmapped_source_mapped.json", "unmapped_source.csv"),
        new TestDataset(
            "unmapped_source_subobjects_false",
            "mapping-unmapped_source_subobjects_false.json",
            "unmapped_source.csv",
            "synthetic-source-settings.json"
        ),
        new TestDataset("cross_mapping_a", "mapping-cross_mapping_a.json", "cross_mapping_a.csv"),
        new TestDataset("cross_mapping_b", "mapping-cross_mapping_b.json", "cross_mapping_b.csv"),
        new TestDataset("no_message_sample_data", "mapping-sample_data.json", "sample_data.csv").withTypeMapping(removeFields("message"))
            .withDynamic("false"),
        new TestDataset(
            "partial_mapping_no_source_sample_data",
            "mapping-partial_mapping_no_source_sample_data.json",
            "partial_mapping_sample_data.csv"
        ),
        new TestDataset(
            "partial_mapping_excluded_source_sample_data",
            "mapping-partial_mapping_excluded_source_sample_data.json",
            "partial_mapping_sample_data.csv"
        ),
        new TestDataset(
            "synthetic_source_partial_mapping",
            "mapping-partial_mapping_sample_data.json",
            "partial_mapping_sample_data.csv",
            "synthetic-source-settings.json"
        ),
        new TestDataset(
            "logsdb_partial_mapping",
            "mapping-partial_mapping_sample_data.json",
            "partial_mapping_sample_data.csv",
            "logsdb-settings.json"
        ),
        new TestDataset("mv_sample_data"),
        new TestDataset("event_alerts"),
        new TestDataset("event_logs"),
        new TestDataset("event_empty").noData(),
        new TestDataset("alerts"),
        new TestDataset("sample_data").withIndex("sample_data_str").withTypeMapping(Map.of("client_ip", "keyword")),
        new TestDataset("sample_data").withIndex("sample_data_ts_long")
            .withData("sample_data_ts_long.csv")
            .withTypeMapping(Map.of("@timestamp", "long")),
        new TestDataset("sample_data").withIndex("sample_data_ts_nanos")
            .withData("sample_data_ts_nanos.csv")
            .withTypeMapping(Map.of("@timestamp", "date_nanos")),
        new TestDataset("sample_data").withIndex("sample__data_ts_nanos_lookup")
            .withData("sample_data_ts_nanos.csv")
            .withTypeMapping(Map.of("@timestamp", "date_nanos"))
            .withSetting("lookup-settings.json"),
        new TestDataset("missing_ip_sample_data"),
        new TestDataset("clientips"),
        new TestDataset("clientips").withIndex("clientips_lookup").withSetting("lookup-settings.json"),
        new TestDataset("message_types"),
        new TestDataset("message_types").withIndex("message_types_lookup").withSetting("lookup-settings.json"),
        new TestDataset("hash_algorithms"),
        new TestDataset("firewall_logs").noData(),
        new TestDataset("threat_list").withSetting("lookup-settings.json").noData(),
        new TestDataset("app_logs").noData(),
        new TestDataset("service_owners").withSetting("lookup-settings.json").noData(),
        new TestDataset("system_metrics").noData(),
        new TestDataset("host_inventory").withSetting("lookup-settings.json").noData(),
        new TestDataset("ownerships").withSetting("lookup-settings.json").noData(),
        new TestDataset("client_cidr"),
        new TestDataset("ages"),
        new TestDataset("heights"),
        new TestDataset("decades"),
        new TestDataset("mv_decades"),
        new TestDataset("airports"),
        new TestDataset("airports").withIndex("airports_mp").withData("airports_mp.csv").withSetting("lookup-settings.json"),
        new TestDataset("airports_no_doc_values").withData("airports.csv"),
        new TestDataset("airports_not_indexed").withData("airports.csv"),
        new TestDataset("airports_not_indexed_nor_doc_values").withData("airports.csv"),
        new TestDataset("airports_web"),
        new TestDataset("countries_bbox"),
        new TestDataset("countries_bbox_web"),
        new TestDataset("airport_city_boundaries").withSetting("lookup-settings.json"),
        new TestDataset("cartesian_multipolygons"),
        new TestDataset("cartesian_multipolygons_no_doc_values").withData("cartesian_multipolygons.csv"),
        new TestDataset("multivalue_geometries"),
        new TestDataset("multivalue_points"),
        new TestDataset("date_nanos"),
        new TestDataset("date_nanos_union_types"),
        new TestDataset("k8s", "k8s-mappings.json", "k8s.csv").withSetting("k8s-settings.json"),
        new TestDataset(
            "metric_floating_point_dims",
            "metric-floating-point-dims-mappings.json",
            "metric-floating-point-dims.csv",
            "k8s-settings.json"
        ),
        // The flavor of k8s dataset ingested via Prometheus Remote Write.
        new TestDataset("prometheus-k8s", "prometheus-k8s-mappings.json", "prometheus-k8s.csv", "prometheus-k8s-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.FIX_TS_BLOCK_LOADER_PASSTHROUGH_ALIASING),
        new TestDataset("k8s_unmapped", "k8s-mappings.json", "k8s.csv").withSetting("k8s-settings.json")
            .withTypeMapping(removeFields("region", "event", "network.bytes_in", "network.cost", "network.eth0.tx"))
            .withDynamic("false"),
        // The same unmapped fields as k8s_unmapped, but in an index that stores its _source (the fields are read from it directly,
        // not rebuilt from _ignored_source) and in a downsampled-shaped one.
        new TestDataset("k8s_unmapped_stored_source", "k8s-mappings.json", "k8s.csv").withSetting("k8s-stored-source-settings.json")
            .withTypeMapping(removeFields("region", "event", "network.bytes_in", "network.cost", "network.eth0.tx"))
            .withDynamic("false"),
        new TestDataset("k8s_downsampled_unmapped", "k8s-downsampled-mappings.json", "k8s-downsampled.csv", "k8s-downsampled-settings.json")
            .withTypeMapping(removeFields("event", "network.bytes_in", "network.cost"))
            .withDynamic("false"),
        new TestDataset("k8s_nonexistent", "k8s-mappings.json", "k8s_nonexistent.csv").withSetting("k8s-settings.json")
            .withTypeMapping(removeFields("region", "event", "network.bytes_in", "network.cost", "network.eth0.tx"))
            .withDynamic("false"),
        new TestDataset("k8s_retyped", "k8s-mappings.json", "k8s.csv").withSetting("k8s-settings.json")
            .withTypeMapping(Map.of("network.bytes_in", "double", "network.cost", "long")),
        new TestDataset("datenanos-k8s", "k8s-mappings-date_nanos.json", "k8s.csv", "k8s-settings.json"),
        new TestDataset("k8s-downsampled", "k8s-downsampled-mappings.json", "k8s-downsampled.csv", "k8s-downsampled-settings.json"),
        new TestDataset("k8s_stored_source", "k8s-mappings.json", "k8s.csv").withSetting("k8s-stored-source-settings.json"),
        new TestDataset("empty-k8s", "k8s-extra-mappings.json", "k8s-empty.csv").withSetting("k8s-settings.json"),
        new TestDataset(
            "promql_classic_histogram",
            "mapping-promql-classic-histogram-passthrough.json",
            "promql_classic_histogram.csv",
            "promql_classic_histogram-settings.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.PROMQL_HISTOGRAM_QUANTILE),
        new TestDataset(
            "promql_histogram_no_le",
            "mapping-promql-histogram-no-le-passthrough.json",
            "promql_histogram_no_le.csv",
            "promql_histogram_no_le-settings.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.PROMQL_HISTOGRAM_QUANTILE),
        new TestDataset("otel-metrics", "otel-metrics-mappings.json", "k8s-otel.csv", "otel-metrics-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.FIX_TS_BLOCK_LOADER_PASSTHROUGH_ALIASING),
        new TestDataset("prom-metrics", "prom-metrics-mappings.json", "k8s-prometheus-remote-write.csv", "prom-metrics-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.FIX_TS_BLOCK_LOADER_PASSTHROUGH_ALIASING),
        // Metrics and their exemplars for the exemplars query setting. The names intentionally do not match the built-in
        // "metrics-*-*" / "exemplars-*.otel-*" data stream templates, so the test fixture controls their mappings and settings.
        new TestDataset(
            "metrics-cpu",
            "otel-exemplar-source-metrics-mappings.json",
            "exemplar-source-metrics.csv",
            "otel-metrics-settings.json"
        ).asDataStream().withRequiredCapabilities(EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE),
        new TestDataset("exemplars-cpu", "otel-exemplars-mappings.json", "exemplars.csv", "otel-metrics-settings.json").asDataStream()
            .withRequiredCapabilities(EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE),
        new TestDataset(
            "metrics-noexemplars",
            "otel-exemplar-source-metrics-mappings.json",
            "exemplar-source-metrics.csv",
            "otel-metrics-settings.json"
        ).asDataStream().withRequiredCapabilities(EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE),
        // Metrics with different fields than metrics-cpu and without an exemplar data stream (no exemplars-k8s data stream)
        new TestDataset("metrics-k8s", "k8s-mappings.json", "k8s.csv").asDataStream()
            .withSetting("k8s-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.EXEMPLARS_SETTING_RELEASE),
        new TestDataset(
            "promql-long-dimension",
            "promql-long-dimension-mappings.json",
            "promql-long-dimension.csv",
            "promql-long-dimension-settings.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.PROMQL_SORT_BY_LABEL),
        new TestDataset(
            "prom-metrics-name",
            "prom-metrics-name-mappings.json",
            "k8s-prometheus-name.csv",
            "prom-metrics-name-settings.json"
        ).withRequiredCapabilities(
            EsqlCapabilities.Cap.FIX_TS_BLOCK_LOADER_PASSTHROUGH_ALIASING,
            EsqlCapabilities.Cap.PROMQL_LABEL_FUNCTIONS
        ),
        new TestDataset("distances"),
        new TestDataset("addresses"),
        new TestDataset("addresses").withIndex("addresses_no_continent")
            .withTypeMapping(removeFields("city.country.continent"))
            .withDynamic("false"),
        new TestDataset("addresses").withIndex("addresses_text")
            .withTypeMapping(
                Map.of(
                    "street",
                    "text",
                    "number",
                    "text",
                    "zip_code",
                    "text",
                    "city.name",
                    "text",
                    "city.country.name",
                    "text",
                    "city.country.continent.name",
                    "text",
                    "city.country.continent.planet.name",
                    "text",
                    "city.country.continent.planet.galaxy",
                    "text"
                )
            ),
        new TestDataset("books").withSetting("books-settings.json"),
        new TestDataset("books_english", "mapping-books_english.json", "books.csv").withSetting("books-settings.json"),
        new TestDataset("text_state_mapped"),
        new TestDataset("text_state_unmapped", "mapping-text_state_mapped.json", "text_state_unmapped.csv").withTypeMapping(
            removeFields("txt")
        ).withDynamic("false"),
        new TestDataset("text_state_nonexistent", "mapping-text_state_mapped.json", "text_state_nonexistent.csv").withTypeMapping(
            removeFields("txt")
        ).withDynamic("false"),
        new TestDataset("normalized_keyword", "mapping-normalized_keyword.json", "normalized_keyword.csv").withSetting(
            "normalized_keyword-settings.json"
        ),
        new TestDataset("normalized_keyword_unmapped", "mapping-normalized_keyword.json", "normalized_keyword_unmapped.csv")
            .withTypeMapping(removeFields("kw"))
            .withDynamic("false"),
        new TestDataset("semantic_text").withInferenceEndpoints("test_sparse_inference", "test_dense_inference"),
        new TestDataset("logs").withSetting("logs-settings.json"),
        new TestDataset("dense_vector_text"),
        new TestDataset("mv_text"),
        new TestDataset("dense_vector"),
        new TestDataset("dense_vector").withIndex("dense_vector_unmapped")
            .withDynamic("false")
            .withTypeMapping(removeFields("float_vector")),
        new TestDataset("dense_vector_coalesce").withRequiredCapabilities(EsqlCapabilities.Cap.COALESCE_DENSE_VECTOR),
        new TestDataset("dense_vector_limit_by"),
        new TestDataset("dense_vector_bfloat16").withRequiredCapabilities(EsqlCapabilities.Cap.GENERIC_VECTOR_FORMAT),
        new TestDataset("dense_vector_arithmetic"),
        new TestDataset("knn_hex_vectors"),
        new TestDataset("knn_hex_flattened"),
        new TestDataset("web_logs"),
        new TestDataset("employees_no_mv", "mapping-default.json", "employees_no_mv.csv").noSubfields(),
        new TestDataset("mv_sample", "mapping-mv_sample.json", "mv_sample.csv"),
        new TestDataset("colors"),
        new TestDataset("colors_with_slice", "mapping-colors.json", "colors_with_slice.csv", "colors_with_slice-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.METADATA_SLICE),
        new TestDataset("colors_unmapped", "mapping-colors.json", "colors.csv").withTypeMapping(removeFields("rgb_vector"))
            .withDynamic("false"),
        new TestDataset("colors_cmyk").withSetting("lookup-settings.json"),
        new TestDataset("base_conversion"),
        new TestDataset("multi_column_joinable", "mapping-multi_column_joinable.json", "multi_column_joinable.csv"),
        new TestDataset(
            "multi_column_joinable_lookup",
            "mapping-multi_column_joinable_lookup.json",
            "multi_column_joinable_lookup.csv",
            "lookup-settings.json"
        ),
        new TestDataset("range_bounds_lookup").withSetting("lookup-settings.json"),
        new TestDataset("exp_histo_sample", "exp_histo_sample-mappings.json", "exp_histo_sample.csv", "exp_histo_sample-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.EXPONENTIAL_HISTOGRAM_TECH_PREVIEW),
        new TestDataset("tdigest_standard_index").withRequiredCapabilities(EsqlCapabilities.Cap.TDIGEST_TECH_PREVIEW),
        new TestDataset("histogram_standard_index").withRequiredCapabilities(EsqlCapabilities.Cap.HISTOGRAM_RELEASE_VERSION),
        new TestDataset("eql_test").withRequiredCapabilities(EsqlCapabilities.Cap.EQL_COMMAND),
        // EQL engine golden corpora, ported for differential validation of the EQL source command's typed pipeline.
        new TestDataset("endgame-140", "mapping-endgame-140.json", "endgame-140.csv", "endgame-140-settings.json").withRequiredCapabilities(
            EsqlCapabilities.Cap.EQL_COMMAND
        ),
        new TestDataset("sample1", "mapping-sample1.json", "sample1.csv", "sample-settings.json").withRequiredCapabilities(
            EsqlCapabilities.Cap.EQL_COMMAND
        ),
        new TestDataset("sample2", "mapping-sample2.json", "sample2.csv", "sample-settings.json").withRequiredCapabilities(
            EsqlCapabilities.Cap.EQL_COMMAND
        ),
        new TestDataset("sample3", "mapping-sample3.json", "sample3.csv", "sample-settings.json").withRequiredCapabilities(
            EsqlCapabilities.Cap.EQL_COMMAND
        ),
        new TestDataset(
            "tdigest_timeseries_index",
            "tdigest_timeseries_index-mappings.json",
            "tdigest_standard_index.csv",
            "tdigest_timeseries_index-settings.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.TDIGEST_TECH_PREVIEW, EsqlCapabilities.Cap.TDIGEST_TIME_SERIES_METRIC),
        new TestDataset(
            "histogram_timeseries_index",
            "mapping-histogram_time_series_index.json",
            "histogram_standard_index.csv",
            "settings-histogram_time_series_index.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.HISTOGRAM_RELEASE_VERSION),
        new TestDataset("many_numbers").withSetting("many_numbers-settings.json"),
        new TestDataset("few_series").withSetting("few_series-settings.json").withGeneratedData(FewSeriesData::generate),
        new TestDataset("many_series").withSetting("many_series-settings.json").withGeneratedData(ManySeriesData::generate),
        new TestDataset("mmr_text_vector_keyword"),
        new TestDataset("json_logs"),
        new TestDataset("network_direction_networks"),
        new TestDataset("flattened_otel_logs"),
        new TestDataset("flattened_many"),
        new TestDataset("flattened_keyed"),
        new TestDataset("path_lookup").withSetting("lookup-settings.json"),
        new TestDataset("flattened_typed").withRequiredCapabilities(EsqlCapabilities.Cap.FLATTENED_DATATYPE),
        new TestDataset("ts_flattened", "mapping-ts_flattened.json", "ts_flattened.csv", "ts_flattened-settings.json"),
        new TestDataset("ts_dense_vector", "mapping-ts_dense_vector.json", "ts_dense_vector.csv", "ts_dense_vector-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.DENSE_VECTOR_OVER_TIME_AGG_FUNCTIONS),
        new TestDataset("unmapped_sink", "mapping-unmapped_sink.json", "unmapped_sink.csv", "unmapped-sink-settings.json")
            .withRequiredCapabilities(EsqlCapabilities.Cap.FLATTENED_UNMAPPED_SINK_LOAD_V2),
        new TestDataset("unmapped_sink", "mapping-unmapped_sink.json", "unmapped_sink.csv", "unmapped-sink-columnar-stored-settings.json")
            .withIndex("unmapped_sink_columnar_stored")
            .withRequiredCapabilities(EsqlCapabilities.Cap.FLATTENED_UNMAPPED_SINK_LOAD_V2),
        new TestDataset("host_threat_list").withSetting("lookup-settings.json"),
        new TestDataset("host_info_lookup").withSetting("lookup-settings.json"),
        new TestDataset(
            "metric_temporality",
            "metric_temporality-mappings.json",
            "metric_temporality.csv",
            "metric_temporality-settings.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.TSDB_TEMPORALITY_SUPPORT_V9),
        new TestDataset("ts_window", "ts_window-mappings.json", "ts_window.csv", "ts_window-settings.json"),
        new TestDataset("ts_window", "ts_window-mappings.json", "ts_window.csv", "ts_window-settings.json").withIndex("ts_window_nanos")
            .withTypeMapping(Map.of("@timestamp", "date_nanos")),
        new TestDataset("date_extract_fields", "mapping-date_extract_fields.json", "date_extract_fields.csv"),
        new TestDataset("date_fn_fields", "mapping-date_fn_fields.json", "date_fn_fields.csv"),
        new TestDataset("trim_test"),
        new TestDataset(
            ".ml-anomalies-shared",
            ".ml-anomalies-shared-mappings.json",
            ".ml-anomalies-shared.csv",
            ".ml-anomalies-shared-settings.json"
        ).withRequiredCapabilities(EsqlCapabilities.Cap.ML_ANOMALIES),
        new TestDataset("app-events-2026-01", "mapping-app-events.json"),
        new TestDataset("app-events-2026-02", "mapping-app-events.json"),
        new TestDataset("app-events-2026-03", "mapping-app-events.json"),
        new TestDataset("app-events-2026-04", "mapping-app-events.json"),
        new TestDataset("app-events-2026-05", "mapping-app-events.json"),
        new TestDataset("app-events-2026-06", "mapping-app-events.json"),
        new TestDataset("app-events-2026-07", "mapping-app-events.json"),
        new TestDataset("app-events-2026-08", "mapping-app-events.json"),
        new TestDataset("app-events-2026-09", "mapping-app-events.json"),
        new TestDataset("app-events-2026-10", "mapping-app-events.json"),
        new TestDataset("app-events-2026-11", "mapping-app-events.json"),
        new TestDataset("auth-events-2026-q1", "mapping-app-events.json"),
        new TestDataset("auth-events-2026-q2", "mapping-app-events.json"),
        new TestDataset("auth-events-2026-q3", "mapping-app-events.json"),
        new TestDataset("auth-events-2026-q4", "mapping-app-events.json"),
        new TestDataset("nginx-access-2026", "mapping-web-access.json"),
        new TestDataset("apache-access-2026", "mapping-web-access.json"),
        new TestDataset("cdn-events-2026", "mapping-app-events.json"),
        new TestDataset("service_teams").withSetting("lookup-settings.json")
    ).collect(toMap(TestDataset::indexName, Function.identity()));

    // Developer flags for faster iteration when debugging specific csv-spec tests:
    // -Dtests.spec_indices=index1,index2 load only the specified dataset indices (enrich skipped unless spec_enrich_policies is set)
    // -Dtests.spec_enrich_policies=p1,p2 load only the specified enrich policies (overrides the spec_indices skipping of enrich)
    @Nullable
    private static final Set<String> specIndices = parseSetProperty("tests.spec_indices");
    @Nullable
    private static final Set<String> specEnrichPolicies = parseSetProperty("tests.spec_enrich_policies");

    public static final Map<String, EnrichConfig> ENRICH_POLICIES = Stream.of(
        new EnrichConfig("languages_policy", "enrich-policy-languages.json", "languages"),
        new EnrichConfig("clientip_policy", "enrich-policy-clientips.json", "clientips"),
        new EnrichConfig("client_cidr_policy", "enrich-policy-client_cidr.json", "client_cidr"),
        new EnrichConfig("ages_policy", "enrich-policy-ages.json", "ages"),
        new EnrichConfig("heights_policy", "enrich-policy-heights.json", "heights"),
        new EnrichConfig("decades_policy", "enrich-policy-decades.json", "decades"),
        new EnrichConfig("city_names", "enrich-policy-city_names.json", "airport_city_boundaries"),
        new EnrichConfig("city_boundaries", "enrich-policy-city_boundaries.json", "airport_city_boundaries"),
        new EnrichConfig("city_airports", "enrich-policy-city_airports.json", "airport_city_boundaries"),
        new EnrichConfig("city_locations", "enrich-policy-city_locations.json", "airport_city_boundaries"),
        new EnrichConfig("colors_policy", "enrich-policy-colors_cmyk.json", "colors_cmyk"),
        new EnrichConfig("flattened_attributes_policy", "enrich-policy-flattened_attributes.json", "flattened_paths_lookup")
    ).collect(toMap(EnrichConfig::policyName, Function.identity()));

    public static final Map<String, InferenceConfig> INFERENCE_CONFIGS = Stream.of(
        new InferenceConfig("test_sparse_inference", TaskType.SPARSE_EMBEDDING),
        new InferenceConfig("test_dense_inference", TaskType.TEXT_EMBEDDING),
        new InferenceConfig("test_embedding_inference", TaskType.EMBEDDING),
        new InferenceConfig("test_reranker", TaskType.RERANK),
        new InferenceConfig("test_completion", TaskType.COMPLETION),
        new InferenceConfig("test_decision", TaskType.DECISION)
    ).collect(toMap(InferenceConfig::id, Function.identity()));

    public static final Map<String, ViewConfig> VIEW_CONFIGS = Stream.of(
        new ViewConfig("country_addresses"),
        new ViewConfig("country_airports"),
        new ViewConfig("country_languages"),
        new ViewConfig("airports_mp_filtered"),
        new ViewConfig("employees_rehired"),
        new ViewConfig("employees_not_rehired"),
        new ViewConfig("employees_all"),
        new ViewConfig("fillnull_employees", List.of(EsqlCapabilities.Cap.FILLNULL)),
        new ViewConfig("eql_test_processes", List.of(EsqlCapabilities.Cap.EQL_COMMAND)),
        new ViewConfig("employees_extra"),
        new ViewConfig("employees_via_alias"),
        new ViewConfig("partial_mapping_view"),
        new ViewConfig("partial_mapping_view_message_wildcard"),
        new ViewConfig("partial_mapping_mv_view"),
        new ViewConfig("view_with_subquery"),
        new ViewConfig("view_fork_sample_data"),
        new ViewConfig("view_fork_employees"),
        new ViewConfig("view_in_subquery_with_fork", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("view_row_constants", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_ROW)),
        new ViewConfig("view_row_eval", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_ROW)),
        new ViewConfig("view_row_employees_subquery", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_ROW)),
        new ViewConfig("view_k8s_max_bytes_by_cluster", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS)),
        new ViewConfig("view_k8s_max_rate", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS)),
        new ViewConfig("view_k8s_downsampled_low_tx_count", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS)),
        new ViewConfig("view_k8s_early_window", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS)),
        new ViewConfig("view_k8s_downsampled_first_bucket", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS)),
        new ViewConfig("view_k8s_promql_absent_label", List.of(EsqlCapabilities.Cap.PROMQL_ABSENT_LABEL_MATCHING)),
        new ViewConfig(
            "view_k8s_bare_rate_by_tbucket",
            List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS, EsqlCapabilities.Cap.METRICS_GROUP_BY_ALL_WITH_TS_DIMENSIONS)
        ),
        new ViewConfig("view_k8s_mixed_subqueries", List.of(EsqlCapabilities.Cap.SUBQUERY_WITH_TS, EsqlCapabilities.Cap.SUBQUERY_WITH_ROW)),
        new ViewConfig("employees_in_subquery", List.of(WHERE_IN_SUBQUERY_WITHOUT_VIEW)),
        new ViewConfig("employees_in_eval_subquery", List.of(WHERE_IN_SUBQUERY_WITH_VIEW, EVAL_IN_SUBQUERY)),
        new ViewConfig("employees_in_subquery_stats", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_conjunction", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_disjunction", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_nested", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_view", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_stats_view", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_conjunction_view", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_disjunction_view", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("employees_in_subquery_nested_view", List.of(WHERE_IN_SUBQUERY_WITH_VIEW)),
        new ViewConfig("view_partial_mapping_sample_data"),
        new ViewConfig("view_sample_data"),
        new ViewConfig("view_country_wildcard"),
        new ViewConfig("no_mapping_view"),
        new ViewConfig("drop_unmapped_duration_wildcard_partial_mapping_view", List.of(EsqlCapabilities.Cap.SET_IN_VIEW_DEFINITIONS)),
        new ViewConfig("view_partial_mapping_loads_event_duration", List.of(EsqlCapabilities.Cap.SET_IN_VIEW_DEFINITIONS)),
        new ViewConfig("nested_partial_mapping_view"),
        new ViewConfig("view_flattened_paths_mapped"),
        new ViewConfig("view_partially_unmapped_sample_data"),
        new ViewConfig("view_partially_unmapped_conflicting_sample_data"),
        new ViewConfig("view_languages"),
        new ViewConfig("view_languages_meta_index", List.of(OUTER_METADATA_NULL_INJECTION)),
        new ViewConfig("view_languages_meta_index_keep_star", List.of(OUTER_METADATA_NULL_INJECTION)),
        new ViewConfig("view_languages_meta_class_name", List.of(METADATA_CLASS_AND_NAME)),
        new ViewConfig(
            "employees_stats_where_in_subquery_view",
            List.of(WHERE_IN_SUBQUERY_WITH_VIEW, EsqlCapabilities.Cap.STATS_WHERE_IN_SUBQUERY)
        ),
        new ViewConfig("view_with_fork", List.of(EsqlCapabilities.Cap.NESTED_SUBQUERY_IN_FROM_COMMAND_WITH_VIEW_FORK_DATASET)),
        new ViewConfig("view_with_unionall", List.of(EsqlCapabilities.Cap.NESTED_SUBQUERY_IN_FROM_COMMAND_WITH_VIEW_FORK_DATASET)),
        new ViewConfig(
            "view_partial_mapping_retained_union",
            List.of(EsqlCapabilities.Cap.NESTED_SUBQUERY_IN_FROM_COMMAND_WITH_VIEW_FORK_DATASET)
        ),
        new ViewConfig("fork_over_union_view", List.of(EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND_FORK_NULL_FILL_DATE_NANOS)),
        new ViewConfig("view_with_let", List.of(EsqlCapabilities.Cap.NAMED_SUBQUERY_LET))
    ).collect(toMap(ViewConfig::name, Function.identity()));

    // Views used exclusively by views_deep_dive.csv-spec. Kept separate from VIEW_CONFIGS so that
    // FROM * queries in views.csv-spec do not pick them up and inflate branching/nesting.
    public static final Map<String, ViewConfig> VIEWS_DEEP_DIVE = Stream.of(
        new ViewConfig("app_tier"),
        new ViewConfig("web_tier"),
        new ViewConfig("all_logs"),
        new ViewConfig("error_summary"),
        new ViewConfig("errors_by_team"),
        new ViewConfig("all_issues"),
        new ViewConfig("all_tiers", List.of(EsqlCapabilities.Cap.SET_IN_VIEW_DEFINITIONS)),
        new ViewConfig("error_hotspots"),
        new ViewConfig("hot_services", List.of(WHERE_IN_SUBQUERY_WITH_VIEW))
    ).collect(toMap(ViewConfig::name, Function.identity()));

    /**
     * Index aliases created unconditionally alongside the main test indices. These are not tied
     * to view support — any csv-spec test may reference them. Non-view tests that use wildcard
     * patterns (e.g. {@code FROM employees*}) are unaffected because Elasticsearch field-caps
     * deduplicates an alias and its backing index into a single logical source.
     */
    public static final Map<String, AliasConfig> ALIAS_CONFIGS = Stream.of(new AliasConfig("employees_alias", "employees"))
        .collect(toMap(AliasConfig::aliasName, Function.identity()));

    /**
     * <p>
     * Loads spec data on a local ES server.
     * </p>
     * <p>
     * Accepts an URL as first argument, eg. http://localhost:9200 or http://user:pass@localhost:9200
     *</p>
     * <p>
     * If no arguments are specified, the default URL is http://localhost:9200 without authentication
     * </p>
     * <p>
     * It also supports HTTPS
     * </p>
     * @param args the URL to connect
     * @throws IOException
     */
    public static void main(String[] args) throws IOException {
        // Need to setup the log configuration properly to avoid messages when creating a new RestClient
        LogConfigurator.configureESLogging();
        boolean indexes = false;
        boolean policies = false;
        boolean views = false;
        boolean delete = false;
        boolean load = false;

        RestClientBuilder builder = RestClient.builder(new HttpHost("localhost", 9200, "http"));
        for (String arg : args) {
            if (arg.startsWith("--")) {
                switch (arg.substring(2).toLowerCase(Locale.ROOT)) {
                    case "indexes", "indices", "data":
                        indexes = true;
                        break;
                    case "policies", "enrich":
                        policies = true;
                        break;
                    case "views":
                        views = true;
                        break;
                    case "delete":
                        delete = true;
                        break;
                    case "load":
                        load = true;
                        break;
                    default:
                        throw new IllegalArgumentException(
                            "unknown option: " + arg + " (valid options are: --indexes, --policies, --views, --delete, --load)"
                        );
                }
            } else {
                URL url = URI.create(args[0]).toURL();
                String protocol = url.getProtocol();
                String host = url.getHost();
                int port = url.getPort();
                if (port < 0 || port > 65535) {
                    throw new IllegalArgumentException("Please specify a valid port [0 - 65535], found [" + port + "]");
                }
                builder = RestClient.builder(new HttpHost(host, port, protocol));
                String userInfo = url.getUserInfo();
                if (userInfo != null) {
                    if (userInfo.contains(":") == false || userInfo.split(":").length != 2) {
                        throw new IllegalArgumentException("Invalid user credentials [username:password], found [" + userInfo + "]");
                    }
                    String[] userPw = userInfo.split(":");
                    String username = userPw[0];
                    String password = userPw[1];
                    CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                    credentialsProvider.setCredentials(AuthScope.ANY, new UsernamePasswordCredentials(username, password));
                    builder = builder.setHttpClientConfigCallback(
                        httpClientBuilder -> httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider)
                    );
                }
            }
        }
        // Choose all if none specified
        if (indexes == false && policies == false && views == false) {
            indexes = true;
            policies = true;
            views = true;
        }
        // Delete and re-load if none specified
        if (delete == false && load == false) {
            delete = true;
            load = true;
        }

        try (RestClient client = builder.build()) {
            if (delete) {
                if (views) {
                    deleteViews(client);
                }
                if (policies) {
                    deleteEnrichPolicies(client);
                }
                if (indexes) {
                    deleteIndexes(client, true, true, false, false, cap -> true);
                }
            }
            if (load) {
                if (indexes) {
                    loadDataSets(client, true, true, false, false, cap -> true, (restClient, indexName, indexMapping, indexSettings) -> {
                        // don't use ESRestTestCase methods here or, if you do, test running the main method before making the change
                        StringBuilder jsonBody = new StringBuilder("{");
                        if (indexSettings != null && indexSettings.isEmpty() == false) {
                            jsonBody.append("\"settings\":");
                            jsonBody.append(Strings.toString(indexSettings));
                            jsonBody.append(",");
                        }
                        jsonBody.append("\"mappings\":");
                        jsonBody.append(indexMapping);
                        jsonBody.append("}");

                        Request request = new Request("PUT", "/" + indexName);
                        request.setJsonEntity(jsonBody.toString());
                        restClient.performRequest(request);
                    });
                }
                if (policies) {
                    loadEnrichPolicies(client);
                }
                if (indexes) {
                    loadAliasesIntoEs(client);
                }
                if (views) {
                    loadViewsIntoEs(client);
                }
            }
        }
    }

    public static Set<TestDataset> availableDatasetsForEs(
        boolean supportsIndexModeLookup,
        boolean supportsSourceFieldMapping,
        boolean inferenceEnabled,
        boolean requiresTimeSeries,
        Predicate<EsqlCapabilities.Cap> capabilityCheck
    ) throws IOException {
        Set<TestDataset> testDataSets = new HashSet<>();

        for (TestDataset dataset : CSV_DATASET.values()) {
            if ((inferenceEnabled || dataset.inferenceEndpoints().isEmpty())
                && (supportsIndexModeLookup || isLookupDataset(dataset) == false)
                && (supportsSourceFieldMapping || isSourceMappingDataset(dataset) == false)
                && (requiresTimeSeries == false || isTimeSeries(dataset))
                && dataset.requiredCapabilities.stream().allMatch(capabilityCheck)) {
                testDataSets.add(dataset);
            }
        }

        if (specIndices != null) {
            testDataSets.removeIf(d -> specIndices.contains(d.indexName) == false);
        }

        return testDataSets;
    }

    @Nullable
    private static Set<String> parseSetProperty(String name) {
        String prop = System.getProperty(name);
        return (prop == null || prop.isBlank()) ? null : Set.of(prop.split(", *"));
    }

    static boolean isLookupDataset(TestDataset dataset) throws IOException {
        Settings settings = dataset.loadSettings();
        String mode = settings.get("index.mode");
        return (mode != null && mode.equalsIgnoreCase("lookup"));
    }

    private static boolean isSourceMappingDataset(TestDataset dataset) throws IOException {
        if (dataset.mappingFileName() == null) {
            return true;
        }
        JsonNode mappingNode = new ObjectMapper().readTree(dataset.streamMapping());
        // BWC tests don't support _source field mappings, so don't load those datasets.
        return mappingNode.get("_source") != null;
    }

    static boolean isTimeSeries(TestDataset dataset) throws IOException {
        Settings settings = dataset.loadSettings();
        String mode = settings.get("index.mode");
        return (mode != null && mode.equalsIgnoreCase("time_series"));
    }

    public static void loadDataSetIntoEs(
        RestClient client,
        boolean supportsIndexModeLookup,
        boolean supportsSourceFieldMapping,
        boolean inferenceEnabled
    ) throws IOException {
        loadDataSetIntoEs(client, supportsIndexModeLookup, supportsSourceFieldMapping, inferenceEnabled, false, cap -> false, null);
    }

    private static final IndexCreator INDEX_CREATOR = (restClient, indexName, indexMapping, indexSettings) -> ESRestTestCase.createIndex(
        restClient,
        indexName,
        indexSettings,
        indexMapping,
        null,
        DEPRECATED_DEFAULT_METRIC_WARNING_HANDLER
    );

    public static void loadDataSetIntoEs(
        RestClient client,
        boolean supportsIndexModeLookup,
        boolean supportsSourceFieldMapping,
        boolean inferenceEnabled,
        boolean timeSeriesOnly,
        Predicate<EsqlCapabilities.Cap> capabilityCheck
    ) throws IOException {
        loadDataSetIntoEs(
            client,
            supportsIndexModeLookup,
            supportsSourceFieldMapping,
            inferenceEnabled,
            timeSeriesOnly,
            capabilityCheck,
            null
        );
    }

    /**
     * Load test datasets into Elasticsearch.
     *
     * @param indicesToLoad null to load all indices (default); empty list to load nothing; non-empty list to load only those indices.
     *                      When non-null, enrich policies whose source index is in this list are also loaded (unless skipped by
     *                      {@code tests.spec_indices} / {@code tests.spec_enrich_policies}).
     */
    public static void loadDataSetIntoEs(
        RestClient client,
        boolean supportsIndexModeLookup,
        boolean supportsSourceFieldMapping,
        boolean inferenceEnabled,
        boolean timeSeriesOnly,
        Predicate<EsqlCapabilities.Cap> capabilityCheck,
        @Nullable List<String> indicesToLoad
    ) throws IOException {
        if (indicesToLoad != null && indicesToLoad.isEmpty()) {
            return;
        }
        if (indicesToLoad != null) {
            loadDatasetsIntoEs(client, indicesToLoad);
            if (timeSeriesOnly == false) {
                loadEnrichPoliciesForLoadedSourceIndices(client, indicesToLoad);
            }
        } else {
            loadDataSets(
                client,
                supportsIndexModeLookup,
                supportsSourceFieldMapping,
                inferenceEnabled,
                timeSeriesOnly,
                capabilityCheck,
                INDEX_CREATOR
            );
            if (timeSeriesOnly == false) {
                loadEnrichPolicies(client);
            }
        }
        loadAliasesIntoEs(client, indicesToLoad);
    }

    /**
     * Loads enrich policies whose source index is in {@code loadedIndexNames}, mirroring
     * {@link #loadEnrichPolicies(RestClient)} rules for {@code tests.spec_indices} /
     * {@code tests.spec_enrich_policies}.
     */
    private static void loadEnrichPoliciesForLoadedSourceIndices(RestClient client, List<String> loadedIndexNames) throws IOException {
        if (specEnrichPolicies != null || specIndices == null) {
            Set<String> loaded = new HashSet<>(loadedIndexNames);
            logger.info("Loading enrich policies for loaded indices {}", loadedIndexNames);
            for (var policy : ENRICH_POLICIES.values()) {
                if (loaded.contains(policy.index()) == false) {
                    continue;
                }
                if (specEnrichPolicies != null && specEnrichPolicies.contains(policy.policyName()) == false) {
                    continue;
                }
                loadEnrichPolicy(client, policy);
            }
        }
    }

    /**
     * Load only the specified indices from CSV_DATASET into the cluster.
     * Used by external source tests that need lookup indices (e.g. languages_lookup) for LOOKUP JOIN.
     */
    public static void loadDatasetsIntoEs(RestClient client, List<String> indexNames) throws IOException {
        Set<String> loadedDatasets = new HashSet<>();
        for (String indexName : indexNames) {
            TestDataset dataset = CSV_DATASET.get(indexName);
            if (dataset == null) {
                throw new IllegalArgumentException("Dataset [" + indexName + "] not found in CSV_DATASET");
            }
            load(client, dataset, INDEX_CREATOR);
            loadedDatasets.add(dataset.indexName());
        }
        if (loadedDatasets.isEmpty() == false) {
            forceMerge(client, loadedDatasets);
        }
    }

    private static void loadDataSets(
        RestClient client,
        boolean supportsIndexModeLookup,
        boolean supportsSourceFieldMapping,
        boolean inferenceEnabled,
        boolean timeSeriesOnly,
        Predicate<EsqlCapabilities.Cap> capabilityCheck,
        IndexCreator indexCreator
    ) throws IOException {
        Set<String> loadedDatasets = new HashSet<>();
        logger.info("Loading test datasets");
        for (var dataset : availableDatasetsForEs(
            supportsIndexModeLookup,
            supportsSourceFieldMapping,
            inferenceEnabled,
            timeSeriesOnly,
            capabilityCheck
        )) {
            load(client, dataset, indexCreator);
            loadedDatasets.add(dataset.indexName);
        }
        forceMerge(client, loadedDatasets);
    }

    private static void loadEnrichPolicies(RestClient client) throws IOException {
        // Does not load any enrich policies if specIndices is set and specEnrichPolicies is not.
        if (specEnrichPolicies != null || specIndices == null) {
            logger.info("Loading enrich policies");
            for (var policy : ENRICH_POLICIES.values()) {
                if (specEnrichPolicies == null || specEnrichPolicies.contains(policy.policyName)) {
                    loadEnrichPolicy(client, policy);
                }
            }
        }
    }

    public static void loadViewsIntoEs(RestClient client) throws IOException {
        loadViewsIntoEs(client, cap -> true);
    }

    public static void loadViewsIntoEs(RestClient client, Predicate<EsqlCapabilities.Cap> capabilityCheck) throws IOException {
        if (clusterSupportsViews(client)) {
            logger.info("Loading views");
            for (var view : VIEW_CONFIGS.values()) {
                if (view.requiredCapabilities.stream().allMatch(capabilityCheck) == false) {
                    logger.info("Skipping view [{}], missing required capabilities {}", view.name, view.requiredCapabilities);
                    continue;
                }
                loadView(client, view);
            }
            for (var view : VIEWS_DEEP_DIVE.values()) {
                loadView(client, view);
            }
        } else {
            logger.info("Skipping loading views as the cluster does not support views");
        }
    }

    private static void loadAliasesIntoEs(RestClient client) throws IOException {
        loadAliasesIntoEs(client, null);
    }

    /**
     * Creates index aliases from {@link #ALIAS_CONFIGS}. When {@code indicesToLoad} is non-null,
     * only aliases whose backing index is in that list are created — aliases for indices that were
     * not loaded in this run are skipped to avoid {@code index_not_found_exception}.
     */
    private static void loadAliasesIntoEs(RestClient client, @Nullable List<String> indicesToLoad) throws IOException {
        logger.info("Loading aliases");
        for (var alias : ALIAS_CONFIGS.values()) {
            if (indicesToLoad != null && indicesToLoad.contains(alias.indexName()) == false) {
                logger.debug("Skipping alias [{}] -> [{}]: backing index not in indicesToLoad", alias.aliasName(), alias.indexName());
                continue;
            }
            Request request = new Request("POST", "/_aliases");
            request.setJsonEntity(
                "{\"actions\":[{\"add\":{\"index\":\"" + alias.indexName() + "\",\"alias\":\"" + alias.aliasName() + "\"}}]}"
            );
            try {
                client.performRequest(request);
            } catch (ResponseException e) {
                // Alias may already exist (idempotent re-load); ignore 400
                if (e.getResponse().getStatusLine().getStatusCode() != 400) {
                    throw e;
                }
            }
        }
    }

    public static void deleteViews(RestClient client) throws IOException {
        if (clusterSupportsViews(client)) {
            var views = Sets.intersection(listViews(client), VIEW_CONFIGS.keySet());
            if (views.isEmpty() == false) {
                logger.debug("Deleting views {}", views);
                deleteViews(client, views);
            }
            var deepDiveViews = Sets.intersection(listViews(client), VIEWS_DEEP_DIVE.keySet());
            if (deepDiveViews.isEmpty() == false) {
                deleteViews(client, deepDiveViews);
            }
        } else {
            logger.info("Skipping deleting views as the cluster does not support views");
        }
    }

    private static void deleteIndexes(
        RestClient client,
        boolean supportsIndexModeLookup,
        boolean supportsSourceFieldMapping,
        boolean inferenceEnabled,
        boolean timeSeriesOnly,
        Predicate<EsqlCapabilities.Cap> capabilityCheck
    ) throws IOException {
        logger.info("Deleting test datasets");
        for (var dataset : availableDatasetsForEs(
            supportsIndexModeLookup,
            supportsSourceFieldMapping,
            inferenceEnabled,
            timeSeriesOnly,
            capabilityCheck
        )) {
            if (dataset.dataStream()) {
                deleteDataStream(client, dataset.indexName());
            } else {
                deleteIndex(client, dataset.indexName());
            }
        }
    }

    private static void deleteEnrichPolicies(RestClient client) throws IOException {
        logger.debug("Deleting enrich policies");
        for (var policy : ENRICH_POLICIES.values()) {
            deleteEnrichPolicy(client, policy.policyName);
        }
    }

    public static void createInferenceEndpoints(RestClient client) throws IOException {
        createInferenceEndpoints(client, INFERENCE_CONFIGS.keySet());
    }

    /**
     * Creates only the listed inference endpoints (by id in {@link #INFERENCE_CONFIGS}), skipping any that already exist.
     */
    public static void createInferenceEndpoints(RestClient client, Collection<String> inferenceIds) throws IOException {
        for (String id : inferenceIds) {
            InferenceConfig config = INFERENCE_CONFIGS.get(id);
            if (config != null && hasInferenceEndpoint(client, config) == false) {
                createInferenceEndpoint(client, config);
            }
        }
    }

    public static void deleteInferenceEndpoints(RestClient client) throws IOException {
        for (var config : INFERENCE_CONFIGS.values()) {
            deleteInferenceEndpoint(client, config.id);
        }
    }

    public static void createInferenceEndpoint(RestClient client, InferenceConfig config) throws IOException {
        Request request = new Request("PUT", "/_inference/" + config.type.name() + "/" + config.id);
        request.setJsonEntity(config.loadConfig());
        client.performRequest(request);
    }

    private static boolean hasInferenceEndpoint(RestClient client, InferenceConfig config) throws IOException {
        Request request = new Request("GET", "/_inference/" + config.type.name() + "/" + config.id);
        try {
            client.performRequest(request);
        } catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() == 404) {
                return false;
            }
            throw e;
        }
        return true;
    }

    public static void deleteInferenceEndpoint(RestClient client, String inferenceId) throws IOException {
        try {
            client.performRequest(new Request("DELETE", "/_inference/" + inferenceId));
        } catch (ResponseException e) {
            // 404 here means the endpoint was not created
            if (e.getResponse().getStatusLine().getStatusCode() != 404) {
                throw e;
            }
        }
    }

    public static void loadEnrichPolicy(RestClient client, EnrichConfig policy) throws IOException {
        logger.debug("Loading enrich policy [{}]", policy.policyName);
        Request request = new Request("PUT", "/_enrich/policy/" + policy.policyName);
        request.setJsonEntity(policy.loadPolicy());
        client.performRequest(request);

        request = new Request("POST", "/_enrich/policy/" + policy.policyName + "/_execute");
        client.performRequest(request);
    }

    private static void loadView(RestClient client, ViewConfig view) throws IOException {
        logger.debug("Loading view [{}] from file [/views/{}.esql]", view.name, view.name);
        Request request = new Request("PUT", "/_query/view/" + view.name);
        request.setJsonEntity("{\"query\":\"" + view.loadQuery().replace("\"", "\\\"").replace("\r", "").replace("\n", "") + "\"}");
        client.performRequest(request);
    }

    public static boolean clusterSupportsViews(RestClient client) throws IOException {
        // Step 1: check whether ALL nodes have basic views support (allMatch semantics).
        if (checkCapability(client, "POST", "/_query", "views_crud_as_index_actions") == false) {
            return false;
        }

        // Step 2: check whether ALL nodes support PUT /_query/view in the current cluster mode.
        // RestPutViewAction declares VIEWS_PUT_SERVERLESS_SCOPE in supportedCapabilities() only when
        // @ServerlessScope(Scope.PUBLIC) is present. Old serverless nodes lack this annotation and
        // therefore do not report this capability. /_capabilities with allMatch semantics returns
        // supported=false for any mixed cluster that contains such a node, correctly preventing view
        // loading from being attempted when it would fail on some nodes.
        //
        // In stateful mixed-cluster BWC tests where the old node has views but predates the
        // views_put_serverless_scope capability (introduced 2026-06-19), this check also returns
        // false and views tests are skipped rather than run. That is a conservative but safe
        // outcome: tests skip instead of failing with "index not found".
        return checkCapability(client, "PUT", "/_query/view/test", RestPutViewAction.VIEWS_PUT_SERVERLESS_SCOPE);
    }

    private static boolean checkCapability(RestClient client, String method, String path, String capability) throws IOException {
        Request capRequest = new Request("GET", "/_capabilities");
        capRequest.addParameter("method", method);
        capRequest.addParameter("path", path);
        capRequest.addParameter("capabilities", capability);
        try {
            Response capResponse = client.performRequest(capRequest);
            ObjectMapper mapper = new ObjectMapper();
            JsonNode json = mapper.readTree(capResponse.getEntity().getContent());
            JsonNode supported = json.get("supported");
            return supported != null && supported.asBoolean();
        } catch (ResponseException e) {
            return false;
        }
    }

    private static Set<String> listViews(RestClient client) throws IOException {
        Response response = client.performRequest(new Request("GET", "/_query/view/*"));
        JsonNode json = new ObjectMapper().readTree(response.getEntity().getContent());
        JsonNode views = json.get("views");
        if (views == null || views.isArray() == false) {
            return Set.of();
        }
        Set<String> names = new TreeSet<>();
        for (JsonNode view : views) {
            JsonNode name = view.get("name");
            if (name != null) {
                names.add(name.asText());
            }
        }
        return names;
    }

    private static void deleteViews(RestClient client, Set<String> viewNames) throws IOException {
        final Set<Integer> ignoredDeleteStatusCodes = Set.of(400, 404, 405, 410, 500, 503);
        try {
            client.performRequest(new Request("DELETE", "/_query/view/" + String.join(",", viewNames)));
        } catch (ResponseException e) {
            // On older servers the view listing succeeds when it should not, so we get here when we should not, hence the 400 and 500.
            // 503 (master_not_discovered_exception) is transient and can occur in BWC mixed-cluster tests after node restarts.
            if (ignoredDeleteStatusCodes.contains(e.getResponse().getStatusLine().getStatusCode()) == false) {
                logger.info("Views delete error: {}", e.getMessage());
                throw e;
            }
        }
    }

    private static void deleteIndex(RestClient client, String indexName) throws IOException {
        try {
            client.performRequest(new Request("DELETE", "/" + indexName));
        } catch (ResponseException e) {
            logger.info("Index delete error: {}", e.getMessage());
        }
    }

    private static void deleteDataStream(RestClient client, String dataStreamName) throws IOException {
        try {
            client.performRequest(new Request("DELETE", "/_data_stream/" + dataStreamName));
        } catch (ResponseException e) {
            logger.info("Data stream delete error: {}", e.getMessage());
        }
        try {
            client.performRequest(new Request("DELETE", "/_index_template/" + dataStreamTemplateName(dataStreamName)));
        } catch (ResponseException e) {
            logger.info("Data stream index template delete error: {}", e.getMessage());
        }
    }

    private static void deleteEnrichPolicy(RestClient client, String policyName) throws IOException {
        try {
            client.performRequest(new Request("DELETE", "/_enrich/policy/" + policyName));
        } catch (ResponseException e) {
            logger.info("Enrich policy delete error: {}", e.getMessage());
        }
    }

    public static InputStream getResourceStream(String name) {
        return Objects.requireNonNull(CsvTestsDataLoader.class.getResourceAsStream(name), "Cannot find resource " + name);
    }

    public static String getResourceString(String name) {
        try (var stream = getResourceStream(name)) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void load(RestClient client, TestDataset dataset, IndexCreator indexCreator) throws IOException {
        logger.debug(
            "Loading dataset [{}] into ES index [{}]",
            dataset.dataGenerator != null ? "generated data" : dataset.dataFileName,
            dataset.indexName
        );
        if (dataset.dataStream()) {
            createDataStream(client, dataset);
        } else {
            indexCreator.createIndex(client, dataset.indexName, readMappingFile(dataset), dataset.loadSettings());
        }

        // Some examples only test that the query and mappings are valid, and don't need example data. Use .noData() for those
        if (dataset.hasData()) {
            loadCsvData(client, dataset.indexName, dataset.streamData(), dataset.allowSubFields, dataset.dataStream());
        }
    }

    private static void createDataStream(RestClient client, TestDataset dataset) throws IOException {
        String indexTemplate = """
            {
              "index_patterns": ["%s"],
              "template": {
                "settings": %s,
                "mappings": %s
              },
              "data_stream": {}
            }
            """.formatted(dataset.indexName(), Strings.toString(dataset.loadSettings()), readMappingFile(dataset));
        Request createTemplate = new Request("PUT", "/_index_template/" + dataStreamTemplateName(dataset.indexName()));
        createTemplate.setJsonEntity(indexTemplate);
        client.performRequest(createTemplate);
        client.performRequest(new Request("PUT", "/_data_stream/" + dataset.indexName()));
    }

    private static String dataStreamTemplateName(String dataStreamName) {
        return DATA_STREAM_TEMPLATE_PREFIX + dataStreamName;
    }

    /**
     * Creates a type mapping that removes the given fields from the mapping.
     * For use with {@link TestDataset#withTypeMapping}.
     */
    private static Map<String, String> removeFields(String... fields) {
        var map = new HashMap<String, String>();
        for (String field : fields) {
            map.put(field, null);
        }
        return map;
    }

    public static String readMappingFile(TestDataset dataset) throws IOException {
        String mappingJsonText = dataset.loadMappings();
        boolean hasTypeMappingOverrides = dataset.typeMapping != null && dataset.typeMapping.isEmpty() == false;
        if (hasTypeMappingOverrides == false && dataset.dynamic == null) {
            return mappingJsonText;
        }
        boolean modified = false;
        ObjectMapper mapper = new ObjectMapper();
        JsonNode mappingNode = mapper.readTree(mappingJsonText);

        if (hasTypeMappingOverrides) {
            for (Map.Entry<String, String> entry : dataset.typeMapping.entrySet()) {
                String key = entry.getKey();
                String newType = entry.getValue();

                // Navigate dotted paths to find the parent properties node and leaf field name.
                String[] segments = key.split("\\.");
                ObjectNode propertiesNode = (ObjectNode) mappingNode.path("properties");
                for (int i = 0; i < segments.length - 1 && propertiesNode != null; i++) {
                    JsonNode child = propertiesNode.get(segments[i]);
                    propertiesNode = child != null ? (ObjectNode) child.path("properties") : null;
                }
                String leafName = segments[segments.length - 1];

                if (propertiesNode == null) {
                    continue;
                }
                if (newType == null) {
                    // null value means remove the field from the mapping
                    if (propertiesNode.has(leafName)) {
                        propertiesNode.remove(leafName);
                        modified = true;
                    }
                } else if (propertiesNode.has(leafName)) {
                    ((ObjectNode) propertiesNode.get(leafName)).put("type", newType);
                    modified = true;
                }
            }
        }

        if (dataset.dynamic != null) {
            ((ObjectNode) mappingNode).put("dynamic", dataset.dynamic);
            modified = true;
        }

        if (modified) {
            return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(mappingNode);
        }
        return mappingJsonText;
    }

    record Column(String name, String type) {}

    public record Document(String id, String slice, StringBuilder json) {}

    public static List<Document> readCsvDocuments(InputStream resource, boolean allowSubFields) {
        try (BufferedReader reader = reader(resource)) {
            var documents = new ArrayList<Document>();
            String line;
            int lineNumber = 1;
            Column[] columns = null; // Column info. If one column name contains dot, it is a subfield and its value will be null
            List<Integer> subFieldsIndices = new ArrayList<>(); // list containing the index of a subfield in "columns" String[]
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                // ignore comments
                if (line.isEmpty() || line.startsWith("//")) {
                    continue;
                }
                String[] entries = multiValuesAwareCsvToStringArray(line, lineNumber);
                // the schema row
                if (columns == null) {
                    columns = parseHeaders(entries, allowSubFields, subFieldsIndices);
                }
                // data rows
                else {
                    if (entries.length != columns.length) {
                        throw new IllegalArgumentException(
                            format(
                                null,
                                "Error line [{}]: Incorrect number of entries; expected [{}] but found [{}]",
                                lineNumber,
                                columns.length,
                                entries.length
                            )
                        );
                    }
                    documents.add(parseDocument(columns, entries, lineNumber, subFieldsIndices));
                }
                lineNumber++;
            }
            return documents;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Loads a classic csv file in an ES cluster using a RestClient.
     * The structure of the file is as follows:
     * - commented lines should start with "//"
     * - the first non-comment line from the file is the schema line (comma separated field_name:ES_data_type elements)
     *   - sub-fields should be placed after the root field using a dot notation for the name:
     *       root_field:long,root_field.sub_field:integer
     *   - a special _id field can be used in the schema and the values of this field will be used in the bulk request as actual doc ids
     * - all subsequent non-comment lines represent the values that will be used to build the _bulk request
     * - an empty string "" refers to a null value
     * - a value starting with an opening square bracket "[" and ending with a closing square bracket "]" refers to a multi-value field
     *   - multi-values are comma separated
     *   - commas inside multivalue fields can be escaped with \ (backslash) character
     */
    public static void loadCsvData(RestClient client, String indexName, InputStream resource, boolean allowSubFields) throws IOException {
        loadCsvData(client, indexName, resource, allowSubFields, false);
    }

    private static void loadCsvData(RestClient client, String indexName, InputStream resource, boolean allowSubFields, boolean createOnly)
        throws IOException {
        ArrayList<String> failures = new ArrayList<>();
        StringBuilder builder = new StringBuilder();
        try (BufferedReader reader = reader(resource)) {
            String line;
            int lineNumber = 1;
            Column[] columns = null; // Column info. If one column name contains dot, it is a subfield and its value will be null
            List<Integer> subFieldsIndices = new ArrayList<>(); // list containing the index of a subfield in "columns" String[]

            while ((line = reader.readLine()) != null) {
                line = line.trim();
                // ignore comments
                if (line.isEmpty() || line.startsWith("//")) {
                    continue;
                }
                String[] entries = multiValuesAwareCsvToStringArray(line, lineNumber);
                // the schema row
                if (columns == null) {
                    columns = parseHeaders(entries, allowSubFields, subFieldsIndices);
                }
                // data rows
                else {
                    if (entries.length != columns.length) {
                        throw new IllegalArgumentException(
                            format(
                                null,
                                "Error line [{}]: Incorrect number of entries; expected [{}] but found [{}]",
                                lineNumber,
                                columns.length,
                                entries.length
                            )
                        );
                    }
                    // id, document
                    var document = parseDocument(columns, entries, lineNumber, subFieldsIndices);

                    builder.append(
                        "{\""
                            + (createOnly ? "create" : "index")
                            + "\": {\"_index\":\""
                            + indexName
                            + "\""
                            + (document.id() != null ? ", \"_id\": \"" + document.id() + "\"" : "")
                            + (document.slice() != null ? ", \"" + SliceIndexing.FIELD_NAME + "\": \"" + document.slice() + "\"" : "")
                            + "}}\n"
                    );
                    builder.append(document.json());
                }
                lineNumber++;
                if (builder.length() > BULK_DATA_SIZE) {
                    sendBulkRequest(indexName, builder, client, failures);
                    builder.setLength(0);
                }
            }
        }
        if (builder.isEmpty() == false) {
            sendBulkRequest(indexName, builder, client, failures);
        }
        if (failures.isEmpty() == false) {
            for (String failure : failures) {
                logger.error(failure);
            }
            throw new IOException("Data loading failed with " + failures.size() + " errors: " + failures.get(0));
        }
    }

    private static Column[] parseHeaders(String[] entries, boolean allowSubFields, List<Integer> subFieldsIndices) {
        var columns = new Column[entries.length];
        for (int i = 0; i < entries.length; i++) {
            int split = entries[i].indexOf(':');
            if (split < 0) {
                columns[i] = new Column(entries[i].trim(), null);
            } else {
                String name = entries[i].substring(0, split).trim();
                String type = entries[i].substring(split + 1).trim();
                if (allowSubFields || name.contains(".") == false) {
                    columns[i] = new Column(name, type);
                } else {// if it's a subfield, ignore it in the _bulk request
                    columns[i] = null;
                    subFieldsIndices.add(i);
                }
            }
        }
        return columns;
    }

    private static Document parseDocument(Column[] columns, String[] entries, int lineNumber, List<Integer> subFieldsIndices) {
        StringBuilder row = new StringBuilder("{");
        String id = null;
        String slice = null;
        for (int i = 0; i < entries.length; i++) {
            // ignore values that belong to subfields and don't add them to the bulk request
            if (subFieldsIndices.contains(i) == false) {
                if ("".equals(entries[i])) {
                    // Value is null, skip
                    continue;
                }
                if (columns[i] != null && "_id".equals(columns[i].name)) {
                    // Value is an _id
                    id = entries[i];
                    continue;
                }
                if (columns[i] != null && SliceIndexing.FIELD_NAME.equals(columns[i].name)) {
                    slice = entries[i];
                    continue;
                }

                try {
                    // add a comma after the previous value, only when there was actually a value before
                    if (i > 0 && row.length() > 1) {
                        row.append(",");
                    }
                    // split on comma ignoring escaped commas
                    String[] multiValues = entries[i].split(COMMA_ESCAPING_REGEX);
                    if (multiValues.length > 1) {
                        StringBuilder rowStringValue = new StringBuilder("[");
                        for (String s : multiValues) {
                            rowStringValue.append(toJson(columns[i].type, s)).append(",");
                        }
                        // remove the last comma and put a closing bracket instead
                        rowStringValue.replace(rowStringValue.length() - 1, rowStringValue.length(), "]");
                        entries[i] = rowStringValue.toString();
                    } else {
                        entries[i] = toJson(columns[i].type, entries[i]);
                    }
                    // replace any escaped commas with single comma
                    entries[i] = entries[i].replace(ESCAPED_COMMA_SEQUENCE, ",");
                    row.append("\"").append(columns[i].name).append("\":").append(entries[i]);
                } catch (Exception e) {
                    throw new IllegalArgumentException(
                        format(null, "Error line [{}]: Cannot parse entry [{}] with value [{}]", lineNumber, i + 1, entries[i]),
                        e
                    );
                }
            }
        }
        row.append("}\n");
        return new Document(id, slice, row);
    }

    private static final Pattern RANGE_PATTERN = Pattern.compile("([0-9\\-.Z:]+)\\.\\.([0-9\\-.Z:]+)");
    private static final String NUMERIC_REGEX = "-?\\d+(\\.\\d+)?";

    private static String toJson(String type, String value) {
        return switch (type == null ? "" : type) {
            case "date_range", "double_range", "integer_range" -> {
                Matcher m = RANGE_PATTERN.matcher(value);
                if (m.matches() == false) {
                    throw new IllegalArgumentException("can't parse range: " + value);
                }
                yield "{\"gte\": \"" + m.group(1) + "\", \"lt\": \"" + m.group(2) + "\"}";
            }
            // Text and keyword fields are always strings — strip outer quotes if present
            // (they are CSV formatting, not part of the value), escape inner quotes, and wrap.
            case "text", "keyword" -> {
                String content = value;
                if (content.startsWith("\"") && content.endsWith("\"")) {
                    content = content.substring(1, content.length() - 1);
                }
                yield "\"" + content.replace("\"", "\\\"") + "\"";
            }
            default -> {
                boolean isQuoted = (value.startsWith("\"") && value.endsWith("\"")) || (value.startsWith("{") && value.endsWith("}"));
                boolean isNumeric = value.matches(NUMERIC_REGEX);
                yield isQuoted || isNumeric ? value : "\"" + value + "\"";
            }
        };
    }

    private static void sendBulkRequest(String indexName, StringBuilder builder, RestClient client, List<String> failures)
        throws IOException {
        // The indexName is optional for a bulk request, but we use it for routing in MultiClusterSpecIT.
        builder.append("\n");
        logger.trace("Sending bulk request of [{}] bytes for [{}]", builder.length(), indexName);
        Request request = new Request("POST", "/" + indexName + "/_bulk");
        request.setJsonEntity(builder.toString());
        request.addParameter("refresh", "false"); // will be _forcemerge'd next
        Response response = client.performRequest(request);
        if (response.getStatusLine().getStatusCode() == 200) {
            HttpEntity entity = response.getEntity();
            try (InputStream content = entity.getContent()) {
                XContentType xContentType = XContentType.fromMediaType(entity.getContentType().getValue());
                Map<String, Object> result = XContentHelper.convertToMap(xContentType.xContent(), content, false);
                Object errors = result.get("errors");
                if (Boolean.TRUE.equals(errors)) {
                    addError(failures, indexName, builder, "errors: " + result);
                }
            }
        } else {
            addError(failures, indexName, builder, "status: " + response.getStatusLine());
        }
    }

    private static void addError(List<String> failures, String indexName, StringBuilder builder, String message) {
        failures.add(
            format(
                "Data loading of [{}] bytes into [{}] failed with {}: Data [{}...]",
                builder.length(),
                indexName,
                message,
                builder.substring(0, 100)
            )
        );
    }

    private static void forceMerge(RestClient client, Set<String> indices) throws IOException {
        String pattern = String.join(",", indices);

        Request request = new Request("POST", "/" + pattern + "/_forcemerge?max_num_segments=1");
        Response response = client.performRequest(request);
        if (response.getStatusLine().getStatusCode() != 200) {
            logger.warn("Force-merging [{}] to 1 segment failed: {}", pattern, response.getStatusLine());
        } else {
            logger.info("[{}] forced-merged to 1 segment", pattern);
        }
    }

    public record MultiIndexTestDataset(String indexPattern, List<TestDataset> datasets) {
        public static MultiIndexTestDataset of(TestDataset testsDataset) {
            return new MultiIndexTestDataset(testsDataset.indexName, List.of(testsDataset));
        }

    }

    public record TestDataset(
        String indexName,
        String mappingFileName,
        String dataFileName,
        String settingFileName,
        boolean allowSubFields,
        boolean dataStream,
        @Nullable Map<String, String> typeMapping,
        @Nullable Map<String, String> dynamicTypeMapping,
        @Nullable String dynamic,
        List<String> inferenceEndpoints,
        List<EsqlCapabilities.Cap> requiredCapabilities,
        @Nullable Supplier<String> dataGenerator
    ) {

        public TestDataset(String indexName) {
            this(
                indexName,
                "mapping-" + indexName + ".json",
                indexName + ".csv",
                null,
                true,
                false,
                null,
                null,
                null,
                List.of(),
                List.of(),
                null
            );
        }

        public TestDataset(String indexName, String mappingFileName) {
            this(indexName, mappingFileName, indexName + ".csv", null, true, false, null, null, null, List.of(), List.of());
        }

        public TestDataset(String indexName, String mappingFileName, String dataFileName) {
            this(indexName, mappingFileName, dataFileName, null, true, false, null, null, null, List.of(), List.of(), null);
        }

        public TestDataset(String indexName, String mappingFileName, String dataFileName, String settingFileName) {
            this(indexName, mappingFileName, dataFileName, settingFileName, true, false, null, null, null, List.of(), List.of(), null);
        }

        public TestDataset withIndex(String indexName) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        public TestDataset withData(String dataFileName) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                null
            );
        }

        public TestDataset noData() {
            return new TestDataset(
                indexName,
                mappingFileName,
                null,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                null
            );
        }

        /**
         * Generates the data instead of reading it from a CSV file. Use this for large data sets that follow simple rules, which
         * would be unreviewable as a CSV file. The generator returns the CSV content, in the same format as the CSV files.
         */
        public TestDataset withGeneratedData(Supplier<String> dataGenerator) {
            return new TestDataset(
                indexName,
                mappingFileName,
                null,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        public TestDataset withSetting(String settingFileName) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        public TestDataset noSubfields() {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                false,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        /**
         * Overrides the types of fields in the mapping file. Each entry maps a field name to its new type
         * (e.g. {@code Map.of("client_ip", "keyword")} changes client_ip from ip to keyword).
         * A {@code null} value removes the field from the mapping entirely, making it unmapped for this index.
         * <p>
         * This affects both the Elasticsearch index mapping (via {@link CsvTestsDataLoader#readMappingFile}) and
         * the in-memory mapping used by CSV unit tests.
         */
        public TestDataset withTypeMapping(Map<String, String> typeMapping) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        /**
         * Adds field mappings that are not present in the mapping file, but will be in the field caps response, e.g. because during
         * ingestion more fields are added dynamically. Required for csv tests which do not ingest the csvs into real indices.
         */
        public TestDataset withDynamicTypeMapping(Map<String, String> dynamicTypeMapping) {
            if (dynamicTypeMapping != null && mappingFileName != null) {
                Map<String, EsField> mappedFields = LoadMapping.loadMapping(streamMapping());
                for (String fieldName : dynamicTypeMapping.keySet()) {
                    if (isMappedField(mappedFields, fieldName)) {
                        throw new IllegalArgumentException(
                            "Field ["
                                + fieldName
                                + "] in dynamicTypeMapping for dataset ["
                                + indexName
                                + "] is already mapped; use withTypeMapping instead"
                        );
                    }
                }
            }
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        private static boolean isMappedField(Map<String, EsField> mapping, String fieldName) {
            String[] segments = fieldName.split("\\.");
            Map<String, EsField> currentMap = mapping;
            for (int i = 0; i < segments.length; i++) {
                EsField field = currentMap.get(segments[i]);
                if (field == null) {
                    return false;
                }
                if (i == segments.length - 1) {
                    return true;
                }
                currentMap = field.getProperties();
                if (currentMap == null || currentMap.isEmpty()) {
                    return false;
                }
            }
            return false;
        }

        /**
         * Sets the "dynamic" mapping parameter (e.g. "false", "strict", "runtime").
         * This prevents unmapped fields in the data from being automatically indexed.
         */
        public TestDataset withDynamic(String dynamic) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        public TestDataset withInferenceEndpoints(String... inferenceEndpoints) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                List.of(inferenceEndpoints),
                requiredCapabilities,
                dataGenerator
            );
        }

        public TestDataset withRequiredCapabilities(EsqlCapabilities.Cap... requiredCapabilities) {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                dataStream,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                List.of(requiredCapabilities),
                dataGenerator
            );
        }

        /**
         * Loads this dataset into a data stream instead of a regular index.
         */
        public TestDataset asDataStream() {
            return new TestDataset(
                indexName,
                mappingFileName,
                dataFileName,
                settingFileName,
                allowSubFields,
                true,
                typeMapping,
                dynamicTypeMapping,
                dynamic,
                inferenceEndpoints,
                requiredCapabilities,
                dataGenerator
            );
        }

        public Settings loadSettings() throws IOException {
            if (settingFileName == null) {
                return Settings.EMPTY;
            }
            final String settingName = "/index/settings/" + settingFileName;
            return Settings.builder().loadFromStream(settingName, getResourceStream(settingName), false).build();
        }

        public String loadMappings() {
            return getResourceString("/index/mappings/" + mappingFileName);
        }

        public InputStream streamMapping() {
            return getResourceStream("/index/mappings/" + mappingFileName);
        }

        /**
         * Whether this dataset has data to load, either from a CSV file or generated.
         */
        public boolean hasData() {
            return dataFileName != null || dataGenerator != null;
        }

        public InputStream streamData() {
            if (dataGenerator != null) {
                return new ByteArrayInputStream(dataGenerator.get().getBytes(StandardCharsets.UTF_8));
            }
            return getResourceStream("/data/" + dataFileName);
        }
    }

    public record EnrichConfig(String policyName, String policyFileName, String index) {
        public String loadPolicy() {
            return getResourceString("/enrich/policy/" + policyFileName);
        }

        public InputStream streamPolicy() {
            return getResourceStream("/enrich/policy/" + policyFileName);
        }
    }

    public record InferenceConfig(String id, TaskType type) {
        public String loadConfig() {
            return getResourceString("/inference/" + id + ".json");
        }
    }

    public record ViewConfig(String name, List<EsqlCapabilities.Cap> requiredCapabilities) {
        public ViewConfig(String name) {
            this(name, List.of());
        }

        public String loadQuery() {
            return getResourceString("/views/" + name + ".esql");
        }
    }

    /** An index alias to create alongside the main test indices. */
    public record AliasConfig(String aliasName, String indexName) {}

    /**
     * Functional interface for creating an index during dataset loading. Callers may supply a
     * custom implementation to apply additional index settings (e.g. a different index mode) on
     * top of the per-dataset defaults.
     */
    public interface IndexCreator {
        void createIndex(RestClient client, String indexName, String mapping, Settings indexSettings) throws IOException;
    }

    /**
     * Loads the given datasets using a caller-supplied {@link IndexCreator}, for example to create
     * the same data under alternative index settings (e.g. a different {@code index.mode}).
     *
     * <p>Does not load enrich policies, views, or aliases — only the per-dataset indices and their
     * data. Callers that need those must load them separately.
     */
    public static void loadDataSetIntoEs(RestClient client, Collection<TestDataset> datasets, IndexCreator indexCreator)
        throws IOException {
        Set<String> loaded = new HashSet<>();
        for (TestDataset dataset : datasets) {
            load(client, dataset, indexCreator);
            loaded.add(dataset.indexName());
        }
        if (loaded.isEmpty() == false) {
            forceMerge(client, loaded);
        }
    }
}
