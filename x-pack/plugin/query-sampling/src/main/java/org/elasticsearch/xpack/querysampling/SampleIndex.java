/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling;

import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.xpack.core.ClientHelper;

import java.util.List;
import java.util.OptionalLong;

/**
 * Defines the index where the sampled queries are kept: the names, the system index descriptor, settings and mapping.
 * <p>
 * Each collection cycle writes its sample to an index of its own, {@code .query-sampling-vectors-<cycle id>}, where the cycle id
 * is the start of the cycle in milliseconds since the epoch. The alias {@link #ALIAS} points at the index of the latest complete
 * cycle, so readers see the whole of one cycle or the whole of the previous one. A finished cycle replaces the previous
 * sample by moving the alias and deleting the old index freeing the space.
 * <p>
 * The descriptor is a managed system index, so that it can be net-new: the server only enforces that for managed descriptors, and
 * it denies any REST request for the samples, not just warns about it. A managed descriptor has a single primary index, which
 * here is a name that is never created: the plugin creates the index of each cycle itself with {@link #createIndexRequest}, and
 * the server leaves the mappings of the other indices that match the pattern alone, which is what is wanted, as a mapping change
 * applies from the next cycle and the index of the old cycle is deleted before long.
 * <p>
 * The samples are what users searched for, so they are not meant to be read by users. No external product is allowed to use the
 * index. The plugin reaches it with its own origin, {@link ClientHelper#QUERY_SAMPLING_ORIGIN}, which security runs as the internal
 * {@code _xpack} user, as it does for most plugins.
 */
public final class SampleIndex {

    /** Points at the index of the latest complete cycle. */
    public static final String ALIAS = ".query-sampling-vectors";

    /** What an index name starts with, up to the cycle id. */
    public static final String INDEX_PREFIX = ALIAS + "-";

    /** The names that the system index descriptor claims; the alias is claimed with it. */
    public static final String INDEX_PATTERN = INDEX_PREFIX + "*";

    /** Name of the feature of the plugin, for the system indices API, feature states and the reset of features. */
    public static final String FEATURE_NAME = "query_sampling";

    /**
     * The version of the mappings, in {@code _meta.managed_index_mappings_version} as a managed descriptor needs. It tells the readers
     * what to expect in the index of a cycle that was written by another version of the plugin, and is increased when the mapping
     * changes.
     */
    public static final int SCHEMA_VERSION = 1;

    private SampleIndex() {}

    // 14 digits hold milliseconds since the epoch until the year 5138, far more than will be needed, and no more than a long can hold
    private static final int CYCLE_ID_DIGITS = 14;
    private static final long MAX_CYCLE_ID = 99_999_999_999_999L;

    /**
     * The id is padded with zeros to a fixed width, so that the names sort as the cycles do, in a listing of indices or anywhere
     * else that sorts by name, however small the ids are.
     *
     * @param cycleId the start of the collection cycle, in milliseconds since the epoch
     */
    public static String indexName(long cycleId) {
        if (cycleId < 0 || cycleId > MAX_CYCLE_ID) {
            throw new IllegalArgumentException("a cycle id must be between 0 and [" + MAX_CYCLE_ID + "], got [" + cycleId + "]");
        }
        String digits = Long.toString(cycleId);
        return INDEX_PREFIX + "0".repeat(CYCLE_ID_DIGITS - digits.length()) + digits;
    }

    /**
     * The cycle id from the index name or empty if the index name does not match the naming pattern.
     */
    public static OptionalLong cycleId(String indexName) {
        if (indexName.startsWith(INDEX_PREFIX) == false) {
            return OptionalLong.empty();
        }
        String suffix = indexName.substring(INDEX_PREFIX.length());
        if (suffix.length() != CYCLE_ID_DIGITS) {
            return OptionalLong.empty();
        }
        for (int i = 0; i < suffix.length(); i++) {
            if (suffix.charAt(i) < '0' || suffix.charAt(i) > '9') {
                return OptionalLong.empty();
            }
        }
        // only digits, so there is no sign, and 14 of them fit in a long
        return OptionalLong.of(Long.parseLong(suffix));
    }

    /**
     * Internal, managed and net-new. No external origin is allowed, so users and other products reach the samples through no API.
     * The primary index is never created: the plugin creates the index of each cycle, see {@link #createIndexRequest}.
     */
    public static SystemIndexDescriptor descriptor() {
        return SystemIndexDescriptor.builder()
            .setIndexPattern(INDEX_PATTERN)
            .setPrimaryIndex(indexName(0))
            .setAliasName(ALIAS)
            .setDescription("Query vectors sampled from production kNN searches, to measure and tune recall")
            .setType(SystemIndexDescriptor.Type.INTERNAL_MANAGED)
            .setAllowedElasticProductOrigins(List.of())
            .setMappings(mappings())
            .setSettings(settings())
            .setOrigin(ClientHelper.QUERY_SAMPLING_ORIGIN)
            .setNetNew()
            .build();
    }

    /**
     * The request to create the index of a cycle with the {@link #settings()} and the {@link #mappings()}. It has an origin, which
     * is needed: for a managed descriptor the server turns a create request without one into the primary index and refuses any other
     * name, as the origin tells it that the cluster is creating the index itself, as it does when it is upgraded.
     */
    public static CreateIndexRequest createIndexRequest(long cycleId) {
        return new CreateIndexRequest(indexName(cycleId)).settings(settings())
            .mapping(mappings())
            .origin(ClientHelper.QUERY_SAMPLING_ORIGIN);
    }

    /**
     * The settings of the index of a cycle. One shard: the sample is small and is read whole. The index is hidden, as every system
     * index is.
     */
    public static Settings settings() {
        return Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_HIDDEN, true)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-1")
            .build();
    }

    /**
     * The mapping of a sampled query, one document for each distinct query that was picked. It is strict, so an unknown field fails
     * the write. The mapped fields are what is needed to run the sampled search again with the same parameters and track the
     * members of {@code CapturedQuery}.
     * <ul>
     * <li>{@code vector} is the base64 of the big-endian floats of the query vector. It is not a {@code dense_vector}, as the
     * dimensions differ between fields and that type has one number of dimensions for the index.</li>
     * <li>{@code indices} are the concrete indices the search ran on, not the expressions in the request.</li>
     * <li>{@code size} is the number of hits returned, {@code k} or fewer, which recall is measured on.</li>
     * <li>{@code weighted_multiplicity} and {@code inclusion_probability} weigh the recall of the query by how often it was searched.</li>
     * </ul>
     */
    public static String mappings() {
        return """
            {
              "_doc": {
                "dynamic": "strict",
                "_meta": { "managed_index_mappings_version": {{schema_version}} },
                "properties": {
                  "indices": { "type": "keyword" },
                  "field": { "type": "keyword" },
                  "dims": { "type": "integer" },
                  "vector": { "type": "binary" },
                  "k": { "type": "integer" },
                  "size": { "type": "integer" },
                  "num_candidates": { "type": "integer" },
                  "visit_percentage": { "type": "float" },
                  "oversample": { "type": "float" },
                  "filters": { "type": "keyword", "index": false, "doc_values": false },
                  "opaque_id": { "type": "keyword", "index": false, "doc_values": false },
                  "weighted_multiplicity": { "type": "double" },
                  "inclusion_probability": { "type": "double" }
                }
              }
            }
            """.replace("{{schema_version}}", Integer.toString(SCHEMA_VERSION));
    }
}
