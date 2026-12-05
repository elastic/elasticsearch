/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.metadata;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.cluster.Diff;
import org.elasticsearch.cluster.SimpleDiffable;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.FieldAliasMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.mapper.RuntimeField;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.common.xcontent.support.XContentMapValues.nodeBooleanValue;

/**
 * Mapping configuration for a type.
 */
public class MappingMetadata implements SimpleDiffable<MappingMetadata>, Accountable {

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(MappingMetadata.class);

    public static final MappingMetadata EMPTY_MAPPINGS = new MappingMetadata(
        MapperService.SINGLE_MAPPING_NAME,
        Map.of(MapperService.SINGLE_MAPPING_NAME, Map.of())
    );

    private final String type;

    private final CompressedXContent source;

    private final boolean routingRequired;

    private volatile Map<String, String> fieldAliases;
    private volatile long fieldAliasBytes;

    private volatile long ramBytesUsed = -1;

    /**
     * {@code routingRequired} is what the mapping source says, not {@link RoutingFieldMapper#required()}: on a slice-enabled index
     * routing is required by default, which is not written to the source, and this instance is shared across indices by the hash of
     * its source (see {@link ProjectMetadata#getMappingsByHash()}), so it must not carry anything the source does not say. See
     * {@link IndexMetadata#isRoutingRequired()} for the effective requirement of an index.
     */
    public MappingMetadata(DocumentMapper docMapper) {
        this.type = docMapper.type();
        this.source = docMapper.mappingSource();
        this.routingRequired = docMapper.routingFieldMapper().requiredInSource();
    }

    @SuppressWarnings({ "this-escape", "unchecked" })
    public MappingMetadata(CompressedXContent mapping) {
        this.source = mapping;
        Map<String, Object> mappingMap = XContentHelper.convertToMap(mapping.compressedReference(), true).v2();
        if (mappingMap.size() != 1) {
            throw new IllegalStateException("Can't derive type from mapping, no root type: " + mapping.string());
        }
        this.type = mappingMap.keySet().iterator().next();
        this.routingRequired = routingRequired((Map<String, Object>) mappingMap.get(this.type));
    }

    @SuppressWarnings({ "this-escape", "unchecked" })
    public MappingMetadata(String type, Map<String, Object> mapping) {
        this.type = type;
        try {
            this.source = new CompressedXContent(mapping);
        } catch (IOException e) {
            throw new UncheckedIOException(e);  // XContent exception, should never happen
        }
        Map<String, Object> withoutType = mapping;
        if (mapping.size() == 1 && mapping.containsKey(type)) {
            withoutType = (Map<String, Object>) mapping.get(type);
        }
        this.routingRequired = routingRequired(withoutType);
    }

    public static void writeMappingMetadata(StreamOutput out, Map<String, MappingMetadata> mappings) throws IOException {
        out.writeMap(mappings, (o, v) -> {
            o.writeBoolean(v != EMPTY_MAPPINGS);
            if (v != EMPTY_MAPPINGS) {
                v.writeTo(o);
            }
        });
    }

    @SuppressWarnings("unchecked")
    private boolean routingRequired(Map<String, Object> withoutType) {
        boolean required = false;
        if (withoutType.containsKey("_routing")) {
            Map<String, Object> routingNode = (Map<String, Object>) withoutType.get("_routing");
            for (Map.Entry<String, Object> entry : routingNode.entrySet()) {
                String fieldName = entry.getKey();
                Object fieldNode = entry.getValue();
                if (fieldName.equals("required")) {
                    try {
                        required = nodeBooleanValue(fieldNode);
                    } catch (IllegalArgumentException ex) {
                        throw new IllegalArgumentException(
                            "Failed to create mapping for type [" + this.type() + "]. " + "Illegal value in field [_routing.required].",
                            ex
                        );
                    }
                }
            }
        }
        return required;
    }

    public String type() {
        return this.type;
    }

    public CompressedXContent source() {
        return this.source;
    }

    /**
     * Includes any field aliases materialized since the immutable part of the footprint was measured.
     */
    @Override
    public long ramBytesUsed() {
        return baseRamBytesUsed() + fieldAliasBytes;
    }

    long baseRamBytesUsed() {
        if (ramBytesUsed == -1L) {
            ramBytesUsed = BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(type) + source.ramBytesUsed();
        }
        return ramBytesUsed;
    }

    long fieldAliasBytes() {
        return fieldAliasBytes;
    }

    /** Discover aliases on first use, never while receiving a cluster-state publication. */
    Map<String, String> fieldAliases() {
        var cached = fieldAliases;
        return cached != null ? cached : loadFieldAliases();
    }

    private synchronized Map<String, String> loadFieldAliases() {
        if (fieldAliases == null) {
            var mapping = sourceAsMap();
            Map<String, String> aliases = new HashMap<>();
            collectFieldAliases(mapping.get("properties"), "", aliases);
            if (aliases.isEmpty() == false && mapping.get("runtime") instanceof Map<?, ?> runtime) {
                // Runtime field types take precedence over aliases in FieldTypeLookup.
                RuntimeField.forEachDeclaredFieldName(runtime, aliases::remove);
            }
            var immutable = Map.copyOf(aliases);
            // sizeOfMap alone misses the backing array of immutable JDK maps, including the empty map.
            fieldAliasBytes = RamUsageEstimator.sizeOfMap(immutable) + 2L * RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) immutable
                .size() * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            fieldAliases = immutable;
        }
        return fieldAliases;
    }

    private static void collectFieldAliases(Object properties, String parent, Map<String, String> aliases) {
        if (properties instanceof Map<?, ?> fields) {
            fields.forEach((name, value) -> {
                if (name instanceof String fieldName && value instanceof Map<?, ?> field) {
                    String path = parent.isEmpty() ? fieldName : parent + "." + fieldName;
                    if (FieldAliasMapper.CONTENT_TYPE.equals(field.get("type")) && field.get("path") instanceof String target) {
                        aliases.put(path, target);
                    }
                    collectFieldAliases(field.get("properties"), path, aliases);
                    collectFieldAliases(field.get("fields"), path, aliases);
                }
            });
        }
    }

    /**
     * Converts the serialized compressed form of the mappings into a parsed map.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> sourceAsMap() throws ElasticsearchParseException {
        Map<String, Object> mapping = XContentHelper.convertToMap(source.compressedReference(), true).v2();
        if (mapping.size() == 1 && mapping.containsKey(type())) {
            // the type name is the root value, reduce it
            mapping = (Map<String, Object>) mapping.get(type());
        }
        return mapping;
    }

    /**
     * Converts the serialized compressed form of the mappings into a parsed map.
     */
    public Map<String, Object> getSourceAsMap() throws ElasticsearchParseException {
        return sourceAsMap();
    }

    /**
     * Converts the serialized compressed form of the mappings into a parsed map.
     * In contrast to {@link #sourceAsMap()}, this does not remove the type
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> rawSourceAsMap() throws ElasticsearchParseException {
        Map<String, Object> mapping = XContentHelper.convertToMap(source.compressedReference(), true).v2();
        return mapping;
    }

    /**
     * Whether the mapping source requires routing ({@code _routing.required: true}). This does not account for the index settings;
     * use {@link IndexMetadata#isRoutingRequired()} to know whether operations on an index must carry routing.
     */
    public boolean routingRequired() {
        return this.routingRequired;
    }

    public String getSha256() {
        return source.getSha256();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(type());
        source().writeTo(out);
        // routing
        out.writeBoolean(routingRequired);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        MappingMetadata that = (MappingMetadata) o;

        if (Objects.equals(this.routingRequired, that.routingRequired) == false) return false;
        if (source.equals(that.source) == false) return false;
        if (type.equals(that.type) == false) return false;

        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, source, routingRequired);
    }

    public MappingMetadata(StreamInput in) throws IOException {
        type = in.readString();
        source = CompressedXContent.readCompressedString(in);
        routingRequired = in.readBoolean();
    }

    public static Diff<MappingMetadata> readDiffFrom(StreamInput in) throws IOException {
        return SimpleDiffable.readDiffFrom(MappingMetadata::new, in);
    }
}
