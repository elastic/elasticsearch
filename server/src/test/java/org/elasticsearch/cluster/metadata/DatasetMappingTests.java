/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.metadata;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.mapper.ObjectMapper;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;

public class DatasetMappingTests extends AbstractWireSerializingTestCase<DatasetMapping> {

    @Override
    protected Writeable.Reader<DatasetMapping> instanceReader() {
        return DatasetMapping::new;
    }

    @Override
    protected DatasetMapping createTestInstance() {
        return DatasetTests.randomMapping();
    }

    @Override
    protected DatasetMapping mutateInstance(DatasetMapping instance) {
        DatasetMapping.Mappings mappings = instance.mappings();
        if (mappings == null) {
            // createTestInstance always builds non-null mappings; keep a one-field non-shortcut path if null appears.
            return new DatasetMapping(
                new DatasetMapping.Mappings(
                    randomFrom(DatasetMapping.Dynamic.values()),
                    Map.of("col_0", new DatasetFieldMapping("keyword", null))
                )
            );
        }
        return switch (between(0, 1)) {
            case 0 -> new DatasetMapping(
                new DatasetMapping.Mappings(
                    randomValueOtherThan(mappings.dynamic(), () -> randomFrom(DatasetMapping.Dynamic.values())),
                    mappings.properties()
                )
            );
            default -> {
                Map<String, DatasetFieldMapping> properties = new LinkedHashMap<>(mappings.properties());
                properties.put(
                    randomValueOtherThanMany(properties::containsKey, () -> randomAlphaOfLength(5).toLowerCase(Locale.ROOT)),
                    new DatasetFieldMapping("keyword", null)
                );
                yield new DatasetMapping(new DatasetMapping.Mappings(mappings.dynamic(), properties));
            }
        };
    }

    /**
     * Guard against vocabulary drift from the index mapper's {@code dynamic} parameter. We deliberately do NOT reuse
     * {@link ObjectMapper.Dynamic} (it carries STRICT/RUNTIME, which are meaningless for read-only external data —
     * reusing it would let our type represent invalid states). Instead our {@link DatasetMapping.Dynamic} is the
     * {TRUE, FALSE} subset, and this test pins that relationship: if ES adds, renames, or removes a dynamic value, it
     * fails and forces us to re-decide whether to support it rather than silently diverging.
     */
    public void testDynamicStaysInSyncWithIndexMapperDynamic() {
        Set<String> esValues = Arrays.stream(ObjectMapper.Dynamic.values()).map(Enum::name).collect(Collectors.toSet());
        Set<String> ourValues = Arrays.stream(DatasetMapping.Dynamic.values()).map(Enum::name).collect(Collectors.toSet());

        // Every value we support must exist in the index mapper under the same name.
        assertTrue(
            "DatasetMapping.Dynamic " + ourValues + " must be a subset of ObjectMapper.Dynamic " + esValues,
            esValues.containsAll(ourValues)
        );
        // The index-mapper values we deliberately exclude are STRICT, RUNTIME, and FLATTENED. If this set changes, the
        // index mapper grew/renamed a dynamic value and we must consciously decide how external datasets treat it.
        // FLATTENED is an internal unmapped-fields sink policy (see ObjectMapper.Dynamic.getRootDynamic), not a
        // user-declarable dataset policy, so external datasets treat it the same as STRICT/RUNTIME: unsupported.
        Set<String> excluded = new HashSet<>(esValues);
        excluded.removeAll(ourValues);
        assertEquals(Set.of("STRICT", "RUNTIME", "FLATTENED"), excluded);

        // Parse vocabulary stays aligned: we accept our values case-insensitively and reject the excluded ones.
        assertEquals(DatasetMapping.Dynamic.TRUE, DatasetMapping.Dynamic.fromString("true"));
        assertEquals(DatasetMapping.Dynamic.FALSE, DatasetMapping.Dynamic.fromString("false"));
        expectThrows(IllegalArgumentException.class, () -> DatasetMapping.Dynamic.fromString("strict"));
        expectThrows(IllegalArgumentException.class, () -> DatasetMapping.Dynamic.fromString("runtime"));
    }

    /**
     * The {@code mappings} block deliberately supports only {@code dynamic} and {@code properties}. Every other
     * core mapping-level key must be rejected, so we cannot silently diverge from (or accidentally absorb a divergent
     * reading of) the core mapping vocabulary — supporting a new key has to be a deliberate, test-breaking change.
     */
    public void testRejectsCoreMappingsKeysWeDoNotSupport() throws IOException {
        // _id is here because it is the one key the two entry points disagree on: refused on registration, skipped on read.
        for (String key : List.of("runtime", "dynamic_templates", "_routing", "_meta", "_field_names", "subobjects", "_size", "_id")) {
            String json = "{\"dynamic\":\"true\",\"" + key + "\":{}}";
            try (XContentParser parser = createParser(JsonXContent.jsonXContent, json)) {
                parser.nextToken(); // advance to START_OBJECT, where parseMappings expects to begin
                Exception e = expectThrows(Exception.class, () -> DatasetMapping.parseMappings(parser));
                assertThat("core mappings key [" + key + "] must be rejected", e.getMessage(), containsString(key));
            }
        }
    }

    public void testAssembleReturnsNullWhenMappingsAbsent() {
        assertNull(DatasetMapping.assemble(null));
    }

    /**
     * A 9.5 node wrote {@code {"path": "<column>"}} and nothing else. The parser matches the block by key and skips
     * its contents unexamined, so the other two shapes cost nothing to tolerate and cover 9.5 having been laxer than
     * it looks. The rest of the block must survive, or an upgraded node cannot load its own gateway metadata.
     */
    public void testStoredMappingsSkipUnsupportedIdBlock() throws IOException {
        for (String idBlock : new String[] { "{\"path\":\"request_id\"}", "{\"type\":\"keyword\"}", "{}" }) {
            String json = "{\"dynamic\":\"true\",\"properties\":{\"request_id\":{\"type\":\"keyword\"}},\"_id\":" + idBlock + "}";
            try (XContentParser parser = createParser(JsonXContent.jsonXContent, json)) {
                parser.nextToken();
                DatasetMapping.Mappings mappings = DatasetMapping.parseStoredMappings(parser);
                assertEquals(DatasetMapping.Dynamic.TRUE, mappings.dynamic());
                assertEquals(Set.of("request_id"), mappings.properties().keySet());
            }
        }
    }

    /**
     * Written as raw stream bytes because no in-repo writer puts a value in the {@code _id.path} slot. The
     * trailing marker is the point: a reader that dropped the read instead of consuming the slot would leave the
     * stream misaligned against a 9.5 peer.
     */
    public void testIdPathSlotIsReadAndDiscarded() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeEnum(DatasetMapping.Dynamic.TRUE);
            out.writeMap(Map.of("request_id", new DatasetFieldMapping("keyword", null)), (o, v) -> v.writeTo(o));
            out.writeOptionalString("request_id");
            out.writeString("trailing");

            try (StreamInput in = out.bytes().streamInput()) {
                DatasetMapping.Mappings mappings = new DatasetMapping.Mappings(in);
                assertEquals(DatasetMapping.Dynamic.TRUE, mappings.dynamic());
                assertEquals(Set.of("request_id"), mappings.properties().keySet());
                assertEquals("trailing", in.readString());
            }
        }
    }

    public void testDynamicRejectsUnknownValue() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> DatasetMapping.Dynamic.fromString("strict"));
        assertTrue(e.getMessage().contains("strict"));
    }

    public void testDynamicDefaultMappingsPreservesOrderAndSource() throws IOException {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("when", new DatasetFieldMapping("date", "ts"));
        props.put("amount", new DatasetFieldMapping("double", null));
        DatasetMapping.Mappings mappings = new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, props);
        DatasetMapping mapping = new DatasetMapping(mappings);
        DatasetMapping copy = copyInstance(mapping);
        assertEquals(mapping, copy);
        assertEquals("ts", copy.mappings().properties().get("when").path());
        assertEquals(java.util.List.of("when", "amount"), java.util.List.copyOf(copy.mappings().properties().keySet()));
    }
}
