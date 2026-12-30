/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.get;

import org.apache.lucene.util.CollectionUtil;
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesResponseTests;
import org.elasticsearch.action.admin.indices.mapping.get.GetMappingsResponseTests;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.ChunkedToXContentObject;
import org.elasticsearch.index.RandomCreateIndexGenerator;
import org.elasticsearch.test.AbstractChunkedSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class GetIndexResponseTests extends ESTestCase {

    protected GetIndexResponse createTestInstance() {
        String[] indices = generateRandomStringArray(5, 5, false, false);
        Map<String, MappingMetadata> mappings = new HashMap<>();
        Map<String, List<AliasMetadata>> aliases = new HashMap<>();
        Map<String, Settings> settings = new HashMap<>();
        Map<String, Settings> defaultSettings = new HashMap<>();
        Map<String, String> dataStreams = new HashMap<>();
        IndexScopedSettings indexScopedSettings = IndexScopedSettings.DEFAULT_SCOPED_SETTINGS;
        boolean includeDefaults = randomBoolean();
        for (String index : indices) {
            mappings.put(index, GetMappingsResponseTests.createMappingsForIndex());

            List<AliasMetadata> aliasMetadataList = new ArrayList<>();
            int aliasesNum = randomIntBetween(0, 3);
            for (int i = 0; i < aliasesNum; i++) {
                aliasMetadataList.add(
                    GetAliasesResponseTests.createAliasMetadata(
                        s -> aliasMetadataList.stream().map(AliasMetadata::alias).toList().contains(s)
                    )
                );
            }
            CollectionUtil.timSort(aliasMetadataList, Comparator.comparing(AliasMetadata::alias));
            aliases.put(index, Collections.unmodifiableList(aliasMetadataList));

            Settings.Builder builder = Settings.builder();
            builder.put(RandomCreateIndexGenerator.randomIndexSettings());
            settings.put(index, builder.build());

            if (includeDefaults) {
                defaultSettings.put(index, indexScopedSettings.diff(settings.get(index), Settings.EMPTY));
            }

            if (randomBoolean()) {
                dataStreams.put(index, randomAlphaOfLength(5).toLowerCase(Locale.ROOT));
            }
        }
        return new GetIndexResponse(indices, mappings, aliases, settings, defaultSettings, dataStreams);
    }

    public void testChunking() throws IOException {
        AbstractChunkedSerializingTestCase.assertChunkCount(createTestInstance(), response -> response.getIndices().length + 2);
    }

    /** Only look up and decompress mappings for indices with a requested mapping field. */
    public void testFilteredMappings() throws IOException {
        final var mappings = new HashMap<String, MappingMetadata>() {
            @Override
            public MappingMetadata get(Object key) {
                assertEquals("second", key);
                return super.get(key);
            }
        };
        mappings.put("first", MappingMetadata.EMPTY_MAPPINGS);
        mappings.put(
            "second",
            new MappingMetadata("_doc", Map.of("properties", Map.of("name", Map.of("type", "keyword")), "dynamic", false))
        );
        final var response = new GetIndexResponse(
            new String[] { "first", "second" },
            mappings,
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of("first", "logs")
        );
        try (
            final var builder = XContentBuilder.builder(XContentType.JSON, Set.of("*.data_stream", "second.mappings.properties"), Set.of())
        ) {
            ChunkedToXContentObject.wrapAsToXContentObject(response).toXContent(builder, ToXContent.EMPTY_PARAMS);
            assertEquals(
                """
                    {"first":{"data_stream":"logs"},"second":{"mappings":{"properties":{"name":{"type":"keyword"}}}}}""",
                Strings.toString(builder)
            );
        }
    }
}
