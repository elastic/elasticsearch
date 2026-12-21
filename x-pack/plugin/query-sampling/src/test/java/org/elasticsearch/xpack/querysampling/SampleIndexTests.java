/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling;

import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.querysampling.capture.CapturedQuery;

import java.io.IOException;
import java.lang.reflect.RecordComponent;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class SampleIndexTests extends ESTestCase {

    public void testTheNameOfAnIndexHoldsItsCycle() {
        long cycleId = randomLongBetween(0, 99_999_999_999_999L);
        String name = SampleIndex.indexName(cycleId);
        assertThat(name.length(), equalTo(SampleIndex.INDEX_PREFIX.length() + 14));
        assertThat(name, equalTo(SampleIndex.INDEX_PREFIX + String.format(Locale.ROOT, "%014d", cycleId)));
        assertThat(SampleIndex.cycleId(name), equalTo(OptionalLong.of(cycleId)));
    }

    public void testOnlyTheNameThatIndexNameGivesIsACycle() {
        assertThat(SampleIndex.cycleId(SampleIndex.ALIAS), equalTo(OptionalLong.empty()));
        assertThat(SampleIndex.cycleId(SampleIndex.INDEX_PREFIX), equalTo(OptionalLong.empty()));
        assertThat("not padded, so not the name of a cycle", SampleIndex.cycleId(SampleIndex.INDEX_PREFIX + "1"), is(OptionalLong.empty()));
        assertThat(SampleIndex.cycleId(SampleIndex.INDEX_PREFIX + "1765900000000"), is(OptionalLong.empty()));
        assertThat("a sign", SampleIndex.cycleId(SampleIndex.INDEX_PREFIX + "-0000000000001"), is(OptionalLong.empty()));
        assertThat(SampleIndex.cycleId(SampleIndex.INDEX_PREFIX + "0000000000012a"), is(OptionalLong.empty()));
        assertThat(SampleIndex.cycleId(SampleIndex.INDEX_PREFIX + "000000000001.0"), is(OptionalLong.empty()));
        assertThat("too long", SampleIndex.cycleId(SampleIndex.INDEX_PREFIX + "000000000000001"), is(OptionalLong.empty()));
        assertThat(SampleIndex.cycleId(".other-1"), equalTo(OptionalLong.empty()));
        assertThat(SampleIndex.cycleId("vectors-1"), equalTo(OptionalLong.empty()));
    }

    public void testACycleIdMustFitTheName() {
        expectThrows(IllegalArgumentException.class, () -> SampleIndex.indexName(-1));
        expectThrows(IllegalArgumentException.class, () -> SampleIndex.indexName(100_000_000_000_000L));
        assertThat(SampleIndex.indexName(99_999_999_999_999L), equalTo(SampleIndex.INDEX_PREFIX + "99999999999999"));
        assertThat(SampleIndex.indexName(0), equalTo(SampleIndex.INDEX_PREFIX + "00000000000000"));
    }

    public void testTheNamesSortAsTheCyclesDo() {
        long older = randomLongBetween(0, 99_999_999_999_998L);
        long newer = randomLongBetween(older + 1, 99_999_999_999_999L);
        assertThat(SampleIndex.indexName(older).compareTo(SampleIndex.indexName(newer)) < 0, is(true));
        // also when the ids differ in length, which the digits of a number do without the padding
        assertThat(SampleIndex.indexName(1).compareTo(SampleIndex.indexName(10)) < 0, is(true));
        assertThat(SampleIndex.indexName(999_999_999_999L).compareTo(SampleIndex.indexName(1_000_000_000_000L)) < 0, is(true));
    }

    public void testTheDescriptorClaimsTheIndicesAndTheAlias() {
        SystemIndexDescriptor descriptor = SampleIndex.descriptor();
        assertThat(descriptor.matchesIndexPattern(SampleIndex.indexName(randomLongBetween(0, 99_999_999_999_999L))), is(true));
        assertThat("the alias of the latest cycle is a system index name too", descriptor.matchesIndexPattern(SampleIndex.ALIAS), is(true));
        assertThat(descriptor.matchesIndexPattern("vectors"), is(false));
        assertThat(descriptor.matchesIndexPattern(".other-index"), is(false));
    }

    public void testTheDescriptorIsInternalAndUnmanaged() {
        SystemIndexDescriptor descriptor = SampleIndex.descriptor();
        assertThat("the plugin applies the mapping and the settings of each cycle", descriptor.isAutomaticallyManaged(), is(true));
        assertThat("no product can reach the samples", descriptor.isExternal(), is(false));
        assertThat(descriptor.getAllowedElasticProductOrigins().isEmpty(), is(true));
        assertThat(descriptor.isNetNew(), is(true));
    }

    @SuppressWarnings("unchecked")
    public void testTheMappingIsStrictAndVersioned() throws IOException {
        Map<String, Object> mapping;
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, SampleIndex.mappings())) {
            mapping = parser.map();
        }
        Map<String, Object> doc = (Map<String, Object>) mapping.get("_doc");
        assertThat(doc.get("dynamic"), equalTo("strict"));
        assertThat(
            ((Map<String, Object>) doc.get("_meta")).get(SystemIndexDescriptor.VERSION_META_KEY),
            equalTo(SampleIndex.SCHEMA_VERSION)
        );
        Map<String, Object> properties = (Map<String, Object>) doc.get("properties");
        assertThat(properties.containsKey("indices_options"), is(false));
        assertThat(((Map<String, Object>) properties.get("vector")).get("type"), equalTo("binary"));
    }

    /**
     * What a captured query holds is what the index has to keep: a component that is added to {@link CapturedQuery} fails this test
     * until it has a field in the mapping, or is named here as one that is not kept.
     */
    @SuppressWarnings("unchecked")
    public void testTheMappingCoversCapturedQuery() throws IOException {
        Map<String, Object> properties;
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, SampleIndex.mappings())) {
            properties = (Map<String, Object>) ((Map<String, Object>) parser.map().get("_doc")).get("properties");
        }
        // not kept: the indices are stored as they expanded to, so how they expand does not matter
        Set<String> notKept = Set.of("indicesOptions");
        // kept under another name
        Map<String, String> renamed = Map.of("queryVector", "vector");
        for (RecordComponent component : CapturedQuery.class.getRecordComponents()) {
            if (notKept.contains(component.getName())) {
                continue;
            }
            String field = renamed.getOrDefault(component.getName(), snakeCase(component.getName()));
            assertThat("no field for [" + component.getName() + "]", properties.containsKey(field), is(true));
        }
    }

    private static String snakeCase(String camelCase) {
        return camelCase.replaceAll("([A-Z])", "_$1").toLowerCase(Locale.ROOT);
    }

    public void testTheSettingsHaveOneShardAndAreHidden() {
        assertThat(SampleIndex.settings().get("index.number_of_shards"), equalTo("1"));
        assertThat(SampleIndex.settings().getAsBoolean("index.hidden", false), is(true));
    }
}
