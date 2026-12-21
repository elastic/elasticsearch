/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.index.EsIndex;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * {@link IndexResolver} records {@code flattened} parents on {@link EsIndex#flattenedParents()} so the analyzer can materialize keys
 * on demand, while discarding ancestor-only field-caps entries that do not hold keys.
 */
public class IndexResolverKeysTests extends ESTestCase {

    public void testFlattenedParentIsRecordedAndCreatesKeywordKey() {
        EsIndex esIndex = resolveIndex(TransportVersion.current(), Set.of(), index("flat", field("attrs", "flattened")));
        assertThat(esIndex.mapping().get("attrs").getDataType(), equalTo(DataType.FLATTENED));
        assertThat(esIndex.mapping().get("attrs").getProperties().containsKey("bar"), equalTo(false));
        EsField key = esIndex.flattenedParents().resolveOrdinaryKey("attrs.bar");
        assertThat(key, notNullValue());
        assertThat(key.getDataType(), equalTo(DataType.KEYWORD));
    }

    /** A key declares no type: the field another index maps gives the column its type in the mapping. */
    public void testAMappedLeafTypesTheColumn() {
        EsIndex esIndex = resolveIndex(
            TransportVersion.current(),
            Set.of(),
            index("flat", field("attrs", "flattened")),
            index("typed", field("attrs", "object"), field("attrs.bar", "long"))
        );
        assertThat(esIndex.mapping().get("attrs").getProperties().get("bar").getDataType(), equalTo(DataType.LONG));
        assertThat(esIndex.flattenedParents().resolveOrdinaryKey("attrs.bar"), notNullValue());
    }

    public void testANameUnderNoFlattenedFieldHasNoFlattenedParent() {
        EsIndex esIndex = resolveIndex(TransportVersion.current(), Set.of(), index("kw", field("attrs", "keyword")));
        assertThat(esIndex.flattenedParents().isEmpty(), equalTo(true));
        assertThat(esIndex.flattenedParents().resolveOrdinaryKey("attrs.bar"), nullValue());
    }

    /** With a node that predates keys, flattened parents are not recorded: no node reads keys. */
    public void testWithAnOlderNodeFlattenedParentsAreNotRecorded() {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_flattened_keys"));
        EsIndex esIndex = resolveIndex(older, Set.of(), index("flat", field("attrs", "flattened")));
        assertThat(esIndex.flattenedParents().isEmpty(), equalTo(true));
        assertThat(esIndex.flattenedParents().resolveOrdinaryKey("attrs.bar"), nullValue());
    }

    /**
     * A field returned only as the parent path of a name the query uses counts only if it holds keys, so it does not change how the
     * name resolves.
     */
    public void testAParentPathThatHoldsNoKeysIsNotAField() {
        FieldCapabilitiesIndexResponse index = index("ranges", field("f", "ip_range"), field("f.raw", "keyword"));
        Map<String, EsField> mapping = resolveIndex(TransportVersion.current(), Set.of("f"), index).mapping();
        assertThat(mapping.get("f").getDataType(), equalTo(DataType.OBJECT));
        assertThat(mapping.get("f").getProperties().get("raw").getDataType(), equalTo(DataType.KEYWORD));
    }

    /** An object returned only as a parent path still holds the names below it, so it stays, as a passthrough object does. */
    public void testAParentPathThatIsAnObjectStays() {
        Map<String, EsField> mapping = resolveIndex(
            TransportVersion.current(),
            Set.of("metrics"),
            index("tsdb", field("metrics", "object"), field("metrics.cpu", "double"))
        ).mapping();
        assertThat(mapping.get("metrics").getDataType(), equalTo(DataType.OBJECT));
        assertThat(mapping.get("metrics").getProperties().get("cpu").getDataType(), equalTo(DataType.DOUBLE));
    }

    public void testAParentPathThatHoldsKeysIsAField() {
        EsIndex esIndex = resolveIndex(TransportVersion.current(), Set.of("attrs"), index("flat", field("attrs", "flattened")));
        assertThat(esIndex.mapping().get("attrs").getDataType(), equalTo(DataType.FLATTENED));
        assertThat(esIndex.flattenedParents().resolveOrdinaryKey("attrs.bar"), notNullValue());
    }

    private static EsIndex resolveIndex(
        TransportVersion minimumVersion,
        Set<String> parentPaths,
        FieldCapabilitiesIndexResponse... indices
    ) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            "*",
            false,
            new IndexResolver.FieldsInfo(caps, minimumVersion, false, false, false, false, false, false, true, true, parentPaths, false),
            false,
            IndexResolver.DO_NOT_GROUP
        ).get();
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static FieldCapabilitiesIndexResponse index(String index, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(index, index, byName, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }
}
