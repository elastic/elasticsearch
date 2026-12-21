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
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * The nested fields of a mapping are read into their private schema only for a query that asked field caps for them. Without that
 * request field caps has already left them out, so merging the mappings neither looks for them nor builds the schema.
 */
public class IndexResolverNestedScopeTests extends ESTestCase {

    public void testNestedFieldsGoToThePrivateSchemaWhenNestedScopeIsSet() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, nestedIndex("ne"));
        assertThat(mapping, hasKey(NestedScopeField.NAMESPACE));
        assertThat(mapping.get(NestedScopeField.NAMESPACE).getProperties().get("items"), instanceOf(NestedScopeField.class));
        assertThat(mapping, hasKey("id"));
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.NESTED));
        assertThat(mapping.get("items").getProperties(), aMapWithSize(0));
    }

    public void testNestedParentIsAnOrdinaryFieldOfTheNestedTypeWhenEveryIndexThatMapsItNestsIt() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            nestedIndex("a"),
            index("b", field("id", "keyword")),
            index("c", field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword"))
        );
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.NESTED));
    }

    public void testNameThatIsNestedInSomeIndicesIsTheValueOfTheOthers() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("x", "nested"), field("x.y", "keyword")),
            index("b", field("x", "long"))
        );
        assertThat(mapping.get("x").getDataType(), equalTo(DataType.LONG));
        assertThat(mapping.get("x"), not(instanceOf(NestedScopeField.class)));
    }

    public void testNameThatIsNestedInSomeIndicesConflictsOnlyAmongTheValues() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("x", "nested"), field("x.y", "keyword")),
            index("b", field("x", "long")),
            index("c", field("x", "keyword"))
        );
        assertThat(mapping.get("x").getDataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(mapping.get("x"), instanceOf(TypeConflictedField.class));
        assertThat(
            ((TypeConflictedField) mapping.get("x")).getTypesToIndices(),
            equalTo(Map.of("long", Set.of("b"), "keyword", Set.of("c")))
        );
    }

    public void testNameThatIsNestedInSomeIndicesAndAnObjectInOthersIsTheObject() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.v", "keyword")),
            index("b", field("items", "object"), field("items.v", "keyword"))
        );
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.OBJECT));
    }

    public void testNameThatIsNestedInOneIndexAndAChildOfNestedInAnotherIsNoOrdinaryColumn() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("a", "object"), field("a.b", "nested"), field("a.b.v", "keyword")),
            index("b", field("a", "nested"), field("a.b", "long"))
        );
        assertThat(mapping.get("a").getProperties(), not(hasKey("b")));
    }

    public void testOrdinaryFieldOfAThirdIndexIsKeptWhereTheNameIsNestedInOneAndAChildInAnother() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("a", "object"), field("a.b", "nested"), field("a.b.v", "keyword")),
            index("b", field("a", "nested"), field("a.b", "long")),
            index("c", field("a", "object"), field("a.b", "long"))
        );
        assertThat(mapping.get("a").getProperties().get("b").getDataType(), equalTo(DataType.LONG));
    }

    public void testPartiallyMappedNestedParentIsNotWrappedAsPotentiallyUnmapped() {
        assumeNestedType();
        Map<String, EsField> mapping = resolveTrackingUnmappedFields(nestedIndex("a"), index("b", field("id", "keyword")));
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.NESTED));
        assertThat(mapping.get("items"), not(instanceOf(PotentiallyUnmappedSingleTypeEsField.class)));
    }

    public void testNestedObjectInsideANestedObjectIsNoColumn() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.parts", "nested"), field("items.parts.pn", "keyword"))
        );
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.NESTED));
        assertThat(mapping.get("items").getProperties(), not(hasKey("parts")));
    }

    /**
     * Under {@code subobjects: false} a nested field can have a dotted name, such as {@code metrics.service}, without a
     * {@code metrics} object, or with one that field caps reports as a plain object. Only a nested field can own what is below it.
     */
    public void testANestedFieldWithADottedNameIsAParentColumn() {
        assumeNestedType();
        for (FieldCapabilitiesIndexResponse index : List.of(
            index("a", field("metrics.service", "nested"), field("metrics.service.time", "long")),
            index("a", field("metrics", "object"), field("metrics.service", "nested"), field("metrics.service.time", "long"))
        )) {
            Map<String, EsField> mapping = resolve(true, index);
            EsField service = mapping.get("metrics").getProperties().get("service");
            assertThat(service.getDataType(), equalTo(DataType.NESTED));
            assertThat(((NestedEsField) service).children().keySet(), contains("time"));
        }
    }

    public void testNestedParentKeepsTheNestedSchemaApart() {
        Map<String, EsField> mapping = resolve(true, nestedIndex("ne"));
        assertThat(nestedLeaf(mapping, "items", "sku").getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testNestedFieldsAreNotScannedWithoutNestedScope() {
        Map<String, EsField> mapping = resolve(false, nestedIndex("ne"));
        assertThat(mapping, not(hasKey(NestedScopeField.NAMESPACE)));
        assertThat(mapping, hasKey("id"));
        assertThat(mapping.get("items").getDataType(), not(equalTo(DataType.NESTED)));
    }

    public void testOrdinaryFieldsResolveTheSameWhateverTheNestedScope() {
        FieldCapabilitiesIndexResponse[] indices = {
            index("one", field("id", "keyword"), field("obj", "object"), field("obj.n", "long"), field("when", "date")),
            index("two", field("id", "keyword"), field("obj", "object"), field("obj.n", "long"), field("when", "date")) };
        Map<String, EsField> withScope = resolve(true, indices);
        Map<String, EsField> withoutScope = resolve(false, indices);
        assertThat(withoutScope, equalTo(withScope));
        assertThat(withoutScope, not(hasKey(NestedScopeField.NAMESPACE)));
        assertThat(withoutScope.get("obj").getProperties(), aMapWithSize(1));
    }

    public void testTypeConflictsResolveTheSameWhateverTheNestedScope() {
        FieldCapabilitiesIndexResponse[] indices = {
            index("one", field("id", "keyword"), field("x", "keyword")),
            index("two", field("id", "keyword"), field("x", "long")) };
        Map<String, EsField> withScope = resolve(true, indices);
        Map<String, EsField> withoutScope = resolve(false, indices);
        assertThat(withoutScope, equalTo(withScope));
        assertThat(withoutScope.get("x").getDataType(), equalTo(withScope.get("x").getDataType()));
    }

    public void testNestedLeafFollowsTheFlattenedKillSwitchLikeAnOrdinaryField() {
        FieldCapabilitiesIndexResponse index = index(
            "ne",
            field("attrs", "flattened"),
            field("items", "nested"),
            field("items.attrs", "flattened")
        );
        Map<String, EsField> mapping = resolve(true, TransportVersion.current(), false, index);
        assertThat(mapping.get("attrs").getDataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(nestedLeaf(mapping, "items", "attrs").getDataType(), equalTo(DataType.UNSUPPORTED));
        Map<String, EsField> enabled = resolve(true, TransportVersion.current(), true, index);
        assertThat(enabled.get("attrs").getDataType(), equalTo(DataType.FLATTENED));
        assertThat(nestedLeaf(enabled, "items", "attrs").getDataType(), equalTo(DataType.FLATTENED));
    }

    public void testNestedLeafFollowsTheMinimumTransportVersionLikeAnOrdinaryField() {
        FieldCapabilitiesIndexResponse index = index(
            "ne",
            field("span", "date_range"),
            field("items", "nested"),
            field("items.span", "date_range")
        );
        Map<String, EsField> mapping = resolve(true, TransportVersion.minimumCompatible(), true, index);
        assertThat(mapping.get("span").getDataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(nestedLeaf(mapping, "items", "span").getDataType(), equalTo(DataType.UNSUPPORTED));
    }

    public void testNestedLeafIsTheFieldAnOrdinaryFieldWouldBe() {
        String[][] typesPerIndex = {
            { "keyword" },
            { "long" },
            { "date" },
            { "text" },
            { "short" },
            { "completion" },
            { "keyword", "keyword" },
            { "integer", "keyword" },
            { "short", "integer" },
            { "long", "double" },
            { "text", "keyword" } };
        for (String[] types : typesPerIndex) {
            FieldCapabilitiesIndexResponse[] indices = new FieldCapabilitiesIndexResponse[types.length];
            for (int i = 0; i < types.length; i++) {
                indices[i] = index("i" + i, field("v", types[i]), field("items", "nested"), field("items.v", types[i]));
            }
            Map<String, EsField> mapping = resolve(true, indices);
            NestedScopeField nested = (NestedScopeField) nestedLeaf(mapping, "items", "v");
            assertThat(Arrays.toString(types), nested.leaf(), equalTo(mapping.get("v")));
        }
    }

    public void testNestedLeafMergesOnlyTheOccurrencesInNestedScope() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.v", "integer")),
            index("b", field("items", "nested"), field("items.v", "keyword")),
            index("c", field("items", "object"), field("items.v", "long"))
        );
        TypeConflictedField leaf = (TypeConflictedField) ((NestedScopeField) nestedLeaf(mapping, "items", "v")).leaf();
        assertThat(leaf.getTypesToIndices(), equalTo(Map.of("integer", Set.of("a"), "keyword", Set.of("b"))));
        assertThat(mapping.get("items").getProperties().get("v").getDataType(), equalTo(DataType.LONG));
    }

    public void testSmallNumericLeafIsWidenedLikeAnOrdinaryColumn() {
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("small", "short"), field("items", "nested"), field("items.small", "short"))
        );
        NestedScopeField nested = (NestedScopeField) nestedLeaf(mapping, "items", "small");
        assertThat(nested.getDataType(), equalTo(DataType.SHORT));
        assertThat(nested.withWidenedSmallNumeric(), instanceOf(NestedScopeField.class));
        assertThat(nested.withWidenedSmallNumeric().getDataType(), equalTo(DataType.INTEGER));
        assertThat(((NestedScopeField) nested.withWidenedSmallNumeric()).leaf().getDataType(), equalTo(DataType.INTEGER));
    }

    public void testTheNestedParentCarriesItsChildren() {
        assumeNestedType();
        NestedEsField items = (NestedEsField) resolve(true, nestedIndex("ne")).get("items");
        assertThat(items.children().keySet(), contains("qty", "sku"));
        assertThat(items.children().get("qty").getDataType(), equalTo(DataType.LONG));
        assertThat(items.children().get("sku").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(items.getProperties(), aMapWithSize(0));
    }

    public void testTheNestedParentCarriesItsChildrenApartFromTheRuntimeFieldsNamedUnderIt() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, runtimeIndex("rt"));
        assertThat(((NestedEsField) mapping.get("items")).children().keySet(), contains("sku"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
    }

    public void testTheNestedParentCarriesTheObjectsAndCollectionsUnderIt() {
        assumeNestedType();
        Map<String, EsField> children = ((NestedEsField) resolve(
            true,
            index(
                "a",
                field("items", "nested"),
                field("items.dims", "object"),
                field("items.dims.w", "long"),
                field("items.parts", "nested"),
                field("items.parts.pn", "keyword")
            )
        ).get("items")).children();
        assertThat(children.get("dims").getDataType(), equalTo(DataType.OBJECT));
        assertThat(children.get("dims").getProperties().get("w").getDataType(), equalTo(DataType.LONG));
        assertThat(((NestedEsField) children.get("parts")).children().get("pn").getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testANestedParentUnderAnObjectCarriesItsChildren() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("o", "object"), field("o.items", "nested"), field("o.items.sku", "keyword"))
        );
        assertThat(((NestedEsField) mapping.get("o").getProperties().get("items")).children().keySet(), contains("sku"));
    }

    public void testRuntimeFieldNamedUnderANestedFieldIsAnOrdinaryColumnAndNoChild() {
        Map<String, EsField> mapping = resolve(true, runtimeIndex("rt"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(mapping.get(NestedScopeField.NAMESPACE).getProperties().get("items").getProperties(), aMapWithSize(1));
        assertThat(nestedLeaf(mapping, "items", "sku").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(collection(mapping, "items").parentRuntimeFields(), equalTo(Set.of("items.calc")));
    }

    public void testNestedChildNamedLikeARuntimeFieldOfAnotherIndexIsAChildAndTheRuntimeFieldTheOrdinaryColumn() {
        Map<String, EsField> mapping = resolve(true, runtimeIndex("rt"), childIndex("mp"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(ordinary(mapping, "items", "calc"), not(instanceOf(TypeConflictedField.class)));
        assertThat(((NestedScopeField) nestedLeaf(mapping, "items", "calc")).conflict(), nullValue());
        assertThat(collection(mapping, "items").parentRuntimeFields(), equalTo(Set.of("items.calc")));
    }

    public void testTheOrdinaryColumnTakesItsTypeFromTheRuntimeIndicesOnly() {
        Map<String, EsField> mapping = resolve(
            true,
            index("rt", field("items", "nested"), field("items.sku", "keyword"), runtimeField("items.calc", "long")),
            index("mp", field("items", "nested"), field("items.sku", "keyword"), field("items.calc", "keyword"))
        );
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(nestedLeaf(mapping, "items", "calc").getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testTheOwnerOfANameCanDifferInEveryIndex() {
        Map<String, EsField> mapping = resolve(true, runtimeIndex("a"), childIndex("b"), runtimeIndex("c"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(((NestedScopeField) nestedLeaf(mapping, "items", "calc")).conflict(), nullValue());
    }

    public void testFieldFromANodeThatDoesNotReportRuntimeFieldsStaysAChild() {
        Map<String, EsField> mapping = resolve(true, childIndex("old"));
        assertThat(mapping.containsKey("items") ? mapping.get("items").getProperties() : Map.of(), not(hasKey("calc")));
        assertThat(nestedLeaf(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(collection(mapping, "items").parentRuntimeFields(), equalTo(Set.of()));
    }

    private static FieldCapabilitiesIndexResponse runtimeIndex(String name) {
        return index(
            name,
            field("id", "keyword"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            runtimeField("items.calc", "long")
        );
    }

    private static FieldCapabilitiesIndexResponse childIndex(String name) {
        return index(name, field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword"), field("items.calc", "long"));
    }

    private static IndexFieldCapabilities runtimeField(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).isRuntimeField(true).build();
    }

    private static NestedScopeField collection(Map<String, EsField> mapping, String collection) {
        return (NestedScopeField) mapping.get(NestedScopeField.NAMESPACE).getProperties().get(collection);
    }

    private static EsField ordinary(Map<String, EsField> mapping, String object, String name) {
        return mapping.get(object).getProperties().get(name);
    }

    public void testARuntimeFieldOfOneIndexHidesAKeyOfANestedFlattenedFieldOfAnother() {
        FieldCapabilitiesIndexResponse runtime = index(
            "runtime",
            field("items", "nested"),
            new IndexFieldCapabilitiesBuilder("items.attrs.color", "keyword").isRuntimeField(true).build()
        );
        FieldCapabilitiesIndexResponse flattened = index("flattened", field("items", "nested"), field("items.attrs", "flattened"));
        IndexResolver.NamedFields named = new IndexResolver.NamedFields(Set.of("items.attrs.color"), Set.of(), Set.of());
        Map<String, EsField> mapping = resolve(named, true, runtime, flattened);
        assertThat(nestedLeaf(mapping, "items", "attrs").getProperties(), anEmptyMap());
        assertThat(ordinary(mapping, "items", "attrs").getProperties().get("color").getDataType(), equalTo(DataType.KEYWORD));
    }

    /**
     * A name behind a copy may not be read at all, as another copy may be in force where the query reads it. It is a key of a
     * collection, which the analyzer reads only by resolving a name to that collection, but not a column, which would be in the
     * output of every wildcard that matches it.
     */
    public void testANameBehindACopyIsAKeyOfACollectionButNotAColumn() {
        FieldCapabilitiesIndexResponse index = index(
            "flattened",
            field("attrs", "flattened"),
            field("items", "nested"),
            field("items.attrs", "flattened")
        );
        IndexResolver.NamedFields named = new IndexResolver.NamedFields(Set.of(), Set.of(), Set.of("attrs.color", "items.attrs.color"));
        Map<String, EsField> mapping = resolve(named, true, index);
        assertThat(mapping.get("attrs").getProperties(), anEmptyMap());
        assertThat(nestedLeaf(mapping, "items", "attrs").getProperties().get("color").getDataType(), equalTo(DataType.KEYWORD));
    }

    /** The parent of a nested object is a column only in a build that knows the nested type. */
    private static void assumeNestedType() {
        assumeTrue("the nested type needs the nested feature flag", DataType.NESTED.supportedVersion().supportedLocally());
    }

    private static EsField nestedLeaf(Map<String, EsField> mapping, String collection, String name) {
        return mapping.get(NestedScopeField.NAMESPACE).getProperties().get(collection).getProperties().get(name);
    }

    private static FieldCapabilitiesIndexResponse nestedIndex(String name) {
        return index(name, field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword"), field("items.qty", "long"));
    }

    private static Map<String, EsField> resolveTrackingUnmappedFields(FieldCapabilitiesIndexResponse... indices) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            "*",
            false,
            new IndexResolver.FieldsInfo(caps, TransportVersion.current(), false, false, false, false, false, false, true, null, true),
            true,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping();
    }

    private static Map<String, EsField> resolve(
        IndexResolver.NamedFields namedFields,
        boolean nestedScope,
        FieldCapabilitiesIndexResponse... indices
    ) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            "*",
            false,
            new IndexResolver.FieldsInfo(
                caps,
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                false,
                true,
                namedFields,
                nestedScope
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping();
    }

    private static Map<String, EsField> resolve(boolean nestedScope, FieldCapabilitiesIndexResponse... indices) {
        return resolve(nestedScope, TransportVersion.current(), true, indices);
    }

    private static Map<String, EsField> resolve(
        boolean nestedScope,
        TransportVersion minTransportVersion,
        boolean flattenedDataTypeEnabled,
        FieldCapabilitiesIndexResponse... indices
    ) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            "*",
            false,
            new IndexResolver.FieldsInfo(
                caps,
                minTransportVersion,
                false,
                false,
                false,
                false,
                false,
                false,
                flattenedDataTypeEnabled,
                null,
                nestedScope
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping();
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
