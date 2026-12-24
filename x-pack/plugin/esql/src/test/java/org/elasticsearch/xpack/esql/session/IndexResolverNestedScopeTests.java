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
import org.elasticsearch.xpack.esql.core.type.InvalidMappedRoleField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * The nested fields of a mapping are the children of their collection's column only for a query that asked field caps for them.
 * Without that request field caps has already left them out, so merging the mappings does not look for them. The children of a
 * collection are resolved as the fields of an index are.
 */
public class IndexResolverNestedScopeTests extends ESTestCase {

    public void testNestedFieldsGoToTheParentColumnOnlyWhenNestedScopeIsSet() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, nestedIndex("ne"));
        assertThat(mapping.keySet(), containsInAnyOrder("id", "items"));
        assertThat(((NestedEsField) mapping.get("items")).children().keySet(), contains("qty", "sku"));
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

    /**
     * The nested type is a type like any other, so a name that is nested in one index and a value in another is a type conflict. It
     * is no collection, so the fields of the nested objects have nowhere to go.
     */
    public void testNameThatIsNestedInSomeIndicesAndAValueInOthersIsATypeConflict() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("x", "nested"), field("x.y", "keyword")),
            index("b", field("x", "long"))
        );
        assertThat(mapping.keySet(), contains("x"));
        assertThat(mapping.get("x").getProperties(), anEmptyMap());
        assertThat(mapping.get("x"), instanceOf(TypeConflictedField.class));
        assertThat(
            ((TypeConflictedField) mapping.get("x")).getTypesToIndices(),
            equalTo(Map.of("long", Set.of("b"), "nested", Set.of("a")))
        );
    }

    public void testNameThatIsNestedInSomeIndicesConflictsWithEveryValue() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("x", "nested"), field("x.y", "keyword")),
            index("b", field("x", "long")),
            index("c", field("x", "keyword"))
        );
        assertThat(mapping.get("x").getDataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(
            ((TypeConflictedField) mapping.get("x")).getTypesToIndices(),
            equalTo(Map.of("long", Set.of("b"), "keyword", Set.of("c"), "nested", Set.of("a")))
        );
    }

    /**
     * An object only shapes the fields under it, as it does beside a value, so a name that is nested in one index and an object in
     * another is the collection. A field the other index maps under the object is a field of the parent documents there, an ordinary
     * column of its own, so the child only has the occurrences of the index that nests it.
     */
    public void testNameThatIsNestedInSomeIndicesAndAnObjectInOthersIsTheCollection() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.v", "keyword")),
            index("b", field("items", "object"), field("items.v", "long"))
        );
        NestedEsField items = (NestedEsField) mapping.get("items");
        assertThat(items.children().get("v").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(items.getProperties().get("v").getDataType(), equalTo(DataType.LONG));
    }

    /**
     * A name that is a collection of the top-level documents in one index and a field of another collection's objects in another is
     * only the child of the second's collection: a name that some index maps under a nested object is no collection of the
     * top-level documents.
     */
    public void testNameThatIsNestedInOneIndexAndAChildOfNestedInAnotherIsOnlyTheChild() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("a", "object"), field("a.b", "nested"), field("a.b.v", "keyword")),
            index("b", field("a", "nested"), field("a.b", "long"))
        );
        assertThat(((NestedEsField) mapping.get("a")).children().get("b").getDataType(), equalTo(DataType.LONG));
        assertThat(mapping.get("a").getProperties(), not(hasKey("b")));
    }

    /** The field of the top-level documents merges the occurrences of the indices where they own it, as any field does. */
    public void testFieldOfTheTopLevelDocumentsIsNestedInOneIndexAndAValueInAThird() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("a", "object"), field("a.b", "nested"), field("a.b.v", "keyword")),
            index("b", field("a", "nested"), field("a.b", "long")),
            index("c", field("a", "object"), field("a.b", "long"))
        );
        assertThat(mapping.get("a").getProperties().get("b").getDataType(), equalTo(DataType.LONG));
        assertThat(((NestedEsField) mapping.get("a")).children().get("b").getDataType(), equalTo(DataType.LONG));
    }

    /** A nested mapping that is no collection, as another index nests the name deeper, is no type of the field. */
    public void testANestedMappingThatIsNoCollectionTakesNoPartInTheConflictOfTheOthers() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("a", "object"), field("a.b", "nested"), field("a.b.v", "keyword")),
            index("b", field("a", "nested"), field("a.b", "long")),
            index("c", field("a", "object"), field("a.b", "long")),
            index("d", field("a", "object"), field("a.b", "keyword"))
        );
        assertThat(
            ((TypeConflictedField) mapping.get("a").getProperties().get("b")).getTypesToIndices(),
            equalTo(Map.of("long", Set.of("c"), "keyword", Set.of("d")))
        );
    }

    /** As for its types, the analyzers of a text field are those of the indices it is merged from. */
    public void testANestedMappingThatIsNoCollectionHasNoAnalyzer() {
        assumeNestedType();
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    index("a", field("a", "object"), field("a.b", "nested"), field("a.b.v", "keyword")),
                    index("b", field("a", "nested"), field("a.b", "long")),
                    index("c", field("a", "object"), new IndexFieldCapabilitiesBuilder("a.b", "text").indexAnalyzer("standard").build()),
                    index("d", field("a", "object"), new IndexFieldCapabilitiesBuilder("a.b", "text").indexAnalyzer("english").build())
                )
            )
            .build();
        Map<String, EsField> mapping = IndexResolver.mergedMappings(
            "*",
            false,
            new IndexResolver.FieldsInfo(caps, TransportVersion.current(), false, false, false, false, true, false, true, null, true),
            false,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping();
        assertThat(((TextEsField) mapping.get("a").getProperties().get("b")).analyzerGroups(), hasSize(2));
    }

    /** A name that some index maps as a field, of the nested type as of any other, is no key of a flattened field in the others. */
    public void testANameThatIsNestedInOneIndexIsNoKeyOfAFlattenedFieldInAnother() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            new IndexResolver.NamedFields(Set.of("p.q"), Set.of()),
            true,
            index("a", field("p", "object"), field("p.q", "nested"), field("p.q.v", "keyword")),
            index("b", field("p", "flattened"))
        );
        NestedEsField q = (NestedEsField) mapping.get("p").getProperties().get("q");
        assertThat(q.children().keySet(), contains("v"));
    }

    public void testANameThatIsNestedInsideACollectionIsNoKeyOfAFlattenedChildInAnother() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            new IndexResolver.NamedFields(Set.of("items.p.q"), Set.of()),
            true,
            index("a", field("items", "nested"), field("items.p", "object"), field("items.p.q", "nested"), field("items.p.q.v", "keyword")),
            index("b", field("items", "nested"), field("items.p", "flattened"))
        );
        NestedEsField q = (NestedEsField) nestedLeaf(mapping, "items", "p").getProperties().get("q");
        assertThat(q.children().keySet(), contains("v"));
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
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, nestedIndex("ne"));
        assertThat(nestedLeaf(mapping, "items", "sku").getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testNestedFieldsAreNotScannedWithoutNestedScope() {
        Map<String, EsField> mapping = resolve(false, nestedIndex("ne"));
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
        assumeNestedType();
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

    public void testWithoutTheNestedTypeNoColumnCarriesTheNestedFields() {
        FieldCapabilitiesIndexResponse index = index(
            "ne",
            field("span", "date_range"),
            field("items", "nested"),
            field("items.span", "date_range")
        );
        Map<String, EsField> mapping = resolve(true, TransportVersion.minimumCompatible(), true, index);
        assertThat(mapping.get("span").getDataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(mapping.get("items"), not(instanceOf(NestedEsField.class)));
    }

    public void testNestedLeafIsTheFieldAnOrdinaryFieldWouldBe() {
        assumeNestedType();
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
            assertThat(Arrays.toString(types), nestedLeaf(mapping, "items", "v"), equalTo(mapping.get("v")));
        }
    }

    public void testNestedLeafMergesTheOccurrencesOfEveryIndex() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.v", "integer")),
            index("b", field("items", "nested"), field("items.v", "keyword"))
        );
        TypeConflictedField leaf = (TypeConflictedField) nestedLeaf(mapping, "items", "v");
        assertThat(leaf.getTypesToIndices(), equalTo(Map.of("integer", Set.of("a"), "keyword", Set.of("b"))));
    }

    /** The child and the property each merge their own occurrences: the child's type conflict names only the indices that nest it. */
    public void testChildrenAndPropertiesMergeTheirOwnOccurrences() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.v", "integer")),
            index("b", field("items", "nested"), field("items.v", "keyword")),
            index("c", field("items", "object"), field("items.v", "long"))
        );
        assertThat(mapping.get("items").getDataType(), equalTo(DataType.NESTED));
        assertThat(mapping.get("items").getProperties().get("v").getDataType(), equalTo(DataType.LONG));
        assertThat(
            ((TypeConflictedField) nestedLeaf(mapping, "items", "v")).getTypesToIndices(),
            equalTo(Map.of("integer", Set.of("a"), "keyword", Set.of("b")))
        );
    }

    public void testSmallNumericLeafIsWidenedLikeAnOrdinaryColumn() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("small", "short"), field("items", "nested"), field("items.small", "short"))
        );
        EsField nested = nestedLeaf(mapping, "items", "small");
        assertThat(nested, equalTo(mapping.get("small")));
        assertThat(nested.withWidenedSmallNumeric().getDataType(), equalTo(DataType.INTEGER));
    }

    public void testIndicesThatAgreeShareOneCollection() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("items", "nested"), field("items.sku", "keyword")),
            index("b", field("items", "nested"), field("items.sku", "keyword"), field("items.qty", "long"))
        );
        assertThat(nestedLeaf(mapping, "items", "sku").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(nestedLeaf(mapping, "items", "qty").getDataType(), equalTo(DataType.LONG));
    }

    /** A collection's children are resolved as an index's fields are, so a collection inside it is one of a different type. */
    public void testCollectionNestedInOneIndexAndAValueInAnotherIsATypeConflictInsideTheCollection() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("p", "nested"), field("p.q", "nested"), field("p.q.v", "keyword")),
            index("b", field("p", "nested"), field("p.q", "keyword"))
        );
        assertThat(
            ((TypeConflictedField) nestedLeaf(mapping, "p", "q")).getTypesToIndices(),
            equalTo(Map.of("keyword", Set.of("b"), "nested", Set.of("a")))
        );
    }

    /**
     * Inside a collection too, an object only shapes the fields under it: the collection inside it holds its own children, and the
     * fields another index maps under the object are fields of the outer collection's objects there, so as children of the inner
     * collection they are role conflicts.
     */
    public void testCollectionNestedInOneIndexAndAnObjectInAnotherInsideTheCollection() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("p", "nested"), field("p.q", "nested"), field("p.q.v", "keyword")),
            index("b", field("p", "nested"), field("p.q", "object"), field("p.q.v", "long"))
        );
        NestedEsField q = (NestedEsField) nestedLeaf(mapping, "p", "q");
        assertThat(q.children().get("v"), instanceOf(InvalidMappedRoleField.class));
        assertThat(q.getProperties().get("v").getDataType(), equalTo(DataType.LONG));
    }

    /** As at the top, an object is no type: a name that is nested in one index, flattened in another and an object in a third. */
    public void testAnObjectDoesNotTakePartInTheConflictOfANestedName() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("c", field("items", "object"), field("items.sku", "keyword")),
            index("b", field("items", "flattened")),
            index("a", field("items", "nested"), field("items.sku", "keyword"))
        );
        assertThat(
            ((TypeConflictedField) mapping.get("items")).getTypesToIndices(),
            equalTo(Map.of("flattened", Set.of("b"), "nested", Set.of("a")))
        );
    }

    public void testAKeyOfAFlattenedChildIsAChildOfItsCollection() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            new IndexResolver.NamedFields(Set.of("items.attrs.color"), Set.of("items", "items.attrs")),
            true,
            index("a", field("items", "nested"), field("items.attrs", "flattened"), field("other", "nested"))
        );
        EsField attrs = nestedLeaf(mapping, "items", "attrs");
        assertThat(attrs.getDataType(), equalTo(DataType.FLATTENED));
        assertThat(attrs.getProperties().get("color").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(((NestedEsField) mapping.get("other")).children(), anEmptyMap());
    }

    public void testAKeyIsNoChildWhereAnotherIndexMapsTheNameAsAField() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            new IndexResolver.NamedFields(Set.of("items.attrs.score"), Set.of("items", "items.attrs")),
            true,
            index("a", field("items", "nested"), field("items.attrs", "object"), field("items.attrs.score", "long")),
            index("b", field("items", "nested"), field("items.attrs", "flattened"))
        );
        assertThat(nestedLeaf(mapping, "items", "attrs").getProperties().get("score").getDataType(), equalTo(DataType.LONG));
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
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, runtimeIndex("rt"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(mapping.get("items").getProperties(), aMapWithSize(1));
        assertThat(nestedLeaf(mapping, "items", "sku").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(((NestedEsField) mapping.get("items")).children(), not(hasKey("calc")));
    }

    /** The collection says which of its names some index defines as runtime fields, which the nested objects cannot read. */
    public void testNestedChildNamedLikeARuntimeFieldOfAnotherIndexIsAChildAndTheRuntimeFieldTheOrdinaryColumn() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, runtimeIndex("rt"), childIndex("mp"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(ordinary(mapping, "items", "calc"), not(instanceOf(TypeConflictedField.class)));
        assertThat(nestedLeaf(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(((NestedEsField) mapping.get("items")).parentRuntimeFields(), equalTo(Set.of("items.calc")));
    }

    public void testTheOrdinaryColumnTakesItsTypeFromTheRuntimeIndicesOnly() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("rt", field("items", "nested"), field("items.sku", "keyword"), runtimeField("items.calc", "long")),
            index("mp", field("items", "nested"), field("items.sku", "keyword"), field("items.calc", "keyword"))
        );
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(nestedLeaf(mapping, "items", "calc").getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testTheOwnerOfANameCanDifferInEveryIndex() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, runtimeIndex("a"), childIndex("b"), runtimeIndex("c"));
        assertThat(ordinary(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(nestedLeaf(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
        assertThat(((NestedEsField) mapping.get("items")).parentRuntimeFields(), equalTo(Set.of("items.calc")));
    }

    public void testEveryIndexOfEachOwnerIsNamed() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, innerOwner("a"), outerOwner("b"), innerOwner("c"));
        assertThat(
            ((InvalidMappedRoleField) ((NestedEsField) nestedLeaf(mapping, "p", "q")).children().get("v")).errorMessage(),
            equalTo("Cannot use field [p.q.v]: it is a field of nested [p.q] in [a, c] and of nested [p] in [b]")
        );
    }

    public void testFieldFromANodeThatDoesNotReportRuntimeFieldsStaysAChild() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(true, childIndex("old"));
        assertThat(mapping.get("items").getProperties(), anEmptyMap());
        assertThat(nestedLeaf(mapping, "items", "calc").getDataType(), equalTo(DataType.LONG));
    }

    /** What an index maps {@code items.v} as. */
    private enum Owner {
        CHILD,
        RUNTIME,
        OBJECT,
        ABSENT
    }

    private static FieldCapabilitiesIndexResponse owning(String index, Owner owner) {
        return switch (owner) {
            case CHILD -> index(index, field("items", "nested"), field("items.v", "keyword"));
            case RUNTIME -> index(index, field("items", "nested"), runtimeField("items.v", "keyword"));
            case OBJECT -> index(index, field("items", "object"), field("items.v", "keyword"));
            case ABSENT -> index(index, field("items", "nested"));
        };
    }

    /**
     * Where one index maps a name as a field of a collection's nested objects and another as a field of the parent documents, as a
     * runtime field or under an object, each is a field of its own: the child and an ordinary column, whichever index comes first.
     * The collection says which names some index defines as runtime fields.
     */
    public void testEveryCombinationOfTheOwnersOfAChild() {
        assumeNestedType();
        for (Owner a : Owner.values()) {
            for (Owner b : Owner.values()) {
                String combination = a + " in a, " + b + " in b";
                Map<String, EsField> mapping = resolve(true, owning("a", a), owning("b", b));
                assertThat(combination, resolve(true, owning("b", b), owning("a", a)), equalTo(mapping));
                if (a == Owner.OBJECT && b == Owner.OBJECT) {
                    assertThat(combination, mapping.get("items"), not(instanceOf(NestedEsField.class)));
                    continue;
                }
                EsField child = nestedLeaf(mapping, "items", "v");
                EsField ordinary = ordinary(mapping, "items", "v");
                boolean childSomewhere = a == Owner.CHILD || b == Owner.CHILD;
                boolean parentSomewhere = a == Owner.RUNTIME || a == Owner.OBJECT || b == Owner.RUNTIME || b == Owner.OBJECT;
                if (childSomewhere == false) {
                    assertThat(combination, child, equalTo(null));
                } else {
                    assertThat(combination, child.getDataType(), equalTo(DataType.KEYWORD));
                }
                boolean runtimeSomewhere = a == Owner.RUNTIME || b == Owner.RUNTIME;
                assertThat(
                    combination,
                    ((NestedEsField) mapping.get("items")).parentRuntimeFields(),
                    equalTo(runtimeSomewhere ? Set.of("items.v") : Set.of())
                );
                if (parentSomewhere) {
                    assertThat(combination, ordinary.getDataType(), equalTo(DataType.KEYWORD));
                } else {
                    assertThat(combination, ordinary, equalTo(null));
                }
            }
        }
    }

    /**
     * Inside a collection, a field nested under a collection in one index and under an object in another is owned by the inner
     * collection's objects in one and the outer's in the other. The collection and its agreeing children keep their shape.
     */
    public void testAChildOfAnInnerCollectionThatAnotherIndexMapsUnderAnObjectIsARoleConflict() {
        assumeNestedType();
        Map<String, EsField> mapping = resolve(
            true,
            index("a", field("p", "nested"), field("p.q", "nested"), field("p.q.v", "keyword"), field("p.q.w", "keyword")),
            index("b", field("p", "nested"), field("p.q", "object"), field("p.q.v", "keyword"))
        );
        NestedEsField q = (NestedEsField) nestedLeaf(mapping, "p", "q");
        assertThat(
            ((InvalidMappedRoleField) q.children().get("v")).errorMessage(),
            equalTo("Cannot use field [p.q.v]: it is a field of nested [p.q] in [a] and of nested [p] in [b]")
        );
        assertThat(q.children().get("w").getDataType(), equalTo(DataType.KEYWORD));
        assertThat(q.getProperties().get("v").getDataType(), equalTo(DataType.KEYWORD));
    }

    /** The message names a few indices of each owner and counts the others, as a type conflict does. */
    public void testARoleConflictNamesAFewIndicesOfEachOwner() {
        assumeNestedType();
        List<FieldCapabilitiesIndexResponse> indices = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            indices.add(innerOwner("c" + i));
        }
        indices.add(outerOwner("o"));
        Map<String, EsField> mapping = resolve(true, indices.toArray(FieldCapabilitiesIndexResponse[]::new));
        assertThat(
            ((InvalidMappedRoleField) ((NestedEsField) nestedLeaf(mapping, "p", "q")).children().get("v")).errorMessage(),
            equalTo(
                "Cannot use field [p.q.v]: it is a field of nested [p.q] in [c0, c1, c2] and [2] other indices "
                    + "and of nested [p] in [o]"
            )
        );
    }

    /** An index whose {@code p.q.v} is a field of the nested objects of {@code p.q}. */
    private static FieldCapabilitiesIndexResponse innerOwner(String name) {
        return index(name, field("p", "nested"), field("p.q", "nested"), field("p.q.v", "keyword"));
    }

    /** An index whose {@code p.q.v} is a field of the nested objects of {@code p}, under the object {@code p.q}. */
    private static FieldCapabilitiesIndexResponse outerOwner(String name) {
        return index(name, field("p", "nested"), field("p.q", "object"), field("p.q.v", "keyword"));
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

    private static EsField ordinary(Map<String, EsField> mapping, String object, String name) {
        return mapping.get(object).getProperties().get(name);
    }

    /** The parent of a nested object is a column only in a build that knows the nested type. */
    private static void assumeNestedType() {
        assumeTrue("the nested type needs the nested feature flag", DataType.NESTED.supportedVersion().supportedLocally());
    }

    private static EsField nestedLeaf(Map<String, EsField> mapping, String collection, String name) {
        return ((NestedEsField) mapping.get(collection)).children().get(name);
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
