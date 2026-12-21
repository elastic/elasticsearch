/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Strings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ExpansionPlan.Resolved;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

public class ExpansionPlanTests extends ESTestCase {

    private static final String FILE = "memory://elements.parquet";
    private static final AtomicInteger VERSIONS = new AtomicInteger();

    private static final String[] PRIMITIVES = {
        "int32 %s",
        "int32 %s (UINT_32)",
        "int32 %s (DATE)",
        "int64 %s",
        "int64 %s (TIMESTAMP(MICROS,true))",
        "double %s",
        "float %s",
        "boolean %s",
        "binary %s (STRING)",
        "binary %s (BSON)",
        "fixed_len_byte_array(16) %s (UUID)",
        "int96 %s" };

    private static final String TAGS = "optional group %s (LIST) { repeated group list { optional binary element (STRING); } }";
    private static final String VARIANT = "optional group %s (VARIANT(1)) { required binary metadata; required binary value; }";
    private static final String MAP = """
        optional group %s (MAP) { repeated group key_value { required binary key (STRING); optional int32 value; } }""";

    /**
     * What inference describes in an element is what a request finds there, by the same names and at the same types. The
     * schemas cover every list encoding {@link #collection} writes, optional and required elements and struct ancestors,
     * and children drawn from {@link #randomElementFields}. Generated names never flatten to one another; that case
     * is pinned separately.
     */
    public void testFindsWhatInferenceDescribes() throws IOException {
        List<String> schemas = new ArrayList<>();
        // Every field kind randomElementFields draws and every list encoding at least once, then random mixes.
        String everyKind = "optional int32 a; required group b { optional int64 c0; } "
            + TAGS.replace("%s", "t")
            + " "
            + MAP.replace("%s", "m")
            + " repeated int32 r; repeated group g { optional int32 c0; } "
            + list("optional", "l", "standard", "optional int32 c0;")
            + " "
            + VARIANT.replace("%s", "v");
        for (String encoding : ENCODINGS) {
            schemas.add(collection(encoding, everyKind, false));
        }
        for (int i = 0; i < 24; i++) {
            String encoding = randomFrom(ENCODINGS);
            // A two-level group with one field is not an element: the reader takes that field as the element instead.
            String fields = encoding.equals("two-level") ? "optional int32 extra; " + randomElementFields() : randomElementFields();
            schemas.add(collection(encoding, fields, randomFrom(Ancestor.values())));
        }
        for (String text : schemas) {
            MessageType schema = MessageTypeParser.parseMessageType(text);
            String column = schema.containsField("s") ? "s.items" : "items";
            assertFindsDescribedChildren(schema, column);
        }
    }

    /**
     * Element fields at and past {@link DatasetField#MAX_DEPTH}: a chain of structs under the element of a top-level
     * list, whose leaf is typed at the limit, untyped one level past it, and whose deepest struct is itself the untyped
     * field one level further.
     */
    public void testDepthCapMatchesInference() throws IOException {
        int cap = DatasetField.MAX_DEPTH;
        // The list is at depth 1, its element at 2 and the element's own fields at 3, so n structs put the leaf at n + 3.
        for (int structs = cap - 3; structs < cap; structs++) {
            Type chain = Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("x");
            for (int i = structs - 1; i >= 0; i--) {
                chain = Types.optionalGroup().addField(chain).named("g" + i);
            }
            MessageType schema = new MessageType("m", Types.optionalList().optionalGroupElement().addField(chain).named("items"));
            Map<String, DatasetField> described = describedChildren(schema, "items");
            assertEquals(1, described.size());
            DatasetField only = described.values().iterator().next();
            String chainName = String.join(".", IntStream.range(0, structs).mapToObj(i -> "g" + i).toList());
            if (structs == cap - 3) {
                assertEquals(DatasetField.value(chainName + ".x", DataType.LONG, true), only);
            } else if (structs == cap - 2) {
                assertEquals(DatasetField.value(chainName + ".x", DataType.UNSUPPORTED, true), only);
            } else {
                assertEquals(DatasetField.value(chainName, DataType.UNSUPPORTED, true), only);
            }
            assertFindsDescribedChildren(schema, "items");
            if (structs > cap - 3) {
                assertUnsupported(schema, chainName + ".x");
            }
        }
    }

    /** A list whose element is at the limit has fields, all untyped; one level further its element is not described. */
    public void testListDepthCapMatchesInference() throws IOException {
        int cap = DatasetField.MAX_DEPTH;
        for (int listDepth = cap - 1; listDepth <= cap; listDepth++) {
            Type field = Types.optionalList()
                .optionalGroupElement()
                .optional(PrimitiveType.PrimitiveTypeName.INT64)
                .named("x")
                .named("items");
            for (int i = listDepth - 2; i >= 0; i--) {
                field = Types.optionalGroup().addField(field).named("s" + i);
            }
            MessageType schema = new MessageType("m", field);
            String column = IntStream.range(0, listDepth - 1).mapToObj(i -> "s" + i + ".").collect(Collectors.joining()) + "items";
            assertEquals(listDepth, ExpansionPlan.find(schema, column, ExpansionPlan::isListOfStructs).length);
            if (listDepth == cap) {
                assertEquals(DataType.UNSUPPORTED, inferred(schema, column).element().dataType());
                assertNull(ExpansionPlan.resolve(schema, request(column, value("x", DataType.LONG)), FILE).plan());
            } else {
                assertEquals(Map.of("x", value("x", DataType.UNSUPPORTED)), describedChildren(schema, column));
                assertFindsDescribedChildren(schema, column);
            }
        }
    }

    /** Asks for each child that inference describes in {@code column}'s element, at its type, or as a long where it has none. */
    private static void assertFindsDescribedChildren(MessageType schema, String column) throws IOException {
        for (DatasetField described : describedChildren(schema, column).values()) {
            boolean supported = described.dataType() != DataType.UNSUPPORTED;
            DatasetField wanted = value(described.name(), supported ? described.dataType() : DataType.LONG);
            Resolved resolved = ExpansionPlan.resolve(schema, request(column, wanted), FILE);
            String name = column + "." + described.name();
            assertEquals(schema.toString(), Set.of(name), resolved.childrenInFile());
            ColumnInfo info = resolved.plan().fields().get(0).info();
            if (supported) {
                assertEquals(schema + " " + name, described.dataType(), info.fileEsqlType());
                assertNullReasons(resolved);
            } else {
                assertNull(schema + " " + name, info);
                assertNullReasons(resolved, "column [" + name + "]: [unsupported] in the file, [long] in the query");
            }
        }
    }

    /** Another file can have a value where this one has something that inference does not describe as a value. */
    public void testChildThatInferenceDoesNotDescribe() {
        String repeated = collection("standard", "repeated group g { optional int32 c0; } optional int64 z;", false);
        assertUnsupported(MessageTypeParser.parseMessageType(repeated), "g.c0");
        // Two fields of the struct have one name, but this is another one.
        String twice = "optional group twice { optional int64 x; optional int64 x; optional int64 y; }";
        Resolved resolved = resolveItems(collection("standard", twice, false), value("twice.y", DataType.LONG));
        assertEquals(List.of("twice.y"), readChildren(resolved.plan()));
        assertNullReasons(resolved);
    }

    private static void assertUnsupported(MessageType schema, String child) {
        Resolved resolved = ExpansionPlan.resolve(schema, request("items", value(child, DataType.LONG)), FILE);
        assertEquals(List.of(), readChildren(resolved.plan()));
        assertEquals(Set.of("items." + child), resolved.childrenInFile());
        assertNullReasons(resolved, "column [items." + child + "]: [unsupported] in the file, [long] in the query");
    }

    /** Another file may have structs of the names that a list or a map uses inside. */
    public void testFieldsThatEncodeAListOrAMapAreNotFound() {
        String items = "optional group items (LIST) { repeated group list { optional group element { optional int64 x; } } }";
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { optional group tags (MAP) { repeated group key_value { required binary key (STRING); "
                + items
                + " } } optional group outer (LIST) { repeated group list { optional group element { "
                + items
                + " } } } optional group plain { optional group key_value { "
                + items
                + " } } }"
        );
        assertNull(ExpansionPlan.find(schema, "tags.key_value.items", ExpansionPlan::isListOfStructs));
        assertNull(ExpansionPlan.find(schema, "outer.list.element.items", ExpansionPlan::isListOfStructs));
        assertArrayEquals(
            new String[] { "plain", "key_value", "items" },
            ExpansionPlan.find(schema, "plain.key_value.items", ExpansionPlan::isListOfStructs)
        );
    }

    public void testLevelsForEachEncoding() {
        assertLevels(collection("standard", "optional int64 x;", false), "items", 3, 4, "items.list.element.x");
        assertLevels(
            "message m { optional group items (LIST) { repeated group list { required group element { optional int64 x; } } } }",
            "items",
            2,
            3,
            "items.list.element.x"
        );
        assertLevels(collection("wrapper", "optional int64 x;", false), "items", 3, 4, "items.bag.array_element.x");
        assertLevels(collection("array", "optional int64 x;", false), "items", 2, 3, "items.array.x");
        assertLevels(collection("tuple", "optional int64 x;", false), "items", 2, 3, "items.items_tuple.x");
        assertLevels(
            "message m { required group items (LIST) { repeated group list { optional group element { optional int64 x; } } } }",
            "items",
            2,
            3,
            "items.list.element.x"
        );
        assertLevels(collection("standard", "optional int64 x;", true), "s.items", 4, 5, "s.items.list.element.x");
        assertLevels(collection("standard", "optional group a { optional int64 x; }", false), "items", 3, 5, "items.list.element.a.x");
    }

    private static void assertLevels(String text, String column, int elementDef, int leafDef, String leafPath) {
        String field = leafPath.endsWith(".a.x") ? "a.x" : "x";
        ExpansionPlan plan = resolve(text, column, value(field, DataType.LONG));
        assertEquals(text, elementDef, plan.elementDefLevel());
        assertEquals(text, leafDef, plan.fields().get(0).info().maxDefLevel());
        assertSame(plan.fields().get(0).info(), plan.reference());
        assertEquals(Set.of(leafPath), plan.leafPaths());
    }

    public void testTopLevelNameWithDotsResolvesLiterally() {
        Type items = Types.optionalList().optionalGroupElement().optional(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("a.b");
        Type other = Types.optionalList().optionalGroupElement().optional(PrimitiveType.PrimitiveTypeName.INT64).named("y").named("b");
        Type struct = Types.optionalGroup().addField(other).named("a");
        MessageType schema = new MessageType("m", struct, items);
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request("a.b", value("x", DataType.LONG)), FILE).plan();
        assertEquals(Set.of("a.b.list.element.x"), plan.leafPaths());
        assertArrayEquals(new String[] { "a.b", "list", "element", "x" }, plan.fields().get(0).info().descriptor().getPath());
    }

    public void testMissingColumnResolvesToNull() {
        assertNull(resolve(collection("standard", "optional int64 x;", false), "other", value("x", DataType.LONG)));
        assertNull(resolve(collection("standard", "optional int64 x;", true), "s.other", value("x", DataType.LONG)));
        assertNoPlan(resolveItems("message m { optional int64 id; }", value("x", DataType.LONG)));
    }

    public void testListOfScalarsHasNoElements() {
        assertNoElements("message m { optional group items (LIST) { repeated group list { optional int32 element; } } }", "[integer]");
    }

    public void testStructHasNoElements() {
        assertNoElements("message m { optional group items { optional int32 x; } }", "[a struct]");
        assertNoElements("message m { " + MAP.replace("%s", "items") + " }", "[a map]");
    }

    public void testScalarHasNoElements() {
        assertNoElements("message m { optional binary items (STRING); }", "[keyword]");
        assertNoElements("message m { optional binary items (BSON); }", "[an unsupported value]");
    }

    public void testRepeatedStructWithoutAListHasNoElements() {
        assertNoElements("message m { repeated group items { optional int64 x; } }", "[a repeated field]");
    }

    /** A variant stores its value in groups of its own, which are no columns; a list among them is not found either. */
    public void testVariantHasNoElements() {
        Type list = MessageTypeParser.parseMessageType(collection("standard", "optional int64 x;", false)).getType("items");
        Type variant = Types.optionalGroup()
            .as(LogicalTypeAnnotation.variantType((byte) 1))
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("metadata")
            .addField(list)
            .named("v");
        MessageType schema = new MessageType("m", variant);
        Resolved resolved = ExpansionPlan.resolve(schema, request("v", value("x", DataType.LONG)), FILE);
        assertNoPlan(resolved, "column [v]: [a variant] in the file, [a list of structs] in the query");
        assertNull(ExpansionPlan.find(schema, "v.items", ExpansionPlan::isListOfStructs));
    }

    /** A top-level column can have a child's whole path as its name, and the reader finds both by that path. */
    public void testColumnWithTheSamePathIsRefused() {
        String items =
            "optional group items (LIST) { repeated group list { optional group element { optional int64 x; optional int64 y; } } }";
        MessageType schema = MessageTypeParser.parseMessageType("message m { optional int64 items.list.element.x; " + items + " }");
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> ExpansionPlan.resolve(schema, request("items", value("x", DataType.LONG)), FILE)
        );
        String expected = "Cannot expand [items] in [" + FILE + "]: the file has two columns with the path [items.list.element.x]";
        assertEquals(expected, e.getMessage());
        assertEquals(List.of("y"), readChildren(ExpansionPlan.resolve(schema, request("items", value("y", DataType.LONG)), FILE).plan()));

        // Every column of the element has the path of another.
        String fields = "optional boolean a.b; optional group a { optional binary b; }";
        MessageType dotted = MessageTypeParser.parseMessageType(collection("standard", fields, false));
        e = expectThrows(IllegalArgumentException.class, () -> ExpansionPlan.resolve(dotted, request("items"), FILE));
        assertEquals(
            "Cannot expand [items] in [" + FILE + "]: the file has two columns with the path [items.list.element.a.b]",
            e.getMessage()
        );
        // Another column of the element gives the levels.
        MessageType withOther = MessageTypeParser.parseMessageType(collection("standard", "optional int64 z; " + fields, false));
        ExpansionPlan counted = ExpansionPlan.resolve(withOther, request("items"), FILE).plan();
        assertArrayEquals(new String[] { "items", "list", "element", "z" }, counted.reference().descriptor().getPath());

        String twice = collection("standard", "optional group twice { optional int64 x; optional int64 x; }", false);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> ExpansionPlan.resolve(MessageTypeParser.parseMessageType(twice), request("items"), FILE)
        );
        assertThat(e.getMessage(), containsString("two columns with the path [items.list.element.twice.x]"));
        String inElement = collection("standard", "optional int64 x; optional int64 x;", false);
        e = expectThrows(IllegalArgumentException.class, () -> resolveItems(inElement, value("x", DataType.LONG)));
        assertThat(e.getMessage(), containsString("two columns with the path [items.list.element.x]"));

        // The repeated one is no value, so the other is found, and they have one path. Without a child, ok would be read.
        for (String repeated : List.of(
            "repeated int64 a.b; optional group a { optional int64 b; }",
            "optional group a { optional int64 b; } repeated int64 a.b;"
        )) {
            String text = collection("standard", "optional boolean ok; " + repeated, false);
            assertEquals(Set.of("items.list.element.ok"), resolve(text, "items").leafPaths());
            e = expectThrows(IllegalArgumentException.class, () -> resolveItems(text, value("a.b", DataType.LONG)));
            assertThat(e.getMessage(), containsString("two columns with the path [items.list.element.a.b]"));
        }
    }

    public void testElementWithoutFieldsIsRefused() {
        Type element = new GroupType(Type.Repetition.OPTIONAL, "element", List.of());
        Type entry = new GroupType(Type.Repetition.REPEATED, "list", element);
        Type items = Types.optionalGroup().as(LogicalTypeAnnotation.listType()).addField(entry).named("items");
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> ExpansionPlan.resolve(new MessageType("m", items), request("items"), FILE)
        );
        assertEquals("Cannot expand [items] in [" + FILE + "]: its element has no columns", e.getMessage());
    }

    public void testListOfListsHasNoElements() {
        assertNoElements(
            "message m { optional group items (LIST) { repeated group list { " + TAGS.replace("%s", "element") + " } } }",
            "[a list whose elements cannot be read as structs]"
        );
    }

    private static void assertNoElements(String text, String holds) {
        Resolved resolved = resolveItems(text, value("x", DataType.LONG));
        assertNoPlan(resolved, "column [items]: " + holds + " in the file, [a list of structs] in the query");
    }

    public void testListInsideRepeatedGroupHasNoElements() {
        // Inference flattens a repeated struct into the names of its fields and leaves a list below it unsupported.
        String text = """
            message m {
              repeated group outer {
                optional group items (LIST) { repeated group list { optional group element { optional int64 x; } } }
              }
            }""";
        MessageType schema = MessageTypeParser.parseMessageType(text);
        assertNoPlan(
            ExpansionPlan.resolve(schema, request("outer.items", value("x", DataType.LONG)), FILE),
            "column [outer.items]: [a repeated list, or a list inside a repeated field] in the file, [a list of structs] in the query"
        );
    }

    public void testMissingChildIsNull() {
        String text = collection("standard", "optional int64 x; optional int32 addr;", false);
        Resolved resolved = resolveItems(
            text,
            value("x", DataType.LONG),
            value("y", DataType.KEYWORD),
            value("addr.city", DataType.KEYWORD)
        );
        assertEquals(List.of("x"), readChildren(resolved.plan()));
        assertNullReasons(resolved);
        assertEquals(Set.of("items.x"), resolved.childrenInFile());
    }

    /** Something else has the name of the child, or of the list, that is asked for. */
    public void testFindsWhatIsAskedForBesideOthersOfItsName() {
        String value = "optional group a { optional int64 b; }";
        for (String other : List.of(
            "optional group a.b { optional int64 x; }",
            MAP.replace("%s", "a.b"),
            TAGS.replace("%s", "a.b"),
            VARIANT.replace("%s", "a.b")
        )) {
            assertFindsChild("a.b", List.of("a", "b"), value, other);
        }
        // Further down, in another field that the name starts with.
        String deeper = "optional group a.b { optional int64 c; }";
        assertFindsChild("a.b.c", List.of("a.b", "c"), deeper, "optional group a { optional group b.c { optional int64 z; } }");
        assertFindsChild("a.b.c", List.of("a.b", "c"), deeper, "optional group a { " + MAP.replace("%s", "b.c") + " }");
        assertFindsChild(
            "a.b.c",
            List.of("a.b", "c"),
            deeper,
            "optional group a { optional group b { optional group c { " + "optional int64 z; } } }"
        );

        String list = "optional group s { optional group items (LIST) { repeated group list { optional group element { "
            + "optional int64 x; } } } }";
        for (String other : List.of(
            "optional group s.items { optional int64 y; }",
            "optional int64 s.items;",
            TAGS.replace("%s", "s.items")
        )) {
            for (String fields : List.of(list + other, other + list)) {
                ExpansionPlan plan = resolve("message m { " + fields + " }", "s.items", value("x", DataType.LONG));
                assertEquals(fields, Set.of("s.items.list.element.x"), plan.leafPaths());
            }
        }

        // A list in a repeated field cannot be read, whatever it holds.
        String inRepeated = "repeated group r { optional group x.items (LIST) { repeated group list { optional group element { "
            + "optional int64 y; } } } } ";
        String readable = "optional group r.x { optional group items (LIST) { repeated group list { optional group element { "
            + "optional int64 x; } } } } ";
        for (String fields : List.of(inRepeated + readable, readable + inRepeated)) {
            ExpansionPlan plan = resolve("message m { " + fields + "}", "r.x.items", value("x", DataType.LONG));
            assertEquals(fields, Set.of("r.x.items.list.element.x"), plan.leafPaths());
        }
    }

    private static void assertFindsChild(String name, List<String> path, String field, String other) {
        for (String fields : List.of(field + " " + other, other + " " + field)) {
            Resolved resolved = resolveItems(collection("standard", fields, false), value(name, DataType.LONG));
            assertEquals(fields, List.of(name), readChildren(resolved.plan()));
            List<String> found = List.of(child(resolved.plan(), name).descriptor().getPath());
            assertEquals(fields, path, found.subList(3, found.size()));
            assertNullReasons(resolved);
        }
    }

    /** A field with a dot in its name is no struct, so there is nothing to say about a request for the part before the dot. */
    public void testDottedFieldIsNoStruct() {
        String text = collection("standard", "optional int64 x; optional int32 addr.city;", false);
        Resolved resolved = resolveItems(text, value("addr", DataType.LONG), value("addr.city", DataType.INTEGER));
        assertEquals(List.of("addr.city"), readChildren(resolved.plan()));
        assertNullReasons(resolved);
        assertEquals(Set.of("items.addr.city"), resolved.childrenInFile());
    }

    public void testUnsupportedRequestIsNull() {
        String text = collection("standard", "optional binary sku (STRING); optional binary payload (BSON); optional int32 qty;", false);
        Resolved resolved = resolveItems(text, value("payload", DataType.UNSUPPORTED), value("sku", DataType.NULL));
        assertEquals(List.of(), readChildren(resolved.plan()));
        assertEquals(Set.of("items.list.element.qty"), resolved.plan().leafPaths());
        assertNullReasons(resolved);
    }

    /** A child widens to the requested type, or is null with a reason, as a top-level column is. */
    public void testTypeMismatchFollowsTheTopLevelRule() {
        String text = collection("standard", "optional int64 qty; optional int32 n; optional int32 d (DATE); optional int32 w;", false);
        Resolved resolved = resolveItems(
            text,
            value("qty", DataType.INTEGER),
            value("n", DataType.DOUBLE),
            value("d", DataType.LONG),
            value("w", DataType.LONG)
        );
        assertEquals(List.of("n", "w"), readChildren(resolved.plan()));
        assertEquals(DataType.DOUBLE, child(resolved.plan(), "n").esqlType());
        assertEquals(DataType.INTEGER, child(resolved.plan(), "n").fileEsqlType());
        assertNullReasons(
            resolved,
            "column [items.d]: [datetime] in the file, [long] in the query",
            "column [items.qty]: [long] in the file, [integer] in the query"
        );
    }

    public void testStructAtARequestedNameIsUnread() {
        String text = collection("standard", "optional group addr { optional int64 zip; } optional int64 address;", false);
        Resolved resolved = resolveItems(text, value("addr", DataType.LONG), value("address", DataType.LONG));
        assertEquals(List.of("address"), readChildren(resolved.plan()));
        assertNullReasons(resolved, "column [items.addr]: [unsupported] in the file, [long] in the query");
        assertEquals("the file has both", Set.of("items.addr", "items.address"), resolved.childrenInFile());
    }

    public void testListAtARequestedNameIsUnread() {
        String text = collection("standard", TAGS.replace("%s", "tags") + " repeated int32 r; optional int64 x;", false);
        Resolved resolved = resolveItems(text, value("tags", DataType.KEYWORD), value("r", DataType.INTEGER), value("x", DataType.LONG));
        assertEquals(List.of("x"), readChildren(resolved.plan()));
        assertNullReasons(
            resolved,
            "column [items.r]: [unsupported] in the file, [integer] in the query",
            "column [items.tags]: [unsupported] in the file, [keyword] in the query"
        );
    }

    /**
     * The level from which the list inside the element has an entry, for the leaf that is read when no child is: the first
     * repeated node below the element, which can be the leaf itself, and none for a leaf that is in no list.
     */
    public void testLevelOfTheListInsideTheElement() {
        String list = "optional group tags (LIST) { repeated group list { optional binary element (STRING); } }";
        assertEquals(5, resolve(ListReadTestCase.items(list), "items").innerListDefLevel());
        assertEquals(4, resolve(ListReadTestCase.items("repeated binary tags (STRING);"), "items").innerListDefLevel());
        String lists = "required group tags (LIST) { repeated group list { required group element (LIST) { "
            + "repeated group list { optional int64 element; } } } }";
        assertEquals(4, resolve(ListReadTestCase.items(lists), "items").innerListDefLevel());
        assertEquals(0, resolve(ListReadTestCase.items("optional int64 x;"), "items").innerListDefLevel());
    }

    private static void assertNullReasons(Resolved resolved, String... expected) {
        assertEquals(List.of(expected), resolved.nullReasons());
        resolved.nullReasons().forEach(ExpansionPlanTests::assertNoInternalNames);
    }

    /** A child is in a file without a plan when the list has another shape, which is when there is a reason. */
    private static void assertNoPlan(Resolved resolved, String... expected) {
        assertNull(resolved.plan());
        assertNullReasons(resolved, expected);
        assertEquals(expected.length > 0, resolved.childrenInFile().isEmpty() == false);
    }

    public void testDecimalAndFloat16FieldsAreRead() {
        String text = collection(
            "standard",
            "optional int32 d32 (DECIMAL(9,2)); optional int64 d64 (DECIMAL(18,2)); optional binary db (DECIMAL(20,2)); "
                + "optional fixed_len_byte_array(16) df (DECIMAL(30,2)); optional fixed_len_byte_array(2) h (FLOAT16);",
            false
        );
        for (String name : List.of("d32", "d64", "db", "df", "h")) {
            ColumnInfo info = child(resolve(text, "items", value(name, DataType.DOUBLE)), name);
            assertEquals(DataType.DOUBLE, info.esqlType());
            assertNotNull(info.logicalType());
        }
    }

    private static List<String> readChildren(ExpansionPlan plan) {
        return plan.fields()
            .stream()
            .filter(field -> field.info() != null)
            .map(field -> field.name().substring(plan.column().length() + 1))
            .toList();
    }

    private static ColumnInfo child(ExpansionPlan plan, String name) {
        return plan.fields().stream().filter(field -> field.name().equals(plan.column() + "." + name)).findFirst().orElseThrow().info();
    }

    /**
     * Another file holding the field as int64 types the request LONG; an int32 leaf is read as long rather than refused.
     * Its own type stays the file's, as the top-level read records it. A {@code UINT_32} leaf is already LONG in the file.
     */
    public void testInt32IsReadAsLongWhenRequestedAsLong() {
        ExpansionPlan plan = resolve(
            collection("standard", "optional int32 n; optional int32 u (UINT_32);", false),
            "items",
            value("n", DataType.LONG),
            value("u", DataType.LONG)
        );
        for (ExpansionPlan.Field field : plan.fields()) {
            assertEquals(PrimitiveType.PrimitiveTypeName.INT32, field.info().parquetType());
            assertEquals(DataType.LONG, field.info().esqlType());
        }
        assertEquals(DataType.INTEGER, plan.fields().get(0).info().fileEsqlType());
        assertEquals(DataType.LONG, plan.fields().get(1).info().fileEsqlType());
    }

    public void testCountLeafChosenWhenNoFieldIsRead() {
        String text = collection("standard", "optional binary sku (STRING); optional binary payload (BSON); optional int64 qty;", false);
        assertCountLeaf(text, "items.list.element.qty", 1, value("payload", DataType.UNSUPPORTED));
        assertCountLeaf(text, "items.list.element.qty", 1);
        // An element of lists only: a leaf under the inner list still carries one entry per element.
        assertCountLeaf(collection("standard", TAGS.replace("%s", "tags"), false), "items.list.element.tags.list.element", 2);
        // Fewer entries per element beats a narrower value.
        String mixed = collection(
            "standard",
            "optional group nums (LIST) { repeated group list { optional boolean element; } } " + "optional binary name (STRING);",
            false
        );
        assertCountLeaf(mixed, "items.list.element.name", 1);
    }

    public void testReferenceIsTheNarrowestChildThatIsRead() {
        String text = collection("standard", "optional binary name (STRING); optional int64 qty; optional boolean ok;", false);
        ExpansionPlan plan = resolve(text, "items", value("name", DataType.KEYWORD), value("qty", DataType.LONG));
        assertSame(child(plan, "qty"), plan.reference());
        // ok holds booleans, not longs, so it is not read; and where nothing is, it still serves for the levels.
        plan = resolveItems(text, value("name", DataType.KEYWORD), value("ok", DataType.LONG)).plan();
        assertSame(child(plan, "name"), plan.reference());
        plan = resolveItems(text, value("ok", DataType.LONG), value("missing", DataType.LONG)).plan();
        assertEquals("items.list.element.ok", String.join(".", plan.reference().descriptor().getPath()));
        assertEquals(Set.of("items.list.element.ok"), plan.leafPaths());
    }

    /** Only the three-level encodings with an optional element can hold a null element. */
    public void testElementOptionalForEachEncoding() {
        for (String encoding : ENCODINGS) {
            for (Ancestor ancestor : Ancestor.values()) {
                String text = collection(encoding, "optional int64 x; optional int64 y;", ancestor);
                ExpansionPlan plan = resolve(text, ancestor == Ancestor.NONE ? "items" : "s.items", value("x", DataType.LONG));
                assertEquals(text, encoding.equals("standard") || encoding.equals("wrapper"), plan.steps().getLast().elementOptional());
            }
        }
    }

    /**
     * A top-level name may contain dots, so a sibling column's dotted path can begin with the element's dotted path. The
     * count leaf is matched component by component and stays under the element.
     */
    public void testCountLeafComparesPathComponents() {
        Type items = Types.optionalList()
            .optionalGroupElement()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("sku")
            .named("items");
        Type sibling = Types.optional(PrimitiveType.PrimitiveTypeName.BOOLEAN).named("items.list.element.flag");
        ExpansionPlan plan = ExpansionPlan.resolve(new MessageType("m", sibling, items), request("items"), FILE).plan();
        assertArrayEquals(new String[] { "items", "list", "element", "sku" }, plan.reference().descriptor().getPath());
    }

    private static void assertCountLeaf(String text, String leafPath, int maxRep, DatasetField... fields) {
        ExpansionPlan plan = resolve(text, "items", fields);
        assertEquals(text, leafPath, String.join(".", plan.reference().descriptor().getPath()));
        assertEquals(text, maxRep, plan.reference().maxRepLevel());
        assertEquals(Set.of(leafPath), plan.leafPaths());
    }

    public void testFieldsAreInPathOrder() {
        String text = collection(
            "standard",
            "optional binary sku (STRING); optional int64 qty; optional group addr { optional binary city (STRING); }",
            false
        );
        ExpansionPlan plan = resolve(
            text,
            "items",
            value("sku", DataType.KEYWORD),
            value("qty", DataType.LONG),
            value("missing", DataType.LONG),
            value("addr.city", DataType.KEYWORD)
        );
        assertEquals(
            List.of("items.addr.city", "items.missing", "items.qty", "items.sku"),
            plan.fields().stream().map(ExpansionPlan.Field::name).toList()
        );
        assertEquals("items.list.element.addr.city", String.join(".", plan.fields().get(0).info().descriptor().getPath()));
        assertEquals(
            List.of("items.list.element.addr.city", "items.list.element.qty", "items.list.element.sku"),
            List.copyOf(plan.leafPaths())
        );
    }

    public void testCollisionMattersOnlyWhenRequested() throws IOException {
        Type items = Types.optionalList()
            .optionalGroupElement()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("a.b")
            .optionalGroup()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("b")
            .named("a")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("c")
            .named("items");
        MessageType schema = new MessageType("m", items);
        assertEquals(Set.of("a.b", "c"), describedChildren(schema, "items").keySet());
        assertEquals(List.of("c"), readChildren(ExpansionPlan.resolve(schema, request("items", value("c", DataType.LONG)), FILE).plan()));
        String message = expectThrows(
            IllegalArgumentException.class,
            () -> ExpansionPlan.resolve(schema, request("items", value("a.b", DataType.LONG)), FILE)
        ).getMessage();
        assertEquals("Cannot expand [items] in [" + FILE + "]: the file has two columns with the path [items.list.element.a.b]", message);
    }

    /** {@code a} is a prefix of the name too, but the list is in {@code a.b}. */
    public void testListNamedWithDotsBelowAStructIsFound() {
        Type list = Types.optionalList().optionalGroupElement().optional(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("c.items");
        Type decoy = Types.optionalGroup().optional(PrimitiveType.PrimitiveTypeName.INT64).named("b").named("a");
        MessageType schema = new MessageType("m", decoy, Types.optionalGroup().addField(list).named("a.b"));
        ExpansionPlan plan = ExpansionPlan.resolve(schema, request("a.b.c.items", value("x", DataType.LONG)), FILE).plan();
        assertArrayEquals(new String[] { "a.b", "c.items", "list", "element", "x" }, plan.reference().descriptor().getPath());
        assertNull(ExpansionPlan.resolve(schema, request("a.b.items", value("x", DataType.LONG)), FILE).plan());
    }

    /** Two lists fit the name. The one below the shorter name of a struct is taken, as for a value. */
    public void testListBelowTheShorterStructNameIsTaken() {
        String list = "optional group items (LIST) { repeated group list { optional group element { optional int64 %s; } } }";
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { optional group a.b { "
                + Strings.format(list, "y")
                + " } optional group a { optional group b { "
                + Strings.format(list, "x")
                + " } } }"
        );
        ExpansionRequest both = request("a.b.items", value("x", DataType.LONG), value("y", DataType.LONG));
        assertEquals(List.of("x"), readChildren(ExpansionPlan.resolve(schema, both, FILE).plan()));
    }

    /**
     * At the top of a file a repeated group without the annotation is a struct, and no list: a column that has the whole
     * name that way does not hide the list below the shorter name of a struct.
     */
    public void testRepeatedGroupAtTheTopDoesNotHideAListBelowAStruct() {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { repeated group a.b { optional int64 x; } optional group a { optional group b (LIST) { "
                + "repeated group list { optional group element { optional int64 x; } } } } }"
        );
        Resolved resolved = ExpansionPlan.resolve(schema, request("a.b", value("x", DataType.LONG)), FILE);
        assertEquals(List.of("x"), readChildren(resolved.plan()));
        assertEquals(List.of(), resolved.nullReasons());
    }

    /** {@code items}, whose element has {@code x} and the list {@code parts} of {@code partFields}. */
    private static String listInList(String partFields) {
        return collection(
            "standard",
            "optional int64 x; optional group parts (LIST) { repeated group list { optional group element { " + partFields + " } } }",
            false
        );
    }

    private static DatasetField parts(DatasetField... children) {
        return structs("parts", children);
    }

    /** A list of structs with the given fields, as a request asks for it. */
    private static DatasetField structs(String name, DatasetField... children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return DatasetField.list(name, true, DatasetField.struct("element", true, byName));
    }

    /** The levels of the list inside the element, for each way to write it; {@code items} adds three of its own. */
    public void testLevelsOfAListInsideTheElementForEachEncoding() {
        for (String outer : ENCODINGS) {
            for (String encoding : ENCODINGS) {
                for (String repetition : List.of("optional", "required")) {
                    String inner = list(repetition, "parts", encoding, "optional int64 n; optional int64 m;");
                    String text = collection(outer, "optional int64 x; " + inner, false);
                    ExpansionPlan plan = resolve(text, "items", value("x", DataType.LONG), parts(value("n", DataType.LONG)));
                    // items and its repeated group, and its element if that is a group of its own and optional.
                    int outerDef = 2 + (outer.equals("standard") || outer.equals("wrapper") ? 1 : 0);
                    assertEquals(text, outerDef, plan.steps().get(0).elementDefLevel());
                    boolean elementOptional = encoding.equals("standard") || encoding.equals("wrapper");
                    // The same for the list inside, which can be required.
                    int elementDef = outerDef + (repetition.equals("optional") ? 1 : 0) + 1 + (elementOptional ? 1 : 0);
                    assertEquals(text, new ExpansionPlan.Step("items.parts", 2, elementDef, elementOptional), plan.steps().get(1));
                    assertEquals(text, 2, plan.reference().descriptor().getMaxRepetitionLevel());
                    assertEquals(text, elementDef + 1, plan.reference().maxDefLevel());
                    assertEquals(text, List.of("x", "parts.n"), readChildren(plan));
                }
            }
        }
    }

    /**
     * A repeated group in the element, without the annotation of a list, is a list of structs: inference describes it as one,
     * and so does the format. Its element is the group itself, which is never null.
     */
    public void testRepeatedGroupInTheElementIsAListOfStructs() throws IOException {
        String text = collection("standard", "optional int64 x; repeated group parts { optional int64 n; }", false);
        DatasetField element = inferred(MessageTypeParser.parseMessageType(text), "items").children().get(DatasetField.ELEMENT_NAME);
        assertTrue(element.children().get("parts").isListOfStructs());
        Resolved resolved = resolveItems(text, value("x", DataType.LONG), parts(value("n", DataType.LONG)));
        ExpansionPlan plan = resolved.plan();
        assertEquals(
            List.of(new ExpansionPlan.Step("items", 1, 3, true), new ExpansionPlan.Step("items.parts", 2, 4, false)),
            plan.steps()
        );
        assertEquals(List.of("x", "parts.n"), readChildren(plan));
        assertEquals("items.list.element.parts.n", String.join(".", plan.reference().descriptor().getPath()));
        assertNullReasons(resolved);
        // At the top of the file such a group is a struct whose columns are multivalued, and no list to expand.
        Resolved top = ExpansionPlan.resolve(
            MessageTypeParser.parseMessageType("message m { repeated group items { optional int64 x; } }"),
            request("items", value("x", DataType.LONG)),
            FILE
        );
        assertNull(top.plan());
    }

    /** Beside a value whose name has the same dots, the repeated group is the list: the value is no list to expand. */
    public void testRepeatedGroupIsTakenOverAValueOfTheSameName() {
        String fields = "optional int64 x; optional int64 a.parts; optional group a { repeated group parts { optional int64 n; } }";
        DatasetField a = DatasetField.struct("a", true, Map.of("parts", parts(value("n", DataType.LONG))));
        Resolved resolved = resolveItems(collection("standard", fields, false), value("x", DataType.LONG), a);
        ExpansionPlan plan = resolved.plan();
        assertEquals(List.of("items", "items.a.parts"), plan.steps().stream().map(ExpansionPlan.Step::column).toList());
        assertEquals(List.of("x", "a.parts.n"), readChildren(plan));
        assertNullReasons(resolved);
    }

    public void testListInsideARepeatedFieldOfTheElementEndsTheChain() {
        String inner = "repeated group r { " + list("optional", "parts", "standard", "optional int64 n;") + " }";
        DatasetField r = DatasetField.struct("r", true, Map.of("parts", parts(value("n", DataType.LONG))));
        Resolved resolved = resolveItems(collection("standard", "optional int64 x; " + inner, false), value("x", DataType.LONG), r);
        assertEquals(1, resolved.plan().steps().size());
        assertNullReasons(
            resolved,
            "column [items.r.parts]: [a repeated list, or a list inside a repeated field] in the file, [a list of structs] in the query"
        );
    }

    /** The children of every list from the missing one on are null, not only its own. */
    public void testChainOfThreeEndsAtTheSecond() {
        DatasetField inner = parts(value("n", DataType.LONG), structs("subs", value("k", DataType.LONG)));
        List<String> names = List.of("items.x", "items.parts.n", "items.parts.subs.k");

        Resolved missing = resolveItems(collection("standard", "optional int64 x;", false), value("x", DataType.LONG), inner);
        assertEquals(names, missing.plan().fields().stream().map(ExpansionPlan.Field::name).toList());
        assertEquals(List.of("x"), readChildren(missing.plan()));
        assertEquals(Set.of("items.x"), missing.childrenInFile());

        String struct = collection("standard", "optional int64 x; optional group parts { optional int64 n; }", false);
        Resolved otherShape = resolveItems(struct, value("x", DataType.LONG), inner);
        assertEquals(names, otherShape.plan().fields().stream().map(ExpansionPlan.Field::name).toList());
        assertEquals(Set.copyOf(names), otherShape.childrenInFile());

        String all = listInList("optional int64 n; " + list("optional", "subs", "standard", "optional int64 k;"));
        ExpansionPlan plan = resolveItems(all, value("x", DataType.LONG), inner).plan();
        assertEquals(List.of(1, 2, 3), plan.steps().stream().map(ExpansionPlan.Step::depth).toList());
        assertEquals(List.of(0, 1, 2), plan.fields().stream().map(ExpansionPlan.Field::step).toList());
        assertEquals(3, plan.reference().descriptor().getMaxRepetitionLevel());
    }

    /**
     * The depth inference describes to counts on through the outer element: the list inside it is found while its element is
     * within the limit, and a child of that element is typed while the child is.
     */
    public void testDepthCapCountsThroughTheOuterElement() {
        int cap = DatasetField.MAX_DEPTH;
        // The outer element is at depth 2, so n structs put the inner list at n + 3, its element at n + 4 and a child at n + 5.
        for (int structs = cap - 5; structs <= cap - 3; structs++) {
            Type chain = Types.optionalList()
                .optionalGroupElement()
                .optional(PrimitiveType.PrimitiveTypeName.INT64)
                .named("n")
                .named("parts");
            DatasetField requested = parts(value("n", DataType.LONG));
            for (int i = structs - 1; i >= 0; i--) {
                chain = Types.optionalGroup().addField(chain).named("g" + i);
                requested = DatasetField.struct("g" + i, true, Map.of(requested.name(), requested));
            }
            MessageType schema = new MessageType("m", Types.optionalList().optionalGroupElement().addField(chain).named("items"));
            Resolved resolved = ExpansionPlan.resolve(schema, request("items", requested), FILE);
            String partsName = "items." + IntStream.range(0, structs).mapToObj(i -> "g" + i + ".").collect(Collectors.joining()) + "parts";
            if (structs == cap - 5) {
                assertEquals(2, resolved.plan().steps().size());
                assertNotNull(resolved.plan().fields().get(0).info());
                assertNullReasons(resolved);
            } else if (structs == cap - 4) {
                assertEquals(2, resolved.plan().steps().size());
                assertNull(resolved.plan().fields().get(0).info());
                assertNullReasons(resolved, "column [" + partsName + ".n]: [unsupported] in the file, [long] in the query");
            } else {
                assertEquals(1, resolved.plan().steps().size());
                assertEquals(1, resolved.nullReasons().size());
                assertThat(resolved.nullReasons().get(0), startsWith("column [" + partsName + "]: "));
            }
        }
    }

    public void testFindsAListInsideTheElement() {
        String text = listInList("optional binary s (STRING); optional int64 n; " + TAGS.replace("%s", "tags"));
        MessageType schema = MessageTypeParser.parseMessageType(text);
        DatasetField inner = parts(value("s", DataType.KEYWORD), value("n", DataType.LONG));
        Resolved resolved = ExpansionPlan.resolve(schema, request("items", value("x", DataType.LONG), inner), FILE);
        ExpansionPlan plan = resolved.plan();
        assertEquals("items", plan.column());
        // items is optional, its repeated group is one level more, and its optional element one more; the same again for parts.
        assertEquals(List.of(new ExpansionPlan.Step("items", 1, 3, true), new ExpansionPlan.Step("items.parts", 2, 6, true)), plan.steps());
        assertEquals(6, plan.elementDefLevel());
        assertEquals(List.of("items.x", "items.parts.n", "items.parts.s"), plan.fields().stream().map(ExpansionPlan.Field::name).toList());
        assertEquals(List.of(0, 1, 1), plan.fields().stream().map(ExpansionPlan.Field::step).toList());
        assertEquals(List.of(1, 2, 2), plan.fields().stream().map(f -> f.info().descriptor().getMaxRepetitionLevel()).toList());
        assertSame("the narrowest child of the innermost list", plan.fields().get(1).info(), plan.reference());
        assertEquals(Set.of("items.x", "items.parts.n", "items.parts.s"), resolved.childrenInFile());
        assertNullReasons(resolved);
    }

    /** Children that share a struct are paired within their own list, and each is measured from its own list's element. */
    public void testSharedStructsOfEachListOfAChain() {
        String text = "message m { optional group items (LIST) { repeated group list { optional group element { "
            + "optional group s { optional int64 a; optional int64 b; } "
            + "optional group parts (LIST) { repeated group list { optional group element { "
            + "optional group t { optional int64 c; optional int64 d; } } } } } } } }";
        DatasetField s = DatasetField.struct("s", true, Map.of("a", value("a", DataType.LONG), "b", value("b", DataType.LONG)));
        DatasetField t = DatasetField.struct("t", true, Map.of("c", value("c", DataType.LONG), "d", value("d", DataType.LONG)));
        ExpansionPlan plan = ExpansionPlan.resolve(MessageTypeParser.parseMessageType(text), request("items", s, parts(t)), FILE).plan();
        assertEquals(List.of(new ExpansionPlan.Step("items", 1, 3, true), new ExpansionPlan.Step("items.parts", 2, 6, true)), plan.steps());
        assertEquals(
            List.of("items.s.a", "items.s.b", "items.parts.t.c", "items.parts.t.d"),
            plan.fields().stream().map(ExpansionPlan.Field::name).toList()
        );
        // The struct s is one level above the outer element, and t one above the inner one.
        assertEquals(
            List.of(new ExpansionPlan.SharedStruct("items.s", 0, 1, 4), new ExpansionPlan.SharedStruct("items.parts.t", 2, 3, 7)),
            plan.sharedStructs()
        );
        assertEquals(List.of(4, 4, 7, 7), IntStream.range(0, 4).mapToObj(plan::structDefLevel).toList());
        for (int slot = 0; slot < 4; slot++) {
            MissingElements.of(plan.step(slot), plan.structDefLevel(slot), new NoopCircuitBreaker("test")).close();
        }
    }

    /** A struct of the outer element that is deeper than the inner element is still a struct of the outer list only. */
    public void testSharedStructOfAnOuterElementDeeperThanTheInnerElement() {
        String text = "message m { optional group items (LIST) { repeated group list { optional group element { "
            + "optional group s { optional group u { optional group v { optional group w { optional int64 a; optional int64 b; } } } } "
            + "optional group parts (LIST) { repeated group list { optional group element { optional int64 n; } } } } } } }";
        DatasetField w = DatasetField.struct("w", true, Map.of("a", value("a", DataType.LONG), "b", value("b", DataType.LONG)));
        DatasetField v = DatasetField.struct("v", true, Map.of("w", w));
        DatasetField s = DatasetField.struct("s", true, Map.of("u", DatasetField.struct("u", true, Map.of("v", v))));
        ExpansionPlan plan = ExpansionPlan.resolve(
            MessageTypeParser.parseMessageType(text),
            request("items", s, parts(value("n", DataType.LONG))),
            FILE
        ).plan();
        assertEquals(List.of(new ExpansionPlan.Step("items", 1, 3, true), new ExpansionPlan.Step("items.parts", 2, 6, true)), plan.steps());
        assertEquals(
            List.of("items.s.u.v.w.a", "items.s.u.v.w.b", "items.parts.n"),
            plan.fields().stream().map(ExpansionPlan.Field::name).toList()
        );
        assertEquals(List.of(new ExpansionPlan.SharedStruct("items.s.u.v.w", 0, 1, 7)), plan.sharedStructs());
    }

    public void testCountsTheInnerListWhenNoChildOfItIsRead() {
        String text = listInList(TAGS.replace("%s", "tags") + " optional int64 n;");
        ExpansionPlan plan = resolve(text, "items", value("x", DataType.LONG), parts());
        assertEquals(2, plan.steps().size());
        assertEquals("items.list.element.parts.list.element.n", String.join(".", plan.reference().descriptor().getPath()));
    }

    public void testInnerChildInAListOfItsOwnIsUnread() {
        String text = listInList("optional int64 n; " + TAGS.replace("%s", "tags"));
        Resolved resolved = resolveItems(text, parts(value("n", DataType.LONG), value("tags", DataType.KEYWORD)));
        assertEquals(List.of("parts.n"), readChildren(resolved.plan()));
        assertNullReasons(resolved, "column [items.parts.tags]: [unsupported] in the file, [keyword] in the query");
    }

    /** The rows are then the elements of the last list found, and the children from there on are null. */
    public void testChainEndsAtAListTheFileDoesNotHave() {
        String text = collection("standard", "optional int64 x; optional int64 y;", false);
        DatasetField inner = parts(value("n", DataType.LONG));
        Resolved resolved = resolveItems(text, value("x", DataType.LONG), inner);
        ExpansionPlan plan = resolved.plan();
        assertEquals(List.of(new ExpansionPlan.Step("items", 1, 3, true)), plan.steps());
        assertEquals(List.of("items.x", "items.parts.n"), plan.fields().stream().map(ExpansionPlan.Field::name).toList());
        assertEquals(List.of(0, 0), plan.fields().stream().map(ExpansionPlan.Field::step).toList());
        assertNull(plan.fields().get(1).info());
        assertSame(plan.fields().get(0).info(), plan.reference());
        assertEquals(Set.of("items.x"), resolved.childrenInFile());
        assertNullReasons(resolved);
    }

    /** The fields are in the same order for every file, whichever lists of the chain a file has. */
    public void testFieldsOfAChainThatEndsEarlyKeepTheirOrder() {
        DatasetField z = value("z", DataType.LONG);
        DatasetField subs = structs("subs", value("k", DataType.LONG));
        String inner = list("optional", "subs", "standard", "optional int64 k;");
        List<String> names = List.of("items.x", "items.parts.z", "items.parts.subs.k");
        for (String partFields : new String[] {
            "optional int64 z; " + inner,
            "optional int64 z;",
            "optional int64 z; optional int64 subs;" }) {
            Resolved resolved = resolveItems(listInList(partFields), value("x", DataType.LONG), parts(z, subs));
            assertEquals(partFields, names, resolved.plan().fields().stream().map(ExpansionPlan.Field::name).toList());
        }
        // Without the first inner list, what is left is two lists: the children of each, the outer one's first.
        Resolved resolved = resolveItems(collection("standard", "optional int64 x;", false), value("x", DataType.LONG), parts(z, subs));
        assertEquals(names, resolved.plan().fields().stream().map(ExpansionPlan.Field::name).toList());
    }

    public void testChainEndsAtAListOfAnotherShape() {
        String text = collection("standard", "optional int64 x; optional group parts { optional int64 n; }", false);
        Resolved resolved = resolveItems(text, value("x", DataType.LONG), parts(value("n", DataType.LONG)));
        assertEquals(1, resolved.plan().steps().size());
        assertEquals(List.of("x"), readChildren(resolved.plan()));
        assertNullReasons(resolved, "column [items.parts]: [a struct] in the file, [a list of structs] in the query");
        assertEquals("the file has it, in that shape", Set.of("items.x", "items.parts.n"), resolved.childrenInFile());

        // The same at the first list: no row has elements, and the children of the whole chain are in the file.
        Resolved none = resolveItems("message m { optional int64 items; }", value("x", DataType.LONG), parts(value("n", DataType.LONG)));
        assertNoPlan(none, "column [items]: [long] in the file, [a list of structs] in the query");
        assertEquals(Set.of("items.x", "items.parts.n"), none.childrenInFile());
    }

    /**
     * The message speaks of ES|QL types and the user's column, never of block element types or the list encoding's
     * wrapper names. An element type that shares its name with an ES|QL type ({@code long}) is the user's word too.
     */
    private static void assertNoInternalNames(String message) {
        for (String fragment : new String[] { "list.element", "array_element", "_tuple" }) {
            assertThat(message, not(containsString(fragment)));
        }
        assertFalse(message, wholeWord("bag").matcher(message).find());
        for (ElementType type : ElementType.values()) {
            if (DataType.fromTypeName(type.name()) == null) {
                assertFalse(message, wholeWord(type.name()).matcher(message).find());
            }
        }
    }

    private static Pattern wholeWord(String word) {
        return Pattern.compile("\\b" + Pattern.quote(word) + "\\b", Pattern.CASE_INSENSITIVE);
    }

    private static Resolved resolveItems(String text, DatasetField... fields) {
        return ExpansionPlan.resolve(MessageTypeParser.parseMessageType(text), request("items", fields), FILE);
    }

    private static ExpansionPlan resolve(String text, String column, DatasetField... fields) {
        return ExpansionPlan.resolve(MessageTypeParser.parseMessageType(text), request(column, fields), FILE).plan();
    }

    /** A list column pruned to the given children, each named by its path below the element. */
    private static ExpansionRequest request(String column, DatasetField... children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return ExpansionRequest.ofChain(DatasetField.list(column, true, DatasetField.struct("element", true, byName)));
    }

    private static DatasetField value(String name, DataType type) {
        return DatasetField.value(name, type, true);
    }

    private static final String[] ENCODINGS = { "standard", "required-element", "wrapper", "array", "tuple", "two-level" };

    /** Where {@link #collection} puts the list column. */
    private enum Ancestor {
        NONE,
        OPTIONAL_STRUCT,
        REQUIRED_STRUCT
    }

    private static String collection(String encoding, String elementFields, boolean underStruct) {
        return collection(encoding, elementFields, underStruct ? Ancestor.OPTIONAL_STRUCT : Ancestor.NONE);
    }

    /**
     * A message with one list column {@code items}, at top level or inside a struct {@code s}. {@code two-level} names its
     * repeated group neither {@code array} nor {@code items_tuple}, so it is the element only with more than one field.
     */
    private static String collection(String encoding, String elementFields, Ancestor ancestor) {
        String items = list("optional", "items", encoding, elementFields);
        String placed = switch (ancestor) {
            case NONE -> items;
            case OPTIONAL_STRUCT -> "optional group s { " + items + " }";
            case REQUIRED_STRUCT -> "required group s { " + items + " }";
        };
        return "message m { optional int32 id; " + placed + " }";
    }

    /** A list column {@code name} written as {@code encoding} says. */
    static String list(String repetition, String name, String encoding, String elementFields) {
        String list = switch (encoding) {
            case "standard" -> "repeated group list { optional group element { " + elementFields + " } }";
            case "required-element" -> "repeated group list { required group element { " + elementFields + " } }";
            case "wrapper" -> "repeated group bag { optional group array_element { " + elementFields + " } }";
            case "array" -> "repeated group array { " + elementFields + " }";
            case "tuple" -> "repeated group " + name + "_tuple { " + elementFields + " }";
            case "two-level" -> "repeated group entry { " + elementFields + " }";
            default -> throw new AssertionError(encoding);
        };
        return repetition + " group " + name + " (LIST) { " + list + " }";
    }

    /** Field names are {@code f<i>} and struct children {@code c<j>}, so no two of them flatten to one name. */
    private static String randomElementFields() {
        StringBuilder out = new StringBuilder();
        int count = between(1, 4);
        for (int i = 0; i < count; i++) {
            String name = "f" + i;
            String repetition = randomFrom("optional", "required");
            out.append(switch (between(0, 7)) {
                case 0 -> repetition + " " + randomFrom(PRIMITIVES).replace("%s", name) + ";";
                case 1 -> repetition
                    + " group "
                    + name
                    + " { optional "
                    + randomFrom(PRIMITIVES).replace("%s", "c0")
                    + "; "
                    + (randomBoolean() ? "required group c1 { optional int64 d0; }" : "required boolean c1;")
                    + " }";
                case 2 -> TAGS.replace("%s", name);
                case 3 -> MAP.replace("%s", name);
                case 4 -> VARIANT.replace("%s", name);
                case 5 -> "repeated " + randomFrom(PRIMITIVES).replace("%s", name) + ";";
                case 6 -> list(repetition, name, randomFrom("standard", "required-element", "wrapper"), "optional int32 c0;");
                case 7 -> "repeated group " + name + " { optional int32 c0; }";
                default -> throw new AssertionError("unexpected field shape");
            }).append(' ');
        }
        return out.toString();
    }

    /**
     * The fields inference describes in the element of {@code column}, each under the dotted path a request names it by:
     * inference keeps a struct's fields under the struct, and a request names a leaf by its path.
     */
    private static Map<String, DatasetField> describedChildren(MessageType schema, String column) throws IOException {
        DatasetField element = inferred(schema, column).element();
        assertEquals(DatasetField.Kind.STRUCT, element.kind());
        Map<String, DatasetField> byPath = new HashMap<>();
        collectByPath("", element.children(), byPath);
        return byPath;
    }

    /** {@code column} as inference describes it from a file written with {@code schema}. */
    private static DatasetField inferred(MessageType schema, String column) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .build()
        ) {
            // No rows: the schema is in the footer.
        }
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        List<DatasetField> fields = new ParquetFormatReader(blockFactory).metadata(storageObject(bytes.toByteArray())).schema();
        return fields.stream().filter(f -> f.name().equals(column)).findFirst().orElseThrow();
    }

    private static void collectByPath(String prefix, Map<String, DatasetField> fields, Map<String, DatasetField> out) {
        for (DatasetField field : fields.values()) {
            String path = prefix + field.name();
            switch (field.kind()) {
                case VALUE -> out.put(path, DatasetField.value(path, field.dataType(), field.nullable()));
                case STRUCT -> collectByPath(path + ".", field.children(), out);
                // A list or a map inside the element is one field a request cannot read, whatever inference says is in it.
                case LIST, MAP -> out.put(path, DatasetField.value(path, DataType.UNSUPPORTED, field.nullable()));
            }
        }
    }

    static AbstractTestStorageObject storageObject(byte[] data) {
        // A fresh version per file, so no footer cached for an earlier file is ever served for this one.
        String version = "v" + VERSIONS.incrementAndGet();
        return new AbstractTestStorageObject() {
            @Override
            public String version() {
                return version;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of(FILE);
            }
        };
    }

    static OutputFile outputFile(ByteArrayOutputStream bytes) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    @Override
                    public long getPos() {
                        return bytes.size();
                    }

                    @Override
                    public void write(int b) {
                        bytes.write(b);
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        bytes.write(b, off, len);
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }
        };
    }
}
