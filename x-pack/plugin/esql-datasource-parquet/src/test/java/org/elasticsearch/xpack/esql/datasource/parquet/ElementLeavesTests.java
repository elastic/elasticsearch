/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.FieldKind;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Plan;
import org.elasticsearch.xpack.esql.datasource.parquet.ElementLeaves.Terminal;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class ElementLeavesTests extends ESTestCase {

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
    private static final String MAP = """
        optional group %s (MAP) { repeated group key_value { required binary key (STRING); optional int32 value; } }""";

    /**
     * {@code elementFields} is a second walk of an element beside inference's, so their names and types must agree for
     * every shape inference describes. Generated names never flatten to one another; that case is pinned separately.
     */
    public void testChildNamesMatchDescribedChildren() throws IOException {
        List<String> schemas = new ArrayList<>();
        // Every field kind and every list encoding at least once, then random mixes.
        String everyKind = "optional int32 a; required group b { optional int64 c0; } "
            + withName(TAGS, "t")
            + " "
            + withName(MAP, "m")
            + " repeated int32 r; repeated group g { optional int32 c0; }";
        for (String encoding : new String[] { "standard", "wrapper", "array", "tuple" }) {
            schemas.add(collection(encoding, everyKind, false));
        }
        for (int i = 0; i < 24; i++) {
            schemas.add(collection(randomFrom("standard", "wrapper", "array", "tuple"), randomElementFields(), randomBoolean()));
        }
        for (String text : schemas) {
            MessageType schema = MessageTypeParser.parseMessageType(text);
            String column = schema.containsField("s") ? "s.items" : "items";
            String[] colPath = ParquetFormatReader.resolveFieldPath(schema, column);
            GroupType element = ParquetFormatReader.structListElement(schema.getType(colPath).asGroupType());
            Map<String, DatasetField> expected = new LinkedHashMap<>();
            if (element != null) {
                for (Map.Entry<String, Terminal> e : ElementLeaves.elementFields(element, colPath.length).entrySet()) {
                    Terminal t = e.getValue();
                    DataType type = t.typed() ? ParquetFormatReader.convertParquetTypeToEsql(t.type()) : DataType.UNSUPPORTED;
                    expected.put(e.getKey(), DatasetField.value(e.getKey(), type, true));
                }
            }
            assertEquals(text, expected, describedChildren(schema, column));
        }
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
        Plan plan = resolve(text, column, value(field, DataType.LONG));
        assertEquals(text, elementDef, plan.elementDefLevel());
        assertEquals(text, 1, plan.listRepLevel());
        assertEquals(text, FieldKind.VALUES, plan.fields().get(0).kind());
        assertEquals(text, leafDef, plan.fields().get(0).info().maxDefLevel());
        assertNull(plan.countLeaf());
        assertEquals(Set.of(leafPath), plan.leafPaths());
    }

    public void testTopLevelNameWithDotsResolvesLiterally() {
        Type items = Types.optionalList().optionalGroupElement().optional(PrimitiveType.PrimitiveTypeName.INT64).named("x").named("a.b");
        Plan plan = ElementLeaves.resolve(new MessageType("m", items), new ElementRead("a.b", List.of(value("x", DataType.LONG))), FILE);
        assertEquals(Set.of("a.b.list.element.x"), plan.leafPaths());
        assertArrayEquals(new String[] { "a.b", "list", "element", "x" }, plan.fields().get(0).info().descriptor().getPath());
    }

    public void testMissingColumnResolvesToNull() {
        assertNull(resolve(collection("standard", "optional int64 x;", false), "other", value("x", DataType.LONG)));
        assertNull(resolve(collection("standard", "optional int64 x;", true), "s.other", value("x", DataType.LONG)));
    }

    public void testListOfScalarsIsRefusedNamingFileAndColumn() {
        assertShapeRefused("message m { optional group items (LIST) { repeated group list { optional int32 element; } } }", "[integer]");
    }

    public void testStructIsRefused() {
        assertShapeRefused("message m { optional group items { optional int32 x; } }", "[an object]");
        assertShapeRefused("message m { " + withName(MAP, "items") + " }", "[a map]");
    }

    public void testScalarIsRefused() {
        assertShapeRefused("message m { optional binary items (STRING); }", "[keyword]");
    }

    public void testListOfListsIsRefused() {
        assertShapeRefused(
            "message m { optional group items (LIST) { repeated group list { " + withName(TAGS, "element") + " } } }",
            "[a list whose elements are not objects]"
        );
    }

    private static void assertShapeRefused(String text, String holds) {
        String message = expectThrows(IllegalArgumentException.class, () -> resolve(text, "items", value("x", DataType.LONG))).getMessage();
        assertEquals(
            "Cannot read the elements of [items] in [" + FILE + "]: the file holds it as " + holds + ", not a list of objects",
            message
        );
        assertNoInternalNames(message);
    }

    public void testCollectionInsideRepeatedGroupIsRefused() {
        // Inference flattens an un-annotated repeated group like a struct, so it can describe outer.items with children.
        String text = """
            message m {
              repeated group outer {
                optional group items (LIST) { repeated group list { optional group element { optional int64 x; } } }
              }
            }""";
        String message = expectThrows(IllegalArgumentException.class, () -> resolve(text, "outer.items", value("x", DataType.LONG)))
            .getMessage();
        assertEquals("Cannot read the elements of [outer.items] in [" + FILE + "]: it is inside another repeated field", message);
    }

    public void testAbsentFieldIsAbsent() {
        Plan plan = resolve(
            collection("standard", "optional int64 x;", false),
            "items",
            value("x", DataType.LONG),
            value("y", DataType.KEYWORD)
        );
        assertEquals(FieldKind.ABSENT, plan.fields().get(1).kind());
        assertNull(plan.fields().get(1).info());
    }

    public void testUnsupportedRequestIsUnread() {
        String text = collection("standard", "optional binary sku (STRING); optional binary payload (BSON); optional int32 qty;", false);
        Plan plan = resolve(text, "items", value("payload", DataType.UNSUPPORTED), value("sku", DataType.NULL));
        assertEquals(List.of(FieldKind.UNREAD, FieldKind.UNREAD), plan.fields().stream().map(ElementLeaves.Field::kind).toList());
        assertEquals(Set.of("items.list.element.qty"), plan.leafPaths());
    }

    public void testTypeMismatchIsRefused() {
        String text = collection(
            "standard",
            "optional int64 qty; optional int32 n; optional int32 d (DATE); " + withName(TAGS, "tags"),
            false
        );
        assertMismatch(text, value("qty", DataType.INTEGER), "[items.qty] in [" + FILE + "] as [integer]: the file holds it as [long]");
        assertMismatch(text, value("n", DataType.DOUBLE), "[items.n] in [" + FILE + "] as [double]: the file holds it as [integer]");
        assertMismatch(text, value("d", DataType.LONG), "[items.d] in [" + FILE + "] as [long]: the file holds it as [datetime]");
        assertMismatch(
            text,
            value("tags", DataType.KEYWORD),
            "[items.tags] in [" + FILE + "] as [keyword]: the file holds it as [unsupported]"
        );
    }

    private static void assertMismatch(String text, DatasetField field, String expected) {
        String message = expectThrows(IllegalArgumentException.class, () -> resolve(text, "items", field)).getMessage();
        assertEquals("Cannot read element field " + expected, message);
        assertNoInternalNames(message);
    }

    /** Another file holding the field as int64 types the request LONG; an int32 leaf is read as long rather than refused. */
    public void testInt32IsReadAsLongWhenRequestedAsLong() {
        Plan plan = resolve(
            collection("standard", "optional int32 n; optional int32 u (UINT_32);", false),
            "items",
            value("n", DataType.LONG),
            value("u", DataType.LONG)
        );
        for (ElementLeaves.Field field : plan.fields()) {
            assertEquals(FieldKind.VALUES, field.kind());
            assertEquals(PrimitiveType.PrimitiveTypeName.INT32, field.info().parquetType());
            assertEquals(DataType.LONG, field.info().esqlType());
            assertEquals(DataType.LONG, field.info().fileEsqlType());
        }
    }

    public void testStringTypesAreInterchangeable() {
        Plan plan = resolve(collection("standard", "optional binary sku (STRING);", false), "items", value("sku", DataType.TEXT));
        assertEquals(DataType.KEYWORD, plan.fields().get(0).info().esqlType());
    }

    public void testCountLeafChosenWhenNoFieldIsRead() {
        String text = collection("standard", "optional binary sku (STRING); optional binary payload (BSON); optional int64 qty;", false);
        assertCountLeaf(text, "items.list.element.qty", 1, value("payload", DataType.UNSUPPORTED));
        assertCountLeaf(text, "items.list.element.qty", 1);
        // An element of lists only: a leaf under the inner list still carries one entry per element.
        assertCountLeaf(collection("standard", withName(TAGS, "tags"), false), "items.list.element.tags.list.element", 2);
        // Fewer entries per element beats a narrower value.
        String mixed = collection(
            "standard",
            "optional group nums (LIST) { repeated group list { optional boolean element; } } " + "optional binary name (STRING);",
            false
        );
        assertCountLeaf(mixed, "items.list.element.name", 1);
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
        Plan plan = ElementLeaves.resolve(new MessageType("m", sibling, items), new ElementRead("items", List.of()), FILE);
        assertArrayEquals(new String[] { "items", "list", "element", "sku" }, plan.countLeaf().descriptor().getPath());
    }

    private static void assertCountLeaf(String text, String leafPath, int maxRep, DatasetField... fields) {
        Plan plan = resolve(text, "items", fields);
        assertEquals(text, leafPath, String.join(".", plan.countLeaf().descriptor().getPath()));
        assertEquals(text, maxRep, plan.countLeaf().maxRepLevel());
        assertEquals(Set.of(leafPath), plan.leafPaths());
    }

    public void testFieldsKeepRequestOrder() {
        String text = collection(
            "standard",
            "optional binary sku (STRING); optional int64 qty; optional group addr { optional binary city (STRING); }",
            false
        );
        Plan plan = resolve(
            text,
            "items",
            value("addr.city", DataType.KEYWORD),
            value("missing", DataType.LONG),
            value("qty", DataType.LONG),
            value("sku", DataType.KEYWORD)
        );
        assertEquals(List.of("addr.city", "missing", "qty", "sku"), plan.fields().stream().map(ElementLeaves.Field::name).toList());
        assertEquals("items.list.element.addr.city", String.join(".", plan.fields().get(0).info().descriptor().getPath()));
        assertEquals(
            List.of("items.list.element.addr.city", "items.list.element.qty", "items.list.element.sku"),
            List.copyOf(plan.leafPaths())
        );
    }

    public void testDuplicateFieldNameIsRefused() {
        String message = expectThrows(
            IllegalArgumentException.class,
            () -> resolve(
                collection("standard", "optional int64 qty;", false),
                "items",
                value("qty", DataType.LONG),
                value("qty", DataType.LONG)
            )
        ).getMessage();
        assertEquals("Cannot read element field [items.qty] in [" + FILE + "]: it is requested twice", message);
    }

    /** Inference describes no fields for such an element, so a request can only come from another file's schema. */
    public void testFlattenedNameCollisionIsRefused() throws IOException {
        Type items = Types.optionalList()
            .optionalGroupElement()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("a.b")
            .optionalGroup()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("b")
            .named("a")
            .named("items");
        MessageType schema = new MessageType("m", items);
        assertNull(ElementLeaves.elementFields(ParquetFormatReader.structListElement(items.asGroupType()), 1));
        assertEquals(Map.of(), describedChildren(schema, "items"));
        String message = expectThrows(
            IllegalArgumentException.class,
            () -> ElementLeaves.resolve(schema, new ElementRead("items", List.of(value("a.b", DataType.LONG))), FILE)
        ).getMessage();
        assertEquals("Cannot read the elements of [items] in [" + FILE + "]: two of its element fields flatten to the same name", message);
    }

    private static void assertNoInternalNames(String message) {
        assertThat(message, not(containsString("list.element")));
        for (ElementType type : ElementType.values()) {
            assertThat(message, not(containsString(type.name())));
        }
    }

    private static Plan resolve(String text, String column, DatasetField... fields) {
        return ElementLeaves.resolve(MessageTypeParser.parseMessageType(text), new ElementRead(column, List.of(fields)), FILE);
    }

    /** {@code template} with its {@code %s} replaced by {@code name}. */
    private static String withName(String template, String name) {
        return template.replace("%s", name);
    }

    private static DatasetField value(String name, DataType type) {
        return DatasetField.value(name, type, true);
    }

    /** A message with one list column {@code items}, at top level or inside an optional struct {@code s}. */
    private static String collection(String encoding, String elementFields, boolean underStruct) {
        String list = switch (encoding) {
            case "standard" -> "repeated group list { optional group element { " + elementFields + " } }";
            case "wrapper" -> "repeated group bag { optional group array_element { " + elementFields + " } }";
            case "array" -> "repeated group array { " + elementFields + " }";
            case "tuple" -> "repeated group items_tuple { " + elementFields + " }";
            default -> throw new AssertionError(encoding);
        };
        String items = "optional group items (LIST) { " + list + " }";
        return "message m { optional int32 id; " + (underStruct ? "optional group s { " + items + " }" : items) + " }";
    }

    /** Field names are {@code f<i>} and struct children {@code c<j>}, so no two of them flatten to one name. */
    private static String randomElementFields() {
        StringBuilder out = new StringBuilder();
        int count = between(1, 4);
        for (int i = 0; i < count; i++) {
            String name = "f" + i;
            String repetition = randomFrom("optional", "required");
            out.append(switch (between(0, 5)) {
                case 0 -> repetition + " " + withName(randomFrom(PRIMITIVES), name) + ";";
                case 1 -> repetition
                    + " group "
                    + name
                    + " { optional "
                    + withName(randomFrom(PRIMITIVES), "c0")
                    + "; "
                    + (randomBoolean() ? "required group c1 { optional int64 d0; }" : "required boolean c1;")
                    + " }";
                case 2 -> withName(TAGS, name);
                case 3 -> withName(MAP, name);
                case 4 -> "repeated " + withName(randomFrom(PRIMITIVES), name) + ";";
                default -> "repeated group " + name + " { optional int32 c0; }";
            }).append(' ');
        }
        return out.toString();
    }

    /** The children inference describes for {@code column}, from a file written with {@code schema}. */
    private static Map<String, DatasetField> describedChildren(MessageType schema, String column) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .build()
        ) {
            writer.write(new SimpleGroupFactory(schema).newGroup());
        }
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        List<DatasetField> fields = new ParquetFormatReader(blockFactory).metadata(storageObject(bytes.toByteArray())).schema();
        return fields.stream().filter(f -> f.name().equals(column)).findFirst().orElseThrow().children();
    }

    private static AbstractTestStorageObject storageObject(byte[] data) {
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

    private static OutputFile outputFile(ByteArrayOutputStream bytes) {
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
