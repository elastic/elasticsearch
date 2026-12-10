/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.PathUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.instanceOf;

public class DatasetAttributesTests extends ESTestCase {

    /**
     * The constructions of a {@link ReferenceAttribute} core discovery is allowed, by file: the mint itself, the wire
     * decode of a split's read schema, and the synthetic columns that are not part of any source's schema. The format
     * plugins still build their own schema attributes, which reach the plan only through this mint once cached.
     */
    private static final Map<String, Integer> CONSTRUCTION_SITES = Map.of(
        "DatasetAttributes.java",
        1,
        "FileSplit.java",
        1,
        "SyntheticColumns.java",
        1
    );

    private static final Pattern CONSTRUCTION = Pattern.compile("new\\s+ReferenceAttribute\\s*\\(|ReferenceAttribute\\s*::\\s*new");

    public void testMint() {
        DatasetField field = DatasetField.value("a", DataType.LONG, Nullability.TRUE);

        Attribute attribute = DatasetAttributes.mint(field);

        assertThat(attribute, instanceOf(ReferenceAttribute.class));
        assertEquals(Source.EMPTY, attribute.source());
        assertNull(attribute.qualifier());
        assertEquals("a", attribute.name());
        assertEquals(DataType.LONG, attribute.dataType());
        assertEquals(Nullability.TRUE, attribute.nullable());
        assertFalse(attribute.synthetic());
    }

    public void testEachMintHasItsOwnId() {
        DatasetField field = DatasetField.value("a", DataType.KEYWORD, Nullability.FALSE);

        assertNotEquals(DatasetAttributes.mint(field).id(), DatasetAttributes.mint(field).id());
    }

    public void testMintKeepsColumnOrder() {
        List<DatasetField> columns = List.of(
            DatasetField.value("z", DataType.LONG, Nullability.TRUE),
            DatasetField.value("a", DataType.KEYWORD, Nullability.TRUE),
            DatasetField.value("m", DataType.DOUBLE, Nullability.FALSE)
        );

        assertEquals(List.of("z", "a", "m"), DatasetAttributes.mint(columns).stream().map(Attribute::name).toList());
    }

    /**
     * Core discovery builds schema attributes through {@link DatasetAttributes} only, so a source's columns become
     * attributes one way. A new construction in core discovery, including another one in a file already listed, fails
     * here until it goes through the mint or is declared above.
     */
    public void testOnlyTheMintConstructsSchemaAttributes() throws IOException {
        assertEquals(
            "construct schema attributes through DatasetAttributes.mint",
            new TreeMap<>(CONSTRUCTION_SITES),
            constructionsByFile(findDatasourcesSources())
        );
    }

    /** The scan counts each construction, in either form, in every file below the root. */
    public void testCensusCountsEveryConstruction() throws IOException {
        Path root = createTempDir();
        Path nested = root.resolve("sub");
        Files.createDirectories(nested);
        Files.writeString(
            root.resolve("A.java"),
            "class A { Object a = new ReferenceAttribute(s, n, t); Object b = new ReferenceAttribute (s); }"
        );
        Files.writeString(nested.resolve("B.java"), "class B { Supplier<?> f = ReferenceAttribute::new; }");
        Files.writeString(root.resolve("C.java"), "class C { Object c = attr.withName(\"x\"); }");

        assertEquals(Map.of("A.java", 2, "B.java", 1), constructionsByFile(root));
    }

    private static Map<String, Integer> constructionsByFile(Path root) throws IOException {
        Map<String, Integer> found = new TreeMap<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(f -> f.toString().endsWith(".java")).toList()) {
                Matcher matcher = CONSTRUCTION.matcher(Files.readString(file));
                while (matcher.find()) {
                    found.merge(file.getFileName().toString(), 1, Integer::sum);
                }
            }
        }
        return found;
    }

    private static Path findDatasourcesSources() {
        String probe = "x-pack/plugin/esql/src/main/java/org/elasticsearch/xpack/esql/datasources";
        for (Path cur = PathUtils.get("").toAbsolutePath(); cur != null; cur = cur.getParent()) {
            if (Files.exists(cur.resolve(probe).resolve("DatasetAttributes.java"))) {
                return cur.resolve(probe);
            }
        }
        throw new AssertionError("cannot locate the datasources main sources from " + PathUtils.get("").toAbsolutePath());
    }
}
