/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Focused tests for {@link ExternalSourceExec#withAttributes(List)}: the attribute swap used by
 * {@code InsertExternalFieldExtraction} to narrow the source's projection while preserving every
 * other transient field (pushed filter, pushed limit, splits, etc.).
 */
public class ExternalSourceExecTests extends ESTestCase {

    public void testWithAttributesPreservesAllOtherFields() {
        FieldAttribute keep = field("keep", DataType.LONG);
        FieldAttribute drop = field("drop", DataType.INTEGER);
        FieldAttribute another = field("other", DataType.KEYWORD);
        ExternalSourceExec original = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/file.parquet",
            "parquet",
            List.of(keep, drop, another),
            Map.of("endpoint", "https://example.com"),
            Map.of("schema_version", 1),
            null,
            42 // estimatedRowSize
        );

        MetadataAttribute rowPosition = new MetadataAttribute(Source.EMPTY, ColumnExtractor.ROW_POSITION_COLUMN, DataType.LONG, false);
        List<Attribute> narrowed = List.of(keep, rowPosition);
        ExternalSourceExec rewritten = original.withAttributes(narrowed);

        assertNotSame(original, rewritten);
        assertEquals(narrowed, rewritten.output());
        assertEquals(original.sourcePath(), rewritten.sourcePath());
        assertEquals(original.sourceType(), rewritten.sourceType());
        assertEquals(original.config(), rewritten.config());
        assertEquals(original.sourceMetadata(), rewritten.sourceMetadata());
        assertSame(original.pushedFilter(), rewritten.pushedFilter());
        assertEquals(original.pushedExpressions(), rewritten.pushedExpressions());
        assertEquals(original.pushedLimit(), rewritten.pushedLimit());
        assertEquals(original.estimatedRowSize(), rewritten.estimatedRowSize());
        assertEquals(original.fileList(), rewritten.fileList());
        assertEquals(original.splits(), rewritten.splits());
        // Original must remain unchanged — withAttributes returns a new node, never mutates.
        assertEquals(List.of(keep, drop, another), original.output());
    }

    public void testWithAttributesAcceptsEmptyList() {
        // Edge case: narrowing to an empty list (only meaningful when the optimizer immediately
        // appends _rowPosition, but the constructor must accept the call without throwing).
        ExternalSourceExec original = new ExternalSourceExec(
            Source.EMPTY,
            "file:///x.parquet",
            "parquet",
            List.of(field("a", DataType.LONG)),
            Map.of(),
            Map.of(),
            null,
            10
        );
        ExternalSourceExec narrowed = original.withAttributes(List.of());
        assertEquals(List.of(), narrowed.output());
    }

    public void testNodePropertiesOmitsSecretsSecureStringPath() {
        // Dataset path: config map carries SecureString values.
        Map<String, Object> secretConfig = Map.of("secret_key", new SecureString("S3CR3T_DO_NOT_LEAK_SecureString".toCharArray()));
        Map<String, Object> secretSourceMetadata = Map.of("token", new SecureString("TOKEN_DO_NOT_LEAK".toCharArray()));
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/file.parquet",
            "parquet",
            List.of(field("id", DataType.LONG)),
            secretConfig,
            secretSourceMetadata,
            null,
            42
        );

        assertFalse("nodeProperties() must not contain the config map", exec.nodeProperties().contains(secretConfig));
        assertFalse("nodeProperties() must not contain the sourceMetadata map", exec.nodeProperties().contains(secretSourceMetadata));
        String rendered = exec.nodeString() + " " + exec.toString();
        assertFalse("EXPLAIN output must not contain the secret value", rendered.contains("S3CR3T_DO_NOT_LEAK_SecureString"));
        assertFalse("EXPLAIN output must not contain the token value", rendered.contains("TOKEN_DO_NOT_LEAK"));
    }

    public void testNodePropertiesOmitsSecretsPlainStringPath() {
        // Inline EXTERNAL path: config map carries plain String values (foldOptionLiterals output).
        Map<String, Object> secretConfig = Map.of("secret_key", "PLAINTEXT_DO_NOT_LEAK_String");
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/file.parquet",
            "parquet",
            List.of(field("id", DataType.LONG)),
            secretConfig,
            Map.of(),
            null,
            null
        );

        assertFalse("nodeProperties() must not contain the config map", exec.nodeProperties().contains(secretConfig));
        String rendered = exec.nodeString() + " " + exec.toString();
        assertFalse("EXPLAIN output must not contain the secret value", rendered.contains("PLAINTEXT_DO_NOT_LEAK_String"));
    }

    private static final DatasetField ITEMS = DatasetField.list(
        "items",
        true,
        DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true)))
    );

    private static ExternalSourceExec plainScan() {
        return new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/file.parquet",
            "parquet",
            List.of(field("id", DataType.LONG), field("items.qty", DataType.LONG)),
            Map.of(),
            Map.of(),
            10
        );
    }

    /** Every method that returns a copy of the scan. */
    private static Map<String, UnaryOperator<ExternalSourceExec>> copies() {
        Map<String, UnaryOperator<ExternalSourceExec>> copies = new HashMap<>();
        copies.put("withMatchInitialPage", e -> e.withMatchInitialPage(null));
        copies.put("withSplits", e -> e.withSplits(List.of()));
        copies.put("withFileList", e -> e.withFileList(null));
        copies.put("withSchemaMap", e -> e.withSchemaMap(Map.of()));
        copies.put("withPagedListing", e -> e.withPagedListing(true));
        copies.put("withListingContinuation", e -> e.withListingContinuation(null));
        copies.put("withPushedFilter", e -> e.withPushedFilter("filter"));
        copies.put("withPushedFilterAndExpressions", e -> e.withPushedFilterAndExpressions("filter", List.of()));
        copies.put("withPushedLimit", e -> e.withPushedLimit(5));
        copies.put("withAttributes", e -> e.withAttributes(List.of()));
        copies.put("withPushedTopN", e -> e.withPushedTopN(null));
        copies.put("withUnifiedSchema", e -> e.withUnifiedSchema(null));
        copies.put("withDeferredExtraction", ExternalSourceExec::withDeferredExtraction);
        copies.put("withDatasetName", e -> e.withDatasetName("ds"));
        copies.put("withDeclaredReadSpec", e -> e.withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("a", "b"))));
        copies.put("withEstimatedRowSize", e -> e.withEstimatedRowSize(99));
        copies.put("withPruningConditions", e -> e.withPruningConditions(List.of(Literal.TRUE)));
        copies.put("withExpandedList", e -> e.withExpandedList(e.expandedList()));
        return copies;
    }

    /** A copy that lost the list would return one row per file row. */
    public void testEveryCopyKeepsTheExpandedList() {
        ExternalSourceExec scan = plainScan().withExpandedList(ITEMS);
        copies().forEach((name, copy) -> {
            DatasetField copied = copy.apply(scan).expandedList();
            if (name.equals("withAttributes")) {
                // Its field has no column any more
                assertEquals(name, ITEMS.pruneToExisting(List.of()), copied);
            } else {
                assertEquals(name, ITEMS, copied);
            }
        });

        PhysicalPlan rebuilt = scan.transformPropertiesOnly(Integer.class, size -> size == null ? null : size + 1);
        assertNotSame(scan, rebuilt);
        assertEquals(ITEMS, ((ExternalSourceExec) rebuilt).expandedList());
    }

    /** A new copy method fails here until it is in {@link #copies()}. Reflection sees only the public ones. */
    public void testCopiesListsEveryCopyMethod() {
        Set<String> declared = new TreeSet<>(Set.of("withEstimatedRowSize"));
        for (Method method : ExternalSourceExec.class.getMethods()) {
            if (method.getDeclaringClass() == ExternalSourceExec.class
                && method.getReturnType() == ExternalSourceExec.class
                && Modifier.isStatic(method.getModifiers()) == false) {
                declared.add(method.getName());
            }
        }
        assertEquals(declared, new TreeSet<>(copies().keySet()));
    }

    /** The list and the columns are kept in step: a field of the list without a column cannot be read. */
    public void testExpandedListNeedsAColumnForEachField() {
        ExternalSourceExec idOnly = plainScan().withAttributes(List.of(field("id", DataType.LONG)));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> idOnly.withExpandedList(ITEMS));
        assertThat(e.getMessage(), containsString("a scan that expands [items] needs a column for each field it reads there"));
        e = expectThrows(IllegalStateException.class, () -> plainScan().withExpandedList(ITEMS.element()));
        assertEquals("a scan cannot expand [_element], which is not a list", e.getMessage());

        // A column of that name is no field of the list
        ExternalSourceExec other = plainScan().withAttributes(
            List.of(field("items.qty", DataType.LONG), field("items.sku", DataType.LONG))
        );
        assertEquals(ITEMS, other.withExpandedList(ITEMS).expandedList());
        // A declared rename gives the column its name in the file
        ExternalSourceExec renamed = plainScan().withAttributes(List.of(field("amount", DataType.LONG)))
            .withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("amount", "items.qty")));
        assertEquals(ITEMS, renamed.withExpandedList(ITEMS).expandedList());
    }

    public void testExpandedListInEqualityAndNodeString() {
        ExternalSourceExec plain = plainScan();
        ExternalSourceExec expanding = plain.withExpandedList(ITEMS);
        assertNotEquals(plain, expanding);
        assertEquals(expanding, plain.withExpandedList(ITEMS));
        assertEquals(expanding.hashCode(), plain.withExpandedList(ITEMS).hashCode());
        assertThat(expanding.nodeString(), containsString("[expand=items]"));
        assertThat(plain.nodeString(), not(containsString("[expand=")));
    }

    public void testScanWithExpandedListIsNotSerialized() {
        ExternalSourceExec expanding = plainScan().withExpandedList(ITEMS);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> expanding.writeTo(new BytesStreamOutput()));
        assertEquals("a scan that expands [items] cannot be sent to another node", e.getMessage());
    }

    public void testIsBelowExpandedList() {
        ExternalSourceExec expanding = plainScan().withExpandedList(ITEMS);
        assertTrue(expanding.isBelowExpandedList("items.qty"));
        assertTrue("also when it was not requested", expanding.isBelowExpandedList("items.sku"));
        assertFalse(expanding.isBelowExpandedList("id"));
        assertFalse(expanding.isBelowExpandedList("items_total"));
        assertFalse("the list itself", expanding.isBelowExpandedList("items"));
        assertTrue(expanding.isBelowExpandedList("items.size.width"));
        assertFalse(plainScan().isBelowExpandedList("items.qty"));

        ExternalSourceExec insideStruct = plainScan().withAttributes(List.of(field("order.items.qty", DataType.LONG)))
            .withExpandedList(ITEMS.withName("order.items"));
        assertTrue(insideStruct.isBelowExpandedList("order.items.qty"));
        assertFalse(insideStruct.isBelowExpandedList("order.id"));
        assertFalse(insideStruct.isBelowExpandedList("items.qty"));
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
