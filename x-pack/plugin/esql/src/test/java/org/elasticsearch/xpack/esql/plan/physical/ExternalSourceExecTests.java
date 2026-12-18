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
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.itemsWithQty;
import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.listOfStructs;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Tests for the scan's copy methods, such as {@link ExternalSourceExec#withAttributes(List)}, and for the columns the scan
 * expands.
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

    public void testNestedFiltersSurviveTheCopiesOfTheScan() {
        FieldAttribute id = field("id", DataType.LONG);
        ExternalSourceExec original = scan(id).withNestedFilters(List.of(nestedFilter()));

        assertEquals(original.nestedFilters(), original.withAttributes(List.of(id)).nestedFilters());
        assertEquals(original.nestedFilters(), original.withPushedLimit(5).nestedFilters());
        assertEquals(original.nestedFilters(), original.withDeferredExtraction().nestedFilters());
        assertEquals(original.nestedFilters(), original.withPruningConditions(List.of()).nestedFilters());
        assertEquals(original.nestedFilters(), original.withListingContinuation(null).nestedFilters());
        assertEquals(original.nestedFilters(), ((ExternalSourceExec) original.estimateRowSize(rowSizeState())).nestedFilters());
    }

    public void testNestedFiltersSurviveARewriteOfTheScansAttributes() {
        FieldAttribute id = field("id", DataType.LONG);
        ExternalSourceExec original = scan(id).withNestedFilters(List.of(nestedFilter()));

        ExternalSourceExec rewritten = (ExternalSourceExec) original.transformExpressionsOnly(
            Attribute.class,
            a -> a.withName("x" + a.name())
        );

        assertEquals("xid", rewritten.output().getFirst().name());
        assertEquals(original.nestedFilters(), rewritten.nestedFilters());
    }

    public void testNestedFiltersTakePartInEquality() {
        FieldAttribute id = field("id", DataType.LONG);
        NestedFilter filter = nestedFilter();

        assertNotEquals(scan(id), scan(id).withNestedFilters(List.of(filter)));
        assertEquals(scan(id).withNestedFilters(List.of(filter)), scan(id).withNestedFilters(List.of(filter)));
        assertEquals(scan(id).withNestedFilters(List.of(filter)).hashCode(), scan(id).withNestedFilters(List.of(filter)).hashCode());
    }

    public void testNodeStringNamesTheListOfANestedFilter() {
        ExternalSourceExec scan = scan(field("id", DataType.LONG)).withNestedFilters(List.of(nestedFilter()));

        assertTrue(scan.toString(), scan.toString().contains("[nested=answers]"));
    }

    public void testNodeStringNamesTheFullPathOfANestedList() {
        ExternalSourceExec scan = scan(field("id", DataType.LONG)).withNestedFilters(List.of(nestedFilterBelowItems()));

        assertTrue(scan.toString(), scan.toString().contains("[nested=items.shipments]"));
    }

    public void testRefusalToSendANestedFilterNamesTheFullPathOfItsList() {
        ExternalSourceExec scan = scan(field("id", DataType.LONG)).withNestedFilters(List.of(nestedFilterBelowItems()));

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> scan.writeTo(new BytesStreamOutput()));

        assertEquals("a scan that filters by NESTED_ANY over [items.shipments] cannot be sent to another node", e.getMessage());
    }

    /** The wire format has no slot for the filters, and a receiving node would read every row. */
    public void testScanWithANestedFilterCannotBeSentToAnotherNode() {
        ExternalSourceExec scan = scan(field("id", DataType.LONG)).withNestedFilters(List.of(nestedFilter()));

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> scan.writeTo(new BytesStreamOutput()));

        assertEquals("a scan that filters by NESTED_ANY over [answers] cannot be sent to another node", e.getMessage());
    }

    private static ExternalSourceExec scan(Attribute... output) {
        return new ExternalSourceExec(Source.EMPTY, "file:///x.parquet", "parquet", List.of(output), Map.of(), Map.of(), null, 10);
    }

    private static NestedFilter nestedFilterBelowItems() {
        Attribute ttl = new ReferenceAttribute(Source.EMPTY, "items.shipments.ttl", DataType.LONG);
        DatasetField shipments = DatasetField.list(
            "shipments",
            true,
            DatasetField.struct(DatasetField.ELEMENT_NAME, true, Map.of("ttl", DatasetField.value("ttl", DataType.LONG, true)))
        );
        DatasetNestedPredicate predicate = new DatasetNestedPredicate(
            Source.EMPTY,
            "items.shipments",
            new Equals(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            shipments,
            EsqlTestUtils.TEST_CFG
        );
        return NestedFilter.of(predicate, false);
    }

    private static NestedFilter nestedFilter() {
        Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
        DatasetNestedPredicate predicate = DatasetNestedPredicates.of(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            EsqlTestUtils.TEST_CFG
        );
        return NestedFilter.of(predicate, false);
    }

    private static EstimatesRowSize.State rowSizeState() {
        return new EstimatesRowSize.State();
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
        // The config map carries plain String values (foldOptionLiterals output).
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

    private static final DatasetField ITEMS = itemsWithQty(DataType.LONG);
    private static final DatasetField TAGS = listOfStructs("tags", "code", DataType.KEYWORD);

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
        copies.put("withExpandedColumns", e -> e.withExpandedColumns(e.expandedColumns()));
        copies.put("withNestedFilters", e -> e.withNestedFilters(e.nestedFilters()));
        return copies;
    }

    /** Every copy keeps the NESTED_ANY filters. A copy that lost them would return the rows the query excludes. */
    public void testEveryCopyKeepsTheNestedFilters() {
        ExternalSourceExec scan = scan(field("id", DataType.LONG)).withNestedFilters(List.of(nestedFilter()));
        copies().forEach((name, copy) -> assertEquals(name, scan.nestedFilters(), copy.apply(scan).nestedFilters()));
    }

    /** Every copy keeps the columns to expand. A copy that lost them would read one row per file row. */
    public void testEveryCopyKeepsTheExpandedColumns() {
        ExternalSourceExec scan = plainScan().withExpandedColumns(List.of(ITEMS));
        copies().forEach((name, copy) -> {
            List<DatasetField> copied = copy.apply(scan).expandedColumns();
            if (name.equals("withAttributes")) {
                // The copy drops the items.qty column, so the element loses qty
                assertEquals(name, List.of(ITEMS.withChildFields(path -> false)), copied);
            } else {
                assertEquals(name, List.of(ITEMS), copied);
            }
        });

        PhysicalPlan rebuilt = scan.transformPropertiesOnly(Integer.class, size -> size == null ? null : size + 1);
        assertNotSame(scan, rebuilt);
        assertEquals(List.of(ITEMS), ((ExternalSourceExec) rebuilt).expandedColumns());
    }

    /**
     * Node reflection can rebuild the scan without an element field's column. The rebuild narrows the columns to expand, as
     * {@link ExternalSourceExec#withAttributes} does, rather than fail the check that each element field has a column.
     */
    public void testRebuildThatDropsAFieldColumnNarrowsTheExpandedColumns() {
        ExternalSourceExec scan = plainScan().withExpandedColumns(List.of(ITEMS));
        List<Attribute> idOnly = List.of(scan.output().getFirst());
        PhysicalPlan rebuilt = scan.transformPropertiesOnly(Object.class, property -> scan.output().equals(property) ? idOnly : property);
        ExternalSourceExec narrowed = (ExternalSourceExec) rebuilt;
        assertEquals(idOnly, narrowed.output());
        assertEquals(List.of(ITEMS.withChildFields(path -> false)), narrowed.expandedColumns());
    }

    /**
     * Fails when a new copy method is missing from {@link #copies()}. Reflection finds only public methods, so the
     * protected {@code withEstimatedRowSize} is added by hand.
     */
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

    /** A column to expand must fit the scan's columns. For example, each element field it reads needs a column. */
    public void testExpandedColumnNeedsAColumnForEachField() {
        ExternalSourceExec idOnly = plainScan().withAttributes(List.of(field("id", DataType.LONG)));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> idOnly.withExpandedColumns(List.of(ITEMS)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] needs a column for each field it reads there"));
        e = expectThrows(IllegalStateException.class, () -> plainScan().withExpandedColumns(List.of(ITEMS.element())));
        assertEquals("a scan cannot expand [_element]: only a list of structs can be expanded", e.getMessage());

        // A list of values has no fields to read as columns
        DatasetField numbers = DatasetField.list("items", true, DatasetField.value("element", DataType.LONG, true));
        e = expectThrows(IllegalStateException.class, () -> plainScan().withExpandedColumns(List.of(numbers)));
        assertEquals("a scan cannot expand [items]: only a list of structs can be expanded", e.getMessage());
        // The scan cannot also read items itself as a column
        ExternalSourceExec withTheColumn = plainScan().withAttributes(
            List.of(field("items", DataType.UNSUPPORTED), field("items.qty", DataType.LONG))
        );
        e = expectThrows(IllegalStateException.class, () -> withTheColumn.withExpandedColumns(List.of(ITEMS)));
        assertEquals("a scan that expands [items] cannot also read it as a column", e.getMessage());

        // A declared rename maps the column amount to its name in the file, items.qty
        ExternalSourceExec renamed = plainScan().withAttributes(List.of(field("amount", DataType.LONG)))
            .withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("amount", "items.qty")));
        assertEquals(List.of(ITEMS), renamed.withExpandedColumns(List.of(ITEMS)).expandedColumns());
    }

    /**
     * Each column below a column to expand must be one of its fields. Otherwise the reader would read {@code items.s} as null,
     * or from a file column that happens to have that name.
     */
    public void testAColumnBelowTheExpandedColumnMustBeOneOfItsFields() {
        DatasetField itemsX = listOfStructs("items", "x", DataType.LONG);
        ExternalSourceExec withS = plainScan().withAttributes(List.of(field("items.x", DataType.LONG), field("items.s", DataType.LONG)));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> withS.withExpandedColumns(List.of(itemsX)));
        assertEquals("a scan that expands [items] cannot read [items.s], which is not one of the fields it reads there", e.getMessage());

        // Adding the column to a scan that already expands is refused too
        ExternalSourceExec expanding = plainScan().withAttributes(List.of(field("id", DataType.LONG), field("items.x", DataType.LONG)))
            .withExpandedColumns(List.of(itemsX));
        e = expectThrows(
            IllegalStateException.class,
            () -> expanding.withAttributes(List.of(field("items.x", DataType.LONG), field("items.s", DataType.LONG)))
        );
        assertEquals("a scan that expands [items] cannot read [items.s], which is not one of the fields it reads there", e.getMessage());
        // Dropping a column is fine, and so is adding a column that is not below items
        assertEquals(List.of(itemsX), expanding.withAttributes(List.of(field("items.x", DataType.LONG))).expandedColumns());
        assertEquals(
            List.of(itemsX),
            expanding.withAttributes(List.of(field("items.x", DataType.LONG), field("items_s", DataType.LONG))).expandedColumns()
        );

        // A declared rename gives the column s the name items.s in the file
        ExternalSourceExec renamed = plainScan().withAttributes(List.of(field("items.x", DataType.LONG), field("s", DataType.LONG)))
            .withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("s", "items.s")));
        e = expectThrows(IllegalStateException.class, () -> renamed.withExpandedColumns(List.of(itemsX)));
        assertEquals(
            "a scan that expands [items] cannot read [s], named [items.s] in the file, which is not one of the fields it reads there",
            e.getMessage()
        );
    }

    /** Every column to expand is checked, not only the first. */
    public void testEveryExpandedColumnIsChecked() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> plainScan().withExpandedColumns(List.of(ITEMS, TAGS)));
        assertThat(e.getMessage(), containsString("a scan that expands [tags] needs a column for each field it reads there"));
    }

    public void testNoColumnIsExpandedTwice() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> plainScan().withExpandedColumns(List.of(ITEMS, ITEMS)));
        assertEquals("a scan cannot expand [items] twice", e.getMessage());
    }

    /** A scan cannot expand {@code items.sub} together with {@code items}, since {@code items.sub} is inside the element. */
    public void testNoExpandedColumnIsBelowAnother() {
        // Alone, each column passes: every element field has a column, and the scan does not read the column itself
        DatasetField inner = listOfStructs("items.sub", "x", DataType.LONG);
        ExternalSourceExec scan = plainScan().withAttributes(
            List.of(field("items.qty", DataType.LONG), field("items.sub.x", DataType.LONG))
        );
        assertEquals(List.of(inner), scan.withExpandedColumns(List.of(inner)).expandedColumns());
        for (List<DatasetField> columns : List.of(List.of(ITEMS, inner), List.of(inner, ITEMS))) {
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> scan.withExpandedColumns(columns));
            assertEquals(
                columns.toString(),
                "a scan cannot expand [items.sub], which is below [items] that it also expands",
                e.getMessage()
            );
        }
        // items_total shares a prefix with items but is not below it
        DatasetField itemsTotal = listOfStructs("items_total", "x", DataType.LONG);
        ExternalSourceExec both = plainScan().withAttributes(
            List.of(field("items.qty", DataType.LONG), field("items_total.x", DataType.LONG))
        );
        assertEquals(List.of(ITEMS, itemsTotal), both.withExpandedColumns(List.of(ITEMS, itemsTotal)).expandedColumns());
    }

    /** Two unrelated columns to expand keep the order given. Each is narrowed by its own fields. */
    public void testTwoDisjointExpandedColumns() {
        ExternalSourceExec scan = plainScan().withAttributes(
            List.of(field("id", DataType.LONG), field("items.qty", DataType.LONG), field("tags.code", DataType.KEYWORD))
        );
        assertEquals(List.of(ITEMS, TAGS), scan.withExpandedColumns(List.of(ITEMS, TAGS)).expandedColumns());
        ExternalSourceExec expanding = scan.withExpandedColumns(List.of(TAGS, ITEMS));
        assertEquals(List.of(TAGS, ITEMS), expanding.expandedColumns());
        assertTrue(expanding.isBelowExpandedColumns("items.qty"));
        assertTrue(expanding.isBelowExpandedColumns("tags.code"));
        assertFalse(expanding.isBelowExpandedColumns("id"));
        assertThat(expanding.nodeString(), containsString("[expand=tags][expand=items]"));

        ExternalSourceExec withoutQty = expanding.withAttributes(List.of(field("id", DataType.LONG), field("tags.code", DataType.KEYWORD)));
        assertEquals(List.of(TAGS, ITEMS.withChildFields(path -> false)), withoutQty.expandedColumns());
        ExternalSourceExec withoutCode = expanding.withAttributes(List.of(field("items.qty", DataType.LONG)));
        assertEquals(List.of(TAGS.withChildFields(path -> false), ITEMS), withoutCode.expandedColumns());
    }

    /**
     * A column named {@code items.meta}, after a struct in the element, does not stand for {@code items.meta.code}. Nor is it
     * a field the scan can read, so a scan with that column is refused.
     */
    public void testAColumnNamedLikeAStructIsNoColumnForItsFields() {
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", DatasetField.value("code", DataType.LONG, true)));
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("meta", meta)));
        ExternalSourceExec structOnly = plainScan().withAttributes(List.of(field("items.meta", DataType.KEYWORD)));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> structOnly.withExpandedColumns(List.of(items)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] needs a column for each field it reads there"));

        ExternalSourceExec both = plainScan().withAttributes(
            List.of(field("items.meta", DataType.KEYWORD), field("items.meta.code", DataType.LONG))
        );
        e = expectThrows(IllegalStateException.class, () -> both.withExpandedColumns(List.of(items)));
        assertEquals("a scan that expands [items] cannot read [items.meta], which is not one of the fields it reads there", e.getMessage());

        ExternalSourceExec expanding = plainScan().withAttributes(List.of(field("items.meta.code", DataType.LONG)))
            .withExpandedColumns(List.of(items));
        assertEquals(List.of(items), expanding.expandedColumns());
        expectThrows(IllegalStateException.class, () -> expanding.withAttributes(List.of(field("items.meta", DataType.KEYWORD))));
    }

    /**
     * The reader reads only values from an element. So a scan refuses a column to expand that has a map or a list there, such
     * as {@code items.attrs}, whether it reads that field or a part of it, such as {@code items.attrs._key}. It refuses two
     * fields with one path too. The reader's own request, {@link ExpansionRequest#of}, refuses the same.
     */
    public void testAColumnNamedThroughAMapOrAListIsNoColumnForItsParts() {
        DatasetField attrs = DatasetField.map(
            "attrs",
            true,
            DatasetField.value("key", DataType.KEYWORD, false),
            DatasetField.value("value", DataType.LONG, true)
        );
        DatasetField sub = listOfStructs("sub", "x", DataType.LONG);
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true), "attrs", attrs, "sub", sub))
        );
        List<List<Attribute>> columnSets = List.of(
            List.of(
                field("items.qty", DataType.LONG),
                field("items.attrs", DataType.UNSUPPORTED),
                field("items.sub", DataType.UNSUPPORTED)
            ),
            List.of(
                field("items.qty", DataType.LONG),
                field("items.attrs._key", DataType.KEYWORD),
                field("items.sub._element.x", DataType.LONG)
            )
        );
        for (List<Attribute> columns : columnSets) {
            ExternalSourceExec scan = plainScan().withAttributes(columns);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> scan.withExpandedColumns(List.of(items)));
            assertEquals("a scan cannot expand [items]: [items.attrs] is a list or a map", e.getMessage());
            expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(items));
        }

        // A field named a.b beside a struct a with the field b: both have the path items.a.b
        DatasetField a = DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", DataType.LONG, true)));
        DatasetField twice = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("a", a, "a.b", DatasetField.value("a.b", DataType.LONG, true)))
        );
        ExternalSourceExec scan = plainScan().withAttributes(List.of(field("items.a.b", DataType.LONG)));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> scan.withExpandedColumns(List.of(twice)));
        assertEquals("a scan cannot expand [items]: more than one field has the path [items.a.b]", e.getMessage());
        expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(twice));
    }

    /**
     * Narrowing never turns a column that points into a struct below the element, such as {@code items.a}, into a field.
     * The copy is refused, while a copy that only drops columns is not.
     */
    public void testNarrowingByANameThatPointsIntoAStructBelowTheElement() {
        DatasetField inner = DatasetField.struct("b", true, Map.of("c", DatasetField.value("c", DataType.LONG, true)));
        DatasetField outer = DatasetField.struct("a", true, Map.of("b", inner));
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true), "a", outer))
        );
        ExternalSourceExec expanding = plainScan().withAttributes(
            List.of(field("items.qty", DataType.LONG), field("items.a.b.c", DataType.LONG))
        ).withExpandedColumns(List.of(items));
        for (String name : List.of("items.a.b.c.d", "items.a.b", "items.a")) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> expanding.withAttributes(List.of(field("items.qty", DataType.LONG), field(name, DataType.KEYWORD)))
            );
            assertEquals(
                "a scan that expands [items] cannot read [" + name + "], which is not one of the fields it reads there",
                e.getMessage()
            );
        }
        ExternalSourceExec narrowed = expanding.withAttributes(List.of(field("items.qty", DataType.LONG)));
        assertEquals(Set.of("qty"), narrowed.expandedColumns().getFirst().element().children().keySet());
    }

    public void testExpandedColumnsInEqualityAndNodeString() {
        ExternalSourceExec plain = plainScan();
        ExternalSourceExec expanding = plain.withExpandedColumns(List.of(ITEMS));
        assertNotEquals(plain, expanding);
        assertEquals(plain, plain.withExpandedColumns(List.of()));
        assertEquals(expanding, plain.withExpandedColumns(List.of(ITEMS)));
        assertEquals(expanding.hashCode(), plain.withExpandedColumns(List.of(ITEMS)).hashCode());
        assertThat(expanding.nodeString(), containsString("[expand=items]"));
        assertThat(plain.nodeString(), not(containsString("[expand=")));
        assertEquals(List.of(), plain.expandedColumns());
    }

    public void testScanWithExpandedColumnsIsNotSerialized() {
        ExternalSourceExec expanding = plainScan().withExpandedColumns(List.of(ITEMS));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> expanding.writeTo(new BytesStreamOutput()));
        assertEquals("a scan that expands [items] cannot be sent to another node", e.getMessage());
    }

    public void testIsBelowExpandedColumns() {
        ExternalSourceExec expanding = plainScan().withExpandedColumns(List.of(ITEMS));
        assertTrue(expanding.isBelowExpandedColumns("items.qty"));
        assertTrue("also when it was not requested", expanding.isBelowExpandedColumns("items.sku"));
        assertFalse(expanding.isBelowExpandedColumns("id"));
        assertFalse(expanding.isBelowExpandedColumns("items_total"));
        assertFalse("the column itself", expanding.isBelowExpandedColumns("items"));
        assertTrue(expanding.isBelowExpandedColumns("items.size.width"));
        assertFalse(plainScan().isBelowExpandedColumns("items.qty"));

        ExternalSourceExec insideStruct = plainScan().withAttributes(List.of(field("order.items.qty", DataType.LONG)))
            .withExpandedColumns(List.of(ITEMS.withName("order.items")));
        assertTrue(insideStruct.isBelowExpandedColumns("order.items.qty"));
        assertFalse(insideStruct.isBelowExpandedColumns("order.id"));
        assertFalse(insideStruct.isBelowExpandedColumns("items.qty"));
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
