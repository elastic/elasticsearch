/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumns;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.PagedStatsFoldSpec;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;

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
        copies.put("withoutPagedListing", ExternalSourceExec::withoutPagedListing);
        copies.put("withPushedFilter", e -> e.withPushedFilter(null));
        copies.put(
            "withPushedFilterAndExpressions",
            e -> e.withPushedFilterAndExpressions("filter", List.of(new IsNotNull(Source.EMPTY, field("id", DataType.LONG))))
        );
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
        return copies;
    }

    /** Every copy keeps the columns to expand. A copy that lost them would read one row per file row. */
    public void testEveryCopyKeepsTheExpandedColumns() {
        ExternalSourceExec scan = plainScan().withExpandedColumns(List.of(ITEMS));
        copies().forEach((name, copy) -> {
            if (name.equals("withDeferredExtraction")) {
                // Refused only because the copy kept the columns to expand
                IllegalStateException e = expectThrows(IllegalStateException.class, () -> copy.apply(scan));
                assertEquals("a scan that expands [items] cannot read a column late", e.getMessage());
                return;
            }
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

    /**
     * Verifies every copy method in {@link #copies()} preserves both {@code #170901} fields
     * ({@code matchInitialPage}, {@code listingContinuation} with {@code pagedStatsFoldSpec}) and
     * {@code #170874} fields ({@code pagedListing}, {@code pruningConditions}),
     * except for the field(s) each copy intentionally updates or clears. The scan expands nothing: a scan that expands
     * cannot answer from file statistics, so {@link #testEveryCopyKeepsTheExpandedColumns} covers {@code expandedColumns}.
     */
    public void testEveryCopyPreservesPagedListingAndMatchInitialPageFields() {
        FieldAttribute idAttr = field("id", DataType.LONG);
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "s3://bucket/file.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        PagedStatsFoldSpec statsFoldSpec = new PagedStatsFoldSpec(
            List.of(new Count(Source.EMPTY, idAttr)),
            List.of(DataType.LONG),
            true,
            Set.of(),
            AttributeSet.of(idAttr)
        );
        ListingContinuation continuation = new ListingContinuation(seed, new ListingResume("tok-1", 1, 1)).withPagedStatsFoldSpec(
            statsFoldSpec
        );
        LocalSupplier initialPage = EmptyLocalSupplier.EMPTY;
        ExternalSourceExec scan = plainScan().withMatchInitialPage(initialPage)
            .withListingContinuation(continuation)
            .withPagedListing(true)
            .withPruningConditions(List.of(Literal.FALSE));

        ExternalSourceExec plain = plainScan();
        assertSame(scan, scan.withPagedListing(false));
        assertSame(plain, plain.withoutPagedListing());

        copies().forEach((name, copy) -> {
            ExternalSourceExec copied = copy.apply(scan);
            if (name.equals("withMatchInitialPage")) {
                assertNull(name, copied.matchInitialPage());
            } else {
                assertSame(name, initialPage, copied.matchInitialPage());
            }
            if (name.equals("withListingContinuation")) {
                assertNull(name, copied.listingContinuation());
                assertTrue(name, copied.pagedListing());
            } else if (name.equals("withoutPagedListing")) {
                assertNull(name, copied.listingContinuation());
                assertFalse(name, copied.pagedListing());
            } else {
                assertSame(name, continuation, copied.listingContinuation());
                assertEquals(name, statsFoldSpec, copied.listingContinuation().pagedStatsFoldSpec());
                assertTrue(name, copied.pagedListing());
            }
            if (name.equals("withPruningConditions")) {
                assertEquals(name, List.of(Literal.FALSE, Literal.TRUE), copied.pruningConditionsHolder().conditions());
            } else {
                assertEquals(name, List.of(Literal.FALSE), copied.pruningConditionsHolder().conditions());
            }
        });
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
        assertTrue(expanding.isExpandedColumnOrBelow("items.qty"));
        assertTrue(expanding.isExpandedColumnOrBelow("tags.code"));
        assertFalse(expanding.isExpandedColumnOrBelow("id"));
        assertThat(expanding.nodeString(), containsString("[expand=tags][expand=items]"));

        ExternalSourceExec withoutQty = expanding.withAttributes(List.of(field("id", DataType.LONG), field("tags.code", DataType.KEYWORD)));
        assertEquals(List.of(TAGS, ITEMS.withChildFields(path -> false)), withoutQty.expandedColumns());
        ExternalSourceExec withoutCode = expanding.withAttributes(List.of(field("items.qty", DataType.LONG)));
        assertEquals(List.of(TAGS.withChildFields(path -> false), ITEMS), withoutCode.expandedColumns());

        Expression onCode = new IsNotNull(Source.EMPTY, field("tags.code", DataType.KEYWORD));
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> expanding.withPushedFilterAndExpressions("filter", List.of(onCode))
        );
        assertThat(e.getMessage(), containsString("a scan that expands [tags, items] cannot give the reader the filter"));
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

    /**
     * A scan refuses a planner mistake that moves an expansion where it cannot apply. One is a filter on the column to expand
     * or on an element field, such as {@code items} or {@code items.qty}, given to the reader. Another is a filter given
     * without its expressions, whose columns cannot be checked. Another is an answer from file statistics, through a page or
     * through the paged fold. The last is a column read late.
     */
    public void testExpandedColumnsRefuseWhatWasPushedBefore() {
        Expression onQty = new IsNotNull(Source.EMPTY, field("items.qty", DataType.LONG));
        Expression onId = new IsNotNull(Source.EMPTY, field("id", DataType.LONG));
        ExternalSourceExec filtered = plainScan().withPushedFilterAndExpressions("filter", List.of(onId, onQty));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> filtered.withExpandedColumns(List.of(ITEMS)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] cannot give the reader the filter"));
        ExternalSourceExec expanding = plainScan().withExpandedColumns(List.of(ITEMS));
        e = expectThrows(IllegalStateException.class, () -> expanding.withPushedFilterAndExpressions("filter", List.of(onQty)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] cannot give the reader the filter"));
        // A filter on a file column, such as id, still goes to the reader
        assertEquals(List.of(ITEMS), expanding.withPushedFilterAndExpressions("filter", List.of(onId)).expandedColumns());

        // A filter on the column to expand itself, also under another name, is refused in either order
        Expression onItems = new IsNotNull(Source.EMPTY, field("items", DataType.UNSUPPORTED));
        Expression onBasket = new IsNotNull(Source.EMPTY, field("basket", DataType.UNSUPPORTED));
        e = expectThrows(IllegalStateException.class, () -> expanding.withPushedFilterAndExpressions("filter", List.of(onItems)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] cannot give the reader the filter"));
        ExternalSourceExec onItemsFiltered = plainScan().withPushedFilterAndExpressions("filter", List.of(onItems));
        e = expectThrows(IllegalStateException.class, () -> onItemsFiltered.withExpandedColumns(List.of(ITEMS)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] cannot give the reader the filter"));
        ExternalSourceExec renamed = expanding.withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("basket", "items")));
        e = expectThrows(IllegalStateException.class, () -> renamed.withPushedFilterAndExpressions("filter", List.of(onBasket)));
        assertThat(e.getMessage(), containsString("a scan that expands [items] cannot give the reader the filter"));

        // A filter without its expressions cannot be checked, so it is refused in either order
        e = expectThrows(IllegalStateException.class, () -> expanding.withPushedFilterAndExpressions("filter", List.of()));
        assertEquals("a scan that expands [items] cannot give the reader a filter without its expressions", e.getMessage());
        e = expectThrows(IllegalStateException.class, () -> expanding.withPushedFilter("filter"));
        assertEquals("a scan that expands [items] cannot give the reader a filter without its expressions", e.getMessage());
        ExternalSourceExec untracked = plainScan().withPushedFilter("filter");
        e = expectThrows(IllegalStateException.class, () -> untracked.withExpandedColumns(List.of(ITEMS)));
        assertEquals("a scan that expands [items] cannot give the reader a filter without its expressions", e.getMessage());

        ExternalSourceExec folded = plainScan().withMatchInitialPage(LocalSupplier.of(new Page(0)));
        e = expectThrows(IllegalStateException.class, () -> folded.withExpandedColumns(List.of(ITEMS)));
        assertEquals("a scan that expands [items] cannot answer from file statistics", e.getMessage());
        ExternalSourceExec pagedFold = plainScan().withListingContinuation(pagedStatsFold());
        e = expectThrows(IllegalStateException.class, () -> pagedFold.withExpandedColumns(List.of(ITEMS)));
        assertEquals("a scan that expands [items] cannot answer from file statistics", e.getMessage());
        e = expectThrows(IllegalStateException.class, () -> expanding.withListingContinuation(pagedStatsFold()));
        assertEquals("a scan that expands [items] cannot answer from file statistics", e.getMessage());

        ExternalSourceExec deferred = plainScan().withDeferredExtraction();
        e = expectThrows(IllegalStateException.class, () -> deferred.withExpandedColumns(List.of(ITEMS)));
        assertEquals("a scan that expands [items] cannot read a column late", e.getMessage());
        e = expectThrows(IllegalStateException.class, expanding::withDeferredExtraction);
        assertEquals("a scan that expands [items] cannot read a column late", e.getMessage());
    }

    /** Replacing a filter drops the expressions of the one it replaces, which no longer describe what the reader gets. */
    public void testReplacingTheFilterDropsItsExpressions() {
        Expression onId = new IsNotNull(Source.EMPTY, field("id", DataType.LONG));
        ExternalSourceExec filtered = plainScan().withPushedFilterAndExpressions("filter on id", List.of(onId));
        ExternalSourceExec replaced = filtered.withPushedFilter("another filter");
        assertEquals("another filter", replaced.pushedFilter());
        assertEquals(List.of(), replaced.pushedExpressions());

        ExternalSourceExec expanding = filtered.withExpandedColumns(List.of(ITEMS));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> expanding.withPushedFilter("on items.qty"));
        assertEquals("a scan that expands [items] cannot give the reader a filter without its expressions", e.getMessage());
    }

    /** A continuation whose splits are answered from footer statistics, as for {@code STATS COUNT(*)}. */
    private static ListingContinuation pagedStatsFold() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "s3://bucket/*.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        PagedStatsFoldSpec foldSpec = new PagedStatsFoldSpec(
            List.of(new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*"))),
            List.of(DataType.LONG),
            true,
            Set.of(),
            AttributeSet.EMPTY
        );
        return new ListingContinuation(seed, new ListingResume("token", 1, 1)).withPagedStatsFoldSpec(foldSpec);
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

    /** The scan's rows are elements exactly when it expands a column. */
    public void testRowsAreElementsWhenTheScanExpands() {
        ExternalSourceExec plain = plainScan();
        assertFalse(plain.rowsAreElements());
        assertTrue(plain.withExpandedColumns(List.of(ITEMS)).rowsAreElements());
        assertFalse(plain.withExpandedColumns(List.of(ITEMS)).withExpandedColumns(List.of()).rowsAreElements());
    }

    public void testScanWithExpandedColumnsIsNotSerialized() {
        ExternalSourceExec expanding = plainScan().withExpandedColumns(List.of(ITEMS));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> expanding.writeTo(new BytesStreamOutput()));
        assertEquals("a scan that expands [items] cannot be sent to another node", e.getMessage());
    }

    /** Only a name below a column to expand is below it; the column itself is not. */
    public void testIsBelowLeavesOutTheColumnItself() {
        assertTrue(ExpandedColumns.isBelow(List.of(ITEMS), "items.qty", Map.of()));
        assertFalse(ExpandedColumns.isBelow(List.of(ITEMS), "items", Map.of()));
        assertFalse(ExpandedColumns.isBelow(List.of(ITEMS), "items_total", Map.of()));
        assertTrue("by its name in the file", ExpandedColumns.isBelow(List.of(ITEMS), "basket.qty", Map.of("basket.qty", "items.qty")));
    }

    public void testIsExpandedColumnOrBelow() {
        ExternalSourceExec expanding = plainScan().withExpandedColumns(List.of(ITEMS));
        assertTrue(expanding.isExpandedColumnOrBelow("items.qty"));
        assertTrue("also when it was not requested", expanding.isExpandedColumnOrBelow("items.sku"));
        assertFalse(expanding.isExpandedColumnOrBelow("id"));
        assertFalse(expanding.isExpandedColumnOrBelow("items_total"));
        assertTrue("the column itself", expanding.isExpandedColumnOrBelow("items"));
        assertTrue(expanding.isExpandedColumnOrBelow("items.size.width"));
        assertFalse(plainScan().isExpandedColumnOrBelow("items.qty"));

        ExternalSourceExec insideStruct = plainScan().withAttributes(List.of(field("order.items.qty", DataType.LONG)))
            .withExpandedColumns(List.of(ITEMS.withName("order.items")));
        assertTrue(insideStruct.isExpandedColumnOrBelow("order.items.qty"));
        assertTrue(insideStruct.isExpandedColumnOrBelow("order.items"));
        assertFalse(insideStruct.isExpandedColumnOrBelow("order"));
        assertFalse(insideStruct.isExpandedColumnOrBelow("order.id"));
        assertFalse(insideStruct.isExpandedColumnOrBelow("items.qty"));
    }

    /** An element field's column has the field's type. */
    public void testElementColumnsHaveTheFieldsType() {
        ExternalSourceExec wrongType = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/file.parquet",
            "parquet",
            List.of(field("id", DataType.LONG), field("items.qty", DataType.KEYWORD)),
            Map.of(),
            Map.of(),
            10
        );
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> wrongType.withExpandedColumns(List.of(ITEMS)));
        assertEquals("a scan that expands [items] cannot read [items.qty] as [keyword], the field is [long]", e.getMessage());
        // With the field's type it is accepted
        assertEquals(List.of(ITEMS), plainScan().withExpandedColumns(List.of(ITEMS)).expandedColumns());
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
