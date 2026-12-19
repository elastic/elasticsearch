/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;

import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.externalResolutionFor;

/**
 * The plan a node makes of {@code NESTED_EXPAND} over a Parquet dataset. Only the local physical plan is recorded: it is the
 * only stage where the expansion has moved into the scan, which prints it as {@code [expand=items]}.
 * <p>
 * Several tests come in pairs, the same query without and with the expansion, so a pushdown the expansion loses shows as a
 * difference between the two files.
 * <p>
 * The local plan is made without a reader registry, so no filter reaches a scan here. Pushed filters are checked in
 * {@code PushNestedExpandToExternalSourceTests}, which has one.
 */
public class DatasetNestedExpandGoldenTests extends GoldenTestCase {

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public DatasetNestedExpandGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.LOCAL_PHYSICAL_OPTIMIZATION);

    /** Older nodes refuse the expansion of a dataset in the analyzer. */
    private static final String SINCE = "esql_dataset_nested_expand";

    private static final String RESOURCE = "s3://bucket/orders.parquet";
    private static final String RESOURCE_RENAMED = "s3://bucket/orders_renamed.parquet";

    public void testLimitWithoutExpansion() {
        run("FROM ds | LIMIT 5");
    }

    public void testLimitAfterExpansion() {
        run("FROM ds | NESTED_EXPAND items | LIMIT 5");
    }

    public void testParentFilterWithoutExpansion() {
        run("FROM ds | WHERE id == \"1\" | KEEP id");
    }

    public void testParentFilterAfterExpansion() {
        run("FROM ds | NESTED_EXPAND items | WHERE id == \"1\" | KEEP id, items.sku");
    }

    public void testChildFilter() {
        run("FROM ds | NESTED_EXPAND items | WHERE items.qty > 1");
    }

    public void testParentAndChildFilter() {
        run("FROM ds | NESTED_EXPAND items | WHERE id == \"1\" AND items.qty > 1");
    }

    public void testParentOrChildFilter() {
        run("FROM ds | NESTED_EXPAND items | WHERE id == \"1\" OR items.qty > 1");
    }

    public void testCountWithoutExpansion() {
        run("FROM ds | STATS c = COUNT(*)");
    }

    public void testCountAfterExpansion() {
        run("FROM ds | NESTED_EXPAND items | STATS c = COUNT(*)");
    }

    public void testParentMinMaxWithoutExpansion() {
        run("FROM ds | STATS mn = MIN(id), mx = MAX(id)");
    }

    public void testParentMinMaxAfterExpansion() {
        run("FROM ds | NESTED_EXPAND items | STATS mn = MIN(id), mx = MAX(id)");
    }

    public void testTopNWithoutExpansion() {
        run("FROM ds | SORT id | LIMIT 3");
    }

    public void testTopNAfterExpansion() {
        run("FROM ds | NESTED_EXPAND items | SORT id | LIMIT 3");
    }

    public void testTopNOnChild() {
        run("FROM ds | NESTED_EXPAND items | SORT items.qty DESC | LIMIT 3");
    }

    public void testGroupedTopNWithoutExpansion() {
        run("FROM ds | STATS c = COUNT(*) BY id | SORT id | LIMIT 2");
    }

    public void testGroupedTopNAfterExpansion() {
        run("FROM ds | NESTED_EXPAND items | STATS c = COUNT(*) BY id | SORT id | LIMIT 2");
    }

    public void testRenamedList() {
        run("FROM ds | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku");
    }

    /** {@code line_items} is the declared name of the file column {@code items}. */
    public void testDeclaredPathRename() {
        run("FROM ds_renamed | NESTED_EXPAND line_items | KEEP line_items.qty");
    }

    public void testListChild() {
        run("FROM ds | NESTED_EXPAND items | KEEP id, items.tags");
    }

    public void testLimitBeforeAndAfter() {
        run("FROM ds | LIMIT 10 | NESTED_EXPAND items | LIMIT 5");
    }

    public void testChildFilterThenLimit() {
        run("FROM ds | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 5");
    }

    public void testSumOfChildByParent() {
        run("FROM ds | NESTED_EXPAND items | STATS s = SUM(items.qty) BY id");
    }

    public void testKeepOnlyChild() {
        run("FROM ds | NESTED_EXPAND items | KEEP items.sku");
    }

    public void testEvalBeforeExpansion() {
        run("FROM ds | EVAL x = CONCAT(id, \"-\") | NESTED_EXPAND items | KEEP x, items.sku");
    }

    public void testForkOfTwoExpansions() {
        run("FROM ds | FORK (NESTED_EXPAND items | KEEP id, items.qty) (NESTED_EXPAND events | KEEP id, events.start)");
    }

    private void run(String query) {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        builder(query).stages(STAGES).since(SINCE).datasetMetadata(metadata()).externalSourceResolution(resolution()).run();
    }

    private static ProjectMetadata metadata() {
        DataSource dataSource = new DataSource("orders_source", "test", null, Map.of());
        Dataset ds = new Dataset("ds", new DataSourceReference("orders_source"), RESOURCE, null, Map.of());
        Dataset renamed = new Dataset("ds_renamed", new DataSourceReference("orders_source"), RESOURCE_RENAMED, null, Map.of());
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("orders_source", dataSource)))
            .datasets(Map.of("ds", ds, "ds_renamed", renamed))
            .build();
    }

    private static ExternalSourceResolution resolution() {
        return externalResolutionFor(
            metadata(),
            Map.of(
                RESOURCE,
                new ExternalSourceResolution.ResolvedSource(schema(RESOURCE, "items"), FileList.UNRESOLVED, Map.of()),
                RESOURCE_RENAMED,
                new ExternalSourceResolution.ResolvedSource(
                    schema(RESOURCE_RENAMED, "line_items"),
                    FileList.UNRESOLVED,
                    Map.of(),
                    DeclaredReadSpec.of(Map.of("line_items", "items"))
                )
            )
        );
    }

    /**
     * {@code id}, {@code name}, a list of structs {@code itemsName} with {@code sku}, {@code qty} and a list {@code tags},
     * and a list of structs {@code events} with {@code start}.
     */
    private static ExternalSourceMetadata schema(String resource, String itemsName) {
        List<DatasetField> schema = List.of(
            DatasetField.value("id", DataType.KEYWORD, true),
            DatasetField.value("name", DataType.KEYWORD, true),
            DatasetField.list(
                itemsName,
                true,
                struct(
                    DatasetField.value("sku", DataType.KEYWORD, true),
                    DatasetField.value("qty", DataType.LONG, true),
                    DatasetField.list("tags", true, DatasetField.value("e", DataType.KEYWORD, true))
                )
            ),
            DatasetField.list("events", true, struct(DatasetField.value("start", DataType.LONG, true)))
        );
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return resource;
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        };
    }

    private static DatasetField struct(DatasetField... fields) {
        Map<String, DatasetField> byName = new LinkedHashMap<>();
        for (DatasetField field : fields) {
            byName.put(field.name(), field);
        }
        return DatasetField.struct("e", true, byName);
    }
}
