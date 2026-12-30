/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.datasources.PartitionConfig.CONFIG_PARTITIONING_DETECTION;
import static org.elasticsearch.xpack.esql.datasources.PartitionConfig.CONFIG_PARTITIONING_PATH;
import static org.elasticsearch.xpack.esql.datasources.PartitionConfig.CONFIG_PARTITION_TYPES;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class PartitionConfigTests extends ESTestCase {

    public void testDefaultConfig() {
        assertEquals(PartitionConfig.Strategy.AUTO, PartitionConfig.DEFAULT.strategy());
        assertNull(PartitionConfig.DEFAULT.pathTemplate());
    }

    public void testFromEmptyConfig() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of());
        assertEquals(PartitionConfig.Strategy.AUTO, config.strategy());
        assertNull(config.pathTemplate());
    }

    public void testFromNullConfig() {
        PartitionConfig config = PartitionConfig.fromConfig(null);
        assertEquals(PartitionConfig.Strategy.AUTO, config.strategy());
        assertNull(config.pathTemplate());
    }

    public void testFromConfigWithHiveStrategy() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITIONING_DETECTION, "hive"));
        assertEquals(PartitionConfig.Strategy.HIVE, config.strategy());
        assertNull(config.pathTemplate());
    }

    public void testFromConfigWithTemplateStrategy() {
        PartitionConfig config = PartitionConfig.fromConfig(
            Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{year}/{month}")
        );
        assertEquals(PartitionConfig.Strategy.TEMPLATE, config.strategy());
        assertEquals("{year}/{month}", config.pathTemplate());
    }

    public void testFromConfigWithNoneStrategy() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITIONING_DETECTION, "none"));
        assertEquals(PartitionConfig.Strategy.NONE, config.strategy());
    }

    /**
     * A partition_path with no partition_detection stays AUTO. AUTO is "Hive first, template as a fallback", which
     * is what such a dataset resolved to before the setting reached the read path; promoting to TEMPLATE here would
     * take the Hive columns away from every one stored against a key=value layout.
     */
    public void testFromConfigAutoWithTemplateStaysAuto() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITIONING_PATH, "{year}/{month}"));
        assertEquals(PartitionConfig.Strategy.AUTO, config.strategy());
        assertEquals("{year}/{month}", config.pathTemplate());
    }

    public void testFromConfigCaseInsensitive() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITIONING_DETECTION, "HIVE"));
        assertEquals(PartitionConfig.Strategy.HIVE, config.strategy());
    }

    public void testNullStrategyThrows() {
        expectThrows(IllegalArgumentException.class, () -> new PartitionConfig(null, null));
    }

    public void testInvalidStrategyThrows() {
        expectThrows(IllegalArgumentException.class, () -> PartitionConfig.Strategy.parse("banana"));
    }

    public void testEmptyStrategyReturnsNull() {
        assertNull(PartitionConfig.Strategy.parse(""));
    }

    // -- hive_partitioning is a no-op: any value leaves the resolved strategy unchanged --

    /** hive_partitioning is ignored for every value, including the former special-case "false". */
    public void testHivePartitioningIsIgnoredForAnyValue() {
        for (Object value : List.of("false", false, "true", true, "yes", "no", 0, 1, "banana")) {
            PartitionConfig config = PartitionConfig.fromConfig(Map.of(PartitionConfig.CONFIG_PARTITIONING_HIVE, value));
            assertEquals(
                "hive_partitioning [" + value + "] must not change the strategy",
                PartitionConfig.Strategy.AUTO,
                config.strategy()
            );
        }
    }

    /** hive_partitioning alongside a partition_path no longer overrides the template: the path is preserved. */
    public void testHivePartitioningFalseDoesNotSuppressPathTemplate() {
        PartitionConfig config = PartitionConfig.fromConfig(
            Map.of(PartitionConfig.CONFIG_PARTITIONING_HIVE, "false", CONFIG_PARTITIONING_PATH, "{year}")
        );
        assertEquals(PartitionConfig.Strategy.AUTO, config.strategy());
        assertEquals("{year}", config.pathTemplate());
    }

    /** An explicit template with nothing to templatise falls back to AUTO, keeping a stored dataset's columns. */
    public void testTemplateWithoutPathFallsBackToAuto() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITIONING_DETECTION, "template"));
        assertEquals(PartitionConfig.Strategy.AUTO, config.strategy());
    }

    /** hive never reads a path template, so storing one would store a setting that does nothing. */
    public void testValidateRejectsHiveWithPartitionPath() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "hive", CONFIG_PARTITIONING_PATH, "{year}"))
        );
        assertThat(e.getMessage(), containsString(CONFIG_PARTITIONING_PATH));
        assertThat(e.getMessage(), containsString(CONFIG_PARTITIONING_DETECTION));

        // Reading stays lenient: a dataset stored before this check keeps resolving, it simply never uses the template.
        PartitionConfig stored = PartitionConfig.fromConfig(
            Map.of(CONFIG_PARTITIONING_DETECTION, "hive", CONFIG_PARTITIONING_PATH, "{year}")
        );
        assertEquals(PartitionConfig.Strategy.HIVE, stored.strategy());
        assertEquals("{year}", stored.pathTemplate());
    }

    /** auto genuinely consumes the template as its fallback detector, so it stays legal. */
    public void testValidateAllowsAutoWithPartitionPath() {
        PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "auto", CONFIG_PARTITIONING_PATH, "{year}"));
        PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_PATH, "{year}"));
    }

    /** A value stored before the setting was validated as an enum must not fail the read. */
    public void testUnparseableStoredStrategyFallsBackToAuto() {
        PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITIONING_DETECTION, "banana"));
        assertEquals(PartitionConfig.Strategy.AUTO, config.strategy());
    }

    // -- validate(): registration-time strictness --

    /** hive_partitioning is accepted with any value alongside any partition_detection — it is a no-op. */
    public void testValidateAcceptsHivePartitioningAlongsideAnyStrategy() {
        for (Object value : List.of("false", false, "true", true, "yes")) {
            PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "hive", PartitionConfig.CONFIG_PARTITIONING_HIVE, value));
            PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "none", PartitionConfig.CONFIG_PARTITIONING_HIVE, value));
            PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "auto", PartitionConfig.CONFIG_PARTITIONING_HIVE, value));
        }
    }

    public void testValidateRejectsTemplateWithoutPath() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "template"))
        );
        assertThat(e.getMessage(), containsString("needs a path template"));
    }

    public void testValidateRejectsPathAlongsideNone() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "none", CONFIG_PARTITIONING_PATH, "{year}"))
        );
        assertThat(e.getMessage(), containsString("would be ignored"));
    }

    /** hive_partitioning:false alongside a partition_path is now legal — the key is a no-op and the template is kept. */
    public void testValidateAcceptsHivePartitioningFalseAlongsidePartitionPath() {
        PartitionConfig.validate(Map.of(PartitionConfig.CONFIG_PARTITIONING_HIVE, "false", CONFIG_PARTITIONING_PATH, "{year}"));
    }

    public void testValidateAcceptsEmptyAndNullSettings() {
        PartitionConfig.validate(Map.of());
        PartitionConfig.validate(null);
    }

    public void testValidateRejectsPlaceholderlessTemplate() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "year/month"))
        );
        assertThat(e.getMessage(), containsString(CONFIG_PARTITIONING_PATH));
        assertThat(e.getMessage(), containsString("year/month"));
        assertThat(e.getMessage(), containsString("{year}/{month}"));
        assertThat(e.getMessage(), containsString(CONFIG_PARTITIONING_DETECTION));
    }

    public void testValidateRejectsPlaceholderlessPathUnderAuto() {
        expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "auto", CONFIG_PARTITIONING_PATH, "year/month"))
        );
        expectThrows(IllegalArgumentException.class, () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_PATH, "year/month")));
    }

    public void testValidateHiveContradictionBeatsPlaceholderlessPath() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "hive", CONFIG_PARTITIONING_PATH, "year/month"))
        );
        assertThat(e.getMessage(), containsString("never reads a path template"));
    }

    public void testValidateNoneContradictionBeatsPlaceholderlessPath() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "none", CONFIG_PARTITIONING_PATH, "year/month"))
        );
        assertThat(e.getMessage(), containsString("would be ignored"));
    }

    /** A stored placeholderless path must still resolve; validate is registration-only. */
    public void testFromConfigAcceptsStoredPlaceholderlessTemplate() {
        PartitionConfig stored = PartitionConfig.fromConfig(
            Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "year/month")
        );
        assertEquals(PartitionConfig.Strategy.TEMPLATE, stored.strategy());
        assertEquals("year/month", stored.pathTemplate());
    }

    public void testValidateRejectsGlobShapedLiteral() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(
                Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{year}/{month}/*.csv")
            )
        );
        assertThat(e.getMessage(), containsString(CONFIG_PARTITIONING_PATH));
        assertThat(e.getMessage(), containsString("{year}/{month}/*.csv"));
        assertThat(e.getMessage(), containsString("*.csv"));
        assertThat(e.getMessage(), containsString("directory name"));
    }

    public void testValidateRejectsGlobShapedLiteralUnderAuto() {
        expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "auto", CONFIG_PARTITIONING_PATH, "{year}/*/{month}"))
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_PATH, "{year}/{month}/*.csv"))
        );
    }

    public void testValidateAcceptsCompositeUnderTemplateAndRejectsUnderAuto() {
        for (String template : List.of(
            "dt={year}-{month}-{day}",
            "{year}/month={month}",
            "y={year}/m={month}/d={day}/h={hour}/m={minute}",
            "{year}{month}{day}{hour}{minute}"
        )) {
            PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, template));
            IllegalArgumentException autoErr = expectThrows(
                IllegalArgumentException.class,
                () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "auto", CONFIG_PARTITIONING_PATH, template))
            );
            assertThat(autoErr.getMessage(), containsString("set [partition_detection] to [template]"));
            expectThrows(IllegalArgumentException.class, () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_PATH, template)));
        }
    }

    public void testValidateRejectsInvalidCompositeTemplates() {
        // >8 placeholders in one composite segment
        IllegalArgumentException overCap = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(
                Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{a}-{b}-{c}-{d}-{e}-{f}-{g}-{h}-{i}")
            )
        );
        assertThat(overCap.getMessage(), containsString("maximum is [8]"));

        // Adjacent non-temporal placeholders
        IllegalArgumentException adj = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{region}{zone}"))
        );
        assertThat(adj.getMessage(), containsString("fixed-width temporal names"));

        // Unbalanced braces
        for (String bad : List.of("dt={year", "dt=year}", "dt={}")) {
            expectThrows(
                IllegalArgumentException.class,
                () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, bad))
            );
        }

        // Glob metacharacter inside composite literal
        IllegalArgumentException globInComposite = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(
                Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "dt=*-{year}-{month}")
            )
        );
        assertThat(globInComposite.getMessage(), containsString("glob-shaped"));

        // Cross-segment and intra-segment duplicate names
        for (String dup : List.of("{year}/dt={year}-{month}", "{year}-{year}")) {
            IllegalArgumentException dupErr = expectThrows(
                IllegalArgumentException.class,
                () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, dup))
            );
            assertThat(dupErr.getMessage(), containsString("more than once"));
        }
    }

    public void testValidateChecksDeclaredTypesAgainstCompositeColumns() {
        Map<String, Object> composite = Map.of(
            CONFIG_PARTITIONING_DETECTION,
            "template",
            CONFIG_PARTITIONING_PATH,
            "dt={year}-{month}-{day}"
        );
        PartitionConfig.validate(withTypes(composite, "year:integer, month:integer, day:integer"));
        IllegalArgumentException badType = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(withTypes(composite, "hour:integer"))
        );
        assertThat(badType.getMessage(), containsString("declares [hour], which is not a column"));
    }

    public void testValidateRejectsDuplicatePlaceholder() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(
                Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{year}/junk/{year}")
            )
        );
        assertThat(e.getMessage(), containsString(CONFIG_PARTITIONING_PATH));
        assertThat(e.getMessage(), containsString("{year}/junk/{year}"));
        assertThat(e.getMessage(), containsString("year"));
        assertThat(e.getMessage(), containsString("more than once"));
    }

    public void testValidateHiveContradictionBeatsGlobShapedPath() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "hive", CONFIG_PARTITIONING_PATH, "{year}/{month}/*.csv"))
        );
        assertThat(e.getMessage(), containsString("never reads a path template"));
    }

    public void testFromConfigAcceptsStoredGlobShapedTemplate() {
        PartitionConfig stored = PartitionConfig.fromConfig(
            Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{year}/{month}/*.csv")
        );
        assertEquals(PartitionConfig.Strategy.TEMPLATE, stored.strategy());
        assertEquals("{year}/{month}/*.csv", stored.pathTemplate());
    }

    public void testFromConfigAcceptsStoredDuplicatePlaceholder() {
        PartitionConfig stored = PartitionConfig.fromConfig(
            Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{year}/junk/{year}")
        );
        assertEquals(PartitionConfig.Strategy.TEMPLATE, stored.strategy());
        assertEquals("{year}/junk/{year}", stored.pathTemplate());
    }

    public void testDeclaredTypesParse() {
        PartitionConfig config = PartitionConfig.fromConfig(
            Map.of(CONFIG_PARTITION_TYPES, " aws-account-id:keyword, year : Integer ,a:b:long")
        );
        assertEquals(Map.of("aws-account-id", DataType.KEYWORD, "year", DataType.INTEGER, "a:b", DataType.LONG), config.declaredTypes());
        assertEquals(Map.of(), PartitionConfig.DEFAULT.declaredTypes());
    }

    /** A reserved key is declared under either spelling and keyed as the column surfaces. */
    public void testDeclaredTypesKeyReservedNamesAsSurfaced() {
        for (String name : List.of("_index", "_partition._index")) {
            PartitionConfig config = PartitionConfig.fromConfig(Map.of(CONFIG_PARTITION_TYPES, name + ":keyword"));
            assertEquals(Map.of("_partition._index", DataType.KEYWORD), config.declaredTypes());
        }
    }

    public void testValidateRejectsUnusableDeclaredTypes() {
        Map<Object, String> bad = Map.of(
            "year",
            "must be [name:type]",
            ":keyword",
            "must be [name:type]",
            "year:date",
            "with a type among [keyword, integer, long, double, boolean]",
            "year:int",
            "must be [name:type]",
            // Held sign-flip encoded, which a partition_spec hint on the same key is not: pruning would drop matches.
            "year:unsigned_long",
            "with a type among",
            "year:integer,year:long",
            "declares [year] more than once",
            " , ",
            "declares no column",
            Map.of("year", "integer"),
            "must be a string"
        );
        for (Map.Entry<Object, String> e : bad.entrySet()) {
            Map<String, Object> config = Map.of(CONFIG_PARTITION_TYPES, e.getKey());
            assertThat(
                expectThrows(IllegalArgumentException.class, () -> PartitionConfig.validate(config)).getMessage(),
                containsString(e.getValue())
            );
            // The read path never throws on a stored value: it declares nothing and says why.
            assertEquals(Map.of(), PartitionConfig.fromConfig(config).declaredTypes());
            List<String> notices = new ArrayList<>();
            PartitionConfig.emitTypesNotices(config, Set.of("year"), notices::add);
            assertThat(notices.toString(), containsString(e.getValue()));
        }
    }

    public void testValidateRejectsDeclaredTypesWithoutDetection() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(Map.of(CONFIG_PARTITIONING_DETECTION, "none", CONFIG_PARTITION_TYPES, "year:integer"))
        );
        assertThat(e.getMessage(), containsString("partition detection is disabled"));
    }

    public void testValidateChecksDeclaredTypesAgainstTemplateColumns() {
        Map<String, Object> template = Map.of(CONFIG_PARTITIONING_DETECTION, "template", CONFIG_PARTITIONING_PATH, "{_index}/{year}");
        PartitionConfig.validate(withTypes(template, "year:keyword, _index:keyword"));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.validate(withTypes(template, "month:keyword"))
        );
        assertThat(e.getMessage(), containsString("declares [month], which is not a column of [partition_path]"));
        // AUTO detects hive first, whose keys only the paths know.
        PartitionConfig.validate(withTypes(Map.of(CONFIG_PARTITIONING_PATH, "{year}"), "month:keyword"));
    }

    public void testNoticeForDeclaredNameThatIsNotAPartitionColumn() {
        Map<String, Object> config = Map.of(CONFIG_PARTITION_TYPES, "year:integer, acount:keyword");
        List<String> notices = new ArrayList<>();
        PartitionConfig.emitTypesNotices(config, Set.of("year", "account"), notices::add);
        assertEquals(List.of("[partition_types] declares [acount], which is not a partition column; ignored"), notices);
        // Nothing was listed, so nothing is known about the columns.
        PartitionConfig.emitTypesNotices(config, null, WarningSinks.FAILING);
        PartitionConfig.emitTypesNotices(Map.of(), Set.of(), WarningSinks.FAILING);
    }

    /** Hive keys are known only from the listing, so a name that was not detected fails the query instead of inferring. */
    public void testExplicitHiveDeclaredNameThatIsNotDetectedFailsTheQuery() {
        Map<String, Object> config = Map.of(
            CONFIG_PARTITIONING_DETECTION,
            "hive",
            CONFIG_PARTITION_TYPES,
            "year:integer, yaer:keyword, moth:integer"
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.emitTypesNotices(config, Set.of("year"), WarningSinks.FAILING)
        );
        assertThat(e.getMessage(), containsString("[yaer]"));
        assertThat(e.getMessage(), containsString("[moth]"));
        assertThat(e.getMessage(), not(containsString("[year]")));
        // A detected name, and a listing that saw nothing, do not fail.
        PartitionConfig.emitTypesNotices(
            Map.of(CONFIG_PARTITIONING_DETECTION, "hive", CONFIG_PARTITION_TYPES, "year:integer"),
            Set.of("year"),
            WarningSinks.FAILING
        );
        PartitionConfig.emitTypesNotices(config, null, WarningSinks.FAILING);
    }

    private static Map<String, Object> withTypes(Map<String, Object> config, String types) {
        Map<String, Object> withTypes = new HashMap<>(config);
        withTypes.put(CONFIG_PARTITION_TYPES, types);
        return withTypes;
    }

    public void testSampleSizeDefaultsWhenAbsent() {
        assertEquals(PartitionConfig.DEFAULT_PARTITION_SAMPLE_SIZE, PartitionConfig.sampleSize(null));
        assertEquals(PartitionConfig.DEFAULT_PARTITION_SAMPLE_SIZE, PartitionConfig.sampleSize(Map.of()));
    }

    public void testSampleSizeAcceptsItsBounds() {
        assertEquals(1, PartitionConfig.sampleSize(Map.of(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 1)));
        assertEquals(10_000_000, PartitionConfig.sampleSize(Map.of(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 10_000_000)));
        assertEquals(500, PartitionConfig.sampleSize(Map.of(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, " 500 ")));
    }

    public void testSampleSizeRejectsValuesOutsideItsRange() {
        for (Object bad : List.of(0, -1, 10_000_001)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> PartitionConfig.sampleSize(Map.of(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, bad))
            );
            assertThat(e.getMessage(), containsString("must be between 1 and 10000000"));
        }
    }

    public void testSampleSizeRejectsANonInteger() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> PartitionConfig.sampleSize(Map.of(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, "many"))
        );
        assertThat(e.getMessage(), containsString("must be a positive integer, got [many]"));
    }
}
