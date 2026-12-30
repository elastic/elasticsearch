/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier.appliesTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

public class DocsV3SupportTests extends ESTestCase {
    private static DocsV3Support docs = DocsV3Support.forFunctions("test", DocsV3SupportTests.class, null);
    private static final String ESQL = "/reference/query-languages/esql";

    /**
     * Functions have their own individual pages, so section titles are H2 headings.
     */
    public void testFormatSectionTitleForFunctions() {
        assertThat(docs.formatSectionTitle("Supported types"), equalTo("## Supported types\n\n"));
        assertThat(docs.formatSectionTitle("Examples"), equalTo("## Examples\n\n"));
    }

    /**
     * Operator snippets are included inside H3 sections, so section titles are bold text
     * to avoid breaking the heading hierarchy on operators.md.
     */
    public void testFormatSectionTitleForOperators() {
        var opDocs = new DocsV3Support.OperatorsDocsSupport("add", DocsV3SupportTests.class, null, Set::of, null);
        assertThat(opDocs.formatSectionTitle("Supported types"), equalTo("**Supported types**\n\n"));
        assertThat(opDocs.formatSectionTitle("Examples"), equalTo("**Examples**\n\n"));
    }

    public void testSignatureStartsWithFirstParamWhenAllParamsAreOptional() {
        List<EsqlFunctionRegistry.ArgSignature> args = List.of(
            new EsqlFunctionRegistry.ArgSignature("field", new String[] { "keyword" }, "", true, false),
            new EsqlFunctionRegistry.ArgSignature("bucket", new String[] { "double_range" }, "", true, false)
        );
        DocsV3Support.TypeSignature signature = new DocsV3Support.TypeSignature(
            List.of(new DocsV3Support.Param(DataType.KEYWORD, List.of())),
            DataType.LONG
        );

        assertThat(DocsV3Support.getFirstParametersIndexForSignature(args, signature), equalTo(0));
    }

    public void testFunctionLink() {
        String text = "The value that is greater than half of all values and less than half of all values, "
            + "also known as the 50% <<esql-percentile>>.";
        String expected = "The value that is greater than half of all values and less than half of all values, also known as the 50% "
            + "[`PERCENTILE`]("
            + ESQL
            + "/functions-operators/aggregation-functions/percentile.md).";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testFunctionHeaderLink() {
        String text = "Combine `BUCKET` with an <<esql-aggregation-functions,aggregation>> to create";
        String expected = "Combine `BUCKET` with an [aggregation](" + ESQL + "/functions-operators/aggregation-functions.md) to create";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testSpatialFunctionLink() {
        String text = "This is the inverse of the <<esql-st_disjoint,ST_DISJOINT>> function";
        String expected = "This is the inverse of the [ST_DISJOINT]("
            + ESQL
            + "/functions-operators/spatial-functions/st_disjoint.md) function";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testStringFunctionLink() {
        String text = "a known order like <<esql-split>>.";
        String expected = "a known order like [`SPLIT`](" + ESQL + "/functions-operators/string-functions/split.md).";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testOperatorLink() {
        String text = "If you need floating point division, <<esql-cast-operator>> one of the arguments to a `DOUBLE`.";
        String expected = """
            If you need floating point division,
            [`Cast (::)`](ESQL/functions-operators/operators.md#esql-cast-operator)
            one of the arguments to a `DOUBLE`.""".replaceAll("ESQL", ESQL).replaceAll("\n", " ");
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testCommandLink() {
        String text = "use a <<esql-where>> command to remove rows";
        String expected = "use a [`WHERE`](" + ESQL + "/commands/processing-commands.md#esql-where) command to remove rows";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testStatsCommandLink() {
        String text = "Combine `DATE_TRUNC` with <<esql-stats-by>>";
        String expected = "Combine `DATE_TRUNC` with [`STATS`](" + ESQL + "/commands/processing-commands.md#esql-stats-by)";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testFunctionAndHeaderLinks() {
        String text = "Like <<esql-percentile>>, `MEDIAN` is <<esql-percentile-approximate,usually approximate>>.";
        String expected = "Like [`PERCENTILE`]("
            + ESQL
            + "/functions-operators/aggregation-functions/percentile.md), "
            + "`MEDIAN` is [usually approximate]("
            + ESQL
            + "/functions-operators/aggregation-functions/percentile.md#esql-percentile-approximate).";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testWikipediaMacro() {
        String text = "Returns the {wikipedia}/Inverse_trigonometric_functions[arccosine] of `n` as an angle, expressed in radians.";
        String expected = "Returns the [arccosine](https://en.wikipedia.org/wiki/Inverse_trigonometric_functions) "
            + "of `n` as an angle, expressed in radians.";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testWikipediaMacro2() {
        String text = "This builds on the three-valued logic ({wikipedia}/Three-valued_logic[3VL]) of the language.";
        String expected =
            "This builds on the three-valued logic ([3VL](https://en.wikipedia.org/wiki/Three-valued_logic)) of the language.";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testJavadocMacro() {
        String text = "This is a noop for `long` (including unsigned) and `integer`.\n"
            + "For `double` this picks the closest `double` value to the integer similar to\n"
            + "{javadoc}/java.base/java/lang/Math.html#ceil(double)[Math.ceil].";
        String expected = "This is a noop for `long` (including unsigned) and `integer`.\n"
            + "For `double` this picks the closest `double` value to the integer similar to\n"
            + "[Math.ceil](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/lang/Math.html#ceil(double)).";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testJavadoc8Macro() {
        String text = "Refer to {javadoc8}/java/time/temporal/ChronoField.html[java.time.temporal.ChronoField]";
        String expected =
            "Refer to [java.time.temporal.ChronoField](https://docs.oracle.com/javase/8/docs/api/java/time/temporal/ChronoField.html)";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testJavadoc8MacroLongText() {
        String text = """
            Part of the date to extract.\n
            Can be: `aligned_day_of_week_in_month`, `aligned_day_of_week_in_year`, `aligned_week_of_month`, `aligned_week_of_year`,
            `ampm_of_day`, `clock_hour_of_ampm`, `clock_hour_of_day`, `day_of_month`, `day_of_week`, `day_of_year`, `epoch_day`,
            `era`, `hour_of_ampm`, `hour_of_day`, `instant_seconds`, `micro_of_day`, `micro_of_second`, `milli_of_day`,
            `milli_of_second`, `minute_of_day`, `minute_of_hour`, `month_of_year`, `nano_of_day`, `nano_of_second`,
            `offset_seconds`, `proleptic_month`, `second_of_day`, `second_of_minute`, `year`, or `year_of_era`.
            Refer to {javadoc8}/java/time/temporal/ChronoField.html[java.time.temporal.ChronoField]
            for a description of these values.\n
            If `null`, the function returns `null`.""";
        String expected = """
            Part of the date to extract.\n
            Can be: `aligned_day_of_week_in_month`, `aligned_day_of_week_in_year`, `aligned_week_of_month`, `aligned_week_of_year`,
            `ampm_of_day`, `clock_hour_of_ampm`, `clock_hour_of_day`, `day_of_month`, `day_of_week`, `day_of_year`, `epoch_day`,
            `era`, `hour_of_ampm`, `hour_of_day`, `instant_seconds`, `micro_of_day`, `micro_of_second`, `milli_of_day`,
            `milli_of_second`, `minute_of_day`, `minute_of_hour`, `month_of_year`, `nano_of_day`, `nano_of_second`,
            `offset_seconds`, `proleptic_month`, `second_of_day`, `second_of_minute`, `year`, or `year_of_era`.
            Refer to [java.time.temporal.ChronoField](https://docs.oracle.com/javase/8/docs/api/java/time/temporal/ChronoField.html)
            for a description of these values.\n
            If `null`, the function returns `null`.""";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testExampleLoadMacro() {
        String text = "<<load-esql-example, file=string tag=rlikeEscapingSingleQuotes>>";
        String expected = """
            ```esql
            ROW message = "foo ( bar"
            | WHERE message RLIKE "foo \\\\( bar"
            ```
            """;
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testKnownRootEsqlFiles() {
        String text = """
            The order that <<esql-multivalued-fields, multivalued fields>>
            are read from underlying storage is not guaranteed""";
        String expected = """
            The order that [multivalued fields](/reference/query-languages/esql/esql-multivalued-fields.md)
            are read from underlying storage is not guaranteed""";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testKnownRootWithTag() {
        String text = """
            Match can use <<esql-function-named-params,function named parameters>>
            to specify additional options for the match query.""";
        String expected = """
            Match can use [function named parameters](/reference/query-languages/esql/esql-syntax.md#esql-function-named-params)
            to specify additional options for the match query.""";
        assertThat(docs.replaceLinks(text), equalTo(expected));
    }

    public void testRenderingExampleRaw() throws IOException {
        String expectedExample = """
            ROW wkt = "POINT(42.97109630194 14.7552534413725)"
            | EVAL pt = TO_GEOPOINT(wkt)""";
        String example = docs.loadExample("spatial.csv-spec", "to_geopoint-str");
        assertThat(example, equalTo(expectedExample));
    }

    public void testRenderingExampleResultRaw() throws IOException {
        String expectedResults = """
            | wkt:keyword | pt:geo_point |
            | --- | --- |
            | "POINT(42.97109630194 14.7552534413725)" | POINT(42.97109630194 14.7552534413725) |
            """;
        String results = docs.loadExample("spatial.csv-spec", "to_geopoint-str-result");
        assertThat(results, equalTo(expectedResults));
    }

    /**
     * Verify that RFC 4180 CSV-quoted values with doubled quotes are properly unescaped,
     * so JSON strings render correctly in docs instead of showing {""key"":""value""}.
     */
    public void testRenderingExampleResultCsvJsonUnescaping() throws IOException {
        String expectedResults = """
            | log:keyword | severity:keyword |
            | --- | --- |
            | {"severity":"ERROR","body":"Payment processing failed"} | ERROR |
            """;
        String results = docs.loadExample("json_extract.csv-spec", "json_extract-result");
        assertThat(results, equalTo(expectedResults));
    }

    /**
     * Verify that simple quoted values (no doubled quotes inside) are preserved as-is.
     * Only values with "" (RFC 4180 escaping) should be unescaped.
     */
    public void testRenderingExampleResultSimpleQuotesPreserved() throws IOException {
        String expectedResults = """
            | wkt:keyword | pt:geo_point |
            | --- | --- |
            | "POINT(42.97109630194 14.7552534413725)" | POINT(42.97109630194 14.7552534413725) |
            """;
        String results = docs.loadExample("spatial.csv-spec", "to_geopoint-str-result");
        assertThat(results, equalTo(expectedResults));
    }

    public void testRenderingExampleRaw2() throws IOException {
        String expectedExample = """
            ROW n=1
            | STATS COUNT(n > 0 OR NULL), COUNT(n < 0 OR NULL)""";
        String example = docs.loadExample("stats", "count-or-null");
        assertThat(example, equalTo(expectedExample));
    }

    public void testRenderingExampleResultRaw2() throws IOException {
        String expectedResults = """
            | COUNT(n > 0 OR NULL):long | COUNT(n < 0 OR NULL):long |
            | --- | --- |
            | 1 | 0 |
            """;
        String results = docs.loadExample("stats", "count-or-null-result");
        assertThat(results, equalTo(expectedResults));
    }

    public void testRenderingExampleEmojis() throws IOException {
        String expectedResults = "ROW bending_arts = \"💧🪨🔥💨\" | EVAL bending_arts_reversed = REVERSE(bending_arts);";
        String results = docs.loadExample("string", "reverseEmoji");
        assertThat(results, equalTo(expectedResults));
    }

    public void testRenderingExampleResultEmojis() throws IOException {
        String expectedResults = """
            | bending_arts:keyword | bending_arts_reversed:keyword |
            | --- | --- |
            | 💧🪨🔥💨 | 💨🔥🪨💧 |
            """;
        String results = docs.loadExample("string", "reverseEmoji-result");
        assertThat(results, equalTo(expectedResults));
    }

    public void testRenderingExampleFromClass() throws Exception {
        String expected =
            """
                % This is generated by ESQL's TestClass. Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.

                ## Examples

                ```esql
                FROM employees
                | STATS COUNT(height)
                ```

                | COUNT(height):long |
                | --- |
                | 100 |

                To count the number of rows, use `COUNT()` or `COUNT(*)`

                ```esql
                FROM employees
                | STATS count = COUNT(*) BY languages
                | SORT languages DESC
                ```

                | count:long | languages:integer |
                | --- | --- |
                | 10 | null |
                | 21 | 5 |
                | 18 | 4 |
                | 17 | 3 |
                | 19 | 2 |
                | 15 | 1 |

                The expression can use inline functions. This example splits a string into multiple values
                using the `SPLIT` function and counts the values

                ```esql
                ROW words="foo;bar;baz;qux;quux;foo"
                | STATS word_count = COUNT(SPLIT(words, ";"))
                ```

                | word_count:long |
                | --- |
                | 6 |

                To count the number of times an expression returns `TRUE` use a
                [`WHERE`](/reference/query-languages/esql/commands/processing-commands.md#esql-where) command
                to remove rows that shouldn't be included

                ```esql
                ROW n=1
                | WHERE n < 0
                | STATS COUNT(n)
                ```

                | COUNT(n):long |
                | --- |
                | 0 |

                To count the same stream of data based on two different expressions use the pattern
                `COUNT(<expression> OR NULL)`. This builds on the three-valued logic
                ([3VL](https://en.wikipedia.org/wiki/Three-valued_logic)) of the language:
                `TRUE OR NULL` is `TRUE`, but `FALSE OR NULL` is `NULL`, plus the way COUNT handles
                `NULL`s: `COUNT(TRUE)` and `COUNT(FALSE)` are both 1, but `COUNT(NULL)` is 0.

                ```esql
                ROW n=1
                | STATS COUNT(n > 0 OR NULL), COUNT(n < 0 OR NULL)
                ```

                | COUNT(n > 0 OR NULL):long | COUNT(n < 0 OR NULL):long |
                | --- | --- |
                | 1 | 0 |
                """;
        TestCallbacks tempFileWriter = renderTestClassDocs();
        String rendered = tempFileWriter.rendered.get("examples/count.md");
        assertThat(rendered.trim(), equalTo(expected.trim()));
    }

    public void testRenderingLayoutFromClass() throws Exception {
        String expected =
            """
                % This is generated by ESQL's TestClass. Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.

                :::{include} ../briefSummary/count.md
                :::

                ## Syntax

                :::{image} /reference/query-languages/esql/images/generated/test-plugin-name/functions/count.svg
                :alt: Syntax diagram for the COUNT function
                :class: text-center
                :::

                ```esql
                COUNT(str)
                ```


                :::{include} ../parameters/count.md
                :::

                :::{include} ../description/count.md
                :::

                :::{include} ../types/count.md
                :::

                :::{include} ../examples/count.md
                :::
                """;
        TestCallbacks tempFileWriter = renderTestClassDocs();
        String rendered = tempFileWriter.rendered.get("layout/count.md");
        assertThat(rendered.trim(), equalTo(expected.trim()));
    }

    private static final String TEST_PLUGIN_NAME = "test-plugin-name";

    private static final String MARKER = DocsV3Support.FunctionDocsSupport.SHELL_APPLIES_TO_MARKER;

    private static final List<String> REGION = List.of(
        MARKER + "AvgTests. Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.",
        "applies_to:",
        "  stack: preview 9.3.0, ga 9.4.0",
        "  serverless: ga"
    );

    private static final String COUNT_SHELL = """
        ---
        navigation_title: "COUNT"
        mapped_pages:
          - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-functions-operators.html#esql-count
        ---

        # ES|QL `COUNT` function [esql-count]

        :::{include} ../../_snippets/generated/test-plugin-name/functions/layout/count.md
        :::
        """;

    public void testShellAppliesToRegionFromGaAnnotation() {
        FunctionInfo info = functionInfo(TestClass.class);
        String block = DocsV3Support.FunctionDocsSupport.makeAppliesToText(List.of(info.appliesTo()), info.preview(), false);
        assertThat(
            DocsV3Support.FunctionDocsSupport.shellAppliesToRegion("CountTests", block),
            equalTo(
                List.of(
                    MARKER + "CountTests. Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.",
                    "applies_to:",
                    "  stack: ga 9.1.0",
                    "  serverless: ga"
                )
            )
        );
    }

    public void testShellAppliesToRegionFromPreviewAnnotation() {
        FunctionInfo info = functionInfo(TestClassWithMapParam.class);
        String block = DocsV3Support.FunctionDocsSupport.makeAppliesToText(List.of(info.appliesTo()), info.preview(), false);
        assertThat(
            DocsV3Support.FunctionDocsSupport.shellAppliesToRegion("MapTests", block),
            equalTo(
                List.of(
                    MARKER + "MapTests. Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.",
                    "applies_to:",
                    "  stack: preview 9.3.0",
                    "  serverless: preview"
                )
            )
        );
    }

    public void testShellAppliesToRegionWithoutAnnotationIsEmpty() {
        String block = DocsV3Support.FunctionDocsSupport.makeAppliesToText(List.of(), false, false);
        assertThat(DocsV3Support.FunctionDocsSupport.shellAppliesToRegion("CountTests", block), equalTo(List.of()));
    }

    public void testSpliceInsertsRegionAtTopOfFrontMatter() {
        String spliced = DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(COUNT_SHELL, REGION);
        assertThat(spliced, equalTo("---\n" + String.join("\n", REGION) + "\n" + COUNT_SHELL.substring("---\n".length())));
        // splicing again replaces the region instead of adding a second one
        assertThat(DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(spliced, REGION), equalTo(spliced));
    }

    public void testSpliceReplacesOldRegion() {
        String shell = """
            ---
            # applies_to is generated by ESQL's OldTests. Do not edit it.
            applies_to:
              stack: preview 9.3.0
              serverless: preview
            navigation_title: "AVG"
            ---
            """;
        assertThat(
            DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(shell, REGION),
            equalTo("---\n" + String.join("\n", REGION) + "\nnavigation_title: \"AVG\"\n---\n")
        );
        // a function that loses its annotations loses the region
        assertThat(
            DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(shell, List.of()),
            equalTo("---\nnavigation_title: \"AVG\"\n---\n")
        );
    }

    public void testSpliceKeepsHandWrittenComment() {
        String shell = """
            ---
            # A hand-written note
            navigation_title: "AVG"
            ---
            """;
        assertThat(
            DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(shell, REGION),
            equalTo("---\n" + String.join("\n", REGION) + "\n# A hand-written note\nnavigation_title: \"AVG\"\n---\n")
        );
    }

    public void testSpliceAddsFrontMatterWhenMissing() {
        String noFrontMatter = "# ES|QL `AVG` function\n";
        assertThat(
            DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(noFrontMatter, REGION),
            equalTo("---\n" + String.join("\n", REGION) + "\n---\n" + noFrontMatter)
        );
        assertThat(DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(noFrontMatter, List.of()), equalTo(noFrontMatter));
    }

    public void testSpliceRejectsHandWrittenAppliesTo() {
        String shell = """
            ---
            navigation_title: "AVG"
            applies_to:
              stack: ga
            ---
            """;
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(shell, REGION)
        );
        assertThat(e.getMessage(), containsString("hand-written applies_to on front matter line [3]"));
    }

    public void testSpliceRejectsHandWrittenAppliesToBelowRegion() {
        String shell = "---\n" + String.join("\n", REGION) + "\nnavigation_title: \"AVG\"\napplies_to:\n  stack: ga\n---\n";
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> DocsV3Support.FunctionDocsSupport.spliceShellAppliesTo(shell, REGION)
        );
        assertThat(e.getMessage(), containsString("hand-written applies_to on front matter line [7]"));
    }

    public void testRenderDocsWritesShellAppliesTo() throws Exception {
        Path shell = writeShell("aggregation-functions", "count", COUNT_SHELL);
        try {
            String written = renderTestClassDocs().rendered.get("aggregation-functions/count.md");
            assertThat(
                written,
                equalTo(
                    "---\n"
                        + MARKER
                        + "TestClass. Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.\n"
                        + "applies_to:\n"
                        + "  stack: ga 9.1.0\n"
                        + "  serverless: ga\n"
                        + COUNT_SHELL.substring("---\n".length())
                )
            );
            // once the shell is current, rendering again writes nothing
            Files.writeString(shell, written);
            assertThat(renderTestClassDocs().rendered, not(hasKey("aggregation-functions/count.md")));
        } finally {
            Files.deleteIfExists(shell);
        }
    }

    public void testRenderDocsSkipsMissingShell() throws Exception {
        Files.deleteIfExists(shellDir("aggregation-functions").resolve("count.md"));
        assertThat(renderTestClassDocs().rendered, not(hasKey("aggregation-functions/count.md")));
    }

    public void testRenderDocsSkipsShellForAnotherLayout() throws Exception {
        Path shell = writeShell("aggregation-functions", "count", COUNT_SHELL.replace("layout/count.md", "layout/avg.md"));
        try {
            assertThat(renderTestClassDocs().rendered, not(hasKey("aggregation-functions/count.md")));
        } finally {
            Files.deleteIfExists(shell);
        }
    }

    private static Path shellDir(String group) {
        return PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("functions-operators").resolve(group);
    }

    private static Path writeShell(String group, String name, String text) throws IOException {
        Path dir = shellDir(group);
        Files.createDirectories(dir);
        return Files.writeString(dir.resolve(name + ".md"), text);
    }

    public void testRenderingTypeTableAppliesToAnnotations() throws Exception {
        FunctionInfo info = functionInfo(TestPreviewClass.class);
        assert info != null;
        FunctionDefinition definition = FunctionDefinition.def(TestPreviewClass.class).unary(TestPreviewClass::new).name("preview_func");
        TestCallbacks callbacks = new TestCallbacks();
        var docs = new TestFunctionDocsSupport("preview_func", TestPreviewClass.class, definition, TestPreviewClass::signatures, callbacks);
        docs.renderDocs();
        String rendered = callbacks.rendered.get("types/preview_func.md");
        assertNotNull("types table should be rendered", rendered);
        // Four signatures cover the rendering cases:
        // - keyword: no appliesTo, no preview -> plain row
        // - integer: appliesTo, preview=false -> stack annotation only
        // - double: appliesTo, preview=true -> stack annotation + serverless: preview
        // - boolean: multiple appliesTo (preview->GA) -> combined stack annotation, no serverless
        String expected = """
            ## Supported types

            | str | result |
            | --- | --- |
            | boolean {applies_to}`stack: preview 9.3.0, ga 9.4.0` | long |
            | double {applies_to}`stack: preview 9.3.0` {applies_to}`serverless: preview` | long |
            | integer {applies_to}`stack: preview 9.3.0` | long |
            | keyword | long |
            """;
        String table = rendered.substring(rendered.indexOf("## Supported types"));
        assertThat(table.trim(), equalTo(expected.trim()));
    }

    private TestCallbacks renderTestClassDocs() throws Exception {
        FunctionInfo info = functionInfo(TestClass.class);
        assert info != null;
        FunctionDefinition definition = FunctionDefinition.def(TestClass.class).unary(TestClass::new).name("count");
        TestCallbacks callbacks = new TestCallbacks();
        var docs = new TestFunctionDocsSupport("count", TestClass.class, definition, TestClass::signatures, callbacks);
        docs.renderDocs();
        return callbacks;
    }

    private class TestCallbacks implements DocsV3Support.Callbacks {
        private final Map<String, String> rendered = new HashMap<>();

        @Override
        public void write(Path dir, String name, String extension, String str, boolean kibana) {
            String file = dir.getFileName() + "/" + name + "." + extension;
            rendered.put(file, str);
            logger.info("Wrote to file: {}", file);
        }

        @Override
        public boolean supportsRendering() {
            return true;
        }
    }

    private static FunctionInfo functionInfo(Class<?> clazz) {
        Constructor<?> constructor = constructorFor(clazz);
        if (constructor == null) {
            return null;
        }
        return constructor.getAnnotation(FunctionInfo.class);
    }

    private static Constructor<?> constructorFor(Class<?> clazz) {
        Constructor<?>[] constructors = clazz.getConstructors();
        if (constructors.length == 0) {
            return null;
        }
        if (constructors.length > 1) {
            for (Constructor<?> constructor : constructors) {
                if (constructor.getAnnotation(FunctionInfo.class) != null) {
                    return constructor;
                }
            }
        }
        return constructors[0];
    }

    public void testRenderingParamWithAppliesTo() throws Exception {
        TestCallbacks callbacks = renderTestClassWithMapParamDocs();
        String rendered = callbacks.rendered.get("parameters/test_map_func.md");
        assertNotNull("parameters should be rendered", rendered);
        // Param without applies_to should not have the annotation
        assertThat(rendered, containsString("`field`\n:   "));
        assertThat(rendered, not(containsString("`field` {applies_to}")));
        // Param with applies_to should have the annotation inline next to the name
        assertThat(rendered, containsString("`query` {applies_to}`stack: preview 9.4.0`\n:   "));
        // MapParam with applies_to should have the annotation inline next to the name
        assertThat(rendered, containsString("`options` {applies_to}`stack: preview 9.5.0`\n:   "));
    }

    public void testRenderingFunctionNamedParamsWithAppliesTo() throws Exception {
        TestCallbacks callbacks = renderTestClassWithMapParamDocs();
        String rendered = callbacks.rendered.get("functionNamedParams/test_map_func.md");
        assertNotNull("functionNamedParams should be rendered for functions with MapParam", rendered);
        // Params without applies_to should not have the annotation
        assertThat(rendered, containsString("`count`\n:   (integer) Number of items."));
        // Params with applies_to should have the annotation inline next to the name
        assertThat(rendered, containsString("`mode` {applies_to}`stack: preview 9.4.0`\n:   (keyword) The mode to use."));
    }

    public void testRenderingFunctionNamedParamsWithoutAppliesTo() throws Exception {
        TestCallbacks callbacks = renderTestClassWithMapParamDocs();
        String rendered = callbacks.rendered.get("functionNamedParams/test_map_func.md");
        // The `count` param line should NOT contain {applies_to}
        String[] lines = rendered.split("\n");
        for (String line : lines) {
            if (line.startsWith("`count`")) {
                assertThat(line, not(containsString("{applies_to}")));
                break;
            }
        }
    }

    private TestCallbacks renderTestClassWithMapParamDocs() throws Exception {
        FunctionInfo info = functionInfo(TestClassWithMapParam.class);
        assert info != null;
        FunctionDefinition definition = FunctionDefinition.def(TestClassWithMapParam.class)
            .ternary(TestClassWithMapParam::new)
            .name("test_map_func");
        TestCallbacks callbacks = new TestCallbacks();
        var docsSupport = new TestFunctionDocsSupport(
            "test_map_func",
            TestClassWithMapParam.class,
            definition,
            TestClassWithMapParam::signatures,
            callbacks
        );
        docsSupport.renderDocs();
        return callbacks;
    }

    public static class TestClassWithMapParam extends Function implements OptionalArgument {
        @FunctionInfo(
            returnType = "keyword",
            description = "A test function with map parameters.",
            examples = { @Example(file = "stats", tag = "count") },
            appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.3.0") },
            preview = true
        )
        public TestClassWithMapParam(
            Source source,
            @Param(name = "field", type = { "keyword" }, description = "The field.") Expression field,
            @Param(name = "query", type = { "keyword" }, description = "The query.", applies_to = "stack: preview 9.4.0") Expression query,
            @MapParam(
                name = "options",
                description = "Optional parameters.",
                optional = true,
                applies_to = "stack: preview 9.5.0",
                params = {
                    @MapParam.MapParamEntry(name = "count", type = "integer", description = "Number of items.", valueHint = { "3" }),
                    @MapParam.MapParamEntry(
                        name = "mode",
                        type = "keyword",
                        description = "The mode to use.",
                        valueHint = { "fast" },
                        applies_to = "stack: preview 9.4.0"
                    ) }
            ) Expression options
        ) {
            super(source, options == null ? List.of(field, query) : List.of(field, query, options));
        }

        public static Set<DocsV3Support.TypeSignature> signatures() {
            return Set.of(
                new DocsV3Support.TypeSignature(
                    List.of(new DocsV3Support.Param(DataType.KEYWORD, List.of()), new DocsV3Support.Param(DataType.KEYWORD, List.of())),
                    DataType.KEYWORD
                )
            );
        }

        @Override
        public DataType dataType() {
            return DataType.KEYWORD;
        }

        @Override
        public Expression replaceChildren(List<Expression> newChildren) {
            return new TestClassWithMapParam(
                source(),
                newChildren.get(0),
                newChildren.get(1),
                newChildren.size() > 2 ? newChildren.get(2) : null
            );
        }

        @Override
        protected NodeInfo<? extends Expression> info() {
            return NodeInfo.create(
                this,
                TestClassWithMapParam::new,
                children().get(0),
                children().get(1),
                children().size() > 2 ? children().get(2) : null
            );
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            throw new UnsupportedOperationException();
        }
    }

    public static class TestClass extends Function {
        @FunctionInfo(
            returnType = "long",
            description = "Returns the total number (count) of input values.",
            type = FunctionType.AGGREGATE,
            examples = {
                @Example(file = "stats", tag = "count"),
                @Example(description = "To count the number of rows, use `COUNT()` or `COUNT(*)`", file = "docs", tag = "countAll"),
                @Example(description = """
                    The expression can use inline functions. This example splits a string into multiple values
                    using the `SPLIT` function and counts the values""", file = "stats", tag = "docsCountWithExpression"),
                @Example(description = """
                    To count the number of times an expression returns `TRUE` use a
                    <<esql-where>> command
                    to remove rows that shouldn't be included""", file = "stats", tag = "count-where"),
                @Example(
                    description = """
                        To count the same stream of data based on two different expressions use the pattern
                        `COUNT(<expression> OR NULL)`. This builds on the three-valued logic
                        ({wikipedia}/Three-valued_logic[3VL]) of the language:
                        `TRUE OR NULL` is `TRUE`, but `FALSE OR NULL` is `NULL`, plus the way COUNT handles
                        `NULL`s: `COUNT(TRUE)` and `COUNT(FALSE)` are both 1, but `COUNT(NULL)` is 0.""",
                    file = "stats",
                    tag = "count-or-null"
                ) },
            appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA, version = "9.1.0") }
        )
        public TestClass(Source source, @Param(name = "str", type = { "keyword", "text" }, description = """
            String expression. If `null`, the function returns `null`.
            The input can be a single- or multi-valued column or an expression.""") Expression field) {
            super(source, List.of(field));
        }

        public static Set<DocsV3Support.TypeSignature> signatures() {
            return Set.of(new DocsV3Support.TypeSignature(List.of(new DocsV3Support.Param(DataType.KEYWORD, List.of())), DataType.LONG));
        }

        @Override
        public DataType dataType() {
            return DataType.LONG;
        }

        @Override
        public Expression replaceChildren(List<Expression> newChildren) {
            return new TestClass(source(), newChildren.getFirst());
        }

        @Override
        protected NodeInfo<? extends Expression> info() {
            return NodeInfo.create(this, TestClass::new, children().getFirst());
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            throw new UnsupportedOperationException();
        }
    }

    public static class TestPreviewClass extends Function {
        @FunctionInfo(
            returnType = "long",
            description = "A preview test function.",
            examples = { @Example(file = "stats", tag = "count") },
            appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.3.0") },
            preview = true
        )
        public TestPreviewClass(
            Source source,
            @Param(name = "str", type = { "keyword", "integer", "double", "boolean" }, description = "A field.") Expression field
        ) {
            super(source, List.of(field));
        }

        public static Set<DocsV3Support.TypeSignature> signatures() {
            FunctionAppliesTo previewAppliesTo = appliesTo(FunctionAppliesToLifecycle.PREVIEW, "9.3.0", "", true);
            FunctionAppliesTo gaAppliesTo = appliesTo(FunctionAppliesToLifecycle.GA, "9.4.0", "", true);
            return Set.of(
                // No appliesTo, no preview: plain row
                new DocsV3Support.TypeSignature(List.of(new DocsV3Support.Param(DataType.KEYWORD, List.of())), DataType.LONG),
                // appliesTo present but preview=false: stack annotation only
                new DocsV3Support.TypeSignature(
                    List.of(new DocsV3Support.Param(DataType.INTEGER, List.of(previewAppliesTo), false)),
                    DataType.LONG
                ),
                // appliesTo present and preview=true: stack annotation + serverless: preview
                new DocsV3Support.TypeSignature(
                    List.of(new DocsV3Support.Param(DataType.DOUBLE, List.of(previewAppliesTo), true)),
                    DataType.LONG
                ),
                // Multiple appliesTo entries (preview promoted to GA), preview=false: combined stack annotation only
                new DocsV3Support.TypeSignature(
                    List.of(new DocsV3Support.Param(DataType.BOOLEAN, List.of(previewAppliesTo, gaAppliesTo), false)),
                    DataType.LONG
                )
            );
        }

        @Override
        public DataType dataType() {
            return DataType.LONG;
        }

        @Override
        public Expression replaceChildren(List<Expression> newChildren) {
            return new TestPreviewClass(source(), newChildren.getFirst());
        }

        @Override
        protected NodeInfo<? extends Expression> info() {
            return NodeInfo.create(this, TestPreviewClass::new, children().getFirst());
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            throw new UnsupportedOperationException();
        }
    }

    public static class TestFunctionDocsSupport extends DocsV3Support.FunctionDocsSupport {
        TestFunctionDocsSupport(
            String name,
            Class<?> testClass,
            FunctionDefinition definition,
            Supplier<Set<TypeSignature>> signatures,
            Callbacks callbacks
        ) {
            super(name, testClass, definition, signatures, callbacks);
        }

        @Override
        protected String pluginName() {
            return TEST_PLUGIN_NAME;
        }
    }
}
