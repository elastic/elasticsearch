/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.SupportsObservabilityTier;
import org.elasticsearch.xpack.esql.SupportsObservabilityTier.ObservabilityTier;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mod;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Neg;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.annotation.Annotation;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Map.entry;
import static org.elasticsearch.test.ESTestCase.fail;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.constructorWithFunctionInfo;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.definition;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.functionRegistered;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.shouldHideSignature;
import static org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry.mapParam;
import static org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry.param;
import static org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry.paramWithoutAnnotation;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * This class exists to support the new Docs V3 system.
 * Between Elasticsearch 8.x and 9.0 the reference documents were completely re-written, with several key changes:
 * <ol>
 *     <li>Port from ASCIIDOC to MD (markdown)</li>
 *     <li>Restructures all Elastic docs with clearer separate between reference docs and other docs</li>
 *     <li>All versions published from the main branch,
 *     requiring version specific information to be included in the docs as appropriate</li>
 *     <li>Including sub-docs inside bigger docs works differently, requiring a new directory structure</li>
 *     <li>Images and Kibana docs cannot be in the same location as snippets</li>
 * </ol>
 *
 * For these reasons the docs generating code that used to live inside <code>AbstractFunctionTestCase</code> has been pulled out
 * and partially re-written to satisfy the above requirements.
 */
public abstract class DocsV3Support {
    public record Param(DataType dataType, List<FunctionAppliesTo> appliesTo, boolean preview) {
        public Param(DataType dataType, List<FunctionAppliesTo> appliesTo) {
            this(dataType, appliesTo, false);
        }
    }

    public record TypeSignature(List<DocsV3Support.Param> argTypes, DataType returnType) {}

    /**
     * A before/after geometry diagram emitted into the function documentation. Test classes can
     * declare a {@code public static List<DocsV3Support.GeometryDiagram> geometryDiagrams()}
     * method to opt in.
     *
     * @param name        filename suffix; the SVG is written as {@code {function}_{name}.svg}
     * @param title       human-readable caption shown above the diagram
     * @param description optional explanatory paragraph in markdown, may be empty
     * @param config      rendering options; see {@link GeometryDocSvg.Config}
     * @param layers      ordered list of geometries to draw; later layers paint on top
     */
    public record GeometryDiagram(
        String name,
        String title,
        String description,
        GeometryDocSvg.Config config,
        List<GeometryDocSvg.Layer> layers
    ) {}

    private static final Logger logger = LogManager.getLogger(DocsV3Support.class);

    private static final String DOCS_WARNING_SUFFIX =
        "Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it.";

    protected String docsWarning(String className) {
        return "This is generated by ESQL's " + className + ". " + DOCS_WARNING_SUFFIX;
    }

    private String docsWarningJson() {
        return docsWarning(testClass.getSimpleName());
    }

    protected String docsWarning() {
        return "% " + docsWarningJson() + "\n\n";
    }

    static FunctionDocsSupport forFunctions(String name, Class<?> testClass, Callbacks callbacks) {
        return new FunctionDocsSupport(name, testClass, callbacks);
    }

    static OperatorsDocsSupport forOperators(String name, Class<?> testClass, Callbacks callbacks) {
        return new OperatorsDocsSupport(name, testClass, callbacks);
    }

    static void renderDocs(String name, Class<?> testClass) throws Exception {
        if (OPERATORS.containsKey(name)) {
            var docs = DocsV3Support.forOperators(name, testClass, callbacksFromSystemProperty());
            docs.renderSignature();
            docs.renderDocs();
        } else if (functionRegistered(name)) {
            var docs = DocsV3Support.forFunctions(name, testClass, callbacksFromSystemProperty());
            docs.renderSignature();
            docs.renderDocs();
        } else {
            logger.info("Skipping rendering docs because the function '" + name + "' isn't registered");
        }
    }

    public static void renderNegatedOperator(
        Constructor<?> ctor,
        String name,
        Function<String, String> description,
        Class<?> testClass,
        Callbacks callbacks
    ) throws Exception {
        var docs = forOperators("not " + name.toLowerCase(Locale.ROOT), testClass, callbacks);
        docs.renderDocsForNegatedOperators(ctor, description);
    }

    private static final Map<String, String> MACROS = new HashMap<>();
    private static final Map<String, String> knownFiles;
    private static final Map<String, String> knownCommands;
    private static final Map<String, String> knownOperators;
    private static final Map<String, String> knownMapping;

    static {
        MACROS.put("wikipedia", "https://en.wikipedia.org/wiki");
        MACROS.put("javadoc8", "https://docs.oracle.com/javase/8/docs/api");
        MACROS.put("javadoc14", "https://docs.oracle.com/en/java/javase/14/docs/api");
        MACROS.put("javadoc", "https://docs.oracle.com/en/java/javase/11/docs/api");
        // This static list of known root query-languages/-*.md files is used to simulate old simple ascii-doc links
        knownFiles = Map.ofEntries(
            entry("esql-commands", "esql/esql-commands.md"),
            entry("esql-enrich-data", "esql/esql-enrich-data.md"),
            entry("esql-examples", "esql/esql-examples.md"),
            entry("esql-functions-operators", "esql/esql-functions-operators.md"),
            entry("esql-agg-functions", "esql/functions-operators/aggregation-functions.md"),
            entry("esql-implicit-casting", "esql/esql-implicit-casting.md"),
            entry("esql-metadata-fields", "esql/esql-metadata-fields.md"),
            entry("esql-multivalued-fields", "esql/esql-multivalued-fields.md"),
            entry("esql-process-data-with-dissect-grok", "esql/esql-process-data-with-dissect-grok.md"),
            entry("esql-syntax", "esql/esql-syntax.md"),
            entry("esql-time-spans", "esql/esql-time-spans.md"),
            entry("esql-limitations", "esql/limitations.md"),
            entry("esql-function-named-params", "esql/esql-syntax.md"),
            entry("query-dsl-query-string-query", "query-dsl/query-dsl-query-string-query.md"),
            entry("regexp-syntax", "query-dsl/regexp-syntax.md")
        );
        // Static links to the commands file
        knownCommands = Map.ofEntries(entry("where", "where"), entry("stats-by", "stats"));
        // Static links to handwritten operators files
        knownOperators = Map.ofEntries(entry("cast-operator", "Cast (::)"));
        // Static links to mapping-reference
        knownMapping = Map.ofEntries(
            entry("text", "/reference/elasticsearch/mapping-reference/text.md"),
            entry("semantic-text", "/reference/elasticsearch/mapping-reference/semantic-text.md"),
            entry("mapping-index", "/reference/elasticsearch/mapping-reference/mapping-index.md"),
            entry("doc-values", "/reference/elasticsearch/mapping-reference/doc-values.md")
        );
    }
    /**
     * Non-function anchors that live on specific function pages after the split.
     * These are section anchors (not function names) that exist within a function's content.
     */
    private static final Map<String, String> KNOWN_FUNCTION_ANCHORS = Map.ofEntries(
        entry("percentile-approximate", "aggregation-functions/percentile.md"),
        entry("agg-count-distinct-approximate", "aggregation-functions/count_distinct.md")
    );

    /**
     * Operators are unregistered functions.
     */
    public static final Map<String, OperatorConfig> OPERATORS = Map.ofEntries(
        // Binary
        operatorEntry("equals", "==", Equals.class, OperatorCategory.BINARY),
        operatorEntry("not_equals", "!=", NotEquals.class, OperatorCategory.BINARY),
        operatorEntry("greater_than", ">", GreaterThan.class, OperatorCategory.BINARY),
        operatorEntry("greater_than_or_equal", ">=", GreaterThanOrEqual.class, OperatorCategory.BINARY),
        operatorEntry("less_than", "<", LessThan.class, OperatorCategory.BINARY),
        operatorEntry("less_than_or_equal", "<=", LessThanOrEqual.class, OperatorCategory.BINARY),
        operatorEntry("add", "+", Add.class, OperatorCategory.BINARY),
        operatorEntry("sub", "-", Sub.class, OperatorCategory.BINARY, "subtract"),
        operatorEntry("mul", "*", Mul.class, OperatorCategory.BINARY, "multiply"),
        operatorEntry("div", "/", Div.class, OperatorCategory.BINARY, "divide"),
        operatorEntry("mod", "%", Mod.class, OperatorCategory.BINARY, "modulo"),
        // Unary
        operatorEntry("neg", "-", Neg.class, OperatorCategory.UNARY, "negate"),
        // Logical
        operatorEntry("and", "AND", And.class, OperatorCategory.LOGICAL),
        operatorEntry("or", "OR", Or.class, OperatorCategory.LOGICAL),
        operatorEntry("not", "NOT", Not.class, OperatorCategory.LOGICAL),
        // NULL and IS NOT NULL
        operatorEntry("is_null", "IS NULL", IsNull.class, OperatorCategory.NULL_PREDICATES),
        operatorEntry("is_not_null", "IS NOT NULL", IsNotNull.class, OperatorCategory.NULL_PREDICATES),
        // LIKE AND RLIKE
        // case "rlike", "like", "in", "not_rlike", "not_like", "not_in" -> true;
        operatorEntry("like", "LIKE", WildcardLike.class, OperatorCategory.LIKE_AND_RLIKE, true),
        operatorEntry("rlike", "RLIKE", RLike.class, OperatorCategory.LIKE_AND_RLIKE, true),
        // IN
        operatorEntry("in", "IN", In.class, OperatorCategory.IN, true),
        // Search
        operatorEntry("match_operator", ":", MatchOperator.class, OperatorCategory.SEARCH)
    );

    /** Each grouping represents a subsection in the docs. Currently, this is manually maintained, but could be partially automated */
    public enum OperatorCategory {
        BINARY,
        UNARY,
        LOGICAL,
        NULL_PREDICATES,
        CAST,
        IN,
        LIKE_AND_RLIKE,
        SEARCH
    }

    /** Since operators do not exist in the function registry, we need an equivalent registry here in the docs generating code */
    public record OperatorConfig(
        String name,
        String symbol,
        Class<?> clazz,
        OperatorCategory category,
        boolean variadic,
        String titleName
    ) {
        public OperatorConfig(String name, String symbol, Class<?> clazz, OperatorCategory category) {
            this(name, symbol, clazz, category, false, null);
        }
    }

    private static Map.Entry<String, OperatorConfig> operatorEntry(
        String name,
        String symbol,
        Class<?> clazz,
        OperatorCategory category,
        boolean variadic
    ) {
        return entry(name, new OperatorConfig(name, symbol, clazz, category, variadic, null));
    }

    private static Map.Entry<String, OperatorConfig> operatorEntry(
        String name,
        String symbol,
        Class<?> clazz,
        OperatorCategory category,
        String displayName
    ) {
        return entry(name, new OperatorConfig(name, symbol, clazz, category, false, displayName));
    }

    private static Map.Entry<String, OperatorConfig> operatorEntry(String name, String symbol, Class<?> clazz, OperatorCategory category) {
        return entry(name, new OperatorConfig(name, symbol, clazz, category));
    }

    public interface Callbacks {
        void write(Path dir, String name, String extension, String str, boolean kibana) throws IOException;

        boolean supportsRendering();
    }

    public static class WriteCallbacks implements Callbacks {
        @Override
        public void write(Path dir, String name, String extension, String str, boolean kibana) throws IOException {
            Files.createDirectories(dir);
            Path file = dir.resolve(name + "." + extension);
            Files.writeString(file, str);
            logger.info("Wrote to file: {}", file);
        }

        @Override
        public boolean supportsRendering() {
            return true;
        }
    }

    public static class AssertCallbacks implements Callbacks {
        @Override
        public void write(Path dir, String name, String extension, String str, boolean kibana) throws IOException {
            /*
             * If you've arrived in this method because a CI build is failing and
             * rerunning the tests doesn't fix it then there is some bug with the
             * docs generation assertion logic. You can run your REPRODUCE WITH
             * line prefixed with `BUILDKITE_BUILD_URL=true`.
             */
            Path file = dir.resolve(name + "." + extension);
            assertTrue("rerun test for " + name + ". " + file + " is missing", Files.exists(file));
            List<String> found = Files.readAllLines(file);
            List<String> renderedLines = str.lines().toList();
            int length = Math.min(found.size(), renderedLines.size());
            for (int i = 0; i < length; i++) {
                String r = renderedLines.get(i);
                if (kibana) {
                    r = r.replaceAll("]\\(/reference/([^)\\s]+)\\.md(#\\S+)?\\)", "](https://www.elastic.co/docs/reference/$1$2)");
                }
                String f = found.get(i);
                if (r.equals(f) == false) {
                    assertEquals(errorMessage(name, file, i) + ": mismatch", r, f);
                }
            }
            if (renderedLines.size() > found.size()) {
                fail(errorMessage(name, file, found.size()) + ": rendered extra line: " + renderedLines.get(found.size()));
            }
            if (renderedLines.size() < found.size()) {
                fail(errorMessage(name, file, found.size()) + ": found extra line: " + found.get(renderedLines.size()));
            }
        }

        private String errorMessage(String name, Path file, int i) {
            return "rerun tests for " + name + ". Generated docs out of date in " + file + ":" + (i + 1);
        }

        @Override
        public boolean supportsRendering() {
            /*
             * Our svg rendering stuff needs the OS it's running on to have
             * some gui support. Why?! Svg is just xml. And we should be fine
             * making that. And we are! But we also need to get the sizing
             * of some fonts and *that* has to render the word. And *that*
             * needs the gui. Which is wild. And we shouldn't need it. Svg
             * is a vector format. But that is a problem for another time.
             */
            return false;
        }
    }

    /**
     * This class is used to check if a license requirement method exists in the test class.
     * This is used to add license requirement information to the generated documentation.
     */
    public static class LicenseRequirementChecker {
        private Method staticMethod;
        private Function<List<DataType>, License.OperationMode> fallbackLambda;

        public LicenseRequirementChecker(Class<?> testClass) {
            try {
                staticMethod = testClass.getMethod("licenseRequirement", List.class);
                if (License.OperationMode.class.equals(staticMethod.getReturnType()) == false
                    || java.lang.reflect.Modifier.isStatic(staticMethod.getModifiers()) == false) {
                    staticMethod = null; // Reset if the method doesn't match the signature
                }
            } catch (NoSuchMethodException e) {
                staticMethod = null;
            }

            if (staticMethod == null) {
                fallbackLambda = fieldTypes -> License.OperationMode.BASIC;
            }
        }

        public License.OperationMode invoke(List<DataType> fieldTypes) throws Exception {
            if (staticMethod != null) {
                return (License.OperationMode) staticMethod.invoke(null, fieldTypes);
            } else {
                return fallbackLambda.apply(fieldTypes);
            }
        }
    }

    protected final String category;
    protected final String name;
    protected final Class<?> testClass;
    protected final FunctionDefinition definition;
    protected final Supplier<Set<TypeSignature>> signatures;
    protected final Callbacks callbacks;
    private final LicenseRequirementChecker licenseChecker;
    private final KibanaSignaturePatcher kibanaSignaturePatcher;

    protected DocsV3Support(
        String category,
        String name,
        Class<?> testClass,
        Supplier<Set<TypeSignature>> signatures,
        Callbacks callbacks
    ) {
        this(category, name, null, testClass, signatures, callbacks);
    }

    private DocsV3Support(
        String category,
        String name,
        FunctionDefinition definition,
        Class<?> testClass,
        Supplier<Set<TypeSignature>> signatures,
        Callbacks callbacks
    ) {
        this.category = category;
        this.name = name;
        this.testClass = testClass;
        this.definition = definition == null ? definition(name) : definition;
        this.signatures = signatures;
        this.callbacks = callbacks;
        this.licenseChecker = new LicenseRequirementChecker(testClass);
        this.kibanaSignaturePatcher = new KibanaSignaturePatcher(testClass);
    }

    protected String pluginName() {
        String pluginName = System.getProperty("es.pluginName");
        assert pluginName != null : "es.pluginName system property must be set";
        return pluginName;
    }

    String replaceLinks(String text) {
        return replaceAsciidocLinks(replaceMacros(text));
    }

    private String replaceAsciidocLinks(String text) {
        Pattern pattern = Pattern.compile("<<([^>]*)>>");
        Matcher matcher = pattern.matcher(text);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String match = matcher.group(1);
            matcher.appendReplacement(result, getLink(match));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private String replaceMacros(String text) {
        Pattern pattern = Pattern.compile("\\{([^}]+)}(/[^\\[]+)\\[([^]]+)]");

        Matcher matcher = pattern.matcher(text);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String macro = matcher.group(1);
            String path = matcher.group(2);
            String display = matcher.group(3);
            matcher.appendReplacement(result, getMacroLink(macro, path, display));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private String getMacroLink(String macro, String path, String display) {
        if (MACROS.containsKey(macro) == false) {
            throw new IllegalArgumentException("Unknown macro [" + macro + "]");
        }
        return String.format(Locale.ROOT, "[%s](%s%s)", display, MACROS.get(macro), path);
    }

    /**
     * The new link syntax is extremely verbose.
     * Rather than make a large number of messy changes to the java files, we simply re-write the existing links to the new syntax.
     */
    private String getLink(String key) {
        String[] parts = key.split(",\\s*");
        // Inject esql examples
        if (parts[0].equals("load-esql-example")) {
            try {
                Map<String, String> example = Arrays.stream(parts[1].trim().split("\\s+"))
                    .map(s -> s.split("\\s*=\\s*", 2))
                    .map(p -> entry(p[0], p[1]))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                return "```esql\n" + loadExample(example.get("file"), example.get("tag")) + "\n```\n";
            } catch (IOException e) {
                return e.getMessage();
            }
        }
        // Known root query-languages markdown files
        if (knownFiles.containsKey(parts[0])) {
            return makeLink(key, "", "/reference/query-languages/" + knownFiles.get(parts[0]));
        }
        // Old-style links within ES|QL reference
        if (key.startsWith("esql-")) {
            String cmd = parts[0].replace("esql-", "");
            String parentFile = parentFileFor(cmd);
            return makeLink(key, "esql-", parentFile);
        }
        // Old-style links to Query DSL pages
        if (key.startsWith("query-dsl-")) {
            // <<query-dsl-match-query,match query>>
            // [`match`](/reference/query-languages/query-dsl/query-dsl-match-query.md)
            return makeLink(key, "query-dsl-", "/reference/query-languages/query-dsl/query-dsl-match-query.md");
        }
        // Known links to mapping-reference
        if (knownMapping.containsKey(parts[0])) {
            return makeLink(key, "", knownMapping.get(parts[0]));
        }
        // Various other remaining old asciidoc links
        // <<match-field-params,match query parameters>>
        return switch (parts[0]) {
            case "match-field-params" -> makeLink(key, "", "/reference/query-languages/query-dsl/query-dsl-match-query.md");
            case "search-aggregations-bucket-histogram-aggregation" -> makeLink(
                key,
                "",
                "/reference/aggregations/search-aggregations-bucket-histogram-aggregation.md"
            );
            default -> throw new IllegalArgumentException("Invalid link key <<" + key + ">>");
        };
    }

    private String parentFileFor(String cmd) {
        if (knownCommands.containsKey(cmd)) {
            return "/reference/query-languages/esql/commands/processing-commands.md";
        } else if (cmd.contains("-operator")) {
            return "/reference/query-languages/esql/functions-operators/operators.md";
        } else if (cmd.endsWith("-functions")) {
            // Reference to a group page, not an individual function (e.g. <<esql-aggregation-functions>>)
            return "/reference/query-languages/esql/functions-operators/" + cmd + ".md";
        }
        // Non-function anchors that live on specific function pages
        if (KNOWN_FUNCTION_ANCHORS.containsKey(cmd)) {
            return "/reference/query-languages/esql/functions-operators/" + KNOWN_FUNCTION_ANCHORS.get(cmd);
        }
        // Individual function page within its group
        String group = functionGroupFor(cmd);
        // Hyphenate filenames containing "snippets" to avoid docs-builder _snippets directory matching
        String fileName = cmd.contains("snippets") ? cmd.replace("_", "-") : cmd;
        return "/reference/query-languages/esql/functions-operators/" + group + "/" + fileName + ".md";
    }

    private static String functionGroupFor(String cmd) {
        // ---------------------------------------------------------
        // 1. AUTOMATIC: Standard Prefixes
        // ---------------------------------------------------------
        // You NEVER need to update the list for functions starting with these:
        if (cmd.startsWith("mv_")) return "mv-functions";
        if (cmd.startsWith("st_")) return "spatial-functions";
        if (cmd.startsWith("to_")) return "type-conversion-functions";
        if (cmd.startsWith("date_")) return "date-time-functions";
        if (cmd.startsWith("is_")) return "predicate-operators";

        // ---------------------------------------------------------
        // 2. MANUAL: Un-prefixed / Legacy Functions
        // ---------------------------------------------------------
        // Only update this if you add a new "root level" function
        // that doesn't match a known prefix.
        return switch (cmd) {
            // String
            case "concat", "left", "length", "ltrim", "replace", "right", "rtrim", "split", "substring", "trim" -> "string-functions";

            // Search
            case "match" -> "search-functions";

            // Grouping
            case "bucket", "tbucket", "categorize", "without" -> "grouping-functions";

            // Unprefixed date-time functions. year/month/day/hour are DATE_EXTRACT sugars.
            // month_name, day_name, and now have no date_ prefix, so docs generation needs a group for them too.
            case "year", "month", "day", "hour", "month_name", "day_name", "now" -> "date-time-functions";

            // Time series
            case "avg_over_time", "rate", "last_over_time", "count_distinct_over_time" -> "time-series-aggregation-functions";

            // IP
            case "cidr_match", "ip_prefix" -> "ip-functions";

            // Math
            case "abs", "acos", "asin", "atan", "atan2", "ceil", "cos", "cosh", "e", "floor", "log", "log10", "pi", "pow", "round", "sign",
                "sin", "sinh", "sqrt", "tan", "tanh", "tau" -> "math-functions";

            // Conditional
            case "case", "coalesce", "greatest", "least" -> "conditional-functions";

            // System
            case "user", "version" -> "system-functions";

            // Aggregation (The big bucket)
            case "avg", "count", "count_distinct", "max", "median", "median_absolute_deviation", "min", "percentile", "sum", "top",
                "values", "weighted_avg", "sparkline", "first", "last", "earliest", "latest" -> "aggregation-functions";

            // FAIL FAST: Don't guess. Force the developer to categorize new generic functions.
            default -> throw new IllegalArgumentException(
                "Docs Generation Error: Unknown function group for ["
                    + cmd
                    + "]. "
                    + "This function does not have a recognized prefix (st_, mv_, etc). "
                    + "Please add it to the switch statement in DocsV3Support#functionGroupFor."
            );
        };
    }

    private String makeLink(String key, String prefix, String parentFile) {
        String displayText = key.substring(prefix.length());
        if (knownCommands.containsKey(displayText)) {
            displayText = "`" + knownCommands.get(displayText).toUpperCase(Locale.ROOT) + "`";
        } else if (knownOperators.containsKey(displayText)) {
            displayText = "`" + knownOperators.get(displayText) + "`";
        } else {
            int comma = displayText.indexOf(',');
            if (comma > 0) {
                key = prefix + displayText.substring(0, comma);
                displayText = displayText.substring(comma + 1).trim();
            } else if (parentFile.contains("esql/esql-") || parentFile.contains("esql/functions-operators")) {
                // For ES|QL commands and functions we normally make uppercase code
                displayText = "`" + displayText.toUpperCase(Locale.ROOT) + "`";
            }
        }
        if (parentFile.contains("/" + key + ".md") || parentFile.contains("/" + key.replaceAll("esql-", "") + ".md")) {
            // The current docs-builder strips off all link targets that match the filename, so we need to do the same
            return String.format(Locale.ROOT, "[%s](%s)", displayText, parentFile);
        } else {
            return String.format(Locale.ROOT, "[%s](%s#%s)", displayText, parentFile, key);
        }
    }

    void writeToTempImageDir(String str) throws IOException {
        assert callbacks.supportsRendering();
        // We have to write to a tempdir because it’s all test are allowed to write to. Gradle can move them.
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("images").resolve(category);
        callbacks.write(dir, name, "svg", str, false);
    }

    void writeToTempSnippetsDir(String subdir, String str) throws IOException {
        // We have to write to a tempdir because it’s all test are allowed to write to. Gradle can move them.
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir"))
            .resolve("esql")
            .resolve("_snippets")
            .resolve(category)
            .resolve(subdir);
        callbacks.write(dir, name, "md", str, false);
    }

    void writeToTempSettingsDir(String str) throws IOException {
        // We have to write to a tempdir because it’s all test are allowed to write to. Gradle can move them.
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir"))
            .resolve("esql")
            .resolve("_snippets")
            .resolve("commands")
            .resolve("settings");
        callbacks.write(dir, name, "md", str, false);
    }

    protected void writeToTempKibanaDir(String subdir, String extension, String str) throws IOException {
        // We have to write to a tempdir because it’s all test are allowed to write to. Gradle can move them.
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("kibana").resolve(subdir);
        if (category != null) {
            dir = dir.resolve(category);
        }
        callbacks.write(dir, name, extension, str, true);
    }

    public void renderSignature() throws IOException {
        // Only functions and operators currently have signatures to render, so only they should override this method.
    }

    protected abstract void renderDocs() throws Exception;

    static class FunctionDocsSupport extends DocsV3Support {
        private FunctionDocsSupport(String name, Class<?> testClass, Callbacks callbacks) {
            super("functions", name, testClass, () -> AbstractFunctionTestCase.docsSignatures(testClass), callbacks);
        }

        FunctionDocsSupport(
            String name,
            Class<?> testClass,
            FunctionDefinition definition,
            Supplier<Set<TypeSignature>> signatures,
            Callbacks callbacks
        ) {
            super("functions", name, definition, testClass, signatures, callbacks);
        }

        @Override
        public void renderSignature() throws IOException {
            if (callbacks.supportsRendering() == false) {
                return;
            }
            String rendered = buildFunctionSignatureSvg();
            if (rendered == null) {
                logger.info("Skipping rendering signature because the function '{}' isn't registered", name);
            } else {
                logger.info("Writing function signature: {}", name);
                writeToTempImageDir(rendered);
            }
        }

        @Override
        protected void renderDocs() throws Exception {
            if (definition == null) {
                logger.info("Skipping rendering docs because the function '{}' isn't registered", name);
            } else {
                logger.info("Rendering function docs: {}", name);
                renderDocs(definition);
            }
        }

        private void renderDocs(FunctionDefinition definition) throws Exception {
            EsqlFunctionRegistry.FunctionDescription description = EsqlFunctionRegistry.description(definition);
            if (name.equals("case")) {
                /*
                 * Hack the description, so we render a proper one for case.
                 */
                // TODO build the description properly *somehow*
                EsqlFunctionRegistry.ArgSignature trueValue = description.args().get(1);
                EsqlFunctionRegistry.ArgSignature falseValue = new EsqlFunctionRegistry.ArgSignature(
                    "elseValue",
                    trueValue.type(),
                    "The value that’s returned when no condition evaluates to `true`.",
                    true,
                    null,
                    true
                );
                description = new EsqlFunctionRegistry.FunctionDescription(
                    description.name(),
                    List.of(description.args().get(0), trueValue, falseValue),
                    description.returnType(),
                    description.description(),
                    description.variadic(),
                    description.type()
                );
            }
            FunctionInfo info = EsqlFunctionRegistry.functionInfo(definition);
            assert info != null;
            boolean hasTypes = renderTypes(name, description.args());
            renderParametersList(description.args());
            renderBriefSummary(info.briefSummary());
            renderDescription(description.description(), info.detailedDescription(), info.note());
            Optional<EsqlFunctionRegistry.ArgSignature> mapArgSignature = description.args()
                .stream()
                .filter(EsqlFunctionRegistry.ArgSignature::mapArg)
                .findFirst();
            boolean hasFunctionOptions = mapArgSignature.isPresent();
            if (hasFunctionOptions) {
                renderFunctionNamedParams((EsqlFunctionRegistry.MapArgSignature) mapArgSignature.get());
            }
            boolean hasExamples = renderExamples(info);
            boolean hasAppendix = renderAppendix(info.appendix());
            boolean hasDiagrams = renderGeometryDiagrams();
            renderFullLayout(info, hasTypes, hasExamples, hasAppendix, hasFunctionOptions, hasDiagrams);
            renderKibanaInlineDocs(name, null, info);
            renderKibanaFunctionDefinition(name, null, info, description.args(), description.variadic(), getObservabilityTier());
        }

        /**
         * Render any geometry diagrams declared by the test class via a static
         * {@code geometryDiagrams()} method. Returns {@code true} if at least one diagram
         * was emitted, in which case the layout should also include the {@code diagrams}
         * snippet.
         */
        private boolean renderGeometryDiagrams() throws Exception {
            // TODO: callbacks.supportsRendering() is used when we need to render text to SVG, but so far these diagrams do not
            List<GeometryDiagram> diagrams;
            try {
                java.lang.reflect.Method m = testClass.getMethod("geometryDiagrams");
                if (java.lang.reflect.Modifier.isStatic(m.getModifiers()) == false) {
                    return false;
                }
                @SuppressWarnings("unchecked")
                List<GeometryDiagram> result = (List<GeometryDiagram>) m.invoke(null);
                diagrams = result;
            } catch (NoSuchMethodException e) {
                return false;
            }
            if (diagrams == null || diagrams.isEmpty()) {
                return false;
            }
            StringBuilder snippet = new StringBuilder(docsWarning() + """
                ### Diagrams

                """);
            for (GeometryDiagram diagram : diagrams) {
                String svg = GeometryDocSvg.render(diagram.config(), diagram.layers());
                String fileName = name + "_" + diagram.name();
                logger.info("Writing geometry diagram: {}", fileName);
                Path dir = PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("images").resolve(category);
                callbacks.write(dir, fileName, "svg", svg, false);
                snippet.append(String.format(Locale.ROOT, "**%s**%n%n", diagram.title()));
                if (diagram.description() != null && diagram.description().isEmpty() == false) {
                    snippet.append(diagram.description()).append("\n\n");
                }
                snippet.append(
                    String.format(
                        Locale.ROOT,
                        ":::{image} ../../../../../images/generated/x-pack-esql/%s/%s.svg%n:alt: %s%n:class: text-center%n:::%n%n",
                        category,
                        fileName,
                        diagram.title()
                    )
                );
            }
            writeToTempSnippetsDir("diagrams", snippet.toString());
            return true;
        }

        private void renderFunctionNamedParams(EsqlFunctionRegistry.MapArgSignature mapArgSignature) throws IOException {
            StringBuilder rendered = new StringBuilder(docsWarning() + """
                ### Supported function named parameters

                """);

            for (Map.Entry<String, EsqlFunctionRegistry.MapEntryArgSignature> argSignatureEntry : mapArgSignature.mapParams().entrySet()) {
                EsqlFunctionRegistry.MapEntryArgSignature arg = argSignatureEntry.getValue();
                rendered.append("`").append(arg.name()).append("`");
                if (arg.appliesTo() != null && arg.appliesTo().isEmpty() == false) {
                    rendered.append(" {applies_to}`").append(arg.appliesTo()).append("`");
                }
                rendered.append("\n:   ");
                var type = arg.type().replaceAll("[\\[\\]]+", "");
                rendered.append("(").append(type).append(") ").append(arg.description()).append("\n\n");
            }

            logger.info("Writing function named parameters for [{}]", name);
            logger.debug("{}", rendered);
            writeToTempSnippetsDir("functionNamedParams", rendered.toString());
        }

        /**
         * Turns the block form of {@link #makeAppliesToText} into the generated front matter region:
         * a marker comment, then {@code applies_to:} with its keys indented. Empty when there's no block.
         */
        static final String SHELL_APPLIES_TO_MARKER = "# applies_to is generated by ESQL's ";

        static List<String> shellAppliesToRegion(String testClassName, String block) {
            List<String> region = new ArrayList<>();
            List<String> keys = block.lines().filter(line -> line.startsWith("```") == false && line.isBlank() == false).toList();
            if (keys.isEmpty()) {
                return region;
            }
            region.add(SHELL_APPLIES_TO_MARKER + testClassName + ". " + DOCS_WARNING_SUFFIX);
            region.add("applies_to:");
            keys.forEach(key -> region.add("  " + key));
            return region;
        }

        /**
         * Replaces the generated region at the top of a page shell's front matter. The region starts right after the
         * opening {@code ---} and runs until the first line that isn't the marker comment, {@code applies_to:}, or
         * indented, so the hand-written keys and comments that follow are never touched. A shell without front matter gets one.
         */
        static String spliceShellAppliesTo(String shell, List<String> region) {
            List<String> lines = shell.lines().toList();
            List<String> out = new ArrayList<>();
            out.add("---");
            out.addAll(region);
            if (lines.isEmpty() == false && lines.get(0).equals("---")) {
                int i = 1;
                while (i < lines.size() && isGeneratedFrontMatterLine(lines.get(i))) {
                    i++;
                }
                for (int j = i; j < lines.size() && lines.get(j).equals("---") == false; j++) {
                    if (lines.get(j).startsWith("applies_to:")) {
                        throw new IllegalArgumentException(
                            "page shell has a hand-written applies_to on front matter line ["
                                + (j + 1)
                                + "]. Remove it, the tests generate applies_to from the annotations."
                        );
                    }
                }
                out.addAll(lines.subList(i, lines.size()));
            } else {
                if (region.isEmpty()) {
                    return shell;
                }
                out.add("---");
                out.addAll(lines);
            }
            return String.join("\n", out) + "\n";
        }

        private static boolean isGeneratedFrontMatterLine(String line) {
            return line.startsWith(SHELL_APPLIES_TO_MARKER) || line.equals("applies_to:") || line.startsWith("  ");
        }

        /**
         * Build the {@code {applies_to}} annotation for the docs to tell users which version of
         * Elasticsearch first supported this function/operator/signature.
         * @param functionAppliesTos The version information for stateful Elasticsearch
         * @param preview Is this tech preview? Generates the {@code serverless: preview} annotation if true.
         *                If false and the feature has a GA {@code appliesTo} entry, the block form (see
         *                {@code oneLine}) generates {@code serverless: ga}. A preview-only feature generates no
         *                serverless annotation when the boolean is unset, and the inline form never emits
         *                {@code serverless: ga}, since GA is not stated on type rows or params.
         * @param oneLine Should we generate a single line variant of the {@code {applies_to}}
         *                annotation compatible with tables (true) or the more readable
         *                multi-line variant (false)?
         * @return Text of the {@code {applies_to}} annotation
         */
        static String makeAppliesToText(List<FunctionAppliesTo> functionAppliesTos, boolean preview, boolean oneLine) {
            StringBuilder appliesToText = new StringBuilder();
            if (false == functionAppliesTos.isEmpty()) {
                if (oneLine) {
                    appliesToText.append(" {applies_to}");
                    appliesToText.append("`");
                } else {
                    appliesToText.append("```");
                    appliesToText.append("{applies_to}\n");
                }
                StringBuilder stackEntries = new StringBuilder();

                for (FunctionAppliesTo appliesTo : functionAppliesTos) {
                    if (stackEntries.isEmpty() == false) {
                        stackEntries.append(", ");
                    }
                    stackEntries.append(appliesTo.lifeCycle().name().toLowerCase(Locale.ROOT));
                    if (appliesTo.version().isEmpty() == false) {
                        stackEntries.append(" ").append(appliesTo.version());
                    }
                }

                // Add the stack entries
                if (stackEntries.isEmpty() == false) {
                    appliesToText.append("stack: ").append(stackEntries);
                    if (false == oneLine) {
                        appliesToText.append('\n');
                    }
                }

                // Serverless lifecycle. Preview is marked both inline (type rows, params) and in the block form.
                // GA is only stated at the function/page level (the block), and only when the feature is actually
                // GA, meaning it has a GA appliesTo entry. A preview feature never gets serverless: ga, even when
                // the preview boolean is unset.
                boolean anyGa = functionAppliesTos.stream().anyMatch(a -> a.lifeCycle() == FunctionAppliesToLifecycle.GA);
                if (preview) {
                    if (oneLine) {
                        appliesToText.append("` {applies_to}`");
                    }
                    appliesToText.append("serverless: preview");
                    if (false == oneLine) {
                        appliesToText.append('\n');
                    }
                } else if (oneLine == false && anyGa) {
                    appliesToText.append("serverless: ga");
                    appliesToText.append('\n');
                }

                appliesToText.append(oneLine ? "`" : "```\n");
            }
            return appliesToText.toString();
        }

        private void renderFullLayout(
            FunctionInfo info,
            boolean hasTypes,
            boolean hasExamples,
            boolean hasAppendix,
            boolean hasFunctionOptions,
            boolean hasDiagrams
        ) throws IOException {
            // H2 heading generation removed here
            String pluginName = pluginName();
            Set<Integer> argCounts = signatures.get()
                .stream()
                .filter(sig -> shouldHideSignature(sig.argTypes(), sig.returnType()) == false)
                .map(sig -> sig.argTypes().size())
                .collect(Collectors.toSet());
            StringBuilder rendered = new StringBuilder(
                docsWarning() + """
                    $BRIEF_SUMMARY$
                    ## Syntax

                    :::{image} /reference/query-languages/esql/images/generated/$PLUGIN_NAME$/$CATEGORY$/$NAME$.svg
                    :alt: Syntax diagram for the $UPPER_NAME$ function
                    :class: text-center
                    :::

                    ```esql
                    $SIGNATURE$
                    ```

                    """.replace("$UPPER_NAME$", name.toUpperCase(Locale.ROOT))
                    .replace("$SIGNATURE$", RailRoadDiagram.functionSignatureText(definition, argCounts))
                    .replace("$NAME$", name)
                    .replace("$CATEGORY$", category)
                    .replace("$PLUGIN_NAME$", pluginName)
                    .replace("$BRIEF_SUMMARY$", addInclude("briefSummary").stripLeading())
            );
            for (String section : new String[] { "parameters", "description" }) {
                rendered.append(addInclude(section));
            }
            if (hasTypes) {
                rendered.append(addInclude("types"));
            }
            if (hasFunctionOptions) {
                rendered.append(addInclude("functionNamedParams"));
            }
            if (hasExamples) {
                rendered.append(addInclude("examples"));
            }
            if (hasDiagrams) {
                rendered.append(addInclude("diagrams"));
            }
            if (hasAppendix) {
                rendered.append(addInclude("appendix"));
            }
            logger.info("Writing layout for [{}]", name);
            logger.debug("{}", rendered);
            writeToTempSnippetsDir("layout", rendered.toString());
            renderShellAppliesTo(info);
        }

        /**
         * Writes the function's {@code applies_to} into the front matter of its hand-written page shell,
         * {@code functions-operators/<group>/<name>.md}, so the page-level badge comes from the annotations
         * and search and the docs MCP server see it as page metadata. Gradle copies the shells into the temp
         * dir before the tests and, in write mode, copies back only the ones that changed. A function without
         * a shell isn't published yet, so it's skipped.
         */
        private void renderShellAppliesTo(FunctionInfo info) throws IOException {
            Path shells = PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("functions-operators");
            String fileName = (name.contains("snippets") ? name.replace("_", "-") : name) + ".md";
            String layoutInclude = "/functions/layout/" + name + ".md";
            // The group dirs don't always match functionGroupFor, so look for the shell that includes this layout.
            Path shell = null;
            String text = null;
            if (Files.isDirectory(shells)) {
                try (Stream<Path> groups = Files.list(shells)) {
                    for (Path candidate : groups.map(group -> group.resolve(fileName)).filter(Files::isRegularFile).toList()) {
                        String candidateText = Files.readString(candidate);
                        if (candidateText.contains(layoutInclude)) {
                            shell = candidate;
                            text = candidateText;
                            break;
                        }
                    }
                }
            }
            if (shell == null) {
                logger.info("Skipping page shell for [{}] because no shell includes its layout", name);
                return;
            }
            Path dir = shell.getParent();
            String group = dir.getFileName().toString();
            List<String> region = shellAppliesToRegion(
                testClass.getSimpleName(),
                makeAppliesToText(Arrays.asList(info.appliesTo()), info.preview(), false)
            );
            String spliced = spliceShellAppliesTo(text, region);
            if (spliced.equals(text)) {
                return;
            }
            // Assert mode compares against the shell to report the stale line. Write mode writes to a separate dir, so
            // Gradle copies back only the shells that changed.
            Path target = callbacks instanceof AssertCallbacks
                ? dir
                : PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("functions-operators-changed").resolve(group);
            callbacks.write(target, fileName.substring(0, fileName.length() - ".md".length()), "md", spliced, false);
        }

        private String addInclude(String section) {
            return """

                :::{include} ../$SECTION$/$NAME$.md
                :::
                """.replace("$NAME$", name).replace("$SECTION$", section);
        }

        private ObservabilityTier getObservabilityTier() {
            SupportsObservabilityTier supportsObservabilityTier = definition.clazz().getAnnotation(SupportsObservabilityTier.class);
            return supportsObservabilityTier != null ? supportsObservabilityTier.tier() : null;
        }
    }

    /** Operator specific docs generating, since it is currently quite different from the function docs generating */
    public static class OperatorsDocsSupport extends DocsV3Support {
        private final OperatorConfig op;

        private OperatorsDocsSupport(String name, Class<?> testClass, Callbacks callbacks) {
            this(name, testClass, OPERATORS.get(name), () -> AbstractFunctionTestCase.docsSignatures(testClass), callbacks);
        }

        public OperatorsDocsSupport(
            String name,
            Class<?> testClass,
            OperatorConfig op,
            Supplier<Set<TypeSignature>> signatures,
            Callbacks callbacks
        ) {
            super("operators", name, testClass, signatures, callbacks);
            this.op = op;
        }

        /**
         * Operator snippets are included inside H3 sections on operators.md
         * (H1 page → H2 category → H3 operator). Using H2 for sub-sections like
         * "Supported types" would break the heading hierarchy, so bold text is used instead.
         */
        @Override
        protected String formatSectionTitle(String title) {
            return "**" + title + "**\n\n";
        }

        @Override
        public void renderSignature() throws IOException {
            if (callbacks.supportsRendering() == false) {
                return;
            }
            String rendered = (switch (op.category()) {
                case BINARY -> RailRoadDiagram.infixOperator("lhs", op.symbol(), "rhs");
                case UNARY -> RailRoadDiagram.prefixOperator(op.symbol(), "v");
                case SEARCH -> RailRoadDiagram.infixOperator("field", op.symbol(), "query");
                case NULL_PREDICATES -> RailRoadDiagram.suffixOperator("field", op.symbol());
                case IN -> RailRoadDiagram.infixOperator("field", op.symbol(), "values");
                case LIKE_AND_RLIKE -> RailRoadDiagram.infixOperator("field", op.symbol(), "pattern");
                case CAST -> RailRoadDiagram.infixOperator("field", op.symbol(), "type");
                default -> buildFunctionSignatureSvg();
            });
            if (rendered == null) {
                logger.info("Skipping rendering signature because the operator isn't registered");
            } else {
                logger.info("Writing operator signature");
                writeToTempImageDir(rendered);
            }
        }

        @Override
        public void renderDocs() throws Exception {
            Constructor<?> ctor = constructorWithFunctionInfo(op.clazz());
            if (ctor != null) {
                FunctionInfo functionInfo = ctor.getAnnotation(FunctionInfo.class);
                assert functionInfo != null;
                renderDocsForOperators(op.name(), op.titleName(), ctor, functionInfo, op.variadic(), getObservabilityTier());
            } else {
                logger.info("Skipping rendering docs for operator '" + op.name() + "' with no @FunctionInfo");
            }
        }

        void renderDocsForNegatedOperators(Constructor<?> ctor, Function<String, String> description) throws Exception {
            String baseName = name.toLowerCase(Locale.ROOT).replace("not ", "");
            OperatorConfig op = OPERATORS.get(baseName);
            assert op != null;
            FunctionInfo orig = ctor.getAnnotation(FunctionInfo.class);
            assert orig != null;
            FunctionInfo functionInfo = new FunctionInfo() {
                @Override
                public Class<? extends Annotation> annotationType() {
                    return orig.annotationType();
                }

                @Override
                public String operator() {
                    return name;
                }

                @Override
                public String[] returnType() {
                    return orig.returnType();
                }

                @Override
                public Signature[] signatures() {
                    return orig.signatures();
                }

                @Override
                public boolean preview() {
                    return orig.preview();
                }

                @Override
                public boolean tsdbCompatible() {
                    return orig.tsdbCompatible();
                }

                @Override
                public FunctionAppliesTo[] appliesTo() {
                    return orig.appliesTo();
                }

                @Override
                public String description() {
                    return description.apply(orig.description().replace(baseName, name));
                }

                @Override
                public String briefSummary() {
                    return orig.briefSummary();
                }

                @Override
                public String detailedDescription() {
                    return "";
                }

                @Override
                public String note() {
                    return orig.note().replace(baseName, name);
                }

                @Override
                public String appendix() {
                    return orig.appendix().replace(baseName, name);
                }

                @Override
                public int depthOffset() {
                    return orig.depthOffset();
                }

                @Override
                public FunctionType type() {
                    return orig.type();
                }

                @Override
                public Example[] examples() {
                    // throw away examples
                    return new Example[] {};
                }
            };
            String name = "not_" + baseName;
            renderDocsForOperators(name, null, ctor, functionInfo, op.variadic(), getObservabilityTier());
        }

        void renderDocsForOperators(
            String name,
            String titleName,
            Constructor<?> ctor,
            FunctionInfo info,
            boolean variadic,
            ObservabilityTier observabilityTier
        ) throws Exception {
            renderKibanaInlineDocs(name, titleName, info);

            var params = ctor.getParameters();

            List<EsqlFunctionRegistry.ArgSignature> args = new ArrayList<>(params.length);
            for (int i = 1; i < params.length; i++) { // skipping 1st argument, the source
                if (Configuration.class.isAssignableFrom(params[i].getType()) == false) {
                    MapParam mapParamInfo = params[i].getAnnotation(MapParam.class);
                    if (mapParamInfo != null) {
                        args.add(mapParam(mapParamInfo));
                    } else {
                        org.elasticsearch.xpack.esql.expression.function.Param paramInfo = params[i].getAnnotation(
                            org.elasticsearch.xpack.esql.expression.function.Param.class
                        );
                        args.add(paramInfo != null ? param(paramInfo, false) : paramWithoutAnnotation(params[i].getName()));
                    }
                }
            }
            renderKibanaFunctionDefinition(name, titleName, info, args, variadic, observabilityTier);
            renderBriefSummary(info.briefSummary());
            renderDetailedDescription(info.detailedDescription(), info.note());
            renderTypes(name, args);
            renderExamples(info);
            // TODO: Consider rendering more for operators, like layout, which is currently static
        }

        void renderDetailedDescription(String detailedDescription, String note) throws IOException {
            StringBuilder body = new StringBuilder();
            if (Strings.isNullOrEmpty(detailedDescription) == false) {
                detailedDescription = replaceLinks(detailedDescription.trim());
                body.append(detailedDescription).append("\n");
            }

            if (Strings.isNullOrEmpty(note) == false) {
                body.append("\n::::{note}\n").append(replaceLinks(note)).append("\n::::\n\n");
            }
            if (body.isEmpty() == false) {
                String rendered = docsWarning() + body + "\n";
                logger.info("Writing detailed description for [{}]", name);
                logger.debug("{}", rendered);
                writeToTempSnippetsDir("detailedDescription", rendered);
            }
        }

        private ObservabilityTier getObservabilityTier() {
            if (op != null) {
                SupportsObservabilityTier supportsObservabilityTier = op.clazz().getAnnotation(SupportsObservabilityTier.class);
                if (supportsObservabilityTier != null) {
                    return supportsObservabilityTier.tier();
                }
            }
            return null;
        }
    }

    /** Command specific docs generating, currently very empty since we only render kibana definition files */
    public static class CommandsDocsSupport extends DocsV3Support {
        private final LogicalPlan command;
        private List<EsqlFunctionRegistry.ArgSignature> args;
        private final XPackLicenseState licenseState;
        private final ObservabilityTier observabilityTier;

        /** Used in CommandLicenseTests to generate Kibana docs with licensing information for commands */
        public CommandsDocsSupport(
            String name,
            Class<?> testClass,
            LogicalPlan command,
            XPackLicenseState licenseState,
            ObservabilityTier observabilityTier,
            Callbacks callbacks
        ) {
            super("commands", name, testClass, Set::of, callbacks);
            this.command = command;
            this.licenseState = licenseState;
            this.observabilityTier = observabilityTier;
        }

        /** Used in LookupJoinTypesIT to generate table of supported types for join field */
        public CommandsDocsSupport(
            String name,
            Class<?> testClass,
            LogicalPlan command,
            List<EsqlFunctionRegistry.ArgSignature> args,
            Supplier<Set<TypeSignature>> signatures,
            Callbacks callbacks
        ) {
            super("commands", name, testClass, signatures, callbacks);
            this.command = command;
            this.args = args;
            this.licenseState = null;
            this.observabilityTier = null;
        }

        @Override
        public void renderDocs() throws Exception {
            // Currently we only render either signatures or kibana definition files,
            // but we could expand to rendering much more if we decide to
            if (args != null) {
                renderTypes(name, args);
            }
            if (licenseState != null) {
                renderKibanaCommandDefinition();
            }
        }

        void renderKibanaCommandDefinition() throws Exception {
            try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint().lfAtEnd().startObject()) {
                builder.field("comment", docsWarning("DocsV3Support"));
                builder.field("type", "command");
                builder.field("name", name);
                License.OperationMode license = licenseState.getOperationMode();
                if (license != null && license != License.OperationMode.BASIC) {
                    builder.field("license", license.toString());
                }
                if (observabilityTier != null && observabilityTier != ObservabilityTier.LOGS_ESSENTIALS) {
                    builder.field("observability_tier", observabilityTier.toString());
                }
                renderOutputBlock(builder, command);
                String rendered = Strings.toString(builder.endObject());
                logger.info("Writing kibana command definition for [{}]", name);
                logger.debug("{}", rendered);
                writeToTempKibanaDir("definition", "json", rendered);
            }
        }

        /**
         * Package prefix under which the {@code <Command>OutputFields} reflection targets live, in the
         * ES|QL test sourceset alongside {@code CommandLicenseTests}.
         */
        private static final String OUTPUT_FIELDS_PACKAGE = "org.elasticsearch.xpack.esql.plan.logical.";

        /**
         * Renders the "output" block by finding a public static {@code renderOutput(XContentBuilder)}
         * method on the matching {@code <Command>OutputFields} class and calling it. Commands without a
         * matching class or without that method render nothing.
         */
        private static void renderOutputBlock(XContentBuilder builder, LogicalPlan command) throws IOException {
            Class<?> outputFieldsClass = findOutputFieldsClass(command);
            if (outputFieldsClass == null) {
                return;
            }
            try {
                Method m = outputFieldsClass.getMethod("renderOutput", XContentBuilder.class);
                if (Modifier.isStatic(m.getModifiers()) == false) {
                    return;
                }
                m.invoke(null, builder);
            } catch (NoSuchMethodException e) {
                return;
            } catch (InvocationTargetException e) {
                if (e.getCause() instanceof IOException ioe) {
                    throw ioe;
                }
                throw new RuntimeException(e);
            } catch (ReflectiveOperationException e) {
                throw new RuntimeException(e);
            }
        }

        /**
         * Finds the {@code <Command>OutputFields} reflection target for the given command by naming
         * convention, avoiding a per-command switch statement or a dependency on the command's own package.
         * Returns {@code null} if no such class exists, meaning the command has no known output schema.
         */
        private static Class<?> findOutputFieldsClass(LogicalPlan command) {
            String className = OUTPUT_FIELDS_PACKAGE + command.getClass().getSimpleName() + "OutputFields";
            try {
                return Class.forName(className);
            } catch (ClassNotFoundException e) {
                return null;
            }
        }

        @Override
        boolean renderTypes(String name, List<EsqlFunctionRegistry.ArgSignature> args) throws IOException {
            assert args.size() == 2;
            StringBuilder header = new StringBuilder("| ");
            StringBuilder separator = new StringBuilder("| ");
            List<String> argNames = args.stream().map(EsqlFunctionRegistry.ArgSignature::name).toList();
            for (String arg : argNames) {
                header.append(arg).append(" | ");
                separator.append("---").append(" | ");
            }

            Map<String, List<String>> compactedTable = new TreeMap<>();
            for (TypeSignature sig : this.signatures.get()) {
                if (shouldHideSignature(sig.argTypes(), sig.returnType())) {
                    continue;
                }
                String mainType = sig.argTypes().getFirst().dataType().esNameIfPossible();
                String secondaryType = sig.argTypes().get(1).dataType().esNameIfPossible();
                List<String> secondaryTypes = compactedTable.computeIfAbsent(mainType, (k) -> new ArrayList<>());
                secondaryTypes.add(secondaryType);
            }

            List<String> table = new ArrayList<>();
            for (Map.Entry<String, List<String>> sig : compactedTable.entrySet()) {
                String row = "| " + sig.getKey() + " | " + String.join(", ", sig.getValue()) + " |";
                table.add(row);
            }
            Collections.sort(table);
            if (table.isEmpty()) {
                logger.info("Warning: No table of types generated for [{}]", name);
                return false;
            }

            String rendered = docsWarning() + """
                ## Supported types

                """ + header + "\n" + separator + "\n" + String.join("\n", table) + "\n\n";
            logger.info("Writing function types for [{}]", name);
            logger.debug("{}", rendered);
            writeToTempSnippetsDir("types", rendered);
            return true;
        }
    }

    public static class SettingsTocDocsSupport extends DocsV3Support {

        private final Collection<QuerySettingDef<?>> settings;

        public SettingsTocDocsSupport(List<QuerySettingDef<?>> settings, Class<?> testClass, Callbacks callbacks) {
            super("settings", "toc", testClass, Set::of, callbacks);
            this.settings = settings;
        }

        @Override
        public void renderDocs() throws Exception {
            StringBuilder builder = new StringBuilder();
            builder.append(docsWarning());

            for (QuerySettingDef<?> setting : settings) {
                if (setting.snapshotOnly()) {
                    continue;
                }
                builder.append(":::{include} ");
                builder.append(setting.name());
                builder.append(".md\n");
                builder.append(":::\n\n");
            }

            String rendered = builder.toString();
            logger.debug("{}", rendered);
            writeToTempSettingsDir(rendered);
        }
    }

    public static class SettingsDocsSupport extends DocsV3Support {

        /** The version that introduced the {@code settings} object of the request body. */
        private static final String BODY_STACK_SINCE = "9.5";

        /**
         * Settings that joined the {@code settings} object of the request body after it was introduced, which is the
         * version they are tagged with instead. {@code unmapped_fields} was {@code SET}-only until 9.7, and {@code param_any_value}
         * has been in the request body since it was released, in 9.7.
         */
        private static final Map<String, String> BODY_STACK_SINCE_OVERRIDES = Map.of("unmapped_fields", "9.7", "param_any_value", "9.7");

        private final QuerySettingDef<?> setting;

        public SettingsDocsSupport(QuerySettingDef<?> setting, Class<?> testClass, Callbacks callbacks) {
            super("settings", setting.name(), testClass, Set::of, callbacks);
            this.setting = setting;
        }

        @Override
        public void renderDocs() throws Exception {
            renderSettingDefinition();
            renderKibanaCommandDefinition();
        }

        private void renderSettingDefinition() throws IOException {
            if (setting.snapshotOnly()) {
                return;
            }

            org.elasticsearch.xpack.esql.expression.function.Param param = param(setting);
            MapParam mapParam = mapParam(setting);
            if (param == null && mapParam == null) {
                throw new IllegalStateException("Setting " + setting.name() + " is missing @Param or @MapParam annotation");
            }

            StringBuilder builder = new StringBuilder();

            builder.append(docsWarning());

            var settingName = param != null ? param.name() : mapParam.name();
            builder.append(Strings.format("### `%s` [esql-%s]\n", settingName, settingName));

            builder.append("```{applies_to}\n");
            // A setting whose availability is not derivable from preview/serverlessOnly states it on the annotation,
            // the same attribute the function docs already read. A setting belonging to a feature with its own
            // documented availability says what that feature's pages say instead of reporting its own lifecycle.
            String declaredAppliesTo = param != null ? param.applies_to() : mapParam.applies_to();
            String declaredSince = param != null ? param.since() : mapParam.since();
            checkAppliesToIsSelfSufficient(setting.name(), declaredAppliesTo, setting.serverlessOnly(), declaredSince);
            if (declaredAppliesTo.isEmpty() == false) {
                builder.append(declaredAppliesTo).append("\n");
            } else {
                builder.append("serverless: ");
                builder.append(setting.preview() ? "preview" : "ga");
                builder.append("\n");

                if (setting.serverlessOnly()) {
                    builder.append("stack: unavailable");
                } else {
                    builder.append("stack: ");
                    builder.append(setting.preview() ? "preview" : "ga");
                    if (declaredSince.isEmpty() == false) {
                        builder.append(" ");
                        builder.append(declaredSince);
                    }
                }
                builder.append("\n");
            }
            builder.append("```\n");

            builder.append(param != null ? param.description() : mapParam.description());
            builder.append("\n\n**Type**:");
            String[] types = param != null ? param.type() : new String[] { "map_param" };

            for (String type : types) {
                builder.append(" `").append(type).append("`");
            }
            builder.append("\n\n");
            builder.append(alsoSetIn(setting));

            if (mapParam != null) {
                EsqlFunctionRegistry.ArgSignature arg = EsqlFunctionRegistry.mapParam(mapParam);
                builder.append("Map entries:\n");

                Collection<EsqlFunctionRegistry.MapEntryArgSignature> mapParams = arg.mapParams().values();
                for (EsqlFunctionRegistry.MapEntryArgSignature mapArgSignature : mapParams) {
                    builder.append("- `").append(mapArgSignature.name()).append("` ");
                    if (mapArgSignature.appliesTo() != null && mapArgSignature.appliesTo().isEmpty() == false) {
                        builder.append("{applies_to}`").append(mapArgSignature.appliesTo()).append("` ");
                    }
                    builder.append("(`").append(mapArgSignature.type()).append("`): ");
                    builder.append(mapArgSignature.description()).append("\n");
                }
                builder.append("\n\n");
            }

            for (Example value : examples(setting)) {
                renderExample(value, builder);
            }

            String rendered = builder.toString();
            logger.info("Writing settings definition for [{}]", name);
            logger.debug("{}", rendered);
            writeToTempSettingsDir(rendered);
        }

        /**
         * The places a setting can be supplied besides {@code SET}: the request body, a cluster setting, or a view
         * definition. It is derived from the declarations in {@link QuerySettings} and {@link ViewQuerySettings#SETTINGS},
         * so the docs cannot claim a place that the code does not offer. The request body is documented under its
         * canonical {@code settings.<name>} key only, not under the top-level aliases that a few settings keep for
         * compatibility.
         * <p>
         * The code does not declare since which version a place is offered, so each place is tagged with the version it
         * was released in, which is the same for every setting that offers it. The one exception is listed in
         * {@link #BODY_STACK_SINCE_OVERRIDES}. A setting that is newer than its place is tagged by its own badge as well,
         * and a reader needs both.
         */
        static String alsoSetIn(QuerySettingDef<?> setting) {
            List<String> places = new ArrayList<>();
            if (setting.requestBody()) {
                String availability = setting.serverlessOnly()
                    ? "{applies_to}`serverless: ga`"
                    : "{applies_to}`stack: ga "
                        + BODY_STACK_SINCE_OVERRIDES.getOrDefault(setting.name(), BODY_STACK_SINCE)
                        + "+` {applies_to}`serverless: ga`";
                places.add("- the request body, as `settings." + setting.name() + "` " + availability);
            }
            if (setting.clusterSetting() != null) {
                places.add(
                    "- a cluster setting, `"
                        + setting.clusterSetting().getKey()
                        + "` {applies_to}`stack: ga 9.6+` {applies_to}`serverless: unavailable`"
                );
            }
            if (ViewQuerySettings.SETTINGS.contains(setting)) {
                places.add("- a view definition {applies_to}`stack: ga 9.6+` {applies_to}`serverless: ga`");
            }
            if (places.isEmpty()) {
                return "";
            }
            return "**Can also be set in**:\n" + String.join("\n", places) + "\n\n";
        }

        private void renderExample(Example example, StringBuilder builder) throws IOException {
            String exampleContent = loadExampleQuery(example);
            String exampleResult = loadExampleResult(example);
            if (exampleContent != null) {
                builder.append("#### Example\n\n");
                if (example.description().length() > 0) {
                    builder.append(example.description()).append("\n\n");
                }

                builder.append(exampleContent);
                builder.append("\n");
                if (exampleResult != null && exampleResult.isEmpty() == false) {
                    builder.append(exampleResult).append("\n");
                }
            }
        }

        public void renderKibanaCommandDefinition() throws Exception {
            org.elasticsearch.xpack.esql.expression.function.Param param = param(setting);
            MapParam mapParam = mapParam(setting);
            assert param != null || mapParam != null;

            try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint().lfAtEnd().startObject()) {
                builder.field("comment", docsWarning("DocsV3Support"));
                builder.field("name", param != null ? param.name() : mapParam.name());
                builder.field("type", param != null ? param.type() : "map_params");
                if (mapParam != null) {
                    EsqlFunctionRegistry.ArgSignature arg = EsqlFunctionRegistry.mapParam(mapParam);
                    builder.field(
                        "mapParams",
                        arg.mapParams()
                            .values()
                            .stream()
                            .map(mapArgSignature -> "{" + mapArgSignature + "}")
                            .collect(Collectors.joining(", "))
                    );
                }
                builder.field("serverlessOnly", setting.serverlessOnly());
                builder.field("preview", setting.preview());
                builder.field("snapshotOnly", setting.snapshotOnly());
                builder.field("description", param != null ? param.description() : mapParam.description());
                String rendered = Strings.toString(builder.endObject());
                logger.info("Writing kibana setting definition for [{}]", name);
                logger.debug("{}", rendered);
                writeToTempKibanaDir("definition", "json", rendered);
            }
        }

        private static MapParam mapParam(QuerySettingDef<?> def) {
            for (Field declaredField : QuerySettings.class.getFields()) {
                try {
                    if (declaredField != null && declaredField.get(null) == def) {
                        return declaredField.getAnnotation(MapParam.class);
                    }
                } catch (IllegalAccessException e) {
                    // do nothing
                }
            }
            return null;
        }

        /**
         * A declared {@code applies_to} replaces the whole badge, so every value the badge would otherwise derive is
         * discarded. Refuse the combinations where that loses a statement, rather than publishing a badge that drops
         * it: the docs-assert gate compares the emitter against the committed file, so a wrong badge passes green.
         * <p>
         * Stated as one function so the rule is executable and testable in one place; the renderer and
         * {@code QuerySettingsTests} both call it rather than each carrying a copy.
         */
        public static void checkAppliesToIsSelfSufficient(String name, String appliesTo, boolean serverlessOnly, String since) {
            if (appliesTo.isEmpty()) {
                return;
            }
            // renderSettingDefinition derives stack: unavailable for a serverlessOnly setting, and a declared
            // applies_to replaces that badge wholesale -- so declaring one must not quietly drop the statement.
            // Requiring the axis to be present is not enough: stack: ga names it and still contradicts it.
            // (serverlessOnly itself is only a deployment marker; QuerySettings reads it in applicableIn, which
            // feeds telemetry. What makes such a setting unavailable on stack is its own validator, as
            // project_routing's cross-project check does. This rule keeps the badge honest about that.)
            if (serverlessOnly && appliesTo.contains("stack: unavailable") == false) {
                throw new IllegalStateException(
                    "Setting ["
                        + name
                        + "] is serverlessOnly but its applies_to does not state stack: unavailable, which is what"
                        + " the derived badge would have stated. State stack: unavailable in applies_to."
                );
            }
            if (since.isEmpty() == false) {
                throw new IllegalStateException(
                    "Setting ["
                        + name
                        + "] declares both applies_to and since; applies_to carries the version, so since"
                        + " would never be read and the two could drift. Drop since."
                );
            }
        }

        private static org.elasticsearch.xpack.esql.expression.function.Param param(QuerySettingDef<?> def) {
            for (Field declaredField : QuerySettings.class.getFields()) {
                try {
                    if (declaredField != null && declaredField.get(null) == def) {
                        return declaredField.getAnnotation(org.elasticsearch.xpack.esql.expression.function.Param.class);
                    }
                } catch (IllegalAccessException e) {
                    // do nothing
                }
            }
            return null;
        }

        private static Example[] examples(QuerySettingDef<?> def) {
            for (Field declaredField : QuerySettings.class.getFields()) {
                try {
                    if (declaredField != null && declaredField.get(null) == def) {
                        return declaredField.getAnnotationsByType(Example.class);
                    }
                } catch (IllegalAccessException e) {
                    // do nothing
                }
            }
            return new Example[0];
        }
    }

    protected String buildFunctionSignatureSvg() throws IOException {
        return (definition != null) ? RailRoadDiagram.functionSignature(definition) : null;
    }

    void renderParametersList(List<EsqlFunctionRegistry.ArgSignature> args) throws IOException {
        StringBuilder builder = new StringBuilder();
        builder.append(docsWarning());
        builder.append("## Parameters\n");
        for (EsqlFunctionRegistry.ArgSignature arg : args) {
            String description = replaceLinks(arg.description());
            builder.append("\n`").append(arg.name()).append("`");
            if (arg.appliesTo() != null && arg.appliesTo().isEmpty() == false) {
                builder.append(" {applies_to}`").append(arg.appliesTo()).append("`");
            }
            builder.append("\n:   ").append(description).append('\n');
        }
        builder.append('\n');
        String rendered = builder.toString();
        logger.info("Writing parameters for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempSnippetsDir("parameters", rendered);
    }

    /**
     * Formats a section title (e.g. "Supported types", "Examples") for use in generated snippets.
     * Functions each have their own individual page, so H2 headings are appropriate here.
     * Override in subclasses where snippets are included into a different heading context —
     * see {@link OperatorsDocsSupport#formatSectionTitle}.
     */
    protected String formatSectionTitle(String title) {
        return "## " + title + "\n\n";
    }

    boolean renderTypes(String name, List<EsqlFunctionRegistry.ArgSignature> args) throws IOException {
        boolean showResultColumn = signatures.get().stream().map(TypeSignature::returnType).anyMatch(Objects::nonNull);
        StringBuilder header = new StringBuilder("| ");
        StringBuilder separator = new StringBuilder("| ");
        List<String> argNames = args.stream().map(EsqlFunctionRegistry.ArgSignature::name).toList();
        for (String arg : argNames) {
            header.append(arg).append(" | ");
            separator.append("---").append(" | ");
        }
        if (showResultColumn) {
            header.append("result |");
            separator.append("--- |");
        }

        List<String> table = new ArrayList<>();
        for (TypeSignature sig : this.signatures.get()) { // TODO flip to using sortedSignatures
            if (shouldHideSignature(sig.argTypes(), sig.returnType())) {
                continue;
            }
            if (sig.argTypes().size() > argNames.size()) { // skip variadic [test] cases (but not those with optional parameters)
                continue;
            }

            table.add(getTypeRow(args, sig, argNames, showResultColumn));
        }
        Collections.sort(table);
        if (table.isEmpty()) {
            logger.info("Warning: No table of types generated for [{}]", name);
            return false;
        }

        String rendered = docsWarning()
            + formatSectionTitle("Supported types")
            + header
            + "\n"
            + separator
            + "\n"
            + String.join("\n", table)
            + "\n\n";
        logger.info("Writing function types for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempSnippetsDir("types", rendered);
        return true;
    }

    /**
     * Gets the index of the first signature provided within the function parameters,
     * taking into consideration initial optional parameters.
     * <p>
     *     Used for functions like DATE_PARSE, with an optional parameter at the start.
     * </p>
     * @return The corresponding index of the first sig arg within the function parameters.
     *         {@code sig.argTypes().size() + initialProvidedParamIndex} will never exceed {@code args.size()}
     */
    public static int getFirstParametersIndexForSignature(List<EsqlFunctionRegistry.ArgSignature> args, TypeSignature sig) {
        int initialProvidedParamIndex = 0;

        // For functions like DATE_PARSE, with an optional parameter at the start, detect if it's being used or not
        // At least 1 missing parameter, with the first parameter being optional
        // Also when every parameter is optional, omitted parameters are trailing. COUNT is special because the parser also permits
        // omitting its first parameter, but any non-empty signature still starts with that parameter.
        if ((args.size() >= 2 && args.size() > sig.argTypes().size() && args.get(0).optional)
            && args.stream().anyMatch(arg -> arg.optional == false)) {
            assert args.get(1).optional == false : "This function isn't prepared to handle +1 optional parameters at the beginning";
            long optionalParameters = args.stream().filter(EsqlFunctionRegistry.ArgSignature::optional).count();
            if (
            // If no optional parameter is being provided, we know the first one is missing
            (args.size() - optionalParameters == sig.argTypes().size()) ||
            // If there are at least 2 params, ensure the second one matches the second function parameter.
            // If it doesn't match, it means the optional isn't filled.
            // This doesn't work for multiple initial optional parameters
                (sig.argTypes().size() >= 2
                    && Arrays.stream(args.get(1).type()).noneMatch(type -> sig.argTypes().get(1).dataType().typeName().equals(type)))) {
                initialProvidedParamIndex++;
            }
        }

        assert initialProvidedParamIndex + sig.argTypes().size() <= args.size()
            || args.stream().anyMatch(EsqlFunctionRegistry.ArgSignature::variadic)
            : "The calculated initialProvidedParamIndex exceeds the args size";
        return initialProvidedParamIndex;
    }

    private static String getTypeRow(
        List<EsqlFunctionRegistry.ArgSignature> args,
        TypeSignature sig,
        List<String> argNames,
        boolean showResultColumn
    ) {
        StringBuilder b = new StringBuilder("| ");

        int initialProvidedParamIndex = getFirstParametersIndexForSignature(args, sig);
        for (int i = 0; i < initialProvidedParamIndex; i++) {
            b.append("| ");
        }

        for (int i = 0; i < sig.argTypes().size(); i++) {
            Param param = sig.argTypes().get(i);
            EsqlFunctionRegistry.ArgSignature argSignature = args.get(initialProvidedParamIndex + i);
            if (argSignature.mapArg()) {
                b.append("named parameters");
            } else {
                b.append(param.dataType().esNameIfPossible());
                if (param.appliesTo() != null) {
                    b.append(FunctionDocsSupport.makeAppliesToText(param.appliesTo(), param.preview(), true));
                }
            }
            b.append(" | ");
        }
        b.append("| ".repeat(argNames.size() - sig.argTypes().size() - initialProvidedParamIndex));
        if (showResultColumn) {
            b.append(sig.returnType().esNameIfPossible());
            b.append(" |");
        }
        return b.toString();
    }

    void renderDescription(String description, String detailedDescription, String note) throws IOException {
        description = replaceLinks(description.trim());
        note = replaceLinks(note);
        String rendered = docsWarning() + """
            ## Description

            """ + description + "\n";

        detailedDescription = replaceLinks(detailedDescription.trim());
        if (Strings.isNullOrEmpty(detailedDescription) == false) {
            rendered += "\n" + detailedDescription + "\n";
        }

        if (Strings.isNullOrEmpty(note) == false) {
            rendered += "\n::::{note}\n" + note + "\n::::\n\n";
        }
        rendered += "\n";
        logger.info("Writing description for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempSnippetsDir("description", rendered);
    }

    void renderBriefSummary(String briefSummary) throws IOException {
        if (Strings.isNullOrEmpty(briefSummary)) {
            return;
        }
        String rendered = docsWarning() + briefSummary.trim() + "\n";
        logger.info("Writing brief summary for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempSnippetsDir("briefSummary", rendered);
    }

    protected boolean renderExamples(FunctionInfo info) throws IOException {
        if (info == null || info.examples().length == 0) {
            return false;
        }
        StringBuilder builder = new StringBuilder();
        builder.append(docsWarning());
        if (info.examples().length == 1) {
            builder.append(formatSectionTitle("Example"));
        } else {
            builder.append(formatSectionTitle("Examples"));
        }
        for (Example example : info.examples()) {
            if (example.applies_to().isEmpty() == false) {
                builder.append("```{applies_to}\n");
                builder.append(example.applies_to()).append("\n");
                builder.append("```\n\n");
            }
            if (example.description().isEmpty() == false) {
                builder.append(replaceLinks(example.description().trim()));
                builder.append("\n\n");
            }
            String exampleQuery = loadExampleQuery(example);
            String exampleResult = loadExampleResult(example);
            builder.append(exampleQuery).append("\n");
            if (exampleResult != null && exampleResult.isEmpty() == false) {
                builder.append(exampleResult).append("\n");
            }
            if (example.explanation().isEmpty() == false) {
                builder.append("\n");
                builder.append(replaceLinks(example.explanation().trim()));
                builder.append("\n\n");
            }
        }
        builder.append('\n');
        String rendered = builder.toString();
        logger.info("Writing examples for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempSnippetsDir("examples", rendered);
        return true;
    }

    void renderKibanaInlineDocs(String name, String titleName, FunctionInfo info) throws IOException {
        titleName = titleName == null ? name.replace("_", " ") : titleName;
        if (false == info.operator().isEmpty()
            && false == titleName.toUpperCase(Locale.ROOT).replaceAll("_", " ").equals(info.operator().toUpperCase(Locale.ROOT))) {
            titleName = titleName + " `" + info.operator() + "`";
        }
        StringBuilder builder = new StringBuilder();
        builder.append(docsWarning());
        builder.append("### ").append(titleName.toUpperCase(Locale.ROOT)).append("\n");
        String cleanedDesc = replaceLinks(info.description());
        cleanedDesc = removeAppliesToBlocks(cleanedDesc);
        builder.append(cleanedDesc).append("\n");

        if (Strings.isNullOrEmpty(info.note()) == false) {
            String cleanedNote = replaceLinks(info.note());
            cleanedNote = removeAppliesToBlocks(cleanedNote);
            builder.append("\nNote: ").append(cleanedNote).append("\n");
        }

        if (info.examples().length > 0) {
            List<Example> marked = Arrays.stream(info.examples()).filter(Example::kibanaInline).toList();
            assert marked.size() <= 1 : "[" + name + "] marks more than one example as kibanaInline";
            Example example = info.examples()[0];
            if (marked.isEmpty() == false) {
                example = marked.getFirst();
                assert example.description().isEmpty() == false : "the kibanaInline example of [" + name + "] needs a description";
                builder.append("\n").append(removeAppliesToBlocks(replaceLinks(example.description().trim()))).append("\n");
            }
            builder.append("\n```esql\n");
            builder.append(loadExample(example.file(), example.tag()));
            builder.append("\n```\n");
        }

        String rendered = builder.toString();
        logger.info("Writing kibana inline docs for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempKibanaDir("docs", "md", rendered);
    }

    void renderKibanaFunctionDefinition(
        String name,
        String titleName,
        FunctionInfo info,
        List<EsqlFunctionRegistry.ArgSignature> args,
        boolean variadic,
        ObservabilityTier observabilityTier
    ) throws Exception {

        try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint().lfAtEnd().startObject()) {
            builder.field("comment", docsWarningJson());
            if (false == info.operator().isEmpty()) {
                builder.field("type", "operator");
                builder.field("operator", info.operator());
                // TODO: Bring back this assertion
                // assertThat(isAggregation(), equalTo(false));
            } else {
                builder.field("type", switch (info.type()) {
                    case SCALAR -> "scalar";
                    case AGGREGATE -> "agg";
                    case TIME_SERIES_AGGREGATE -> "time_series_agg";
                    case GROUPING -> "grouping";
                });
            }
            builder.field("name", name);
            License.OperationMode license = licenseChecker.invoke(null);
            if (license != null && license != License.OperationMode.BASIC) {
                builder.field("license", license.toString());
            }
            if (observabilityTier != null && observabilityTier != ObservabilityTier.LOGS_ESSENTIALS) {
                builder.field("observability_tier", observabilityTier.toString());
            }
            if (titleName != null && titleName.equals(name) == false) {
                builder.field("titleName", titleName);
            }
            String cleanedDescription = removeAsciidocLinks(info.description());
            cleanedDescription = removeAppliesToBlocks(cleanedDescription);
            builder.field("description", cleanedDescription);
            if (Strings.isNullOrEmpty(info.note()) == false) {
                String cleanedNote = removeAsciidocLinks(info.note());
                cleanedNote = removeAppliesToBlocks(cleanedNote);
                builder.field("note", cleanedNote);
            }
            // TODO aliases

            builder.startArray("signatures");
            int minArgCount = (int) args.stream().filter(a -> false == a.optional()).count();
            for (TypeSignature sig : sortedSignatures()) {
                if (variadic && sig.argTypes().size() > args.size()) {
                    // For variadic functions we test much longer signatures, let’s just stop at the last one
                    continue;
                }
                if (sig.argTypes().size() < minArgCount) {
                    throw new IllegalArgumentException("signature " + sig.argTypes() + " is missing non-optional arg for " + args);
                }
                if (shouldHideSignature(sig.argTypes(), sig.returnType())) {
                    continue;
                }
                builder.startObject();
                int firstParameterIndex = getFirstParametersIndexForSignature(args, sig);
                builder.startArray("params");
                for (int i = 0; i < sig.argTypes().size(); i++) {
                    EsqlFunctionRegistry.ArgSignature arg = kibanaSignaturePatcher.invoke(args.get(i + firstParameterIndex));
                    builder.startObject();
                    builder.field("name", arg.name());
                    if (arg.mapArg()) {
                        builder.field("type", "function_named_parameters");
                        builder.field(
                            "mapParams",
                            arg.mapParams()
                                .values()
                                .stream()
                                .map(mapArgSignature -> "{" + mapArgSignature + "}")
                                .collect(Collectors.joining(", "))
                        );
                    } else {
                        builder.field("type", sig.argTypes().get(i).dataType().esNameIfPossible());
                    }
                    builder.field("optional", arg.optional());
                    String cleanedParamDesc = removeAppliesToBlocks(arg.description());
                    builder.field("description", cleanedParamDesc);
                    if (arg.hint != null) {
                        builder.startObject("hint");
                        if (arg.hint.entityType() != null) {
                            builder.field("entityType", arg.hint.entityType());
                        }
                        if (arg.hint.kind() != null) {
                            builder.field("kind", arg.hint.kind());
                        }
                        if (arg.hint.constraints() != null && arg.hint.constraints().size() > 0) {
                            builder.startObject("constraints");
                            for (Map.Entry<String, String> constraint : arg.hint.constraints().entrySet()) {
                                builder.field(constraint.getKey(), constraint.getValue());
                            }
                            builder.endObject();
                        }
                        if (arg.hint.allowedValues() != null && arg.hint.allowedValues().isEmpty() == false) {
                            builder.startArray("allowedValues");
                            for (String v : arg.hint.allowedValues()) {
                                builder.value(v);
                            }
                            builder.endArray();
                        }
                        builder.endObject();
                    }
                    builder.endObject();
                }
                builder.endArray();
                license = licenseChecker.invoke(sig.argTypes().stream().map(Param::dataType).toList());
                if (license != null && license != License.OperationMode.BASIC) {
                    builder.field("license", license.toString());
                }
                builder.field("variadic", variadic);
                builder.field("returnType", sig.returnType().esNameIfPossible());
                builder.endObject();
            }
            builder.endArray();

            if (info.examples().length > 0) {
                builder.startArray("examples");
                for (Example example : info.examples()) {
                    var loadedExample = loadExample(example.file(), example.tag());
                    if (loadedExample == null) {
                        throw new IllegalArgumentException(
                            "Failed to write Kibana function definition for function ["
                                + name
                                + "], example with tag ["
                                + example.tag()
                                + "] cannot be loaded."
                        );
                    }
                    builder.value(loadedExample);
                }
                builder.endArray();
            } else if (info.operator().isEmpty()) {
                // CI will fail in Kibana if we add a function with no examples
                throw new IllegalArgumentException(
                    "Failed to write Kibana function definition: no examples found for function [" + name + "]."
                );
            }
            builder.field("preview", info.preview());
            builder.field("snapshot_only", EsqlFunctionRegistry.isSnapshotOnly(name));
            if (info.tsdbCompatible() == false) {
                builder.field("tsdb_compatible", false);
            }

            String rendered = Strings.toString(builder.endObject());
            logger.info("Writing kibana function definition for [{}]", name);
            logger.debug("{}", rendered);
            writeToTempKibanaDir("definition", "json", rendered);
        }
    }

    private String removeAsciidocLinks(String asciidoc) {
        // Some docs have asciidoc links while others use the newer markdown, so we need to first replace asciidoc with markdown
        String md = replaceLinks(asciidoc);
        // Now replace the markdown with just the display text
        return md.replaceAll("\\[(\\s*`?[^]]+?`?\\s*)]\\(([^()\\s]+(?:\\([^()]*\\)[^()]*)*)\\)", "$1");
    }

    /**
     * Removes applies_to blocks from content intended for Kibana consumption.
     * Applies_to syntax like {applies_to}`stack: ga 9.1.0` should not appear in Kibana JSON files.
     */
    private static String removeAppliesToBlocks(String content) {
        if (content == null) {
            return null;
        }

        // Remove {applies_to}`...` blocks using regex
        // Matches: {applies_to}`anything` including backticks and content inside
        return content.replaceAll("\\s*\\{applies_to\\}`[^`]*`\\s*", "");
    }

    private List<TypeSignature> sortedSignatures() {
        List<TypeSignature> sortedSignatures = new ArrayList<>(signatures.get());
        sortedSignatures.sort((lhs, rhs) -> {
            int maxlen = Math.max(lhs.argTypes().size(), rhs.argTypes().size());
            for (int i = 0; i < maxlen; i++) {
                if (lhs.argTypes().size() <= i) {
                    return -1;
                }
                if (rhs.argTypes().size() <= i) {
                    return 1;
                }
                int c = lhs.argTypes().get(i).dataType().esNameIfPossible().compareTo(rhs.argTypes().get(i).dataType().esNameIfPossible());
                if (c != 0) {
                    return c;
                }
            }
            return lhs.returnType().esNameIfPossible().compareTo(rhs.returnType().esNameIfPossible());
        });
        return sortedSignatures;
    }

    protected boolean renderAppendix(String appendix) throws IOException {
        if (appendix.isEmpty()) {
            return false;
        }

        String rendered = docsWarning() + replaceLinks(appendix) + "\n";

        logger.info("Writing appendix for [{}]", name);
        logger.debug("{}", rendered);
        writeToTempSnippetsDir("appendix", rendered);
        return true;
    }

    private final HashMap<String, Map<String, String>> examples = new HashMap<>();

    protected String loadExampleQuery(Example example) throws IOException {
        return "```esql\n" + loadExample(example.file(), example.tag()) + "\n```\n";
    }

    protected String loadExampleResult(Example example) throws IOException {
        return loadExample(example.file(), example.tag() + "-result");
    }

    protected String loadExample(String csvSpec, String tag) throws IOException {
        if (examples.containsKey(csvSpec) == false) {
            var taggedExamples = loadExampleFile(csvSpec);
            examples.put(csvSpec, taggedExamples);
            return taggedExamples.get(tag);
        } else {
            return examples.get(csvSpec).get(tag);
        }
    }

    protected Map<String, String> loadExampleFile(String csvSpec) throws IOException {
        Map<String, String> taggedExamples = new HashMap<>();
        String csvFile = csvSpec.endsWith(".csv-spec") ? csvSpec : csvSpec + ".csv-spec";
        InputStream specInputStream = CsvTestsDataLoader.class.getResourceAsStream("/" + csvFile);
        if (specInputStream == null) {
            throw new IllegalArgumentException("Failed to find examples file [" + csvFile + "]");
        }
        try (BufferedReader spec = new BufferedReader(new InputStreamReader(specInputStream, StandardCharsets.UTF_8))) {

            String line;
            Pattern tagPattern = Pattern.compile("//\\s*(tag|end)::([\\w\\-_]+)\\[]");

            String currentTag = null;
            List<String> currentLines = null;

            while ((line = spec.readLine()) != null) {
                Matcher tagMatcher = tagPattern.matcher(line);
                if (tagMatcher.find()) {
                    String tagType = tagMatcher.group(1);
                    currentTag = tagMatcher.group(2);
                    if (tagType.equals("tag")) {
                        currentLines = new ArrayList<>();
                    } else if (tagType.equals("end")) {
                        if (currentLines == null) {
                            throw new IllegalArgumentException("End tag found, but no starting tag was found: " + line);
                        }
                        taggedExamples.put(currentTag, reformatExample(currentTag, currentLines));
                        currentLines = null;
                        currentTag = null;
                    }
                } else if (currentTag != null && currentLines != null) {
                    if (line.endsWith("\\;")) {
                        // Remove trailing backslash for settings lines
                        line = line.substring(0, line.length() - 2) + ";";
                    }
                    currentLines.add(line); // Collect lines within the block
                }
            }
        }
        return taggedExamples;
    }

    protected String reformatExample(String tag, List<String> lines) {
        if (tag.endsWith("-result")) {
            StringBuilder sb = new StringBuilder();
            for (String line : lines) {
                sb.append(renderTableLine(line, sb.isEmpty()));
            }
            return sb.toString();
        } else {
            return lines.stream().map(l -> l.stripTrailing().replaceAll("\\\\", "\\\\\\\\")).collect(Collectors.joining("\n"));
        }
    }

    private String renderTableLine(String line, boolean header) {
        String[] columns = line.split("\\|");
        if (header) {
            return renderTableLine(columns) + renderTableSpacerLine(columns.length);
        } else {
            return renderTableLine(columns);
        }
    }

    private String renderTableLine(String[] columns) {
        StringBuilder sb = new StringBuilder();
        sb.append("| ");
        for (int i = 0; i < columns.length; i++) {
            if (i > 0) {
                sb.append(" | ");
            }
            String cell = columns[i].trim();
            // Unescape RFC 4180 CSV-quoted values that contain doubled quotes ("").
            // In CSV spec results, a value like "{""key"":""val""}" uses outer " as field delimiters
            // and "" as escaped ". We strip the delimiters and unescape so JSON renders correctly
            // in docs (e.g. {"key":"value"} instead of {""key"":""value""}).
            // Simple quoted values like "POINT(...)" have no "" inside and are left unchanged.
            if (cell.startsWith("\"") && cell.endsWith("\"") && cell.substring(1, cell.length() - 1).contains("\"\"")) {
                cell = cell.substring(1, cell.length() - 1).replace("\"\"", "\"");
            }
            // Some cells have regex content (see CATEGORIZE), so we need to escape this
            sb.append(cell.replaceAll("\\.\\*", ".\\\\*"));
        }
        return sb.append(" |\n").toString();
    }

    private String renderTableSpacerLine(int columns) {
        StringBuilder sb = new StringBuilder();
        sb.append("| ");
        for (int i = 0; i < columns; i++) {
            if (i > 0) {
                sb.append(" | ");
            }
            sb.append("---");
        }
        return sb.append(" |\n").toString();
    }

    public static Callbacks callbacksFromSystemProperty() {
        String prop = System.getProperty("generateDocs");
        return switch (prop) {
            case "write" -> new WriteCallbacks();
            case "assert" -> new AssertCallbacks();
            default -> throw new IllegalArgumentException("unsupported value for generateDocs [" + prop + "]");
        };
    }

    public static class KibanaSignaturePatcher {
        private final Method staticMethod;

        public KibanaSignaturePatcher(Class<?> testClass) {
            Method staticMethod;
            try {
                staticMethod = testClass.getMethod("patchKibanaSignature", EsqlFunctionRegistry.ArgSignature.class);
            } catch (NoSuchMethodException e) {
                staticMethod = null;
            }
            this.staticMethod = staticMethod;
        }

        public EsqlFunctionRegistry.ArgSignature invoke(EsqlFunctionRegistry.ArgSignature fieldTypes) throws Exception {
            if (staticMethod == null) {
                return fieldTypes;
            }
            return (EsqlFunctionRegistry.ArgSignature) staticMethod.invoke(null, fieldTypes);
        }
    }
}
