/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.checks;

import org.codehaus.groovy.control.CompilationFailedException;
import org.elasticsearch.gradle.internal.conventions.problems.ElasticsearchBuildProblems;
import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.ProjectLayout;
import org.gradle.api.problems.Problem;
import org.gradle.api.problems.ProblemReporter;
import org.gradle.api.problems.Problems;
import org.gradle.api.problems.ThirdLevelProblemGroup;
import org.gradle.api.provider.MapProperty;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.inject.Inject;

/**
 * Validates repository {@code build.gradle} scripts against authoring guardrails.
 *
 * <p>Most rules and the execution-closure scan only apply to {@code build.gradle} files. Rules that guard against APIs
 * that must not be used anywhere in build logic (such as the Ant integration) also apply to the other script files
 * passed in {@link #getScriptFiles()}, e.g. settings scripts, precompiled script plugins and Groovy build logic sources.
 *
 * <p>The task is intentionally repository-wide and root-owned. Each rule produces structured
 * Gradle Problems so failures are visible in the problems report as well as the console output.
 */
@CacheableTask
public abstract class ValidateBuildGradleScriptsTask extends DefaultTask {

    private final Path repositoryRoot;
    private final File rootBuildFile;
    private final ProjectLayout projectLayout;
    private final ProblemReporter problemReporter;
    private final ThirdLevelProblemGroup problemGroup;

    @Inject
    public ValidateBuildGradleScriptsTask(ProjectLayout projectLayout, Problems problems) {
        this.repositoryRoot = projectLayout.getSettingsDirectory().getAsFile().toPath();
        this.rootBuildFile = projectLayout.getSettingsDirectory().file("build.gradle").getAsFile();
        this.projectLayout = projectLayout;
        this.problemReporter = problems.getReporter();
        this.problemGroup = ElasticsearchBuildProblems.BUILD_GRADLE_SCRIPTS.group(problems);
        setDescription("Validates build.gradle scripts against repository guardrails");
    }

    @InputFiles
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract ConfigurableFileCollection getScriptFiles();

    /**
     * Inline ignore entries configured by the root build, keyed by rule id.
     *
     * <p>Entries are either {@code path/to/build.gradle} to suppress all matches in that file, or
     * {@code path/to/build.gradle::N} to baseline exactly {@code N} matches and fail if the count grows or shrinks.
     */
    @Input
    public abstract MapProperty<String, List<String>> getIgnore();

    @OutputFile
    public File getOutputMarker() {
        return new File(projectLayout.getBuildDirectory().getAsFile().get(), "markers/" + getName());
    }

    @TaskAction
    public void validateScripts() throws IOException {
        List<ScriptRule> rules = buildRules();
        Set<IgnoreEntry> ignoredViolations = parseIgnoreEntries(getIgnore().getOrElse(java.util.Map.of()));
        Map<IgnoreKey, IgnoreEntry> ignoreEntriesByKey = indexIgnoreEntries(ignoredViolations);
        List<File> scriptFiles = getScriptFiles().getFiles().stream().sorted().toList();

        List<Problem> problems = new ArrayList<>();
        List<String> violations = new ArrayList<>();
        Map<IgnoreEntry, Integer> matchedIgnoredViolations = new LinkedHashMap<>();
        for (File scriptFile : scriptFiles) {
            if (scriptFile.isFile() == false) {
                continue;
            }
            String content = Files.readString(scriptFile.toPath(), StandardCharsets.UTF_8);
            validateFile(scriptFile, content, rules, ignoreEntriesByKey, matchedIgnoredViolations, problems, violations);
        }
        validateIgnoredViolations(ignoredViolations, matchedIgnoredViolations, problems, violations);

        if (problems.isEmpty() == false) {
            throw problemReporter.throwing(
                new GradleException(
                    "Found invalid build.gradle script validation results:"
                        + System.lineSeparator()
                        + String.join(System.lineSeparator(), violations)
                ),
                problems
            );
        }

        File marker = getOutputMarker();
        marker.getParentFile().mkdirs();
        Files.writeString(marker.toPath(), "done", StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    private List<ScriptRule> buildRules() {
        List<ScriptRule> rules = new ArrayList<>();
        addCrossProjectReferenceRules(rules);
        addDistributionBundledJdkRules(rules);
        addDistributionClosureAssignmentRules(rules);
        addDistributionExtClosureRules(rules);
        addAntUsageRules(rules);
        addEagerTestSeedRules(rules);
        addLegacyRestIntegTestTaskRules(rules);
        return rules;
    }

    /**
     * Adds the initial guardrails forbidding direct cross-project access from Groovy build scripts.
     */
    private void addCrossProjectReferenceRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                "cross-project-dereference",
                "Direct cross-project dereference in build.gradle",
                ValidateBuildGradleScriptsTask::isBuildScript,
                Pattern.compile("project\\s*\\(\\s*['\"]:[^'\"]+['\"]\\s*\\)\\s*\\."),
                "Build scripts must not read another project's model directly via project(\":path\").* because that couples "
                    + "project configuration and breaks isolated-project-safe authoring.",
                "Replace the dereference with a dependency, consumable configuration, published artifact, or explicit task input."
            )
        );
        rules.add(
            new ScriptRule(
                "cross-project-configuration",
                "Cross-project configuration closure in build.gradle",
                ValidateBuildGradleScriptsTask::isBuildScript,
                Pattern.compile("project\\s*\\(\\s*['\"]:[^'\"]+['\"]\\s*\\)\\s*\\{"),
                "Build scripts must not configure another project via project(\":path\") { ... } because configuration should live "
                    + "in the target project or a plugin applied there.",
                "Move the configuration into the target project or a shared plugin/convention applied by that project."
            )
        );
        rules.add(
            new ScriptRule(
                "cross-project-iteration",
                "Configuring all or sub projects from build.gradle",
                ValidateBuildGradleScriptsTask::isBuildScript,
                Pattern.compile("\\b(?:rootProject\\s*\\.\\s*)?(?:allprojects|subprojects)\\s*[{(]"),
                true,
                "allprojects { } and subprojects { } configure other projects' models from this script, which is not compatible "
                    + "with isolated projects and forces every project to be configured together.",
                "Move the configuration into a convention plugin applied by each project that needs it."
            )
        );
    }

    /**
     * Adds distribution-specific guardrails learned during the distribution build cleanup.
     */
    private void addDistributionBundledJdkRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                "distribution-bundled-jdk-source-of-truth",
                "Distribution scripts must use BundledJdkPlatforms for bundled-JDK platform availability",
                this::isDistributionBuildScript,
                Pattern.compile("\\bVersionProperties\\s*\\.\\s*(?:bundledJdkMajorVersion|getBundledJdkMajorVersion\\s*\\(\\s*\\))"),
                "Distribution build scripts must not derive bundled-JDK platform availability directly from "
                    + "VersionProperties.bundledJdkMajorVersion because that misses the pre-release runtime-JDK path "
                    + "and lets archive registration drift from bundled-JDK registration.",
                "Use BundledJdkPlatforms.bundledJdkMajor(buildParams) together with "
                    + "BundledJdkPlatforms.architecturesFor(...) or BundledJdkPlatforms.isSupported(...)."
            )
        );
    }

    /**
     * Adds a ratchet against growing the ad-hoc helper-closure surface in distribution scripts.
     */
    private void addDistributionClosureAssignmentRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                "distribution-closure-assignment",
                "Distribution scripts must not introduce helper closure assignments",
                this::isDistributionBuildScript,
                Pattern.compile("(?m)^[ \t]*(?:def\\s+)?[A-Za-z_][A-Za-z0-9_]*\\s*=\\s*\\{"),
                "Distribution build scripts should not define ad-hoc helper closures inline because that keeps "
                    + "build logic embedded in mutable Groovy scripts instead of tested plugin code and makes the "
                    + "script grow its own private API surface.",
                "Move the logic into a typed task, a plugin/helper class in build-tools-internal, or a regular method "
                    + "if the logic is purely local and temporary."
            )
        );
    }

    /**
     * Adds a ratchet against exporting script helper APIs via ext in distribution scripts.
     */
    private void addDistributionExtClosureRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                "distribution-ext-closure-api",
                "Distribution scripts must not export helper closures via ext",
                this::isDistributionBuildScript,
                Pattern.compile("(?m)^[ \t]*ext\\.[A-Za-z_][A-Za-z0-9_]*\\s*=\\s*\\{"),
                "Exporting helper closures from a distribution build script via ext creates a dynamic script API that is hard "
                    + "to discover, hard to refactor safely, and not covered by normal compiled-code checks.",
                "Move the shared behavior into a plugin, extension type, helper class, or typed task instead of exposing it via ext."
            )
        );
    }

    /**
     * Gradle 9.9 deprecated the Ant integration and Gradle 10 removes it, together with the Ant classes on the build
     * script classpath. This rule applies to all scanned script files, not only {@code build.gradle}.
     */
    private void addAntUsageRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                ANT_USAGE_RULE_ID,
                "Ant usage in build logic",
                path -> true,
                ANT_USAGE_PATTERN,
                true,
                "The Gradle Ant integration (ant.*, getAnt(), createAntBuilder(), AntBuilder, addToAntBuilder) is deprecated "
                    + "since Gradle 9.9 and removed in Gradle 10, which also removes the org.apache.tools.ant classes from the "
                    + "build script classpath.",
                "Use Gradle APIs instead: Copy/Sync tasks or FileSystemOperations for file operations, "
                    + "org.elasticsearch.gradle.internal.conventions.filters.ReplaceTokens / FixCrLfFilter for copy filters, "
                    + "or a typed task in build-tools-internal."
            )
        );
    }

    static final String ANT_USAGE_RULE_ID = "ant-usage";

    /**
     * Matches Ant usages in code (comments and string literal text are blanked out before matching, see
     * {@link #blankCommentsAndStrings(String)}): {@code ant.xyz},
     * {@code ant { }}, {@code ant(...)}, a read of the {@code ant} property of a project ({@code project.ant}), {@code getAnt()},
     * {@code createAntBuilder}, {@code addToAntBuilder}, the deprecated Gradle types {@code AntBuilder}, {@code AntTarget},
     * {@code AntBuilderAware} and {@code FileCollection.AntType}, and references to the {@code org.apache.tools.ant} or
     * {@code groovy.ant} packages.
     */
    static final Pattern ANT_USAGE_PATTERN = Pattern.compile(
        "(?:(?<![\\w$])ant\\s*[.({]|\\b(?:project|rootProject|getProject\\s*\\(\\s*\\))\\s*\\.\\s*ant\\b"
            + "|\\bgetAnt\\s*\\(|\\bcreateAntBuilder\\b|\\baddToAntBuilder\\b|\\bAntBuilder\\b|\\bAntBuilderAware\\b"
            + "|\\bAntTarget\\b|\\bAntType\\b"
            + "|\\borg\\.apache\\.tools\\.ant\\b|\\bgroovy\\.ant\\b)"
    );

    /**
     * Replaces line and block comments and the literal text of strings with spaces, keeping line breaks so that offsets and
     * line numbers are unchanged. This lets a rule match Groovy code only: an explanatory comment or a task description that
     * mentions an API is not reported. Recognised strings are single, double and triple quoted strings, slashy strings
     * ({@code /.../}) and dollar-slashy strings ({@code $/.../$}); a {@code /*} or {@code //} inside them does not start a
     * comment. The parts of a string that are code are kept: the {@code ${...}} and {@code $a.b.c} interpolations of GStrings
     * and a quoted method or property name after a dot ({@code project."createAntBuilder"()}).
     * <p>
     * This is a lexer, not a parser, so it uses heuristics. A {@code /} starts a slashy string only where a value is
     * expected, that is when the code before it does not end with an identifier, a number, a closing bracket or a string,
     * or when it ends with a keyword that is followed by a value, such as {@code return} or {@code case}.
     * A string without its closing delimiter is treated as code, so a misdetected string never hides the rest of the script.
     */
    static String blankCommentsAndStrings(String content) {
        GroovyCodeMasker masker = new GroovyCodeMasker(content);
        masker.code(false);
        return masker.result.toString();
    }

    /**
     * The lexer behind {@link #blankCommentsAndStrings(String)}.
     */
    private static final class GroovyCodeMasker {
        private enum Escapes {
            /** A backslash escapes the next character, as in quoted strings. */
            BACKSLASH,
            /** Only {@code \/} is an escape, as in slashy strings. */
            SLASH,
            /** {@code $$} and {@code $/} are escapes, as in dollar-slashy strings. */
            DOLLAR
        }

        private final String content;
        private final int length;
        private final StringBuilder result;
        private int pos;

        GroovyCodeMasker(String content) {
            this.content = content;
            this.length = content.length();
            this.result = new StringBuilder(length);
        }

        /**
         * Copies code, blanking comments and string literal text, up to the end of the content or, for the body of a
         * {@code ${...}} interpolation, up to and including the brace that closes it.
         */
        void code(boolean interpolation) {
            int depth = 0;
            while (pos < length) {
                char c = content.charAt(pos);
                if (content.startsWith("//", pos)) {
                    int end = content.indexOf('\n', pos);
                    blankUntil(end < 0 ? length : end);
                } else if (content.startsWith("/*", pos)) {
                    int end = content.indexOf("*/", pos + 2);
                    blankUntil(end < 0 ? length : end + 2);
                } else if (content.startsWith("$/", pos) && (pos == 0 || isIdentifierPart(content.charAt(pos - 1)) == false)) {
                    string("$/", "/$", true, true, Escapes.DOLLAR, false);
                } else if (c == '/' && valueExpected()) {
                    string("/", "/", true, true, Escapes.SLASH, false);
                } else if (c == '\'' || c == '"') {
                    String triple = String.valueOf(c).repeat(3);
                    String quote = content.startsWith(triple, pos) ? triple : String.valueOf(c);
                    // a quoted name after a dot is a method or property name, so it is code
                    boolean selector = lastCodeChar() == '.';
                    string(quote, quote, c == '"', quote.length() == 3, Escapes.BACKSLASH, selector);
                } else {
                    result.append(c);
                    pos++;
                    if (interpolation && c == '{') {
                        depth++;
                    } else if (interpolation && c == '}' && depth-- == 0) {
                        return;
                    }
                }
            }
        }

        /**
         * Masks the string literal at the current position. If the string has no closing delimiter, the opening character is
         * copied as code instead, so that a misdetected string does not hide the code after it.
         */
        private void string(String open, String close, boolean gString, boolean multiLine, Escapes escapes, boolean keepText) {
            int start = pos;
            int resultStart = result.length();
            result.append(open);
            pos += open.length();
            while (pos < length) {
                char c = content.charAt(pos);
                if (content.startsWith(close, pos)) {
                    result.append(close);
                    pos += close.length();
                    return;
                } else if (c == '\n' && multiLine == false) {
                    break;
                } else if (escapes == Escapes.BACKSLASH && c == '\\' && pos + 1 < length) {
                    text(2, keepText);
                } else if (escapes == Escapes.SLASH && content.startsWith("\\/", pos)) {
                    text(2, keepText);
                } else if (escapes == Escapes.DOLLAR && (content.startsWith("$$", pos) || content.startsWith("$/", pos))) {
                    text(2, keepText);
                } else if (gString && content.startsWith("${", pos)) {
                    result.append("${");
                    pos += 2;
                    code(true);
                } else if (gString && c == '$' && pos + 1 < length && Character.isJavaIdentifierStart(content.charAt(pos + 1))) {
                    // an unbraced interpolation of a dotted path such as $project.version
                    int end = pos + 1;
                    do {
                        end++;
                        while (end < length && Character.isJavaIdentifierPart(content.charAt(end)) && content.charAt(end) != '$') {
                            end++;
                        }
                    } while (end + 1 < length && content.charAt(end) == '.' && Character.isJavaIdentifierStart(content.charAt(end + 1)));
                    result.append(content, pos, end);
                    pos = end;
                } else {
                    text(1, keepText);
                }
            }
            // unterminated: treat the opening character as code and continue after it
            result.setLength(resultStart);
            pos = start;
            result.append(content.charAt(pos++));
        }

        /** Keywords after which Groovy expects a value, so a following {@code /} starts a slashy string. */
        private static final Set<String> VALUE_KEYWORDS = Set.of("return", "case", "assert", "throw", "in", "yield", "else");

        /**
         * Whether a {@code /} at the current position starts a slashy string rather than being a division.
         */
        private boolean valueExpected() {
            char last = lastCodeChar();
            if (last == 0) {
                return true;
            }
            if (isIdentifierPart(last)) {
                return VALUE_KEYWORDS.contains(lastCodeKeyword());
            }
            return ")]}'\"/".indexOf(last) < 0;
        }

        /**
         * Returns the identifier that the code copied so far ends with, or an empty string if it is a property or method
         * name after a dot (such as {@code foo.in}), which is not a keyword.
         */
        private String lastCodeKeyword() {
            int end = result.length();
            while (end > 0 && Character.isWhitespace(result.charAt(end - 1))) {
                end--;
            }
            int start = end;
            while (start > 0 && isIdentifierPart(result.charAt(start - 1))) {
                start--;
            }
            int before = start;
            while (before > 0 && Character.isWhitespace(result.charAt(before - 1))) {
                before--;
            }
            if (before > 0 && result.charAt(before - 1) == '.') {
                return "";
            }
            return result.substring(start, end);
        }

        /**
         * Returns the last non-whitespace character copied to the result, or {@code 0} if there is none. Comments are already
         * blanked in the result, so they are skipped.
         */
        private char lastCodeChar() {
            for (int i = result.length() - 1; i >= 0; i--) {
                char c = result.charAt(i);
                if (Character.isWhitespace(c) == false) {
                    return c;
                }
            }
            return 0;
        }

        private void text(int count, boolean keep) {
            for (int end = Math.min(length, pos + count); pos < end; pos++) {
                char c = content.charAt(pos);
                result.append(keep || c == '\n' ? c : ' ');
            }
        }

        private void blankUntil(int end) {
            text(end - pos, false);
        }

        private static boolean isIdentifierPart(char c) {
            return Character.isJavaIdentifierPart(c);
        }
    }

    /**
     * Adds a guardrail against reading the test seed at configuration time. The seed is a configuration cache input when
     * it is read while configuring, so a script that reads it ({@code get()}, {@code getOrNull()}, {@code getOrElse(...)}
     * or {@code orNull}), or reads {@code buildParams.random}, which is derived from it, makes every build with a new seed
     * miss the configuration cache. The rule follows the call chain from the provider, so a read inside a lazy closure such
     * as {@code map { ... }} is not flagged. The chain may continue on later lines, but each argument list or closure in it
     * must sit on one line, and the rule does not follow the provider through a variable.
     */
    private void addEagerTestSeedRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                "eager-test-seed",
                "Build scripts must not read the test seed at configuration time",
                ValidateBuildGradleScriptsTask::isBuildScript,
                Pattern.compile(
                    // the provider, then a chain of calls (arguments and closures on one line each, closures may hold ${...}),
                    // then a read. The whitespace before an argument list or closure sits inside the optional group: if two
                    // parts of the pattern could match the same whitespace, a failed match would backtrack exponentially.
                    "\\bbuildParams\\s*\\.\\s*(?:testSeedProvider\\b|getTestSeedProvider\\s*\\(\\s*\\)|random\\b|getRandom\\s*\\(\\s*\\))"
                        + "(?:\\s*\\.\\s*\\w+(?:\\s*\\([^()\\n]*\\)|\\s*\\{(?:[^{}\\n]|\\$\\{[^{}\\n]*\\})*\\})?)*?"
                        + "\\s*\\.\\s*(?:get\\s*\\(\\s*\\)|getOrNull\\s*\\(\\s*\\)|getOrElse\\s*\\(|orNull\\b)"
                ),
                "Calling get() on buildParams.testSeedProvider or buildParams.random reads the test seed while the build is "
                    + "configured. The seed then becomes a configuration cache input and changes with every build, so the "
                    + "configuration cache can never be reused.",
                "Keep the value lazy: map the provider (buildParams.testSeedProvider.map { seed -> ... }) and pass it to "
                    + "nonInputProperties.systemProperty, which reads it when the test JVM starts."
            )
        );
    }

    static final String LEGACY_REST_INTEG_TEST_TASK_RULE_ID = "legacy-rest-integ-test-task";

    /**
     * Matches references to the legacy REST integ test task types in code: {@code StandaloneRestIntegTestTask} and its
     * internal subtype {@code RestIntegTestTask}, whether imported, fully qualified or used as a task type. Comments and
     * string literal text are blanked out before matching.
     */
    static final Pattern LEGACY_REST_INTEG_TEST_TASK_PATTERN = Pattern.compile("\\b(?:Standalone)?RestIntegTestTask\\b");

    /**
     * Forbids usages of the legacy REST integ test task types. They are tied to the Gradle test-clusters framework,
     * which is replaced by JUnit rule based test clusters and plain {@code Test} tasks registered via
     * {@code restTests.register(...)}. The rule applies to all scanned script files, so neither build scripts nor
     * precompiled script plugins can use them. All usages have been migrated, so the rule does not accept ignore entries.
     * Compiled build logic is covered by {@code LegacyRestIntegTestTaskArchUnitSpec}.
     */
    private void addLegacyRestIntegTestTaskRules(List<ScriptRule> rules) {
        rules.add(
            new ScriptRule(
                LEGACY_REST_INTEG_TEST_TASK_RULE_ID,
                "Build logic must not use the legacy REST integ test task types",
                path -> true,
                LEGACY_REST_INTEG_TEST_TASK_PATTERN,
                true,
                "StandaloneRestIntegTestTask and RestIntegTestTask belong to the legacy Gradle test-clusters framework that is "
                    + "being removed. New REST integ tests must use JUnit rule based test clusters.",
                "Register a plain Test task via restTests.register(\"name\") { ... } (or apply elasticsearch.internal-java-rest-test "
                    + "/ elasticsearch.internal-yaml-rest-test) and define the cluster with an ElasticsearchCluster @ClassRule."
            )
        );
    }

    private void validateFile(
        File scriptFile,
        String content,
        List<ScriptRule> rules,
        Map<IgnoreKey, IgnoreEntry> ignoreEntriesByKey,
        Map<IgnoreEntry, Integer> matchedIgnoredViolations,
        List<Problem> problems,
        List<String> violations
    ) {
        String relativePath = relativize(scriptFile);
        for (ScriptRule rule : rules) {
            if (rule.appliesToPath().test(relativePath) == false) {
                continue;
            }
            Matcher matcher = rule.pattern().matcher(rule.codeOnly() ? blankCommentsAndStrings(content) : content);
            while (matcher.find()) {
                int lineNumber = lineNumber(content, matcher.start());
                String lineText = lineText(content, matcher.start()).trim();
                IgnoreEntry ignoreEntry = ignoreEntriesByKey.get(new IgnoreKey(rule.id(), relativePath));
                if (ignoreEntry != null && ignoreEntry.matchesConsumed(matchedIgnoredViolations.getOrDefault(ignoreEntry, 0)) == false) {
                    matchedIgnoredViolations.merge(ignoreEntry, 1, Integer::sum);
                    continue;
                }

                String label = "[" + rule.id() + "] " + relativePath + ":" + lineNumber;
                violations.add("- " + label + System.lineSeparator() + "  " + lineText);
                problems.add(
                    problemReporter.create(
                        problemGroup.problemId(rule.title()),
                        spec -> spec.contextualLabel(label)
                            .details(rule.details())
                            .lineInFileLocation(scriptFile.getAbsolutePath(), lineNumber)
                            .solution(rule.solution())
                    )
                );
            }
        }
        if (isBuildScript(relativePath)) {
            validateExecutionClosures(
                scriptFile,
                content,
                relativePath,
                ignoreEntriesByKey,
                matchedIgnoredViolations,
                problems,
                violations
            );
        }
    }

    private void validateExecutionClosures(
        File scriptFile,
        String content,
        String relativePath,
        Map<IgnoreKey, IgnoreEntry> ignoreEntriesByKey,
        Map<IgnoreEntry, Integer> matchedIgnoredViolations,
        List<Problem> problems,
        List<String> violations
    ) {
        final List<ExecutionClosureScanner.Finding> findings;
        try {
            findings = ExecutionClosureScanner.scan(relativePath, content);
        } catch (CompilationFailedException e) {
            String label = "[build-script-parse-failure] " + relativePath;
            violations.add("- " + label + System.lineSeparator() + "  " + e.getMessage());
            problems.add(
                problemReporter.create(
                    problemGroup.problemId("Cannot parse build.gradle for execution-closure validation"),
                    spec -> spec.contextualLabel(label)
                        .details(e.getMessage())
                        .fileLocation(scriptFile.getAbsolutePath())
                        .solution(
                            "Fix the Groovy syntax in this build.gradle; execution-closure validation cannot safely skip an unparsed script."
                        )
                )
            );
            return;
        }
        for (ExecutionClosureScanner.Finding finding : findings) {
            IgnoreEntry ignoreEntry = ignoreEntriesByKey.get(new IgnoreKey(ExecutionClosureScanner.RULE_ID, relativePath));
            if (ignoreEntry != null && ignoreEntry.matchesConsumed(matchedIgnoredViolations.getOrDefault(ignoreEntry, 0)) == false) {
                matchedIgnoredViolations.merge(ignoreEntry, 1, Integer::sum);
                continue;
            }
            String label = "[" + ExecutionClosureScanner.RULE_ID + "] " + relativePath + ":" + finding.line();
            violations.add("- " + label + " (" + finding.reference() + ")");
            problems.add(
                problemReporter.create(
                    problemGroup.problemId("Project-model reference in task execution closure"),
                    spec -> spec.contextualLabel(label)
                        .details(
                            "Direct "
                                + finding.reference()
                                + " access in doFirst/doLast/onlyIf is unsafe at execution time with the configuration cache."
                        )
                        .lineInFileLocation(scriptFile.getAbsolutePath(), finding.line(), finding.column())
                        .solution(
                            "Capture the required value at configuration time, or use a typed task with declared inputs and injected services."
                        )
                )
            );
        }
    }

    private void validateIgnoredViolations(
        Set<IgnoreEntry> ignoredViolations,
        Map<IgnoreEntry, Integer> matchedIgnoredViolations,
        List<Problem> problems,
        List<String> violations
    ) {
        for (IgnoreEntry ignoreEntry : ignoredViolations) {
            int matchedCount = matchedIgnoredViolations.getOrDefault(ignoreEntry, 0);
            if (ignoreEntry.isStale(matchedCount) == false) {
                continue;
            }
            String label = "[stale-ignore-entry] " + ignoreEntry.ruleId() + " -> " + ignoreEntry.displayValue();
            String details = ignoreEntry.expectedMatches() == null
                ? "The validateBuildGradleScripts ignore entry no longer matches any violation. Ignore entries must shrink as scripts are cleaned up."
                : String.format(
                    Locale.ROOT,
                    "The validateBuildGradleScripts counted ignore entry expected [%d] matches but found [%d]. Counted ignores must track the current baseline exactly.",
                    ignoreEntry.expectedMatches(),
                    matchedCount
                );
            violations.add("- " + label);
            problems.add(
                problemReporter.create(
                    problemGroup.problemId("Stale build.gradle validation ignore entry"),
                    spec -> spec.contextualLabel(label)
                        .details(details)
                        .fileLocation(rootBuildFile.getAbsolutePath())
                        .solution(
                            "Remove or update the stale ignore entry from the validateBuildGradleScripts task configuration in the root build.gradle file."
                        )
                )
            );
        }
    }

    private Set<IgnoreEntry> parseIgnoreEntries(java.util.Map<String, List<String>> rawEntries) {
        Set<IgnoreEntry> entries = new LinkedHashSet<>();
        rawEntries.forEach((ruleId, paths) -> {
            String trimmedRuleId = ruleId.trim();
            if (trimmedRuleId.isEmpty()) {
                throw new GradleException("Ignore rule ids must not be blank");
            }
            for (String path : paths) {
                String trimmedPath = path.trim();
                if (trimmedPath.isEmpty()) {
                    throw new GradleException(String.format(Locale.ROOT, "Ignore path for rule [%s] must not be blank", trimmedRuleId));
                }
                if (LEGACY_REST_INTEG_TEST_TASK_RULE_ID.equals(trimmedRuleId)) {
                    throw new GradleException(
                        String.format(
                            Locale.ROOT,
                            "[%s] does not accept ignore entries (found [%s]); register a plain Test task via "
                                + "restTests.register(...) instead",
                            trimmedRuleId,
                            trimmedPath
                        )
                    );
                }
                entries.add(parseIgnoreEntry(trimmedRuleId, trimmedPath));
            }
        });
        return entries;
    }

    private IgnoreEntry parseIgnoreEntry(String ruleId, String rawValue) {
        int countSeparator = rawValue.lastIndexOf("::");
        if (countSeparator < 0) {
            return new IgnoreEntry(ruleId, rawValue, null);
        }

        String relativePath = rawValue.substring(0, countSeparator).trim();
        String rawCount = rawValue.substring(countSeparator + 2).trim();
        if (relativePath.isEmpty()) {
            throw new GradleException(String.format(Locale.ROOT, "Ignore path for rule [%s] must not be blank", ruleId));
        }
        if (rawCount.isEmpty()) {
            throw new GradleException(String.format(Locale.ROOT, "Ignore count for rule [%s] must not be blank", ruleId));
        }

        final int count;
        try {
            count = Integer.parseInt(rawCount);
        } catch (NumberFormatException e) {
            throw new GradleException(
                String.format(Locale.ROOT, "Ignore count for rule [%s] must be an integer: [%s]", ruleId, rawValue),
                e
            );
        }
        if (count < 0) {
            throw new GradleException(
                String.format(Locale.ROOT, "Ignore count for rule [%s] must be non-negative: [%s]", ruleId, rawValue)
            );
        }
        return new IgnoreEntry(ruleId, relativePath, count);
    }

    private static Map<IgnoreKey, IgnoreEntry> indexIgnoreEntries(Set<IgnoreEntry> ignoredViolations) {
        Map<IgnoreKey, IgnoreEntry> byKey = new LinkedHashMap<>();
        for (IgnoreEntry ignoreEntry : ignoredViolations) {
            byKey.put(new IgnoreKey(ignoreEntry.ruleId(), ignoreEntry.relativePath()), ignoreEntry);
        }
        return byKey;
    }

    private String relativize(File file) {
        return repositoryRoot.relativize(file.toPath()).toString().replace(File.separatorChar, '/');
    }

    private static int lineNumber(String content, int offset) {
        int lineNumber = 1;
        for (int i = 0; i < offset; i++) {
            if (content.charAt(i) == '\n') {
                lineNumber++;
            }
        }
        return lineNumber;
    }

    private static boolean isBuildScript(String relativePath) {
        return relativePath.equals("build.gradle") || relativePath.endsWith("/build.gradle");
    }

    private boolean isDistributionBuildScript(String relativePath) {
        return relativePath.startsWith("distribution/") && isBuildScript(relativePath);
    }

    private static String lineText(String content, int offset) {
        int lineStart = content.lastIndexOf('\n', offset);
        int lineEnd = content.indexOf('\n', offset);
        int start = lineStart == -1 ? 0 : lineStart + 1;
        int end = lineEnd == -1 ? content.length() : lineEnd;
        return content.substring(start, end);
    }

    /**
     * @param codeOnly whether the pattern is matched against the script with comments and string literal text blanked out,
     *                 so that commented-out code, an explanatory comment or a description never counts as a violation
     */
    private record ScriptRule(
        String id,
        String title,
        Predicate<String> appliesToPath,
        Pattern pattern,
        boolean codeOnly,
        String details,
        String solution
    ) {
        ScriptRule(String id, String title, Predicate<String> appliesToPath, Pattern pattern, String details, String solution) {
            this(id, title, appliesToPath, pattern, false, details, solution);
        }
    }

    private record IgnoreKey(String ruleId, String relativePath) {}

    private record IgnoreEntry(String ruleId, String relativePath, Integer expectedMatches) {
        boolean matchesConsumed(int matchedCount) {
            return expectedMatches != null && matchedCount >= expectedMatches;
        }

        boolean isStale(int matchedCount) {
            return expectedMatches == null ? matchedCount == 0 : matchedCount != expectedMatches;
        }

        String displayValue() {
            return expectedMatches == null ? relativePath : relativePath + "::" + expectedMatches;
        }
    }
}
