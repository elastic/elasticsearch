/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.release;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParseProblemException;
import com.github.javaparser.ParseResult;
import com.github.javaparser.ParserConfiguration;
import com.github.javaparser.ParserConfiguration.LanguageLevel;
import com.github.javaparser.ast.CompilationUnit;
import com.github.javaparser.ast.body.VariableDeclarator;
import com.github.javaparser.ast.expr.MethodCallExpr;

import org.elasticsearch.gradle.Version;
import org.elasticsearch.gradle.VersionProperties;
import org.elasticsearch.gradle.internal.transport.TransportVersionResourcesService;
import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.gradle.api.provider.Property;
import org.gradle.api.services.ServiceReference;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.Optional;
import org.gradle.api.tasks.TaskAction;
import org.gradle.initialization.layout.BuildLayout;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import javax.inject.Inject;

import static org.elasticsearch.gradle.internal.release.AbstractVersionsTask.INDEX_VERSIONS_FILE_PATH;
import static org.elasticsearch.gradle.internal.release.AbstractVersionsTask.INDEX_VERSIONS_RECORD;

/**
 * Validates the ids in {@code IndexVersions.java}. Index version gates such as {@code onOrAfter(X)} assume that an index with a higher id
 * has every change gated at or below that id. A release branch breaks that assumption when it adds an id that skips ids main has, or that
 * main uses for a different change: 9.5.2 shipped {@code 9_111_0_00} without main's {@code 9_108_0_00} to {@code 9_110_0_00}.
 *
 * <p>Four checks run:
 * <ul>
 *   <li>Once the branch's {@code x.y.0} is released (listed in {@code IndexVersions.csv}), no id may have a higher server version part
 *   than the id {@code x.y.0} shipped with, so the branch can only add patch ids.</li>
 *   <li>The branch's own patch ids, those above its highest base id, must follow each other without a gap.</li>
 *   <li>In a PR build whose target branch is main, a release branch or the serverless patch branch, no id the target had at the commit the
 *   change branched from may be removed.</li>
 *   <li>In a PR build whose target branch is a release branch or the serverless patch branch, every id the change adds or changes must exist
 *   on main with the same name and Lucene version, and every main base id below the branch's highest id must exist on the branch.
 *   A base id the change adds must not follow a patch id, and a change that adds ids must raise the branch's highest id. Reads main, and
 *   the target branch at the commit the change branched from, from git.</li>
 * </ul>
 * The last two checks are skipped when git cannot find the commit the change branched from, such as in a clone too shallow to have it. The
 * target's head is all git has then, and it cannot tell an id the change removed from one the target gained after the change branched off.
 */
public abstract class ValidateIndexVersionsTask extends DefaultTask {

    private static final Logger logger = Logging.getLogger(ValidateIndexVersionsTask.class);

    // 9.5.2 shipped 9_111_0_00 without main's 9_108_0_00 to 9_110_0_00. IndexSettings#createdInStateful95 on main relies on 9.5 never
    // defining an id above 9_111_0_99, and main reads 9.5 indices wrongly if 9.5 defines any id between 9.5.0's 9_107_0_00 and 9_111_0_00.
    static final int FIRST_BASE_ID_9_5 = 9_107_0_00;
    static final Integer FROZEN_BASE_ID_9_5 = 9_111_0_00;
    static final Set<Integer> MISSING_FROM_MAIN_ON_9_5 = Set.of(9_108_0_00, 9_109_0_00, 9_110_0_00);

    // IndexVersions#FIRST_DETACHED_INDEX_VERSION. Lower ids use the format of releases before 8.11 and are never the id new indices get.
    static final int FIRST_DETACHED_ID = 8_500_000;

    // IndexVersions#NEW_INDEXVERSION_FORMAT. Lower ids have no patch part, so each one is a base id.
    static final int FIRST_PATCH_FORMAT_ID = 8_501_0_00;

    // appended once after all errors, since every error has the same cause and fix
    private static final String HOW_TO_FIX =
        "Do not remove an index version or renumber one to match main. On a release branch, add a patch id on main first and"
            + " then backport that exact line. See docs/internal/Versioning.md#backporting-an-index-version";

    private final Path rootDir;

    @Inject
    public ValidateIndexVersionsTask(BuildLayout layout) {
        rootDir = layout.getRootDirectory().toPath();
    }

    @ServiceReference("transportVersionResources")
    abstract Property<TransportVersionResourcesService> getGit();

    /** The serverless patch branch, from {@code org.elasticsearch.transport.patchBranch}; unset on repositories without one. */
    @Input
    @Optional
    public abstract Property<String> getPatchBranchName();

    @TaskAction
    public void validate() throws IOException {
        List<String> errors = check(
            VersionProperties.getElasticsearchVersion(),
            Files.readString(rootDir.resolve(INDEX_VERSIONS_FILE_PATH)),
            Files.readString(rootDir.resolve(INDEX_VERSIONS_RECORD)),
            // only PR builds compare with main, so a change on main never blocks a release branch's builds after merge
            System.getenv("BUILDKITE_PULL_REQUEST_BASE_BRANCH"),
            getPatchBranchName().getOrNull(),
            () -> getGit().get().getFileFromElasticBranch("main", INDEX_VERSIONS_FILE_PATH),
            // the target as the change branched from it, since CI builds the change without merging the target's later commits into it
            () -> getGit().get().getFileFromBaseRef(INDEX_VERSIONS_FILE_PATH),
            () -> getGit().get().baseRefIsTargetHead()
        );
        if (errors.isEmpty() == false) {
            throw new GradleException(String.join(System.lineSeparator(), errors) + System.lineSeparator() + HOW_TO_FIX);
        }
    }

    /**
     * Runs every check. {@code main} and {@code targetBase} return {@code IndexVersions.java} of main and of the target branch where the change branched off.
     * {@code main} is only called for targets compared with main, and {@code targetBase} also for main itself. {@code targetBaseIsHead} says
     * whether {@code targetBase} returned the target's head instead, because git could not find where the change branched off.
     */
    static List<String> check(
        Version version,
        String branchSource,
        String releasedVersionsCsv,
        String target,
        String patchBranch,
        Supplier<String> main,
        Supplier<String> targetBase,
        BooleanSupplier targetBaseIsHead
    ) {
        Map<Integer, String> branch = readDefinitions(branchSource);
        if (branch.isEmpty()) {
            return List.of("Found no index versions in IndexVersions.java, so this task can no longer parse it.");
        }
        boolean on95 = version.getMajor() == 9 && version.getMinor() == 5;
        Integer frozenBaseId = on95 ? FROZEN_BASE_ID_9_5 : firstReleaseBaseId(releasedVersionsCsv, version);
        List<String> errors = new ArrayList<>(checkOnlyPatchIdsAfterRelease(branch.keySet(), frozenBaseId));
        for (var definition : branch.entrySet()) {
            if (on95 && definition.getKey() > FIRST_BASE_ID_9_5 && definition.getKey() < FROZEN_BASE_ID_9_5) {
                errors.add(
                    String.format(
                        Locale.ROOT,
                        "Index version [%s] must stay off 9.5, which went from [%s] to [%s]. Add a patch id of [%s] instead.",
                        label(definition),
                        format(FIRST_BASE_ID_9_5),
                        format(FROZEN_BASE_ID_9_5),
                        format(FROZEN_BASE_ID_9_5)
                    )
                );
            }
        }
        errors.addAll(checkOwnPatchIdsContiguous(branch.keySet()));
        boolean followsMain = comparedWithMain(target, patchBranch);
        // main is included since serverless creates indices with main's highest id, and main has reused the id of a reverted change
        if (followsMain || "main".equals(target)) {
            // the target's head would report every id it gained after the change branched off as removed, so PRs behind it would fail
            if (targetBaseIsHead.getAsBoolean()) {
                logger.warn("Could not find the commit this change branched from [{}], so index versions are not compared with it", target);
                return errors;
            }
            Map<Integer, String> onTarget = readDefinitions(targetBase.get());
            errors.addAll(checkRemovedIds(branch.keySet(), onTarget));
            if (followsMain) {
                errors.addAll(checkAgainstMain(branch, onTarget, readDefinitions(main.get()), on95 ? MISSING_FROM_MAIN_ON_9_5 : Set.of()));
                errors.addAll(checkAddedIds(branch.keySet(), onTarget.keySet()));
            }
        }
        return errors;
    }

    /**
     * No id the target had may be removed. Once a commit is pushed, any build of it may have created indices with its ids, and an id that is
     * removed can later be reused for a different change, as main did with {@code 9_091_0_00}. Ids before 8.11's format are exempt, since
     * they are never the id new indices get. A wrong id that must go, such as one pushed without this check, needs this task changed.
     */
    static List<String> checkRemovedIds(Set<Integer> branch, Map<Integer, String> targetBase) {
        List<String> errors = new ArrayList<>();
        for (var definition : targetBase.entrySet()) {
            if (definition.getKey() >= FIRST_DETACHED_ID && branch.contains(definition.getKey()) == false) {
                errors.add(
                    String.format(
                        Locale.ROOT,
                        "Index version [%s] was removed. Builds that had it may have created indices with it, so it must stay and its id"
                            + " cannot be reused. To revert its change, keep this line and add a new index version, see REVERTING AN INDEX"
                            + " VERSION in IndexVersions.java.",
                        label(definition)
                    )
                );
            }
        }
        return errors;
    }

    /**
     * The branch's own patch ids, those above its highest base id, must follow each other without a gap, since main checks a patch's change with {@code between(PATCH, ...)}.
     * Checked on the branch alone rather than against main, so a gap on main cannot be copied to the branch. Patch ids of older branches are exempt, since a branch may take only some of them.
     */
    static List<String> checkOwnPatchIdsContiguous(Set<Integer> ids) {
        int highestBaseId = ids.stream().filter(id -> id % 100 == 0).max(Integer::compare).orElse(0);
        List<String> errors = new ArrayList<>();
        for (int id : ids) {
            if (id > highestBaseId && id >= FIRST_PATCH_FORMAT_ID && id % 100 != 0 && ids.contains(id - 1) == false) {
                errors.add(
                    String.format(
                        Locale.ROOT,
                        "Index version [%s] skips patch id [%s]. Patch ids of [%s] must follow each other.",
                        format(id),
                        format(id - 1),
                        format(highestBaseId)
                    )
                );
            }
        }
        return errors;
    }

    /**
     * Maps each index version id to its constant's name and Lucene version. The Lucene version is normalized, since main rewrites constants
     * such as {@code Version.LUCENE_9_12_1} to {@code parseUnchecked("9.12.1")} when Lucene drops them.
     */
    static Map<Integer, String> readDefinitions(String source) {
        Map<Integer, String> definitions = new TreeMap<>();
        // StaticJavaParser defaults to Java 11 syntax, which rejects e.g. pattern instanceof in IndexVersions.java
        ParseResult<CompilationUnit> parsed = new JavaParser(new ParserConfiguration().setLanguageLevel(LanguageLevel.JAVA_21)).parse(
            source
        );
        CompilationUnit unit = parsed.getResult()
            .filter(u -> parsed.isSuccessful())
            .orElseThrow(() -> new ParseProblemException(parsed.getProblems()));
        for (VariableDeclarator variable : unit.findAll(VariableDeclarator.class)) {
            variable.getInitializer()
                .filter(MethodCallExpr.class::isInstance)
                .map(MethodCallExpr.class::cast)
                .filter(call -> call.getNameAsString().equals("def") && call.getArguments().isEmpty() == false)
                .ifPresent(call -> {
                    // an id this task cannot read would escape every check
                    if (call.getArgument(0).isIntegerLiteralExpr() == false) {
                        throw new IllegalArgumentException(
                            "Index version ["
                                + variable.getNameAsString()
                                + "] must define its id as an integer literal, not ["
                                + call.getArgument(0)
                                + "]"
                        );
                    }
                    String lucene = call.getArgument(1)
                        .toString()
                        .replaceFirst("^Version\\.LUCENE_(\\d+)_(\\d+)_(\\d+)$", "$1.$2.$3")
                        .replaceFirst("^parseUnchecked\\(\"(.+)\"\\)$", "$1");
                    int id = call.getArgument(0).asIntegerLiteralExpr().asNumber().intValue();
                    // compared as text, so a Lucene version each branch resolves itself, such as Version.LATEST, could differ unnoticed
                    if (id != 0 && lucene.matches("\\d+\\.\\d+\\.\\d+") == false) {
                        throw new IllegalArgumentException(
                            "Index version ["
                                + variable.getNameAsString()
                                + "] must name its Lucene version, such as Version.LUCENE_10_4_0, not ["
                                + call.getArgument(1)
                                + "]"
                        );
                    }
                    definitions.put(id, variable.getNameAsString() + " (Lucene " + lucene + ")");
                });
        }
        return definitions;
    }

    /** The base id of the index version that {@code x.y.0} of the given version shipped with, or null if {@code x.y.0} is unreleased. */
    static Integer firstReleaseBaseId(String releasedVersionsCsv, Version version) {
        String prefix = version.getMajor() + "." + version.getMinor() + ".0,";
        for (String line : releasedVersionsCsv.split("\n")) {
            if (line.startsWith(prefix)) {
                int id = Integer.parseInt(line.substring(prefix.length()).strip());
                return id - id % 100;
            }
        }
        return null;
    }

    static List<String> checkOnlyPatchIdsAfterRelease(Iterable<Integer> ids, Integer frozenBaseId) {
        List<String> errors = new ArrayList<>();
        if (frozenBaseId == null) {
            return errors;
        }
        for (int id : ids) {
            if (id > frozenBaseId + 99) {
                errors.add(
                    String.format(
                        Locale.ROOT,
                        "Index version [%s] is above [%s], the base id this released branch is frozen at."
                            + " Add a patch id of [%s], up to [%s], instead.",
                        format(id),
                        format(frozenBaseId),
                        format(frozenBaseId),
                        format(frozenBaseId + 99)
                    )
                );
            }
        }
        return errors;
    }

    /**
     * Only ids the change adds or changes relative to {@code onTarget} must match main, so a rename on main does not fail every PR to a
     * release branch until it is backported. Unchanged ids are skipped even if main changed them in place: {@link #checkRemovedIds} only keeps main's ids present.
     * Ids before 8.11's format are exempt, as in {@link #checkRemovedIds}.
     */
    static List<String> checkAgainstMain(
        Map<Integer, String> branch,
        Map<Integer, String> onTarget,
        Map<Integer, String> main,
        Set<Integer> allowedMissing
    ) {
        List<String> errors = new ArrayList<>();
        int highestId = 0;
        for (var definition : branch.entrySet()) {
            highestId = Math.max(highestId, definition.getKey());
            if (definition.getKey() < FIRST_DETACHED_ID || definition.getValue().equals(onTarget.get(definition.getKey()))) {
                continue;
            }
            String onMain = main.get(definition.getKey());
            if (onMain == null) {
                errors.add("Index version [" + label(definition) + "] is not on main.");
            } else if (onMain.equals(definition.getValue()) == false) {
                errors.add(
                    "Index version [" + label(definition) + "] is [" + onMain + "] on main. If main changed it, backport that change."
                );
            }
        }
        // Every main base id below the branch's highest id must be on the branch. Patch ids below the branch's highest base id belong to
        // older branches, so they are exempt. Patch ids above it are this branch's own, which checkOwnPatchIdsContiguous checks.
        for (var definition : main.entrySet()) {
            int id = definition.getKey();
            boolean required = id >= FIRST_DETACHED_ID && id < highestId && (id < FIRST_PATCH_FORMAT_ID || id % 100 == 0);
            if (required && branch.containsKey(id) == false && allowedMissing.contains(id) == false) {
                errors.add(
                    "Index version [" + label(definition) + "] from main is missing, but this branch has [" + format(highestId) + "]."
                );
            }
        }
        return errors;
    }

    /**
     * A base id added to the branch must not follow a patch id above the target's highest base id, since main checks that patch's change with {@code between(PATCH, NEXT_BASE)}.
     * A change that adds ids must also raise the branch's highest id, which new indices are created with, or main cannot tell them apart from indices created before the change.
     */
    static List<String> checkAddedIds(Set<Integer> branch, Set<Integer> targetBase) {
        int targetHighestBase = targetBase.stream().filter(id -> id % 100 == 0).max(Integer::compare).orElse(0);
        int firstPatch = branch.stream()
            .filter(id -> id % 100 != 0 && id > targetHighestBase)
            .min(Integer::compare)
            .orElse(Integer.MAX_VALUE);
        List<String> errors = new ArrayList<>();
        for (int id : branch) {
            if (id % 100 == 0 && id > firstPatch && targetBase.contains(id) == false) {
                errors.add(
                    String.format(
                        Locale.ROOT,
                        "Index version [%s] cannot follow patch id [%s]: main checks that patch's change with between([%s], ...),"
                            + " which excludes [%s]. Add a patch id instead.",
                        format(id),
                        format(firstPatch),
                        format(firstPatch),
                        format(id)
                    )
                );
            }
        }
        List<Integer> added = branch.stream().filter(id -> id >= FIRST_DETACHED_ID && targetBase.contains(id) == false).sorted().toList();
        int targetHighest = targetBase.stream().max(Integer::compare).orElse(0);
        if (added.isEmpty() == false && Collections.max(added) < targetHighest) {
            errors.add(
                String.format(
                    Locale.ROOT,
                    "Index versions %s do not raise this branch's highest id [%s], so indices created with this change would still get [%s]"
                        + " and main could not tell that they have it. Also add a new patch id above [%s].",
                    added.stream().map(ValidateIndexVersionsTask::format).toList(),
                    format(targetHighest),
                    format(targetHighest),
                    format(targetHighest)
                )
            );
        }
        return errors;
    }

    /** Release branches and the serverless patch branch follow main. Other targets, such as main and stacked PR branches, may define new ids. */
    static boolean comparedWithMain(String targetBranch, String patchBranch) {
        return targetBranch != null && (targetBranch.matches("\\d+\\.\\d+") || targetBranch.equals(patchBranch));
    }

    static String label(Map.Entry<Integer, String> definition) {
        return definition.getValue() + " = " + format(definition.getKey());
    }

    static String format(int id) {
        return String.format(Locale.ROOT, "%d_%03d_%d_%02d", id / 1_000_000, id / 1000 % 1000, id / 100 % 10, id % 100);
    }
}
