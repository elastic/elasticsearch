/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.transport;

import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The state of the transport version resources before the current work, which they are compared against to find what the work
 * changed.
 *
 * <p>This is the merge-base of the target branch and HEAD. When the work merges main into a branch with commits of its own, such as
 * the lucene snapshot mirror, the merge-base of main and HEAD is used too, so transport versions brought in from main are not mistaken
 * for new ones. Callers cannot tell which applies.
 *
 * <p>Paths are relative to the transport resources directory, with forward slashes.
 */
final class TransportVersionResourcesState {

    static final String MAIN_BRANCH_NAME = "main";
    static final int DEFAULT_DIFF_CHUNK_SIZE = 500;

    private static final Logger logger = Logging.getLogger(TransportVersionResourcesState.class);

    /** Runs a git command relative to the transport resources directory, failing if it exits non-zero. */
    interface Git {
        String run(String... args);
    }

    private final Git git;
    private final String firstBase;
    private final String secondBase; // null when only the first base applies
    private final String originalBase; // the base holding the original version of resources
    private final int diffChunkSize;

    private Set<String> originalFiles;
    private Set<String> firstBaseFiles;
    private Set<String> changed;

    private TransportVersionResourcesState(Git git, String firstBase, String secondBase, int diffChunkSize) {
        this.git = git;
        this.firstBase = firstBase;
        this.secondBase = secondBase;
        this.originalBase = secondBase != null ? secondBase : firstBase;
        this.diffChunkSize = diffChunkSize;
    }

    /**
     * Resolve the base of the current work.
     *
     * <p>Main's merge-base is only used as a second base when it has diverged from the first base. If either is an ancestor of the
     * other there is nothing from main to discount, and work built on main that targets another branch must still fail.
     *
     * @param firstBase the ref of the first base
     * @param singleBaseOnly whether the first base was chosen explicitly, so a second base must not be considered
     * @param targetBranch the branch the current work will be merged into
     * @param developmentBranches the branches under development, ie main and the release branches, which never need a second base
     * @param mainRef the ref of the main branch, only requested when the target branch is not a development branch
     * @param diffChunkSize the maximum number of paths given to one git diff command
     */
    static TransportVersionResourcesState resolve(
        Git git,
        String firstBase,
        boolean singleBaseOnly,
        String targetBranch,
        Set<String> developmentBranches,
        Supplier<String> mainRef,
        int diffChunkSize
    ) {
        // main is its own base, and release branches never sync with main, so there is no need to look at main for them
        boolean secondBasePossible = singleBaseOnly == false && developmentBranches.contains(targetBranch) == false;
        String secondBase = secondBasePossible ? resolveSecondBase(git, firstBase, mainRef) : null;
        return new TransportVersionResourcesState(git, firstBase, secondBase, diffChunkSize);
    }

    private static String resolveSecondBase(Git git, String firstBase, Supplier<String> mainRefSupplier) {
        String mainRef = mainRefSupplier.get();
        String secondBaseSha = git.run("merge-base", mainRef, "HEAD").strip();

        // the first base may be a ref name rather than a sha, if the target merge-base could not be used
        String firstBaseSha = git.run("rev-parse", "--verify", firstBase + "^{commit}").strip();
        // the bases have diverged only if neither is an ancestor of the other, ie neither is their own merge-base
        String commonAncestor = git.run("merge-base", firstBaseSha, secondBaseSha).strip();
        if (commonAncestor.equals(firstBaseSha) || commonAncestor.equals(secondBaseSha)) {
            return null;
        }

        logger.info(
            "Target and main merge-bases have diverged; using main merge-base as second transport version base [{}] alongside target "
                + "merge-base [{}]",
            secondBaseSha,
            firstBaseSha
        );
        return secondBaseSha;
    }

    /** Return the paths changed by the current work, including untracked files. */
    synchronized Set<String> changed() {
        return getChanged();
    }

    /** Forget which paths changed, because the working tree was modified. */
    synchronized void invalidateChanged() {
        changed = null;
    }

    /** Return the paths which existed before the current work. */
    synchronized Set<String> upstreamPaths() {
        return getOriginalFiles();
    }

    /**
     * Return the git ref holding the original version of the given path, or null if it did not exist before the current work. With two
     * bases this is main's version, since a resource only on the target branch may still be renumbered when resolving a conflict.
     */
    synchronized String originalRef(String path) {
        return getOriginalFiles().contains(path) ? originalBase : null;
    }

    /**
     * Return the upper bound at the given path which new ids are generated after, or null if the path did not exist before the current
     * work. This is the latest upper bound from before the work, which may be newer than the original version of the path, so that a
     * new id never reuses one the target branch has already allocated.
     */
    synchronized TransportVersionUpperBound upperBoundToGenerateFrom(String path) {
        if (getOriginalFiles().contains(path) == false) {
            return null;
        }
        TransportVersionUpperBound upperBound = readUpperBound(originalBase, path);
        if (secondBase != null && getFirstBaseFiles().contains(path)) {
            // the target branch may have allocated ids main has not seen yet
            TransportVersionUpperBound targetUpperBound = readUpperBound(firstBase, path);
            if (targetUpperBound.definitionId().complete() > upperBound.definitionId().complete()) {
                upperBound = targetUpperBound;
            }
        }
        return upperBound;
    }

    private TransportVersionUpperBound readUpperBound(String ref, String path) {
        String content = git.run("show", ref + ":./" + path).strip();
        return TransportVersionUpperBound.fromString(Path.of(path), content);
    }

    // Return the transport version resources paths that exist in the first base, only needed when there is a second base
    private Set<String> getFirstBaseFiles() {
        if (firstBaseFiles == null) {
            firstBaseFiles = listFiles(firstBase);
        }
        return firstBaseFiles;
    }

    // Return the transport version resources paths that exist in the base holding the original versions
    private Set<String> getOriginalFiles() {
        if (originalFiles == null) {
            originalFiles = listFiles(originalBase);
        }
        return originalFiles;
    }

    private Set<String> listFiles(String ref) {
        String output = git.run("ls-tree", "--name-only", "-r", ref, ".");
        Set<String> files = new HashSet<>();
        Collections.addAll(files, output.split("\n")); // git always outputs LF
        return files;
    }

    /*
     * With two bases a path is changed only if it differs from both, so content brought in unchanged from main is not a change. Main's
     * merge-base is used rather than its tip, so a backported definition is still seen as a change. As a consequence, work which makes a
     * file match main's version again, for example by a revert, is accepted.
     */
    private Set<String> getChanged() {
        if (changed == null) {
            Set<String> diffFirstBase = new HashSet<>();
            String diffOutput = git.run("diff", "--name-only", "--relative", firstBase, ".");
            if (diffOutput.strip().isEmpty() == false) {
                Collections.addAll(diffFirstBase, diffOutput.split("\n")); // git always outputs LF
            }

            Set<String> paths = new HashSet<>(diffFirstBase);
            if (secondBase != null) {
                // only the paths which differ from the first base are candidates to be dropped
                paths.retainAll(diffPaths(secondBase, diffFirstBase));
            }

            // untracked files are always changes
            String untrackedOutput = git.run("ls-files", "--others", "--exclude-standard");
            if (untrackedOutput.strip().isEmpty() == false) {
                Collections.addAll(paths, untrackedOutput.split("\n")); // git always outputs LF
            }

            changed = paths;
        }
        return changed;
    }

    // Return which of the given paths differ in the working tree from the given ref
    private Set<String> diffPaths(String ref, Set<String> paths) {
        // chunk the paths to keep the command line well within limits
        Set<String> differing = new HashSet<>();
        List<String> remaining = new ArrayList<>(paths);
        for (int start = 0; start < remaining.size(); start += diffChunkSize) {
            List<String> args = new ArrayList<>(List.of("diff", "--name-only", "--no-renames", "--relative", ref, "--"));
            args.addAll(remaining.subList(start, Math.min(start + diffChunkSize, remaining.size())));
            String output = git.run(args.toArray(String[]::new));
            if (output.strip().isEmpty() == false) {
                Collections.addAll(differing, output.split("\n")); // git always outputs LF
            }
        }
        return differing;
    }
}
