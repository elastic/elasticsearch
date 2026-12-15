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
 * The git state which transport version resources are compared against, to decide what the current work changed.
 *
 * <p>Callers only see which resources changed, which existed before the current work, where to read the original content of a
 * resource, and which upper bound new ids are generated after. Whether that comes from one git base or two is an implementation
 * detail resolved by {@link #resolve}.
 *
 * <p>Normally the base is the merge-base of the target branch and HEAD. That breaks for a change which merges main into a long-lived
 * branch, such as a mirror of a lucene snapshot. The target branch has not seen the transport versions added to main since the last
 * sync, so all of them would look newly added by the change, and fail validation for lacking an upper bound change. In that case the
 * merge-base of main and HEAD is also used, as the original version of the resources, since that is what main already has. Transport
 * versions which exist only on the target branch have not reached main yet, so they may still be renumbered after the latest upper
 * bound from main, which is what resolving a transport version conflict does.
 *
 * <p>All paths are relative to the transport resources directory, using the forward slashes git outputs.
 */
final class TransportVersionChangeBase {

    static final String MAIN_BRANCH_NAME = "main";
    static final int DEFAULT_DIFF_CHUNK_SIZE = 500;

    private static final Logger logger = Logging.getLogger(TransportVersionChangeBase.class);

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

    private TransportVersionChangeBase(Git git, String firstBase, String secondBase, int diffChunkSize) {
        this.git = git;
        this.firstBase = firstBase;
        this.secondBase = secondBase;
        this.originalBase = secondBase != null ? secondBase : firstBase;
        this.diffChunkSize = diffChunkSize;
    }

    /**
     * Resolve the base of the current work.
     *
     * <p>The first base ("A") is the ref the caller determined, usually the merge-base of the target branch and HEAD. The merge-base of
     * main and HEAD ("B") is used as a second base only when A and B have diverged, ie neither is an ancestor of the other. See the
     * comment on {@link #getChanged()} for why.
     *
     * @param firstBase the ref of the first base
     * @param singleBaseOnly whether the first base was chosen explicitly, so a second base must not be considered
     * @param targetBranch the branch the current work will be merged into
     * @param developmentBranches the branches under development, ie main and the release branches, which never need a second base
     * @param mainRef the ref of the main branch, only requested when the target branch is not a development branch
     * @param diffChunkSize the maximum number of paths given to one git diff command
     */
    static TransportVersionChangeBase resolve(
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
        return new TransportVersionChangeBase(git, firstBase, secondBase, diffChunkSize);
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
     * Return the git ref holding the original version of the given path, ie what it looked like before the current work, or null if
     * the path did not exist before the current work.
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
     * What the work changed is decided against the first base A, the merge-base of the target branch and HEAD. When A and the
     * merge-base of main and HEAD (B) have diverged, B is the original version of every resource instead of A. Let diff(X) be the set
     * of paths whose working tree content differs from X. In two base mode:
     *
     *     changed(path)     = path in diff(A) and path in diff(B), or path is untracked
     *     originalRef(path) = B if path exists at B, otherwise the path did not exist before the work
     *
     * Why this is correct:
     *
     * 1. Bound. changed is a subset of diff(A) plus the untracked files, which is exactly the single base result. Two base mode can
     *    therefore only ever drop paths from what a single base reports, it can never report more changes than before.
     *
     * 2. Dropping a path is sound. A path leaves changed only if it is not in diff(B), so HEAD has exactly the content B has for it.
     *    B is an ancestor of main, so that content already existed on main, and was validated there. Reporting it as unchanged, with B
     *    as the original, is the same as if the work had never touched it. The path remains in diff(A), so it is still only dropped
     *    where the target branch differs from it, ie where the work brought it in from main.
     *
     * 3. Divergence is required. If B is an ancestor of A, then every commit reachable from B is reachable from A, so anything B
     *    shows is already in A. B adds no information, and would only hide a revert or re-add relative to A, which is the case for a
     *    backport where B is the fork point of the release branch. If A is an ancestor of B, the target branch has nothing which main
     *    lacks, so the work is based on main but targets another branch, for example a release branch pull request built on main.
     *    That mistake must keep failing, as it does with a single base. Only when neither is an ancestor does the work bring in
     *    commits from main that the target lacks, while the target has commits main lacks, ie a mirror or feature branch syncing main.
     *
     * 4. Merge-base, not the tip of main. A definition backported from main is byte for byte identical to the one at main's tip, but
     *    not to the one at the fork point of the release branch. Comparing with the tip would hide backports, comparing with the
     *    merge-base only hides what the work received from main since it forked.
     *
     * 5. Only B is the original. A resource which exists only on the target branch has not reached main. It may still change, for
     *    example being renumbered after the latest upper bound from main when resolving a transport version conflict, so it must not
     *    be held to the version the target branch has. A resource on both sides is compared to main's version, since reasoning about
     *    which of two differing versions is the original is not possible. A is still what limits the work to its own changes.
     *
     * 6. Residual limitation. In two base mode, work that makes a file match the version from B again, by a revert or re-adding a file
     *    deleted on the target branch, is accepted since it is no longer a change. On a branch that syncs with main, matching main is
     *    the intended state.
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
