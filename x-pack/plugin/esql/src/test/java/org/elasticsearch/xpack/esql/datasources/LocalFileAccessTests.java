/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.Constants;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class LocalFileAccessTests extends ESTestCase {

    // --- Default (disabled) ---

    public void testDefaultDisabledRejectsFileUri() {
        LocalFileAccess access = LocalFileAccess.create(Settings.EMPTY);
        assertFalse("empty allowlist must be disabled", access.enabled());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> access.check(StoragePath.of("file:///etc/passwd")));
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
    }

    public void testDefaultDisabledRejectsFileUriStringOverload() {
        LocalFileAccess access = LocalFileAccess.create(Settings.EMPTY);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> access.check("file:///etc/passwd"));
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
    }

    public void testDefaultDisabledAllowsNonFileUri() {
        LocalFileAccess access = LocalFileAccess.create(Settings.EMPTY);
        // Non-file schemes must pass through without any error
        access.check(StoragePath.of("s3://my-bucket/data.parquet"));
        access.check("https://example.com/data.csv");
    }

    public void testNullLocationIsNoop() {
        LocalFileAccess access = LocalFileAccess.create(Settings.EMPTY);
        // null must not throw
        access.check((String) null);
    }

    // --- Allowlist enabled ---

    public void testPathUnderAllowedRootSucceeds() throws IOException {
        Path tmpDir = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", tmpDir.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);
        assertTrue(access.enabled());

        Path target = tmpDir.resolve("data.csv");
        Files.createFile(target);
        // Should not throw
        access.check(StoragePath.of("file://" + target.toAbsolutePath()));
    }

    public void testPathOutsideAllowedRootRejected() throws IOException {
        Path allowed = createTempDir();
        Path outside = createTempDir();

        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path outsideFile = outside.resolve("secret.csv");
        Files.createFile(outsideFile);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> access.check(StoragePath.of("file://" + outsideFile.toAbsolutePath()))
        );
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
        assertThat(e.getMessage(), containsString("secret.csv"));
        assertThat("the rejected location's directories are not quoted back", e.getMessage(), not(containsString(outside.toString())));
    }

    public void testDotDotTraversalEscapeRejected() throws IOException {
        Path allowed = createTempDir();
        Path sibling = createTempDir();

        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        // Construct a path that uses .. to escape to the sibling directory
        String siblingFile = sibling.resolve("secret.csv").toAbsolutePath().toString();
        // Build a traversal: allowed/../sibling/secret.csv — after normalization this points outside allowed
        String traversal = allowed.toAbsolutePath() + "/../" + sibling.getFileName() + "/secret.csv";
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> access.check(StoragePath.of("file://" + traversal))
        );
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
    }

    public void testMultipleAllowedRootsFirstRootMatches() throws IOException {
        Path root1 = createTempDir();
        Path root2 = createTempDir();

        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", root1.toString(), root2.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path file1 = root1.resolve("a.csv");
        Files.createFile(file1);
        // Should not throw — under root1
        access.check(StoragePath.of("file://" + file1.toAbsolutePath()));
    }

    public void testMultipleAllowedRootsSecondRootMatches() throws IOException {
        Path root1 = createTempDir();
        Path root2 = createTempDir();

        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", root1.toString(), root2.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path file2 = root2.resolve("b.csv");
        Files.createFile(file2);
        // Should not throw — under root2
        access.check(StoragePath.of("file://" + file2.toAbsolutePath()));
    }

    // --- Glob patterns ---

    public void testGlobUnderAllowedRootSucceeds() {
        Path allowed = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        // A glob location must validate its non-glob prefix directory, not the raw "*.parquet" path
        // (which would throw InvalidPathException on filesystems that reject glob metacharacters).
        access.check(StoragePath.of("file://" + allowed.toAbsolutePath() + "/*.parquet"));
        access.check(StoragePath.of("file://" + allowed.toAbsolutePath() + "/sub/data-*.csv"));
    }

    public void testGlobWhosePrefixEscapesRootRejected() {
        Path allowed = createTempDir();
        Path sibling = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        // The glob prefix resolves outside the allowed root via ".." — must be rejected, not crash.
        String traversalGlob = allowed.toAbsolutePath() + "/../" + sibling.getFileName() + "/*.parquet";
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> access.check(StoragePath.of("file://" + traversalGlob))
        );
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
    }

    public void testGlobRejectedWhenDisabled() {
        LocalFileAccess access = LocalFileAccess.create(Settings.EMPTY);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> access.check(StoragePath.of("file:///some/dir/*.parquet"))
        );
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
    }

    // --- Comma-separated multi-file listings ---

    public void testCommaListingAllSegmentsUnderAllowedRootSucceeds() throws IOException {
        Path allowed = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path a = allowed.resolve("a.csv");
        Path b = allowed.resolve("b.csv");
        Files.createFile(a);
        Files.createFile(b);
        // A comma listing must be gated per segment, not parsed as a single filesystem path — the latter throws
        // InvalidPathException on Windows on the second segment's drive-letter/scheme ':'. Both segments are allowed.
        String listing = "file://" + a.toAbsolutePath() + ",file://" + b.toAbsolutePath();
        access.check(StoragePath.of(listing));
        access.check(listing);
    }

    public void testDuplicateListingUnderAllowedRootSucceeds() throws IOException {
        Path allowed = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path file = allowed.resolve("dupes.csv");
        Files.createFile(file);
        // The same file listed twice (mirrors the *ExternalReadConfigParityIT duplicate-listing tests): each identical
        // segment is a valid single location, so the whole listing must pass.
        String uri = "file://" + file.toAbsolutePath();
        access.check(StoragePath.of(uri + "," + uri));
    }

    public void testCommaListingWithOneSegmentOutsideRootRejected() throws IOException {
        Path allowed = createTempDir();
        Path outside = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path allowedFile = allowed.resolve("a.csv");
        Path outsideFile = outside.resolve("secret.csv");
        Files.createFile(allowedFile);
        Files.createFile(outsideFile);
        // Every listed file must be gated: a listing may not smuggle a file outside the allowlist alongside an allowed
        // one. Validating only the whole (or first) string left this gap.
        String listing = "file://" + allowedFile.toAbsolutePath() + ",file://" + outsideFile.toAbsolutePath();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> access.check(StoragePath.of(listing)));
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
        assertThat(e.getMessage(), containsString("secret.csv"));
        assertThat("the rejected location's directories are not quoted back", e.getMessage(), not(containsString(outside.toString())));
    }

    public void testCommaListingMixingLiteralAndGlobUnderRootSucceeds() throws IOException {
        Path allowed = createTempDir();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        LocalFileAccess access = LocalFileAccess.create(settings);

        Path literal = allowed.resolve("a.csv");
        Files.createFile(literal);
        // A glob segment is gated on its non-glob prefix (as for a lone glob), and a literal segment on itself.
        String listing = "file://" + literal.toAbsolutePath() + ",file://" + allowed.toAbsolutePath() + "/data-*.csv";
        access.check(StoragePath.of(listing));
    }

    public void testCommaListingRejectedWhenDisabled() {
        LocalFileAccess access = LocalFileAccess.create(Settings.EMPTY);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> access.check(StoragePath.of("file:///some/a.csv,file:///some/b.csv"))
        );
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
    }

    // --- UNRESTRICTED sentinel ---

    public void testUnrestrictedAllowsAnything() {
        // UNRESTRICTED must bypass all checks — file:// outside any root, arbitrary schemes
        LocalFileAccess.UNRESTRICTED.check(StoragePath.of("file:///etc/passwd"));
        LocalFileAccess.UNRESTRICTED.check("file:///etc/shadow");
        LocalFileAccess.UNRESTRICTED.check((String) null);
    }

    // --- ensureAccessible: the check on each path a file:// provider opens ---

    private static LocalFileAccess allowing(Path... roots) {
        Settings.Builder settings = Settings.builder();
        settings.putList("esql.external.local_allowed_paths", List.of(roots).stream().map(Path::toString).toList());
        return LocalFileAccess.create(settings.build());
    }

    public void testEnsureAccessibleReturnsANormalPathUnderTheRootAsIs() {
        Path allowed = createTempDir();
        LocalFileAccess access = allowing(allowed);
        for (StoragePath path : List.of(
            StoragePath.ofLocalPath(allowed),
            StoragePath.of(StoragePath.fileUri(allowed) + "/"),
            StoragePath.ofLocalPath(allowed.resolve("a.csv")),
            StoragePath.ofLocalPath(allowed.resolve("d").resolve(".hidden"))
        )) {
            assertThat(path.toString(), access.ensureAccessible(path), sameInstance(path));
        }
    }

    public void testEnsureAccessibleRefusesAPathOutsideEveryRoot() {
        Path allowed = createTempDir();
        LocalFileAccess access = allowing(allowed);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> access.ensureAccessible(StoragePath.ofLocalPath(createTempDir().resolve("f.csv")))
        );
        assertThat(e.getMessage(), containsString("esql.external.local_allowed_paths"));
        assertThat(e.getMessage(), containsString("f.csv"));
    }

    /** A sibling whose name starts with the root's name is outside it: the comparison stops at a separator. */
    public void testEnsureAccessibleRefusesASiblingSharingTheRootsNamePrefix() {
        Path allowed = createTempDir();
        LocalFileAccess access = allowing(allowed);
        StoragePath sibling = StoragePath.of(StoragePath.fileUri(allowed) + "-sibling/f.csv");
        expectThrows(IllegalArgumentException.class, () -> access.ensureAccessible(sibling));
    }

    public void testEnsureAccessibleMatchesTheSecondRoot() {
        Path first = createTempDir();
        Path second = createTempDir();
        StoragePath path = StoragePath.ofLocalPath(second.resolve("f.csv"));
        assertThat(allowing(first, second).ensureAccessible(path), sameInstance(path));
    }

    /** A {@code ..} is resolved before the comparison, and the path returned is the resolved one. */
    public void testEnsureAccessibleReturnsTheResolvedPath() {
        Path allowed = createTempDir();
        StoragePath dotted = StoragePath.of(StoragePath.fileUri(allowed) + "/a/../b/./f.csv");
        assertThat(
            allowing(allowed).ensureAccessible(dotted).toString(),
            equalTo(StoragePath.ofLocalPath(allowed.resolve("b").resolve("f.csv")).toString())
        );
    }

    public void testEnsureAccessibleRefusesADotDotEscape() {
        Path allowed = createTempDir();
        StoragePath escape = StoragePath.of(StoragePath.fileUri(allowed) + "/../" + allowed.getFileName() + "-x/f.csv");
        expectThrows(IllegalArgumentException.class, () -> allowing(allowed).ensureAccessible(escape));
    }

    /** Glob characters and commas are literal here: the path is the one about to be opened, not a query location. */
    public void testEnsureAccessibleTakesGlobAndCommaLiterally() {
        assumeFalse("a Windows path cannot hold glob characters", Constants.WINDOWS);
        Path allowed = createTempDir();
        LocalFileAccess access = allowing(allowed);
        for (String name : List.of("*.csv", "{a,b}.csv", "a,b.csv", "[x].csv")) {
            StoragePath path = StoragePath.of(StoragePath.fileUri(allowed) + "/" + name);
            assertThat(name, access.ensureAccessible(path), sameInstance(path));
        }
        StoragePath escapeAfterGlob = StoragePath.of(StoragePath.fileUri(allowed) + "/*/../../" + allowed.getFileName() + "-x/f.csv");
        expectThrows(IllegalArgumentException.class, () -> access.ensureAccessible(escapeAfterGlob));
    }

    /** A {@code .} or {@code //} segment opens the same file, so the path is not rewritten: glob matching compares against it. */
    public void testEnsureAccessibleKeepsDotAndDoubleSlashSegments() {
        assumeFalse("a Windows path cannot hold glob characters", Constants.WINDOWS);
        Path allowed = createTempDir();
        LocalFileAccess access = allowing(allowed);
        for (String suffix : List.of("/./", "/./d/*.csv", "//d/f.csv")) {
            StoragePath path = StoragePath.of(StoragePath.fileUri(allowed) + suffix);
            assertThat(suffix, access.ensureAccessible(path), sameInstance(path));
        }
    }

    /**
     * On POSIX a backslash is part of a file name, but converting a path back to a {@link StoragePath} makes it a
     * separator, so a rewritten path holding one could open somewhere other than where it was checked. Only a scheme not
     * spelled exactly {@code file} keeps the backslash in the parsed path.
     */
    public void testEnsureAccessibleRefusesABackslashThatWouldBecomeATraversal() {
        assumeFalse("a backslash is a separator on Windows", Constants.WINDOWS);
        Path allowed = createTempDir();
        LocalFileAccess access = allowing(allowed);
        String upperCaseRoot = "FILE" + StoragePath.fileUri(allowed).substring("file".length());
        StoragePath literal = StoragePath.of(upperCaseRoot + "/./..\\secret.csv");
        assertThat(access.ensureAccessible(literal), sameInstance(literal));
        StoragePath rewritten = StoragePath.of(upperCaseRoot + "/a/../..\\secret.csv");
        expectThrows(IllegalArgumentException.class, () -> access.ensureAccessible(rewritten));
    }

    /**
     * On POSIX {@code file:///C:/outside.csv} names the relative path {@code C:/outside.csv}, which the provider opens
     * against the process directory. Both checks resolve it there too, so it is refused rather than judged against a root.
     */
    public void testPathRelativeOnPosixIsResolvedAgainstTheProcessDirectory() {
        assumeFalse("C: is a drive on Windows", Constants.WINDOWS);
        Path allowed = createTempDir();
        assumeFalse("the process directory is under the test root", PathUtils.get("").toAbsolutePath().startsWith(allowed));
        LocalFileAccess access = allowing(allowed);
        StoragePath relative = StoragePath.of("file:///C:/outside.csv");
        assertThat(relative.localPath(), equalTo("C:/outside.csv"));
        expectThrows(IllegalArgumentException.class, () -> access.check(relative));
        expectThrows(IllegalArgumentException.class, () -> access.ensureAccessible(relative));
    }

    /** An allowed path that is relative on POSIX reaches the provider as the absolute path it was checked as. */
    public void testAllowedRelativePathIsRewrittenToItsAbsolutePath() {
        assumeFalse("C: is a drive on Windows", Constants.WINDOWS);
        Path processDirectory = PathUtils.get("").toAbsolutePath().normalize();
        LocalFileAccess access = allowing(processDirectory);
        StoragePath relative = StoragePath.of("file:///C:/inside.csv");
        StoragePath returned = access.ensureAccessible(relative);
        assertThat(returned.localPath(), equalTo(StoragePath.ofLocalPath(processDirectory.resolve("C:/inside.csv")).localPath()));
        assertTrue(PathUtils.get(returned.localPath()).isAbsolute());
    }

    public void testEnsureAccessibleRefusesWhenDisabled() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> LocalFileAccess.create(Settings.EMPTY).ensureAccessible(StoragePath.of("file:///tmp/f.csv"))
        );
        assertThat(e.getMessage(), equalTo(LocalFileAccess.LOCAL_DISK_DISABLED_MESSAGE));
    }

    public void testEnsureAccessibleLeavesOtherSchemesAlone() {
        StoragePath s3 = StoragePath.of("s3://bucket/../key.csv");
        assertThat(LocalFileAccess.create(Settings.EMPTY).ensureAccessible(s3), sameInstance(s3));
        assertThat(allowing(createTempDir()).ensureAccessible(s3), sameInstance(s3));
    }

    public void testUnrestrictedEnsureAccessibleReturnsAnyPath() {
        StoragePath path = StoragePath.of("file:///etc/passwd");
        assertThat(LocalFileAccess.UNRESTRICTED.ensureAccessible(path), sameInstance(path));
    }

    /**
     * A symbolic link inside the root followed by {@code ..} must not reach outside it: the provider is handed the path
     * with {@code ..} resolved, so it opens the file under the root rather than the one beside the link's target.
     */
    public void testSymbolicLinkFollowedByDotDotOpensUnderTheRoot() throws IOException {
        assumeFalse("creating symbolic links needs privileges on Windows", Constants.WINDOWS);
        Path allowed = createTempDir();
        Path outside = createTempDir();
        Files.createDirectory(outside.resolve("target"));
        Files.writeString(outside.resolve("secret.csv"), "outside");
        Files.createSymbolicLink(allowed.resolve("link"), outside.resolve("target"));
        Files.writeString(allowed.resolve("secret.csv"), "inside");

        StoragePath viaLink = StoragePath.of(StoragePath.fileUri(allowed) + "/link/../secret.csv");
        assertThat("the unchecked path reads outside", Files.readString(PathUtils.get(viaLink.localPath())), equalTo("outside"));
        StoragePath returned = allowing(allowed).ensureAccessible(viaLink);
        assertThat(Files.readString(PathUtils.get(returned.localPath())), equalTo("inside"));
    }

    public void testRootOfTheFilesystemAllowsEveryAbsolutePath() {
        assumeTrue("a / root is POSIX-only", PathUtils.getDefaultFileSystem().getSeparator().equals("/"));
        LocalFileAccess access = LocalFileAccess.create(Settings.builder().putList("esql.external.local_allowed_paths", "/").build());
        StoragePath path = StoragePath.of("file:///etc/passwd");
        assertThat(access.ensureAccessible(path), sameInstance(path));
    }
}
