/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.packaging.test;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.packaging.util.Installation;
import org.elasticsearch.packaging.util.ProcessInfo;
import org.elasticsearch.packaging.util.Shell;
import org.elasticsearch.packaging.util.Shell.Result;
import org.elasticsearch.packaging.util.docker.DockerRun;
import org.elasticsearch.packaging.util.docker.DockerShell;
import org.junit.BeforeClass;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.packaging.util.Distribution.Packaging;
import static org.elasticsearch.packaging.util.FileMatcher.Fileness.Directory;
import static org.elasticsearch.packaging.util.FileMatcher.Fileness.File;
import static org.elasticsearch.packaging.util.FileMatcher.p755;
import static org.elasticsearch.packaging.util.docker.Docker.existsInContainer;
import static org.elasticsearch.packaging.util.docker.Docker.getContainerId;
import static org.elasticsearch.packaging.util.docker.Docker.getContainerLogs;
import static org.elasticsearch.packaging.util.docker.Docker.getImageHealthcheck;
import static org.elasticsearch.packaging.util.docker.Docker.getImageLabels;
import static org.elasticsearch.packaging.util.docker.Docker.listContents;
import static org.elasticsearch.packaging.util.docker.Docker.runContainer;
import static org.elasticsearch.packaging.util.docker.Docker.verifyContainerInstallation;
import static org.elasticsearch.packaging.util.docker.DockerFileMatcher.file;
import static org.elasticsearch.packaging.util.docker.DockerRun.builder;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assume.assumeTrue;

/**
 * Checks of the Elasticsearch Docker images that only inspect the image, or a container started from it with the
 * default settings. They share one container for the whole class: starting a container takes ~10 s, which used to be
 * most of each of these tests' run time in {@link DockerTests}. A test that needs a container configured differently,
 * or that changes the container in a way later tests would see, belongs in {@link DockerTests}.
 */
@ThreadLeakFilters(defaultFilters = true, filters = { HttpClientThreadsFilter.class })
public class DockerImageTests extends PackagingTestCase {
    private static final String PASSWORD = "nothunter2";

    /**
     * Starts the shared container. {@link PackagingTestCase#cleanupDocker()} removes it after the last test, and
     * {@link #shouldRemoveDockerContainerAfterTest()} keeps it between tests.
     * <p>
     * If the container fails to start, the whole class fails here once rather than each test failing in its own
     * {@code @Before}. No diagnostics are lost: {@code runContainer} puts the container's logs in its failure
     * message, which is all the per-test {@link #dumpDebug()} would print.
     */
    @BeforeClass
    public static void startSharedContainer() {
        assumeTrue("only Docker", distribution().isDocker());
        installation = runContainer(distribution(), builder().envVar("ELASTIC_PASSWORD", PASSWORD));
    }

    @Override
    protected void dumpDebug() {
        final Result containerLogs = getContainerLogs();
        logger.warn("Container id for debug logs: " + getContainerId());
        logger.warn("Elasticsearch log stdout:\n" + containerLogs.stdout());
        logger.warn("Elasticsearch log stderr:\n" + containerLogs.stderr());
    }

    /**
     * Checks that the Docker image can be run, and that it passes various checks.
     */
    public void test010Install() throws Exception {
        verifyContainerInstallation(installation);
        verifySecurityAutoConfigured(installation);
    }

    /**
     * Checks that no plugins are initially active.
     */
    public void test020PluginsListWithNoPlugins() {
        assumeTrue("Only applies to non-Cloud images", distribution().packaging != Packaging.DOCKER_CLOUD_ESS);

        final Installation.Executables bin = installation.executables();
        final Result r = sh.run(bin.pluginTool + " list");

        assertThat("Expected no plugins to be listed", r.stdout(), emptyString());
    }

    /**
     * Check that attempting to install the repository plugins that have been migrated to modules succeeds, but does nothing.
     */
    public void test026InstallBundledRepositoryPlugins() {
        assertThat("Expected no plugins to be installed", listPlugins(), is(empty()));

        installation.executables().pluginTool.run("install repository-azure repository-gcs repository-s3");

        assertThat("Still expected no plugins to be installed", listPlugins(), is(empty()));

        // Removal should also succeed
        installation.executables().pluginTool.run("remove repository-azure repository-gcs repository-s3");
    }

    /**
     * Check that the JDK's `cacerts` file is a symlink to the copy provided by the operating system.
     */
    public void test040JavaUsesTheOsProvidedKeystore() {
        final String path = sh.run("realpath jdk/lib/security/cacerts").stdout();

        if (distribution.packaging == Packaging.DOCKER || distribution.packaging == Packaging.DOCKER_IRON_BANK) {
            // In these images, the `cacerts` file ought to be a symlink here
            assertThat(path, equalTo("/etc/pki/ca-trust/extracted/java/cacerts"));
        } else if (distribution.packaging == Packaging.DOCKER_WOLFI || distribution.packaging == Packaging.DOCKER_CLOUD_ESS) {
            // In these images, the `cacerts` file ought to be a symlink here
            assertThat(path, equalTo("/etc/ssl/certs/java/cacerts"));
        } else {
            fail("Unknown distribution: " + distribution.packaging);
        }
    }

    /**
     * Checks that there are Amazon trusted certificates in the cacaerts keystore.
     */
    public void test041AmazonCaCertsAreInTheKeystore() {
        final boolean matches = sh.run("jdk/bin/keytool -cacerts -storepass changeit -list | grep trustedCertEntry")
            .stdout()
            .lines()
            .anyMatch(line -> line.contains("amazonrootca"));

        assertTrue("Expected Amazon trusted cert in cacerts", matches);
    }

    /**
     * Check whether the elasticsearch-certutil tool has been shipped correctly,
     * and if present then it can execute.
     */
    public void test090SecurityCliPackaging() {
        final Installation.Executables bin = installation.executables();

        final Path securityCli = installation.lib.resolve("tools").resolve("security-cli");

        assertTrue(existsInContainer(securityCli));

        Result result = sh.run(bin.certutilTool + " --help");
        assertThat(result.stdout(), containsString("Simplifies certificate creation for use with the Elastic Stack"));

        // Ensure that the exit code from the java command is passed back up through the shell script
        result = sh.runIgnoreExitCode(bin.certutilTool + " invalid-command");
        assertThat(result.isSuccess(), is(false));
        assertThat(result.stdout(), containsString("Unknown command [invalid-command]"));
    }

    /**
     * Check that the elasticsearch-shard tool is shipped in the Docker image and is executable.
     */
    public void test091ElasticsearchShardCliPackaging() {
        final Installation.Executables bin = installation.executables();

        final Result result = sh.run(bin.shardTool + " -h");
        assertThat(result.stdout(), containsString("A CLI tool to remove corrupted parts of unrecoverable shards"));
    }

    /**
     * Check that the elasticsearch-node tool is shipped in the Docker image and is executable.
     */
    public void test092ElasticsearchNodeCliPackaging() {
        final Installation.Executables bin = installation.executables();

        final Result result = sh.run(bin.nodeTool + " -h");
        assertThat(
            "Failed to find expected message about the elasticsearch-node CLI tool",
            result.stdout(),
            containsString("A CLI tool to do unsafe cluster and index manipulations on current node")
        );
    }

    /**
     * Check that no core dumps have been accidentally included in the Docker image.
     */
    public void test100NoCoreFilesInImage() {
        assertFalse("Unexpected core dump found in Docker image", existsInContainer("/core*"));
    }

    /**
     * Check that there are no files with a GID other than 0.
     */
    public void test101AllFilesAreGroupZero() {
        // Run a `find` command in a new container without Elasticsearch running, so
        // that the results aren't subject to sporadic failures from files appearing /
        // disappearing while `find` is traversing the filesystem.
        //
        // We also create a file under `data/` to ensure that files are created with the
        // expected group.
        final Shell localSh = new Shell();
        final String findResults = localSh.run(
            "docker run --rm --tty " + DockerRun.getImageName(distribution) + " bash -c ' touch data/test && find . \\! -group 0 ' "
        ).stdout();

        assertThat("Found some files whose GID != 0", findResults, is(emptyString()));
    }

    /**
     * Check that identical jars share an inode in the final image. The hard links are created in the builder stage, so this guards
     * against them being lost by the {@code COPY --from=builder} that produces the final image. The Cloud ESS image is built on top of the
     * Wolfi image without touching the distribution, so it is expected to inherit the links. Jars with the same content but a different
     * mode are deliberately not linked, so that every jar keeps the mode the distribution ships it with.
     */
    public void test102IdenticalJarsAreHardLinked() {
        assumeTrue(
            "Only the default, Wolfi and Cloud ESS images hard link duplicate jars",
            distribution.packaging == Packaging.DOCKER
                || distribution.packaging == Packaging.DOCKER_WOLFI
                || distribution.packaging == Packaging.DOCKER_CLOUD_ESS
        );

        final String jars = "find lib modules plugins -type f -name '*.jar'";

        // Print every checksum and mode that is shared by jars with different inodes, which means a duplicate was stored as an
        // independent copy.
        final var unlinkedChecksums = DockerShell.executeCommand(
            "bash",
            "-c",
            "set -o pipefail; cd /usr/share/elasticsearch && "
                + jars
                + " -exec sha256sum {} + | while read -r sum path; do "
                + "echo \"$sum $(stat -c '%a %i' \"$path\")\"; done | sort -u | cut -d' ' -f1,2 | uniq -d"
        );
        assertThat("Failed to inspect the jars: " + unlinkedChecksums.stderr(), unlinkedChecksums.isSuccess(), is(true));
        assertThat("Found identical jars that do not share an inode", unlinkedChecksums.stdout(), is(emptyString()));

        // Make sure the check above is not vacuous, i.e. that there are duplicate jars that have been linked
        final var linkedJars = DockerShell.executeCommand("bash", "-c", "cd /usr/share/elasticsearch && " + jars + " -links +1");
        assertThat("Failed to inspect the jars: " + linkedJars.stderr(), linkedJars.isSuccess(), is(true));
        assertThat("Expected some jars to be hard linked", linkedJars.stdout(), is(not(emptyString())));
    }

    /**
     * Check that the Docker image has the expected "Label Schema" labels.
     * @see <a href="http://label-schema.org/">Label Schema website</a>
     */
    public void test110OrgLabelSchemaLabels() throws Exception {
        assumeTrue(distribution.packaging != Packaging.DOCKER_IRON_BANK);

        final Map<String, String> labels = getImageLabels(distribution);

        final Map<String, String> staticLabels = new HashMap<>();
        staticLabels.put("name", "Elasticsearch");
        staticLabels.put("schema-version", "1.0");
        staticLabels.put("url", "https://www.elastic.co/products/elasticsearch");
        staticLabels.put("usage", "https://www.elastic.co/guide/en/elasticsearch/reference/index.html");
        staticLabels.put("vcs-url", "https://github.com/elastic/elasticsearch");
        staticLabels.put("vendor", "Elastic");
        staticLabels.put("license", "Elastic-License-2.0");

        // TODO: we should check the actual version value
        final Set<String> dynamicLabels = Set.of("build-date", "vcs-ref", "version");

        final String prefix = "org.label-schema";

        staticLabels.forEach((suffix, value) -> {
            String key = prefix + "." + suffix;
            assertThat(labels, hasKey(key));
            assertThat(labels.get(key), equalTo(value));
        });

        dynamicLabels.forEach(label -> {
            String key = prefix + "." + label;
            assertThat(labels, hasKey(key));
        });
    }

    /**
     * Check that the Docker image has the expected "Open Containers Annotations" labels.
     * @see <a href="https://github.com/opencontainers/image-spec/blob/master/annotations.md">Open Containers Annotations</a>
     */
    public void test110OrgOpencontainersLabels() throws Exception {
        assumeTrue(distribution.packaging != Packaging.DOCKER_IRON_BANK);

        final Map<String, String> labels = getImageLabels(distribution);

        final Map<String, String> staticLabels = new HashMap<>();
        staticLabels.put("title", "Elasticsearch");
        staticLabels.put("url", "https://www.elastic.co/products/elasticsearch");
        staticLabels.put("documentation", "https://www.elastic.co/guide/en/elasticsearch/reference/index.html");
        staticLabels.put("source", "https://github.com/elastic/elasticsearch");
        staticLabels.put("vendor", "Elastic");
        staticLabels.put("licenses", "Elastic-License-2.0");

        // TODO: we should check the actual version value
        final Set<String> dynamicLabels = Set.of("created", "revision", "version");

        final String prefix = "org.opencontainers.image";

        staticLabels.forEach((suffix, value) -> {
            String key = prefix + "." + suffix;
            assertThat(labels, hasKey(key));
            assertThat(labels.get(key), equalTo(value));
        });

        dynamicLabels.forEach(label -> {
            String key = prefix + "." + label;
            assertThat(labels, hasKey(key));
        });
    }

    /**
     * Check that the Java process running inside the container has the expected UID, GID and username.
     */
    public void test130JavaHasCorrectOwnership() {
        final List<ProcessInfo> infos = ProcessInfo.getProcessInfo(sh, "java");
        assertThat(infos, hasSize(1));

        for (ProcessInfo info : infos) {
            assertThat("Incorrect UID", info.uid(), equalTo(1000));
            assertThat("Incorrect username", info.username(), equalTo("elasticsearch"));

            assertThat("Incorrect GID", info.gid(), equalTo(0));
            assertThat("Incorrect group", info.group(), equalTo("root"));
        }
    }

    /**
     * Check that the init process running inside the container has the expected PID, UID, GID and user.
     * The PID is particularly important because PID 1 handles signal forwarding and child reaping.
     */
    public void test131InitProcessHasCorrectPID() {
        final List<ProcessInfo> infos = ProcessInfo.getProcessInfo(sh, "tini");
        assertThat(infos, hasSize(1));
        ProcessInfo info = infos.get(0);

        assertThat("Incorrect PID", info.pid(), equalTo(1));

        assertThat("Incorrect UID", info.uid(), equalTo(1000));
        assertThat("Incorrect username", info.username(), equalTo("elasticsearch"));

        assertThat("Incorrect GID", info.gid(), equalTo(0));
        assertThat("Incorrect group", info.group(), equalTo("root"));
    }

    /**
     * Check that the native server-launcher is used instead of the Java fallback. When the native
     * launcher is executable, the bin/elasticsearch script execs it directly and the launcher forks
     * a single JVM for the ES server. The Java fallback path would instead run the launcher in a JVM
     * of its own ({@code org.elasticsearch.server.launcher.ServerLauncher}) next to the server JVM.
     * <p>
     * Only those two kinds of JVM are counted, not every {@code java} process: this class shares one
     * container between tests, and earlier tests run CLI tools in it.
     */
    public void test132NativeServerLauncherIsUsed() {
        final List<ProcessInfo> launcherProcesses = ProcessInfo.getProcessInfo(sh, "server-launcher");
        assertThat("Expected native server-launcher process to be running", launcherProcesses, hasSize(1));

        final List<ProcessInfo> javaProcesses = ProcessInfo.getProcessInfo(sh, "java");
        assertThat(
            "Expected exactly one Elasticsearch server JVM",
            javaProcesses.stream().filter(p -> p.commandLine().contains("org.elasticsearch.bootstrap.Elasticsearch")).toList(),
            hasSize(1)
        );
        assertThat(
            "Expected no Java server launcher, indicating the native server-launcher is in use",
            javaProcesses.stream().filter(p -> p.commandLine().contains("org.elasticsearch.server.launcher.ServerLauncher")).toList(),
            empty()
        );
    }

    /**
     * Checks that the image has an appropriate <code>HEALTHCHECK</code> definition for the current distribution.
     */
    public void test160CheckImageHealthcheckDefinition() throws Exception {
        final List<String> imageHealthcheck = getImageHealthcheck(distribution);

        if (distribution.packaging == Packaging.DOCKER_IRON_BANK) {
            assertThat(imageHealthcheck, contains("CMD-SHELL", "curl -I -f --max-time 5 http://localhost:9200 || exit 1"));
        } else {
            assertThat(imageHealthcheck, nullValue());
        }
    }

    /**
     * Ensure that the default shell in the image is {@code bash}, since some alternatives e.g. {@code dash}
     * are stricter about environment variable names.
     */
    public void test170DefaultShellIsBash() {
        final Result result = DockerShell.executeCommand("/bin/sh", "-c", "echo $SHELL");
        if (result.isSuccess()) {
            assertThat(result.stdout(), equalTo("/bin/bash"));
        } else {
            throw new RuntimeException("Command failed: " + result.stderr());
        }
    }

    /**
     * Check that the Docker images have the correct license information in the correct place.
     */
    public void test200ImagesHaveLicenseDirectory() {
        assumeTrue(distribution.packaging != Packaging.DOCKER_IRON_BANK);

        final String[] files = sh.run("find /licenses -type f").stdout().split("\n");
        assertThat(files, arrayContaining("/licenses/LICENSE"));

        // UBI image doesn't contain `diff`
        final String imageLicense = sh.run("cat /licenses/LICENSE").stdout();
        final String distroLicense = sh.run("cat /usr/share/elasticsearch/LICENSE.txt").stdout();
        assertThat(imageLicense, equalTo(distroLicense));
    }

    /**
     * Check that the images has the expected labels
     */
    public void test210Labels() throws Exception {
        assumeTrue(distribution.packaging != Packaging.DOCKER_IRON_BANK);

        final Map<String, String> labels = getImageLabels(distribution);

        final Map<String, String> staticLabels = new HashMap<>();
        staticLabels.put("name", "Elasticsearch");
        staticLabels.put("maintainer", "infra@elastic.co");
        staticLabels.put("vendor", "Elastic");
        staticLabels.put("summary", "Elasticsearch");
        staticLabels.put("description", "You know, for search.");

        final Set<String> dynamicLabels = Set.of("release", "version");

        staticLabels.forEach((key, value) -> {
            assertThat(labels, hasKey(key));
            assertThat(labels.get(key), equalTo(value));
        });

        dynamicLabels.forEach(key -> assertThat(labels, hasKey(key)));
    }

    /**
     * Check that the Iron Bank image has the correct license information in the correct place.
     */
    public void test300IronBankImagesHaveLicenseDirectory() {
        assumeTrue(distribution.packaging == Packaging.DOCKER_IRON_BANK);

        final String[] files = sh.run("find /licenses -type f").stdout().split("\n");
        assertThat(files, arrayContaining("/licenses/LICENSE", "/licenses/LICENSE.addendum"));

        // Image doesn't contain `diff`
        final String ubiLicense = sh.run("cat /licenses/LICENSE").stdout();
        final String distroLicense = sh.run("cat /usr/share/elasticsearch/LICENSE.txt").stdout();
        assertThat(ubiLicense, equalTo(distroLicense));
    }

    /**
     * Check that the Cloud image contains the required Beats
     */
    public void test400CloudImageBundlesBeats() {
        assumeTrue(distribution.packaging == Packaging.DOCKER_CLOUD_ESS);

        final List<String> contents = listContents("/opt");
        assertThat("Expected beats in /opt", contents, hasItems("filebeat", "metricbeat"));

        Stream.of("filebeat", "metricbeat").forEach(beat -> {
            assertThat(Path.of("/opt/" + beat), file(Directory, "root", "root", p755));
            assertThat(Path.of("/opt/" + beat + "/" + beat), file(File, "root", "root", p755));
            assertThat(Path.of("/opt/" + beat + "/module"), file(Directory, "root", "root", p755));
            assertThat(Path.of("/opt/" + beat + "/modules.d"), file(Directory, "root", "root", p755));
        });
    }

    private List<String> listPlugins() {
        final Installation.Executables bin = installation.executables();
        return sh.run(bin.pluginTool + " list").stdout().lines().collect(Collectors.toList());
    }
}
