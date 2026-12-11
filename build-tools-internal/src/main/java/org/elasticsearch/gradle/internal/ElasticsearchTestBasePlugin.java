/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import com.github.jengelman.gradle.plugins.shadow.ShadowBasePlugin;

import org.elasticsearch.gradle.OS;
import org.elasticsearch.gradle.internal.conventions.util.Util;
import org.elasticsearch.gradle.internal.flakiness.resolve.FlakinessProjectResolvePlugin;
import org.elasticsearch.gradle.internal.test.ErrorReportingTestListener;
import org.elasticsearch.gradle.internal.test.SimpleCommandLineArgumentProvider;
import org.elasticsearch.gradle.internal.test.rerun.InternalTestRerunPlugin;
import org.elasticsearch.gradle.test.GradleTestPolicySetupPlugin;
import org.elasticsearch.gradle.test.SystemPropertyCommandLineArgumentProvider;
import org.gradle.api.Action;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.configuration.BuildFeatures;
import org.gradle.api.file.FileCollection;
import org.gradle.api.plugins.JavaPlugin;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.tasks.ClasspathNormalizer;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.SourceSet;
import org.gradle.api.tasks.SourceSetContainer;
import org.gradle.api.tasks.testing.Test;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import javax.inject.Inject;

import static java.util.stream.Collectors.joining;
import static org.elasticsearch.gradle.internal.util.ParamsUtils.applyGlobalBuildInfoIfRoot;
import static org.elasticsearch.gradle.internal.util.ParamsUtils.loadBuildParams;
import static org.elasticsearch.gradle.util.FileUtils.mkdirs;
import static org.elasticsearch.gradle.util.GradleUtils.maybeConfigure;

/**
 * Applies commonly used settings to all Test tasks in the project
 */
public abstract class ElasticsearchTestBasePlugin implements Plugin<Project> {

    public static final String DUMP_OUTPUT_ON_FAILURE_PROP_NAME = "dumpOutputOnFailure";

    public static final Set<String> TEST_TASKS_WITH_ENTITLEMENTS = Set.of("test", "internalClusterTest");

    @Inject
    protected abstract ProviderFactory getProviderFactory();

    @Inject
    protected abstract BuildFeatures getBuildFeatures();

    @Override
    public void apply(Project project) {
        applyGlobalBuildInfoIfRoot(project);
        var buildParams = loadBuildParams(project);
        project.getPluginManager().apply(InternalTestRerunPlugin.class);
        // Registers this project's own flakinessResolveProject task, but only under -Pflakiness.resolve; the
        // plugin is inert otherwise. See FlakinessProjectResolvePlugin for why the model is captured lazily.
        project.getPluginManager().apply(FlakinessProjectResolvePlugin.class);
        project.getPluginManager().apply(GradleTestPolicySetupPlugin.class);
        // Default test task should run only unit tests
        maybeConfigure(project.getTasks(), "test", Test.class, task -> task.include("**/*Tests.class"));

        // none of this stuff is applicable to the `:buildSrc` project tests
        File heapdumpDir = new File(project.getBuildDir(), "heapdump");
        final boolean isCi = buildParams.get().getCi();

        project.getTasks().withType(Test.class).configureEach(test -> {
            test.useJUnitPlatform();

            File testOutputDir = new File(test.getReports().getJunitXml().getOutputLocation().getAsFile().get(), "output");
            test.getReports().getHtml().getRequired().set(isCi == false);

            ErrorReportingTestListener listener = new ErrorReportingTestListener(test, testOutputDir);
            test.getExtensions().getExtraProperties().set(DUMP_OUTPUT_ON_FAILURE_PROP_NAME, true);
            test.getExtensions().add("errorReportingTestListener", listener);
            test.addTestOutputListener(listener);
            test.addTestListener(listener);

            /*
             * We use lazy-evaluated strings in order to configure system properties whose value will not be known until
             * execution time (e.g. cluster port numbers). Adding these via the normal DSL doesn't work as these get treated
             * as task inputs and therefore Gradle attempts to snapshot them before/after task execution. This fails due
             * to the GStrings containing references to non-serializable objects.
             *
             * We bypass this by instead passing this system properties vi a CommandLineArgumentProvider. This has the added
             * side-effect that these properties are NOT treated as inputs, therefore they don't influence things like the
             * build cache key or up to date checking.
             */
            SystemPropertyCommandLineArgumentProvider nonInputProperties = new SystemPropertyCommandLineArgumentProvider();

            // We specifically use an anonymous inner class here because lambda task actions break Gradle cacheability
            // See: https://docs.gradle.org/current/userguide/more_about_tasks.html#sec:how_does_it_work
            test.doFirst(new Action<>() {
                @Override
                public void execute(Task t) {
                    mkdirs(testOutputDir);
                    mkdirs(heapdumpDir);
                    mkdirs(test.getWorkingDir());
                    mkdirs(test.getWorkingDir().toPath().resolve("temp").toFile());

                    // TODO remove once jvm.options are added to test system properties
                    test.systemProperty("java.locale.providers", "CLDR");
                }
            });
            test.getJvmArgumentProviders().add(nonInputProperties);
            test.getExtensions().add("nonInputProperties", nonInputProperties);

            test.setWorkingDir(project.file(project.getBuildDir() + "/testrun/" + test.getName().replace("#", "_")));
            test.setMaxParallelForks(Integer.parseInt(System.getProperty("tests.jvms", buildParams.get().getDefaultParallel().toString())));

            test.exclude("**/*$*.class");

            test.jvmArgs(
                "-Xmx" + System.getProperty("tests.heap.size", "512m"),
                "-Xms" + System.getProperty("tests.heap.size", "512m"),
                "-Dtests.testfeatures.enabled=true",
                "--add-opens=java.base/java.util=ALL-UNNAMED",
                // TODO: only open these for mockito when it is modularized
                "--add-opens=java.base/java.security.cert=ALL-UNNAMED",
                "--add-opens=java.base/java.nio.channels=ALL-UNNAMED",
                // org.apache.arrow.memory.core needs access java.nio internals
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.net=ALL-UNNAMED",
                "--add-opens=java.base/javax.net.ssl=ALL-UNNAMED",
                "--add-opens=java.base/java.nio.file=ALL-UNNAMED",
                "--add-opens=java.base/java.time=ALL-UNNAMED",
                "--add-opens=java.management/java.lang.management=ALL-UNNAMED",
                // Needed by UninitializedArrays to reflectively access jdk.internal.misc.Unsafe
                "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--enable-native-access=ALL-UNNAMED",
                "--add-modules=jdk.incubator.vector",
                "-XX:+HeapDumpOnOutOfMemoryError",
                "-XX:-UseGCOverheadLimit"
            );

            test.getJvmArgumentProviders().add(new SimpleCommandLineArgumentProvider("-XX:HeapDumpPath=" + heapdumpDir));
            test.getJvmArgumentProviders()
                .add(() -> List.of("-Dorg.apache.lucene.vectorization.upperJavaFeatureVersion=" + test.getJavaVersion().getMajorVersion()));
            test.getJvmArgumentProviders()
                .add(
                    () -> Integer.parseInt(test.getJavaVersion().getMajorVersion()) >= 28
                        ? List.of("-Djdk.reflect.allowNonSerializableConstruction=true")
                        : List.<String>of()
                );

            String argline = System.getProperty("tests.jvm.argline");
            if (argline != null) {
                test.jvmArgs((Object[]) argline.split(" "));
            }

            // Check if "tests.asserts" is false or "tests.jvm.argline" contains the "-da" flag.
            boolean disableAssertions = Util.getBooleanProperty("tests.asserts", true) == false
                || (argline != null && (argline.contains("-da")))
                || (argline != null && (argline.contains("-disableassertions")));

            if (disableAssertions) {
                System.out.println("disable assertions");
                test.setEnableAssertions(false);
            }
            Map<String, String> sysprops = Map.of(
                "java.awt.headless",
                "true",
                "tests.artifact",
                project.getName(),
                "jna.nosys",
                "true",
                "junit.vintage.discovery.issue.reporting.enabled",
                "false"
            );
            test.systemProperties(sysprops);

            // ignore changing test seed when build is passed -Dignore.tests.seed for cacheability
            // also ignore when configuration cache is on since the test seed as task input would break
            // configuration cache reuse.
            if (System.getProperty("ignore.tests.seed") != null || getBuildFeatures().getConfigurationCache().getActive().get()) {
                nonInputProperties.systemProperty("tests.seed", buildParams.get().getTestSeedProvider());
            } else {
                test.systemProperty("tests.seed", buildParams.get().getTestSeedProvider().get());
            }

            // don't track these as inputs since they contain absolute paths and break cache relocatability
            File gradleUserHome = project.getGradle().getGradleUserHomeDir();
            nonInputProperties.systemProperty("gradle.user.home", gradleUserHome);
            nonInputProperties.systemProperty("workspace.dir", Util.locateElasticsearchWorkspace(project.getGradle()));
            // we use 'temp' relative to CWD since this is per JVM and tests are forbidden from writing to CWD
            nonInputProperties.systemProperty("java.io.tmpdir", test.getWorkingDir().toPath().resolve("temp"));
            if (test.getName().equals("internalClusterTest")) {
                // configure a node home directory independent of the Java temp dir so that entitlements can be properly enforced
                nonInputProperties.systemProperty("tempDir", test.getWorkingDir().toPath().resolve("nodesTemp"));
            }

            SourceSetContainer sourceSets = project.getExtensions().getByType(SourceSetContainer.class);
            SourceSet mainSourceSet = sourceSets.findByName(SourceSet.MAIN_SOURCE_SET_NAME);
            SourceSet testSourceSet = sourceSets.findByName(SourceSet.TEST_SOURCE_SET_NAME);
            SourceSet internalClusterTestSourceSet = sourceSets.findByName("internalClusterTest");

            if (TEST_TASKS_WITH_ENTITLEMENTS.contains(test.getName()) && mainSourceSet != null && testSourceSet != null) {
                FileCollection mainRuntime = mainSourceSet.getRuntimeClasspath();
                FileCollection testRuntime = testSourceSet.getRuntimeClasspath();
                FileCollection internalClusterTestRuntime = ("internalClusterTest".equals(test.getName())
                    && internalClusterTestSourceSet != null) ? internalClusterTestSourceSet.getRuntimeClasspath() : project.files();
                FileCollection testOnlyFiles = testRuntime.plus(internalClusterTestRuntime).minus(mainRuntime);

                test.doFirst(task -> test.environment("es.entitlement.testOnlyPath", testOnlyFiles.getAsPath()));
            }

            test.systemProperties(getProviderFactory().systemPropertiesPrefixedBy("tests.").get());
            test.systemProperties(getProviderFactory().systemPropertiesPrefixedBy("es.").get());

            // TODO: remove setting logging level via system property
            test.systemProperty("tests.logger.level", "WARN");

            // TODO: remove this once ctx isn't added to update script params in 7.0
            test.systemProperty("es.scripting.update.ctx_in_params", "false");

            // TODO: remove this property in 8.0
            test.systemProperty("es.search.rewrite_sort", "true");

            // TODO: remove this once cname is prepended to transport.publish_address by default in 8.0
            test.systemProperty("es.transport.cname_in_publish_address", "true");

            // Disable queryable built-in roles by default in test JVMs. In-process integ tests
            // (ESIntegTestCase / ESSingleNodeTestCase and subclasses) inherit this; tests that
            // exercise the feature opt back in explicitly. REST/upgrade clusters run in separate
            // JVMs and are unaffected.
            test.systemProperty("es.queryable_built_in_roles_enabled", "false");

            // Logging is shut down explicitly, so disable Log4j's own shutdown hook as we do in jvm.options
            test.systemProperty("log4j.shutdownHookEnabled", "false");

            // Set netty system properties to the properties we configure in jvm.options
            test.systemProperty("io.netty.noUnsafe", "true");
            test.systemProperty("io.netty.noKeySetOptimization", "true");
            test.systemProperty("io.netty.recycler.maxCapacityPerThread", "0");

            test.testLogging(logging -> {
                logging.setShowExceptions(true);
                logging.setShowCauses(true);
                logging.setExceptionFormat("full");
            });

            if (OS.current().equals(OS.WINDOWS) && System.getProperty("tests.timeoutSuite") == null) {
                // Override the suite timeout to 100 min (1h:40m) for windows, because it has the most inefficient filesystem known to man
                // This choice of 100min was chosen based on a test that took 87 minutes on Windows for DocsClientYamlTestSuiteIT on 8.19
                test.systemProperty("tests.timeoutSuite", "6000000!");
            }

            /*
             *  If this project builds a shadow JAR then any unit tests should test against that artifact instead of
             *  compiled class output and dependency jars. This better emulates the runtime environment of consumers.
             */
            project.getPluginManager().withPlugin("com.gradleup.shadow", p -> {
                if (test.getName().equals(JavaPlugin.TEST_TASK_NAME)) {
                    // Remove output class files and any other dependencies from the test classpath, since the shadow JAR includes these
                    // Add any "shadow" dependencies. These are dependencies that are *not* bundled into the shadow JAR
                    Configuration shadowConfig = project.getConfigurations().getByName(ShadowBasePlugin.CONFIGURATION_NAME);
                    // Add the shadow JAR artifact itself
                    FileCollection shadowJar = project.files(project.getTasks().named("shadowJar"));
                    FileCollection mainRuntime = mainSourceSet.getRuntimeClasspath();
                    FileCollection testRuntime = testSourceSet.getRuntimeClasspath();
                    test.setClasspath(testRuntime.minus(mainRuntime).plus(shadowConfig).plus(shadowJar));
                }
            });
        });
        configureJavaBaseModuleOptions(project);
        configureEntitlements(project);
    }

    /**
     * Computes and sets the {@code --patch-module=java.base} and {@code --add-opens=java.base} JVM command line options.
     */
    private void configureJavaBaseModuleOptions(Project project) {
        project.getTasks().withType(Test.class).configureEach(test -> {
            // patch immutable collections only for "test" task
            FileCollection patchedImmutableCollections = test.getName().equals("test") ? patchedImmutableCollections(project) : null;
            if (patchedImmutableCollections != null) {
                // NAME_ONLY: only the patch content matters, the location is passed via a non-input argument provider.
                // An absolute-path-sensitive input here would key the cache entry to the checkout location.
                test.getInputs()
                    .files(patchedImmutableCollections)
                    .withPropertyName("patchedImmutableCollections")
                    .withPathSensitivity(PathSensitivity.NAME_ONLY);
                test.systemProperty("tests.hackImmutableCollections", "true");
            }

            FileCollection entitlementBridge = TEST_TASKS_WITH_ENTITLEMENTS.contains(test.getName()) ? entitlementBridge(project) : null;
            if (entitlementBridge != null) {
                // Classpath normalization so the JAR manifest (which embeds a build timestamp) is ignored,
                // via the rules in ElasticsearchJavaBasePlugin#configureInputNormalization.
                test.getInputs()
                    .files(entitlementBridge)
                    .withPropertyName("entitlementBridgeJavaBasePatch")
                    .withNormalizer(ClasspathNormalizer.class);
            }

            test.getJvmArgumentProviders().add(() -> {
                String javaBasePatch = Stream.concat(
                    singleFilePath(patchedImmutableCollections).map(str -> str + "/java.base"),
                    singleFilePath(entitlementBridge)
                ).collect(joining(File.pathSeparator));

                return javaBasePatch.isEmpty()
                    ? List.of()
                    : List.of("--patch-module=java.base=" + javaBasePatch, "--add-opens=java.base/java.util=ALL-UNNAMED");
            });
        });
    }

    private Stream<String> singleFilePath(FileCollection collection) {
        return Stream.ofNullable(collection).filter(fc -> fc.isEmpty() == false).map(FileCollection::getSingleFile).map(File::toString);
    }

    private static FileCollection patchedImmutableCollections(Project project) {
        String patchProject = ":test:immutable-collections-patch";
        if (project.findProject(patchProject) == null) {
            return null; // build tests may not have this project, just skip
        }
        String configurationName = "immutableCollectionsPatch";
        FileCollection patchedFileCollection = project.getConfigurations()
            .create(configurationName, config -> config.setCanBeConsumed(false));
        var deps = project.getDependencies();
        deps.add(configurationName, deps.project(Map.of("path", patchProject, "configuration", "patch")));
        return patchedFileCollection;
    }

    private static FileCollection entitlementBridge(Project project) {
        return project.getConfigurations().findByName("entitlementBridge");
    }

    /**
     * Sets the required JVM options and system properties to enable entitlement enforcement on tests.
     * <p>
     * One command line option is set in {@link #configureJavaBaseModuleOptions} out of necessity,
     * since the command line can have only one {@code --patch-module} option for a given module.
     */
    private static void configureEntitlements(Project project) {
        Configuration agentConfig = project.getConfigurations().create("entitlementAgent");
        Project agent = project.findProject(":libs:entitlement:agent");
        if (agent != null) {
            agentConfig.defaultDependencies(
                deps -> { deps.add(project.getDependencies().project(Map.of("path", ":libs:entitlement:agent"))); }
            );
        }
        FileCollection agentFiles = agentConfig;

        Configuration bridgeConfig = project.getConfigurations().create("entitlementBridge");
        Project bridge = project.findProject(":libs:entitlement:bridge");
        if (bridge != null) {
            bridgeConfig.defaultDependencies(
                deps -> { deps.add(project.getDependencies().project(Map.of("path", ":libs:entitlement:bridge"))); }
            );
        }

        project.getTasks()
            .withType(Test.class)
            .matching(test -> TEST_TASKS_WITH_ENTITLEMENTS.contains(test.getName()))
            .configureEach(test -> {
                // See also SystemJvmOptions.maybeAttachEntitlementAgent.
                SystemPropertyCommandLineArgumentProvider nonInputSystemProperties = test.getExtensions()
                    .getByType(SystemPropertyCommandLineArgumentProvider.class);

                // Agent
                test.getInputs()
                    .files(agentFiles)
                    .optional(true)
                    .withPropertyName("entitlementAgent")
                    .withNormalizer(ClasspathNormalizer.class);
                nonInputSystemProperties.systemProperty("es.entitlement.agentJar", agentFiles::getAsPath);
                nonInputSystemProperties.systemProperty("jdk.attach.allowAttachSelf", () -> agentFiles.isEmpty() ? "false" : "true");

                // Bridge
                // The bridge jar is already declared as a task input in configureJavaBaseModuleOptions (property
                // "entitlementBridgeJavaBasePatch"), where it is patched into java.base. Registering the same
                // configuration as an input again here would only fingerprint identical content under a second
                // property name, so we don't.
                String modulesContainingEntitlementInstrumentation = "java.logging,java.net.http,java.naming,jdk.net,jdk.zipfs";
                // Tests may not be modular, but the JDK still is
                test.jvmArgs(
                    "--add-exports=java.base/org.elasticsearch.entitlement.bridge=ALL-UNNAMED,"
                        + modulesContainingEntitlementInstrumentation
                );
            });
    }

}
