/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.test.rest;

import groovy.lang.Closure;

import org.elasticsearch.gradle.Architecture;
import org.elasticsearch.gradle.DistributionDownloadPlugin;
import org.elasticsearch.gradle.ElasticsearchDistribution;
import org.elasticsearch.gradle.ElasticsearchDistributionType;
import org.elasticsearch.gradle.Version;
import org.elasticsearch.gradle.VersionProperties;
import org.elasticsearch.gradle.distribution.ElasticsearchDistributionTypes;
import org.elasticsearch.gradle.internal.ElasticsearchJavaBasePlugin;
import org.elasticsearch.gradle.internal.InternalDistributionDownloadPlugin;
import org.elasticsearch.gradle.internal.PluginModuleRegistryService;
import org.elasticsearch.gradle.internal.docker.ServerLauncherNativeImage;
import org.elasticsearch.gradle.internal.test.ClusterFeaturesMetadataPlugin;
import org.elasticsearch.gradle.internal.test.ErrorReportingTestListener;
import org.elasticsearch.gradle.plugin.BasePluginBuildPlugin;
import org.elasticsearch.gradle.test.SystemPropertyCommandLineArgumentProvider;
import org.elasticsearch.gradle.transform.UnzipTransform;
import org.elasticsearch.gradle.util.GradleUtils;
import org.gradle.api.Action;
import org.gradle.api.Named;
import org.gradle.api.NamedDomainObjectContainer;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.artifacts.Dependency;
import org.gradle.api.artifacts.DependencySet;
import org.gradle.api.artifacts.ProjectDependency;
import org.gradle.api.artifacts.type.ArtifactTypeDefinition;
import org.gradle.api.attributes.Attribute;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.FileCollection;
import org.gradle.api.file.FileTree;
import org.gradle.api.internal.artifacts.dependencies.ProjectDependencyInternal;
import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.gradle.api.plugins.JvmToolchainsPlugin;
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;
import org.gradle.api.tasks.ClasspathNormalizer;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.Internal;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.testing.Test;
import org.gradle.api.tasks.util.PatternFilterable;
import org.gradle.jvm.toolchain.JavaLanguageVersion;
import org.gradle.jvm.toolchain.JavaToolchainService;
import org.gradle.jvm.toolchain.JavaToolchainSpec;
import org.gradle.jvm.toolchain.JvmVendorSpec;
import org.gradle.process.CommandLineArgumentProvider;

import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import javax.inject.Inject;

import static org.elasticsearch.gradle.internal.util.ParamsUtils.loadBuildParams;
import static org.elasticsearch.gradle.util.OsUtils.jdkIsIncompatibleWithOS;

/**
 * Base plugin used for wiring up build tasks to REST testing tasks using new JUnit rule-based test clusters framework.
 */
public class RestTestBasePlugin implements Plugin<Project> {

    private static final String TESTS_MAX_PARALLEL_FORKS_SYSPROP = "tests.max.parallel.forks";
    private static final String TESTS_REST_MAX_PARALLEL_TASKS_SYSPROP = "tests.rest.maxParallelTasks";
    private static final String DEFAULT_DISTRIBUTION_SYSPROP = "tests.default.distribution";
    private static final String INTEG_TEST_DISTRIBUTION_SYSPROP = "tests.integ-test.distribution";
    private static final String BWC_SNAPSHOT_DISTRIBUTION_SYSPROP_PREFIX = "tests.snapshot.distribution.";
    private static final String BWC_RELEASED_DISTRIBUTION_SYSPROP_PREFIX = "tests.release.distribution.";
    private static final String TESTS_CLUSTER_MODULES_PATH_SYSPROP = "tests.cluster.modules.path";
    private static final String TESTS_CLUSTER_PLUGINS_PATH_SYSPROP = "tests.cluster.plugins.path";
    private static final String DEFAULT_REST_INTEG_TEST_DISTRO = "default_distro";
    private static final String INTEG_TEST_REST_INTEG_TEST_DISTRO = "integ_test_distro";
    private static final String MODULES_CONFIGURATION = "clusterModules";
    private static final String PLUGINS_CONFIGURATION = "clusterPlugins";
    private static final String EXTRACTED_PLUGINS_CONFIGURATION = "extractedPlugins";
    private static final Attribute<String> CONFIGURATION_ATTRIBUTE = Attribute.of("test-cluster-artifacts", String.class);
    private static final String FEATURES_METADATA_CONFIGURATION = "featuresMetadataDeps";
    private static final String DEFAULT_DISTRO_FEATURES_METADATA_CONFIGURATION = "defaultDistrofeaturesMetadataDeps";
    private static final String TESTS_FEATURES_METADATA_PATH = "tests.features.metadata.path";
    private static final String MINIMUM_WIRE_COMPATIBLE_VERSION_SYSPROP = "tests.minimum.wire.compatible";

    /**
     * Distribution files that are left out of the content fingerprint of REST test tasks because they are not reproducible.
     * <p>
     * The GraalVM {@code native-image} server launcher shipped in Linux distributions differs byte-for-byte on every build.
     * Concurrent CI builds therefore push different binaries under the same build cache key of the producing task, and
     * every test task consuming the distribution ends up with a new cache key. The binary is derived from the launcher
     * jars in the same directory, which remain fingerprinted via the {@code -classpath} input. Whether the binary is present
     * (it decides between the native and the JVM launcher) and the settings it is built with are fingerprinted instead by
     * {@link NativeLauncherInput}.
     */
    static final List<String> NON_REPRODUCIBLE_DISTRIBUTION_FILES = List.of("**/lib/tools/server-launcher/server-launcher");
    public static final Action<JavaToolchainSpec> JAVA_TOOLCHAIN_JDK_ADOPTIUM_SPEC_ACTION = spec -> {
        spec.getVendor().set(JvmVendorSpec.ADOPTIUM);
        spec.getLanguageVersion().set(JavaLanguageVersion.of(17));
    };

    private static final Logger LOGGER = Logging.getLogger(RestTestBasePlugin.class);

    private final ProviderFactory providerFactory;

    @Inject
    public RestTestBasePlugin(ProviderFactory providerFactory) {
        this.providerFactory = providerFactory;
    }

    @Override
    public void apply(Project project) {
        project.getPluginManager().apply(ElasticsearchJavaBasePlugin.class);
        project.getPluginManager().apply(InternalDistributionDownloadPlugin.class);
        project.getPluginManager().apply(JvmToolchainsPlugin.class);
        var bwcVersions = loadBuildParams(project).get().getBwcVersions();

        // Register integ-test and default distributions
        ElasticsearchDistribution defaultDistro = createDistribution(
            project,
            DEFAULT_REST_INTEG_TEST_DISTRO,
            VersionProperties.getElasticsearch(),
            false
        );
        ElasticsearchDistribution integTestDistro = createDistribution(
            project,
            INTEG_TEST_REST_INTEG_TEST_DISTRO,
            VersionProperties.getElasticsearch(),
            ElasticsearchDistributionTypes.INTEG_TEST_ZIP,
            false
        );

        // Create configures for module and plugin dependencies
        Configuration modulesConfiguration = createPluginConfiguration(project, MODULES_CONFIGURATION, true, false);
        Configuration pluginsConfiguration = createPluginConfiguration(project, PLUGINS_CONFIGURATION, false, false);
        Configuration extractedPluginsConfiguration = createPluginConfiguration(project, EXTRACTED_PLUGINS_CONFIGURATION, true, true);
        extractedPluginsConfiguration.extendsFrom(pluginsConfiguration);
        configureArtifactTransforms(project);

        // Create configuration for aggregating feature metadata
        FileCollection featureMetadataConfig = project.getConfigurations().create(FEATURES_METADATA_CONFIGURATION, c -> {
            c.setCanBeConsumed(false);
            c.setCanBeResolved(true);
            c.attributes(
                a -> a.attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ClusterFeaturesMetadataPlugin.FEATURES_METADATA_TYPE)
            );
            c.defaultDependencies(d -> d.add(project.getDependencies().project(Map.of("path", ":server"))));
            c.withDependencies(dependencies -> {
                // We can't just use Configuration#extendsFrom() here as we'd inherit the wrong project configuration
                copyDependencies(project, dependencies, modulesConfiguration);
                copyDependencies(project, dependencies, pluginsConfiguration);
            });
        });

        FileCollection defaultDistroFeatureMetadataConfig = project.getConfigurations()
            .create(DEFAULT_DISTRO_FEATURES_METADATA_CONFIGURATION, c -> {
                c.setCanBeConsumed(false);
                c.setCanBeResolved(true);
                c.attributes(
                    a -> a.attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ClusterFeaturesMetadataPlugin.FEATURES_METADATA_TYPE)
                );
                c.defaultDependencies(
                    d -> d.add(project.getDependencies().project(Map.of("path", ":distribution", "configuration", "featuresMetadata")))
                );
            });

        // For plugin and module projects, register the current project plugin bundle as a dependency
        project.getPluginManager().withPlugin("elasticsearch.esplugin", plugin -> {
            if (GradleUtils.isModuleProject(project.getPath())) {
                project.getDependencies().add(MODULES_CONFIGURATION, getExplodedBundleDependency(project, project.getPath()));
            } else {
                project.getDependencies().add(PLUGINS_CONFIGURATION, getBundleZipTaskDependency(project, project.getPath()));
            }

        });

        // Register the restTests project extension
        RestIntegTestsExtension restTests = project.getExtensions().create("restTests", RestIntegTestsExtension.class, project);
        Provider<RestIntegTestThrottle> restIntegTestThrottle = project.getGradle()
            .getSharedServices()
            .registerIfAbsent("restIntegTestThrottle", RestIntegTestThrottle.class, spec -> {
                int maxWorkers = project.getGradle().getStartParameter().getMaxWorkerCount();
                spec.getMaxParallelUsages()
                    .set(
                        providerFactory.systemProperty(TESTS_REST_MAX_PARALLEL_TASKS_SYSPROP)
                            .map(Integer::parseInt)
                            .orElse(Math.max(1, maxWorkers * 3 / 8))
                    );
            });
        // Apply standard REST integ-test configuration to all REST integ test tasks (plain Test tasks registered
        // via restTests.register). restTests.configureEach uses a plain
        // withType(Test).configureEach internally, registered here at apply time so it runs before the task's own
        // register action and before any build-script restTests.tasks.configureEach closures.
        restTests.configureEach(task -> {
            SystemPropertyCommandLineArgumentProvider nonInputSystemProperties = task.getExtensions()
                .getByType(SystemPropertyCommandLineArgumentProvider.class);

            task.dependsOn(integTestDistro, modulesConfiguration);
            registerDistributionInputs(task, integTestDistro);

            // Each task starts its own clusters; the configuration cache runs tasks of the same project in parallel
            task.usesService(restIntegTestThrottle);

            // Pass feature metadata on to tests
            task.getInputs().files(featureMetadataConfig).withPathSensitivity(PathSensitivity.NONE);
            nonInputSystemProperties.systemProperty(TESTS_FEATURES_METADATA_PATH, () -> featureMetadataConfig.getAsPath());

            // Enable parallel execution for these tests since each test gets its own cluster
            task.setMaxParallelForks(Math.max(1, task.getProject().getGradle().getStartParameter().getMaxWorkerCount() / 2));
            nonInputSystemProperties.systemProperty(TESTS_MAX_PARALLEL_FORKS_SYSPROP, () -> String.valueOf(task.getMaxParallelForks()));

            // Disable test failure reporting since this stuff is now captured in build scans
            task.getExtensions().getByType(ErrorReportingTestListener.class).setDumpOutputOnFailure(false);

            // Disable the syscall filter since the test framework needs to fork processes
            task.systemProperty("tests.system_call_filter", "false");

            // Pass minimum wire compatible version which is used by upgrade tests
            task.systemProperty(MINIMUM_WIRE_COMPATIBLE_VERSION_SYSPROP, bwcVersions.getMinimumWireCompatibleVersion());

            // Register plugins and modules as task inputs and pass paths as system properties to tests
            var modulePath = project.getObjects().fileCollection().from(modulesConfiguration);
            nonInputSystemProperties.systemProperty(TESTS_CLUSTER_MODULES_PATH_SYSPROP, modulePath::getAsPath);
            registerConfigurationInputs(task, modulesConfiguration.getName(), modulePath);
            var pluginPath = project.getObjects().fileCollection().from(pluginsConfiguration);
            nonInputSystemProperties.systemProperty(TESTS_CLUSTER_PLUGINS_PATH_SYSPROP, pluginPath::getAsPath);
            registerConfigurationInputs(
                task,
                extractedPluginsConfiguration.getName(),
                project.getObjects().fileCollection().from(extractedPluginsConfiguration)
            );

            // Wire up integ-test distribution by default for all test tasks
            FileCollection extracted = integTestDistro.getExtracted();
            nonInputSystemProperties.systemProperty(INTEG_TEST_DISTRIBUTION_SYSPROP, () -> extracted.getSingleFile().getPath());

            // Add `usesDefaultDistribution()` extension method to test tasks to indicate they require the default distro
            task.getExtensions().getExtraProperties().set("usesDefaultDistribution", new Closure<Void>(task) {
                @Override
                public Void call(Object... args) {
                    if (reasonForUsageProvided(args) == false) {
                        throw new IllegalArgumentException(
                            "Reason for using `usesDefaultDistribution` required.\nUse usesDefaultDistribution(\"reason why default distro is required here\")."
                        );
                    }
                    task.dependsOn(defaultDistro);
                    registerDistributionInputs(task, defaultDistro);

                    nonInputSystemProperties.systemProperty(
                        DEFAULT_DISTRIBUTION_SYSPROP,
                        providerFactory.provider(() -> defaultDistro.getExtracted().getSingleFile().getPath())
                    );

                    // If we are using the default distribution we need to register all module feature metadata.
                    // The metadata is a single deterministic JSON file emitted by the cacheable
                    // ClusterFeaturesMetadataTask, so the file name is a stable key and the content can be
                    // compared via classpath normalization rather than byte-for-byte. This avoids pinning
                    // the test cache key to absolute paths (PathSensitivity.NONE, the historical setting)
                    // and lets :javaRestTest tasks that depend on a stable default distribution hit the
                    // remote build cache across checkouts and across feature-set-only changes.
                    task.getInputs()
                        .files(defaultDistroFeatureMetadataConfig)
                        .withPropertyName("defaultDistroFeatureMetadata")
                        .withNormalizer(ClasspathNormalizer.class);
                    nonInputSystemProperties.systemProperty(TESTS_FEATURES_METADATA_PATH, defaultDistroFeatureMetadataConfig::getAsPath);

                    return null;
                }

                private static boolean reasonForUsageProvided(Object[] args) {
                    return args.length == 1 && args[0] instanceof String && ((String) args[0]).isBlank() == false;
                }
            });

            // Add `usesBwcDistribution(version)` extension method to test tasks to indicate they require a BWC distribution
            task.getExtensions().getExtraProperties().set("usesBwcDistribution", new Closure<Void>(task) {
                @Override
                public Void call(Object... args) {
                    if (args.length != 1 || args[0] instanceof Version == false) {
                        throw new IllegalArgumentException("Expected exactly one argument of type org.elasticsearch.gradle.Version");
                    }

                    Version version = (Version) args[0];
                    boolean isReleased = bwcVersions.unreleasedInfo(version) == null;
                    String versionString = version.toString();
                    ElasticsearchDistribution bwcDistro = createDistribution(project, "bwc_" + versionString, versionString, false);

                    handleJdkIncompatibleWithOS(version, project, task);
                    task.dependsOn(bwcDistro);
                    registerDistributionInputs(task, bwcDistro);

                    nonInputSystemProperties.systemProperty(
                        (isReleased ? BWC_RELEASED_DISTRIBUTION_SYSPROP_PREFIX : BWC_SNAPSHOT_DISTRIBUTION_SYSPROP_PREFIX) + versionString,
                        providerFactory.provider(() -> bwcDistro.getExtracted().getSingleFile().getPath())
                    );

                    if (version.before(bwcVersions.getMinimumWireCompatibleVersion())) {
                        // If we are upgrade testing older versions we also need to upgrade to 7.last
                        this.call(bwcVersions.getMinimumWireCompatibleVersion());
                    }
                    return null;
                }
            });

            task.getExtensions().getExtraProperties().set("usesBwcDistributionFromRef", new Closure<Void>(task) {
                @Override
                public Void call(Object... args) {
                    if (args.length != 2 || args[0] instanceof String == false || args[1] instanceof Version == false) {
                        throw new IllegalArgumentException("Expected arguments (String refSpec, org.elasticsearch.gradle.Version version)");
                    }

                    String refSpec = (String) args[0];
                    Version version = (Version) args[1];
                    boolean isDetachedVersion = true;
                    String versionString = version.toString();

                    ElasticsearchDistribution bwcDistro = createDistribution(project, "bwc_" + refSpec, versionString, isDetachedVersion);
                    handleJdkIncompatibleWithOS(version, project, task);

                    task.dependsOn(bwcDistro);
                    registerDistributionInputs(task, bwcDistro);

                    nonInputSystemProperties.systemProperty(
                        BWC_SNAPSHOT_DISTRIBUTION_SYSPROP_PREFIX + versionString,
                        providerFactory.provider(() -> bwcDistro.getExtracted().getSingleFile().getPath())
                    );
                    return null;
                }
            });
        });
    }

    /**
     * Older distributions ship with openjdk versions that are not compatible with newer kernels of ubuntu 24.04 and later
     * Therefore we pass explicitly the runtime java to use the adoptium jdk that is maintained longer and compatible
     * with newer kernels.
     * 8.10.4 is the last version shipped with jdk < 21. We configure these cluster to run with jdk 17 adoptium as 17 was
     * the last LTS release before 21
     */
    private static void handleJdkIncompatibleWithOS(Version version, Project project, Test task) {
        if (jdkIsIncompatibleWithOS(version)) {
            var toolChainService = project.getExtensions().getByType(JavaToolchainService.class);
            var fallbackJdk17Launcher = toolChainService.launcherFor(JAVA_TOOLCHAIN_JDK_ADOPTIUM_SPEC_ACTION);
            task.environment(
                "ES_FALLBACK_JAVA_HOME",
                fallbackJdk17Launcher.get().getMetadata().getInstallationPath().getAsFile().getPath()
            );
        }
    }

    private void copyDependencies(Project project, DependencySet dependencies, Configuration configuration) {
        configuration.getDependencies()
            .stream()
            .filter(d -> d instanceof ProjectDependency)
            .map(d -> project.getDependencies().project(Map.of("path", ((ProjectDependencyInternal) d).getPath())))
            .forEach(dependencies::add);
    }

    private ElasticsearchDistribution createDistribution(Project project, String name, String version, boolean detachedVersion) {
        return createDistribution(project, name, version, null, detachedVersion);
    }

    private ElasticsearchDistribution createDistribution(
        Project project,
        String name,
        String version,
        ElasticsearchDistributionType type,
        boolean detachedVersion
    ) {
        NamedDomainObjectContainer<ElasticsearchDistribution> distributions = DistributionDownloadPlugin.getContainer(project);
        ElasticsearchDistribution maybeDistro = distributions.findByName(name);
        if (maybeDistro == null) {
            return distributions.create(name, distro -> {
                distro.setVersion(version);
                distro.setDetachedVersion(detachedVersion);
                distro.setArchitecture(Architecture.current());
                if (type != null) {
                    distro.setType(type);
                }
            });
        } else {
            return maybeDistro;
        }
    }

    private FileTree getDistributionFiles(ElasticsearchDistribution distribution, Action<PatternFilterable> patternFilter) {
        return distribution.getExtracted().getAsFileTree().matching(patternFilter);
    }

    private void registerConfigurationInputs(Task task, String configurationName, ConfigurableFileCollection configuration) {
        task.getInputs()
            .files(providerFactory.provider(() -> configuration.getAsFileTree().filter(f -> f.getName().endsWith(".jar") == false)))
            .withPropertyName(configurationName + "-files")
            .withPathSensitivity(PathSensitivity.RELATIVE);

        task.getInputs()
            .files(providerFactory.provider(() -> configuration.getAsFileTree().filter(f -> f.getName().endsWith(".jar"))))
            .withPropertyName(configurationName + "-classpath")
            .withNormalizer(ClasspathNormalizer.class);
    }

    private void registerDistributionInputs(Test task, ElasticsearchDistribution distribution) {
        task.getInputs()
            .files(providerFactory.provider(() -> getDistributionFiles(distribution, RestTestBasePlugin::distributionNonJarFiles)))
            .withPropertyName(distribution.getName() + "-files")
            .withPathSensitivity(PathSensitivity.RELATIVE);

        task.getInputs()
            .files(providerFactory.provider(() -> getDistributionFiles(distribution, filter -> filter.include("**/*.jar"))))
            .withPropertyName(distribution.getName() + "-classpath")
            .withNormalizer(ClasspathNormalizer.class);

        ConfigurableFileCollection nativeLauncher = task.getProject()
            .getObjects()
            .fileCollection()
            .from(providerFactory.provider(() -> getDistributionFiles(distribution, f -> f.include(NON_REPRODUCIBLE_DISTRIBUTION_FILES))));
        task.getJvmArgumentProviders().add(new NativeLauncherInput(distribution.getName() + "-native-launcher", nativeLauncher));
    }

    /**
     * Stands in for the non-reproducible native launcher binary in the inputs of a REST test task, see
     * {@link #NON_REPRODUCIBLE_DISTRIBUTION_FILES}. It is a no-op argument provider because only an argument provider's
     * {@code @Input} getter is evaluated at execution time, once the distribution is extracted, also with the configuration
     * cache.
     */
    static class NativeLauncherInput implements CommandLineArgumentProvider, Named {
        private final String name;
        private final FileCollection nativeLauncher;

        NativeLauncherInput(String name, FileCollection nativeLauncher) {
            this.name = name;
            this.nativeLauncher = nativeLauncher;
        }

        @Override
        @Internal
        public String getName() {
            return name;
        }

        /**
         * Distinguishes runs against the native launcher from runs against the JVM fallback (the native-image build is
         * skipped without Docker), and invalidates results when the native-image settings change.
         * <p>
         * shortcut: the settings are those of this checkout, also for BWC distributions built from another branch, so a
         * settings-only change on a BWC branch does not invalidate upgrade tests here. That branch's own REST tests do pick
         * it up. Ship the settings inside the distribution if upgrade tests need to track them.
         */
        @Input
        public String getNativeLauncher() {
            return nativeLauncher.isEmpty() ? "absent" : ServerLauncherNativeImage.settings();
        }

        @Override
        public Iterable<String> asArguments() {
            return List.of();
        }
    }

    /**
     * Selects the non-jar distribution files whose content is fingerprinted as a REST test input: everything except jars
     * (fingerprinted separately with classpath normalization) and {@link #NON_REPRODUCIBLE_DISTRIBUTION_FILES}.
     */
    static void distributionNonJarFiles(PatternFilterable filter) {
        filter.exclude("**/*.jar");
        filter.exclude(NON_REPRODUCIBLE_DISTRIBUTION_FILES);
    }

    private Optional<String> findModulePath(PluginModuleRegistryService pluginModuleRegistryService, String pluginName) {
        return pluginModuleRegistryService.modulePath(pluginName);
    }

    private PluginModuleRegistryService pluginModuleRegistryService(Project project) {
        return project.getGradle()
            .getSharedServices()
            .registerIfAbsent(PluginModuleRegistryService.NAME, PluginModuleRegistryService.class, spec -> {})
            .get();
    }

    private Configuration createPluginConfiguration(Project project, String name, boolean useExploded, boolean isExtended) {
        return project.getConfigurations().create(name, c -> {
            c.attributes(a -> a.attribute(CONFIGURATION_ATTRIBUTE, name));
            if (useExploded) {
                c.attributes(a -> a.attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ArtifactTypeDefinition.DIRECTORY_TYPE));
            } else {
                c.attributes(a -> a.attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ArtifactTypeDefinition.ZIP_TYPE));
            }
            if (isExtended == false) {
                c.withDependencies(dependencies -> {
                    PluginModuleRegistryService pluginModuleRegistryService = pluginModuleRegistryService(project);
                    // Add dependencies of any modules
                    Collection<Dependency> additionalDependencies = new LinkedHashSet<>();
                    for (Iterator<Dependency> iterator = dependencies.iterator(); iterator.hasNext();) {
                        Dependency dependency = iterator.next();
                        if (dependency instanceof ProjectDependency projectDependency) {
                            String dependencyProjectPath = projectDependency.getPath();
                            List<String> extendedPlugins = pluginModuleRegistryService.extendedPlugins(dependencyProjectPath);

                            if (pluginModuleRegistryService.isRegistered(dependencyProjectPath) == false) {
                                LOGGER.debug(
                                    "No plugin registry entry for project dependency [{}] while resolving configuration [{}]",
                                    dependencyProjectPath,
                                    c.getName()
                                );
                            }

                            // Replace project dependency with explicit dependency on exploded configuration to workaround variant bug
                            if (projectDependency.getTargetConfiguration() == null) {
                                iterator.remove();
                                additionalDependencies.add(
                                    useExploded
                                        ? getExplodedBundleDependency(project, dependencyProjectPath)
                                        : getBundleZipTaskDependency(project, dependencyProjectPath)
                                );
                            }

                            for (String extendedPlugin : extendedPlugins) {
                                Optional<String> modulePath = findModulePath(pluginModuleRegistryService, extendedPlugin);
                                if (modulePath.isPresent()) {
                                    additionalDependencies.add(
                                        useExploded
                                            ? getExplodedBundleDependency(project, modulePath.get())
                                            : getBundleZipTaskDependency(project, modulePath.get())
                                    );
                                } else {
                                    LOGGER.debug(
                                        "No module project registered for extended plugin [{}] referenced by [{}]",
                                        extendedPlugin,
                                        dependencyProjectPath
                                    );
                                }
                            }
                        }
                    }

                    dependencies.addAll(additionalDependencies);
                });
            }
        });
    }

    private Dependency getExplodedBundleDependency(Project project, String projectPath) {
        return project.getDependencies()
            .project(Map.of("path", projectPath, "configuration", BasePluginBuildPlugin.EXPLODED_BUNDLE_CONFIG));
    }

    private Dependency getBundleZipTaskDependency(Project project, String projectPath) {
        // Depend on the bundle zip as attribute-free files (not the project's "zip" configuration) so that the
        // consuming configuration's zip->directory UnzipTransform can still apply. Pinning the "zip" configuration
        // here breaks resolution for extracted-plugin (directory) consumers. This cross-project task read is not
        // flagged by the isolated-projects ArchUnit rules and is left for a dedicated follow-up.
        Project dependencyProject = project.findProject(projectPath);
        return project.getDependencies()
            .create(project.files(dependencyProject.getTasks().named(BasePluginBuildPlugin.BUNDLE_PLUGIN_TASK_NAME)));
    }

    private void configureArtifactTransforms(Project project) {
        project.getDependencies().registerTransform(UnzipTransform.class, transformSpec -> {
            transformSpec.getFrom().attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ArtifactTypeDefinition.ZIP_TYPE);
            transformSpec.getTo().attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ArtifactTypeDefinition.DIRECTORY_TYPE);
            transformSpec.getParameters().setAsFiletreeOutput(false);
        });
    }

    public abstract static class RestIntegTestThrottle implements BuildService<BuildServiceParameters.None> {}
}
