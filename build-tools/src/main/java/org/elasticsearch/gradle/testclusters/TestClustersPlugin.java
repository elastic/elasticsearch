/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.gradle.testclusters;

import org.elasticsearch.gradle.DistributionDownloadPlugin;
import org.elasticsearch.gradle.ReaperPlugin;
import org.elasticsearch.gradle.ReaperService;
import org.elasticsearch.gradle.Version;
import org.elasticsearch.gradle.transform.UnzipTransform;
import org.elasticsearch.gradle.util.GradleUtils;
import org.gradle.api.NamedDomainObjectContainer;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.artifacts.type.ArtifactTypeDefinition;
import org.gradle.api.attributes.Attribute;
import org.gradle.api.file.ArchiveOperations;
import org.gradle.api.file.FileSystemOperations;
import org.gradle.api.internal.file.FileOperations;
import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.gradle.api.plugins.JvmToolchainsPlugin;
import org.gradle.api.provider.Property;
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;
import org.gradle.build.event.BuildEventsListenerRegistry;
import org.gradle.internal.jvm.Jvm;
import org.gradle.jvm.toolchain.JavaLanguageVersion;
import org.gradle.jvm.toolchain.JavaLauncher;
import org.gradle.jvm.toolchain.JavaToolchainService;
import org.gradle.jvm.toolchain.JvmVendorSpec;
import org.gradle.process.ExecOperations;
import org.gradle.tooling.events.FinishEvent;
import org.gradle.tooling.events.OperationCompletionListener;
import org.gradle.tooling.events.task.TaskFailureResult;
import org.gradle.tooling.events.task.TaskFinishEvent;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import javax.inject.Inject;

import static org.elasticsearch.gradle.util.GradleUtils.noop;

public class TestClustersPlugin implements Plugin<Project> {

    public static final Attribute<Boolean> BUNDLE_ATTRIBUTE = Attribute.of("bundle", Boolean.class);

    public static final String EXTENSION_NAME = "testClusters";
    public static final String THROTTLE_SERVICE_NAME = "testClustersThrottle";

    private static final String LIST_TASK_NAME = "listTestClusters";
    public static final String REGISTRY_SERVICE_NAME = "testClustersRegistry";
    private static final Logger logger = Logging.getLogger(TestClustersPlugin.class);
    public static final String TEST_CLUSTER_TASKS_SERVICE = "testClusterTasksService";
    private final ProviderFactory providerFactory;
    private Provider<File> runtimeJavaProvider;
    private Function<Version, Boolean> isReleasedVersion = v -> true;

    @Inject
    protected FileSystemOperations getFileSystemOperations() {
        throw new UnsupportedOperationException();
    }

    @Inject
    protected ArchiveOperations getArchiveOperations() {
        throw new UnsupportedOperationException();
    }

    @Inject
    protected ExecOperations getExecOperations() {
        throw new UnsupportedOperationException();
    }

    @Inject
    protected FileOperations getFileOperations() {
        throw new UnsupportedOperationException();
    }

    @Inject
    public TestClustersPlugin(ProviderFactory providerFactory) {
        this.providerFactory = providerFactory;
    }

    public void setRuntimeJava(Provider<File> runtimeJava) {
        this.runtimeJavaProvider = runtimeJava;
    }

    public void setIsReleasedVersion(Function<Version, Boolean> isReleasedVersion) {
        this.isReleasedVersion = isReleasedVersion;
    }

    @Override
    public void apply(Project project) {
        project.getPlugins().apply(DistributionDownloadPlugin.class);
        project.getPlugins().apply(JvmToolchainsPlugin.class);
        project.getPluginManager().apply(ReaperPlugin.class);
        Provider<ReaperService> reaperServiceProvider = GradleUtils.getBuildService(
            project.getGradle().getSharedServices(),
            ReaperPlugin.REAPER_SERVICE_NAME
        );

        JavaToolchainService toolChainService = project.getExtensions().getByType(JavaToolchainService.class);
        Provider<JavaLauncher> fallbackJdk17Launcher = toolChainService.launcherFor(spec -> {
            spec.getVendor().set(JvmVendorSpec.ADOPTIUM);
            spec.getLanguageVersion().set(JavaLanguageVersion.of(17));
        });

        runtimeJavaProvider = providerFactory.provider(
            () -> System.getenv("RUNTIME_JAVA_HOME") == null ? Jvm.current().getJavaHome() : new File(System.getenv("RUNTIME_JAVA_HOME"))
        );

        // register cluster registry as a global build service
        Provider<TestClustersRegistry> testClustersRegistryProvider = project.getGradle()
            .getSharedServices()
            .registerIfAbsent(REGISTRY_SERVICE_NAME, TestClustersRegistry.class, noop());

        // enable the DSL to describe clusters
        NamedDomainObjectContainer<ElasticsearchCluster> container = createTestClustersContainerExtension(
            project,
            testClustersRegistryProvider,
            reaperServiceProvider,
            fallbackJdk17Launcher
        );

        // provide a task to be able to list defined clusters.
        createListClustersTask(project, container);

        // register throttle so we only run at most max-workers/2 nodes concurrently
        Provider<TestClustersThrottle> testClustersThrottleProvider = registerThrottle(project);

        project.getTasks().withType(TestClustersAware.class).configureEach(task -> { task.usesService(testClustersThrottleProvider); });
        project.getPluginManager().apply(TestClustersHookPlugin.class);
        configureArtifactTransforms(project);
    }

    private void configureArtifactTransforms(Project project) {
        project.getDependencies().getAttributesSchema().attribute(BUNDLE_ATTRIBUTE);
        project.getDependencies().getArtifactTypes().maybeCreate(ArtifactTypeDefinition.ZIP_TYPE);
        project.getDependencies().registerTransform(UnzipTransform.class, transformSpec -> {
            transformSpec.getFrom()
                .attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ArtifactTypeDefinition.ZIP_TYPE)
                .attribute(BUNDLE_ATTRIBUTE, true);
            transformSpec.getTo()
                .attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, ArtifactTypeDefinition.DIRECTORY_TYPE)
                .attribute(BUNDLE_ATTRIBUTE, true);
            transformSpec.getParameters().setAsFiletreeOutput(true);
        });
    }

    /**
     * Registers the build-wide throttle shared by all tasks that start test clusters.
     */
    public static Provider<TestClustersThrottle> registerThrottle(Project project) {
        return project.getGradle()
            .getSharedServices()
            .registerIfAbsent(
                THROTTLE_SERVICE_NAME,
                TestClustersThrottle.class,
                spec -> spec.getMaxParallelUsages().set(Math.max(1, project.getGradle().getStartParameter().getMaxWorkerCount() / 2))
            );
    }

    private NamedDomainObjectContainer<ElasticsearchCluster> createTestClustersContainerExtension(
        Project project,
        Provider<TestClustersRegistry> testClustersRegistryProvider,
        Provider<ReaperService> reaper,
        Provider<JavaLauncher> fallbackJdk17Launcher
    ) {
        // Create an extensions that allows describing clusters
        NamedDomainObjectContainer<ElasticsearchCluster> container = project.container(
            ElasticsearchCluster.class,
            name -> new ElasticsearchCluster(
                project.getPath(),
                name,
                project,
                reaper,
                testClustersRegistryProvider,
                getFileSystemOperations(),
                getArchiveOperations(),
                getExecOperations(),
                getFileOperations(),
                new File(project.getBuildDir(), "testclusters"),
                runtimeJavaProvider,
                isReleasedVersion,
                fallbackJdk17Launcher
            )
        );
        project.getExtensions().add(EXTENSION_NAME, container);
        container.configureEach(cluster -> cluster.systemProperty("ingest.geoip.downloader.enabled.default", "false"));
        return container;
    }

    private void createListClustersTask(Project project, NamedDomainObjectContainer<ElasticsearchCluster> container) {
        // Task is never up to date so we can pass an lambda for the task action
        project.getTasks().register(LIST_TASK_NAME, task -> {
            task.setGroup("ES cluster formation");
            task.setDescription("Lists all ES clusters configured for this project");
            task.doLast(
                (Task t) -> container.forEach(cluster -> logger.lifecycle("   * {}: {}", cluster.getName(), cluster.getNumberOfNodes()))
            );
        });
    }

    /**
     * Wires test cluster lifecycle hooks for the {@link TestClustersAware} tasks of the project it is applied to.
     * <p>
     * It is applied per project, so it only ever looks at the project's own tasks. Inspecting tasks of other projects
     * in the task graph is a cross-project access that Isolated Projects forbids.
     */
    static abstract class TestClustersHookPlugin implements Plugin<Project> {
        @Inject
        public abstract BuildEventsListenerRegistry getEventsListenerRegistry();

        @SuppressWarnings("checkstyle:RedundantModifier")
        @Inject
        public TestClustersHookPlugin() {}

        public void apply(Project project) {
            Provider<TestClustersRegistry> registryProvider = GradleUtils.getBuildService(
                project.getGradle().getSharedServices(),
                REGISTRY_SERVICE_NAME
            );

            Provider<TaskEventsService> testClusterTasksService = project.getGradle()
                .getSharedServices()
                .registerIfAbsent(TEST_CLUSTER_TASKS_SERVICE, TaskEventsService.class, spec -> {
                    spec.getParameters().getRegistry().set(registryProvider);
                });

            // Every task that ends up in the task graph has been realized, so tracking realized tasks avoids realizing
            // the ones that are not going to run.
            List<TestClustersAware> realizedTasks = new ArrayList<>();
            project.getTasks().withType(TestClustersAware.class).configureEach(realizedTasks::add);

            TestClustersRegistry registry = registryProvider.get();
            project.getGradle().getTaskGraph().whenReady(taskExecutionGraph -> {
                List<TestClustersAware> scheduledTasks = realizedTasks.stream().filter(taskExecutionGraph::hasTask).toList();
                // When we know what tasks will run, we claim the clusters of those task to differentiate between clusters
                // that are defined in the build script and the ones that will actually be used in this invocation of gradle
                // we use this information to determine when the last task that required the cluster executed so that we can
                // terminate the cluster right away and free up resources.
                claimClusters(scheduledTasks, registry);
                // Before each task, we determine if a cluster needs to be started for that task.
                configureStartClusters(scheduledTasks);
            });

            // After each task we determine if there are clusters that are no longer needed.
            // Registering the same service provider from several projects results in a single subscription.
            getEventsListenerRegistry().onTaskCompletion(testClusterTasksService);
        }

        private static void claimClusters(List<TestClustersAware> scheduledTasks, TestClustersRegistry registry) {
            // Once we know all the tasks that need to execute, we claim all the clusters that belong to those and count the
            // claims so we'll know when it's safe to stop them.
            scheduledTasks.stream().flatMap(task -> task.getClusters().stream()).forEach(registry::claimCluster);
        }

        private static void configureStartClusters(List<TestClustersAware> scheduledTasks) {
            scheduledTasks.forEach(awareTask -> {
                awareTask.doFirst(task -> {
                    awareTask.beforeStart();
                    awareTask.getClusters().forEach(awareTask.getRegistry().get()::maybeStartCluster);
                });
                awareTask.doLast("Stop clusters and check for resource leaks", task -> {
                    TestClustersRegistry registry = awareTask.getRegistry().get();
                    awareTask.getClusters().forEach(cluster -> registry.stopCluster(cluster, false));
                    List<String> leaks = awareTask.getClusters().stream().flatMap(cluster -> cluster.getLeakMessages().stream()).toList();
                    if (leaks.isEmpty() == false) {
                        throw new TestClustersException(String.join("\n", leaks));
                    }
                });
            });
        }
    }

    static public abstract class TaskEventsService implements BuildService<TaskEventsService.Params>, OperationCompletionListener {

        Map<String, TestClustersAware> tasksMap = new HashMap<>();

        public void register(TestClustersAware task) {
            tasksMap.put(task.getPath(), task);
        }

        @Override
        public void onFinish(FinishEvent finishEvent) {
            if (finishEvent instanceof TaskFinishEvent taskFinishEvent) {
                String taskPath = taskFinishEvent.getDescriptor().getTaskPath();
                if (tasksMap.containsKey(taskPath)) {
                    TestClustersAware task = tasksMap.get(taskPath);
                    // Only stop clusters here when the task failed. On the success path, the doLast
                    // action already stopped clusters and checked for resource leaks. When the task
                    // fails (test failure or doLast leak exception), doLast may not have run or may
                    // have only partially completed, so onFinish ensures clusters are cleaned up.
                    if (task.getDidWork() && taskFinishEvent.getResult() instanceof TaskFailureResult) {
                        task.getClusters().forEach(cluster -> getParameters().getRegistry().get().stopCluster(cluster, true));
                    }
                }
            }
        }

        // Some parameters for the web server
        interface Params extends BuildServiceParameters {
            Property<TestClustersRegistry> getRegistry();
        }
    }
}
