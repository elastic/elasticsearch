/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.esql;

import org.elasticsearch.gradle.internal.precommit.ForbiddenPatternsTask;
import org.gradle.api.Action;
import org.gradle.api.GradleException;
import org.gradle.api.NamedDomainObjectProvider;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.artifacts.ResolvableConfiguration;
import org.gradle.api.attributes.Bundling;
import org.gradle.api.attributes.Category;
import org.gradle.api.attributes.LibraryElements;
import org.gradle.api.attributes.Usage;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.Directory;
import org.gradle.api.file.DirectoryProperty;
import org.gradle.api.file.FileCollection;
import org.gradle.api.model.ObjectFactory;
import org.gradle.api.plugins.JavaBasePlugin;
import org.gradle.api.plugins.JavaPluginExtension;
import org.gradle.api.provider.Provider;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.JavaExec;
import org.gradle.api.tasks.OutputDirectory;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskProvider;
import org.gradle.process.CommandLineArgumentProvider;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Generates build-time fixtures for the ES|QL data-source QA projects with the generators hosted by
 * {@code :x-pack:plugin:esql:qa:server}. See {@link EsqlQaFixturesExtension} for the DSL.
 *
 * <p>The generator classpaths are resolved from consumable configurations of the generator project
 * ({@code compressedFixtureGeneratorElements}, {@code parquetFixtureGeneratorElements}), so consumers do not reach into
 * that project's source sets, configurations or tasks.
 */
public class EsqlQaFixturesPlugin implements Plugin<Project> {

    public static final String EXTENSION_NAME = "esqlQaFixtures";
    public static final String GENERATE_COMPRESSED_TEXT_FIXTURES = "generateCompressedTextFixtures";
    public static final String GENERATE_PARQUET_CODEC_FIXTURES = "generateParquetCodecFixtures";

    /** Source sets whose resources receive the compressed text fixtures. */
    private static final Set<String> COMPRESSED_TEXT_SOURCE_SETS = Set.of("javaRestTest", EsqlCsvSpecTestsPlugin.SOURCE_SET_NAME);

    private static final List<String> PARQUET_CODECS = List.of("SNAPPY", "GZIP", "ZSTD", "LZ4_RAW");
    private static final List<String> DEFAULT_MULTIFILE_PARQUET_CODECS = List.of("GZIP", "ZSTD");
    private static final int MULTIFILE_SPLIT_PARTS = 3;
    private static final String MULTIFILE_SPLIT_SOURCE = "employees";

    @Override
    public void apply(Project project) {
        Action<EsqlQaFixturesExtension.CompressedTextFixtures> onCompressedText = spec -> registerCompressedTextFixtures(project, spec);
        Action<EsqlQaFixturesExtension.ParquetCodecFixtures> onParquetCodecs = spec -> registerParquetCodecFixtures(project, spec);
        EsqlQaFixturesExtension extension = project.getExtensions()
            .create(EXTENSION_NAME, EsqlQaFixturesExtension.class, onCompressedText, onParquetCodecs);
        extension.getParquetCodecFixtures().getAllMultifileCodecs().convention(false);
    }

    private static void registerCompressedTextFixtures(Project project, EsqlQaFixturesExtension.CompressedTextFixtures spec) {
        FileCollection classpath = generatorClasspath(project, "esqlCompressedFixtureGenerator", "compressedFixtureGeneratorElements");
        DirectoryProperty outputRoot = project.getObjects().directoryProperty();
        outputRoot.set(project.getLayout().getBuildDirectory().dir("compressed-text-fixtures"));

        TaskProvider<JavaExec> generate = project.getTasks().register(GENERATE_COMPRESSED_TEXT_FIXTURES, JavaExec.class, task -> {
            task.setDescription("Generates compressed variants of the ES|QL text fixtures.");
            task.setClasspath(classpath);
            task.getMainClass().set("org.elasticsearch.xpack.esql.datasources.CompressedFixtureGenerator");
            CompressedTextArguments arguments = project.getObjects().newInstance(CompressedTextArguments.class);
            arguments.getOutputRoot().set(outputRoot);
            arguments.getRoots().from(spec.getRoots());
            task.getArgumentProviders().add(arguments);
        });

        // Registering the task, not just its directory, makes every consumer of the resources depend on it.
        project.getPlugins().withType(JavaBasePlugin.class, ignored -> {
            project.getExtensions()
                .getByType(JavaPluginExtension.class)
                .getSourceSets()
                .matching(sourceSet -> COMPRESSED_TEXT_SOURCE_SETS.contains(sourceSet.getName()))
                .configureEach(sourceSet -> sourceSet.getResources().srcDir(generate));
        });
        // .gz is excluded by default
        project.getTasks()
            .withType(ForbiddenPatternsTask.class)
            .configureEach(task -> task.exclude("**/*.zst", "**/*.zstd", "**/*.bz2", "**/*.bz"));
    }

    private static void registerParquetCodecFixtures(Project project, EsqlQaFixturesExtension.ParquetCodecFixtures spec) {
        FileCollection classpath = generatorClasspath(project, "esqlParquetFixtureGenerator", "parquetFixtureGeneratorElements");
        Directory csvDir = spec.getCsvDir().get();
        Directory outputDir = spec.getOutputDir().get();
        List<TaskProvider<JavaExec>> tasks = new ArrayList<>();

        for (String codec : PARQUET_CODECS) {
            String codecName = codecDirectoryName(codec);
            for (String baseName : spec.getCsvFixtures().get()) {
                File csv = csvDir.file(baseName + ".csv").getAsFile();
                File parquet = outputDir.file("standalone-" + codecName + "/" + baseName + ".parquet").getAsFile();
                tasks.add(registerParquetTask(project, "generateParquet_" + baseName + "_" + codecName, classpath, task -> {
                    task.args(csv.getPath(), parquet.getPath(), codec);
                    publicTask(task).getInputs().file(csv).withPathSensitivity(PathSensitivity.NONE);
                    publicTask(task).getOutputs().file(parquet);
                }));
            }
        }

        List<String> multifileCodecs = spec.getAllMultifileCodecs().get() ? PARQUET_CODECS : DEFAULT_MULTIFILE_PARQUET_CODECS;
        File multifileCsv = csvDir.file(MULTIFILE_SPLIT_SOURCE + ".csv").getAsFile();
        for (String codec : multifileCodecs) {
            String codecName = codecDirectoryName(codec);
            File splitDir = outputDir.dir("multifile_split-" + codecName).getAsFile();
            tasks.add(
                registerParquetTask(
                    project,
                    "generateMultifileSplitParquet_" + MULTIFILE_SPLIT_SOURCE + "_" + codecName,
                    classpath,
                    task -> {
                        task.args(multifileCsv.getPath(), splitDir.getPath(), Integer.toString(MULTIFILE_SPLIT_PARTS), codec);
                        publicTask(task).getInputs().file(multifileCsv).withPathSensitivity(PathSensitivity.NONE);
                        publicTask(task).getOutputs().dir(splitDir);
                    }
                )
            );
        }

        project.getTasks().register(GENERATE_PARQUET_CODEC_FIXTURES, task -> {
            task.setDescription("Generates the ES|QL Parquet fixtures for each internal Parquet codec.");
            task.dependsOn(tasks);
        });
    }

    private static TaskProvider<JavaExec> registerParquetTask(
        Project project,
        String name,
        FileCollection classpath,
        Action<JavaExec> configure
    ) {
        return project.getTasks().register(name, JavaExec.class, task -> {
            task.setClasspath(classpath);
            task.getMainClass().set("org.elasticsearch.xpack.esql.datasources.ParquetFixtureGenerator");
            task.systemProperty("slf4j.provider", "org.slf4j.nop.NOPServiceProvider");
            task.systemProperty("slf4j.internal.verbosity", "WARN");
            configure.execute(task);
        });
    }

    private static String codecDirectoryName(String codec) {
        return codec.toLowerCase(Locale.ROOT).replace("_", "");
    }

    /**
     * Views a task through the public {@link Task} type: {@code JavaExec#getInputs()} and {@code getOutputs()} are statically
     * bound to Gradle-internal covariant return types, which would make this plugin depend on Gradle internal APIs.
     */
    private static Task publicTask(Task task) {
        return task;
    }

    /**
     * Resolvable runtime classpath of one generator: its classes plus their dependencies, taken from a consumable
     * configuration of the generator project. Called once per generator, as each block of the extension registers once.
     */
    private static FileCollection generatorClasspath(Project project, String name, String generatorConfiguration) {
        ObjectFactory objects = project.getObjects();
        Provider<String> generatorProject = project.getExtensions().getByType(EsqlQaFixturesExtension.class).getGeneratorProject();
        NamedDomainObjectProvider<ResolvableConfiguration> configuration = project.getConfigurations().resolvable(name, c -> {
            c.getAttributes().attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.class, Usage.JAVA_RUNTIME));
            c.getAttributes().attribute(Category.CATEGORY_ATTRIBUTE, objects.named(Category.class, Category.LIBRARY));
            c.getAttributes()
                .attribute(LibraryElements.LIBRARY_ELEMENTS_ATTRIBUTE, objects.named(LibraryElements.class, LibraryElements.JAR));
            c.getAttributes().attribute(Bundling.BUNDLING_ATTRIBUTE, objects.named(Bundling.class, Bundling.EXTERNAL));
            c.getDependencies()
                .addLater(
                    // Dependency#addLater silently drops a provider without a value, which would leave the classpath empty and fail
                    // later with a ClassNotFoundException, so an unset generatorProject has to fail here instead.
                    generatorProject.orElse(project.provider(() -> {
                        throw new GradleException(
                            "esqlQaFixtures.generatorProject must be set in " + project.getPath() + " to use the ES|QL fixture generators"
                        );
                    })).map(path -> project.getDependencies().project(Map.of("path", path, "configuration", generatorConfiguration)))
                );
        });
        return project.files(configuration);
    }

    /** Arguments of the compressed text fixture generator: {@code <output-root> <input-root>...}. */
    public abstract static class CompressedTextArguments implements CommandLineArgumentProvider {

        @OutputDirectory
        public abstract DirectoryProperty getOutputRoot();

        @InputFiles
        @PathSensitive(PathSensitivity.RELATIVE)
        public abstract ConfigurableFileCollection getRoots();

        @Override
        public Iterable<String> asArguments() {
            List<String> arguments = new ArrayList<>();
            arguments.add(getOutputRoot().get().getAsFile().getPath());
            for (File root : getRoots().getFiles()) {
                arguments.add(root.getPath());
            }
            return arguments;
        }
    }
}
