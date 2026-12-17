/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.esql;

import org.gradle.api.DefaultTask;
import org.gradle.api.file.DirectoryProperty;
import org.gradle.api.file.FileSystemOperations;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputDirectory;
import org.gradle.api.tasks.InputFile;
import org.gradle.api.tasks.Optional;
import org.gradle.api.tasks.OutputDirectory;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;
import org.yaml.snakeyaml.Yaml;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import javax.inject.Inject;

/**
 * Generates one test class per csv-spec category for each registered variant (prefix + base-class pair).
 * The {@code *.csv-spec} files are read from {@link #getSpecFilesDir()}, not descending into subdirectories:
 * a spec file in a subdirectory is not generated. Whoever owns the directory must guard against that, see
 * {@code verifyDataSourceCsvSpecOwnership} in the ES|QL testFixtures project. Each file's category comes from
 * the {@code files} section of {@link #getSpecDataYml()}; a file without one fails the task.
 *
 * <p>For every variant the task emits one {@code <prefix><PascalCategory>IT.java} per category that has at least
 * one spec file. The class extends the named base class, and its parameters factory is a single
 * {@code readCategory("<category>")} call, which reads the category's file list from the manifest at runtime. A
 * category's tests then share one data load, and the classes may run in any order. The class is the mute unit for a
 * whole category, a method pattern such as {@code test {csv-spec:stats.*}} mutes one file, and the full method name
 * mutes one test.
 *
 * <p>All base classes must live in the same package in hand-written sources. This task is registered and
 * wired by {@link EsqlCsvSpecTestsPlugin}; use that plugin rather than registering this task directly.
 */
@CacheableTask
public abstract class GenerateEsqlSpecTestsTask extends DefaultTask {

    @InputDirectory
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract DirectoryProperty getSpecFilesDir();

    /**
     * The {@code spec_data.yml} manifest file, parsed for the category of each spec file. Only needed when a variant is
     * declared: modules with hand-written csv-spec classes declare none and leave it unset.
     */
    @InputFile
    @Optional
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract RegularFileProperty getSpecDataYml();

    @Input
    public abstract Property<String> getPackageName();

    /**
     * Variant class-name prefixes, parallel to {@link #getVariantBaseClasses()}.
     * Each entry produces one generated class per category.
     */
    @Input
    public abstract ListProperty<String> getVariantPrefixes();

    /**
     * Variant base-class simple names, parallel to {@link #getVariantPrefixes()}.
     */
    @Input
    public abstract ListProperty<String> getVariantBaseClasses();

    @OutputDirectory
    public abstract DirectoryProperty getOutputDirectory();

    @Inject
    public abstract FileSystemOperations getFileSystemOperations();

    @TaskAction
    public void generate() throws IOException {
        File outputDir = getOutputDirectory().getAsFile().get();
        getFileSystemOperations().delete(spec -> spec.delete(outputDir));

        String packageName = getPackageName().get();
        String packagePath = packageName.replace('.', '/');
        File packageDir = new File(outputDir, packagePath);
        if (packageDir.mkdirs() == false && packageDir.exists() == false) {
            throw new IOException("Could not create directory: " + packageDir);
        }

        List<String> prefixes = getVariantPrefixes().get();
        List<String> baseClasses = getVariantBaseClasses().get();
        if (prefixes.size() != baseClasses.size()) {
            throw new IllegalStateException("variantPrefixes and variantBaseClasses must have the same length");
        }
        if (prefixes.isEmpty()) {
            return;
        }
        Map<String, String> fileToCategory = parseFileToCategory();

        File specDir = getSpecFilesDir().getAsFile().get();
        File[] specFiles = specDir.listFiles((dir, name) -> name.endsWith(".csv-spec"));
        if (specFiles == null) {
            return;
        }
        Arrays.sort(specFiles, Comparator.comparing(File::getName));
        List<String> unmapped = new ArrayList<>();
        for (File specFile : specFiles) {
            if (fileToCategory.containsKey(baseName(specFile)) == false) {
                unmapped.add(specFile.getName());
            }
        }
        if (unmapped.isEmpty() == false) {
            throw new IllegalStateException("csv-spec files without a category in " + getSpecDataYml().getAsFile().get() + ": " + unmapped);
        }

        // Only categories with at least one spec file get a class; the class reads its file list from the manifest at runtime.
        Set<String> categories = new TreeSet<>();
        for (File specFile : specFiles) {
            categories.add(fileToCategory.get(baseName(specFile)));
        }
        for (int i = 0; i < prefixes.size(); i++) {
            for (String category : categories) {
                String className = prefixes.get(i) + toPascalCase(category) + "IT";
                File javaFile = new File(packageDir, className + ".java");
                Files.writeString(
                    javaFile.toPath(),
                    buildClassSource(packageName, className, baseClasses.get(i), category),
                    StandardCharsets.UTF_8
                );
                getLogger().info("Generated {}", javaFile.getName());
            }
        }
    }

    private static String baseName(File specFile) {
        String name = specFile.getName();
        return name.substring(0, name.length() - ".csv-spec".length());
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> parseFileToCategory() throws IOException {
        Yaml yaml = new Yaml();
        try (FileInputStream is = new FileInputStream(getSpecDataYml().getAsFile().get())) {
            Map<String, Object> root = yaml.load(is);
            Map<Object, Object> files = (Map<Object, Object>) root.get("files");
            if (files == null) {
                return Map.of();
            }
            Map<String, String> result = new LinkedHashMap<>();
            for (Map.Entry<Object, Object> entry : files.entrySet()) {
                // YAML reads some file names as other types, e.g. "null" as a null key, so convert them back to their text.
                result.put(String.valueOf(entry.getKey()), String.valueOf(entry.getValue()));
            }
            return result;
        }
    }

    private static String toPascalCase(String name) {
        String[] parts = name.split("[^a-zA-Z0-9]+");
        StringBuilder sb = new StringBuilder();
        for (String part : parts) {
            if (part.isEmpty() == false) {
                sb.append(Character.toUpperCase(part.charAt(0)));
                sb.append(part.substring(1));
            }
        }
        return sb.toString();
    }

    private static String buildClassSource(String packageName, String className, String baseClassName, String category) {
        return """
            /*
             * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
             * or more contributor license agreements. Licensed under the Elastic License
             * 2.0; you may not use this file except in compliance with the Elastic License
             * 2.0.
             */

            package PACKAGE_NAME;

            // THIS FILE IS AUTO-GENERATED by the generateEsqlSpecTests Gradle task.
            // DO NOT EDIT BY HAND. Source: category [CATEGORY] in spec_data.yml

            import java.util.List;

            import org.elasticsearch.xpack.esql.CsvSpecReader.CsvTestCase;

            import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

            public class CLASS_NAME extends BASE_CLASS_NAME {
                public CLASS_NAME(
                    String fileName,
                    String groupName,
                    String testName,
                    Integer lineNumber,
                    CsvTestCase testCase,
                    String instructions
                ) {
                    super(fileName, groupName, testName, lineNumber, testCase, instructions);
                }

                @ParametersFactory(argumentFormatting = "csv-spec:%2$s.%3$s")
                public static List<Object[]> readScriptSpec() throws Exception {
                    return readCategory("CATEGORY");
                }
            }
            """.replace("CATEGORY", category)
            .replace("PACKAGE_NAME", packageName)
            .replace("BASE_CLASS_NAME", baseClassName)
            .replace("CLASS_NAME", className);
    }
}
