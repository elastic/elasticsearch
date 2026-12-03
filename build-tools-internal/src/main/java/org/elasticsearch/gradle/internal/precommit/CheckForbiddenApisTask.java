/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.precommit;

import de.thetaphi.forbiddenapis.Checker;
import de.thetaphi.forbiddenapis.Constants;
import de.thetaphi.forbiddenapis.ForbiddenApiException;
import de.thetaphi.forbiddenapis.Logger;
import de.thetaphi.forbiddenapis.ParseException;
import groovy.lang.Closure;

import org.gradle.api.Action;
import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.InvalidUserDataException;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.FileCollection;
import org.gradle.api.file.FileTree;
import org.gradle.api.file.FileTreeElement;
import org.gradle.api.file.ProjectLayout;
import org.gradle.api.file.RegularFile;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.logging.Logging;
import org.gradle.api.model.ObjectFactory;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.SetProperty;
import org.gradle.api.specs.Spec;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.CompileClasspath;
import org.gradle.api.tasks.IgnoreEmptyDirectories;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputDirectory;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.Internal;
import org.gradle.api.tasks.Nested;
import org.gradle.api.tasks.Optional;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.SkipWhenEmpty;
import org.gradle.api.tasks.TaskAction;
import org.gradle.api.tasks.VerificationException;
import org.gradle.api.tasks.VerificationTask;
import org.gradle.api.tasks.util.PatternFilterable;
import org.gradle.api.tasks.util.PatternSet;
import org.gradle.jvm.toolchain.JavaLauncher;
import org.gradle.workers.WorkAction;
import org.gradle.workers.WorkParameters;
import org.gradle.workers.WorkQueue;
import org.gradle.workers.WorkerExecutor;
import org.jetbrains.annotations.NotNull;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

import javax.inject.Inject;

import static de.thetaphi.forbiddenapis.Checker.Option.DISABLE_CLASSLOADING_CACHE;
import static de.thetaphi.forbiddenapis.Checker.Option.FAIL_ON_MISSING_CLASSES;
import static de.thetaphi.forbiddenapis.Checker.Option.FAIL_ON_UNRESOLVABLE_SIGNATURES;
import static de.thetaphi.forbiddenapis.Checker.Option.FAIL_ON_VIOLATION;

@CacheableTask
public abstract class CheckForbiddenApisTask extends DefaultTask implements PatternFilterable, VerificationTask, Constants {

    /** Default bundled JDK signature ids applied by {@link ForbiddenApisPrecommitPlugin}. */
    public static final List<String> BUNDLED_SIGNATURE_DEFAULTS = List.of("jdk-unsafe", "jdk-non-portable", "jdk-system-out");

    private static final String NL = System.getProperty("line.separator", "\n");
    private final PatternSet patternSet = new PatternSet().include("**/*.class");
    private FileCollection classesDirs;
    private FileCollection classpath;
    private String targetCompatibility;

    private FileCollection signaturesFiles;

    private final ObjectFactory objectFactory;
    private ProjectLayout projectLayout;

    private List<String> signatures = new ArrayList<>();

    private File resourcesDir;

    private boolean ignoreFailures = false;
    private boolean ignoreMissingClasses = false;
    private Provider<RegularFile> foreignApiJar;
    private String foreignSignatureName;

    /**
     * Gradle cannot decorate {@link CheckForbiddenApisTask} with abstract {@link SetProperty} accessors (see task creation);
     * these are created via {@link ObjectFactory} instead.
     */
    private final SetProperty<String> bundledSignatures;
    private final SetProperty<String> suppressAnnotations;

    /**
     * Applies edits to bundled JDK signatures before they are stored in deterministic sorted order for caching.
     */
    public interface BundledSignaturesSpec {
        /** Adds a forbidden-apis bundled signatures resource id (e.g. {@code jdk-internal}). */
        void add(String bundledSignature);

        /** Removes a bundled signatures resource id (e.g. {@code jdk-non-portable}). */
        void remove(String bundledSignature);
    }

    @Inject
    public CheckForbiddenApisTask(ObjectFactory factory, ProjectLayout projectLayout) {
        signaturesFiles = factory.fileCollection();
        this.objectFactory = factory;
        this.projectLayout = projectLayout;
        this.bundledSignatures = factory.setProperty(String.class);
        this.suppressAnnotations = factory.setProperty(String.class);
        getBundledSignatures().convention(new TreeSet<>());
        getSuppressAnnotations().convention(new TreeSet<>());
    }

    /**
     * Replaces bundled JDK signatures; values are deduplicated and stored in stable sorted order (implementation uses a {@link TreeSet}).
     */
    public void setBundledSignatures(Iterable<String> bundledSignatures) {
        getBundledSignatures().set(copySortedStrings(bundledSignatures));
    }

    /** Mutates the current bundled signatures, then commits them in sorted order. */
    public void configureBundledSignatures(Action<? super BundledSignaturesSpec> action) {
        configureBundledSignaturesFromSeed(getBundledSignatures().get(), action);
    }

    /**
     * Starts from {@link #BUNDLED_SIGNATURE_DEFAULTS}, applies edits, then commits bundled signatures in sorted order.
     */
    public void configureBundledSignaturesFromDefaults(Action<? super BundledSignaturesSpec> action) {
        configureBundledSignaturesFromSeed(BUNDLED_SIGNATURE_DEFAULTS, action);
    }

    private void configureBundledSignaturesFromSeed(Iterable<String> seed, Action<? super BundledSignaturesSpec> action) {
        LinkedHashSet<String> working = new LinkedHashSet<>();
        for (String s : seed) {
            working.add(Objects.requireNonNull(s, "bundledSignature"));
        }
        BundledSignaturesSpec spec = new BundledSignaturesSpec() {
            @Override
            public void add(String bundledSignature) {
                working.add(Objects.requireNonNull(bundledSignature, "bundledSignature"));
            }

            @Override
            public void remove(String bundledSignature) {
                working.remove(Objects.requireNonNull(bundledSignature, "bundledSignature"));
            }
        };
        action.execute(spec);
        getBundledSignatures().set(copySortedStrings(working));
    }

    /**
     * Replaces suppression annotations; values are deduplicated and stored in stable sorted order.
     */
    public void setSuppressAnnotations(Iterable<String> suppressAnnotations) {
        getSuppressAnnotations().set(copySortedStrings(suppressAnnotations));
    }

    private static SortedSet<String> copySortedStrings(Iterable<String> values) {
        TreeSet<String> sorted = new TreeSet<>();
        for (String v : values) {
            sorted.add(Objects.requireNonNull(v, "value"));
        }
        return sorted;
    }

    /**
     * Forbidden-apis bundled JDK signature ids tracked as a task input.
     * Values are normally assigned via {@link #setBundledSignatures} or {@link #configureBundledSignaturesFromDefaults}
     * so they are stored in sorted order for stable fingerprints; assigning directly via {@link SetProperty#set}
     * with an unordered collection may produce unstable cache keys.
     */
    @Input
    @Optional
    public SetProperty<String> getBundledSignatures() {
        return bundledSignatures;
    }

    /**
     * Suppression annotations tracked as a task input.
     * Prefer {@link #setSuppressAnnotations} so values are stored in sorted order for stable fingerprints.
     */
    @Input
    @Optional
    public SetProperty<String> getSuppressAnnotations() {
        return suppressAnnotations;
    }

    @OutputFile
    public File getSuccessMarker() {
        return new File(projectLayout.getBuildDirectory().getAsFile().get(), "markers/" + this.getName());
    }

    /**
     * Directories with the class files to check.
     * Defaults to current sourseSet's output directory (Gradle 3) or output directories (Gradle 4.0+).
     */
    @Internal
    public FileCollection getClassesDirs() {
        return classesDirs;
    }

    /** @see #getClassesDirs() */
    public void setClassesDirs(FileCollection classesDirs) {
        Objects.requireNonNull(classesDirs, "classesDirs");
        this.classesDirs = classesDirs;
    }

    /** Returns the pattern set to match against class files in {@link #getClassesDirs()}. */
    @Internal
    public PatternSet getPatternSet() {
        return patternSet;
    }

    /** @see #getPatternSet() */
    public void setPatternSet(PatternSet patternSet) {
        patternSet.copyFrom(patternSet);
    }

    /**
     * A {@link FileCollection} used to configure the classpath.
     * Defaults to current sourseSet's compile classpath.
     */
    @CompileClasspath
    public FileCollection getClasspath() {
        return classpath;
    }

    /** @see #getClasspath */
    public void setClasspath(FileCollection classpath) {
        Objects.requireNonNull(classpath, "classpath");
        this.classpath = classpath;
    }

    /**
     * A {@link FileCollection} containing all files, which contain signatures and comments for forbidden API calls.
     * The signatures are resolved against {@link #getClasspath()}.
     * Includes the foreign API signature files if {@link #checkForeignApiUsage} was called.
     */
    @InputFiles
    @Optional
    @PathSensitive(PathSensitivity.RELATIVE)
    public FileCollection getSignaturesFiles() {
        if (foreignSignatureName != null) {
            return objectFactory.fileCollection()
                .from(signaturesFiles)
                .from(new File(resourcesDir, "forbidden/" + foreignSignatureName + ".txt"))
                .from(new File(resourcesDir, "forbidden/es-foreign-signatures.txt"));
        }
        return signaturesFiles;
    }

    @InputDirectory
    @PathSensitive(PathSensitivity.RELATIVE)
    public File getResourcesDir() {
        return resourcesDir;
    }

    public void setResourcesDir(File resourcesDir) {
        this.resourcesDir = resourcesDir;
    }

    /** @see #getSignaturesFiles */
    public void setSignaturesFiles(FileCollection signaturesFiles) {
        this.signaturesFiles = signaturesFiles;
    }

    public void replaceSignatureFiles(String... signatureFiles) {
        List<File> resources = new ArrayList<>(signatureFiles.length);
        for (Object name : signatureFiles) {
            resources.add(new File(resourcesDir, "forbidden/" + name + ".txt"));
        }
        setSignaturesFiles(objectFactory.fileCollection().from(resources));
    }

    public void addSignatureFiles(String... signatureFiles) {
        List<File> resources = new ArrayList<>(signatureFiles.length);
        for (Object name : signatureFiles) {
            resources.add(new File(resourcesDir, "forbidden/" + name + ".txt"));
        }
        setSignaturesFiles(objectFactory.fileCollection().from(getSignaturesFiles()).from(resources));
    }

    /**
     * Opt-in to checking for direct usage of {@code java.lang.foreign} APIs that should go
     * through the adapter classes in {@code org.elasticsearch.foreign.adapter}.
     *
     * <p>When {@code targetVersion} is 21 this adds the {@code jdk-foreign-signatures} file
     * (with preview-era method names like {@code getUtf8String}) and configures a child-first
     * classloader with the de-previewed foreign API stub JAR so the checker can resolve them.
     * On 22+ it adds {@code jdk-foreign-signatures22} (with the renamed methods like
     * {@code getString}) which resolve against the standard JDK. Either way it also adds
     * {@code es-foreign-signatures}, which forbids the binding framework's own linking and loading
     * helpers outside the framework.
     *
     * @param jarFile the stub JAR produced by {@code ExtractForeignApiTask}
     * @param targetVersion the minimum runtime Java version the project targets
     */
    public void checkForeignApiUsage(Provider<RegularFile> jarFile, int targetVersion) {
        if (targetVersion == 21) {
            this.foreignSignatureName = "jdk-foreign-signatures";
            this.foreignApiJar = jarFile;
        } else {
            this.foreignSignatureName = "jdk-foreign-signatures22";
        }
    }

    /**
     * Gives multiple API signatures that are joined with newlines and
     * parsed like a single {@link #getSignaturesFiles()}.
     * The signatures are resolved against {@link #getClasspath()}.
     */
    @Input
    @Optional
    public List<String> getSignatures() {
        return signatures;
    }

    /** @see #getSignatures */
    public void setSignatures(List<String> signatures) {
        this.signatures = signatures;
    }

    /**
     * {@inheritDoc}
     * <p>
     * This setting is to conform with {@link VerificationTask} interface.
     * Default is {@code false}.
     */
    @Override
    @Input
    public boolean getIgnoreFailures() {
        return ignoreFailures;
    }

    @Override
    public void setIgnoreFailures(boolean ignoreFailures) {
        this.ignoreFailures = ignoreFailures;
    }

    @Input
    public boolean getIgnoreMissingClasses() {
        return ignoreMissingClasses;
    }

    public void setIgnoreMissingClasses(boolean ignoreMissingClasses) {
        this.ignoreMissingClasses = ignoreMissingClasses;
    }

    /**
     * Optional Java toolchain launcher. When set, the forbidden-apis checker runs in a
     * forked process using this launcher's JVM, so signature resolution uses that JVM's
     * bootclasspath. {@link ForbiddenApisPrecommitPlugin} sets this when the project's
     * minimum runtime differs from the Gradle daemon JVM. When absent the checker falls
     * back to running in the Gradle daemon ({@code noIsolation}).
     */
    @Nested
    @Optional
    public abstract Property<JavaLauncher> getJavaLauncher();

    /**
     * The default compiler target version used to expand references to bundled JDK signatures.
     * E.g., if you use "jdk-deprecated", it will expand to this version.
     * This setting should be identical to the target version used in the compiler task.
     * Defaults to {@code project.targetCompatibility}.
     */
    @Input
    @Optional
    public String getTargetCompatibility() {
        return targetCompatibility;
    }

    /** @see #getTargetCompatibility */
    public void setTargetCompatibility(String targetCompatibility) {
        this.targetCompatibility = targetCompatibility;
    }

    // PatternFilterable implementation:

    /**
     * {@inheritDoc}
     * <p>
     * Set of patterns matching all class files to be parsed from the classesDirectory.
     * Can be changed to e.g. exclude several files (using excludes).
     * The default is a single include with pattern '**&#47;*.class'
     */
    @Override
    @Internal
    public Set<String> getIncludes() {
        return getPatternSet().getIncludes();
    }

    @Override
    public CheckForbiddenApisTask setIncludes(Iterable<String> includes) {
        getPatternSet().setIncludes(includes);
        return this;
    }

    /**
     * {@inheritDoc}
     * <p>
     * Set of patterns matching class files to be excluded from checking.
     */
    @Override
    @Internal
    public Set<String> getExcludes() {
        return getPatternSet().getExcludes();
    }

    @Override
    public CheckForbiddenApisTask setExcludes(Iterable<String> excludes) {
        getPatternSet().setExcludes(excludes);
        return this;
    }

    @Override
    public CheckForbiddenApisTask exclude(String... arg0) {
        getPatternSet().exclude(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask exclude(Iterable<String> arg0) {
        getPatternSet().exclude(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask exclude(Spec<FileTreeElement> arg0) {
        getPatternSet().exclude(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask exclude(@SuppressWarnings("rawtypes") Closure arg0) {
        getPatternSet().exclude(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask include(String... arg0) {
        getPatternSet().include(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask include(Iterable<String> arg0) {
        getPatternSet().include(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask include(Spec<FileTreeElement> arg0) {
        getPatternSet().include(arg0);
        return this;
    }

    @Override
    public CheckForbiddenApisTask include(@SuppressWarnings("rawtypes") Closure arg0) {
        getPatternSet().include(arg0);
        return this;
    }

    /** Returns the classes to check. */
    @InputFiles
    @SkipWhenEmpty
    @IgnoreEmptyDirectories
    @PathSensitive(PathSensitivity.RELATIVE)
    public FileTree getClassFiles() {
        return getClassesDirs().getAsFileTree().matching(getPatternSet());
    }

    @Inject
    public abstract WorkerExecutor getWorkerExecutor();

    /** Executes the forbidden apis task. */
    @TaskAction
    public void checkForbidden() {
        WorkQueue workQueue;
        if (getJavaLauncher().isPresent()) {
            File javaExecutable = getJavaLauncher().get().getExecutablePath().getAsFile();
            workQueue = getWorkerExecutor().processIsolation(spec -> spec.forkOptions(opts -> opts.executable(javaExecutable)));
        } else {
            workQueue = getWorkerExecutor().noIsolation();
        }
        workQueue.submit(ForbiddenApisCheckWorkAction.class, parameters -> {
            parameters.getClasspath().setFrom(getClasspath());
            parameters.getClassDirectories().setFrom(getClassesDirs());
            parameters.getClassFiles().from(getClassFiles().getFiles());
            parameters.getSuppressAnnotations().set(getSuppressAnnotations());
            parameters.getBundledSignatures().set(getBundledSignatures());
            parameters.getSignatures().set(getSignatures());
            parameters.getTargetCompatibility().set(getTargetCompatibility());
            parameters.getIgnoreFailures().set(getIgnoreFailures());
            parameters.getIgnoreMissingClasses().set(getIgnoreMissingClasses());
            parameters.getSuccessMarker().set(getSuccessMarker());
            parameters.getSignaturesFiles().from(getSignaturesFiles());
            if (foreignApiJar != null && foreignApiJar.isPresent()) {
                parameters.getForeignApiJar().set(foreignApiJar.get().getAsFile());
            }
        });
    }

    abstract static class ForbiddenApisCheckWorkAction implements WorkAction<Parameters> {

        private final org.gradle.api.logging.Logger logger = Logging.getLogger(getClass());

        @Inject
        public ForbiddenApisCheckWorkAction() {}

        private boolean checkIsUnsupportedJDK(Checker checker) {
            if (checker.isSupportedJDK == false) {
                final String msg = String.format(
                    Locale.ENGLISH,
                    "Your Java runtime (%s %s) is not supported by the forbiddenapis plugin. Please run the checks with a supported JDK!",
                    System.getProperty("java.runtime.name"),
                    System.getProperty("java.runtime.version")
                );
                logger.warn(msg);
                return true;
            }
            return false;
        }

        @Override
        public void execute() {

            final URLClassLoader urlLoader = createClassLoader(getParameters().getClasspath(), getParameters().getClassDirectories());
            try {
                final Checker checker = createChecker(urlLoader);
                if (checkIsUnsupportedJDK(checker)) {
                    return;
                }

                final Set<String> suppressAnnotations = getParameters().getSuppressAnnotations().get();
                for (String a : suppressAnnotations) {
                    checker.addSuppressAnnotation(a);
                }

                try {
                    final Set<String> bundledSignatures = getParameters().getBundledSignatures().get();
                    if (bundledSignatures.isEmpty() == false) {
                        final String bundledSigsJavaVersion = getParameters().getTargetCompatibility().get();
                        if (bundledSigsJavaVersion == null) {
                            logger.warn(
                                "The 'targetCompatibility' project or task property is missing. "
                                    + "Trying to read bundled JDK signatures without compiler target. "
                                    + "You have to explicitly specify the version in the resource name."
                            );
                        }
                        for (String bs : bundledSignatures) {
                            checker.addBundledSignatures(bs, bundledSigsJavaVersion);
                        }
                    }

                    final FileCollection signaturesFiles = getParameters().getSignaturesFiles();
                    if (signaturesFiles != null) for (final File f : signaturesFiles) {
                        checker.parseSignaturesFile(f);
                    }
                    final List<String> signatures = getParameters().getSignatures().get();
                    if ((signatures != null) && !signatures.isEmpty()) {
                        final StringBuilder sb = new StringBuilder();
                        for (String line : signatures) {
                            sb.append(line).append(NL);
                        }
                        checker.parseSignaturesString(sb.toString());
                    }
                } catch (IOException ioe) {
                    throw new GradleException("IO problem while reading files with API signatures.", ioe);
                } catch (ParseException pe) {
                    throw new InvalidUserDataException("Parsing signatures failed: " + pe.getMessage(), pe);
                }

                if (checker.hasNoSignatures()) {
                    if (checker.noSignaturesFilesParsed()) {
                        throw new InvalidUserDataException(
                            "No signatures were added to task; use properties 'signatures', 'bundledSignatures', 'signaturesURLs', and/or 'signaturesFiles' to define those!"
                        );
                    } else {
                        logger.info("Skipping execution because no API signatures are available.");
                        return;
                    }
                }

                try {
                    checker.addClassesToCheck(getParameters().getClassFiles());
                } catch (IOException ioe) {
                    throw new GradleException("Failed to load one of the given class files.", ioe);
                }
                checker.run();
                writeMarker(getParameters().getSuccessMarker().getAsFile().get());
            } catch (ForbiddenApiException e) {
                throw new VerificationException("Forbidden API verification failed", e);
            } catch (Exception e) {
                throw new RuntimeException(e);
            } finally {
                // Close the classloader to free resources:
                try {
                    if (urlLoader != null) urlLoader.close();
                } catch (IOException ioe) {
                    // getLogger().warn("Cannot close classloader: ".concat(ioe.toString()));
                }
            }
        }

        private void writeMarker(File successMarker) throws IOException {
            Files.write(successMarker.toPath(), new byte[] {}, StandardOpenOption.CREATE);
        }

        private URLClassLoader createClassLoader(FileCollection classpath, FileCollection classesDirs) {
            if (classesDirs == null || classpath == null) {
                throw new InvalidUserDataException("Missing 'classesDirs' or 'classpath' property.");
            }

            final Set<File> cpElements = new LinkedHashSet<>();
            cpElements.addAll(classpath.getFiles());
            cpElements.addAll(classesDirs.getFiles());
            final URL[] urls = new URL[cpElements.size()];
            try {
                int i = 0;
                for (final File cpElement : cpElements) {
                    urls[i++] = cpElement.toURI().toURL();
                }
                assert i == urls.length;
            } catch (MalformedURLException mfue) {
                throw new InvalidUserDataException("Failed to build classpath URLs.", mfue);
            }

            RegularFileProperty foreignApiJarProp = getParameters().getForeignApiJar();
            if (foreignApiJarProp.isPresent()) {
                try {
                    File jarFile = foreignApiJarProp.getAsFile().get();
                    URL foreignJarUrl = jarFile.toURI().toURL();
                    return new ForeignFirstClassLoader(foreignJarUrl, urls, ClassLoader.getSystemClassLoader());
                } catch (MalformedURLException mfue) {
                    throw new InvalidUserDataException("Failed to build foreign API JAR URL.", mfue);
                }
            }
            return URLClassLoader.newInstance(urls, ClassLoader.getSystemClassLoader());
        }

        /**
         * A classloader that checks its own URLs before delegating to the parent for
         * classes and resources under {@code java/lang/foreign/}. This allows a
         * de-previewed stub JAR to shadow the runtime JDK's preview API classes, so
         * that forbidden-apis can resolve method signatures for JDK 21 preview APIs
         * that were renamed in JDK 22.
         *
         * For all other classes, standard parent-first delegation applies.
         */
        private static class ForeignFirstClassLoader extends URLClassLoader {
            private static final String FOREIGN_RESOURCE_PREFIX = "java/lang/foreign/";

            ForeignFirstClassLoader(URL foreignJarUrl, URL[] classpathUrls, ClassLoader parent) {
                super(prepend(foreignJarUrl, classpathUrls), parent);
            }

            private static URL[] prepend(URL first, URL[] rest) {
                URL[] combined = new URL[rest.length + 1];
                combined[0] = first;
                System.arraycopy(rest, 0, combined, 1, rest.length);
                return combined;
            }

            @Override
            public URL getResource(String name) {
                if (name.startsWith(FOREIGN_RESOURCE_PREFIX)) {
                    URL url = findResource(name);
                    if (url != null) {
                        return url;
                    }
                }
                return super.getResource(name);
            }

            @Override
            public InputStream getResourceAsStream(String name) {
                if (name.startsWith(FOREIGN_RESOURCE_PREFIX)) {
                    URL url = findResource(name);
                    if (url != null) {
                        try {
                            return url.openStream();
                        } catch (IOException e) {
                            return null;
                        }
                    }
                }
                return super.getResourceAsStream(name);
            }
        }

        @NotNull
        private Checker createChecker(URLClassLoader urlLoader) {
            final EnumSet<Checker.Option> options = EnumSet.noneOf(Checker.Option.class);
            if (getParameters().getIgnoreMissingClasses().get() == false) {
                options.add(FAIL_ON_MISSING_CLASSES);
            }
            if (getParameters().getIgnoreFailures().get() == false) {
                options.add(FAIL_ON_VIOLATION);
            }
            options.add(FAIL_ON_UNRESOLVABLE_SIGNATURES);
            options.add(DISABLE_CLASSLOADING_CACHE);
            final Checker checker = new Checker(new GradleForbiddenApiLogger(logger), urlLoader, options);
            return checker;
        }

        private static class GradleForbiddenApiLogger implements Logger {

            private final org.gradle.api.logging.Logger delegate;

            GradleForbiddenApiLogger(org.gradle.api.logging.Logger delegate) {
                this.delegate = delegate;
            }

            @Override
            public void error(String msg) {
                delegate.error(msg);
            }

            @Override
            public void warn(String msg) {
                delegate.warn(msg);
            }

            @Override
            public void info(String msg) {
                delegate.info(msg);
            }

            @Override
            public void debug(String msg) {
                delegate.debug(msg);
            }
        };
    }

    interface Parameters extends WorkParameters {
        ConfigurableFileCollection getClassDirectories();

        ConfigurableFileCollection getClassFiles();

        ConfigurableFileCollection getClasspath();

        SetProperty<String> getSuppressAnnotations();

        RegularFileProperty getSuccessMarker();

        ConfigurableFileCollection getSignaturesFiles();

        SetProperty<String> getBundledSignatures();

        Property<String> getTargetCompatibility();

        Property<Boolean> getIgnoreFailures();

        Property<Boolean> getIgnoreMissingClasses();

        ListProperty<String> getSignatures();

        RegularFileProperty getForeignApiJar();
    }

}
