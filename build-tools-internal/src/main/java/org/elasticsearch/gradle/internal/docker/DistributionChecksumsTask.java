/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.docker;

import org.elasticsearch.gradle.Architecture;
import org.gradle.api.DefaultTask;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Computes the SHA-512 checksums of the Linux distribution tarballs once, for the Dockerfiles of all published build
 * contexts, which verify the downloaded distribution against them (see {@link DistributionChecksumFilter}). Writes one
 * {@code <arch>=<sha512>} line per architecture.
 */
@CacheableTask
public abstract class DistributionChecksumsTask extends DefaultTask {

    private static final Pattern TARBALL_NAME = Pattern.compile("^elasticsearch-.+-linux-(?<arch>[a-z0-9_]+)\\.tar\\.gz$");

    /**
     * The Linux distribution tarballs of all architectures, e.g. {@code elasticsearch-9.5.0-linux-x86_64.tar.gz}.
     */
    @InputFiles
    @PathSensitive(PathSensitivity.NAME_ONLY)
    public abstract ConfigurableFileCollection getTarballs();

    @OutputFile
    public abstract RegularFileProperty getChecksumsFile();

    @TaskAction
    public void computeChecksums() throws IOException {
        String lines = checksums(getTarballs()).entrySet()
            .stream()
            .map(e -> e.getKey() + "=" + e.getValue() + "\n")
            .collect(Collectors.joining());
        Files.writeString(getChecksumsFile().get().getAsFile().toPath(), lines);
    }

    /**
     * Computes the SHA-512 checksums of the tarballs, keyed by architecture classifier, failing unless there is exactly
     * one tarball for each supported architecture.
     */
    static Map<String, String> checksums(Iterable<File> tarballs) {
        Map<String, String> checksums = new TreeMap<>();
        for (File tarball : tarballs) {
            Matcher matcher = TARBALL_NAME.matcher(tarball.getName());
            if (matcher.matches() == false) {
                throw new IllegalArgumentException("Not an Elasticsearch Linux tarball: " + tarball);
            }
            String arch = matcher.group("arch");
            if (checksums.put(arch, sha512(tarball)) != null) {
                throw new IllegalArgumentException("More than one Elasticsearch tarball for architecture [" + arch + "]");
            }
        }
        for (Architecture architecture : Architecture.values()) {
            if (checksums.containsKey(architecture.classifier) == false) {
                throw new IllegalArgumentException(
                    "No Elasticsearch tarball for architecture [" + architecture.classifier + "] in " + tarballs
                );
            }
        }
        return checksums;
    }

    private static String sha512(File file) {
        try (InputStream input = Files.newInputStream(file.toPath())) {
            MessageDigest digest = MessageDigest.getInstance("SHA-512");
            byte[] buffer = new byte[1 << 16];
            int read;
            while ((read = input.read(buffer)) != -1) {
                digest.update(buffer, 0, read);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError("SHA-512 is always available", e);
        }
    }
}
