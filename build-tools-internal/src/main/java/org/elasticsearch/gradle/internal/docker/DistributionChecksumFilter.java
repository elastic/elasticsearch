/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.docker;

import java.io.File;
import java.io.FilterReader;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Files;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Replaces the {@code @es_sha512_<arch>@} tokens in the Dockerfile of a published build context with the SHA-512
 * checksums of the Linux distribution tarballs, as written by {@link DistributionChecksumsTask}. The Dockerfile downloads
 * the published tarballs and verifies them, as the Docker Official Images policy requires for the Docker Hub image. The
 * tarballs are not reproducible between builds, so the checksums have to come from the tarballs that are built (and
 * published) together with the Dockerfile.
 * <p>
 * Gradle creates the filter first and only then sets {@link #setChecksumsFile(File)}, so the content is transformed
 * lazily, on the first read.
 */
public class DistributionChecksumFilter extends FilterReader {

    private static final Pattern TOKEN = Pattern.compile("@es_sha512_(?<arch>[a-z0-9_]+)@");

    private File checksumsFile;
    private Reader transformed;

    public DistributionChecksumFilter(Reader in) {
        super(in);
    }

    /**
     * The output of {@link DistributionChecksumsTask}: one {@code <arch>=<sha512>} line per architecture.
     */
    public void setChecksumsFile(File checksumsFile) {
        this.checksumsFile = checksumsFile;
    }

    @Override
    public int read() throws IOException {
        return transformed().read();
    }

    @Override
    public int read(char[] buffer, int offset, int length) throws IOException {
        return transformed().read(buffer, offset, length);
    }

    @Override
    public long skip(long n) throws IOException {
        return transformed().skip(n);
    }

    @Override
    public boolean ready() throws IOException {
        return transformed().ready();
    }

    @Override
    public boolean markSupported() {
        return false;
    }

    private Reader transformed() throws IOException {
        if (transformed == null) {
            if (checksumsFile == null) {
                throw new IllegalStateException("The checksums file has not been set");
            }
            Map<String, String> checksums = Files.readAllLines(checksumsFile.toPath())
                .stream()
                .map(line -> line.split("=", 2))
                .collect(Collectors.toMap(entry -> entry[0], entry -> entry[1]));
            StringWriter content = new StringWriter();
            in.transferTo(content);
            transformed = new StringReader(replaceTokens(content.toString(), checksums));
        }
        return transformed;
    }

    /**
     * Replaces every checksum token in {@code content}, failing if there is no checksum for a token's architecture, so that
     * a Dockerfile with a missing checksum can never be published.
     */
    static String replaceTokens(String content, Map<String, String> checksumsByArchitecture) {
        Matcher matcher = TOKEN.matcher(content);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String arch = matcher.group("arch");
            String checksum = checksumsByArchitecture.get(arch);
            if (checksum == null) {
                throw new IllegalStateException(
                    "No Elasticsearch tarball for architecture [" + arch + "], found " + checksumsByArchitecture.keySet()
                );
            }
            matcher.appendReplacement(result, checksum);
        }
        matcher.appendTail(result);
        return result.toString();
    }
}
