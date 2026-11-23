/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonDataSourcePlugin;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A dataset whose {@code resource} names a folder (ends in {@code /}, no glob characters) reads every file of the
 * dataset's format beneath it, recursively. Before this, the resource was read as one object and every query failed
 * with not-found.
 *
 * <p>The fixture is the shape the Spark and Hive tools leave behind: data files at the top and in a subfolder, one of
 * them compressed, next to a checksum, a {@code _SUCCESS} marker and an empty subfolder. Only the data files count.
 */
public class DatasetFolderResourceIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(NdJsonDataSourcePlugin.class, GzipDataSourcePlugin.class);
    }

    public void testFolderReadsTheDataFilesOfTheFormatOnly() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.ndjson"), "{\"n\":1}\n{\"n\":2}\n", StandardCharsets.UTF_8);
        Files.createDirectories(dir.resolve("sub"));
        writeGzipped(dir.resolve("sub").resolve("b.ndjson.gz"), "{\"n\":3}\n");
        Files.createDirectories(dir.resolve("empty"));
        Files.writeString(dir.resolve("index.ndjson.sha256"), "0123456789abcdef  a.ndjson\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("_SUCCESS"), "", StandardCharsets.UTF_8);

        registerDataSource("folder_ds", Map.of());
        registerDataset("folder_ds_rows", "folder_ds", dir.toUri().toString(), Map.of("format", "ndjson"));

        try (var response = run(syncEsqlQueryRequest("FROM folder_ds_rows | STATS c = COUNT(*), s = SUM(n)"), TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(3L));
            assertThat(((Number) rows.get(0).get(1)).longValue(), equalTo(6L));
        }
    }

    public void testCommaListOfFoldersReadsBoth() throws Exception {
        Path one = createTempDir();
        Path two = createTempDir();
        Files.writeString(one.resolve("a.ndjson"), "{\"n\":1}\n", StandardCharsets.UTF_8);
        Files.writeString(one.resolve("a.ndjson.sha256"), "checksum\n", StandardCharsets.UTF_8);
        Files.writeString(two.resolve("b.jsonl"), "{\"n\":2}\n{\"n\":3}\n", StandardCharsets.UTF_8);

        registerDataSource("folders_ds", Map.of());
        registerDataset("folders_rows", "folders_ds", one.toUri() + "," + two.toUri(), Map.of("format", "ndjson"));

        try (var response = run(syncEsqlQueryRequest("FROM folders_rows | STATS c = COUNT(*)"), TIMEOUT)) {
            assertThat(((Number) getValuesList(response).get(0).get(0)).longValue(), equalTo(3L));
        }
    }

    /** Nothing under the folder implies the format, so the listing is empty and says why. */
    public void testFolderWithoutAnyFileOfTheFormatFailsWithTheNoFilesError() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("index.ndjson.sha256"), "checksum\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("_SUCCESS"), "", StandardCharsets.UTF_8);

        registerDataSource("nothing_ds", Map.of());
        registerDataset("nothing_rows", "nothing_ds", dir.toUri().toString(), Map.of("format", "ndjson"));

        Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest("FROM nothing_rows | LIMIT 1"), TIMEOUT).close());
        assertThat(e.getMessage(), containsString("Glob pattern matched no files"));
    }

    /**
     * Type {@code test} skips {@code FileDataSourceValidator}, so the dataset registers and the query itself must refuse
     * a list that mixes a folder with another resource, rather than read the folder without a format filter.
     */
    public void testMixedFolderListFailsAtQueryTime() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.ndjson"), "{\"n\":1}\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("a.ndjson.sha256"), "checksum\n", StandardCharsets.UTF_8);
        Path other = createTempDir();
        Files.writeString(other.resolve("b.ndjson"), "{\"n\":2}\n", StandardCharsets.UTF_8);

        registerDataSource("mixed_ds", Map.of());
        registerDataset("mixed_rows", "mixed_ds", dir.toUri() + "," + other.resolve("b.ndjson").toUri(), Map.of("format", "ndjson"));

        Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest("FROM mixed_rows | LIMIT 1"), TIMEOUT).close());
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("cannot mix a folder"));
    }

    /**
     * With no declared {@code format} a trailing slash is not a folder: the segment stays an object reference, and the
     * local store says a directory is not a regular file. The folder is never listed, so its checksum is never read.
     */
    public void testTrailingSlashWithoutFormatIsNotAFolder() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.ndjson"), "{\"n\":1}\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("a.ndjson.sha256"), "checksum\n", StandardCharsets.UTF_8);
        Path other = createTempDir();
        Files.writeString(other.resolve("b.ndjson"), "{\"n\":2}\n", StandardCharsets.UTF_8);

        registerDataSource("plain_ds", Map.of());
        registerDataset("plain_rows", "plain_ds", dir.toUri() + "," + other.resolve("b.ndjson").toUri(), Map.of());

        Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest("FROM plain_rows | LIMIT 1"), TIMEOUT).close());
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("not a regular file"));
    }

    /** Type {@code local} registers through {@code FileDataSourceValidator}, which names {@code format} for a folder. */
    public void testFolderWithoutFormatIsRejectedAtRegistration() throws Exception {
        Path dir = createTempDir();

        Exception e = expectThrows(Exception.class, () -> registerLocalFileDataset("no_format_rows", dir.toUri().toString(), Map.of()));
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("[format] is required when [resource] names a folder"));
    }
}
