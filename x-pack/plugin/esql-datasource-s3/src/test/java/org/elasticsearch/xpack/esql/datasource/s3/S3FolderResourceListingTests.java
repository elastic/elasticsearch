/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A folder resource (no glob characters, ends in {@code /}) listed through the real {@link S3StorageProvider}: one
 * recursive prefix listing, the folder marker keys a console leaves behind skipped, and only the objects whose names
 * imply the dataset's format kept. The S3 client is mocked so the keys are exactly the shape an object store holds
 * next to Spark output, which is what the folder rule exists for.
 */
public class S3FolderResourceListingTests extends ESTestCase {

    private static final Map<String, Object> NDJSON_FOLDER = Map.of(
        "partition_detection",
        "none",
        ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY,
        List.of(".ndjson", ".ndjson.gz", ".jsonl")
    );

    /** The keys of the fixture folder: data files, a checksum, a Spark marker, and the two console folder markers. */
    private static final List<String> KEYS = List.of(
        "data/",
        "data/a.ndjson",
        "data/index.ndjson.sha256",
        "data/_SUCCESS",
        "data/sub/",
        "data/sub/b.ndjson.gz"
    );

    public void testFolderListsOnePrefixAndKeepsOnlyTheDataFiles() throws IOException {
        S3Client client = clientListing(KEYS);

        FileList result = GlobExpander.expandGlob(
            "s3://test-bucket/data/",
            S3StorageProvider.forTesting(client, null),
            null,
            NDJSON_FOLDER
        );

        assertEquals(List.of("s3://test-bucket/data/a.ndjson", "s3://test-bucket/data/sub/b.ndjson.gz"), paths(result));
        ArgumentCaptor<ListObjectsV2Request> requests = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, times(1)).listObjectsV2(requests.capture());
        assertEquals("test-bucket", requests.getValue().bucket());
        assertEquals("the prefix is the folder, listed once and recursively", "data/", requests.getValue().prefix());
    }

    /** The folder is the pattern it means: the same keys survive when the user writes the pattern out. */
    public void testFolderMatchesTheEquivalentRecursivePattern() throws IOException {
        FileList folder = GlobExpander.expandGlob(
            "s3://test-bucket/data/",
            S3StorageProvider.forTesting(clientListing(KEYS), null),
            null,
            NDJSON_FOLDER
        );
        FileList pattern = GlobExpander.expandGlob(
            "s3://test-bucket/data/**",
            S3StorageProvider.forTesting(clientListing(KEYS), null),
            null,
            NDJSON_FOLDER
        );

        assertEquals(paths(pattern), paths(folder));
    }

    /** A bucket root is a folder too: the listing prefix is empty and nothing outside the format survives. */
    public void testBucketRootIsAFolder() throws IOException {
        S3Client client = clientListing(List.of("a.ndjson", "notes.txt", "sub/", "sub/b.jsonl"));

        FileList result = GlobExpander.expandGlob("s3://test-bucket/", S3StorageProvider.forTesting(client, null), null, NDJSON_FOLDER);

        assertEquals(List.of("s3://test-bucket/a.ndjson", "s3://test-bucket/sub/b.jsonl"), paths(result));
        ArgumentCaptor<ListObjectsV2Request> requests = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, times(1)).listObjectsV2(requests.capture());
        assertEquals("", requests.getValue().prefix());
    }

    /** Nothing under the folder implies the format: the listing is empty, which the resolver reports as no files. */
    public void testFolderWithNoFileOfTheFormatIsEmpty() throws IOException {
        S3Client client = clientListing(List.of("data/", "data/index.ndjson.sha256", "data/_SUCCESS"));

        FileList result = GlobExpander.expandGlob(
            "s3://test-bucket/data/",
            S3StorageProvider.forTesting(client, null),
            null,
            NDJSON_FOLDER
        );

        assertEquals(0, result.fileCount());
    }

    private static List<String> paths(FileList list) {
        List<String> paths = new ArrayList<>(list.fileCount());
        for (int i = 0; i < list.fileCount(); i++) {
            paths.add(list.path(i).toString());
        }
        return paths;
    }

    private static S3Client clientListing(List<String> keys) {
        S3Client client = mock(S3Client.class);
        List<S3Object> objects = keys.stream().map(k -> S3Object.builder().key(k).size(k.endsWith("/") ? 0L : 1L).build()).toList();
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(
            ListObjectsV2Response.builder().contents(objects).isTruncated(false).build()
        );
        return client;
    }
}
