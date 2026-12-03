/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.LoadFromPageEvaluator;
import org.elasticsearch.compute.operator.FilterOperator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.http.local.LocalStorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class LanceFormatReaderTests extends ESTestCase {

    public void testEsFilterOnProjectedLanceBlocks() throws Exception {
        Path dataset = Files.createDirectory(createTempDir().resolve("sample.lance"));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        Path data = Files.createDirectory(dataset.resolve("data"));
        copy("sample.lance/_versions/1.manifest", versions.resolve("1.manifest"));
        for (var fragment : LanceScanTests.version(2).fragments()) {
            copy("sample.lance/data/" + fragment.file(), data.resolve(fragment.file()));
        }
        try (var storage = new LocalStorageProvider()) {
            StoragePath root = StoragePath.of(dataset.toUri().toString());
            StoragePath old = LanceSnapshots.resolve(root, storage, Map.of(), () -> {});
            copy("sample.lance/_versions/2.manifest", versions.resolve("2.manifest"));
            StoragePath latest = LanceSnapshots.resolve(root, storage, Map.of(), () -> {});
            assertEquals(old, LanceSnapshots.resolve(root, storage, Map.of("lance_version", 1), () -> {}));
            assertThrows(IOException.class, () -> LanceSnapshots.resolve(root, storage, Map.of("lance_version", 3), () -> {}));
            assertEquals("1.manifest", old.objectName());
            assertEquals("2.manifest", latest.objectName());

            var blocks = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, storage::newObject);
            for (StoragePath pin : List.of(old, latest)) {
                List<Integer> selected = new ArrayList<>();
                try (
                    var pages = reader.read(storage.newObject(pin), FormatReadContext.of(List.of("active", "seq"), 2));
                    var filter = new FilterOperator(new LoadFromPageEvaluator.Factory(0).get(null))
                ) {
                    while (pages.hasNext()) {
                        filter.addInput(pages.next());
                        Page out = filter.getOutput();
                        if (out != null) {
                            try {
                                IntBlock seq = out.getBlock(1);
                                for (int i = 0; i < out.getPositionCount(); i++) {
                                    selected.add(seq.getInt(seq.getFirstValueIndex(i)));
                                }
                            } finally {
                                out.releaseBlocks();
                            }
                        }
                    }
                }
                assertEquals(pin.equals(old) ? List.of(1, 4) : List.of(1, 4, 6), selected);
            }
        }
    }

    public void testInvertedVersionNamesAndNoWildcardScans() throws Exception {
        Path dataset = Files.createDirectory(createTempDir().resolve("v2.lance"));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        copy("sample.lance/_versions/1.manifest", versions.resolve("18446744073709551614.manifest"));
        copy("sample.lance/_versions/2.manifest", versions.resolve("18446744073709551613.manifest"));
        Files.createFile(versions.resolve("inprogress.manifest"));
        try (var storage = new LocalStorageProvider()) {
            StoragePath root = StoragePath.of(dataset.toUri().toString());
            StoragePath selected = LanceSnapshots.resolve(root, storage, Map.of(), () -> {});
            assertEquals(2L, LanceSnapshots.version(selected));
            assertThrows(
                IOException.class,
                () -> LanceSnapshots.resolve(root.appendPath("_versions/*.manifest"), storage, Map.of(), () -> {})
            );
        }
    }

    private static void copy(String fixture, Path target) throws IOException {
        try (InputStream stream = LanceFormatReaderTests.class.getResourceAsStream("/lance/" + fixture)) {
            if (stream == null) {
                throw new IOException("Missing fixture [" + fixture + "]");
            }
            Files.copy(stream, target);
        }
    }
}
