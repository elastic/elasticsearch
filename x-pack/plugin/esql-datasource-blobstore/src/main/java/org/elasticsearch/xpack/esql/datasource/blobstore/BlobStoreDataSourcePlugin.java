/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.plugins.Plugin;

import java.util.Collection;
import java.util.List;

/**
 * Captures the node services the blob-store data source needs. ES|QL's data-source SPI does not hand a provider the
 * {@code RepositoriesService}, but every plugin receives it here, and the server passes this instance to the
 * {@link BlobStoreDataSourceExtension} it loads through its one-argument constructor. So no SPI change is needed.
 */
public class BlobStoreDataSourcePlugin extends Plugin {

    private volatile BlobStoreRegistry registry;

    @Override
    public Collection<?> createComponents(PluginServices services) {
        registry = new BlobStoreRegistry(services.repositoriesService(), services.threadPool());
        return List.of();
    }

    /** Available once the node has created components; data-source factories run later, on first use of a scheme. */
    BlobStoreRegistry registry() {
        BlobStoreRegistry r = registry;
        if (r == null) {
            throw new IllegalStateException("blob-store data source used before the node created its components");
        }
        return r;
    }

    @Override
    public void close() {
        BlobStoreRegistry r = registry;
        if (r != null) {
            r.close();
        }
    }
}
