/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.TableCatalog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Iceberg table catalog implementation.
 * Provides metadata resolution and scan planning for Iceberg tables stored in S3.
 */
public class IcebergTableCatalog implements TableCatalog {

    private static final Logger logger = LogManager.getLogger(IcebergTableCatalog.class);

    private static final String CATALOG_TYPE = "iceberg";

    @Override
    public String catalogType() {
        return CATALOG_TYPE;
    }

    @Override
    public boolean canHandle(String path) {
        // Check if the path looks like an S3 path and could be an Iceberg table
        // A more robust implementation would check for the presence of metadata directory
        return path != null && (path.startsWith("s3://") || path.startsWith("s3a://") || path.startsWith("s3n://"));
    }

    @Override
    public void validateConfig(String location, Map<String, Object> config) {
        // Iceberg claims no per-query configuration keys today, except "region" which is a
        // dataset-level key accepted by S3 datasets (including those resolved via Iceberg).
        // Claim it here so dataset-level region values are not rejected as "unknown option".
        ConfigKeyValidator.check(config, List.of(Set.of("region")));
    }

    @Override
    public SourceMetadata metadata(String tablePath, Map<String, Object> config) throws IOException {
        S3Configuration s3Config = extractS3Config(config);
        try {
            IcebergTableMetadata metadata = IcebergCatalogAdapter.resolveTable(tablePath, s3Config);
            return new IcebergSourceMetadata(metadata);
        } catch (Exception e) {
            // Log the full exception (which may embed the table path via Iceberg internals) at DEBUG
            // for diagnostics on this node, but do not chain it so the path never appears in caused_by.
            logger.debug("Failed to resolve Iceberg table metadata for [{}]", tablePath, e);
            throw new IOException("Failed to resolve Iceberg table metadata");
        }
    }

    @Override
    public List<DataFile> planScan(String tablePath, Map<String, Object> config, List<Object> predicates) throws IOException {
        S3Configuration s3Config = extractS3Config(config);
        S3FileIO fileIO = null;

        try {
            // Resolve the table metadata first
            IcebergTableMetadata metadata = IcebergCatalogAdapter.resolveTable(tablePath, s3Config);

            // Create FileIO and table for scanning
            fileIO = S3FileIOFactory.create(s3Config);
            StaticTableOperations ops = new StaticTableOperations(metadata.metadataLocation(), fileIO);
            Table table = new BaseTable(ops, tablePath);

            // Create a table scan
            TableScan scan = table.newScan();

            // Apply predicates if any (convert from generic predicates to Iceberg expressions)
            // For now, we don't apply predicates at the scan planning level
            // Predicate pushdown happens during actual reading via IcebergSourceOperatorFactory

            // Plan the files to read
            List<DataFile> dataFiles = new ArrayList<>();
            try (CloseableIterable<FileScanTask> fileTasks = scan.planFiles()) {
                for (FileScanTask task : fileTasks) {
                    dataFiles.add(new IcebergDataFile(task));
                }
            }

            return dataFiles;
        } catch (Exception e) {
            logger.debug("Failed to plan Iceberg table scan for [{}]", tablePath, e);
            throw new IOException("Failed to plan Iceberg table scan");
        } finally {
            IOUtils.closeWhileHandlingException(fileIO);
        }
    }

    @Override
    public void close() throws IOException {
        // No resources to close at the catalog level
    }

    /**
     * Extract S3 configuration from the config map. Secret values may arrive as
     * {@link org.elasticsearch.common.settings.SecureString} (dataset path) or {@link String}
     * (a relation not read through a dataset); {@link Object#toString()} via {@link #stringOrNull} handles both.
     * The plaintext {@link String} the SDK consumes lives on the heap until GC — bounding that
     * lifetime is out of scope here.
     */
    private S3Configuration extractS3Config(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return null;
        }

        String accessKey = stringOrNull(config.get("access_key"));
        String secretKey = stringOrNull(config.get("secret_key"));
        String endpoint = stringOrNull(config.get("endpoint"));
        String region = stringOrNull(config.get("region"));

        return S3Configuration.fromFields(accessKey, secretKey, endpoint, region);
    }

    private static String stringOrNull(Object value) {
        return value == null ? null : value.toString();
    }

    /**
     * Implementation of DataFile for Iceberg file scan tasks.
     */
    private static class IcebergDataFile implements DataFile {
        private final FileScanTask task;

        IcebergDataFile(FileScanTask task) {
            this.task = task;
        }

        @Override
        public String path() {
            return task.file().path().toString();
        }

        @Override
        public String format() {
            return task.file().format().name().toLowerCase(java.util.Locale.ROOT);
        }

        @Override
        public long sizeInBytes() {
            return task.file().fileSizeInBytes();
        }

        @Override
        public long recordCount() {
            return task.file().recordCount();
        }

        @Override
        public Map<String, Object> partitionValues() {
            // For now, return empty map - partition values would require schema context
            return Collections.emptyMap();
        }
    }

    /**
     * Adapter that wraps IcebergTableMetadata to implement SourceMetadata.
     */
    private static class IcebergSourceMetadata implements SourceMetadata {
        private final IcebergTableMetadata metadata;

        IcebergSourceMetadata(IcebergTableMetadata metadata) {
            this.metadata = metadata;
        }

        @Override
        public List<Attribute> schema() {
            return metadata.schema();
        }

        @Override
        public String sourceType() {
            return metadata.sourceType();
        }

        @Override
        public String location() {
            return metadata.tablePath();
        }
    }
}
