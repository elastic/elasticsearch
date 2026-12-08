/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Everything a node needs to read an external dataset: the resource, the config it is read under, and the dataset's
 * name when it is a registered one. The coordinator builds it once ({@link #of}) and the plan carries it; the node
 * that executes the plan reads exactly this, without looking anything up in its own cluster state. A registered
 * dataset and one defined in the query differ only in whether there is a name.
 * <p>
 * The one check the node applies to it is {@link #requireCovers}: splits travel beside the read, so each must lie
 * within the resource the read names.
 *
 * @param resource    what is read, and the scope the splits are checked against
 * @param config      the dataset's settings, its data source's settings under
 *                    {@link ExternalSourceResolver#DATASOURCE_CONFIG_KEY}, the dataset context and the
 *                    {@link DefinitionVersion}, as {@link DatasetRewriter#datasetConfig} builds them; the planned
 *                    exec carries this config further merged by the resolver
 * @param datasetName the registered dataset's name, or {@code null} for a dataset defined in the query
 */
public record BoundRead(String resource, Map<String, Object> config, @Nullable String datasetName) {

    public BoundRead {
        Objects.requireNonNull(resource, "resource");
        Objects.requireNonNull(config, "config");
    }

    /** The read of {@code dataset} under {@code dataSource}. */
    public static BoundRead of(DataSource dataSource, Dataset dataset, @Nullable String datasetName) {
        return new BoundRead(dataset.resource(), DatasetRewriter.datasetConfig(dataSource, dataset), datasetName);
    }

    private record ResourcePath(StoragePath path, @Nullable Predicate<String> globMatcher) {}

    /**
     * Refuses, with a {@code 400}, any split that does not lie within {@link #resource}. Only a dataset read is checked,
     * recognised by its {@link ExternalSourceResolver#DATASET_CONTEXT_KEY}; a source planned straight from a path
     * reads whatever its splits name, as does a read planned by a coordinator older than the dataset context (9.5),
     * which never writes the key. {@code ExternalSplit} itself exposes no path, so only the file-backed shapes
     * pass: a {@link FileSplit}, or a {@link CoalescedSplit} whose children all pass. See {@link #isWithin} for what
     * "within" admits.
     */
    public void requireCovers(List<? extends ExternalSplit> splits) {
        if (splits.isEmpty() || config.containsKey(ExternalSourceResolver.DATASET_CONTEXT_KEY) == false) {
            return;
        }
        final List<ResourcePath> resources;
        try {
            resources = resourcePaths(resource);
        } catch (IllegalArgumentException e) {
            throw new ElasticsearchStatusException("external resource [{}] cannot be parsed", RestStatus.BAD_REQUEST, e, resource);
        }
        for (ExternalSplit split : splits) {
            checkSplit(split, resources);
        }
    }

    /**
     * The paths a resource names, one per top-level comma segment, decomposed the way the listing does
     * ({@link GlobExpander#commaSegments}) so a comma inside a brace group stays part of its glob. An HTTP resource is
     * always one path: the listing never treats its commas as separators, so neither does this.
     */
    private static List<ResourcePath> resourcePaths(String resource) {
        StoragePath whole = StoragePath.of(resource);
        if (whole.scheme().equalsIgnoreCase("http") || whole.scheme().equalsIgnoreCase("https")) {
            return List.of(resourcePath(whole));
        }
        List<ResourcePath> paths = new ArrayList<>();
        for (String segment : GlobExpander.commaSegments(resource)) {
            paths.add(resourcePath(StoragePath.of(segment)));
        }
        return paths;
    }

    private static ResourcePath resourcePath(StoragePath path) {
        Predicate<String> globMatcher = path.isPattern() ? GlobExpander.compileGlobMatcher(path.globPart()) : null;
        return new ResourcePath(path, globMatcher);
    }

    private void checkSplit(ExternalSplit split, List<ResourcePath> resources) {
        if (split instanceof CoalescedSplit coalesced) {
            for (ExternalSplit child : coalesced.children()) {
                checkSplit(child, resources);
            }
            return;
        }
        if (split instanceof FileSplit file && resources.stream().anyMatch(r -> isWithin(file.path(), r.path(), r.globMatcher()))) {
            return;
        }
        throw new ElasticsearchStatusException(
            "external resource [{}] does not cover split [{}]",
            RestStatus.BAD_REQUEST,
            resource,
            split instanceof FileSplit file ? file.path() : split.getClass().getSimpleName()
        );
    }

    /**
     * Whether {@code path} is one the resource could have matched, decided lexically. The store must be the same:
     * scheme, host, port and user-info, the last because Azure's Hadoop form carries the container there
     * ({@code wasbs://container@account.../blob}), so two containers on one account differ only in it. Within the
     * store: a resource naming one object admits exactly that object; a directory admits everything under it; a glob
     * admits only paths matched by the same glob syntax as listing. A {@code ..} segment is refused outright: on a
     * {@code file://} resource it would step out of the directory while still starting with it.
     */
    static boolean isWithin(StoragePath path, StoragePath resource) {
        Predicate<String> globMatcher = resource.isPattern() ? GlobExpander.compileGlobMatcher(resource.globPart()) : null;
        return isWithin(path, resource, globMatcher);
    }

    private static boolean isWithin(StoragePath path, StoragePath resource, @Nullable Predicate<String> globMatcher) {
        if (path.scheme().equalsIgnoreCase(resource.scheme()) == false
            || Objects.equals(lower(path.host()), lower(resource.host())) == false
            || path.port() != resource.port()
            || Objects.equals(path.userInfo(), resource.userInfo()) == false
            || hasParentSegment(path.path())) {
            return false;
        }
        if (resource.isPattern()) {
            StoragePath prefix = resource.patternPrefix();
            if (path.path().startsWith(prefix.path()) == false) {
                return false;
            }
            return globMatcher != null && globMatcher.test(path.path().substring(prefix.path().length()));
        }
        if (resource.scheme().equalsIgnoreCase("http") || resource.scheme().equalsIgnoreCase("https")) {
            return path.toString().equals(resource.toString());
        }
        String resourcePath = resource.path();
        return resourcePath.endsWith("/") ? path.path().startsWith(resourcePath) : path.path().equals(resourcePath);
    }

    private static boolean hasParentSegment(String path) {
        for (String segment : path.split("/")) {
            if (segment.equals("..")) {
                return true;
            }
        }
        return false;
    }

    private static String lower(@Nullable String host) {
        return host == null ? null : host.toLowerCase(Locale.ROOT);
    }
}
