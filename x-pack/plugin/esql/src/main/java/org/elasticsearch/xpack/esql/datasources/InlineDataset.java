/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/**
 * A dataset definition written in a query rather than registered: the data source it reads through, and the body a
 * registration would carry. It lives on the coordinator only. What reaches a data node is the read it is bound to,
 * which the data node runs as sent, so this never travels.
 */
public record InlineDataset(String dataSource, Map<String, Object> definition) {

    /** The key a registration body gives the data source, which this carries separately. */
    private static final String DATA_SOURCE_FIELD = "data_source";

    /** The key a registration body gives the resource. */
    private static final String RESOURCE_FIELD = "resource";

    public InlineDataset {
        Objects.requireNonNull(dataSource, "dataSource");
        // Insertion order kept, as the argument it came from keeps it, so one bad definition is always reported the same way.
        definition = Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(definition, "definition")));
    }

    /** A definition whose only field is its resource. */
    public static InlineDataset ofResource(String dataSource, String resource) {
        return new InlineDataset(dataSource, Map.of(RESOURCE_FIELD, resource));
    }

    /** Field names only: the values are the caller's text, and a record's generated toString would render them. */
    @Override
    public String toString() {
        return "InlineDataset[dataSource=" + dataSource + ", definition=" + new TreeSet<>(definition.keySet()) + "]";
    }

    /**
     * The definition as the request a registration would have made, so one validator serves both. The name a
     * registration takes from its URL path is the data source's here, that being the only name an inline read has.
     */
    public PutDatasetAction.Request asRegistrationRequest(TimeValue timeout) {
        if (definition.containsKey(DATA_SOURCE_FIELD)) {
            throw new IllegalArgumentException(
                "the data source of a dataset definition read inline is given separately; remove ["
                    + DATA_SOURCE_FIELD
                    + "] from the definition"
            );
        }
        Map<String, Object> body = new LinkedHashMap<>(definition);
        body.put(DATA_SOURCE_FIELD, dataSource);
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.map(body);
            String json = Strings.toString(builder);
            try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
                return PutDatasetAction.Request.fromXContent(parser, timeout, timeout, dataSource);
            }
        } catch (IOException e) {
            // JSON over an in-memory map and string; an IOException here is a broken invariant, not input.
            throw new IllegalStateException("could not read an inline dataset definition", e);
        }
    }
}
