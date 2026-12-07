/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.application.search;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * This class is used for returning information for lists of search applications, to avoid including all
 * {@link SearchApplication} information which can be retrieved using subsequent Get Search Application requests.
 */
public class SearchApplicationListItem implements Writeable, ToXContentObject {

    public static final ParseField NAME_FIELD = new ParseField("name");

    public static final ParseField UPDATED_AT_MILLIS_FIELD = new ParseField("updated_at_millis");

    private static final TransportVersion BEHAVIORAL_ANALYTICS_REMOVED = TransportVersion.fromName("behavioral_analytics_removed");

    private final String name;

    private final long updatedAtMillis;

    /**
     * Constructs a SearchApplicationListItem.
     *
     * @param name                    The name of the search application
     * @param updatedAtMillis         The timestamp in milliseconds when this search application was last updated.
     */
    public SearchApplicationListItem(String name, long updatedAtMillis) {
        Objects.requireNonNull(name, "Name cannot be null on a SearchApplicationListItem");
        this.name = name;

        this.updatedAtMillis = updatedAtMillis;
    }

    public SearchApplicationListItem(StreamInput in) throws IOException {
        this.name = in.readString();
        if (in.getTransportVersion().supports(BEHAVIORAL_ANALYTICS_REMOVED) == false) {
            in.readOptionalString();
        }
        this.updatedAtMillis = in.readLong();
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(NAME_FIELD.getPreferredName(), name);
        builder.field(UPDATED_AT_MILLIS_FIELD.getPreferredName(), updatedAtMillis);
        builder.endObject();
        return builder;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(name);
        if (out.getTransportVersion().supports(BEHAVIORAL_ANALYTICS_REMOVED) == false) {
            out.writeOptionalString(null);
        }
        out.writeLong(updatedAtMillis);
    }

    /**
     * Returns the name of the {@link SearchApplicationListItem}.
     *
     * @return the name.
     */
    public String name() {
        return name;
    }

    /**
     * Returns the timestamp in milliseconds when the {@link SearchApplicationListItem} was last modified.
     *
     * @return the last updated timestamp in milliseconds.
     */
    public long updatedAtMillis() {
        return updatedAtMillis;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SearchApplicationListItem item = (SearchApplicationListItem) o;
        return name.equals(item.name) && updatedAtMillis == item.updatedAtMillis;
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, updatedAtMillis);
    }
}
