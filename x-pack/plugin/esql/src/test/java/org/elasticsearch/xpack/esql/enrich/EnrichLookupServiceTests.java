/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.enrich;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

public class EnrichLookupServiceTests extends ESTestCase {

    private static final Map<String, EnrichPolicy> POLICIES = Map.of("users", policy(), "multi-part-name", policy());

    public void testIndexOfExistingPolicyIsAllowed() {
        assertTrue(isEnrichPolicyIndex(EnrichPolicy.getIndexName("users", randomNonNegativeLong()), metaFor("users")));
        assertTrue(isEnrichPolicyIndex(EnrichPolicy.getIndexName("multi-part-name", randomNonNegativeLong()), metaFor("multi-part-name")));
    }

    public void testMigratedIndexOfExistingPolicyIsAllowed() {
        String index = EnrichPolicy.getIndexName("users", randomNonNegativeLong()) + SystemIndices.UPGRADED_INDEX_SUFFIX;
        assertTrue(isEnrichPolicyIndex(index, metaFor("users")));
        assertTrue(isEnrichPolicyIndex(index + "-reindexed-for-11", metaFor("users")));
    }

    public void testRegularIndexIsRejected() {
        assertFalse(isEnrichPolicyIndex("users", metaFor("users")));
        assertFalse(isEnrichPolicyIndex("users-1700000000000", metaFor("users")));
    }

    public void testSystemIndexIsRejected() {
        assertFalse(isEnrichPolicyIndex(".security-7", metaFor("users")));
        assertFalse(isEnrichPolicyIndex(".kibana_1", "{}"));
    }

    public void testEnrichIndexWithoutPolicyNameIsRejected() {
        assertFalse(isEnrichPolicyIndex(".enrich-users-1700000000000", "{}"));
        assertFalse(isEnrichPolicyIndex(".enrich-users-1700000000000", "{\"_meta\":{}}"));
        assertFalse(isEnrichPolicyIndex(".enrich-users-1700000000000", "{\"_meta\":{\"enrich_policy_name\":5}}"));
    }

    public void testEnrichIndexOfUnknownPolicyIsRejected() {
        assertFalse(isEnrichPolicyIndex(".enrich-users-1700000000000", metaFor("other")));
        assertFalse(EnrichLookupService.isEnrichPolicyIndex(Map.of(), indexMetadata(".enrich-users-1700000000000", metaFor("users"))));
    }

    public void testIndexWithoutMappingIsRejected() {
        IndexMetadata index = IndexMetadata.builder(".enrich-users-1700000000000")
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .build();
        assertFalse(EnrichLookupService.isEnrichPolicyIndex(POLICIES, index));
    }

    public void testMissingIndexIsRejected() {
        assertFalse(EnrichLookupService.isEnrichPolicyIndex(POLICIES, null));
    }

    /**
     * A field to extract that is the read of a child of a map-like field arrives as it was sent.
     */
    public void testRequestWithReadOfChild() throws IOException {
        NamedExpression child = childOfAttributes();
        EnrichLookupService.TransportRequest received = roundTrip(request(List.of(child)), TransportVersion.current());
        try {
            // A name id is not the same on the node that reads it
            assertThat(received.extractFields, hasSize(1));
            NamedExpression receivedChild = received.extractFields.get(0);
            assertThat(receivedChild.name(), equalTo(child.name()));
            assertThat(receivedChild.dataType(), equalTo(DataType.KEYWORD));
            assertThat(receivedChild, instanceOf(Alias.class));
            assertThat(((Alias) receivedChild).child(), instanceOf(ChildRead.class));
            ChildRead read = (ChildRead) ((Alias) receivedChild).child();
            assertThat(read.path(), equalTo("zone"));
            assertThat(read.map().dataType(), equalTo(DataType.FLATTENED));
            assertThat(AbstractLookupService.extractFieldName(receivedChild), equalTo("attributes"));
        } finally {
            received.decRef();
        }
    }

    /**
     * A node that predates the load of a child is never asked for one, and a request that would is not sent.
     */
    public void testRequestWithReadOfChildIsNotSentToOldNode() throws IOException {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(EnrichLookupService.ESQL_ENRICH_CHILD_READS);
        EnrichLookupService.TransportRequest withChild = request(List.of(childOfAttributes()));
        Exception e = expectThrows(IllegalArgumentException.class, () -> roundTrip(withChild, oldVersion));
        assertThat(e.getMessage(), containsString("read of a child"));

        NamedExpression field = new ReferenceAttribute(Source.EMPTY, "attributes", DataType.FLATTENED);
        EnrichLookupService.TransportRequest received = roundTrip(request(List.of(field)), oldVersion);
        try {
            assertThat(received.extractFields, hasSize(1));
            assertThat(received.extractFields.get(0).name(), equalTo("attributes"));
            assertThat(received.extractFields.get(0), instanceOf(ReferenceAttribute.class));
        } finally {
            received.decRef();
        }
    }

    private static NamedExpression childOfAttributes() {
        ReferenceAttribute attributes = new ReferenceAttribute(Source.EMPTY, "attributes", DataType.FLATTENED);
        return new Alias(Source.EMPTY, "$$attributes.zone", new ChildRead(Source.EMPTY, attributes, "zone", DataType.KEYWORD));
    }

    private static EnrichLookupService.TransportRequest request(List<NamedExpression> extractFields) {
        ShardId shardId = new ShardId(".enrich-users-1700000000000", randomUUID(), 0);
        return new EnrichLookupService.TransportRequest(
            "session",
            shardId,
            DataType.KEYWORD,
            "match",
            "id",
            new Page(0),
            null,
            extractFields,
            Source.EMPTY
        );
    }

    private static EnrichLookupService.TransportRequest roundTrip(EnrichLookupService.TransportRequest request, TransportVersion version)
        throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            request.writeTo(out);
            StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), SerializationTestUtils.writableRegistry());
            in.setTransportVersion(version);
            return EnrichLookupService.TransportRequest.readFrom(in, TestBlockFactory.getNonBreakingInstance());
        }
    }

    private static boolean isEnrichPolicyIndex(String index, String mapping) {
        return EnrichLookupService.isEnrichPolicyIndex(POLICIES, indexMetadata(index, mapping));
    }

    private static IndexMetadata indexMetadata(String index, String mapping) {
        return IndexMetadata.builder(index).settings(indexSettings(IndexVersion.current(), 1, 0)).putMapping(mapping).build();
    }

    private static String metaFor(String policyName) {
        return "{\"_meta\":{\"" + EnrichPolicy.ENRICH_POLICY_NAME_FIELD_NAME + "\":\"" + policyName + "\"}}";
    }

    private static EnrichPolicy policy() {
        return new EnrichPolicy(EnrichPolicy.MATCH_TYPE, null, List.of("source"), "key", List.of("value"));
    }
}
