/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;

public class ClientHitTests extends ESTestCase {

    /** Verifies that all getters pass through values from the underlying SearchHit. */
    public void testGettersUseDelegateValues() {
        String indexName = randomAlphaOfLengthBetween(1, 20);
        String docId = randomAlphaOfLengthBetween(1, 20);
        int shardId = randomIntBetween(0, 10);
        long version = randomLongBetween(1, Long.MAX_VALUE);
        long seqNo = randomLongBetween(0, Long.MAX_VALUE);
        long primaryTerm = randomLongBetween(1, Long.MAX_VALUE);
        String fieldValue = randomAlphaOfLengthBetween(1, 20);
        BytesReference source = new BytesArray("{\"foo\":\"" + fieldValue + "\"}");
        String routingValue = randomAlphaOfLengthBetween(1, 20);
        long sortLong = randomLong();
        String sortString = randomAlphaOfLengthBetween(1, 20);
        Object[] sortValues = new Object[] { sortLong, sortString };

        SearchHit searchHit = new SearchHit(randomInt(), docId);
        searchHit.shard(
            new SearchShardTarget(randomAlphaOfLength(10), new ShardId(new Index(indexName, randomAlphaOfLength(10)), shardId), null)
        );
        searchHit.version(version);
        searchHit.setSeqNo(seqNo);
        searchHit.setPrimaryTerm(primaryTerm);
        searchHit.sourceRef(source);
        searchHit.addDocumentFields(
            Map.of(),
            Map.of(RoutingFieldMapper.NAME, new DocumentField(RoutingFieldMapper.NAME, List.of(routingValue)))
        );
        searchHit.sortValues(sortValues, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });

        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getIndex(), equalTo(indexName));
            assertThat(clientHit.getId(), equalTo(docId));
            assertThat(clientHit.getVersion(), equalTo(version));
            assertThat(clientHit.getSeqNo(), equalTo(seqNo));
            assertThat(clientHit.getPrimaryTerm(), equalTo(primaryTerm));
            assertThat(clientHit.getSource(), equalTo(source));
            assertThat(clientHit.getXContentType(), equalTo(XContentType.JSON));
            assertThat(clientHit.getRouting(), equalTo(routingValue));
            assertThat(clientHit.getSortValues(), arrayContaining(sortLong, sortString));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /**
     * A _source stored as YAML without its leading "---" can't be indexed again as it is, so the hit hands it on with the marker
     * put in front. Nothing else changes, so a value such as {@code 1.2300} keeps the text it was indexed with.
     */
    public void testMarkerlessYamlSourceGetsTheMarker() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.sourceRef(new BytesArray("v: 1.2300\nb:\n  - x\n"));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getSource().utf8ToString(), equalTo("---\nv: 1.2300\nb:\n  - x\n"));
            assertThat(clientHit.getXContentType(), equalTo(XContentType.YAML));
            assertThat(XContentHelper.xContentType(clientHit.getSource()), equalTo(XContentType.YAML));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /**
     * YAML that has its own marker after some comments is not recognised by its first bytes either, but a second marker in front of it
     * would start an empty document, and the source would no longer start with an object. The lines before the real marker are dropped.
     */
    public void testYamlSourceWithCommentsBeforeItsMarkerKeepsItsOwnMarker() {
        for (final String source : new String[] {
            "# note\n---\nv: 1.2300\n",
            "\n  # note\n\n# another\n---\nv: 1.2300\n",
            "# note\r\n---\r\nv: 1.2300\r\n",
            "# note\n--- # trailing\nv: 1.2300\n" }) {
            SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
            searchHit.sourceRef(new BytesArray(source));
            ClientHit clientHit = new ClientHit(searchHit);
            try {
                final String handedOn = clientHit.getSource().utf8ToString();
                assertThat(handedOn, source.contains("trailing") ? equalTo("--- # trailing\nv: 1.2300\n") : startsWith("---"));
                assertThat("a single marker: " + source, handedOn.indexOf("---", 3), equalTo(-1));
                assertThat(handedOn, containsString("v: 1.2300"));
                assertThat(clientHit.getXContentType(), equalTo(XContentType.YAML));
                assertThat(XContentHelper.xContentType(clientHit.getSource()), equalTo(XContentType.YAML));
                assertThat(XContentHelper.convertToMap(clientHit.getSource(), false, XContentType.YAML).v2(), equalTo(Map.of("v", 1.23)));
            } finally {
                clientHit.release();
                searchHit.decRef();
            }
        }
    }

    /** A marker that comes after content is a later document, not the start of the first, so the source still gets its own. */
    public void testYamlSourceWithAMarkerAfterContentStillGetsOne() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        String source = "v: 1\n---\nw: 2\n";
        searchHit.sourceRef(new BytesArray(source));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            // The later "---" must not be taken for the start of the first document, which would drop "v: 1" and keep only "w: 2".
            assertThat(clientHit.getSource().utf8ToString(), equalTo("---\n" + source));
            assertThat(clientHit.getXContentType(), equalTo(XContentType.YAML));
            assertThat(XContentHelper.convertToMap(clientHit.getSource(), false, XContentType.YAML).v2(), equalTo(Map.of("v", 1)));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /**
     * A byte order mark in front of markerless YAML is not data. Handing it on behind the marker would make it part of the first field
     * name, and the destination would map {@code \uFEFFa} instead of {@code a}.
     */
    public void testByteOrderMarkInFrontOfYamlIsDropped() {
        assertYamlSource("\uFEFFa: 1\n", "---\na: 1\n");
        assertYamlSource("\uFEFF---\na: 1\n", "---\na: 1\n");
        assertYamlSource("\uFEFF# note\n---\na: 1\n", "---\na: 1\n");
        assertYamlSource("\uFEFF# note\na: 1\n", "---\n# note\na: 1\n");
    }

    private void assertYamlSource(String source, String expected) {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.sourceRef(new BytesArray(source));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(source, clientHit.getSource().utf8ToString(), equalTo(expected));
            assertThat(source, clientHit.getXContentType(), equalTo(XContentType.YAML));
            assertThat(source, XContentHelper.xContentType(clientHit.getSource()), equalTo(XContentType.YAML));
            assertThat(source, XContentHelper.convertToMap(clientHit.getSource(), false, XContentType.YAML).v2(), equalTo(Map.of("a", 1)));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /**
     * JSON that starts with a comment is the other source the primary rejects. It is handed on without the comment, and its numbers
     * keep the text they were written with, which a keyword field would index as it is.
     */
    public void testJsonSourceWithALeadingCommentLosesOnlyTheComment() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.sourceRef(new BytesArray("/* note */ {\"v\":1.2300,\"w\":[1e3,-0.0],\"s\":\"x\",\"n\":null,\"t\":true,\"o\":{}}"));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(
                clientHit.getSource().utf8ToString(),
                equalTo("{\"v\":1.2300,\"w\":[1e3,-0.0],\"s\":\"x\",\"n\":null,\"t\":true,\"o\":{}}")
            );
            assertThat(clientHit.getXContentType(), equalTo(XContentType.JSON));
            assertThat(XContentHelper.xContentType(clientHit.getSource()), equalTo(XContentType.JSON));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** YAML that does have its marker is recognised as usual, so the bytes and the type are passed through untouched. */
    public void testMarkedYamlSourceIsPassedThrough() {
        BytesReference source = new BytesArray("---\na: 1\n");
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.sourceRef(source);
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getSource(), equalTo(source));
            assertThat(clientHit.getXContentType(), equalTo(XContentType.YAML));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** A source that starts like JSON after a comment but is not well-formed is left as it is, for the write to reject. */
    public void testMalformedJsonSourceWithALeadingCommentIsLeftAsItIs() {
        BytesReference source = new BytesArray("/* note */ {\"a\":");
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.sourceRef(source);
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getSource(), equalTo(source));
            assertThat(clientHit.getXContentType(), equalTo(XContentType.JSON));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that source and XContentType are null when the SearchHit has no source. */
    public void testReturnsNullSourceWhenSearchHitHasNoSource() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertNull(clientHit.getSource());
            assertNull(clientHit.getXContentType());
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that a slice-enabled index, which exposes the slice as {@code _slice} and no {@code _routing}, routes by that slice. */
    public void testSliceFieldIsRoutingFromSlice() {
        String slice = randomAlphaOfLengthBetween(1, 20);
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.addDocumentFields(
            Map.of(),
            Map.of(SliceIndexing.FIELD_NAME, new DocumentField(SliceIndexing.FIELD_NAME, List.of(slice)))
        );
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getRouting(), equalTo(slice));
            assertTrue(clientHit.isRoutingFromSlice());
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that plain routing, and no routing at all, are not a slice. */
    public void testPlainRoutingIsNotRoutingFromSlice() {
        SearchHit routed = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        routed.addDocumentFields(
            Map.of(),
            Map.of(RoutingFieldMapper.NAME, new DocumentField(RoutingFieldMapper.NAME, List.of(randomAlphaOfLengthBetween(1, 20))))
        );
        SearchHit unrouted = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit routedHit = new ClientHit(routed);
        ClientHit unroutedHit = new ClientHit(unrouted);
        try {
            assertFalse(routedHit.isRoutingFromSlice());
            assertFalse(unroutedHit.isRoutingFromSlice());
        } finally {
            routedHit.release();
            routed.decRef();
            unroutedHit.release();
            unrouted.decRef();
        }
    }

    /** Verifies that routing is null when the _routing field is not present. */
    public void testReturnsNullRoutingWhenNotPresent() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertNull(clientHit.getRouting());
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that the delegate SearchHit is correctly wrapped with ref-counting. */
    public void testDelegatesToSearchHit() {
        String indexName = randomAlphaOfLengthBetween(1, 20);
        String docId = randomAlphaOfLengthBetween(1, 20);
        BytesReference source = new BytesArray("{}");
        SearchHit searchHit = new SearchHit(randomInt(), docId);
        searchHit.sourceRef(source);
        searchHit.shard(
            new SearchShardTarget(
                randomAlphaOfLength(10),
                new ShardId(new Index(indexName, randomAlphaOfLength(10)), randomIntBetween(0, 10)),
                null
            )
        );

        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getIndex(), equalTo(indexName));
            assertThat(clientHit.getId(), equalTo(docId));
            assertThat(clientHit.getSource(), equalTo(source));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that unassigned seq_no and primary_term are returned when not set. */
    public void testDefaultSeqNoAndPrimaryTermWhenUnset() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getSeqNo(), equalTo(SequenceNumbers.UNASSIGNED_SEQ_NO));
            assertThat(clientHit.getPrimaryTerm(), equalTo(SequenceNumbers.UNASSIGNED_PRIMARY_TERM));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** If the coordinator already charged the hits, the page takes that charge over instead of charging them again. */
    public void testReserveHeldPageTakesOverCoordinatorCharge() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLength(5)).sourceRef(new BytesArray("{\"f\":\"x\"}"));
        ClientHit hit = new ClientHit(searchHit);
        PaginatedHitSource.Response page = new PaginatedHitSource.Response(false, List.of(), 1, List.of(hit), null);
        // Trips on any charge, so the test fails if the hits were charged again
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(1));
        AtomicBoolean coordinatorChargeReleased = new AtomicBoolean();
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", 0, () -> () -> coordinatorChargeReleased.set(true), page);
            assertFalse(coordinatorChargeReleased.get());
            page.closeBodyReleasable();
            assertTrue(coordinatorChargeReleased.get());
        } finally {
            hit.release();
            searchHit.decRef();
        }
    }
}
