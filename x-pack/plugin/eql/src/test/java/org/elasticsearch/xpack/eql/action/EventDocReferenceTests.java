/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.sort.ShardDocSortField;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class EventDocReferenceTests extends AbstractWireSerializingTestCase<EventDocReference> {

    @Override
    protected EventDocReference createTestInstance() {
        return new EventDocReference(randomShardId(), randomNonNegativeInt());
    }

    @Override
    protected EventDocReference mutateInstance(EventDocReference instance) {
        if (randomBoolean()) {
            return new EventDocReference(randomValueOtherThan(instance.shardId(), EventDocReferenceTests::randomShardId), instance.doc());
        }
        return new EventDocReference(instance.shardId(), randomValueOtherThan(instance.doc(), ESTestCase::randomNonNegativeInt));
    }

    @Override
    protected Writeable.Reader<EventDocReference> instanceReader() {
        return EventDocReference::new;
    }

    public void testTheDocComesFromTheLastShardDocSortValue() {
        ShardId shardId = randomShardId();
        int doc = randomNonNegativeInt();
        long shardDoc = ShardDocSortField.encodeShardAndDoc(randomIntBetween(0, 100), doc);
        SearchHit hit = hit(shardId, randomLong(), shardDoc);
        try {
            assertThat(EventDocReference.of(hit), equalTo(new EventDocReference(shardId, doc)));
        } finally {
            hit.decRef();
        }
    }

    public void testAHitWithoutAShardIsRejected() {
        SearchHit hit = new SearchHit(1, "1");
        try {
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> EventDocReference.of(hit));
            assertThat(e.getMessage(), containsString("has no shard"));
        } finally {
            hit.decRef();
        }
    }

    public void testAHitFromARemoteClusterIsRejected() {
        SearchHit hit = new SearchHit(1, "1");
        hit.shard(new SearchShardTarget("n1", randomShardId(), "remote1"));
        try {
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> EventDocReference.of(hit));
            assertThat(e.getMessage(), containsString("is from remote cluster [remote1]"));
        } finally {
            hit.decRef();
        }
    }

    public void testAHitNotSortedByShardDocIsRejected() {
        SearchHit unsorted = hit(randomShardId());
        SearchHit sortedByAKeyword = hit(randomShardId(), randomLong(), new BytesRef("not a shard doc"));
        try {
            for (SearchHit hit : new SearchHit[] { unsorted, sortedByAKeyword }) {
                IllegalStateException e = expectThrows(IllegalStateException.class, () -> EventDocReference.of(hit));
                assertThat(e.getMessage(), containsString("is not sorted by [" + ShardDocSortField.NAME + "]"));
            }
        } finally {
            unsorted.decRef();
            sortedByAKeyword.decRef();
        }
    }

    private static SearchHit hit(ShardId shardId, Object... sortValues) {
        SearchHit hit = new SearchHit(1, "1");
        hit.shard(new SearchShardTarget("n1", shardId, null));
        if (sortValues.length > 0) {
            DocValueFormat[] formats = new DocValueFormat[sortValues.length];
            Arrays.fill(formats, DocValueFormat.RAW);
            hit.sortValues(new SearchSortValues(sortValues, formats));
        }
        return hit;
    }

    private static ShardId randomShardId() {
        return new ShardId(randomAlphaOfLength(5), randomAlphaOfLength(5), randomIntBetween(0, 10));
    }
}
