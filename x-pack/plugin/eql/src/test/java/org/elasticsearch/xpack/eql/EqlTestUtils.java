/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.eql.action.EqlSearchAction;
import org.elasticsearch.xpack.eql.action.EqlSearchTask;
import org.elasticsearch.xpack.eql.expression.predicate.operator.comparison.InsensitiveEquals;
import org.elasticsearch.xpack.eql.expression.predicate.operator.comparison.InsensitiveNotEquals;
import org.elasticsearch.xpack.eql.expression.predicate.operator.comparison.InsensitiveWildcardEquals;
import org.elasticsearch.xpack.eql.expression.predicate.operator.comparison.InsensitiveWildcardNotEquals;
import org.elasticsearch.xpack.eql.plugin.EqlPlugin;
import org.elasticsearch.xpack.eql.session.EqlConfiguration;
import org.elasticsearch.xpack.ql.expression.Expression;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static java.util.Collections.emptyMap;
import static org.elasticsearch.test.ESTestCase.randomAlphaOfLength;
import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;
import static org.elasticsearch.test.ESTestCase.randomLong;
import static org.elasticsearch.test.ESTestCase.randomNonNegativeLong;
import static org.elasticsearch.test.ESTestCase.randomZone;
import static org.elasticsearch.xpack.ql.tree.Source.EMPTY;

public final class EqlTestUtils {

    private EqlTestUtils() {}

    public static final EqlConfiguration TEST_CFG = new EqlConfiguration(
        new String[] { "none" },
        org.elasticsearch.xpack.ql.util.DateUtils.UTC,
        "nobody",
        "cluster",
        null,
        emptyMap(),
        null,
        TimeValue.timeValueSeconds(30),
        null,
        123,
        1,
        false,
        true,
        null,
        "",
        new TaskId("test", 123),
        null
    );

    public static EqlConfiguration randomConfiguration() {
        return new EqlConfiguration(
            new String[] { randomAlphaOfLength(16) },
            randomZone(),
            randomAlphaOfLength(16),
            randomAlphaOfLength(16),
            null,
            emptyMap(),
            null,
            new TimeValue(randomNonNegativeLong()),
            randomIndicesOptions(),
            randomIntBetween(1, 1000),
            randomIntBetween(1, 1000),
            randomBoolean(),
            randomBoolean(),
            null,
            randomAlphaOfLength(16),
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong()),
            randomTask()
        );
    }

    public static EqlSearchTask randomTask() {
        return new EqlSearchTask(
            randomLong(),
            "transport",
            EqlSearchAction.NAME,
            "",
            null,
            emptyMap(),
            emptyMap(),
            new AsyncExecutionId("", new TaskId(randomAlphaOfLength(10), 1)),
            TimeValue.timeValueDays(5)
        );
    }

    public static InsensitiveEquals seq(Expression left, Expression right) {
        return new InsensitiveWildcardEquals(EMPTY, left, right, randomZone());
    }

    public static InsensitiveNotEquals sneq(Expression left, Expression right) {
        return new InsensitiveWildcardNotEquals(EMPTY, left, right, randomZone());
    }

    public static IndicesOptions randomIndicesOptions() {
        return IndicesOptions.fromOptions(
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            randomBoolean()
        );
    }

    public static SearchSortValues randomSearchSortValues(Object[] values) {
        DocValueFormat[] sortValueFormats = new DocValueFormat[values.length];
        for (int i = 0; i < values.length; i++) {
            sortValueFormats[i] = DocValueFormat.RAW;
        }
        return new SearchSortValues(values, sortValueFormats);
    }

    public static SearchSortValues randomSearchLongSortValues() {
        int size = randomIntBetween(1, 20);
        Object[] values = new Object[size];
        DocValueFormat[] sortValueFormats = new DocValueFormat[size];
        for (int i = 0; i < size; i++) {
            values[i] = randomLong();
            sortValueFormats[i] = DocValueFormat.RAW;
        }
        return new SearchSortValues(values, sortValueFormats);
    }

    public static BreakerSettings circuitBreakerSettings(Settings settings) {
        return BreakerSettings.updateFromSettings(
            new BreakerSettings(
                EqlPlugin.CIRCUIT_BREAKER_NAME,
                EqlPlugin.CIRCUIT_BREAKER_LIMIT,
                EqlPlugin.CIRCUIT_BREAKER_OVERHEAD,
                CircuitBreaker.Type.MEMORY,
                CircuitBreaker.Durability.TRANSIENT
            ),
            settings
        );
    }

    public static boolean[] booleanArrayOf(int size, boolean value) {
        boolean[] missing = new boolean[size];
        for (int i = 0; i < size; i++) {
            missing[i] = value;
        }
        return missing;
    }

    public static BytesReference pitId(String... qualifiedIndices) {
        List<SearchPhaseResult> contexts = new ArrayList<>(qualifiedIndices.length);
        for (String qualifiedIndex : qualifiedIndices) {
            RemoteClusterAware.QualifiedIndexExpression split = RemoteClusterAware.splitIndexName(qualifiedIndex);
            // a remote index is another index than a local one of the same name
            ShardId shardId = new ShardId(split.indexExpression(), qualifiedIndex, 0);
            contexts.add(new OpenContext(new SearchShardTarget("node_0", shardId, split.clusterAlias())));
        }
        return SearchContextId.encode(contexts, Map.of(), TransportVersion.current(), List.of());
    }

    public static BytesReference pitId(Map<ShardId, String> nodeByShard) {
        return pitId(nodeByShard, Map.of());
    }

    public static BytesReference pitId(Map<ShardId, String> nodeByShard, Map<String, AliasFilter> aliasFilterByIndexUuid) {
        List<SearchPhaseResult> contexts = new ArrayList<>(nodeByShard.size());
        for (Map.Entry<ShardId, String> entry : nodeByShard.entrySet()) {
            contexts.add(new OpenContext(new SearchShardTarget(entry.getValue(), entry.getKey(), null)));
        }
        return SearchContextId.encode(contexts, aliasFilterByIndexUuid, TransportVersion.current(), List.of());
    }

    // SearchContextId#encode reads only the shard target and the context id of a result
    private static final class OpenContext extends SearchPhaseResult {
        OpenContext(SearchShardTarget target) {
            this.contextId = new ShardSearchContextId("session", target.getShardId().id());
            setSearchShardTarget(target);
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("only encoded into a point in time id");
        }
    }
}
