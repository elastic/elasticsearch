/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;
import org.elasticsearch.xpack.esql.plan.PruningConditionsTests;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.physical.EsSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.ConfigurationTestUtils.randomConfiguration;
import static org.elasticsearch.xpack.esql.ConfigurationTestUtils.randomTables;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class DataNodeRequestSerializationTests extends AbstractWireSerializingTestCase<DataNodeRequest> {
    @Override
    protected Writeable.Reader<DataNodeRequest> instanceReader() {
        return in -> new DataNodeRequest(in, new SerializationTestUtils.TestNameIdMapper());
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        List<NamedWriteableRegistry.Entry> writeables = new ArrayList<>();
        writeables.addAll(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables());
        writeables.addAll(new EsqlPlugin().getNamedWriteables());
        return new NamedWriteableRegistry(writeables);
    }

    @Override
    protected DataNodeRequest createTestInstance() {
        var sessionId = randomAlphaOfLength(10);
        String query = randomFrom("""
            from test
            | where round(emp_no) > 10
            | eval c = salary
            | stats x = avg(c)
            """, """
            from test
            | sort last_name
            | limit 10
            | where round(emp_no) > 10
            | eval c = first_name
            | stats x = avg(salary)
            """);
        // the coordinator names a reader for every shard of a request or for none
        Supplier<ShardSearchContextId> reader = randomBoolean() ? () -> null : DataNodeRequestSerializationTests::randomReaderId;
        List<DataNodeRequest.Shard> shards = randomList(
            1,
            10,
            () -> new DataNodeRequest.Shard(
                new ShardId("index-" + between(1, 10), "n/a", between(1, 10)),
                SplitShardCountSummary.fromInt(randomIntBetween(0, 1024)),
                reader.get()
            )
        );
        PhysicalPlan physicalPlan = mapAndMaybeOptimize(parse(query));
        Map<Index, AliasFilter> aliasFilters = Map.of(
            new Index("concrete-index", "n/a"),
            AliasFilter.of(new TermQueryBuilder("id", "1"), "alias-1")
        );
        DataNodeRequest request = new DataNodeRequest(
            sessionId,
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong()),
            randomConfiguration(query, randomTables()),
            randomAlphaOfLength(10),
            shards,
            aliasFilters,
            physicalPlan,
            generateRandomStringArray(10, 10, false, false),
            IndicesOptions.fromOptions(randomBoolean(), randomBoolean(), randomBoolean(), randomBoolean()),
            randomBoolean(),
            randomBoolean(),
            randomBoolean(),
            List.of(),
            randomNonNegativeLong(),
            randomBoolean() ? randomPositiveTimeValue() : null,
            null
        );
        request.setParentTask(randomAlphaOfLength(10), randomNonNegativeLong());
        return request;
    }

    /**
     * An old coordinator sends no cluster state version, and the worker then consults none; one between the two readiness
     * versions sends it after the dropped decline flag.
     */
    public void testClusterStateVersionAcrossTheReadinessVersions() throws IOException {
        // a request for fetch contexts or for a snapshot never reaches a node that old
        DataNodeRequest request = withoutSnapshot(withReaderContextKeepAlive(createTestInstance(), null));
        DataNodeRequest old = copyInstance(
            request,
            TransportVersionUtils.getPreviousVersion(DataNodeRequest.ESQL_EXTERNAL_WORKER_READINESS)
        );
        assertThat(old.requiredClusterStateVersion(), equalTo(0L));

        DataNodeRequest withFlag = copyInstance(
            request,
            TransportVersionUtils.getPreviousVersion(DataNodeRequest.ESQL_EXTERNAL_WORKER_GATING)
        );
        assertThat(withFlag.requiredClusterStateVersion(), equalTo(request.requiredClusterStateVersion()));

        DataNodeRequest current = copyInstance(request, TransportVersion.current());
        assertThat(current.requiredClusterStateVersion(), equalTo(request.requiredClusterStateVersion()));
    }

    public void testReaderContextKeepAliveRoundTrips() throws IOException {
        TimeValue keepAlive = randomPositiveTimeValue();
        DataNodeRequest request = withReaderContextKeepAlive(createTestInstance(), keepAlive);

        DataNodeRequest copy = copyInstance(request, TransportVersion.current());

        assertTrue(copy.keepFetchContexts());
        assertThat(copy.readerContextKeepAlive(), equalTo(keepAlive));
        assertThat(copy.getDescription(), containsString("readerContextKeepAlive=" + keepAlive));
    }

    /**
     * The plan of a request that asks for fetch contexts sends documents off the node, which only fetch contexts serve.
     * An older node can't open them, so the request must not reach it as if it had asked for none.
     */
    public void testFetchContextsNeverReachAnOlderNode() throws IOException {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(DataNodeRequest.ESQL_FETCH_CONTEXTS);
        // a request for a snapshot never reaches a node that old either
        DataNodeRequest withoutContexts = withoutSnapshot(withReaderContextKeepAlive(createTestInstance(), null));
        assertFalse(copyInstance(withoutContexts, older).keepFetchContexts());

        DataNodeRequest withContexts = withReaderContextKeepAlive(withoutContexts, randomPositiveTimeValue());
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> copyInstance(withContexts, older));
        assertThat(e.getMessage(), containsString("for fetch contexts"));
    }

    /**
     * A shard that names a reader of the query's snapshot must read that reader, or the executions of the query read
     * different versions of it. A node older than the snapshot can't read one, so the request must not reach it as if
     * it read the shard's latest version. From the first version that carries it, the reader round-trips.
     */
    public void testSnapshotReaderNeverReachesAnOlderNode() throws IOException {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(DataNodeRequest.ESQL_QUERY_SNAPSHOT);
        DataNodeRequest withoutReaders = withoutSnapshot(createTestInstance());
        DataNodeRequest copy = copyInstance(withoutReaders, older);
        assertThat(copy.shards(), equalTo(withoutReaders.shards()));
        assertFalse(copy.readsSnapshot());

        DataNodeRequest withReaders = withShards(
            withoutReaders,
            withReaders(withoutReaders.shards(), DataNodeRequestSerializationTests::randomReaderId)
        );
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> copyInstance(withReaders, older));
        assertThat(e.getMessage(), containsString("to read a snapshot"));

        DataNodeRequest first = copyInstance(withReaders, DataNodeRequest.ESQL_QUERY_SNAPSHOT);
        assertThat(first.shards(), equalTo(withReaders.shards()));
        assertTrue(first.readsSnapshot());
    }

    /**
     * A reader of the query's snapshot. Only one with a searcher id can be reopened on another copy of its shard.
     */
    private static ShardSearchContextId randomReaderId() {
        return new ShardSearchContextId(randomAlphaOfLength(10), randomNonNegativeLong(), randomBoolean() ? null : randomAlphaOfLength(10));
    }

    /**
     * The shards, each read from the reader {@code reader} gives, or from its latest version when it gives {@code null}.
     */
    private static List<DataNodeRequest.Shard> withReaders(List<DataNodeRequest.Shard> shards, Supplier<ShardSearchContextId> reader) {
        return shards.stream()
            .map(shard -> new DataNodeRequest.Shard(shard.shardId(), shard.splitShardCountSummary(), reader.get()))
            .toList();
    }

    /**
     * The request with every shard read from its latest version, as a node older than the snapshot reads it.
     */
    private static DataNodeRequest withoutSnapshot(DataNodeRequest in) {
        return withShards(in, withReaders(in.shards(), () -> null));
    }

    private static DataNodeRequest withShards(DataNodeRequest in, List<DataNodeRequest.Shard> shards) {
        DataNodeRequest request = new DataNodeRequest(
            in.sessionId(),
            in.queryId(),
            in.configuration(),
            in.clusterAlias(),
            shards,
            in.aliasFilters(),
            in.plan(),
            in.indices(),
            in.indicesOptions(),
            in.runNodeLevelReduction(),
            in.reductionLateMaterialization(),
            in.singleNodeOptimizations(),
            in.externalSplits(),
            in.requiredClusterStateVersion(),
            in.readerContextKeepAlive(),
            in.dynamicSplitSourceRef()
        );
        request.setParentTask(in.getParentTask());
        return request;
    }

    public void testDynamicSplitSourceRefRoundTripsAndNeverReachesOlderNode() throws IOException {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER);
        DataNodeRequest base = withDynamicSplitSourceRef(withReaderContextKeepAlive(createTestInstance(), null), null);
        assertThat(copyInstance(base, older).dynamicSplitSourceRef(), nullValue());

        DynamicSplitSourceRef ref = new DynamicSplitSourceRef("sess-1", "coord-1", 4);
        DataNodeRequest withRef = withDynamicSplitSourceRef(base, ref);
        DataNodeRequest copied = copyInstance(withRef, TransportVersion.current());
        assertThat(copied.dynamicSplitSourceRef(), equalTo(ref));
        assertThat(copied.getDescription(), containsString("dynamicSplitSourceRef=" + ref));

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> copyInstance(withRef, older));
        assertThat(e.getMessage(), containsString("dynamic external split pull"));
    }

    private static DataNodeRequest withDynamicSplitSourceRef(DataNodeRequest in, @Nullable DynamicSplitSourceRef ref) {
        DataNodeRequest request = new DataNodeRequest(
            in.sessionId(),
            in.queryId(),
            in.configuration(),
            in.clusterAlias(),
            in.shards(),
            in.aliasFilters(),
            in.plan(),
            in.indices(),
            in.indicesOptions(),
            in.runNodeLevelReduction(),
            in.reductionLateMaterialization(),
            in.singleNodeOptimizations(),
            in.externalSplits(),
            in.requiredClusterStateVersion(),
            in.readerContextKeepAlive(),
            ref
        );
        request.setParentTask(in.getParentTask());
        return request;
    }

    private static DataNodeRequest withReaderContextKeepAlive(DataNodeRequest in, @Nullable TimeValue readerContextKeepAlive) {
        DataNodeRequest request = new DataNodeRequest(
            in.sessionId(),
            in.queryId(),
            in.configuration(),
            in.clusterAlias(),
            in.shards(),
            in.aliasFilters(),
            in.plan(),
            in.indices(),
            in.indicesOptions(),
            in.runNodeLevelReduction(),
            in.reductionLateMaterialization(),
            in.singleNodeOptimizations(),
            in.externalSplits(),
            in.requiredClusterStateVersion(),
            readerContextKeepAlive,
            null
        );
        request.setParentTask(in.getParentTask());
        return request;
    }

    /**
     * The format of the readiness version, which the reader only skips, so that a round trip cannot tell what was written:
     * the decline flag, {@code false}, right ahead of the version, which both formats end with. And a {@code true} from an
     * older coordinator is ignored.
     */
    public void testTheDeclineFlagIsWrittenFalseAndIgnoredAtTheReadinessVersion() throws IOException {
        // a request for fetch contexts or for a snapshot never reaches a node that old
        DataNodeRequest request = withoutSnapshot(withReaderContextKeepAlive(createTestInstance(), null));
        TransportVersion withFlag = TransportVersionUtils.getPreviousVersion(DataNodeRequest.ESQL_EXTERNAL_WORKER_GATING);
        byte[] flagged = serialize(request, withFlag);
        byte[] current = serialize(request, DataNodeRequest.ESQL_EXTERNAL_WORKER_GATING);
        byte[] version = vlong(request.requiredClusterStateVersion());

        assertThat(flagged.length, equalTo(current.length + 1));
        int flagAt = flagged.length - 1 - version.length;
        assertThat("written false", flagged[flagAt], equalTo((byte) 0));
        assertArrayEquals(Arrays.copyOfRange(flagged, 0, flagAt), Arrays.copyOfRange(current, 0, flagAt));
        assertArrayEquals(Arrays.copyOfRange(flagged, flagAt + 1, flagged.length), version);
        assertArrayEquals(Arrays.copyOfRange(current, flagAt, current.length), version);

        flagged[flagAt] = 1;
        DataNodeRequest askedToDecline = deserialize(flagged, withFlag);
        assertThat(askedToDecline.requiredClusterStateVersion(), equalTo(request.requiredClusterStateVersion()));
    }

    private static byte[] serialize(DataNodeRequest request, TransportVersion version) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            request.writeTo(out);
            return BytesReference.toBytes(out.bytes());
        }
    }

    private DataNodeRequest deserialize(byte[] bytes, TransportVersion version) throws IOException {
        try (StreamInput in = new NamedWriteableAwareStreamInput(StreamInput.wrap(bytes), getNamedWriteableRegistry())) {
            in.setTransportVersion(version);
            return instanceReader().read(in);
        }
    }

    private static byte[] vlong(long value) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVLong(value);
            return BytesReference.toBytes(out.bytes());
        }
    }

    public void testLoadAllUnmappedFieldsAttributeRoundTripsInPhysicalPlan() throws IOException {
        assumeTrue("Requires OPTIONAL_FIELDS_LOAD_ALL_V2", EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled());

        String query = "FROM test | KEEP first_name*";
        Configuration configuration = randomConfiguration(query, randomTables());
        Versioned<LogicalPlan> logicalPlan = parse(query, UnmappedResolution.LOAD_ALL);
        var physicalPlanOptimizer = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(configuration, logicalPlan.minimumVersion()));
        PhysicalPlan physicalPlan = physicalPlanOptimizer.optimize(new Mapper().map(logicalPlan));
        PhysicalPlan dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(
            EstimatesRowSize.estimateRowSize(0, physicalPlan),
            configuration
        ).v2();
        UnmappedFieldsAttribute before = unmappedFieldsAttribute(dataNodePlan);
        assertTrue(before.pattern().matches("first_name_suffix"));
        // A mapped field is not excluded from the pattern: only KEEP and DROP restrict it, and a shard skips the fields it maps.
        assertTrue(before.pattern().matches("first_name"));
        assertFalse(before.pattern().matches("last_name"));

        DataNodeRequest request = new DataNodeRequest(
            "load-all-session",
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong()),
            configuration,
            "",
            List.of(new DataNodeRequest.Shard(new ShardId("test", "n/a", 0), SplitShardCountSummary.fromInt(0))),
            Map.of(),
            dataNodePlan,
            new String[] { "test" },
            IndicesOptions.STRICT_EXPAND_OPEN,
            false,
            false,
            randomBoolean()
        );

        DataNodeRequest copy = copyInstance(request, TransportVersion.current());
        UnmappedFieldsAttribute after = unmappedFieldsAttribute(copy.plan());
        assertThat(after, equalTo(before));
    }

    public void testIntoDataNodePlanRoundTripsAndPlansLocally() throws IOException {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());

        String query = "FROM test | KEEP emp_no | INTO dst";
        Configuration configuration = randomConfiguration(query, randomTables());
        Versioned<LogicalPlan> logicalPlan = parse(query);
        var physicalPlanOptimizer = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(configuration, logicalPlan.minimumVersion()));
        PhysicalPlan physicalPlan = physicalPlanOptimizer.optimize(new Mapper().map(logicalPlan));
        PhysicalPlan dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(
            EstimatesRowSize.estimateRowSize(0, physicalPlan),
            configuration
        ).v2();
        DataNodeRequest request = new DataNodeRequest(
            "into-session",
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong()),
            configuration,
            "",
            List.of(new DataNodeRequest.Shard(new ShardId("test", "n/a", 0), SplitShardCountSummary.fromInt(0))),
            Map.of(),
            dataNodePlan,
            new String[] { "test" },
            IndicesOptions.STRICT_EXPAND_OPEN,
            true, // runNodeLevelReduction
            true, // reductionLateMaterialization
            false // singleNodeOptimizations
        );
        DataNodeRequest received = copyInstance(request, TransportVersion.current());

        ReductionPlan reductionPlan = ComputeService.reductionPlan(
            PlannerSettings.DEFAULTS,
            EsqlFlags.DEFAULTS,
            received.configuration(),
            received.configuration().newFoldContext(),
            (ExchangeSinkExec) received.plan(),
            received.runNodeLevelReduction(),
            received.reductionLateMaterialization(),
            new PlanTimeProfile()
        );
        PhysicalPlan localPlan = PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            EsqlFlags.DEFAULTS,
            received.configuration(),
            received.configuration().newFoldContext(),
            reductionPlan.dataNodePlan(),
            EsqlTestUtils.TEST_SEARCH_STATS,
            new PlanTimeProfile()
        );
        List<IntoExec> intoExecs = localPlan.collect(IntoExec.class);
        assertThat(intoExecs, hasSize(1));
        assertThat(intoExecs.getFirst().mode(), equalTo(IntoExec.Mode.WRITE));
    }

    public void testRowIntoProducesNoDataNodePlanEvenAtOldestVersion() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());

        TransportVersion oldest = TransportVersion.minimumCompatible();
        var oldAnalyzer = analyzer().minimumTransportVersion(oldest).buildAnalyzer();
        String query = "ROW a = 1 | INTO dst";
        Configuration configuration = randomConfiguration(query, randomTables());
        LogicalPlan analyzed = oldAnalyzer.analyze(TEST_PARSER.parseQuery(query));
        LogicalPlan logicallyOptimized = new LogicalPlanOptimizer(logicalOptimizerContext(configuration, FoldContext.small(), oldest))
            .optimize(analyzed);
        PhysicalPlan physicalPlan = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(configuration, oldest)).optimize(
            new Mapper().map(new Versioned<>(logicallyOptimized, oldest))
        );
        PhysicalPlan dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(
            EstimatesRowSize.estimateRowSize(0, physicalPlan),
            configuration
        ).v2();
        assertThat(dataNodePlan, nullValue());
    }

    public void testSourcePruningConditionsRoundTripAndDropInDataNodeRequest() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(PrunableSource.ESQL_SOURCE_PRUNING_CONDITIONS);
        FieldAttribute attr = PruningConditionsTests.attr("k");
        List<Expression> conds = List.of(PruningConditionsTests.eqCond(attr, "v1"));
        EsRelation esRel = PruningConditionsTests.esRel(List.of(attr)).withPruningConditions(conds);
        ExternalRelation externalRel = PruningConditionsTests.extRel(List.of(attr)).withPruningConditions(conds);

        // a request for a snapshot never reaches a node that old
        DataNodeRequest template = withoutSnapshot(createTestInstance());
        for (PhysicalPlan plan : List.of(
            new FragmentExec(esRel),
            new FragmentExec(externalRel),
            new EsSourceExec(esRel),
            externalRel.toPhysicalExec()
        )) {
            DataNodeRequest request = new DataNodeRequest(
                template.sessionId(),
                template.queryId(),
                template.configuration(),
                template.clusterAlias(),
                template.shards(),
                template.aliasFilters(),
                plan,
                template.indices(),
                template.indicesOptions(),
                template.runNodeLevelReduction(),
                template.reductionLateMaterialization(),
                template.singleNodeOptimizations(),
                List.of(),
                template.requiredClusterStateVersion(),
                template.readerContextKeepAlive(),
                null
            );
            assertThat(extractPruning(copyInstance(request, TransportVersion.current())), equalTo(PruningConditions.of(conds)));
            assertThat(extractPruning(copyInstance(request, before)), equalTo(PruningConditions.EMPTY));
        }
    }

    private static PruningConditions extractPruning(DataNodeRequest request) {
        return (request.plan() instanceof FragmentExec frag ? (PrunableSource) frag.fragment() : (PrunableSource) request.plan())
            .pruningConditionsHolder();
    }

    private static UnmappedFieldsAttribute unmappedFieldsAttribute(PhysicalPlan plan) {
        List<UnmappedFieldsAttribute> attributes = new ArrayList<>();
        plan.forEachDown(
            FragmentExec.class,
            fragment -> fragment.fragment()
                .forEachDown(
                    EsRelation.class,
                    relation -> attributes.addAll(CollectionUtils.collect(relation.output(), UnmappedFieldsAttribute.class))
                )
        );
        return EsqlTestUtils.singleValue("expected one UnmappedFieldsAttribute in FragmentExec EsRelation output", attributes);
    }

    @Override
    protected DataNodeRequest mutateInstance(DataNodeRequest in) throws IOException {
        var sessionId = in.sessionId();
        var queryId = in.queryId();
        var configuration = in.configuration();
        var clusterAlias = in.clusterAlias();
        var shards = in.shards();
        var aliasFilters = in.aliasFilters();
        var plan = in.plan();
        var indices = in.indices();
        var indicesOptions = in.indicesOptions();
        var runNodeLevelReduction = in.runNodeLevelReduction();
        var reductionLateMaterialization = in.reductionLateMaterialization();
        var singleNodeOptimizations = in.singleNodeOptimizations();
        var requiredClusterStateVersion = in.requiredClusterStateVersion();
        var readerContextKeepAlive = in.readerContextKeepAlive();
        TaskId parentTask = in.getParentTask();

        switch (between(0, 14)) {
            case 0 -> sessionId = randomValueOtherThan(sessionId, () -> randomAlphaOfLength(20));
            case 1 -> configuration = randomValueOtherThan(configuration, () -> randomConfiguration());
            case 2 -> shards = randomValueOtherThan(
                shards,
                () -> randomList(
                    1,
                    10,
                    () -> new DataNodeRequest.Shard(
                        new ShardId("new-index-" + between(1, 10), "n/a", between(1, 10)),
                        SplitShardCountSummary.fromInt(randomIntBetween(0, 1024))
                    )
                )
            );
            case 3 -> {
                String newQuery = randomFrom("""
                    from test
                    | where round(emp_no) > 100
                    | eval c = salary
                    | stats x = avg(c)
                    """, """
                    from test
                    | sort last_name
                    | limit 10
                    | where round(emp_no) > 100
                    | eval c = first_name
                    | stats x = avg(salary)
                    """);
                var previousPlan = plan;
                plan = randomValueOtherThan(previousPlan, () -> mapAndMaybeOptimize(parse(newQuery)));
            }
            case 4 -> aliasFilters = aliasFilters.isEmpty()
                ? Map.of(new Index("concrete-index", "n/a"), AliasFilter.of(new TermQueryBuilder("id", "2"), "alias-2"))
                : Map.of();
            case 5 -> parentTask = new TaskId(
                randomValueOtherThan(parentTask.getNodeId(), () -> randomAlphaOfLength(10)),
                randomNonNegativeLong()
            );
            case 6 -> clusterAlias = randomValueOtherThan(clusterAlias, () -> randomAlphaOfLength(10));
            case 7 -> indices = randomArrayOtherThan(indices, () -> generateRandomStringArray(10, 10, false, false));
            case 8 -> indicesOptions = randomValueOtherThan(
                indicesOptions,
                () -> IndicesOptions.fromOptions(randomBoolean(), randomBoolean(), randomBoolean(), randomBoolean())
            );
            case 9 -> {
                runNodeLevelReduction = runNodeLevelReduction == false;
                reductionLateMaterialization = reductionLateMaterialization == false;
            }
            case 10 -> singleNodeOptimizations = singleNodeOptimizations == false;
            case 11 -> requiredClusterStateVersion = randomValueOtherThan(requiredClusterStateVersion, ESTestCase::randomNonNegativeLong);
            case 12 -> queryId = new TaskId(
                randomValueOtherThan(queryId.getNodeId(), () -> randomAlphaOfLength(10)),
                randomNonNegativeLong()
            );
            case 13 -> readerContextKeepAlive = randomValueOtherThan(
                readerContextKeepAlive,
                () -> randomBoolean() ? randomPositiveTimeValue() : null
            );
            case 14 -> {
                var previousShards = shards;
                shards = randomValueOtherThan(
                    previousShards,
                    () -> withReaders(previousShards, randomBoolean() ? () -> null : DataNodeRequestSerializationTests::randomReaderId)
                );
            }
            default -> throw new AssertionError("invalid value");
        }

        var request = new DataNodeRequest(
            sessionId,
            queryId,
            configuration,
            clusterAlias,
            shards,
            aliasFilters,
            plan,
            indices,
            indicesOptions,
            runNodeLevelReduction,
            reductionLateMaterialization,
            singleNodeOptimizations,
            List.of(),
            requiredClusterStateVersion,
            readerContextKeepAlive,
            null
        );
        request.setParentTask(parentTask);
        return request;
    }

    static Versioned<LogicalPlan> parse(String query) {
        return parse(query, UnmappedResolution.DEFAULT);
    }

    static Versioned<LogicalPlan> parse(String query, UnmappedResolution unmappedResolution) {
        var analyzer = analyzer().addIndex("test", "mapping-basic.json").unmappedResolution(unmappedResolution).buildAnalyzer();
        TransportVersion minimumVersion = analyzer.context().minimumVersion();
        var logicalOptimizer = new LogicalPlanOptimizer(logicalOptimizerContext(TEST_CFG, FoldContext.small(), minimumVersion));
        return new Versioned<>(logicalOptimizer.optimize(analyzer.analyze(TEST_PARSER.parseQuery(query))), minimumVersion);
    }

    static PhysicalPlan mapAndMaybeOptimize(Versioned<LogicalPlan> logicalPlan) {
        var physicalPlanOptimizer = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(TEST_CFG, logicalPlan.minimumVersion()));
        var mapper = new Mapper();
        var physical = mapper.map(logicalPlan);
        if (randomBoolean()) {
            physical = physicalPlanOptimizer.optimize(physical);
        }
        return physical;
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }
}
