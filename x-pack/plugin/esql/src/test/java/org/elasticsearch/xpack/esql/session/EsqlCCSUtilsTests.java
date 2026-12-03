/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.apache.lucene.index.CorruptIndexException;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFailure;
import org.elasticsearch.action.fieldcaps.RemoteDatasetNotSupportedException;
import org.elasticsearch.action.fieldcaps.RemoteResourceNotSupportedException;
import org.elasticsearch.action.fieldcaps.RemoteViewNotSupportedException;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.IndicesExpressionGrouper;
import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.license.internal.XPackLicenseStatus;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NoSeedNodeLeftException;
import org.elasticsearch.transport.NoSuchRemoteClusterException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.action.EsqlExecutionInfoTests.createEsqlExecutionInfo;
import static org.elasticsearch.xpack.esql.action.EsqlExecutionInfoTests.createEsqlExecutionInfoCluster;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.elasticsearch.xpack.esql.session.EsqlCCSUtils.initCrossClusterState;
import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomSerializableEsField;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;

public class EsqlCCSUtilsTests extends ESTestCase {

    private final String LOCAL_CLUSTER_ALIAS = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
    private final String REMOTE1_ALIAS = "remote1";
    private final String REMOTE2_ALIAS = "remote2";

    public void testCreateQualifiedLookupIndexExpressionFromAvailableClusters() {

        // no clusters marked as skipped
        assertIndexPattern(
            EsqlCCSUtils.createQualifiedLookupIndexExpressionFromAvailableClusters(
                Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS, REMOTE2_ALIAS),
                "lookup"
            ),
            containsInAnyOrder("lookup", REMOTE1_ALIAS + ":lookup", REMOTE2_ALIAS + ":lookup")
        );
        // one cluster marked as skipped
        assertIndexPattern(
            EsqlCCSUtils.createQualifiedLookupIndexExpressionFromAvailableClusters(Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS), "lookup"),
            containsInAnyOrder("lookup", REMOTE1_ALIAS + ":lookup")
        );
        // all remotes marked as skipped
        assertIndexPattern(
            EsqlCCSUtils.createQualifiedLookupIndexExpressionFromAvailableClusters(Set.of(LOCAL_CLUSTER_ALIAS), "lookup"),
            containsInAnyOrder("lookup")
        );
        // all remotes are skipped and no local
        assertIndexPattern(
            EsqlCCSUtils.createQualifiedLookupIndexExpressionFromAvailableClusters(Set.of(), "lookup"),
            containsInAnyOrder()
        );
    }

    public void testOnlyRunning() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
        executionInfo.swapCluster(
            LOCAL_CLUSTER_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
        );
        executionInfo.swapCluster(
            REMOTE1_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "", true, EsqlExecutionInfo.Cluster.Status.RUNNING)
        );
        executionInfo.swapCluster(
            REMOTE2_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(REMOTE2_ALIAS, "", true, EsqlExecutionInfo.Cluster.Status.SKIPPED)
        );
        assertThat(EsqlCCSUtils.onlyRunning(executionInfo, Set.of(LOCAL_CLUSTER_ALIAS)), equalTo(Set.of(LOCAL_CLUSTER_ALIAS)));
        assertThat(EsqlCCSUtils.onlyRunning(executionInfo, Set.of(REMOTE1_ALIAS)), equalTo(Set.of(REMOTE1_ALIAS)));
        assertThat(EsqlCCSUtils.onlyRunning(executionInfo, Set.of(REMOTE2_ALIAS)), equalTo(Set.of()));
        assertThat(
            EsqlCCSUtils.onlyRunning(executionInfo, Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS, REMOTE2_ALIAS)),
            equalTo(Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS))
        );
    }

    /**
     * The local (coordinating) cluster is always available and is never skip_unavailable, but it is only tracked as a running
     * cluster in the execution info when the query actually resolved a local index. A cross-cluster query whose lookup is scoped
     * to the local cluster - e.g. a ROW- or local-only sourced {@code LOOKUP JOIN} sitting next to a remote branch such as
     * {@code FROM cluster-a:logs-*, (ROW ... | LOOKUP JOIN lookup ON ...)} - therefore requests the local cluster even though it
     * is absent from the execution info. {@link EsqlCCSUtils#onlyRunning} must retain it so the lookup index is resolved locally
     * instead of against an empty cluster expression.
     */
    public void testOnlyRunningRetainsRequestedLocalClusterWhenNotTracked() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
        // Only a remote cluster is tracked; the local cluster is not registered at all (and thus is not a running cluster).
        executionInfo.swapCluster(
            REMOTE1_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "", true, EsqlExecutionInfo.Cluster.Status.RUNNING)
        );

        // The untracked local cluster is retained when requested.
        assertThat(EsqlCCSUtils.onlyRunning(executionInfo, Set.of(LOCAL_CLUSTER_ALIAS)), equalTo(Set.of(LOCAL_CLUSTER_ALIAS)));
        // It is retained alongside a running remote in a mixed scope.
        assertThat(
            EsqlCCSUtils.onlyRunning(executionInfo, Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS)),
            equalTo(Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS))
        );
        // It is not conjured up when it was not requested.
        assertThat(EsqlCCSUtils.onlyRunning(executionInfo, Set.of(REMOTE1_ALIAS)), equalTo(Set.of(REMOTE1_ALIAS)));
    }

    /**
     * The local cluster is retained even when it is tracked but not in a running state (e.g. marked skipped): a join on a local
     * source executes on the coordinator regardless, so its lookup index must still be resolved locally. Running/skipped
     * filtering continues to apply to remote clusters.
     */
    public void testOnlyRunningRetainsRequestedLocalClusterWhenSkipped() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
        executionInfo.swapCluster(
            LOCAL_CLUSTER_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "", false, EsqlExecutionInfo.Cluster.Status.SKIPPED)
        );
        executionInfo.swapCluster(
            REMOTE1_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "", true, EsqlExecutionInfo.Cluster.Status.SKIPPED)
        );

        // Local is kept despite being skipped, while the skipped remote is dropped.
        assertThat(
            EsqlCCSUtils.onlyRunning(executionInfo, Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS)),
            equalTo(Set.of(LOCAL_CLUSTER_ALIAS))
        );
    }

    private static void assertIndexPattern(String indexPattern, Matcher<Iterable<? extends String>> matcher) {
        assertThat(Set.of(Strings.splitStringByCommaToArray(indexPattern)), matcher);
    }

    public void testUpdateExecutionInfoWithUnavailableClusters() {

        // skip_unavailable=true clusters are unavailable, both marked as SKIPPED
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                LOCAL_CLUSTER_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", true, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1,mylogs2,logs*",
                    true,
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            var failure = new FieldCapabilitiesFailure(new String[] { "logs-a" }, new NoSeedNodeLeftException("unable to connect"));
            var unvailableClusters = Map.of(REMOTE1_ALIAS, List.of(failure), REMOTE2_ALIAS, List.of(failure));
            EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, unvailableClusters);

            assertThat(executionInfo.clusterAliases(), equalTo(Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS, REMOTE2_ALIAS)));
            assertNull(executionInfo.overallTook());

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getIndexExpression(), equalTo("*"));
            assertClusterStatusAndShardCounts(remote1Cluster, EsqlExecutionInfo.Cluster.Status.SKIPPED);

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getIndexExpression(), equalTo("mylogs1,mylogs2,logs*"));
            assertClusterStatusAndShardCounts(remote2Cluster, EsqlExecutionInfo.Cluster.Status.SKIPPED);
        }

        // skip_unavailable=false cluster is unavailable, throws Exception
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                LOCAL_CLUSTER_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", true, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1,mylogs2,logs*",
                    false,
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            var failure = new FieldCapabilitiesFailure(new String[] { "logs-a" }, new NoSeedNodeLeftException("unable to connect"));
            RemoteTransportException e = expectThrows(
                RemoteTransportException.class,
                () -> EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, Map.of(REMOTE2_ALIAS, List.of(failure)))
            );
            assertThat(e.status().getStatus(), equalTo(500));
            assertThat(
                e.getDetailedMessage(),
                containsString("Remote cluster [remote2] (with setting skip_unavailable=false) is not available")
            );
            assertThat(e.getCause().getMessage(), containsString("unable to connect"));
        }

        // all clusters available, no Clusters in ExecutionInfo should be modified
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                LOCAL_CLUSTER_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", true, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1,mylogs2,logs*",
                    false,
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, Map.of());

            assertThat(executionInfo.clusterAliases(), equalTo(Set.of(LOCAL_CLUSTER_ALIAS, REMOTE1_ALIAS, REMOTE2_ALIAS)));
            assertNull(executionInfo.overallTook());

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getIndexExpression(), equalTo("*"));
            assertClusterStatusAndShardCounts(remote1Cluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getIndexExpression(), equalTo("mylogs1,mylogs2,logs*"));
            assertClusterStatusAndShardCounts(remote2Cluster, EsqlExecutionInfo.Cluster.Status.RUNNING);
        }
    }

    public void testUpdateExecutionInfoWithClustersWithNoMatchingIndices() {

        // all clusters had matching indices from field-caps call, so no updates to EsqlExecutionInfo should happen
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                LOCAL_CLUSTER_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", randomBoolean(), EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1,mylogs2,logs*",
                    randomBoolean(),
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            EsIndex esIndex = EsIndexGenerator.esIndex(
                "logs*,remote1:*,remote2:mylogs1,remote2:mylogs2,remote2:logs*", // original user-provided index expression
                randomMapping(),
                Map.of(
                    // resolved indices from field-caps (all clusters represented)
                    "logs-a",
                    IndexMode.STANDARD,
                    "remote1:logs-a",
                    IndexMode.STANDARD,
                    "remote2:mylogs1",
                    IndexMode.STANDARD,
                    "remote2:mylogs2",
                    IndexMode.STANDARD,
                    "remote2:logs-b",
                    IndexMode.STANDARD
                )
            );

            IndexResolution indexResolution = IndexResolution.valid(esIndex, esIndex.concreteQualifiedIndices(), Map.of());

            EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(executionInfo, Set.of(indexResolution), Set.of(), false);

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getIndexExpression(), equalTo("*"));
            assertClusterStatusAndShardCounts(remote1Cluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getIndexExpression(), equalTo("mylogs1,mylogs2,logs*"));
            assertClusterStatusAndShardCounts(remote2Cluster, EsqlExecutionInfo.Cluster.Status.RUNNING);
        }

        // remote1 had no matching indices from field-caps call, it was not marked as unavailable, so it should be updated and
        // marked as SKIPPED with 0 total shards, 0 took time, etc.
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                LOCAL_CLUSTER_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", randomBoolean(), EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1,mylogs2,logs*",
                    randomBoolean(),
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            EsIndex esIndex = EsIndexGenerator.esIndex(
                "logs*,remote2:mylogs1,remote2:mylogs2,remote2:logs*",  // original user-provided index expression
                randomMapping(),
                Map.of(
                    // resolved indices from field-caps (none from remote1)
                    "logs-a",
                    IndexMode.STANDARD,
                    "remote2:mylogs1",
                    IndexMode.STANDARD,
                    "remote2:mylogs2",
                    IndexMode.STANDARD,
                    "remote2:logs-b",
                    IndexMode.STANDARD
                )
            );
            IndexResolution indexResolution = IndexResolution.valid(esIndex, esIndex.concreteQualifiedIndices(), Map.of());

            EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(executionInfo, Set.of(indexResolution), Set.of(), false);

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getIndexExpression(), equalTo("*"));
            assertThat(remote1Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL));
            assertThat(remote1Cluster.getTook().millis(), greaterThanOrEqualTo(0L));
            assertThat(remote1Cluster.getTotalShards(), equalTo(0));
            assertThat(remote1Cluster.getSuccessfulShards(), equalTo(0));
            assertThat(remote1Cluster.getSkippedShards(), equalTo(0));
            assertThat(remote1Cluster.getFailedShards(), equalTo(0));

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getIndexExpression(), equalTo("mylogs1,mylogs2,logs*"));
            assertClusterStatusAndShardCounts(remote2Cluster, EsqlExecutionInfo.Cluster.Status.RUNNING);
        }

        // No remotes had matching indices from field-caps call: 1) remote1 because it was unavailable, 2) remote2 was available,
        // but had no matching indices and since no concrete indices were requested, no VerificationException is thrown and is just
        // marked as SKIPPED
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                LOCAL_CLUSTER_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", randomBoolean(), EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1*,mylogs2*,logs*",
                    randomBoolean(),
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            EsIndex esIndex = EsIndexGenerator.esIndex(
                "logs*,remote2:mylogs1*,remote2:mylogs2*,remote2:logs*", // original user-provided index expression
                randomMapping(),
                Map.of("logs-a", IndexMode.STANDARD) // resolved indices from field-caps (none from either remote)
            );
            // remote1 is unavailable
            var failure = new FieldCapabilitiesFailure(new String[] { "logs-a" }, new NoSeedNodeLeftException("unable to connect"));
            var failures = Map.of(REMOTE1_ALIAS, List.of(failure));
            IndexResolution indexResolution = IndexResolution.valid(esIndex, esIndex.concreteQualifiedIndices(), failures);

            EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(executionInfo, Set.of(indexResolution), Set.of(), false);

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getIndexExpression(), equalTo("*"));
            // since remote1 is in the failures Map (passed to IndexResolution.valid),
            assertThat(remote1Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getIndexExpression(), equalTo("mylogs1*,mylogs2*,logs*"));
            assertThat(remote2Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL));
            assertThat(remote2Cluster.getTook().millis(), greaterThanOrEqualTo(0L));
            assertThat(remote2Cluster.getTotalShards(), equalTo(0));
            assertThat(remote2Cluster.getSuccessfulShards(), equalTo(0));
            assertThat(remote2Cluster.getSkippedShards(), equalTo(0));
            assertThat(remote2Cluster.getFailedShards(), equalTo(0));
        }

        // No remotes had matching indices from field-caps call: 1) remote1 because it was unavailable, 2) remote2 was available,
        // but had no matching indices. remote2 is set to skipped since it has skip_unavailable by default.
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(LOCAL_CLUSTER_ALIAS, (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*"));
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", randomBoolean(), EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1,mylogs2*",
                    randomBoolean(),
                    EsqlExecutionInfo.Cluster.Status.RUNNING
                )
            );

            EsIndex esIndex = EsIndexGenerator.esIndex(
                "logs*,remote2:mylogs1,remote2:mylogs2*,remote1:logs*",  // original user-provided index expression
                randomMapping(),
                Map.of("logs-a", IndexMode.STANDARD)  // resolved indices from field-caps (none from either remote)
            );

            var failure = new FieldCapabilitiesFailure(new String[] { "logs-a" }, new NoSeedNodeLeftException("unable to connect"));
            var failures = Map.of(REMOTE1_ALIAS, List.of(failure));
            IndexResolution indexResolution = IndexResolution.valid(esIndex, esIndex.concreteQualifiedIndices(), failures);
            EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(executionInfo, Set.of(indexResolution), Set.of(), false);

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            // skipped since remote1 is in the failures Map
            assertThat(remote1Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));
            assertThat(remote2Cluster.getTook().millis(), greaterThanOrEqualTo(0L));
            assertThat(remote2Cluster.getTotalShards(), equalTo(0));
            assertThat(remote2Cluster.getSuccessfulShards(), equalTo(0));
            assertThat(remote2Cluster.getSkippedShards(), equalTo(0));
            assertThat(remote2Cluster.getFailedShards(), equalTo(0));
            assertThat(remote2Cluster.getFailures(), hasSize(1));
            assertThat(
                remote2Cluster.getFailures().getFirst().reason(),
                containsString("Unknown index [remote2:mylogs1,remote2:mylogs2*]")
            );
        }

        // test where remote2 is already marked as SKIPPED so no modifications or exceptions should be thrown
        // (the EsqlSessionCCSUtils.updateExecutionInfoWithUnavailableClusters() method handles that case not the one tested here)
        {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(LOCAL_CLUSTER_ALIAS, (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*"));
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", randomBoolean(), EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            // remote2 is already marked as SKIPPED (simulating failed enrich policy lookup due to unavailable cluster)
            executionInfo.swapCluster(
                REMOTE2_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(
                    REMOTE2_ALIAS,
                    "mylogs1*,mylogs2*,logs*",
                    randomBoolean(),
                    EsqlExecutionInfo.Cluster.Status.SKIPPED
                )
            );

            EsIndex esIndex = EsIndexGenerator.esIndex(
                "logs*,remote2:mylogs1,remote2:mylogs2,remote2:logs*",  // original user-provided index expression
                randomMapping(),
                Map.of("logs-a", IndexMode.STANDARD)  // resolved indices from field-caps (none from either remote)
            );

            // remote1 is unavailable
            var failure = new FieldCapabilitiesFailure(new String[] { "logs-a" }, new NoSeedNodeLeftException("unable to connect"));
            var failures = Map.of(REMOTE1_ALIAS, List.of(failure));
            IndexResolution indexResolution = IndexResolution.valid(esIndex, esIndex.concreteQualifiedIndices(), failures);

            EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(executionInfo, Set.of(indexResolution), Set.of(), false);

            EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(LOCAL_CLUSTER_ALIAS);
            assertThat(localCluster.getIndexExpression(), equalTo("logs*"));
            assertClusterStatusAndShardCounts(localCluster, EsqlExecutionInfo.Cluster.Status.RUNNING);

            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getIndexExpression(), equalTo("*"));
            // skipped since remote1 is in the failures Map
            assertThat(remote1Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));

            EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
            assertThat(remote2Cluster.getIndexExpression(), equalTo("mylogs1*,mylogs2*,logs*"));
            assertThat(remote2Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));
        }
    }

    public void testNoMatchingIndicesPrefersFieldCapsFailureOverAnotherResolutionsEmptyFailures() {
        for (boolean failureFirst : List.of(true, false)) {
            EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
            executionInfo.swapCluster(
                REMOTE1_ALIAS,
                (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", true, EsqlExecutionInfo.Cluster.Status.RUNNING)
            );
            EsIndex localOnly = EsIndexGenerator.esIndex("logs*", randomMapping(), Map.of("logs-a", IndexMode.STANDARD));
            IndexResolution withoutFailure = IndexResolution.valid(localOnly, localOnly.concreteQualifiedIndices(), Map.of());
            EsIndex remotePattern = EsIndexGenerator.esIndex("*:logs*", randomMapping(), Map.of("logs-a", IndexMode.STANDARD));
            var failure = new FieldCapabilitiesFailure(new String[] { "*:logs*" }, new NoSeedNodeLeftException("unable to connect"));
            IndexResolution withFailure = IndexResolution.valid(
                remotePattern,
                remotePattern.concreteQualifiedIndices(),
                Map.of(REMOTE1_ALIAS, List.of(failure))
            );
            List<IndexResolution> resolutions = failureFirst ? List.of(withFailure, withoutFailure) : List.of(withoutFailure, withFailure);
            EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(executionInfo, resolutions, Set.of(), false);
            EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
            assertThat(remote1Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));
            assertThat(remote1Cluster.getFailures(), hasSize(1));
            assertThat(remote1Cluster.getFailures().getFirst().reason(), containsString("unable to connect"));
        }
    }

    public void testDetermineUnavailableRemoteClusters() {
        // two clusters, both "remote unavailable" type exceptions
        {
            List<FieldCapabilitiesFailure> failures = new ArrayList<>();
            failures.add(new FieldCapabilitiesFailure(new String[] { "remote2:mylogs1" }, new NoSuchRemoteClusterException("remote2")));
            failures.add(
                new FieldCapabilitiesFailure(
                    new String[] { "remote1:foo", "remote1:bar" },
                    new IllegalStateException("Unable to open any connections")
                )
            );

            Map<String, FieldCapabilitiesFailure> unavailableClusters = EsqlCCSUtils.determineUnavailableRemoteClusters(
                EsqlCCSUtils.groupFailuresPerCluster(failures)
            );
            assertThat(unavailableClusters.keySet(), equalTo(Set.of("remote1", "remote2")));
        }

        // one cluster with "remote unavailable" with two failures
        {
            List<FieldCapabilitiesFailure> failures = new ArrayList<>();
            failures.add(new FieldCapabilitiesFailure(new String[] { "remote2:mylogs1" }, new NoSuchRemoteClusterException("remote2")));
            failures.add(new FieldCapabilitiesFailure(new String[] { "remote2:mylogs1" }, new NoSeedNodeLeftException("no seed node")));

            var groupedFailures = EsqlCCSUtils.groupFailuresPerCluster(failures);
            Map<String, FieldCapabilitiesFailure> unavailableClusters = EsqlCCSUtils.determineUnavailableRemoteClusters(groupedFailures);
            assertThat(unavailableClusters.keySet(), equalTo(Set.of("remote2")));
        }

        // two clusters, one "remote unavailable" type exceptions and one with another type
        {
            List<FieldCapabilitiesFailure> failures = new ArrayList<>();
            failures.add(new FieldCapabilitiesFailure(new String[] { "remote1:mylogs1" }, new CorruptIndexException("foo", "bar")));
            failures.add(
                new FieldCapabilitiesFailure(
                    new String[] { "remote2:foo", "remote2:bar" },
                    new IllegalStateException("Unable to open any connections")
                )
            );
            var groupedFailures = EsqlCCSUtils.groupFailuresPerCluster(failures);
            Map<String, FieldCapabilitiesFailure> unavailableClusters = EsqlCCSUtils.determineUnavailableRemoteClusters(groupedFailures);
            assertThat(unavailableClusters.keySet(), equalTo(Set.of("remote2")));
        }

        // one cluster1 with exception not known to indicate "remote unavailable"
        {
            List<FieldCapabilitiesFailure> failures = new ArrayList<>();
            failures.add(new FieldCapabilitiesFailure(new String[] { "remote1:mylogs1" }, new RuntimeException("foo")));
            var groupedFailures = EsqlCCSUtils.groupFailuresPerCluster(failures);
            Map<String, FieldCapabilitiesFailure> unavailableClusters = EsqlCCSUtils.determineUnavailableRemoteClusters(groupedFailures);
            assertThat(unavailableClusters.keySet(), equalTo(Set.of()));
        }

        // empty failures list
        {
            List<FieldCapabilitiesFailure> failures = new ArrayList<>();
            var groupedFailures = EsqlCCSUtils.groupFailuresPerCluster(failures);
            Map<String, FieldCapabilitiesFailure> unavailableClusters = EsqlCCSUtils.determineUnavailableRemoteClusters(groupedFailures);
            assertThat(unavailableClusters.keySet(), equalTo(Set.of()));
        }
    }

    public void testCheckForRemoteResourceErrorsWithViews() {
        {
            var viewEx = new RemoteViewNotSupportedException(List.of("r1:v"));
            var wrapped = new RemoteTransportException("test failure", viewEx);
            List<FieldCapabilitiesFailure> failures = List.of(new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, wrapped));
            var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
            expectThrows(
                RemoteResourceNotSupportedException.class,
                containsString(
                    "ES|QL queries with remote views are not supported. Matched [r1:v]."
                        + " Remove them from the query pattern or exclude them with [r1:-v] if matched by a wildcard."
                ),
                () -> EsqlCCSUtils.checkForRemoteResourceErrors(grouped)
            );
        }
        {
            var viewEx1 = new RemoteViewNotSupportedException(List.of("r1:v1"));
            var viewEx2 = new RemoteViewNotSupportedException(List.of("r2:v2"));
            var wrapped1 = new RemoteTransportException("test failure", viewEx1);
            var wrapped2 = new RemoteTransportException("test failure", viewEx2);
            List<FieldCapabilitiesFailure> failures = List.of(
                new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, wrapped1),
                new FieldCapabilitiesFailure(new String[] { "r2:logs-*" }, wrapped2)
            );
            var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
            RemoteResourceNotSupportedException ex = expectThrows(
                RemoteResourceNotSupportedException.class,
                () -> EsqlCCSUtils.checkForRemoteResourceErrors(grouped)
            );
            assertThat(ex.getMessage(), containsString("ES|QL queries with remote views are not supported."));
            assertThat(ex.getMetadata("es.esql.view.names"), containsInAnyOrder("r1:v1", "r2:v2"));
        }
        {
            List<FieldCapabilitiesFailure> failures = List.of(
                new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, new RuntimeException("some other error"))
            );
            var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
            EsqlCCSUtils.checkForRemoteResourceErrors(grouped);
        }
        {
            EsqlCCSUtils.checkForRemoteResourceErrors(Map.of());
        }
    }

    public void testCheckForRemoteResourceErrorsWithDatasets() {
        {
            var datasetEx = new RemoteDatasetNotSupportedException(List.of("r1:d"));
            var wrapped = new RemoteTransportException("test failure", datasetEx);
            List<FieldCapabilitiesFailure> failures = List.of(new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, wrapped));
            var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
            expectThrows(
                RemoteResourceNotSupportedException.class,
                containsString(
                    "ES|QL queries with remote datasets are not supported. Matched [r1:d]."
                        + " Remove them from the query pattern or exclude them with [r1:-d] if matched by a wildcard."
                ),
                () -> EsqlCCSUtils.checkForRemoteResourceErrors(grouped)
            );
        }
        {
            var datasetEx1 = new RemoteDatasetNotSupportedException(List.of("r1:d1"));
            var datasetEx2 = new RemoteDatasetNotSupportedException(List.of("r2:d2"));
            var wrapped1 = new RemoteTransportException("test failure", datasetEx1);
            var wrapped2 = new RemoteTransportException("test failure", datasetEx2);
            List<FieldCapabilitiesFailure> failures = List.of(
                new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, wrapped1),
                new FieldCapabilitiesFailure(new String[] { "r2:logs-*" }, wrapped2)
            );
            var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
            RemoteResourceNotSupportedException ex = expectThrows(
                RemoteResourceNotSupportedException.class,
                () -> EsqlCCSUtils.checkForRemoteResourceErrors(grouped)
            );
            assertThat(ex.getMessage(), containsString("ES|QL queries with remote datasets are not supported."));
            assertThat(ex.getMetadata("es.esql.dataset.names"), containsInAnyOrder("r1:d1", "r2:d2"));
        }
        {
            List<FieldCapabilitiesFailure> failures = List.of(
                new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, new RuntimeException("some other error"))
            );
            var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
            EsqlCCSUtils.checkForRemoteResourceErrors(grouped);
        }
        {
            EsqlCCSUtils.checkForRemoteResourceErrors(Map.of());
        }
    }

    public void testCheckForRemoteResourceErrorsReportsViewsAndDatasetsTogether() {
        // A query that matches a remote view on one cluster and a remote dataset on another must surface BOTH in a
        // single response rather than whichever kind was checked first.
        var viewEx = new RemoteViewNotSupportedException(List.of("r1:v"));
        var datasetEx = new RemoteDatasetNotSupportedException(List.of("r2:d"));
        List<FieldCapabilitiesFailure> failures = List.of(
            new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, new RemoteTransportException("test failure", viewEx)),
            new FieldCapabilitiesFailure(new String[] { "r2:logs-*" }, new RemoteTransportException("test failure", datasetEx))
        );
        var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
        RemoteResourceNotSupportedException ex = expectThrows(
            RemoteResourceNotSupportedException.class,
            () -> EsqlCCSUtils.checkForRemoteResourceErrors(grouped)
        );
        assertThat(
            ex.getMessage(),
            equalTo(
                "ES|QL queries with remote views and datasets are not supported. Matched views [r1:v], datasets [r2:d]."
                    + " Remove them from the query pattern or exclude them with [r1:-v,r2:-d] if matched by a wildcard."
            )
        );
        assertThat(ex.getMetadata("es.esql.view.names"), containsInAnyOrder("r1:v"));
        assertThat(ex.getMetadata("es.esql.dataset.names"), containsInAnyOrder("r2:d"));
    }

    public void testCheckForRemoteResourceErrorsCollectsFromAnAlreadyCombinedRemote() {
        // A single remote that hosts both kinds combines them into RemoteResourceNotSupportedException before it reaches
        // the coordinator; the coordinator must collect both kinds from that combined shape, not just the per-kind ones.
        var combined = new RemoteResourceNotSupportedException(List.of("r1:v"), List.of("r1:d"));
        List<FieldCapabilitiesFailure> failures = List.of(
            new FieldCapabilitiesFailure(new String[] { "r1:logs-*" }, new RemoteTransportException("test failure", combined))
        );
        var grouped = EsqlCCSUtils.groupFailuresPerCluster(failures);
        RemoteResourceNotSupportedException ex = expectThrows(
            RemoteResourceNotSupportedException.class,
            () -> EsqlCCSUtils.checkForRemoteResourceErrors(grouped)
        );
        assertThat(ex.getMetadata("es.esql.view.names"), containsInAnyOrder("r1:v"));
        assertThat(ex.getMetadata("es.esql.dataset.names"), containsInAnyOrder("r1:d"));
    }

    public void testUpdateExecutionInfoAtEndOfPlanning() {
        String REMOTE1_ALIAS = "remote1";
        String REMOTE2_ALIAS = "remote2";
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
        executionInfo.queryProfile().planning().start();
        executionInfo.swapCluster(
            LOCAL_CLUSTER_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(LOCAL_CLUSTER_ALIAS, "logs*", false, EsqlExecutionInfo.Cluster.Status.RUNNING)
        );
        executionInfo.swapCluster(
            REMOTE1_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(REMOTE1_ALIAS, "*", true, EsqlExecutionInfo.Cluster.Status.SKIPPED)
        );
        executionInfo.swapCluster(
            REMOTE2_ALIAS,
            (k, v) -> createEsqlExecutionInfoCluster(
                REMOTE2_ALIAS,
                "mylogs1,mylogs2,logs*",
                false,
                EsqlExecutionInfo.Cluster.Status.RUNNING
            )
        );
        assertNull(executionInfo.queryProfile().planning().timeTook());
        assertNull(executionInfo.overallTook());

        safeSleep(1);

        EsqlCCSUtils.updateExecutionInfoAtEndOfPlanning(executionInfo);

        assertThat(executionInfo.queryProfile().planning().timeTook().millis(), greaterThanOrEqualTo(0L));
        assertNull(executionInfo.overallTook());

        // only remote1 should be altered, since it is the only one marked as SKIPPED when passed into updateExecutionInfoAtEndOfPlanning
        EsqlExecutionInfo.Cluster localCluster = executionInfo.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
        assertThat(localCluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.RUNNING));
        assertNull(localCluster.getTotalShards());
        assertNull(localCluster.getTook());

        EsqlExecutionInfo.Cluster remote1Cluster = executionInfo.getCluster(REMOTE1_ALIAS);
        assertThat(remote1Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));
        assertThat(remote1Cluster.getTotalShards(), equalTo(0));
        assertThat(remote1Cluster.getSuccessfulShards(), equalTo(0));
        assertThat(remote1Cluster.getSkippedShards(), equalTo(0));
        assertThat(remote1Cluster.getFailedShards(), equalTo(0));
        assertThat(remote1Cluster.getTook().millis(), greaterThanOrEqualTo(0L));
        assertThat(remote1Cluster.getTook().millis(), equalTo(executionInfo.queryProfile().planning().timeTook().millis()));

        EsqlExecutionInfo.Cluster remote2Cluster = executionInfo.getCluster(REMOTE2_ALIAS);
        assertThat(remote2Cluster.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.RUNNING));
        assertNull(remote2Cluster.getTotalShards());
        assertNull(remote2Cluster.getTook());
    }

    private void assertClusterStatusAndShardCounts(EsqlExecutionInfo.Cluster cluster, EsqlExecutionInfo.Cluster.Status status) {
        assertThat(cluster.getStatus(), equalTo(status));
        if (cluster.getTook() != null) {
            // It is also ok if it's null in some tests
            assertThat(cluster.getTook().millis(), greaterThanOrEqualTo(0L));
        }
        if (status == EsqlExecutionInfo.Cluster.Status.RUNNING) {
            assertNull(cluster.getTotalShards());
            assertNull(cluster.getSuccessfulShards());
            assertNull(cluster.getSkippedShards());
            assertNull(cluster.getFailedShards());
        } else if (status == EsqlExecutionInfo.Cluster.Status.SKIPPED) {
            assertThat(cluster.getTotalShards(), equalTo(0));
            assertThat(cluster.getSuccessfulShards(), equalTo(0));
            assertThat(cluster.getSkippedShards(), equalTo(0));
            assertThat(cluster.getFailedShards(), equalTo(0));
        } else if (status == EsqlExecutionInfo.Cluster.Status.PARTIAL) {
            assertThat(cluster.getTotalShards(), equalTo(0));
            assertThat(cluster.getSuccessfulShards(), equalTo(0));
            assertThat(cluster.getSkippedShards(), equalTo(0));
            assertThat(cluster.getFailedShards(), equalTo(0));
        } else {
            fail("Unexpected status: " + status);
        }
    }

    private static Map<String, EsField> randomMapping() {
        int size = between(0, 10);
        Map<String, EsField> result = new HashMap<>(size);
        while (result.size() < size) {
            result.put(randomAlphaOfLength(5), randomSerializableEsField(1));
        }
        return result;
    }

    private EsqlExecutionInfo randomExecutionInfo(Predicate<String> skipOnPlanTimeFailurePredicate) {
        boolean includeCcsMetadata = randomBoolean();
        return new EsqlExecutionInfo(
            skipOnPlanTimeFailurePredicate,
            includeCcsMetadata ? EsqlExecutionInfo.IncludeExecutionMetadata.CCS_ONLY : EsqlExecutionInfo.IncludeExecutionMetadata.NEVER
        );
    }

    public void testReturnSuccessWithEmptyResult() {
        String remote3Alias = "remote3";
        NoClustersToSearchException noClustersException = new NoClustersToSearchException();
        Predicate<String> skipUnPredicate = s -> {
            if (s.equals(REMOTE2_ALIAS) || s.equals("remote3")) {
                return true;
            }
            return false;
        };

        EsqlExecutionInfo.Cluster localCluster = createEsqlExecutionInfoCluster(
            LOCAL_CLUSTER_ALIAS,
            "logs*",
            false,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );
        EsqlExecutionInfo.Cluster remote1 = createEsqlExecutionInfoCluster(
            REMOTE1_ALIAS,
            "logs*",
            false,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );
        EsqlExecutionInfo.Cluster remote2 = createEsqlExecutionInfoCluster(
            REMOTE2_ALIAS,
            "logs*",
            true,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );
        EsqlExecutionInfo.Cluster remote3 = createEsqlExecutionInfoCluster(
            remote3Alias,
            "logs*",
            true,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );

        // not a cross-cluster cluster search, so do not return empty result
        {
            EsqlExecutionInfo executionInfo = randomExecutionInfo(skipUnPredicate);
            executionInfo.swapCluster(LOCAL_CLUSTER_ALIAS, (k, v) -> localCluster);
            assertFalse(EsqlCCSUtils.returnSuccessWithEmptyResult(executionInfo, noClustersException));
        }

        // local cluster is present, so do not return empty result
        {
            EsqlExecutionInfo executionInfo = randomExecutionInfo(skipUnPredicate);
            executionInfo.swapCluster(LOCAL_CLUSTER_ALIAS, (k, v) -> localCluster);
            executionInfo.swapCluster(REMOTE1_ALIAS, (k, v) -> remote1);
            // TODO: this logic will be added in the follow-on PR that handles missing indices
            // assertFalse(EsqlSessionCCSUtils.returnSuccessWithEmptyResult(executionInfo, noClustersException));
        }

        // remote-only, one cluster is skip_unavailable=false, so do not return empty result
        {
            EsqlExecutionInfo executionInfo = randomExecutionInfo(skipUnPredicate);
            executionInfo.swapCluster(REMOTE1_ALIAS, (k, v) -> remote1);
            executionInfo.swapCluster(REMOTE2_ALIAS, (k, v) -> remote2);
            assertFalse(EsqlCCSUtils.returnSuccessWithEmptyResult(executionInfo, noClustersException));
        }

        // remote-only, all clusters are skip_unavailable=true, so should return empty result with
        // NoSuchClustersException or "remote unavailable" type exception
        {
            EsqlExecutionInfo executionInfo = randomExecutionInfo(skipUnPredicate);
            executionInfo.swapCluster(REMOTE2_ALIAS, (k, v) -> remote2);
            executionInfo.swapCluster(remote3Alias, (k, v) -> remote3);
            Exception e = randomFrom(
                new NoSuchRemoteClusterException("foo"),
                noClustersException,
                new NoSeedNodeLeftException("foo"),
                new IllegalStateException("unknown host")
            );
            assertTrue(EsqlCCSUtils.returnSuccessWithEmptyResult(executionInfo, e));
        }

        // remote-only, all clusters are skip_unavailable=true, but exception is not "remote unavailable" so return false
        // Note: this functionality may change in follow-on PRs, so remove this test in that case
        {
            EsqlExecutionInfo executionInfo = randomExecutionInfo(skipUnPredicate);
            executionInfo.swapCluster(REMOTE2_ALIAS, (k, v) -> remote2);
            executionInfo.swapCluster(remote3Alias, (k, v) -> remote3);
            assertFalse(EsqlCCSUtils.returnSuccessWithEmptyResult(executionInfo, new NullPointerException()));
        }
    }

    public void testUpdateExecutionInfoToReturnEmptyResult() {
        String REMOTE1_ALIAS = "remote1";
        String REMOTE2_ALIAS = "remote2";
        String remote3Alias = "remote3";
        ConnectTransportException transportEx = new ConnectTransportException(null, "foo");
        Predicate<String> skipUnPredicate = s -> {
            if (s.startsWith("remote")) {
                return true;
            }
            return false;
        };

        EsqlExecutionInfo.Cluster localCluster = createEsqlExecutionInfoCluster(
            LOCAL_CLUSTER_ALIAS,
            "logs*",
            false,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );
        EsqlExecutionInfo.Cluster remote1 = createEsqlExecutionInfoCluster(
            REMOTE1_ALIAS,
            "logs*",
            true,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );
        EsqlExecutionInfo.Cluster remote2 = createEsqlExecutionInfoCluster(
            REMOTE2_ALIAS,
            "logs*",
            true,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );
        EsqlExecutionInfo.Cluster remote3 = createEsqlExecutionInfoCluster(
            remote3Alias,
            "logs*",
            true,
            EsqlExecutionInfo.Cluster.Status.RUNNING
        );

        EsqlExecutionInfo executionInfo = randomExecutionInfo(skipUnPredicate);
        executionInfo.swapCluster(localCluster.getClusterAlias(), (k, v) -> localCluster);
        executionInfo.swapCluster(remote1.getClusterAlias(), (k, v) -> remote1);
        executionInfo.swapCluster(remote2.getClusterAlias(), (k, v) -> remote2);
        executionInfo.swapCluster(remote3.getClusterAlias(), (k, v) -> remote3);

        assertNull(executionInfo.overallTook());

        EsqlCCSUtils.updateExecutionInfoToReturnEmptyResult(executionInfo, transportEx);

        assertNotNull(executionInfo.overallTook());
        assertThat(executionInfo.getCluster(LOCAL_CLUSTER_ALIAS).getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL));
        assertThat(executionInfo.getCluster(LOCAL_CLUSTER_ALIAS).getFailures().size(), equalTo(0));

        for (String remoteAlias : Set.of(REMOTE1_ALIAS, REMOTE2_ALIAS, remote3Alias)) {
            assertThat(executionInfo.getCluster(remoteAlias).getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SKIPPED));
            List<ShardSearchFailure> remoteFailures = executionInfo.getCluster(remoteAlias).getFailures();
            assertThat(remoteFailures.size(), equalTo(1));
            assertThat(remoteFailures.get(0).reason(), containsString("unable to connect to remote cluster"));
        }
    }

    public void testCanAllowPartial() {
        assertTrue(EsqlCCSUtils.canAllowPartial(new RuntimeException("boom")));
        assertFalse(EsqlCCSUtils.canAllowPartial(new IndexNotFoundException("idx")));
        assertFalse(EsqlCCSUtils.canAllowPartial(new ElasticsearchSecurityException("nope")));
        assertFalse(EsqlCCSUtils.canAllowPartial(new TaskCancelledException("by user request")));
        assertFalse(EsqlCCSUtils.canAllowPartial(new RemoteTransportException("remote", new TaskCancelledException("by user request"))));
    }

    public void testConcreteIndexRequested() {
        assertThat(EsqlCCSUtils.concreteIndexRequested("logs*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("mylogs1,mylogs2,logs*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("x*,logs"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("logs,metrics"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("*"), equalTo(false));
    }

    public void testConcreteIndexRequestedWithExclusions() {
        // an exclusion removes names, it never requests one
        assertThat(EsqlCCSUtils.concreteIndexRequested("logs*,-logs-old"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("-logs"), equalTo(false));
        // a concrete inclusion cancelled by a later exclusion is no longer requested
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-1,-index-1"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("view-1,-view-1"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-1,-index*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-*,-*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:index-1,remote:-index-1"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:index-1,remote:-index*"), equalTo(false));
        // concrete inclusions that survive the exclusions are still requested
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-1,index-2,-index-2"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-1,-i-do-not-exist"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-1,-index-2*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:index-1,-index-1"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:index-1,other:-index-1"), equalTo(true));
        // an exclusion only cancels inclusions that precede it
        assertThat(EsqlCCSUtils.concreteIndexRequested("-index-1,index-1"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("index-1,-index-1,index-1"), equalTo(true));
    }

    public void testConcreteIndexRequestedWithExclusionsAndSelectors() {
        // no selector and ::data name the same component
        assertThat(EsqlCCSUtils.concreteIndexRequested("ds,-ds::data"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("ds::data,-ds"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("ds::failures,-ds::failures"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("ds::failures,-ds*::failures"), equalTo(false));
        // an exclusion only removes its own component, and a wildcard never matches the selector text
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing::failures,-missing"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing::failures,-missing*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing::failures,-*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing,-missing::failures"), equalTo(true));
    }

    public void testConcreteIndexRequestedWithExclusionsAndClusters() {
        // an unqualified exclusion is local, it never removes a remote name
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:missing,-*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:missing,-missing"), equalTo(true));
        // a qualified exclusion only removes names on the clusters it is qualified with
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing,remote:-missing"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing,remote:-*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:missing,remote:-*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:missing,rem*:-missing"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:missing,-remote:missing"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing,remote:missing,-missing"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing,remote:missing,-missing,remote:-missing"), equalTo(false));
    }

    /**
     * A wildcard only reaches hidden indices when it starts with a dot, as in index resolution, so {@code -*} does not
     * cancel {@code .hidden}. An exact exclusion always does.
     */
    public void testConcreteIndexRequestedWithHiddenIndices() {
        assertThat(EsqlCCSUtils.concreteIndexRequested(".hidden,-*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested(".hidden-index-1,-*-index-1"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested(".hidden,-hid*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:.hidden,remote:-*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested(".hidden,-.*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested(".hidden-index-1,-.hidden-*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested(".hidden,-.hidden"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("remote:.hidden,remote:-.*"), equalTo(false));
        // only the hidden name survives the wildcard, the visible one is cancelled by it
        assertThat(EsqlCCSUtils.concreteIndexRequested("visible,.hidden,-*"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("visible,.hidden,-*,-.hidden"), equalTo(false));
    }

    public void testConcreteIndexRequestedWithManyExclusions() {
        int count = between(100, 2000);
        List<String> parts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            parts.add("missing-" + i);
        }
        for (int i = 0; i < count; i++) {
            parts.add("-other-" + i + "*");
        }
        assertThat(EsqlCCSUtils.concreteIndexRequested(String.join(",", parts)), equalTo(true));
        parts.add("-missing-*");
        assertThat(EsqlCCSUtils.concreteIndexRequested(String.join(",", parts)), equalTo(false));
    }

    /**
     * Exclusions are matched one at a time, so several complex wildcards cannot make the union automaton too complex to
     * determinize, with or without concrete names for them to match.
     */
    public void testConcreteIndexRequestedWithComplexWildcardExclusions() {
        String complex = "-*a*b*c*d*e*f*g*h*,-*h*g*f*e*d*c*b*a*,-*b*a*d*c*f*e*h*g*,-*c*d*a*b*g*h*e*f*";
        assertThat(EsqlCCSUtils.concreteIndexRequested("logs*," + complex), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("missing," + complex), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("abcdefgh," + complex), equalTo(false));
    }

    /**
     * Alternating names and exclusions of other names must stay linear in the length of the pattern.
     */
    public void testConcreteIndexRequestedWithAlternatingNamesAndExclusionsIsLinear() {
        int count = 200_000;
        StringBuilder expression = new StringBuilder();
        for (int i = 0; i < count; i++) {
            expression.append("a").append(i).append(",-z,");
        }
        expression.append("-a0");
        // a quadratic implementation would take minutes here and hit the test timeout
        assertThat(EsqlCCSUtils.concreteIndexRequested(expression.toString()), equalTo(true));
    }

    public void testConcreteIndexRequestedPerPattern() {
        // exclusions apply within their own pattern only
        assertThat(EsqlCCSUtils.concreteIndexRequested(List.of("missing", "zzz*,-missing")), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested(List.of("missing,-missing", "zzz*")), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested(List.of()), equalTo(false));
    }

    /**
     * Two source patterns on the same cluster, say {@code FROM missing, v} where view {@code v} is
     * {@code FROM zzz*,-missing}. The view's exclusion must not cancel the outer {@code missing}.
     */
    public void testUpdateExecutionInfoWithClustersWithNoMatchingIndicesKeepsPatternsApart() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(true);
        executionInfo.initCluster(LOCAL_CLUSTER_ALIAS, EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION, "missing");
        executionInfo.initCluster(LOCAL_CLUSTER_ALIAS, EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION, "zzz*,-missing");
        assertThat(executionInfo.getCluster(LOCAL_CLUSTER_ALIAS).getIndexExpression(), equalTo("missing,zzz*,-missing"));

        VerificationException e = expectThrows(
            VerificationException.class,
            () -> EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(
                executionInfo,
                List.of(IndexResolution.empty("missing"), IndexResolution.empty("zzz*,-missing")),
                Set.of(),
                false
            )
        );
        assertThat(e.getMessage(), containsString("Unknown index [missing,zzz*,-missing]"));

        // the same two patterns with the cancellation inside one of them are an empty result
        EsqlExecutionInfo cancelled = createEsqlExecutionInfo(true);
        cancelled.initCluster(LOCAL_CLUSTER_ALIAS, EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION, "missing,-missing");
        cancelled.initCluster(LOCAL_CLUSTER_ALIAS, EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION, "zzz*");
        EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(
            cancelled,
            List.of(IndexResolution.empty("missing,-missing"), IndexResolution.empty("zzz*")),
            Set.of(),
            false
        );
        assertThat(cancelled.getCluster(LOCAL_CLUSTER_ALIAS).getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL));
    }

    public void testConcreteIndexRequestedWithEmptySegments() {
        // empty segments must not cause StringIndexOutOfBoundsException
        assertThat(EsqlCCSUtils.concreteIndexRequested(",logs*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested("logs*,,metrics*"), equalTo(false));
        assertThat(EsqlCCSUtils.concreteIndexRequested(",logs"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested("logs*,,metrics"), equalTo(true));
        assertThat(EsqlCCSUtils.concreteIndexRequested(","), equalTo(false));
    }

    public void testInitCrossClusterState() {
        final TestIndicesExpressionGrouper indicesGrouper = new TestIndicesExpressionGrouper();

        // local only search works with any license state
        {
            var localOnly = new IndexPattern(EMPTY, randomFrom("idx", "idx1,idx2*"));

            assertLicenseCheckPasses(indicesGrouper, null, localOnly, "");
            for (var mode : License.OperationMode.values()) {
                assertLicenseCheckPasses(indicesGrouper, activeLicenseStatus(mode), localOnly, "");
                assertLicenseCheckPasses(indicesGrouper, inactiveLicenseStatus(mode), localOnly, "");
            }
        }

        // cross-cluster search requires a valid (active, non-expired) enterprise license OR a valid trial license
        {
            var remote = new IndexPattern(EMPTY, randomFrom("idx,remote:idx", "idx1,remote:idx2*,remote:logs"));

            var supportedLicenses = EnumSet.of(License.OperationMode.TRIAL, License.OperationMode.ENTERPRISE);
            var unsupportedLicenses = EnumSet.complementOf(supportedLicenses);

            assertLicenseCheckFails(indicesGrouper, null, remote, "none");
            for (var mode : supportedLicenses) {
                assertLicenseCheckPasses(indicesGrouper, activeLicenseStatus(mode), remote, "", "remote");
                assertLicenseCheckFails(indicesGrouper, inactiveLicenseStatus(mode), remote, "expired " + nameOf(mode) + " license");
            }
            for (var mode : unsupportedLicenses) {
                assertLicenseCheckFails(indicesGrouper, activeLicenseStatus(mode), remote, "active " + nameOf(mode) + " license");
                assertLicenseCheckFails(indicesGrouper, inactiveLicenseStatus(mode), remote, "expired " + nameOf(mode) + " license");
            }
        }
    }

    private static String nameOf(License.OperationMode mode) {
        return mode.name().toLowerCase(Locale.ROOT);
    }

    private static XPackLicenseState createLicenseState(XPackLicenseStatus status) {
        return status != null ? new XPackLicenseState(System::currentTimeMillis, status) : null;
    }

    private void assertLicenseCheckPasses(
        TestIndicesExpressionGrouper indicesGrouper,
        XPackLicenseStatus status,
        IndexPattern pattern,
        String... expectedRemotes
    ) {
        var executionInfo = createEsqlExecutionInfo(true);
        initCrossClusterState(indicesGrouper, createLicenseState(status), Set.of(pattern), executionInfo);
        assertThat(executionInfo.clusterAliases(), containsInAnyOrder(expectedRemotes));
    }

    private void assertLicenseCheckFails(
        TestIndicesExpressionGrouper indicesGrouper,
        XPackLicenseStatus licenseStatus,
        IndexPattern pattern,
        String expectedErrorMessageSuffix
    ) {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            equalTo(
                "A valid Enterprise license is required to run ES|QL cross-cluster searches. License found: " + expectedErrorMessageSuffix
            ),
            () -> initCrossClusterState(indicesGrouper, createLicenseState(licenseStatus), Set.of(pattern), createEsqlExecutionInfo(true))
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    private XPackLicenseStatus activeLicenseStatus(License.OperationMode operationMode) {
        return new XPackLicenseStatus(operationMode, true, null);
    }

    private XPackLicenseStatus inactiveLicenseStatus(License.OperationMode operationMode) {
        return new XPackLicenseStatus(operationMode, false, "License Expired 123");
    }

    static class TestIndicesExpressionGrouper implements IndicesExpressionGrouper {
        @Override
        public Map<String, OriginalIndices> groupIndices(IndicesOptions indicesOptions, String[] indexExpressions, boolean returnLocalAll) {
            final Map<String, OriginalIndices> originalIndicesMap = new HashMap<>();
            final String localKey = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;

            for (String expr : indexExpressions) {
                assertFalse(Strings.isNullOrBlank(expr));
                String[] split = expr.split(":", 2);
                assertTrue("Bad index expression: " + expr, split.length < 3);
                String clusterAlias;
                String indexExpr;
                if (split.length == 1) {
                    clusterAlias = localKey;
                    indexExpr = expr;
                } else {
                    clusterAlias = split[0];
                    indexExpr = split[1];

                }
                OriginalIndices currIndices = originalIndicesMap.get(clusterAlias);
                if (currIndices == null) {
                    originalIndicesMap.put(clusterAlias, new OriginalIndices(new String[] { indexExpr }, indicesOptions));
                } else {
                    List<String> indicesList = Arrays.stream(currIndices.indices()).collect(Collectors.toList());
                    indicesList.add(indexExpr);
                    originalIndicesMap.put(clusterAlias, new OriginalIndices(indicesList.toArray(new String[0]), indicesOptions));
                }
            }
            return originalIndicesMap;
        }
    }
}
