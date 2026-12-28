/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.RemoteClusterTestUtils.emptyRemoteIndexExpressions;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

public class RemoteClusterAwareTests extends ESTestCase {

    public void testBuildRemoteIndexName() {
        {
            String clusterAlias = randomAlphaOfLengthBetween(5, 10);
            String index = randomAlphaOfLengthBetween(5, 10);
            String remoteIndexName = RemoteClusterAware.buildRemoteIndexName(clusterAlias, index);
            assertEquals(clusterAlias + ":" + index, remoteIndexName);
        }
        {
            String index = randomAlphaOfLengthBetween(5, 10);
            String clusterAlias = randomBoolean() ? null : RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
            String remoteIndexName = RemoteClusterAware.buildRemoteIndexName(clusterAlias, index);
            assertEquals(index, remoteIndexName);
        }
    }

    public void testGroupClusterIndices() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "some-cluster3");
        String remoteDateMathExclusion = randomBoolean()
            ? "cluster2:-<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>"
            : "-cluster2:<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>";
        String[] requestIndices = new String[] {
            "index1",
            "index2",
            "*",
            "-index3",
            "cluster1:index2",
            "cluster2:*",
            "cluster*:index1",
            "<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>",
            "cluster1:<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>",
            "-<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|00:00}}>",
            remoteDateMathExclusion, };

        Map<String, List<String>> groupedIndices = remoteClusterAware.groupClusterIndices(remoteClusterNames, requestIndices);
        assertEquals(3, groupedIndices.size());
        assertThat(groupedIndices, hasKey(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY));
        assertThat(groupedIndices, hasKey("cluster1"));
        assertThat(groupedIndices, hasKey("cluster2"));
        assertThat(groupedIndices, not(hasKey("some-cluster3")));

        assertThat(groupedIndices.get(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY).size(), equalTo(6));
        assertThat(
            groupedIndices.get(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY),
            containsInAnyOrder(
                "index1",
                "index2",
                "*",
                "-index3",
                "<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>",
                "-<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|00:00}}>"
            )
        );

        assertThat(groupedIndices.get("cluster1").size(), equalTo(3));
        assertThat(
            groupedIndices.get("cluster1"),
            containsInAnyOrder("index2", "index1", "<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>")
        );

        assertThat(groupedIndices.get("cluster2").size(), equalTo(3));
        assertThat(
            groupedIndices.get("cluster2"),
            containsInAnyOrder("*", "index1", "-<datemath-{2001-01-01-13||+1h/h{yyyy-MM-dd-HH|-07:00}}>")
        );
    }

    public void testGroupClusterIndicesWildcard() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "some-cluster3");
        String remoteIndexExclusion = randomBoolean() ? "cluster*:-noindex" : "-cluster*:noindex";
        String[] requestIndices = new String[] {
            "*",
            "*:*",
            "cluster2*:index*",
            "cluster*:index1",
            "-some-*:*",
            "-index*",
            remoteIndexExclusion };

        Map<String, List<String>> groupedIndices = remoteClusterAware.groupClusterIndices(remoteClusterNames, requestIndices);
        assertEquals(3, groupedIndices.size());
        assertThat(groupedIndices, hasKey(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY));
        assertThat(groupedIndices, hasKey("cluster1"));
        assertThat(groupedIndices, hasKey("cluster2"));
        assertThat(groupedIndices, not(hasKey("some-cluster3")));

        assertThat(groupedIndices.get(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY).size(), equalTo(2));
        assertThat(groupedIndices.get(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY), containsInAnyOrder("*", "-index*"));

        assertThat(groupedIndices.get("cluster1").size(), equalTo(3));
        assertThat(groupedIndices.get("cluster1"), containsInAnyOrder("*", "index1", "-noindex"));

        assertThat(groupedIndices.get("cluster2").size(), equalTo(4));
        assertThat(groupedIndices.get("cluster2"), containsInAnyOrder("*", "index*", "index1", "-noindex"));
    }

    public void testGroupClusterIndicesRemoteIndexExclusionAlternativeFormat() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "some-cluster3");

        Map<String, List<String>> groupedIndicesWithNegativeClusterPrefix = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "cluster1:*", "cluster2:*", "-cluster1:foo*", "-cluster2:bar" }
        );
        Map<String, List<String>> groupedIndicesWithNegativeIndexPrefix = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "cluster1:*", "cluster2:*", "cluster1:-foo*", "cluster2:-bar" }
        );

        assertThat(groupedIndicesWithNegativeClusterPrefix, equalTo(groupedIndicesWithNegativeIndexPrefix));
        assertThat(groupedIndicesWithNegativeClusterPrefix.get("cluster1"), containsInAnyOrder("*", "-foo*"));
        assertThat(groupedIndicesWithNegativeClusterPrefix.get("cluster2"), containsInAnyOrder("*", "-bar"));

        Map<String, List<String>> groupedIndicesWithOnlyExclusion = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "-cluster1:logs" }
        );
        assertThat(groupedIndicesWithOnlyExclusion.get("cluster1"), containsInAnyOrder("-logs"));

        Map<String, List<String>> groupedIndicesExclusionBeforeInclusion = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "-cluster1:logs", "cluster1:*" }
        );
        assertThat(groupedIndicesExclusionBeforeInclusion.get("cluster1"), containsInAnyOrder("-logs", "*"));

        Map<String, List<String>> wildcardExclusionWithExistingSyntax = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:-logs", "-cluster2:*" }
        );
        assertThat(wildcardExclusionWithExistingSyntax, not(hasKey("cluster2")));
        assertThat(wildcardExclusionWithExistingSyntax.get("cluster1"), contains("-logs"));
        assertThat(wildcardExclusionWithExistingSyntax.get("some-cluster3"), contains("-logs"));

        Map<String, List<String>> wildcardExclusionWithNewSyntax = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "-*:logs", "-cluster2:*" }
        );
        assertThat(wildcardExclusionWithNewSyntax, equalTo(wildcardExclusionWithExistingSyntax));

        for (String indexExclusion : List.of("cluster1:-logs", "-cluster1:logs")) {
            assertEquals(
                Map.of(),
                remoteClusterAware.groupClusterIndices(remoteClusterNames, new String[] { indexExclusion, "-cluster1:*" })
            );
        }
    }

    private static <T extends Throwable> void mustThrowException(String[] requestIndices, Class<T> expectedType, String expectedMessage) {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "some-cluster3");
        assertThat(
            expectThrows(expectedType, () -> remoteClusterAware.groupClusterIndices(remoteClusterNames, requestIndices)).getMessage(),
            containsString(expectedMessage)
        );
    }

    public void testGroupClusterIndicesFail() {
        mustThrowException(new String[] { ":foo" }, IllegalArgumentException.class, "is invalid because the remote part is empty");
        mustThrowException(new String[] { "notacluster:foo" }, NoSuchRemoteClusterException.class, "no such remote cluster");
        mustThrowException(
            new String[] { "*:*", "-cluster2:-index1" },
            IllegalArgumentException.class,
            "cannot apply exclusion for both the cluster and the index expression"
        );
        // Excluding a cluster that we didn't previously include
        mustThrowException(
            new String[] { "cluster1:*", "-some*:*" },
            IllegalArgumentException.class,
            "not included in the list of clusters to be included"
        );
        mustThrowException(
            new String[] { "cluster1:logs", "-cluster1:*::data" },
            IllegalArgumentException.class,
            "must not specify a selector"
        );
        // An intermediate empty result must not hide a later invalid exclusion.
        mustThrowException(
            new String[] { "cluster1:logs", "-cluster1:*", "-cluster2:*" },
            IllegalArgumentException.class,
            "not included in the list of clusters to be included"
        );
    }

    public void testGroupClusterIndicesAllRemoteExcluded() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "some-cluster3");
        var emptyExpressions = emptyRemoteIndexExpressions(remoteClusterNames);
        emptyExpressions.add(new String[] { "*:logs", "-some*:*", "-cluster*:*", "-cluster1:*" });
        for (String[] expressions : emptyExpressions) {
            Map<String, List<String>> grouped = remoteClusterAware.groupClusterIndices(remoteClusterNames, expressions);
            assertEquals(String.join(",", expressions), Map.of(), grouped);
            // This is actually a check for mutability, this is what many code paths do even for empty map
            assertNull(grouped.remove(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY));
        }

        assertEquals(
            Map.of("cluster1", List.of("metrics")),
            remoteClusterAware.groupClusterIndices(remoteClusterNames, new String[] { "cluster1:logs", "-cluster1:*", "cluster1:metrics" })
        );
    }

    public void testGroupClusterIndicesOnlyExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> remoteClusterAware.groupClusterIndices(remoteClusterNames, new String[] { "-cluster1:*" })
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "Attempt to exclude cluster [cluster1] failed as it is not included in the list of clusters to be included"
                    + " (note: the \"include\" expression must precede the \"exclude\" expression)"
            )
        );
    }

    public void testGroupClusterIndicesExclusionThenInclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> remoteClusterAware.groupClusterIndices(remoteClusterNames, new String[] { "-cluster1:*", "*:logs" })
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "Attempt to exclude cluster [cluster1] failed as it is not included in the list of clusters to be included"
                    + " (note: the \"include\" expression must precede the \"exclude\" expression)"
            )
        );
    }

    public void testGroupClusterIndicesInclusionThenExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster1:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, hasKey("cluster2"));
        assertThat(result.get("cluster2"), contains("logs"));
    }

    public void testGroupClusterIndicesInclusionUnrelatedExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> remoteClusterAware.groupClusterIndices(remoteClusterNames, new String[] { "cluster1:logs", "-cluster2:*" })
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "Attempt to exclude cluster [cluster2] failed as it is not included in the list of clusters to be included"
                    + " (note: the \"include\" expression must precede the \"exclude\" expression)"
            )
        );
    }

    public void testGroupClusterIndicesInclusionMultipleExclusions() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "cluster3");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster1:*", "-cluster2:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, hasKey("cluster3"));
        assertThat(result.get("cluster3"), contains("logs"));
    }

    public void testGroupClusterIndicesMixedWithIndexExclusions() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster", "cluster-2", "cluster-3");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster:*", "cluster-2:-*" }
        );
        assertThat(result.size(), equalTo(2));
        assertThat(result, not(hasKey("cluster")));
        assertThat(result, hasKey("cluster-2"));
        assertThat(result, hasKey("cluster-3"));
        assertThat(result.get("cluster-2"), containsInAnyOrder("logs", "-*"));
        assertThat(result.get("cluster-3"), contains("logs"));
    }

    public void testGroupClusterIndicesReinclusionAfterExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster1:*", "cluster1:other-logs" }
        );
        assertThat(result.size(), equalTo(2));
        assertThat(result, hasKey("cluster1"));
        assertThat(result, hasKey("cluster2"));
        assertThat(result.get("cluster1"), contains("other-logs"));
        assertThat(result.get("cluster2"), contains("logs"));
    }

    public void testGroupClusterIndicesExcludeReincludeExclude() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster1:*", "cluster1:metrics", "-cluster1:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, hasKey("cluster2"));
        assertThat(result, not(hasKey("cluster1")));
        assertThat(result.get("cluster2"), contains("logs"));
    }

    public void testGroupClusterIndicesRedundantExclusionAllowed() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster1:*", "-cluster1:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, hasKey("cluster2"));
        assertThat(result, not(hasKey("cluster1")));
        assertThat(result.get("cluster2"), contains("logs"));
    }

    public void testGroupClusterIndicesWildcardThenExactRedundantExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "index1", "*:logs", "-cluster*:*", "-cluster1:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, hasKey(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY));
        assertThat(result, not(hasKey("cluster1")));
        assertThat(result, not(hasKey("cluster2")));
    }

    public void testGroupClusterIndicesWildcardExclusionPartialMatch() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2", "cluster3");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> remoteClusterAware.groupClusterIndices(
                remoteClusterNames,
                new String[] { "cluster1:logs", "cluster2:logs", "-cluster*:*" }
            )
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "Attempt to exclude cluster [cluster3] failed as it is not included in the list of clusters to be included"
                    + " (note: the \"include\" expression must precede the \"exclude\" expression)"
            )
        );
    }

    public void testGroupClusterIndicesMultipleInclusionsThenExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "cluster1:logs", "cluster1:metrics", "cluster2:data", "-cluster1:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, not(hasKey("cluster1")));
        assertThat(result, hasKey("cluster2"));
        assertThat(result.get("cluster2"), contains("data"));
    }

    public void testGroupClusterIndicesAllRemoteExcludedLocalSurvives() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "index1", "*:logs", "-cluster1:*", "-cluster2:*" }
        );
        assertThat(result.size(), equalTo(1));
        assertThat(result, hasKey(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY));
        assertThat(result, not(hasKey("cluster1")));
        assertThat(result, not(hasKey("cluster2")));
        assertThat(result.get(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY), contains("index1"));
    }

    public void testGroupClusterIndicesWildcardReinclusionAfterExclusion() {
        RemoteClusterAwareTest remoteClusterAware = new RemoteClusterAwareTest();
        Set<String> remoteClusterNames = Set.of("cluster1", "cluster2");
        Map<String, List<String>> result = remoteClusterAware.groupClusterIndices(
            remoteClusterNames,
            new String[] { "*:logs", "-cluster1:*", "cluster*:metrics" }
        );
        assertThat(result.size(), equalTo(2));
        assertThat(result, hasKey("cluster1"));
        assertThat(result, hasKey("cluster2"));
        assertThat(result.get("cluster1"), contains("metrics"));
        assertThat(result.get("cluster2"), containsInAnyOrder("logs", "metrics"));
    }

    public void testGetRemoteIndexExpressions() {
        {
            List<String> remoteIndexExpressions = RemoteClusterAware.getRemoteIndexExpressions("index-1");
            assertThat(remoteIndexExpressions, empty());
        }
        {
            List<String> remoteIndexExpressions = RemoteClusterAware.getRemoteIndexExpressions(
                "index-1",
                "remote:index-1",
                "idx-*",
                "remote-2:idx-5"
            );
            assertThat(remoteIndexExpressions, hasSize(2));
            assertThat(remoteIndexExpressions, contains("remote:index-1", "remote-2:idx-5"));
        }
    }

    private static class RemoteClusterAwareTest extends RemoteClusterAware {
        RemoteClusterAwareTest() {
            super(Settings.EMPTY);
        }

        @Override
        public void updateLinkedProject(LinkedProjectConfig config) {}

        @Override
        public void remove(ProjectId originProjectId, ProjectId linkedProjectId, String linkedProjectAlias) {}

        @Override
        public Map<String, List<String>> groupClusterIndices(Set<String> remoteClusterNames, String[] requestIndices) {
            return super.groupClusterIndices(remoteClusterNames, requestIndices);
        }
    }
}
