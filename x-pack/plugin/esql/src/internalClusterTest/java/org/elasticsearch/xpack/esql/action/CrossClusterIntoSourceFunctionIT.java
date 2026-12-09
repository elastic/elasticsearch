/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plugin.EsqlPluginWithEnterpriseOrTrialLicense;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;

/**
 * {@code INTO} refuses a remote source before analysis, because a skipped remote leaves planning nothing to analyse.
 * That check reads the plan as written, where a source function is still a call, so these pin that a remote pattern a
 * function hands back is refused the same way the written pattern is.
 */
public class CrossClusterIntoSourceFunctionIT extends AbstractCrossClusterTestCase {

    @Override
    protected boolean reuseClusters() {
        return false;
    }

    @Override
    protected Settings nodeSettings() {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings());
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the clusters before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins(String clusterAlias) {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins(clusterAlias));
        plugins.replaceAll(
            p -> p == EsqlPluginWithEnterpriseOrTrialLicense.class ? SourceFunctionFacilityIT.EsqlWithTestSourceFunction.class : p
        );
        return plugins;
    }

    @Before
    public void requiresIntoAndSourceFunctions() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("source functions are snapshot-only", EsqlCapabilities.Cap.FROM_SOURCE_FUNCTION.isEnabled());
    }

    public void testARemotePatternAFunctionReturnsIsRejected() throws Exception {
        setupClusters(2);
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate("dest-into"));

        VerificationException e = expectThrows(
            VerificationException.class,
            () -> runQuery("FROM indexed(\"" + REMOTE_CLUSTER_1 + ":logs-*\") | KEEP v | INTO dest-into", null).close()
        );
        assertThat(e.getMessage(), containsString(Into.UNSUPPORTED_SOURCE));
    }

    /**
     * The case the early check exists for: with the remote gone and skippable, nothing is left to analyse, so without it
     * the query would answer an empty success having written nothing.
     */
    public void testARemotePatternAFunctionReturnsIsRejectedWhenTheRemoteIsSkipped() throws Exception {
        setupClusters(2);
        setSkipUnavailable(REMOTE_CLUSTER_1, true);
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate("dest-into"));
        cluster(REMOTE_CLUSTER_1).close();

        VerificationException e = expectThrows(
            VerificationException.class,
            () -> runQuery("FROM indexed(\"" + REMOTE_CLUSTER_1 + ":logs-*\") | KEEP v | INTO dest-into", null).close()
        );
        assertThat(e.getMessage(), containsString(Into.UNSUPPORTED_SOURCE));
    }
}
