/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.junit.After;
import org.junit.Before;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

/**
 * A destination that is deleted after the query planned its write, and before the first bulk reaches it, is not created again by that
 * bulk: the query fails instead, see https://github.com/elastic/elasticsearch/issues/167559.
 */
public class IntoDeletedDestinationIT extends AbstractEsqlIntegTestCase {

    private static final String DESTINATION = "dest-into-deleted";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), BeforeBulk.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requireInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    @After
    public void clearHook() {
        BeforeBulk.hook.set(null);
    }

    public void testDestinationDeletedBeforeTheFirstBulkIsNotCreatedAgain() {
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(Settings.builder().put(IndexSettings.BATCH_INDEXING.getKey(), true))
                .setMapping("k", "type=keyword")
        );
        // The query has planned its write when its first bulk arrives, so this is the moment that the destination goes away.
        BeforeBulk.hook.set(proceed -> indicesAdmin().prepareDelete(DESTINATION).execute(ActionListener.running(proceed)));

        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> run("ROW k = \"a\" | INTO " + DESTINATION).close()
        );

        assertThat(e.status(), equalTo(RestStatus.NOT_FOUND));
        assertFalse("the bulk created the destination again", indexExists(DESTINATION));
    }

    /** Runs the hook once, on the first bulk that a query sends, and lets that bulk go when the hook says so. */
    public static class BeforeBulk extends Plugin implements ActionPlugin {
        /** Called with the way to let the bulk go. */
        static final AtomicReference<Consumer<Runnable>> hook = new AtomicReference<>();

        @Override
        public Collection<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                    Task task,
                    String action,
                    Request request,
                    ActionListener<Response> listener,
                    ActionFilterChain<Request, Response> chain
                ) {
                    Runnable proceed = () -> chain.proceed(task, action, request, listener);
                    Consumer<Runnable> once = request instanceof BulkRequest && TransportBulkAction.NAME.equals(action)
                        ? hook.getAndSet(null)
                        : null;
                    if (once == null) {
                        proceed.run();
                    } else {
                        once.accept(proceed);
                    }
                }
            });
        }
    }
}
