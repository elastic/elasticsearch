/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.privilege;

import org.apache.logging.log4j.Level;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsAction;
import org.elasticsearch.action.delete.TransportDeleteAction;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.update.TransportUpdateAction;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.RemovalNotification;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.iterable.Iterables;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.lucene.util.automaton.MinimizationOperations;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.esql.EsqlDatasetActionNames;
import org.elasticsearch.xpack.core.esql.EsqlViewActionNames;
import org.elasticsearch.xpack.core.rollup.action.GetRollupIndexCapsAction;
import org.elasticsearch.xpack.core.security.support.Automatons;
import org.elasticsearch.xpack.core.transform.action.GetCheckpointAction;
import org.junit.After;
import org.junit.Before;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.core.security.authz.privilege.IndexPrivilege.findPrivilegesThatGrant;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class IndexPrivilegeTests extends ESTestCase {

    /**
     * The {@link IndexPrivilege#values()} map is sorted so that privilege names that offer the _least_ access come before those that
     * offer _more_ access. There is no guarantee of ordering between privileges that offer non-overlapping privileges.
     */
    public void testOrderingOfPrivilegeNames() throws Exception {
        final Set<String> names = IndexPrivilege.values().keySet();
        final int all = Iterables.indexOf(names, "all"::equals);
        final int manage = Iterables.indexOf(names, "manage"::equals);
        final int monitor = Iterables.indexOf(names, "monitor"::equals);
        final int read = Iterables.indexOf(names, "read"::equals);
        final int write = Iterables.indexOf(names, "write"::equals);
        final int index = Iterables.indexOf(names, "index"::equals);
        final int createDoc = Iterables.indexOf(names, "create_doc"::equals);
        final int delete = Iterables.indexOf(names, "delete"::equals);
        final int viewIndexMetadata = Iterables.indexOf(names, "view_index_metadata"::equals);

        assertThat(read, lessThan(all));
        assertThat(manage, lessThan(all));
        assertThat(monitor, lessThan(manage));
        assertThat(write, lessThan(all));
        assertThat(index, lessThan(write));
        assertThat(createDoc, lessThan(index));
        assertThat(delete, lessThan(write));
        assertThat(viewIndexMetadata, lessThan(manage));
    }

    public void testFindPrivilegesThatGrant() {
        assertThat(findPrivilegesThatGrant(TransportSearchAction.TYPE.name()), equalTo(List.of("read", "all")));
        assertThat(findPrivilegesThatGrant(TransportIndexAction.NAME), equalTo(List.of("create_doc", "create", "index", "write", "all")));
        assertThat(findPrivilegesThatGrant(TransportUpdateAction.NAME), equalTo(List.of("index", "write", "all")));
        assertThat(findPrivilegesThatGrant(TransportDeleteAction.NAME), equalTo(List.of("delete", "write", "all")));
        assertThat(
            findPrivilegesThatGrant(IndicesStatsAction.NAME),
            equalTo(List.of("monitor", "cross_cluster_replication", "manage", "all"))
        );
        assertThat(findPrivilegesThatGrant(RefreshAction.NAME), equalTo(List.of("maintenance", "manage", "all")));
        assertThat(
            findPrivilegesThatGrant(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME),
            equalTo(List.of("create_view", "manage_view", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlViewActionNames.ESQL_GET_VIEW_ACTION_NAME),
            equalTo(List.of("read_view_metadata", "manage_view", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME),
            equalTo(List.of("delete_view", "manage_view", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlDatasetActionNames.ESQL_PUT_DATASET_ACTION_NAME),
            equalTo(List.of("create_dataset", "manage_dataset", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlDatasetActionNames.ESQL_GET_DATASET_ACTION_NAME),
            equalTo(List.of("read_dataset_metadata", "manage_dataset", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlDatasetActionNames.ESQL_DELETE_DATASET_ACTION_NAME),
            equalTo(List.of("delete_dataset", "manage_dataset", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlDatasetActionNames.ESQL_OPEN_DATASET_ACTION_NAME),
            equalTo(List.of("manage_dataset", "manage", "all"))
        );
        assertThat(
            findPrivilegesThatGrant(EsqlDatasetActionNames.ESQL_CLOSE_DATASET_ACTION_NAME),
            equalTo(List.of("manage_dataset", "manage", "all"))
        );

        Predicate<IndexPrivilege> failuresOnly = p -> p.getSelectorPredicate() == IndexComponentSelectorPredicate.FAILURES;
        assertThat(findPrivilegesThatGrant(TransportSearchAction.TYPE.name(), failuresOnly), equalTo(List.of("read_failure_store")));
        assertThat(findPrivilegesThatGrant(TransportIndexAction.NAME, failuresOnly), equalTo(List.of()));
        assertThat(findPrivilegesThatGrant(TransportUpdateAction.NAME, failuresOnly), equalTo(List.of()));
        assertThat(findPrivilegesThatGrant(TransportDeleteAction.NAME, failuresOnly), equalTo(List.of()));
        assertThat(findPrivilegesThatGrant(IndicesStatsAction.NAME, failuresOnly), equalTo(List.of("manage_failure_store")));
        assertThat(findPrivilegesThatGrant(RefreshAction.NAME, failuresOnly), equalTo(List.of("manage_failure_store")));
    }

    public void testGet() {
        {
            IndexPrivilege actual = IndexPrivilege.get("all");
            assertThat(actual, equalTo(IndexPrivilege.ALL));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.ALL));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("read");
            assertThat(actual, equalTo(IndexPrivilege.READ));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("none");
            assertThat(actual, equalTo(IndexPrivilege.NONE));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = resolvePrivilegeAndAssertSingleton(Set.of());
            assertThat(actual, equalTo(IndexPrivilege.NONE));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("indices:data/read/search");
            assertThat(actual.name, containsInAnyOrder("indices:data/read/search"));
            assertThat(actual.predicate.test("indices:data/read/search"), is(true));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = resolvePrivilegeAndAssertSingleton(Set.of("all", "read", "indices:data/read/search"));
            assertThat(actual.name, equalTo(Set.of("all", "read", "indices:data/read/search")));
            assertThat(Automatons.subsetOf(IndexPrivilege.ALL.automaton, actual.automaton), is(true));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.ALL));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("create_view");
            assertThat(actual, equalTo(IndexPrivilege.CREATE_VIEW));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("delete_view");
            assertThat(actual, equalTo(IndexPrivilege.DELETE_VIEW));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("read_view_metadata");
            assertThat(actual, equalTo(IndexPrivilege.READ_VIEW_METADATA));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("manage_view");
            assertThat(actual, equalTo(IndexPrivilege.MANAGE_VIEW));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("create_dataset");
            assertThat(actual, equalTo(IndexPrivilege.CREATE_DATASET));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("delete_dataset");
            assertThat(actual, equalTo(IndexPrivilege.DELETE_DATASET));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("read_dataset_metadata");
            assertThat(actual, equalTo(IndexPrivilege.READ_DATASET_METADATA));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
        {
            IndexPrivilege actual = IndexPrivilege.get("manage_dataset");
            assertThat(actual, equalTo(IndexPrivilege.MANAGE_DATASET));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
        }
    }

    public void testResolveSameSelectorPrivileges() {
        {
            IndexPrivilege actual = resolvePrivilegeAndAssertSingleton(Set.of("read_failure_store"));
            assertThat(actual, equalTo(IndexPrivilege.READ_FAILURE_STORE));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.FAILURES));
        }
        {
            IndexPrivilege actual = resolvePrivilegeAndAssertSingleton(Set.of("all", "read_failure_store"));
            assertThat(actual.name(), equalTo(Set.of("all", "read_failure_store")));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.ALL));
            assertThat(Automatons.subsetOf(IndexPrivilege.ALL.automaton, actual.automaton), is(true));
        }
        {
            IndexPrivilege actual = resolvePrivilegeAndAssertSingleton(Set.of("all", "indices:data/read/search", "read_failure_store"));
            assertThat(actual.name(), equalTo(Set.of("all", "indices:data/read/search", "read_failure_store")));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.ALL));
            assertThat(Automatons.subsetOf(IndexPrivilege.ALL.automaton, actual.automaton), is(true));
        }
        {
            IndexPrivilege actual = resolvePrivilegeAndAssertSingleton(Set.of("all", "read", "read_failure_store"));
            assertThat(actual.name(), equalTo(Set.of("all", "read", "read_failure_store")));
            assertThat(actual.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.ALL));
            assertThat(Automatons.subsetOf(IndexPrivilege.ALL.automaton, actual.automaton), is(true));
        }
    }

    /** Singleton unions rely on built-in privilege automata having already been minimized. */
    public void testNamedPrivilegeAutomataAreMinimal() {
        for (IndexPrivilege privilege : IndexPrivilege.values().values()) {
            final Automaton automaton = privilege.getAutomaton();
            assertTrue(privilege.name().toString(), automaton.isDeterministic());
            final Automaton minimized = MinimizationOperations.minimize(automaton, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
            assertEquals(privilege.name().toString(), minimized.getNumStates(), automaton.getNumStates());
        }
    }

    /** Each selector partition can reuse its single automaton while retaining a separate privilege wrapper. */
    public void testReusesNamedAutomataAcrossSelectors() {
        final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(Set.of("read", "read_failure_store", "manage"));
        assertThat(resolved, containsInAnyOrder(IndexPrivilege.READ, IndexPrivilege.READ_FAILURE_STORE, IndexPrivilege.MANAGE));
        for (IndexPrivilege privilege : resolved) {
            final IndexPrivilege named = IndexPrivilege.getNamedOrNull(privilege.name().iterator().next());
            assertThat(privilege, not(sameInstance(named)));
            assertThat(privilege.getAutomaton(), sameInstance(named.getAutomaton()));
            assertThat(privilege.getSelectorPredicate(), equalTo(named.getSelectorPredicate()));
        }
    }

    /** Raw actions produce one minimal automaton that can be reused without changing the granted actions. */
    public void testReusesRawActionAutomata() {
        Automatons.updateConfiguration(Settings.EMPTY);
        try {
            for (Set<String> actions : List.of(
                Set.of("indices:data/read/search"),
                Set.of("indices:data/read/search", "indices:data/read/field_caps")
            )) {
                final Automaton expected = Automatons.patterns(actions.stream().map(Privilege::actionToPattern).toList());
                final IndexPrivilege resolved = resolvePrivilegeAndAssertSingleton(actions);
                assertThat(resolved.name(), equalTo(actions));
                assertThat(resolved.getAutomaton(), sameInstance(expected));
                assertThat(resolved.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));
                for (String action : actions) {
                    assertTrue(resolved.predicate().test(action));
                    assertTrue(resolved.predicate().test(action + "[s]"));
                }
                assertFalse(resolved.predicate().test("indices:data/write/index"));
                assertFalse(resolved.predicate().test("indices:data/read/get"));
                assertFalse(resolved.predicate().test("cluster:monitor/health"));
            }
        } finally {
            Automatons.updateConfiguration(Settings.EMPTY);
        }
    }

    public void testResolveBySelectorAccess() {
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(Set.of("read_failure_store"));
            assertThat(actual, containsInAnyOrder(IndexPrivilege.READ_FAILURE_STORE));
            assertThat(actual.iterator().next().getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.FAILURES));
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(Set.of("read_failure_store", "READ_FAILURE_STORE"));
            assertThat(actual, containsInAnyOrder(IndexPrivilege.READ_FAILURE_STORE));
            assertThat(actual.iterator().next().getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.FAILURES));
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(Set.of("read_failure_store", "read", "READ_FAILURE_STORE"));
            assertThat(actual, containsInAnyOrder(IndexPrivilege.READ_FAILURE_STORE, IndexPrivilege.READ));
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.FAILURES)
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(
                Set.of("read_failure_store", "read", "view_index_metadata")
            );
            assertThat(
                actual,
                containsInAnyOrder(
                    IndexPrivilege.READ_FAILURE_STORE,
                    resolvePrivilegeAndAssertSingleton(Set.of("read", "view_index_metadata"))
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.FAILURES)
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(Set.of("read_failure_store", "indices:data/read/*"));
            assertThat(
                actual,
                containsInAnyOrder(IndexPrivilege.READ_FAILURE_STORE, resolvePrivilegeAndAssertSingleton(Set.of("indices:data/read/*")))
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.FAILURES)
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(Set.of("read_failure_store", "indices:data/read/search"));
            assertThat(
                actual,
                containsInAnyOrder(
                    IndexPrivilege.READ_FAILURE_STORE,
                    resolvePrivilegeAndAssertSingleton(Set.of("indices:data/read/search"))
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.FAILURES)
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(
                Set.of("read_failure_store", "read", "indices:data/read/search", "view_index_metadata")
            );
            assertThat(
                actual,
                containsInAnyOrder(
                    IndexPrivilege.READ_FAILURE_STORE,
                    resolvePrivilegeAndAssertSingleton(Set.of("read", "indices:data/read/search", "view_index_metadata"))
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.FAILURES)
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(
                Set.of("read_failure_store", "all", "read", "indices:data/read/search", "view_index_metadata")
            );
            assertThat(
                actual,
                containsInAnyOrder(
                    resolvePrivilegeAndAssertSingleton(
                        Set.of("read_failure_store", "all", "read", "indices:data/read/search", "view_index_metadata")
                    )
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(actualPredicates, containsInAnyOrder(IndexComponentSelectorPredicate.ALL));
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(
                Set.of("manage", "all", "read", "indices:data/read/search", "view_index_metadata")
            );
            assertThat(
                actual,
                containsInAnyOrder(
                    resolvePrivilegeAndAssertSingleton(Set.of("manage", "all", "read", "indices:data/read/search", "view_index_metadata"))
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(actualPredicates, containsInAnyOrder(IndexComponentSelectorPredicate.ALL));
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(
                Set.of("manage", "read", "indices:data/read/search", "read_failure_store")
            );
            assertThat(
                actual,
                containsInAnyOrder(
                    IndexPrivilege.MANAGE,
                    IndexPrivilege.READ_FAILURE_STORE,
                    resolvePrivilegeAndAssertSingleton(Set.of("read", "indices:data/read/search"))
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(
                    IndexComponentSelectorPredicate.DATA,
                    IndexComponentSelectorPredicate.FAILURES,
                    IndexComponentSelectorPredicate.DATA_AND_FAILURES
                )
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(Set.of("manage", "read", "indices:data/read/search"));
            assertThat(
                actual,
                containsInAnyOrder(IndexPrivilege.MANAGE, resolvePrivilegeAndAssertSingleton(Set.of("read", "indices:data/read/search")))
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.DATA_AND_FAILURES)
            );
        }
        {
            Set<IndexPrivilege> actual = IndexPrivilege.resolveBySelectorAccess(
                Set.of("manage", "read", "manage_data_stream_lifecycle", "indices:admin/*")
            );
            assertThat(
                actual,
                containsInAnyOrder(
                    resolvePrivilegeAndAssertSingleton(Set.of("manage_data_stream_lifecycle", "manage")),
                    resolvePrivilegeAndAssertSingleton(Set.of("read", "indices:admin/*"))
                )
            );
            List<IndexComponentSelectorPredicate> actualPredicates = actual.stream().map(IndexPrivilege::getSelectorPredicate).toList();
            assertThat(
                actualPredicates,
                containsInAnyOrder(IndexComponentSelectorPredicate.DATA, IndexComponentSelectorPredicate.DATA_AND_FAILURES)
            );
        }
    }

    public void testPrivilegesForRollupFieldCapsAction() {
        final Collection<String> privileges = findPrivilegesThatGrant(GetRollupIndexCapsAction.NAME);
        assertThat(Set.copyOf(privileges), equalTo(Set.of("manage", "all", "view_index_metadata", "read")));
    }

    public void testPrivilegesForGetCheckPointAction() {
        assertThat(
            findPrivilegesThatGrant(GetCheckpointAction.NAME),
            containsInAnyOrder("monitor", "view_index_metadata", "manage", "all")
        );
    }

    public void testRelationshipBetweenPrivileges() {
        assertThat(
            Automatons.subsetOf(
                resolvePrivilegeAndAssertSingleton(Set.of("view_index_metadata")).automaton,
                resolvePrivilegeAndAssertSingleton(Set.of("manage")).automaton
            ),
            is(true)
        );

        assertThat(
            Automatons.subsetOf(
                resolvePrivilegeAndAssertSingleton(Set.of("monitor")).automaton,
                resolvePrivilegeAndAssertSingleton(Set.of("manage")).automaton
            ),
            is(true)
        );

        assertThat(
            Automatons.subsetOf(
                resolvePrivilegeAndAssertSingleton(Set.of("create", "create_doc", "index", "delete")).automaton,
                resolvePrivilegeAndAssertSingleton(Set.of("write")).automaton
            ),
            is(true)
        );

        assertThat(
            Automatons.subsetOf(
                resolvePrivilegeAndAssertSingleton(Set.of("create_index", "delete_index")).automaton,
                resolvePrivilegeAndAssertSingleton(Set.of("manage")).automaton
            ),
            is(true)
        );
    }

    public void testCrossClusterReplicationPrivileges() {
        final IndexPrivilege crossClusterReplication = resolvePrivilegeAndAssertSingleton(Set.of("cross_cluster_replication"));
        List.of(
            "indices:data/read/xpack/ccr/shard_changes",
            "indices:monitor/stats",
            "indices:admin/seq_no/add_retention_lease",
            "indices:admin/seq_no/remove_retention_lease",
            "indices:admin/seq_no/renew_retention_lease"
        ).forEach(action -> assertThat(crossClusterReplication.predicate.test(action + randomAlphaOfLengthBetween(0, 8)), is(true)));
        assertThat(
            Automatons.subsetOf(
                crossClusterReplication.automaton,
                IndexPrivilege.resolveBySelectorAccess(Set.of("manage", "read", "monitor"))
                    .stream()
                    .map(p -> p.automaton)
                    .reduce((a1, a2) -> Automatons.unionAndMinimize(List.of(a1, a2)))
                    .get()
            ),
            is(true)
        );

        final IndexPrivilege crossClusterReplicationInternal = resolvePrivilegeAndAssertSingleton(
            Set.of("cross_cluster_replication_internal")
        );
        List.of(
            "indices:internal/admin/ccr/restore/session/clear",
            "indices:internal/admin/ccr/restore/file_chunk/get",
            "indices:internal/admin/ccr/restore/session/put",
            "internal:transport/proxy/indices:internal/admin/ccr/restore/session/clear",
            "internal:transport/proxy/indices:internal/admin/ccr/restore/file_chunk/get"
        )
            .forEach(
                action -> assertThat(crossClusterReplicationInternal.predicate.test(action + randomAlphaOfLengthBetween(0, 8)), is(true))
            );

        assertThat(
            Automatons.subsetOf(crossClusterReplicationInternal.automaton, resolvePrivilegeAndAssertSingleton(Set.of("manage")).automaton),
            is(false)
        );
        assertThat(
            Automatons.subsetOf(crossClusterReplicationInternal.automaton, resolvePrivilegeAndAssertSingleton(Set.of("all")).automaton),
            is(true)
        );
    }

    public void testViewPrivileges() {
        final IndexPrivilege createView = resolvePrivilegeAndAssertSingleton(Set.of("create_view"));
        assertThat(createView.predicate.test(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME), is(true));
        assertThat(createView.predicate.test(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME + randomAlphaOfLengthBetween(1, 8)), is(false));
        assertThat(createView.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        final IndexPrivilege deleteView = resolvePrivilegeAndAssertSingleton(Set.of("delete_view"));
        assertThat(deleteView.predicate.test(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME), is(true));
        assertThat(
            deleteView.predicate.test(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME + randomAlphaOfLengthBetween(1, 8)),
            is(false)
        );
        assertThat(deleteView.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        final IndexPrivilege readViewMetadata = resolvePrivilegeAndAssertSingleton(Set.of("read_view_metadata"));
        assertThat(readViewMetadata.predicate.test(EsqlViewActionNames.ESQL_GET_VIEW_ACTION_NAME), is(true));
        assertThat(
            readViewMetadata.predicate.test(EsqlViewActionNames.ESQL_GET_VIEW_ACTION_NAME + randomAlphaOfLengthBetween(1, 8)),
            is(false)
        );
        assertThat(readViewMetadata.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        final IndexPrivilege manageView = resolvePrivilegeAndAssertSingleton(Set.of("manage_view"));
        assertThat(manageView.predicate.test(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME), is(true));
        assertThat(manageView.predicate.test(EsqlViewActionNames.ESQL_GET_VIEW_ACTION_NAME), is(true));
        assertThat(manageView.predicate.test(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME), is(true));
        assertThat(manageView.predicate.test("indices:admin/esql/view/other"), is(true));
        assertThat(manageView.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        assertThat(Automatons.subsetOf(createView.automaton, manageView.automaton), is(true));
        assertThat(Automatons.subsetOf(deleteView.automaton, manageView.automaton), is(true));
        assertThat(Automatons.subsetOf(readViewMetadata.automaton, manageView.automaton), is(true));

        assertThat(Automatons.subsetOf(manageView.automaton, resolvePrivilegeAndAssertSingleton(Set.of("all")).automaton), is(true));
        assertThat(Automatons.subsetOf(manageView.automaton, resolvePrivilegeAndAssertSingleton(Set.of("manage")).automaton), is(true));
    }

    public void testDatasetPrivileges() {
        final IndexPrivilege createDataset = resolvePrivilegeAndAssertSingleton(Set.of("create_dataset"));
        assertThat(createDataset.predicate.test(EsqlDatasetActionNames.ESQL_PUT_DATASET_ACTION_NAME), is(true));
        assertThat(
            createDataset.predicate.test(EsqlDatasetActionNames.ESQL_PUT_DATASET_ACTION_NAME + randomAlphaOfLengthBetween(1, 8)),
            is(false)
        );
        assertThat(createDataset.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        final IndexPrivilege deleteDataset = resolvePrivilegeAndAssertSingleton(Set.of("delete_dataset"));
        assertThat(deleteDataset.predicate.test(EsqlDatasetActionNames.ESQL_DELETE_DATASET_ACTION_NAME), is(true));
        assertThat(
            deleteDataset.predicate.test(EsqlDatasetActionNames.ESQL_DELETE_DATASET_ACTION_NAME + randomAlphaOfLengthBetween(1, 8)),
            is(false)
        );
        assertThat(deleteDataset.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        final IndexPrivilege readDatasetMetadata = resolvePrivilegeAndAssertSingleton(Set.of("read_dataset_metadata"));
        assertThat(readDatasetMetadata.predicate.test(EsqlDatasetActionNames.ESQL_GET_DATASET_ACTION_NAME), is(true));
        assertThat(
            readDatasetMetadata.predicate.test(EsqlDatasetActionNames.ESQL_GET_DATASET_ACTION_NAME + randomAlphaOfLengthBetween(1, 8)),
            is(false)
        );
        assertThat(readDatasetMetadata.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        final IndexPrivilege manageDataset = resolvePrivilegeAndAssertSingleton(Set.of("manage_dataset"));
        assertThat(manageDataset.predicate.test(EsqlDatasetActionNames.ESQL_PUT_DATASET_ACTION_NAME), is(true));
        assertThat(manageDataset.predicate.test(EsqlDatasetActionNames.ESQL_GET_DATASET_ACTION_NAME), is(true));
        assertThat(manageDataset.predicate.test(EsqlDatasetActionNames.ESQL_DELETE_DATASET_ACTION_NAME), is(true));
        assertThat(manageDataset.predicate.test(EsqlDatasetActionNames.ESQL_OPEN_DATASET_ACTION_NAME), is(true));
        assertThat(manageDataset.predicate.test(EsqlDatasetActionNames.ESQL_CLOSE_DATASET_ACTION_NAME), is(true));
        assertThat(manageDataset.predicate.test("indices:admin/esql/dataset/other"), is(true));
        assertThat(manageDataset.getSelectorPredicate(), equalTo(IndexComponentSelectorPredicate.DATA));

        assertThat(Automatons.subsetOf(createDataset.automaton, manageDataset.automaton), is(true));
        assertThat(Automatons.subsetOf(deleteDataset.automaton, manageDataset.automaton), is(true));
        assertThat(Automatons.subsetOf(readDatasetMetadata.automaton, manageDataset.automaton), is(true));

        assertThat(Automatons.subsetOf(manageDataset.automaton, resolvePrivilegeAndAssertSingleton(Set.of("all")).automaton), is(true));
        assertThat(Automatons.subsetOf(manageDataset.automaton, resolvePrivilegeAndAssertSingleton(Set.of("manage")).automaton), is(true));
    }

    public void testInvalidPrivilegeErrorMessage() {
        final String unknownPrivilege = randomValueOtherThanMany(
            i -> IndexPrivilege.values().containsKey(i),
            () -> randomAlphaOfLength(10).toLowerCase(Locale.ROOT)
        );

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> IndexPrivilege.resolveBySelectorAccess(Set.of(unknownPrivilege))
        );

        final String expectedFullErrorMessage = "unknown index privilege ["
            + unknownPrivilege
            + "]. a privilege must be either "
            + "one of the predefined fixed indices privileges ["
            + Strings.collectionToCommaDelimitedString(IndexPrivilege.names().stream().sorted().collect(Collectors.toList()))
            + "] or a pattern over one of the available index"
            + " actions";

        assertEquals(expectedFullErrorMessage, exception.getMessage());
    }

    /**
     * The cache is static and shared with other test classes in the same JVM. Start every test with an empty cache of the default size,
     * and leave one behind for whoever runs next.
     */
    @Before
    @After
    public void resetIndexPrivilegeCache() {
        IndexPrivilege.updateConfiguration(Settings.EMPTY);
    }

    public void testResolvedPrivilegesAreCached() {
        final Set<String> names = Set.copyOf(randomSubsetOf(randomIntBetween(2, 5), IndexPrivilege.names()));

        final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(names);
        assertThat(IndexPrivilege.resolveBySelectorAccess(names), sameInstance(resolved));
        // the cache key is the set of names, regardless of the set implementation used by the caller
        assertThat(IndexPrivilege.resolveBySelectorAccess(new HashSet<>(names)), sameInstance(resolved));
        assertThat(IndexPrivilege.resolveBySelectorAccess(new TreeSet<>(names)), sameInstance(resolved));

        final Set<String> otherNames = Set.of("read");
        final Set<IndexPrivilege> otherResolved = IndexPrivilege.resolveBySelectorAccess(otherNames);
        final Cache<Set<String>, IndexPrivilege.CachedPrivileges> cache = IndexPrivilege.getCache();
        final long weight = cache.weight();
        for (int i = 0; i < 3; i++) {
            // alternate lookups so each entry is promoted in the LRU list
            assertThat(IndexPrivilege.resolveBySelectorAccess(names), sameInstance(resolved));
            assertThat(cache.weight(), equalTo(weight));
            assertThat(IndexPrivilege.resolveBySelectorAccess(otherNames), sameInstance(otherResolved));
            assertThat(cache.weight(), equalTo(weight));
        }
    }

    public void testEmptyNamesBypassCache() {
        final Cache<Set<String>, IndexPrivilege.CachedPrivileges> cache = IndexPrivilege.getCache();
        final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(Set.of());
        assertThat(resolved, containsInAnyOrder(sameInstance(IndexPrivilege.NONE)));
        assertThat(cache.count(), equalTo(0));
        assertThat(cache.weight(), equalTo(0L));

        IndexPrivilege.resolveBySelectorAccess(Set.of("read", "write"));
        final long weight = cache.weight();
        assertThat(IndexPrivilege.resolveBySelectorAccess(new HashSet<>()), sameInstance(resolved));
        assertThat(cache.count(), equalTo(1));
        assertThat(cache.weight(), equalTo(weight));

        IndexPrivilege.updateConfiguration(Settings.EMPTY);
        assertThat(IndexPrivilege.resolveBySelectorAccess(Set.of()), sameInstance(resolved));
        assertThat(IndexPrivilege.getCache().count(), equalTo(0));
        assertThat(IndexPrivilege.getCache().weight(), equalTo(0L));
    }

    public void testCacheWeightExcludesSharedPrivileges() {
        final Cache<Set<String>, IndexPrivilege.CachedPrivileges> cache = IndexPrivilege.getCache();
        for (String name : IndexPrivilege.names()) {
            final IndexPrivilege shared = IndexPrivilege.getNamedOrNull(name);
            for (String requestedName : List.of(name, name.toUpperCase(Locale.ROOT))) {
                final Set<String> names = Set.of(requestedName);
                final long previousWeight = cache.weight();
                final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(names);
                assertThat(resolved, containsInAnyOrder(sameInstance(shared)));
                // Only the shared privilege is excluded; the set that holds its reference is still allocated for this entry.
                // Lucene estimates collection storage as an array of references.
                final long expectedWeight = RamUsageEstimator.shallowSizeOfInstance(IndexPrivilege.CachedPrivileges.class)
                    + RamUsageEstimator.sizeOfCollection(names) + RamUsageEstimator.shallowSizeOf(resolved) + RamUsageEstimator
                        .shallowSizeOf(new Object[resolved.size()]);
                assertThat(cache.weight() - previousWeight, equalTo(expectedWeight));
            }
        }
    }

    public void testCacheIsBoundedByMemory() {
        final List<String> allNames = List.copyOf(IndexPrivilege.names());
        // large enough to hold a few resolved privilege sets, small enough that 100 distinct sets do not fit
        final ByteSizeValue maxSize = ByteSizeValue.ofKb(randomIntBetween(100, 500));
        IndexPrivilege.updateConfiguration(Settings.builder().put(IndexPrivilege.CACHE_SIZE_SETTING.getKey(), maxSize).build());
        final Cache<Set<String>, IndexPrivilege.CachedPrivileges> cache = IndexPrivilege.getCache();
        assertThat(cache.count(), equalTo(0));

        final Set<Set<String>> distinctNames = new HashSet<>();
        while (distinctNames.size() < 100) {
            final Set<String> names = Set.copyOf(randomSubsetOf(randomIntBetween(1, allNames.size()), allNames));
            if (distinctNames.add(names) == false) {
                continue;
            }
            final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(names);
            assertThat(resolved, not(empty()));
            assertThat(cache.weight(), lessThanOrEqualTo(maxSize.getBytes()));
        }

        assertThat(cache.count(), lessThan(distinctNames.size()));
        assertThat(cache.stats().getEvictions(), greaterThan(0L));
        assertThat(cache.weight(), lessThanOrEqualTo(maxSize.getBytes()));

        // evicted entries are transparently resolved again
        for (Set<String> names : randomSubsetOf(10, distinctNames)) {
            final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(names);
            assertThat(
                resolved.stream().map(IndexPrivilege::name).flatMap(Set::stream).collect(Collectors.toSet()),
                equalTo(names.stream().map(n -> n.toLowerCase(Locale.ROOT)).collect(Collectors.toSet()))
            );
        }
    }

    public void testCacheAccessorsFollowTheCurrentCache() {
        final ByteSizeValue maxSize = ByteSizeValue.ofMb(randomIntBetween(1, 8));
        IndexPrivilege.updateConfiguration(Settings.builder().put(IndexPrivilege.CACHE_SIZE_SETTING.getKey(), maxSize).build());
        assertThat(IndexPrivilege.cacheMaximumWeightBytes(), equalTo(maxSize.getBytes()));
        assertThat(IndexPrivilege.cacheEntryCount(), equalTo(0));
        assertThat(IndexPrivilege.cacheWeightBytes(), equalTo(0L));

        final Set<String> names = Set.of("read", "write");
        IndexPrivilege.resolveBySelectorAccess(names);
        IndexPrivilege.resolveBySelectorAccess(names);
        assertThat(IndexPrivilege.cacheEntryCount(), equalTo(1));
        assertThat(IndexPrivilege.cacheWeightBytes(), equalTo(IndexPrivilege.getCache().weight()));
        assertThat(IndexPrivilege.cacheWeightBytes(), greaterThan(0L));
        assertThat(IndexPrivilege.cacheStats().getHits(), equalTo(1L));
        assertThat(IndexPrivilege.cacheStats().getMisses(), equalTo(1L));
        assertThat(IndexPrivilege.cacheStats().getEvictions(), equalTo(0L));

        IndexPrivilege.updateConfiguration(Settings.EMPTY);
        assertThat(IndexPrivilege.cacheMaximumWeightBytes(), equalTo(IndexPrivilege.CACHE_SIZE_SETTING.get(Settings.EMPTY).getBytes()));
        assertThat(IndexPrivilege.cacheEntryCount(), equalTo(0));
        assertThat(IndexPrivilege.cacheWeightBytes(), equalTo(0L));
        assertThat(IndexPrivilege.cacheStats().getHits(), equalTo(0L));
    }

    /** Checks the listener with a controlled clock, since the real interval is ten minutes long. */
    public void testEvictionWarningIsThrottled() {
        final AtomicLong clock = new AtomicLong(randomLongBetween(0, 1_000_000_000L));
        final TimeValue interval = TimeValue.timeValueMinutes(10);
        final long entryWeight = randomLongBetween(1, 1 << 20);
        final long maximumWeight = randomLongBetween(entryWeight, 1L << 40);
        final IndexPrivilege.EvictionWarning warning = new IndexPrivilege.EvictionWarning(maximumWeight, interval, clock::get);

        // removals for other reasons are ignored
        assertEvictionWarning(null, () -> {
            for (int i = 0; i < 10; i++) {
                warning.onRemoval(
                    notification(
                        randomFrom(RemovalNotification.RemovalReason.REPLACED, RemovalNotification.RemovalReason.INVALIDATED),
                        entryWeight
                    )
                );
            }
        });
        // the first eviction warns
        assertEvictionWarning(expectedEvictionWarning(1, entryWeight, maximumWeight), () -> evict(warning, entryWeight, 1));
        // then nothing within the interval, however much is evicted
        final int evicted = randomIntBetween(1, 1000);
        assertEvictionWarning(null, () -> {
            evict(warning, entryWeight, evicted);
            clock.addAndGet(interval.nanos() - 1);
            evict(warning, entryWeight, 1);
        });
        // the next warning reports everything evicted since the previous one
        assertEvictionWarning(expectedEvictionWarning(evicted + 2, entryWeight, maximumWeight), () -> {
            clock.addAndGet(1);
            evict(warning, entryWeight, 1);
        });
        // a quiet period leaves nothing to report but the eviction that ends it
        assertEvictionWarning(expectedEvictionWarning(1, entryWeight, maximumWeight), () -> {
            clock.addAndGet(randomLongBetween(interval.nanos(), 10 * interval.nanos()));
            evict(warning, entryWeight, 1);
        });
    }

    /** The real cache reports its evictions to the listener. */
    public void testCacheEvictionsAreReportedToTheWarning() {
        // large enough to hold a few resolved privilege sets, small enough that 100 distinct sets do not fit
        final ByteSizeValue maxSize = ByteSizeValue.ofKb(randomIntBetween(100, 500));
        IndexPrivilege.updateConfiguration(Settings.builder().put(IndexPrivilege.CACHE_SIZE_SETTING.getKey(), maxSize).build());
        assertEvictionWarning(
            EVICTION_WARNING_PREFIX + "1] entries ([*]) because it reached its size limit of [" + maxSize + "]. *",
            () -> {
                final List<String> allNames = List.copyOf(IndexPrivilege.names());
                final Set<Set<String>> distinctNames = new HashSet<>();
                while (distinctNames.size() < 100 && IndexPrivilege.cacheStats().getEvictions() == 0) {
                    final Set<String> names = Set.copyOf(randomSubsetOf(randomIntBetween(2, allNames.size()), allNames));
                    if (distinctNames.add(names)) {
                        IndexPrivilege.resolveBySelectorAccess(names);
                    }
                }
                assertThat(IndexPrivilege.cacheStats().getEvictions(), greaterThan(0L));
            }
        );
    }

    private static final String EVICTION_WARNING_PREFIX = "The index privileges cache evicted [";

    private static String expectedEvictionWarning(long entries, long entryWeight, long maximumWeight) {
        return EVICTION_WARNING_PREFIX
            + entries
            + "] entries (["
            + ByteSizeValue.ofBytes(entries * entryWeight)
            + "]) because it reached its size limit of ["
            + ByteSizeValue.ofBytes(maximumWeight)
            + "]. Evicted entries are resolved again when they are next used, which is CPU intensive."
            + " Consider increasing the value of [xpack.security.authz.index_privileges.cache.size]";
    }

    private static void evict(IndexPrivilege.EvictionWarning warning, long entryWeight, long times) {
        for (long i = 0; i < times; i++) {
            warning.onRemoval(notification(RemovalNotification.RemovalReason.EVICTED, entryWeight));
        }
    }

    private static RemovalNotification<Set<String>, IndexPrivilege.CachedPrivileges> notification(
        RemovalNotification.RemovalReason reason,
        long entryWeight
    ) {
        return new RemovalNotification<>(Set.of("read", "write"), new IndexPrivilege.CachedPrivileges(Set.of(), entryWeight), reason);
    }

    private static void assertEvictionWarning(@Nullable String expectedMessage, Runnable removals) {
        try (var mockLog = MockLog.capture(IndexPrivilege.class)) {
            mockLog.addExpectation(
                expectedMessage == null
                    ? new MockLog.UnseenEventExpectation(
                        "no warning",
                        IndexPrivilege.class.getName(),
                        Level.WARN,
                        EVICTION_WARNING_PREFIX + "*"
                    )
                    : new MockLog.SeenEventExpectation("warning", IndexPrivilege.class.getName(), Level.WARN, expectedMessage)
            );
            removals.run();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testCacheWeightIsEstimatedMemoryOfResolvedPrivileges() {
        final Cache<Set<String>, IndexPrivilege.CachedPrivileges> cache = IndexPrivilege.getCache();
        assertThat(cache.count(), equalTo(0));

        for (Set<String> names : List.of(
            Set.of("read", "write", "manage_failure_store"),
            Set.of("read", "read_failure_store"),
            Set.of("read", "READ"),
            Set.of("indices:data/read/search*")
        )) {
            final long previousWeight = cache.weight();
            final Set<IndexPrivilege> resolved = IndexPrivilege.resolveBySelectorAccess(names);
            // The key, the cached value wrapper, the value set and all privileges are allocated for this entry.
            final long expectedWeight = RamUsageEstimator.shallowSizeOfInstance(IndexPrivilege.CachedPrivileges.class) + RamUsageEstimator
                .sizeOfCollection(names) + RamUsageEstimator.sizeOfCollection(resolved);
            assertThat(cache.weight() - previousWeight, equalTo(expectedWeight));
            for (IndexPrivilege privilege : resolved) {
                if (privilege.name().size() == 1) {
                    final IndexPrivilege named = IndexPrivilege.getNamedOrNull(privilege.name().iterator().next());
                    if (named != null) {
                        // Selector partitioning and case normalization can create privileges equal to, but distinct from, a built-in.
                        assertThat(privilege, equalTo(named));
                        assertThat(privilege, not(sameInstance(named)));
                    }
                }
                // The run automaton backing the predicate dominates the footprint and must be accounted for.
                assertThat(
                    privilege.ramBytesUsed(),
                    greaterThanOrEqualTo(new CharacterRunAutomaton(privilege.getAutomaton()).ramBytesUsed())
                );
            }
        }
    }

    public static IndexPrivilege resolvePrivilegeAndAssertSingleton(Set<String> names) {
        final Set<IndexPrivilege> splitBySelector = IndexPrivilege.resolveBySelectorAccess(names);
        assertThat("expected singleton privilege set but got " + splitBySelector, splitBySelector.size(), equalTo(1));
        return splitBySelector.iterator().next();
    }

}
