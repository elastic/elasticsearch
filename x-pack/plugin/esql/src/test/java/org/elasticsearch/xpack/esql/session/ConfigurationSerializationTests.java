/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.Column;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Map;

import static org.elasticsearch.xpack.esql.ConfigurationTestUtils.randomConfiguration;
import static org.elasticsearch.xpack.esql.ConfigurationTestUtils.randomTables;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class ConfigurationSerializationTests extends AbstractWireSerializingTestCase<Configuration> {

    @Override
    protected Writeable.Reader<Configuration> instanceReader() {
        return in -> new Configuration(
            new BlockStreamInput(in, BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build())
        );
    }

    @Override
    protected Configuration createTestInstance() {
        return randomConfiguration();
    }

    @Override
    protected Configuration mutateInstance(Configuration in) {
        ConfigurationBuilder builder = new ConfigurationBuilder(in);
        switch (between(0, 11)) {
            case 0 -> builder.setting(
                QuerySettings.TIME_ZONE,
                randomValueOtherThan(QuerySettings.TIME_ZONE.get(in.resolvedSettings()), () -> randomZone().normalized())
            );
            case 1 -> builder.now(
                randomValueOtherThan(in.now(), () -> randomInstantBetween(Instant.EPOCH, Instant.ofEpochMilli(Long.MAX_VALUE)))
            );
            case 2 -> builder.locale(randomValueOtherThan(in.locale(), () -> randomLocale(random())));
            case 3 -> builder.username(randomAlphaOfLength(15));
            case 4 -> builder.clusterName(randomAlphaOfLength(15));
            case 5 -> builder.pragmas(
                new QueryPragmas(Settings.builder().put(QueryPragmas.EXCHANGE_BUFFER_SIZE.getKey(), between(1, 10)).build())
            );
            case 6 -> builder.resultTruncationMaxSizeRegular(in.resultTruncationMaxSize(false) + randomIntBetween(3, 10));
            case 7 -> builder.resultTruncationDefaultSizeRegular(in.resultTruncationDefaultSize(false) + randomIntBetween(3, 10));
            case 8 -> builder.query(in.query() + randomAlphaOfLength(2));
            case 9 -> builder.profile(in.profile() == false);
            case 11 -> builder.flattenedKeys(in.flattenedKeys() == false);
            case 10 -> {
                while (true) {
                    Map<String, Map<String, Column>> newTables = null;
                    try {
                        newTables = randomTables();
                        if (false == in.tables().equals(newTables)) {
                            builder.tables(newTables);
                            newTables = null;
                            break;
                        }
                    } finally {
                        if (newTables != null) {
                            Releasables.close(
                                Releasables.wrap(
                                    Iterators.flatMap(
                                        newTables.values().iterator(),
                                        columns -> Iterators.map(columns.values().iterator(), Column::values)
                                    )
                                )
                            );
                        }
                    }
                }
            }
        }
        return builder.build();
    }

    private static Configuration configWithTimeZoneAndApproximation() {
        ResolvedSettings settings = ResolvedSettings.EMPTY.withOverride(QuerySettings.TIME_ZONE, ZoneId.of("Europe/Paris"))
            .withOverride(QuerySettings.APPROXIMATION, new ApproximationSettings(10000, null));
        return new ConfigurationBuilder(randomConfiguration()).resolvedSettings(settings).build();
    }

    public void testCurrentNodesCarrySettingsInResolvedBlockOnly() throws IOException {
        // Tier 1 — both peers understand esql_resolved_settings. Settings cross only in the generic resolvedSettings
        // block; the legacy time_zone/approximation slots are not written. Both values must survive intact.
        Configuration roundTripped = copyInstance(configWithTimeZoneAndApproximation(), TransportVersion.current());
        assertThat(QuerySettings.TIME_ZONE.get(roundTripped.resolvedSettings()), equalTo(ZoneId.of("Europe/Paris")));
        assertThat(QuerySettings.APPROXIMATION.get(roundTripped.resolvedSettings()).rows(), equalTo(10000));
    }

    public void testOldNodeSynthesizesResolvedSettingsFromLegacyWire() throws IOException {
        // Tier 2 — peer predates esql_resolved_settings but has the approximation slot. time_zone + approximation
        // travel in their legacy positional slots and are synthesized back into a ResolvedSettings on read.
        TransportVersion preResolvedSettings = TransportVersionUtils.getPreviousVersion(
            TransportVersion.fromName("esql_resolved_settings")
        );
        Configuration roundTripped = copyInstance(configWithTimeZoneAndApproximation(), preResolvedSettings);
        assertThat(QuerySettings.TIME_ZONE.get(roundTripped.resolvedSettings()), equalTo(ZoneId.of("Europe/Paris")));
        assertThat(QuerySettings.APPROXIMATION.get(roundTripped.resolvedSettings()).rows(), equalTo(10000));
    }

    public void testVeryOldNodeWithoutApproximationSlot() throws IOException {
        // Tier 3 — peer predates even the approximation slot (esql_query_approximation). time_zone still travels in
        // its legacy field-1 slot, but approximation has nowhere to go on the wire and is dropped (back to default).
        TransportVersion preApproximation = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_query_approximation"));
        Configuration roundTripped = copyInstance(configWithTimeZoneAndApproximation(), preApproximation);
        assertThat(QuerySettings.TIME_ZONE.get(roundTripped.resolvedSettings()), equalTo(ZoneId.of("Europe/Paris")));
        assertThat(QuerySettings.APPROXIMATION.get(roundTripped.resolvedSettings()), is(nullValue()));
    }

    public void testParamAnyValueCrossesTheWireAndOldNodesFallBackToTheDefault() throws IOException {
        // param_any_value has no legacy slot: it travels only in the resolvedSettings block, where a peer that predates it
        // reads past it. Such a peer, and one that predates the block, get the default.
        ResolvedSettings settings = ResolvedSettings.EMPTY.withOverride(QuerySettings.PARAM_ANY_VALUE, "custom");
        Configuration configuration = new ConfigurationBuilder(randomConfiguration()).resolvedSettings(settings).build();

        Configuration roundTripped = copyInstance(configuration, TransportVersion.current());
        assertThat(QuerySettings.PARAM_ANY_VALUE.get(roundTripped.resolvedSettings()), equalTo("custom"));

        TransportVersion preResolvedSettings = TransportVersionUtils.getPreviousVersion(
            TransportVersion.fromName("esql_resolved_settings")
        );
        Configuration old = copyInstance(configuration, preResolvedSettings);
        assertThat(QuerySettings.PARAM_ANY_VALUE.get(old.resolvedSettings()), equalTo("__ANY__"));
    }

    /**
     * Only the coordinator analyzes a query, so {@code unlimitedResults} stays off the wire and a node that reads a configuration
     * never returns unlimited results.
     */
    public void testUnlimitedResultsIsNotSerialized() throws IOException {
        Configuration configuration = randomConfiguration().withUnlimitedResults(true);
        assertThat(configuration.unlimitedResults(), is(true));
        assertThat(copyInstance(configuration, TransportVersion.current()).unlimitedResults(), is(false));
        assertThat(configuration.withUnlimitedResults(false).unlimitedResults(), is(false));
    }

    public void testFlattenedKeys() throws IOException {
        Configuration configuration = randomConfiguration().withFlattenedKeys(true);
        assertThat(copyInstance(configuration, TransportVersion.current()).flattenedKeys(), is(true));
        TransportVersion older = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_flattened_keys"));
        assertThat(copyInstance(configuration, older).flattenedKeys(), is(false));
        assertThat(configuration.flattenedKeys(older), is(false));
        assertThat(configuration.flattenedKeys(TransportVersion.current()), is(true));
    }
}
