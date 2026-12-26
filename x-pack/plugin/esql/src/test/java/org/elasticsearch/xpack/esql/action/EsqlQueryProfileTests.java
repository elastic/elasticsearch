/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class EsqlQueryProfileTests extends AbstractWireSerializingTestCase<EsqlQueryProfile> {

    @Override
    protected Writeable.Reader<EsqlQueryProfile> instanceReader() {
        return EsqlQueryProfile::readFrom;
    }

    @Override
    protected EsqlQueryProfile createTestInstance() {
        return new EsqlQueryProfile(
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomTimeSpan(),
            randomIntBetween(0, 100),
            randomIntBetween(0, 100),
            randomIntBetween(0, 1000),
            randomNonNegativeLong(),
            randomFrom(UnmappedResolution.values()),
            randomIntBetween(0, 100),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomIntBetween(0, 1000),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomBoolean() ? null : randomFrom(EsqlQueryProfile.ExternalListingMode.values()),
            randomIntBetween(0, 100),
            randomIntBetween(0, 100)
        );
    }

    @Override
    protected EsqlQueryProfile mutateInstance(EsqlQueryProfile instance) throws IOException {
        TimeSpan query = instance.total().timeSpan();
        TimeSpan planning = instance.planning().timeSpan();
        TimeSpan parsing = instance.parsing().timeSpan();
        TimeSpan viewResolution = instance.viewResolution().timeSpan();
        TimeSpan datasetResolution = instance.datasetResolution().timeSpan();
        TimeSpan preAnalysis = instance.preAnalysis().timeSpan();
        TimeSpan indicesResolutionMarker = instance.indicesResolutionMarker().timeSpan();
        TimeSpan enrichResolutionMarker = instance.enrichResolutionMarker().timeSpan();
        TimeSpan inferenceResolutionMarker = instance.inferenceResolutionMarker().timeSpan();
        TimeSpan analysis = instance.analysis().timeSpan();
        int fieldCapsCalls = instance.fieldCapsCalls();
        int filesScanned = instance.filesScanned();
        int splitsScanned = instance.splitsScanned();
        long bytesPlanned = instance.bytesPlanned();
        long bytesScanned = instance.bytesScanned();
        UnmappedResolution unmappedResolution = instance.unmappedResolution();
        int externalWarmAggregates = instance.externalWarmAggregates();
        long splitDiscovery = instance.splitDiscoveryNanos();
        long splitDiscoveryCpu = instance.splitDiscoveryCpuNanos();
        long externalPlanningBytes = instance.externalPlanningBytesRead();
        long externalPlanningRequests = instance.externalPlanningRequests();
        long externalResolutionBytes = instance.externalResolutionBytesRead();
        long externalResolutionRequests = instance.externalResolutionRequests();
        int splitDiscoveryProbes = instance.splitDiscoveryProbes();
        long planningCpu = instance.planningCpuNanos();
        EsqlQueryProfile.ExternalListingMode externalListingMode = instance.externalListingMode();
        int externalListingRefillPages = instance.externalListingRefillPages();
        int externalListingEmptyWaits = instance.externalListingEmptyWaits();
        switch (randomIntBetween(0, 27)) {
            case 0 -> query = randomValueOtherThan(query, EsqlQueryProfileTests::randomTimeSpan);
            case 1 -> planning = randomValueOtherThan(planning, EsqlQueryProfileTests::randomTimeSpan);
            case 2 -> parsing = randomValueOtherThan(parsing, EsqlQueryProfileTests::randomTimeSpan);
            case 3 -> viewResolution = randomValueOtherThan(viewResolution, EsqlQueryProfileTests::randomTimeSpan);
            case 4 -> datasetResolution = randomValueOtherThan(datasetResolution, EsqlQueryProfileTests::randomTimeSpan);
            case 5 -> preAnalysis = randomValueOtherThan(preAnalysis, EsqlQueryProfileTests::randomTimeSpan);
            case 6 -> indicesResolutionMarker = randomValueOtherThan(indicesResolutionMarker, EsqlQueryProfileTests::randomTimeSpan);
            case 7 -> enrichResolutionMarker = randomValueOtherThan(enrichResolutionMarker, EsqlQueryProfileTests::randomTimeSpan);
            case 8 -> inferenceResolutionMarker = randomValueOtherThan(inferenceResolutionMarker, EsqlQueryProfileTests::randomTimeSpan);
            case 9 -> analysis = randomValueOtherThan(analysis, EsqlQueryProfileTests::randomTimeSpan);
            case 10 -> fieldCapsCalls = randomValueOtherThan(fieldCapsCalls, () -> randomIntBetween(0, 100));
            case 11 -> filesScanned = randomValueOtherThan(filesScanned, () -> randomIntBetween(0, 100));
            case 12 -> splitsScanned = randomValueOtherThan(splitsScanned, () -> randomIntBetween(0, 1000));
            case 13 -> bytesPlanned = randomValueOtherThan(bytesPlanned, ESTestCase::randomNonNegativeLong);
            case 14 -> unmappedResolution = randomValueOtherThan(unmappedResolution, () -> randomFrom(UnmappedResolution.values()));
            case 15 -> externalWarmAggregates = randomValueOtherThan(externalWarmAggregates, () -> randomIntBetween(0, 100));
            case 16 -> splitDiscovery = randomValueOtherThan(splitDiscovery, ESTestCase::randomNonNegativeLong);
            case 17 -> splitDiscoveryCpu = randomValueOtherThan(splitDiscoveryCpu, ESTestCase::randomNonNegativeLong);
            case 18 -> externalPlanningBytes = randomValueOtherThan(externalPlanningBytes, ESTestCase::randomNonNegativeLong);
            case 19 -> externalPlanningRequests = randomValueOtherThan(externalPlanningRequests, ESTestCase::randomNonNegativeLong);
            case 20 -> externalResolutionBytes = randomValueOtherThan(externalResolutionBytes, ESTestCase::randomNonNegativeLong);
            case 21 -> externalResolutionRequests = randomValueOtherThan(externalResolutionRequests, ESTestCase::randomNonNegativeLong);
            case 22 -> splitDiscoveryProbes = randomValueOtherThan(splitDiscoveryProbes, () -> randomIntBetween(0, 1000));
            case 23 -> planningCpu = randomValueOtherThan(planningCpu, ESTestCase::randomNonNegativeLong);
            case 24 -> bytesScanned = randomValueOtherThan(bytesScanned, ESTestCase::randomNonNegativeLong);
            case 25 -> externalListingMode = randomValueOtherThan(
                externalListingMode,
                () -> randomBoolean() ? null : randomFrom(EsqlQueryProfile.ExternalListingMode.values())
            );
            case 26 -> externalListingRefillPages = randomValueOtherThan(externalListingRefillPages, () -> randomIntBetween(0, 100));
            case 27 -> externalListingEmptyWaits = randomValueOtherThan(externalListingEmptyWaits, () -> randomIntBetween(0, 100));
        }
        return new EsqlQueryProfile(
            query,
            planning,
            parsing,
            viewResolution,
            datasetResolution,
            preAnalysis,
            indicesResolutionMarker,
            enrichResolutionMarker,
            inferenceResolutionMarker,
            analysis,
            fieldCapsCalls,
            filesScanned,
            splitsScanned,
            bytesPlanned,
            unmappedResolution,
            externalWarmAggregates,
            splitDiscovery,
            splitDiscoveryCpu,
            externalPlanningBytes,
            externalPlanningRequests,
            externalResolutionBytes,
            externalResolutionRequests,
            splitDiscoveryProbes,
            planningCpu,
            bytesScanned,
            externalListingMode,
            externalListingRefillPages,
            externalListingEmptyWaits
        );
    }

    public void testPlanningCpuNanosIsAlwaysEmitted() throws IOException {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        assertEquals(0L, profile.planningCpuNanos());
        profile.planningCpuNanos(12L);
        assertEquals(12L, profile.planningCpuNanos());
        assertThat(toJson(profile), containsString("\"planning_cpu_nanos\":12"));
        assertThat(toJson(new EsqlQueryProfile()), containsString("\"planning_cpu_nanos\":0"));
    }

    /**
     * Like {@code planning_cpu_nanos}, the CPU is one of the four billed CPU components, and its wall time is what it is compared
     * with: a zero must be told from an absent field.
     */
    public void testSplitDiscoveryTimesAreAlwaysEmitted() throws IOException {
        // a query that reads no external source, or whose split discovery costs nothing (e.g. Parquet answered from the footer)
        EsqlQueryProfile none = new EsqlQueryProfile();
        assertEquals(0L, none.splitDiscoveryCpuNanos());
        assertEquals(0L, none.splitDiscoveryNanos());
        String zeros = toJson(none);
        assertThat(zeros, containsString("\"split_discovery_cpu_nanos\":0"));
        assertThat(zeros, containsString("\"split_discovery_nanos\":0"));

        EsqlQueryProfile withTimes = new EsqlQueryProfile();
        withTimes.addSplitDiscoveryCpuNanos(12L);
        withTimes.addSplitDiscoveryNanos(34L);
        String json = toJson(withTimes);
        assertThat(json, containsString("\"split_discovery_cpu_nanos\":12"));
        assertThat(json, containsString("\"split_discovery_nanos\":34"));
    }

    /** A coordinator that gets the profile of an older node reads 0 for the field, and writes the 0. */
    public void testSplitDiscoveryCpuNanosNotSentToOlderNodesIsEmittedAsZero() throws IOException {
        EsqlQueryProfile profile = createTestInstance();
        TransportVersion older = TransportVersionUtils.randomVersionNotSupporting(
            TransportVersion.fromName("esql_split_discovery_cpu_nanos")
        );
        EsqlQueryProfile copy = copyInstance(profile, older);
        assertEquals(0L, copy.splitDiscoveryCpuNanos());
        assertThat(toJson(copy), containsString("\"split_discovery_cpu_nanos\":0"));
    }

    public void testPlanningCpuNanosNotSentToOlderNodes() throws IOException {
        EsqlQueryProfile profile = createTestInstance();
        TransportVersion older = TransportVersionUtils.randomVersionNotSupporting(EsqlQueryProfile.ESQL_PLANNING_CPU_NANOS);
        EsqlQueryProfile copy = copyInstance(profile, older);
        assertEquals(0L, copy.planningCpuNanos());
    }

    /** An older node knows only the planned size: the bytes actually read stay behind, the planned ones still travel. */
    public void testBytesScannedNotSentToOlderNodes() throws IOException {
        EsqlQueryProfile profile = createTestInstance();
        TransportVersion older = TransportVersionUtils.randomVersionNotSupporting(DriverCompletionInfo.ESQL_EXTERNAL_BYTES_SCANNED);
        assertEquals(0L, copyInstance(profile, older).bytesScanned());
        TransportVersion newer = TransportVersionUtils.randomVersionSupporting(DriverCompletionInfo.ESQL_EXTERNAL_BYTES_SCANNED);
        EsqlQueryProfile copy = copyInstance(profile, newer);
        assertEquals(profile.bytesScanned(), copy.bytesScanned());
        assertEquals(profile.bytesPlanned(), copy.bytesPlanned());
    }

    /** Bytes read are set from the query total, and are told apart from the size planned at split discovery. */
    public void testBytesScannedIsWhatWasReadNotWhatWasPlanned() throws IOException {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalScanStats(2, 4, 2048L);
        assertEquals(0L, profile.bytesScanned());
        assertThat(toJson(profile), not(containsString("bytes_scanned")));

        profile.bytesScanned(700L);
        profile.bytesScanned(512L);
        assertEquals(512L, profile.bytesScanned());
        assertEquals(2048L, profile.bytesPlanned());
        String json = toJson(profile);
        assertThat(json, containsString("\"bytes_planned\":2048"));
        assertThat(json, containsString("\"bytes_scanned\":512"));
    }

    public void testAddExternalScanStatsIsAdditive() {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalScanStats(2, 5, 1000L);
        profile.addExternalScanStats(3, 7, 500L);
        assertEquals(5, profile.filesScanned());
        assertEquals(12, profile.splitsScanned());
        assertEquals(1500L, profile.bytesPlanned());
    }

    public void testScanStatsOnlyEmittedWhenSplitsScanned() throws IOException {
        EsqlQueryProfile withoutScan = new EsqlQueryProfile();
        assertThat(toJson(withoutScan), not(containsString("splits_scanned")));

        EsqlQueryProfile withScan = new EsqlQueryProfile();
        withScan.addExternalScanStats(2, 4, 2048L);
        String json = toJson(withScan);
        assertThat(json, containsString("\"files_scanned\":2"));
        assertThat(json, containsString("\"splits_scanned\":4"));
        assertThat(json, containsString("\"bytes_planned\":2048"));
    }

    public void testFileAndByteScanStatsOmittedWhenSourceCannotReportThem() throws IOException {
        // Connector sources like Arrow Flight report splits but no file or byte accounting.
        EsqlQueryProfile connectorScan = new EsqlQueryProfile();
        connectorScan.addExternalScanStats(0, 4, 0L);
        String json = toJson(connectorScan);
        assertThat(json, containsString("\"splits_scanned\":4"));
        assertThat(json, not(containsString("files_scanned")));
        assertThat(json, not(containsString("bytes_planned")));
        assertThat(json, not(containsString("bytes_scanned")));
    }

    public void testUnmappedFieldsLoadEmittedWhenEnabled() throws IOException {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.setUnmappedResolution(UnmappedResolution.LOAD);
        assertThat(toJson(profile), containsString("\"unmapped_fields\":\"load\""));
    }

    public void testUnmappedFieldsNullifyEmitted() throws IOException {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.setUnmappedResolution(UnmappedResolution.NULLIFY);
        assertThat(toJson(profile), containsString("\"unmapped_fields\":\"nullify\""));
    }

    public void testUnmappedFieldsDefaultEmittedByDefault() throws IOException {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        assertThat(toJson(profile), containsString("\"unmapped_fields\":\"default\""));
    }

    public void testWarmAggregatesIsAdditive() {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalWarmAggregates(2);
        profile.addExternalWarmAggregates(3);
        assertEquals(5, profile.externalWarmAggregates());
    }

    public void testExternalPlanningIoOmittedWhenZero() throws IOException {
        EsqlQueryProfile empty = new EsqlQueryProfile();
        assertThat(toJson(empty), not(containsString("planning_bytes_read")));
        assertThat(toJson(empty), not(containsString("planning_requests")));
        assertThat(toJson(empty), not(containsString("external_resolution_bytes_read")));
        assertThat(toJson(empty), not(containsString("external_resolution_requests")));

        EsqlQueryProfile withIo = new EsqlQueryProfile();
        withIo.addExternalPlanningIo(128L, 3L);
        String json = toJson(withIo);
        assertThat(json, containsString("\"planning_bytes_read\":128"));
        assertThat(json, containsString("\"planning_requests\":3"));
    }

    public void testResolutionIoFoldThenPlanningFold() {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        try (var ignored = ExternalPlanningIo.activate(reservation.planningIo())) {
            ExternalPlanningIo.addMetadataGet(93);
            ExternalPlanningIo.addStreamBytes(7);
        }
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.foldResolutionIo(reservation);
        assertEquals(100L, profile.externalResolutionBytesRead());
        assertEquals(1L, profile.externalResolutionRequests());
        assertEquals(100L, profile.externalPlanningBytesRead());
        assertEquals(1L, profile.externalPlanningRequests());

        try (var ignored = ExternalPlanningIo.activate(reservation.planningIo())) {
            ExternalPlanningIo.addMetadataGet(16);
        }
        profile.foldPlanningIo(reservation);
        assertEquals("resolution fold must stay at the first snapshot", 100L, profile.externalResolutionBytesRead());
        assertEquals(116L, profile.externalPlanningBytesRead());
        assertEquals(2L, profile.externalPlanningRequests());
    }

    public void testResolutionIoOmittedWhenZero() throws IOException {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalResolutionIo(64L, 2L);
        String json = toJson(profile);
        assertThat(json, containsString("\"external_resolution_bytes_read\":64"));
        assertThat(json, containsString("\"external_resolution_requests\":2"));
    }

    public void testWarmAggregatesOnlyEmittedWhenServedWarm() throws IOException {
        EsqlQueryProfile notWarm = new EsqlQueryProfile();
        assertThat(toJson(notWarm), not(containsString("external_warm_aggregates")));

        EsqlQueryProfile warm = new EsqlQueryProfile();
        warm.addExternalWarmAggregates(2);
        assertThat(toJson(warm), containsString("\"external_warm_aggregates\":2"));
    }

    public void testSplitDiscoveryProbesIsAdditive() {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addSplitDiscoveryProbes(4);
        profile.addSplitDiscoveryProbes(12);
        assertEquals(16, profile.splitDiscoveryProbes());
    }

    public void testSplitDiscoveryProbesOnlyEmittedWhenIssued() throws IOException {
        EsqlQueryProfile none = new EsqlQueryProfile();
        assertThat(toJson(none), not(containsString("split_discovery_probes")));

        EsqlQueryProfile withProbes = new EsqlQueryProfile();
        withProbes.addSplitDiscoveryProbes(16);
        assertThat(toJson(withProbes), containsString("\"split_discovery_probes\":16"));
    }

    public void testPagedListingProfileOmittedWhenAbsentAndFollowsMaxMode() throws IOException {
        EsqlQueryProfile empty = new EsqlQueryProfile();
        String emptyJson = toJson(empty);
        assertThat(emptyJson, not(containsString(EsqlQueryProfile.EXTERNAL_LISTING_MODE)));
        assertThat(emptyJson, not(containsString(EsqlQueryProfile.EXTERNAL_LISTING_REFILL_PAGES)));
        assertThat(emptyJson, not(containsString(EsqlQueryProfile.EXTERNAL_LISTING_EMPTY_WAITS)));

        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.recordExternalListingMode(EsqlQueryProfile.ExternalListingMode.PAGED_LOCAL);
        profile.recordExternalListingMode(EsqlQueryProfile.ExternalListingMode.EAGER);
        assertEquals(EsqlQueryProfile.ExternalListingMode.PAGED_LOCAL, profile.externalListingMode());
        profile.recordExternalListingMode(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER);
        profile.recordExternalListingMode(EsqlQueryProfile.ExternalListingMode.PAGED_LOCAL);
        assertEquals(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER, profile.externalListingMode());
        profile.addExternalListingRefillPages(3);
        profile.addExternalListingEmptyWaits(2);

        String json = toJson(profile);
        assertThat(json, containsString("\"external_listing_mode\":\"paged_broker\""));
        assertThat(json, containsString("\"external_listing_refill_pages\":3"));
        assertThat(json, containsString("\"external_listing_empty_waits\":2"));

        TransportVersion version = TransportVersion.fromName("esql_paged_listing_profile");
        TransportVersion older = TransportVersionUtils.randomVersionNotSupporting(version);
        EsqlQueryProfile olderCopy = copyInstance(profile, older);
        assertNull(olderCopy.externalListingMode());
        assertEquals(0, olderCopy.externalListingRefillPages());
        assertEquals(0, olderCopy.externalListingEmptyWaits());
        String olderJson = toJson(olderCopy);
        assertThat(olderJson, not(containsString(EsqlQueryProfile.EXTERNAL_LISTING_MODE)));
        assertThat(olderJson, not(containsString(EsqlQueryProfile.EXTERNAL_LISTING_REFILL_PAGES)));
        assertThat(olderJson, not(containsString(EsqlQueryProfile.EXTERNAL_LISTING_EMPTY_WAITS)));

        TransportVersion newer = TransportVersionUtils.randomVersionSupporting(version);
        EsqlQueryProfile newerCopy = copyInstance(profile, newer);
        assertEquals(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER, newerCopy.externalListingMode());
        assertEquals(3, newerCopy.externalListingRefillPages());
        assertEquals(2, newerCopy.externalListingEmptyWaits());
    }

    public void testFoldCompletionExternalStatsFoldsRefillsWithoutDoubleCountingPageOne() {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        try (var ignored = ExternalPlanningIo.activate(reservation.planningIo())) {
            ExternalPlanningIo.addMetadataGet(100);
        }
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalScanStats(2, 3, 500L);
        profile.foldPlanningIo(reservation);
        assertEquals(100L, profile.externalPlanningBytesRead());
        assertEquals(1L, profile.externalPlanningRequests());

        try (var ignored = ExternalPlanningIo.activate(reservation.planningIo())) {
            ExternalPlanningIo.addMetadataGet(40);
        }
        reservation.planningIo().addRefillScanStats(4, 6, 1200L);
        reservation.planningIo().incRefillPages();
        reservation.planningIo().incRefillPages();
        reservation.planningIo().incRefillEmptyWaits();

        profile.foldCompletionExternalStats(reservation);
        assertEquals(6, profile.filesScanned());
        assertEquals(9, profile.splitsScanned());
        assertEquals(1700L, profile.bytesPlanned());
        assertEquals(140L, profile.externalPlanningBytesRead());
        assertEquals(2L, profile.externalPlanningRequests());
        assertEquals(2, profile.externalListingRefillPages());
        assertEquals(1, profile.externalListingEmptyWaits());

        profile.foldCompletionExternalStats(reservation);
        assertEquals(6, profile.filesScanned());
        assertEquals(9, profile.splitsScanned());
        assertEquals(1700L, profile.bytesPlanned());
        assertEquals(140L, profile.externalPlanningBytesRead());
        assertEquals(2L, profile.externalPlanningRequests());
        assertEquals(2, profile.externalListingRefillPages());
        assertEquals(1, profile.externalListingEmptyWaits());

        profile.foldCompletionExternalStats(null);
        assertEquals(6, profile.filesScanned());
    }

    public void testExternalScanStatsSaturatesAcrossPageOneAndRefills() throws IOException {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalScanStats(Integer.MAX_VALUE - 2, Integer.MAX_VALUE - 3, 500L);
        reservation.planningIo().addRefillScanStats(10, 10, 200L);

        profile.foldCompletionExternalStats(reservation);
        assertEquals(Integer.MAX_VALUE, profile.filesScanned());
        assertEquals(Integer.MAX_VALUE, profile.splitsScanned());
        assertEquals(700L, profile.bytesPlanned());
        String json = toJson(profile);
        assertThat(json, containsString("\"files_scanned\":" + Integer.MAX_VALUE));
        assertThat(json, containsString("\"splits_scanned\":" + Integer.MAX_VALUE));
    }

    public void testExternalBytesPlannedAndPlanningIoSaturateWithoutWrapping() throws IOException {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.addExternalScanStats(1, 1, 0L);
        profile.addExternalPlanningIo(Long.MAX_VALUE, 1L);
        reservation.planningIo().addRefillScanStats(1, 1, Long.MAX_VALUE);
        reservation.planningIo().addRefillScanStats(1, 1, Long.MAX_VALUE);
        reservation.planningIo().addRefillScanStats(1, 1, 2L);
        try (var ignored = ExternalPlanningIo.activate(reservation.planningIo())) {
            ExternalPlanningIo.addMetadataGet(Long.MAX_VALUE);
            ExternalPlanningIo.addMetadataGet(2L);
        }

        profile.foldCompletionExternalStats(reservation);
        assertEquals(4, profile.filesScanned());
        assertEquals(4, profile.splitsScanned());
        assertEquals(Long.MAX_VALUE, profile.bytesPlanned());
        assertEquals(Long.MAX_VALUE, profile.externalPlanningBytesRead());
        String json = toJson(profile);
        assertThat(json, containsString("\"bytes_planned\":" + Long.MAX_VALUE));
        assertThat(json, containsString("\"planning_bytes_read\":" + Long.MAX_VALUE));
    }

    public void testDiskCacheStatsNotSentToOlderNodesAndPreservesFutureKeys() throws IOException {
        Map<String, Object> cache = Map.of(
            "metadata",
            Map.of("hits", 4L, "bytes_from_cache", 2048L, "misses", 1L, "bytes_from_source", 512L, "future_key", 7L)
        );
        EsqlQueryProfile profile = new EsqlQueryProfile(
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            0,
            0,
            0,
            0L,
            UnmappedResolution.DEFAULT,
            0,
            0L,
            0L,
            0L,
            0L,
            0L,
            0L,
            0,
            0L,
            0L,
            null,
            0,
            0,
            cache
        );
        TransportVersion older = TransportVersionUtils.randomVersionNotSupporting(EsqlQueryProfile.ESQL_EXTERNAL_DISK_CACHE_PROFILE);
        EsqlQueryProfile oldCopy = copyInstance(profile, older);
        assertEquals(Map.of(), oldCopy.cache());
        assertThat(toJson(oldCopy), not(containsString("\"cache\"")));

        TransportVersion newer = TransportVersionUtils.randomVersionSupporting(EsqlQueryProfile.ESQL_EXTERNAL_DISK_CACHE_PROFILE);
        EsqlQueryProfile newCopy = copyInstance(profile, newer);
        assertEquals(cache, newCopy.cache());
        String json = toJson(newCopy);
        assertThat(json, containsString("\"cache\":{"));
        assertThat(json, containsString("\"future_key\":7"));
    }

    public void testFoldPlanningIoFoldsDiskCacheStatsWithoutDoubleCounting() throws IOException {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        EsqlQueryProfile profile = new EsqlQueryProfile();
        reservation.planningIo().diskCacheStats().recordMetadataMiss();
        reservation.planningIo().diskCacheStats().recordMetadataBytesFromSource(512L);
        reservation.planningIo().diskCacheStats().recordMetadataWrite(512L);

        profile.foldResolutionIo(reservation);
        profile.foldPlanningIo(reservation);
        profile.foldCompletionExternalStats(reservation);

        @SuppressWarnings("unchecked")
        Map<String, Object> metadata = (Map<String, Object>) profile.cache().get(DiskCacheStats.SECTION_METADATA);
        assertEquals(1L, metadata.get(DiskCacheStats.MISSES));
        assertEquals(512L, metadata.get(DiskCacheStats.BYTES_FROM_SOURCE));
        assertEquals(1L, metadata.get(DiskCacheStats.WRITES));
        assertEquals(512L, metadata.get(DiskCacheStats.BYTES_WRITTEN));
        assertThat(toJson(profile), containsString("\"cache\":{"));
    }

    public void testWireAndLocalCacheMergeAddsKnownCountersAndPreservesUnknownKeys() throws IOException {
        Map<String, Object> wireCache = Map.of(
            DiskCacheStats.SECTION_METADATA,
            Map.of(DiskCacheStats.HITS, 4L, DiskCacheStats.BYTES_FROM_CACHE, 2048L, "future_key", 7L)
        );
        EsqlQueryProfile remote = new EsqlQueryProfile(
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            0,
            0,
            0,
            0L,
            UnmappedResolution.DEFAULT,
            0,
            0L,
            0L,
            0L,
            0L,
            0L,
            0L,
            0,
            0L,
            0L,
            null,
            0,
            0,
            wireCache
        );
        TransportVersion newer = TransportVersionUtils.randomVersionSupporting(EsqlQueryProfile.ESQL_EXTERNAL_DISK_CACHE_PROFILE);
        // Deserialize from wire, fold local counters, then re-serialize and render XContent.
        EsqlQueryProfile profile = copyInstance(remote, newer);
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        reservation.planningIo().diskCacheStats().recordMetadataHit(512L);
        reservation.planningIo().diskCacheStats().recordMetadataMiss();
        reservation.planningIo().diskCacheStats().recordMetadataBytesFromSource(256L);
        profile.foldPlanningIo(reservation);

        EsqlQueryProfile roundTripped = copyInstance(profile, newer);
        @SuppressWarnings("unchecked")
        Map<String, Object> metadata = (Map<String, Object>) roundTripped.cache().get(DiskCacheStats.SECTION_METADATA);
        assertEquals(5L, metadata.get(DiskCacheStats.HITS));
        assertEquals(2560L, metadata.get(DiskCacheStats.BYTES_FROM_CACHE));
        assertEquals(1L, metadata.get(DiskCacheStats.MISSES));
        assertEquals(256L, metadata.get(DiskCacheStats.BYTES_FROM_SOURCE));
        assertEquals(7L, metadata.get("future_key"));
        String json = toJson(roundTripped);
        assertThat(json, containsString("\"hits\":5"));
        assertThat(json, containsString("\"future_key\":7"));
    }

    private static String toJson(EsqlQueryProfile profile) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            profile.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            return Strings.toString(builder);
        }
    }

    private static TimeSpan randomTimeSpan() {
        return randomBoolean()
            ? new TimeSpan(randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong())
            : null;
    }
}
