/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.compute.operator.DriverStatus.ESQL_DRIVER_NANOS;

/**
 * Information returned when one of more {@link Driver}s is completed.
 * @param documentsFound The number of documents found by all lucene queries performed by these drivers.
 * @param valuesLoaded The number of values loaded from lucene for all drivers. This is
 *                     <strong>roughly</strong> the number of documents times the number of
 *                     fields per document. Except {@code null} values don't count.
 *                     And multivalued fields count as many times as there are values.
 * @param rowsEmitted Total rows emitted by source operators across all drivers.
 * @param bytesRead Total bytes read across all drivers. Includes pre-decompression bytes pulled from
 *                  external storage by external-source operators, bytes read by Lucene-source and
 *                  values-source operators on worker threads, and planner-time Lucene directory I/O
 *                  on the data node SEARCH thread (query rewriting, weight construction,
 *                  {@code SearchStats} field lookups, sort builders, etc.).
 *                  TODO: Lookup join streaming reads are not included yet here.
 * @param externalBytesRead The part of {@code bytesRead} that external-source operators pulled from external storage:
 *                          no Lucene and no planner reads. Summed from the operator statuses, so it does not depend on
 *                          {@code driverProfiles} being collected. From a node that predates it, it is summed from
 *                          that node's {@code driverProfiles}, so 0 when the query is not profiled.
 *                          TODO: deferred column extraction does not meter its reads, here or in {@code bytesRead}.
 * @param readNanos Total wall time format readers spent reading on producer threads, in nanoseconds.
 *                  Lucene contributes 0; only external-source operators populate this.
 * @param readCpuNanos Total CPU time format readers spent on producer threads (no IO wait), in nanoseconds.
 *                     Lucene contributes 0; only external-source operators populate this.
 * @param cpuNanos Total thread CPU time across all drivers (sum of per-driver {@link DriverProfile#cpuNanos()}).
 *                 Excludes time spent waiting for a core, GC pauses and time blocked inside an operator. Includes
 *                 the thread CPU time operators used on other threads ({@link DriverContext#meteredCpu}).
 * @param driverNanos Total time drivers held a thread (sum of per-driver {@link DriverProfile#driverNanos()}).
 *                    Includes time spent waiting for a core, GC pauses and time blocked inside an operator.
 * @param searchLoad The search load charged for this work, by the drivers and by other compute tasks such as parallel
 *                   workers, the part of it the threads spent on CPU, and the time the query waited on the nodes of this
 *                   work with tasks queued and none running.
 * @param peakMemoryBytes The most memory the query held at once on one of the nodes of this work.
 * @param driverProfiles {@link DriverProfile}s from each driver. These are fairly cheap to build but
 *                          not free so this will be empty if the {@code profile} option was not set in
 *                          the request.
 * @param capturedSourceMetadata Per-file flat {@code _stats.*} metadata contributions captured during
 *                               data-node execution and shipped back so the coordinator can merge and
 *                               enrich its {@code SchemaCacheEntry} for the next query. Keyed by file
 *                               path; the value is the list of contributions from each operator/driver
 *                               that touched the file (per-stripe for parallel parsing, per-split for
 *                               macro-splits). The actual merge is intentionally deferred to esql-side
 *                               consumers because the merge algorithm lives in
 *                               {@code SourceStatisticsSerializer.mergeStatistics} which depends on
 *                               esql-module types this compute module cannot reach.
 * @param partial Whether any driver returned partial results because a lenient policy dropped data during
 *                the read (e.g. a {@code external_max_record_size} truncation under a non-strict {@code error_mode})
 *                or async STOP cut a running read.
 *                OR-aggregated across drivers/nodes and consumed by the coordinator to flip the response's
 *                {@code is_partial} flag — the structured counterpart of the client-visible truncation warning.
 * @param warnings Fully-formatted warning strings accumulated per driver into each {@link DriverContext}'s sink
 *                 during execution. Deduplicated across drivers: each unique warning string appears at most once.
 * @param approximationApplied Whether query approximation was applied on this node. If query approximation is enabled,
 *                             applying it may be skipped when the query can be efficiently pushed down to Lucene.
 */
public record DriverCompletionInfo(
    long documentsFound,
    long valuesLoaded,
    long rowsEmitted,
    long bytesRead,
    long externalBytesRead,
    long readNanos,
    long readCpuNanos,
    long cpuNanos,
    long driverNanos,
    SearchLoadMetrics searchLoad,
    long peakMemoryBytes,
    List<DriverProfile> driverProfiles,
    List<PlanProfile> planProfiles,
    Map<String, List<Map<String, Object>>> capturedSourceMetadata,
    boolean partial,
    boolean approximationApplied,
    Set<String> warnings
) implements Writeable {

    /**
     * Completion info we use when we didn't properly complete any drivers.
     * Usually this is returned with an error, but it's also used when receiving
     * responses from very old nodes.
     */
    public static final DriverCompletionInfo EMPTY = new DriverCompletionInfo(
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        SearchLoadMetrics.EMPTY,
        0L,
        List.of(),
        List.of(),
        Map.of(),
        false,
        false,
        Set.of()
    );

    public DriverCompletionInfo {
        capturedSourceMetadata = capturedSourceMetadata == null ? Map.of() : capturedSourceMetadata;
        warnings = warnings == null ? Set.of() : warnings;
    }

    public DriverCompletionInfo withoutApproximationApplied() {
        if (approximationApplied == false) {
            return this;
        }
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            driverProfiles,
            planProfiles,
            capturedSourceMetadata,
            partial,
            false,
            warnings
        );
    }

    /**
     * Returns a copy whose peak memory is at least {@code peakMemoryBytes}.
     */
    public DriverCompletionInfo withPeakMemory(long peakMemoryBytes) {
        if (peakMemoryBytes <= this.peakMemoryBytes) {
            return this;
        }
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            driverProfiles,
            planProfiles,
            capturedSourceMetadata,
            partial,
            approximationApplied,
            warnings
        );
    }

    /**
     * Returns a copy whose drivers and plans are labelled as belonging to {@code phase} of the query, for a query that runs in several.
     * See {@link ProfileLabels}.
     */
    public DriverCompletionInfo withPhase(String phase, String phaseKind) {
        if (driverProfiles.isEmpty() && planProfiles.isEmpty()) {
            return this;
        }
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            driverProfiles.stream().map(p -> p.withPhase(phase, phaseKind)).toList(),
            planProfiles.stream().map(p -> p.withPhase(phase, phaseKind)).toList(),
            capturedSourceMetadata,
            partial,
            approximationApplied,
            warnings
        );
    }

    /**
     * Returns a copy with {@code additional} raw warning bodies merged in, preserving insertion
     * order (existing warnings first). Empty or null input returns {@code this}.
     */
    public DriverCompletionInfo withAdditionalWarnings(Collection<String> additional) {
        if (additional == null || additional.isEmpty()) {
            return this;
        }
        LinkedHashSet<String> merged = new LinkedHashSet<>(warnings);
        if (merged.addAll(additional) == false) {
            return this;
        }
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            driverProfiles,
            planProfiles,
            capturedSourceMetadata,
            partial,
            approximationApplied,
            Collections.unmodifiableSet(merged)
        );
    }

    /** What {@code o} read from external storage: only external-source operators report a status of this kind. */
    private static long externalBytesReadBy(OperatorStatus o) {
        return o.status() instanceof CapturingExternalSourceStatus ? o.bytesRead() : 0;
    }

    /** Sums external-storage reads recorded in driver profiles. */
    public static long externalBytesReadFromProfiles(List<DriverProfile> driverProfiles) {
        return driverProfiles.stream().flatMap(p -> p.operators().stream()).mapToLong(DriverCompletionInfo::externalBytesReadBy).sum();
    }

    /**
     * Build a {@link DriverCompletionInfo} for many drivers including their profile output.
     *
     * @param planningBytesRead Bytes read on the data node SEARCH thread during planner setup
     *                          (query rewriting, weight construction, {@code SearchStats} lookups,
     *                          sort builders, etc.) before drivers were dispatched. Added to the
     *                          aggregate {@code bytesRead}.
     * @param queryLoad The load of the compute outside its drivers, and its waiting
     * @param peakMemoryBytes The most memory the query held at once on this node
     */
    public static DriverCompletionInfo includingProfiles(
        List<Driver> drivers,
        String description,
        String clusterName,
        String nodeName,
        String planTree,
        String logicalPlanTree,
        PlanTimeProfile planTimeProfile,
        long planningBytesRead,
        QueryLoad queryLoad,
        long peakMemoryBytes,
        boolean approximationApplied,
        @Nullable String planJson,
        @Nullable String logicalPlanJson
    ) {
        long documentsFound = 0;
        long valuesLoaded = 0;
        long rowsEmitted = 0;
        long bytesRead = planningBytesRead;
        long externalBytesRead = 0;
        long readNanos = 0;
        long readCpuNanos = 0;
        long cpuNanos = 0;
        long driverNanos = 0;
        SearchLoadMetrics searchLoad = queryLoad.snapshot();
        List<DriverProfile> collectedProfiles = new ArrayList<>(drivers.size());
        for (Driver d : drivers) {
            searchLoad = searchLoad.merge(d.searchLoad().snapshot());
            DriverProfile p = d.profile();
            for (OperatorStatus o : p.operators()) {
                documentsFound += o.documentsFound();
                valuesLoaded += o.valuesLoaded();
                rowsEmitted += o.rowsEmitted();
                bytesRead += o.bytesRead();
                externalBytesRead += externalBytesReadBy(o);
                readNanos += o.readNanos();
                readCpuNanos += o.readCpuNanos();
            }
            cpuNanos += p.cpuNanos();
            driverNanos += p.driverNanos();
            collectedProfiles.add(p);
        }
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            collectedProfiles,
            List.of(
                new PlanProfile(description, clusterName, nodeName, planTree, logicalPlanTree, planTimeProfile, planJson, logicalPlanJson)
            ),
            collectCapturedSourceMetadata(drivers),
            collectPartial(drivers),
            approximationApplied,
            collectWarnings(drivers)
        );
    }

    /**
     * Build a {@link DriverCompletionInfo} for many drivers excluding their profile output.
     *
     * @param planningBytesRead Bytes read on the data node SEARCH thread during planner setup
     *                          (query rewriting, weight construction, {@code SearchStats} lookups,
     *                          sort builders, etc.) before drivers were dispatched. Added to the
     *                          aggregate {@code bytesRead}.
     * @param queryLoad The load of the compute outside its drivers, and its waiting
     * @param peakMemoryBytes The most memory the query held at once on this node
     */
    public static DriverCompletionInfo excludingProfiles(
        List<Driver> drivers,
        long planningBytesRead,
        QueryLoad queryLoad,
        long peakMemoryBytes,
        boolean approximationApplied
    ) {
        long documentsFound = 0;
        long valuesLoaded = 0;
        long rowsEmitted = 0;
        long bytesRead = planningBytesRead;
        long externalBytesRead = 0;
        long readNanos = 0;
        long readCpuNanos = 0;
        long cpuNanos = 0;
        long driverNanos = 0;
        SearchLoadMetrics searchLoad = queryLoad.snapshot();
        for (Driver d : drivers) {
            searchLoad = searchLoad.merge(d.searchLoad().snapshot());
            DriverStatus s = d.status();
            assert s.status() == DriverStatus.Status.DONE;
            for (OperatorStatus o : s.completedOperators()) {
                documentsFound += o.documentsFound();
                valuesLoaded += o.valuesLoaded();
                rowsEmitted += o.rowsEmitted();
                bytesRead += o.bytesRead();
                externalBytesRead += externalBytesReadBy(o);
                readNanos += o.readNanos();
                readCpuNanos += o.readCpuNanos();
            }
            cpuNanos += s.cpuNanos();
            driverNanos += s.driverNanos();
        }
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            List.of(),
            List.of(),
            collectCapturedSourceMetadata(drivers),
            collectPartial(drivers),
            approximationApplied,
            collectWarnings(drivers)
        );
    }

    /**
     * Walks every driver's completed operators, pulls each contribution off any
     * {@link CapturingExternalSourceStatus} the operators expose, and concatenates per file path.
     * The actual per-path merge is deferred to esql-side consumers (see class Javadoc).
     */
    private static Map<String, List<Map<String, Object>>> collectCapturedSourceMetadata(List<Driver> drivers) {
        Map<String, List<Map<String, Object>>> perFile = null;
        for (Driver d : drivers) {
            DriverStatus s = d.status();
            for (OperatorStatus o : s.completedOperators()) {
                Operator.Status status = o.status();
                if (status instanceof CapturingExternalSourceStatus capturing) {
                    Map<String, List<Map<String, Object>>> contribution = capturing.capturedSourceMetadata();
                    if (contribution == null || contribution.isEmpty()) {
                        continue;
                    }
                    if (perFile == null) {
                        perFile = new HashMap<>();
                    }
                    for (Map.Entry<String, List<Map<String, Object>>> e : contribution.entrySet()) {
                        perFile.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).addAll(e.getValue());
                    }
                }
            }
        }
        return perFile == null ? Map.of() : perFile;
    }

    /**
     * ORs the {@link CapturingExternalSourceStatus#partial()} flag across every completed operator. True when
     * any external-source read on any driver dropped data under a lenient policy (e.g. {@code external_max_record_size}
     * truncation) or was cut by async STOP, so the coordinator can flip the response's {@code is_partial} flag.
     */
    private static boolean collectPartial(List<Driver> drivers) {
        for (Driver d : drivers) {
            for (OperatorStatus o : d.status().completedOperators()) {
                if (o.status() instanceof CapturingExternalSourceStatus capturing && capturing.partial()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Merge per-driver warnings (see {@link DriverContext#warnings()}) across many drivers,
     * deduplicating in insertion order.
     */
    private static Set<String> collectWarnings(List<Driver> drivers) {
        LinkedHashSet<String> warnings = null;
        for (Driver d : drivers) {
            List<String> driverWarnings = d.driverContext().warnings();
            if (driverWarnings == null || driverWarnings.isEmpty()) {
                continue;
            }
            if (warnings == null) {
                warnings = new LinkedHashSet<>();
            }
            warnings.addAll(driverWarnings);
        }
        return warnings == null ? Set.of() : Collections.unmodifiableSet(warnings);
    }

    private static final TransportVersion ESQL_PROFILE_INCLUDE_PLAN = TransportVersion.fromName("esql_profile_include_plan");
    private static final TransportVersion ESQL_CAPTURED_SOURCE_METADATA = TransportVersion.fromName("esql_captured_source_metadata");
    // Also gates AsyncExternalSourceOperator.Status fields and EsqlQueryProfile.datasetResolution.
    private static final TransportVersion ESQL_EXTERNAL_SOURCE_PROFILE = TransportVersion.fromName("esql_external_source_profile");
    private static final TransportVersion ESQL_EXTERNAL_PARTIAL_RESULTS = TransportVersion.fromName("esql_external_partial_results");
    public static final TransportVersion ESQL_DRIVER_WARNINGS = TransportVersion.fromName("esql_driver_warnings");
    /** Gates the thread CPU time of the lookup driver in the responses of LOOKUP JOIN and ENRICH lookups. */
    public static final TransportVersion ESQL_LOOKUP_CPU_NANOS = TransportVersion.fromName("esql_lookup_cpu_nanos");
    private static final TransportVersion ESQL_READ_CPU_NANOS = TransportVersion.fromName("esql_read_cpu_nanos");
    private static final TransportVersion ESQL_APPROXIMATION_APPLIED = TransportVersion.fromName("esql_approximation_applied");
    private static final TransportVersion SEARCH_LOAD_REPORT = TransportVersion.fromName("search_load_report");
    /** Gates {@link #externalBytesRead} here and the profile's {@code bytes_scanned} that is taken from it. */
    public static final TransportVersion ESQL_EXTERNAL_BYTES_SCANNED = TransportVersion.fromName("esql_external_bytes_scanned");
    private static final TransportVersion SEARCH_PEAK_MEMORY = TransportVersion.fromName("search_peak_memory");

    public static DriverCompletionInfo readFrom(StreamInput in, ThreadContext threadContext) throws IOException {
        long documentsFound = in.readVLong();
        long valuesLoaded = in.readVLong();
        long rowsEmitted = 0;
        long bytesRead = 0;
        long readNanos = 0;
        long readCpuNanos = 0;
        long cpuNanos = 0;
        if (in.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_PROFILE)) {
            rowsEmitted = in.readVLong();
            bytesRead = in.readVLong();
            readNanos = in.readVLong();
            cpuNanos = in.readVLong();
        }
        if (in.getTransportVersion().supports(ESQL_READ_CPU_NANOS)) {
            readCpuNanos = in.readVLong();
        }
        List<DriverProfile> driverProfiles = in.readCollectionAsImmutableList(DriverProfile::readFrom);
        List<PlanProfile> planProfiles = in.getTransportVersion().supports(ESQL_PROFILE_INCLUDE_PLAN)
            ? in.readCollectionAsImmutableList(PlanProfile::readFrom)
            : List.of();
        Map<String, List<Map<String, Object>>> captured;
        if (in.getTransportVersion().supports(ESQL_CAPTURED_SOURCE_METADATA)) {
            int n = in.readVInt();
            if (n == 0) {
                captured = Map.of();
            } else {
                Map<String, List<Map<String, Object>>> tmp = new HashMap<>(n);
                for (int i = 0; i < n; i++) {
                    String path = in.readString();
                    int contributionCount = in.readVInt();
                    List<Map<String, Object>> contributions = new ArrayList<>(contributionCount);
                    for (int j = 0; j < contributionCount; j++) {
                        contributions.add(in.readGenericMap());
                    }
                    tmp.put(path, contributions);
                }
                captured = tmp;
            }
        } else {
            captured = Map.of();
        }
        boolean partial = in.getTransportVersion().supports(ESQL_EXTERNAL_PARTIAL_RESULTS) && in.readBoolean();
        boolean approximationApplied = in.getTransportVersion().supports(ESQL_APPROXIMATION_APPLIED) && in.readBoolean();
        Set<String> warnings;
        if (in.getTransportVersion().supports(ESQL_DRIVER_WARNINGS)) {
            warnings = Collections.unmodifiableSet(in.readCollection(LinkedHashSet::new, (stream, set) -> set.add(stream.readString())));
        } else {
            warnings = HeaderWarning.readWarningsFromThreadContext(threadContext);
        }
        long driverNanos = in.getTransportVersion().supports(ESQL_DRIVER_NANOS) ? in.readVLong() : 0;
        SearchLoadMetrics searchLoad = SearchLoadMetrics.EMPTY;
        if (in.getTransportVersion().supports(SEARCH_LOAD_REPORT)) {
            searchLoad = new SearchLoadMetrics(in.readVLong(), in.readVLong(), in.readVLong());
        }
        // An older node did not roll it up, but its profiles tell, and they are there whenever bytes_scanned is shown.
        long externalBytesRead = in.getTransportVersion().supports(ESQL_EXTERNAL_BYTES_SCANNED)
            ? in.readVLong()
            : externalBytesReadFromProfiles(driverProfiles);
        long peakMemoryBytes = in.getTransportVersion().supports(SEARCH_PEAK_MEMORY) ? in.readVLong() : 0;
        return new DriverCompletionInfo(
            documentsFound,
            valuesLoaded,
            rowsEmitted,
            bytesRead,
            externalBytesRead,
            readNanos,
            readCpuNanos,
            cpuNanos,
            driverNanos,
            searchLoad,
            peakMemoryBytes,
            driverProfiles,
            planProfiles,
            captured,
            partial,
            approximationApplied,
            warnings
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(documentsFound);
        out.writeVLong(valuesLoaded);
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_PROFILE)) {
            out.writeVLong(rowsEmitted);
            out.writeVLong(bytesRead);
            out.writeVLong(readNanos);
            out.writeVLong(cpuNanos);
        }
        if (out.getTransportVersion().supports(ESQL_READ_CPU_NANOS)) {
            out.writeVLong(readCpuNanos);
        }
        out.writeCollection(driverProfiles);
        if (out.getTransportVersion().supports(ESQL_PROFILE_INCLUDE_PLAN)) {
            out.writeCollection(planProfiles);
        }
        if (out.getTransportVersion().supports(ESQL_CAPTURED_SOURCE_METADATA)) {
            out.writeVInt(capturedSourceMetadata.size());
            for (Map.Entry<String, List<Map<String, Object>>> e : capturedSourceMetadata.entrySet()) {
                out.writeString(e.getKey());
                List<Map<String, Object>> contributions = e.getValue();
                out.writeVInt(contributions.size());
                for (Map<String, Object> contribution : contributions) {
                    out.writeGenericMap(contribution);
                }
            }
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_PARTIAL_RESULTS)) {
            out.writeBoolean(partial);
        }
        if (out.getTransportVersion().supports(ESQL_APPROXIMATION_APPLIED)) {
            out.writeBoolean(approximationApplied);
        }
        if (out.getTransportVersion().supports(ESQL_DRIVER_WARNINGS)) {
            out.writeStringCollection(warnings);
        }
        if (out.getTransportVersion().supports(ESQL_DRIVER_NANOS)) {
            out.writeVLong(driverNanos);
        }
        if (out.getTransportVersion().supports(SEARCH_LOAD_REPORT)) {
            out.writeVLong(searchLoad.loadNanos());
            out.writeVLong(searchLoad.cpuNanos());
            out.writeVLong(searchLoad.waitingNanos());
        }
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_BYTES_SCANNED)) {
            out.writeVLong(externalBytesRead);
        }
        if (out.getTransportVersion().supports(SEARCH_PEAK_MEMORY)) {
            out.writeVLong(peakMemoryBytes);
        }
    }

    public static class Accumulator {
        private long documentsFound;
        private long valuesLoaded;
        private long rowsEmitted;
        private long bytesRead;
        private long externalBytesRead;
        private long readNanos;
        private long readCpuNanos;
        private long cpuNanos;
        private long driverNanos;
        private SearchLoadMetrics searchLoad = SearchLoadMetrics.EMPTY;
        private long peakMemoryBytes;
        private final List<DriverProfile> driverProfiles = new ArrayList<>();
        private final List<PlanProfile> planProfiles = new ArrayList<>();
        private final Map<String, List<Map<String, Object>>> capturedSourceMetadata = new HashMap<>();
        private boolean partial;
        private final Set<String> warnings = new LinkedHashSet<>();
        private boolean approximationApplied;

        public void accumulate(DriverCompletionInfo info) {
            this.documentsFound += info.documentsFound;
            this.valuesLoaded += info.valuesLoaded;
            this.rowsEmitted += info.rowsEmitted;
            this.bytesRead += info.bytesRead;
            this.externalBytesRead += info.externalBytesRead;
            this.readNanos += info.readNanos;
            this.readCpuNanos += info.readCpuNanos;
            this.cpuNanos += info.cpuNanos;
            this.driverNanos += info.driverNanos;
            this.searchLoad = searchLoad.merge(info.searchLoad);
            this.peakMemoryBytes = Math.max(peakMemoryBytes, info.peakMemoryBytes);
            this.driverProfiles.addAll(info.driverProfiles);
            this.planProfiles.addAll(info.planProfiles);
            mergeCapturedSourceMetadata(capturedSourceMetadata, info.capturedSourceMetadata);
            this.partial |= info.partial;
            this.warnings.addAll(info.warnings);
            this.approximationApplied |= info.approximationApplied;
        }

        public DriverCompletionInfo finish() {
            return new DriverCompletionInfo(
                documentsFound,
                valuesLoaded,
                rowsEmitted,
                bytesRead,
                externalBytesRead,
                readNanos,
                readCpuNanos,
                cpuNanos,
                driverNanos,
                searchLoad,
                peakMemoryBytes,
                driverProfiles,
                planProfiles,
                capturedSourceMetadata.isEmpty() ? Map.of() : new HashMap<>(capturedSourceMetadata),
                partial,
                approximationApplied,
                warnings.isEmpty() ? Set.of() : Collections.unmodifiableSet(new LinkedHashSet<>(warnings))
            );
        }
    }

    public static class AtomicAccumulator {
        private final AtomicLong documentsFound = new AtomicLong();
        private final AtomicLong valuesLoaded = new AtomicLong();
        private final AtomicLong rowsEmitted = new AtomicLong();
        private final AtomicLong bytesRead = new AtomicLong();
        private final AtomicLong externalBytesRead = new AtomicLong();
        private final AtomicLong readNanos = new AtomicLong();
        private final AtomicLong readCpuNanos = new AtomicLong();
        private final AtomicLong cpuNanos = new AtomicLong();
        private final AtomicLong driverNanos = new AtomicLong();
        private final AtomicReference<SearchLoadMetrics> searchLoad = new AtomicReference<>(SearchLoadMetrics.EMPTY);
        private final AtomicLong peakMemoryBytes = new AtomicLong();
        private final List<DriverProfile> collectedProfiles = Collections.synchronizedList(new ArrayList<>());
        private final List<PlanProfile> planProfiles = Collections.synchronizedList(new ArrayList<>());
        private final Map<String, List<Map<String, Object>>> capturedSourceMetadata = new HashMap<>();
        private final AtomicBoolean partial = new AtomicBoolean();
        private final AtomicBoolean approximationApplied = new AtomicBoolean();
        private final Set<String> warnings = Collections.synchronizedSet(new LinkedHashSet<>());

        public void accumulate(DriverCompletionInfo info) {
            this.documentsFound.addAndGet(info.documentsFound);
            this.valuesLoaded.addAndGet(info.valuesLoaded);
            this.rowsEmitted.addAndGet(info.rowsEmitted);
            this.bytesRead.addAndGet(info.bytesRead);
            this.externalBytesRead.addAndGet(info.externalBytesRead);
            this.readNanos.addAndGet(info.readNanos);
            this.readCpuNanos.addAndGet(info.readCpuNanos);
            this.cpuNanos.addAndGet(info.cpuNanos);
            this.driverNanos.addAndGet(info.driverNanos);
            this.searchLoad.accumulateAndGet(info.searchLoad, SearchLoadMetrics::merge);
            this.peakMemoryBytes.accumulateAndGet(info.peakMemoryBytes, Math::max);
            this.collectedProfiles.addAll(info.driverProfiles);
            this.planProfiles.addAll(info.planProfiles);
            synchronized (capturedSourceMetadata) {
                mergeCapturedSourceMetadata(capturedSourceMetadata, info.capturedSourceMetadata);
            }
            if (info.partial) {
                this.partial.set(true);
            }
            if (info.approximationApplied) {
                this.approximationApplied.set(true);
            }
            this.warnings.addAll(info.warnings);
        }

        /**
         * The CPU accumulated so far that is billed for execution: the thread CPU of the drivers and the CPU of the format readers.
         * Read without finishing, while more work can still be added.
         */
        public long executionCpuNanos() {
            return cpuNanos.get() + readCpuNanos.get();
        }

        /** Whether any work accumulated so far was partial. */
        public boolean partial() {
            return partial.get();
        }

        /** A snapshot of the warnings accumulated so far, in the order they were added. */
        public Set<String> warnings() {
            synchronized (warnings) {
                /*
                 * Preserve insertion order of the warnings so we get stuff like:
                 *   There was an error in the [BORT(a, b)], only the first 20 returned:
                 *   param a must be positive but was [-1231]
                 *   param b must be a string at least 100 characters but was [candy]
                 */
                return warnings.isEmpty() ? Set.of() : Collections.unmodifiableSet(new LinkedHashSet<>(warnings));
            }
        }

        public DriverCompletionInfo finish() {
            Map<String, List<Map<String, Object>>> snapshot;
            synchronized (capturedSourceMetadata) {
                snapshot = capturedSourceMetadata.isEmpty() ? Map.of() : new HashMap<>(capturedSourceMetadata);
            }
            Set<String> warningsSnapshot = warnings();
            return new DriverCompletionInfo(
                documentsFound.get(),
                valuesLoaded.get(),
                rowsEmitted.get(),
                bytesRead.get(),
                externalBytesRead.get(),
                readNanos.get(),
                readCpuNanos.get(),
                cpuNanos.get(),
                driverNanos.get(),
                searchLoad.get(),
                peakMemoryBytes.get(),
                collectedProfiles,
                planProfiles,
                snapshot,
                partial.get(),
                approximationApplied.get(),
                warningsSnapshot
            );
        }
    }

    /**
     * Concatenates {@code incoming}'s per-path contribution lists into {@code into}. The actual
     * per-path merge of the resulting flat-map contributions is deferred to esql-side consumers.
     */
    private static void mergeCapturedSourceMetadata(
        Map<String, List<Map<String, Object>>> into,
        Map<String, List<Map<String, Object>>> incoming
    ) {
        if (incoming == null || incoming.isEmpty()) {
            return;
        }
        for (Map.Entry<String, List<Map<String, Object>>> e : incoming.entrySet()) {
            into.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).addAll(e.getValue());
        }
    }
}
