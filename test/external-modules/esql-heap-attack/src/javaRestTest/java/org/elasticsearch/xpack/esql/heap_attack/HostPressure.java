/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xpack.esql.heap_attack;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

/**
 * What the machine that runs the nodes says about itself, on Linux, for {@link NodeStallDiagnostics}: how much the processes that it
 * runs have been stalled for CPU, memory and I/O (the pressure stall information of the kernel, {@code /proc/pressure}), and how much
 * of the CPU time the hypervisor has taken from this virtual machine ({@code steal} in {@code /proc/stat}).
 * <p>
 * A node that cannot answer for seconds while its garbage collector did not pause and CPUs were free either was not run by the machine,
 * which these numbers show, or is blocked on something of its own, which they do not. Nothing is read, and {@link #sample()} returns an
 * empty string, where the files are not there, as on any other system.
 */
final class HostPressure {
    private static final Path PRESSURE = Path.of("/proc/pressure");
    private static final Path STAT = Path.of("/proc/stat");

    private long previousTotal = -1;
    private long previousSteal = -1;

    /** A line of what the machine reports now, or an empty string if it reports nothing. */
    String sample() {
        StringBuilder line = new StringBuilder();
        for (String resource : new String[] { "cpu", "memory", "io" }) {
            try {
                String pressure = parsePressure(Files.readString(PRESSURE.resolve(resource)));
                line.append(resource).append(' ').append(pressure).append(" | ");
            } catch (IOException | RuntimeException e) {
                // Not there on this system, or not readable: leave it out.
            }
        }
        try {
            long[] cpu = parseCpuLine(Files.readString(STAT).lines().findFirst().orElse(""));
            if (previousTotal >= 0 && cpu[0] > previousTotal) {
                line.append(String.format(Locale.ROOT, "steal=%.1f%%", 100.0 * (cpu[1] - previousSteal) / (cpu[0] - previousTotal)));
            }
            previousTotal = cpu[0];
            previousSteal = cpu[1];
        } catch (IOException | RuntimeException e) {
            // Same: leave it out.
        }
        return line.toString();
    }

    /**
     * The 10 second averages of a pressure file, {@code some} for the share of the time that at least one task was stalled and
     * {@code full} for the time that all of them were. A file has {@code some avg10=0.00 avg60=0.00 avg300=0.00 total=0}, and
     * for memory and I/O a {@code full} line like it; CPU has only the {@code some} line in older kernels.
     */
    static String parsePressure(String text) {
        StringBuilder out = new StringBuilder();
        for (String line : text.strip().split("\n")) {
            String[] parts = line.trim().split("\\s+");
            if (parts.length < 2 || (parts[0].equals("some") == false && parts[0].equals("full") == false)) {
                continue;
            }
            for (String part : parts) {
                if (part.startsWith("avg10=")) {
                    if (out.length() > 0) {
                        out.append(' ');
                    }
                    out.append(parts[0]).append(part.substring("avg".length()));
                }
            }
        }
        return out.toString();
    }

    /** The total of the CPU time of the first line of {@code /proc/stat}, and the {@code steal} time in it, in ticks. */
    static long[] parseCpuLine(String line) {
        String[] parts = line.trim().split("\\s+");
        if (parts.length < 9 || parts[0].equals("cpu") == false) {
            throw new IllegalArgumentException("not the cpu line of /proc/stat: " + line);
        }
        long total = 0;
        for (int i = 1; i < parts.length; i++) {
            total += Long.parseLong(parts[i]);
        }
        // The fields are user, nice, system, idle, iowait, irq, softirq, steal, guest and guest_nice. The guests are inside user and
        // nice already, so they are not part of the total.
        long guests = parts.length > 10 ? Long.parseLong(parts[9]) + Long.parseLong(parts[10]) : 0;
        return new long[] { total - guests, Long.parseLong(parts[8]) };
    }
}
