/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.geo;

import org.elasticsearch.geometry.Line;
import org.elasticsearch.geometry.MultiLine;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.common.geo.GeoUtils.normalizePoint;

/**
 * Splits lines by datelines.
 */
class GeoLineDecomposer {

    private static final double DATELINE = 180;

    /**
     * Maximum number of additional dateline crossings (beyond the first crossing of each segment) allowed for a whole geometry.
     * A legitimate geographic segment crosses the dateline at most once, so additional crossings only come from unnormalized,
     * multi-revolution longitudes. Every crossing allocates a new {@link Line}, so this budget must be shared across the whole
     * geometry (including all lines of a multi-line or geometry collection) to bound the memory used while decomposing it.
     */
    static final int MAX_EXTRA_CROSSINGS = 10_000;

    private GeoLineDecomposer() {
        // no instances
    }

    /**
     * Checks if the provided line needs to be split by the dateline.
     */
    public static boolean needsDecomposing(Line line) {
        for (int i = 0; i < line.length(); i++) {
            if (GeoUtils.needsNormalizeLat(line.getLat(i)) || GeoUtils.needsNormalizeLon(line.getLon(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tracks the extra dateline crossings of a whole geometry. A single instance must be shared by all calls that decompose
     * parts of the same geometry, so that the limit cannot be bypassed by spreading crossings over many segments or lines.
     */
    static final class CrossingBudget {
        private int extraCrossings = 0;

        private void consumeExtraCrossing(double lon) {
            if (++extraCrossings > MAX_EXTRA_CROSSINGS) {
                throw new IllegalArgumentException(
                    "Longitude value [" + lon + "] is out of valid range for geo_shape; consider normalizing coordinates to [-180, 180]"
                );
            }
        }
    }

    /**
     * Splits the specified lines in the Multiline by datelines and adds them to the supplied lines array
     */
    public static void decomposeMultiLine(MultiLine multiLine, List<Line> collector, CrossingBudget budget) {
        for (Line line : multiLine) {
            decomposeLine(line, collector, budget);
        }
    }

    /**
     * Splits the specified line by datelines and adds them to the supplied lines array
     */
    public static void decomposeLine(Line line, List<Line> collector, CrossingBudget budget) {
        if (line.isEmpty()) {
            return;
        }
        double[] lons = new double[line.length()];
        double[] lats = new double[lons.length];

        for (int i = 0; i < lons.length; i++) {
            double[] lonLat = new double[] { line.getX(i), line.getY(i) };
            normalizePoint(lonLat, false, true);
            lons[i] = lonLat[0];
            lats[i] = lonLat[1];
        }
        decompose(lons, lats, collector, budget);
    }

    /**
     * Decompose a linestring given as array of coordinates by anti-meridian.
     */
    private static void decompose(double[] lons, double[] lats, List<Line> collector, CrossingBudget budget) {
        int offset = 0;

        double shift = 0;
        int i = 1;
        // Whether the current segment (same i) has already crossed the dateline. Resets when i advances.
        boolean segmentAlreadyCrossed = false;
        while (i < lons.length) {
            // Check where the line is going east (+1), west (-1) or directly north/south (0)
            int direction = Double.compare(lons[i], lons[i - 1]);
            double newShift = calculateShift(lons[i - 1], direction < 0);
            // first point lon + shift is always between -180.0 and +180.0
            if (i - offset > 1 && newShift != shift) {
                // Jumping over anti-meridian - we need to start a new segment
                double[] partLons = Arrays.copyOfRange(lons, offset, i);
                double[] partLats = Arrays.copyOfRange(lats, offset, i);
                performShift(shift, partLons);
                shift = newShift;
                offset = i - 1;
                collector.add(new Line(partLons, partLats));
            } else {
                // Check if new point intersects with anti-meridian
                shift = newShift;
                double t = intersection(lons[i - 1] + shift, lons[i] + shift);
                if (Double.isNaN(t) == false) {
                    // A legitimate geographic segment crosses the dateline at most once, so the first crossing of each
                    // segment is always allowed: a line with many segments that each cross once is valid data, however
                    // long it is. Only repeated crossings within one segment, which require longitudes more than 360
                    // degrees apart, are charged to the geometry-wide budget. This guards against extreme coordinate
                    // values causing effectively-infinite loops or unbounded allocations, while still permitting
                    // deliberately-unwrapped multi-revolution paths.
                    if (segmentAlreadyCrossed) {
                        budget.consumeExtraCrossing(lons[i]);
                    }
                    segmentAlreadyCrossed = true;
                    // Found intersection, all previous segments are now part of the linestring
                    double[] partLons = Arrays.copyOfRange(lons, offset, i + 1);
                    double[] partLats = Arrays.copyOfRange(lats, offset, i + 1);
                    lons[i - 1] = partLons[partLons.length - 1] = (direction > 0 ? DATELINE : -DATELINE) - shift;
                    lats[i - 1] = partLats[partLats.length - 1] = lats[i - 1] + (lats[i] - lats[i - 1]) * t;
                    performShift(shift, partLons);
                    offset = i - 1;
                    collector.add(new Line(partLons, partLats));
                } else {
                    // Didn't find intersection - just continue checking
                    segmentAlreadyCrossed = false;
                    i++;
                }
            }
        }

        if (offset == 0) {
            performShift(shift, lons);
            collector.add(new Line(lons, lats));
        } else if (offset < lons.length - 1) {
            double[] partLons = Arrays.copyOfRange(lons, offset, lons.length);
            double[] partLats = Arrays.copyOfRange(lats, offset, lats.length);
            performShift(shift, partLons);
            collector.add(new Line(partLons, partLats));
        }
    }

    /**
     * shifts all coordinates by shift
     */
    private static void performShift(double shift, double[] lons) {
        if (shift != 0) {
            for (int j = 0; j < lons.length; j++) {
                lons[j] = lons[j] + shift;
            }
        }
    }

    /**
     * Calculates how many degres the given longitude needs to be moved east in order to be in -180 - +180. +180 is inclusive only
     * if include180 is true.
     */
    private static double calculateShift(double lon, boolean include180) {
        double normalized = GeoUtils.centeredModulus(lon, 360);
        double shift = Math.round(normalized - lon);
        if (include180 == false && normalized == 180.0) {
            shift = shift - 360;
        }
        return shift;
    }

    /**
     * Checks it the segment from p1x to p2x intersects with anti-meridian
     * p1x must be with in -180 +180 range
     */
    private static double intersection(double p1x, double p2x) {
        if (p1x == p2x) {
            return Double.NaN;
        }
        final double t = ((p1x < p2x ? DATELINE : -DATELINE) - p1x) / (p2x - p1x);
        if (t >= 1 || t <= 0) {
            return Double.NaN;
        } else {
            return t;
        }
    }
}
