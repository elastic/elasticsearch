/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.ml.aggs.changepoint;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Detects structural (step/trend) changes: down-weight local excursions, find candidate boundaries
 * with PELT, then verify and label each with the BIC classifier.
 */
public class StructuralChangeDetector {

    private static final Logger logger = LogManager.getLogger(StructuralChangeDetector.class);

    // PELT generates candidates with constant/linear segments only: higher-order segments are unstable
    // on the short windows PELT explores and largely degenerate with extra linear pieces. The verifier
    // then re-tests each candidate with its own (independent) alternative-model degree. This can't be
    // changed without changing {@code segmentResidualVariance}.
    private static final int SEGMENT_DEGREE = 1;
    // Minimum spread in x (variance of the segment's indices about their weighted mean) for a linear
    // fit to be identifiable; below this the segment is degenerate and segmentResidualVariance falls
    // back to a mean-only fit.
    private static final double MIN_X_VARIANCE = 1e-8;
    // Per-break penalty bias (multiple of the BIC penalty beta). >1 biases the scale-invariant cost
    // toward fewer segments, so a smooth oscillation does not accrue borderline piecewise-linear splits
    // while genuine steps/trends (far stronger evidence) are unaffected.
    private static final double SEGMENT_PENALTY_BIAS = 1.5;
    // Default scaling of the BIC complexity penalty beta used by PELT. >1 makes candidate generation
    // more conservative (fewer proposed boundaries).
    private static final double BETA_MULTIPLIER = 1.0;
    // The local scale is floored by this fraction of the global composite scale (and by the quantization
    // step), so it adapts upward to a high-variance regime but cannot collapse on a quiet/quantized stretch.
    private static final double SCALE_FLOOR_FRACTION = 0.5;
    // Local-deviation weighting: down-weight excursions relative to a rolling-median baseline with
    // a Cauchy M-estimator weight, so genuine regimes (small local residuals) keep full weight while
    // large residuals are progressively discounted on the structural fit and cost. Robustness is local,
    // not relative to a global median. Cauchy weight scale (in robust-sigma units) with ~2.385 being
    // the classic 95%-efficiency tuning for the Cauchy/Lorentzian loss; residuals beyond a few sigma
    // are heavily but never fully discounted.
    private static final double CAUCHY_C = 2.385;
    // The minimum weight for a point on the structural fit: a tiny weight floor avoids problematic all
    // zero weight segments.
    private static final double MIN_WEIGHT = 1e-4;
    // Half-window for the local-deviation weights so the MAD has enough points to be stable while still
    // adapting between regimes (and a regime of the minimum length is not dominated by its neighbours).
    private static final int WEIGHT_HALF_WINDOW = 4;
    // Boundary window for the robust line used to residual the first/last WEIGHT_HALF_WINDOW points
    // (see Stats.applyBoundaryLineResiduals): wide enough for a stable Theil-Sen slope, local enough
    // to track the boundary.
    private static final int BOUNDARY_LINE_WINDOW = 2 * WEIGHT_HALF_WINDOW + 1;

    private final int minSegmentLength;
    private final double betaMultiplier;
    private final StructuralChangeClassifier classifier;

    // visible for testing
    StructuralChangeDetector(int minSegmentLength, int classifierMaxDegree, double pValueThreshold) {
        this(minSegmentLength, BETA_MULTIPLIER, classifierMaxDegree, pValueThreshold, 1.0, false);
    }

    // visible for testing
    StructuralChangeDetector(
        int minSegmentLength,
        int classifierMaxDegree,
        double pValueThreshold,
        double effectiveSampleFactor,
        boolean detectVarianceShifts
    ) {
        this(minSegmentLength, BETA_MULTIPLIER, classifierMaxDegree, pValueThreshold, effectiveSampleFactor, detectVarianceShifts);
    }

    /**
     * @param effectiveSampleFactor fraction of the channel's samples that are statistically independent —
     * 1.0 for a raw value channel, {@code stride/window} for an overlapping dispersion channel — passed to
     * the verifier so it does not over-count the evidence from correlated samples.
     * @param detectVarianceShifts whether the verifier reports a variance-driven boundary as a distribution
     * change (on for the value channel, off for the dispersion channel).
     */
    // visible for testing
    StructuralChangeDetector(
        int minSegmentLength,
        double betaMultiplier,
        int classifierMaxDegree,
        double pValueThreshold,
        double effectiveSampleFactor,
        boolean detectVarianceShifts
    ) {
        this.minSegmentLength = minSegmentLength;
        this.betaMultiplier = betaMultiplier;
        this.classifier = new StructuralChangeClassifier(
            minSegmentLength,
            classifierMaxDegree,
            pValueThreshold,
            effectiveSampleFactor,
            detectVarianceShifts
        );
    }

    /**
     * Detect structural (step/trend) changes: down-weight local excursions, find candidate boundaries
     * with PELT, then verify and label each with the BIC classifier.
     */
    List<ChangeType> detect(double[] values) {
        if (values.length < 2 * minSegmentLength) {
            return Collections.emptyList();
        }

        // Work on values shifted by a constant offset. Polynomial-with-intercept RSS is invariant to a
        // constant shift in y, so this leaves every cost identical in exact arithmetic while collapsing
        // the working magnitudes from O(level^2) to O(spread^2). That reduces the catastrophic cancellation
        // in E[y^2] - E[y]^2 that can otherwise manufacture spurious change points on (near-)constant
        // high-magnitude series. The offset is purely numerical and never surfaces: events carry indices,
        // not values.
        double offset = Stats.mean(values);
        double[] shiftedValues = shift(values, -offset);
        double[] weights = localDeviationWeights(shiftedValues, minSegmentLength);

        double sigma2 = Stats.globalNoiseVariance(shiftedValues);
        int[] candidates = runPelt(shiftedValues, weights, sigma2, minSegmentLength);

        return classifier.selectAndClassify(shiftedValues, weights, candidates, offset);
    }

    private static double[] shift(double[] values, double delta) {
        double[] shifted = new double[values.length];
        for (int i = 0; i < values.length; i++) {
            shifted[i] = values[i] + delta;
        }
        return shifted;
    }

    /**
     * PELT with a profiled-variance Gaussian segment cost, which is scale-invariant and so does not over-
     * segment smooth signals. The cost is the BIC-like form n/2 * (log(RSS/n) + 1) plus a per-segment
     * penalty beta that grows with log(n) and the segment model complexity (degree + 1). The penalty is
     * scaled by a bias factor to suppress borderline splits of smooth oscillations while still detecting
     * genuine steps and trends, which carry much stronger evidence. The local-deviation weights are
     * applied to the segment fits but not the cost calculation, so a spike is not rewarded as a segment
     * but still suppresses nearby candidates.
     */
    private int[] runPelt(double[] values, double[] weights, double sigma2, int minSeg) {
        int n = values.length;
        double mean = 0.0;
        double minValue = Double.POSITIVE_INFINITY;
        double maxValue = Double.NEGATIVE_INFINITY;
        for (double v : values) {
            mean += v;
            minValue = Math.min(minValue, v);
            maxValue = Math.max(maxValue, v);
        }
        mean /= Math.max(n, 1);
        double range = Math.max(0.0, maxValue - minValue);
        double rangeFloorSigma2 = Math.pow(0.01 * range, 2);
        double precisionFloorSigma2 = LeastSquaresOnlineRegression.variancePrecisionFloor(mean);
        sigma2 = Math.max(sigma2, Math.max(Math.max(1e-6, rangeFloorSigma2), precisionFloorSigma2));

        double beta = betaMultiplier * (SEGMENT_DEGREE + 1) * Math.log(n);
        // Per-break penalty. The bias (>1) biases toward fewer segments, suppressing the borderline
        // splits that a smooth oscillation would otherwise accrue under the scale-invariant cost;
        // genuine steps/trends carry far more evidence and are unaffected.
        double breakPenalty = SEGMENT_PENALTY_BIAS * beta;

        // Prefix sums of the weighted moments. The profiled-variance cost of any candidate segment
        // [tau, t) is then an O(1) combination of prefix[t] - prefix[tau] (see PrefixMoments).
        PrefixMoments moments = PrefixMoments.of(values, weights);

        double[] opt = new double[n + 1];
        int[] bestPrev = new int[n + 1];
        opt[0] = -breakPenalty;

        int[] candidateSet = new int[n + 1];
        int candidateCount = 0;
        candidateSet[candidateCount++] = 0;
        // Per-candidate segment cost, memoised across the two passes over the candidate set for a
        // given t (indexed by tau). The optimal-split pass and the pruning pass evaluate the identical
        // cost for the same (tau, t); computing it once halves the calls to the profiled-variance cost
        // (a Math.log plus several divisions), which dominates this method. Entries are always written
        // before being read within a t iteration, so stale values from earlier iterations are never
        // observed.
        double[] segmentCostByTau = new double[n + 1];

        boolean trace = logger.isTraceEnabled();
        for (int t = 1; t <= n; t++) {
            double minCost = Double.MAX_VALUE;
            int optTau = 0;

            for (int i = 0; i < candidateCount; i++) {
                int tau = candidateSet[i];

                int segmentLength = t - tau;
                if (segmentLength < minSeg) {
                    continue;
                }

                // Single scale-invariant (profiled-variance) Gaussian segment cost. We use the profiled
                // form rather than a fixed global variance because the global noise estimate is unreliable
                // on smooth signals (the MAD of first differences collapses on a slowly-varying series),
                // which would make a fixed-variance cost over-segment them; the profiled cost depends
                // only on the ratio rss/L and is immune to that. The rss floor keeps the log finite,
                // which is all that is needed to keep a pristine segment from being rewarded - no
                // separate short-segment penalty.
                double segmentCost = moments.cost(tau, t, sigma2);
                segmentCostByTau[tau] = segmentCost;
                double totalCost = opt[tau] + segmentCost + breakPenalty;

                if (totalCost < minCost) {
                    minCost = totalCost;
                    optTau = tau;
                    if (trace) {
                        logger.trace(
                            "PELT new optimal split at [{}] with total cost [{}] and segment cost [{}]",
                            tau,
                            totalCost,
                            segmentCost
                        );
                    }
                }
            }

            opt[t] = minCost;
            bestPrev[t] = optTau;

            // Prune the candidate set, keeping ascending order: a candidate survives unless it clears
            // minSeg and its cost already matches or exceeds the optimum for t. Compact survivors to
            // the front in one pass, then append t.
            int kept = 0;
            for (int i = 0; i < candidateCount; i++) {
                int tau = candidateSet[i];
                int segmentLength = t - tau;
                if (segmentLength >= minSeg && opt[tau] + segmentCostByTau[tau] >= opt[t]) {
                    if (trace) {
                        logger.trace(
                            "PELT pruning candidate with split at [{}] due to cost [{}] >= opt[{}] [{}]",
                            tau,
                            opt[tau] + segmentCostByTau[tau],
                            t,
                            opt[t]
                        );
                    }
                    continue;
                }
                candidateSet[kept++] = tau;
            }
            candidateCount = kept;
            candidateSet[candidateCount++] = t;
        }

        List<Integer> changePoints = new ArrayList<>();
        int current = n;
        while (current > 0) {
            current = bestPrev[current];
            if (current > 0) {
                changePoints.add(current);
            }
        }
        Collections.reverse(changePoints);
        return changePoints.stream().mapToInt(i -> i).toArray();
    }

    /**
     * Prefix sums of the weighted moments of {@code (x=index, y=value)} over {@code [0, i)}, so
     * the profiled-variance cost of any candidate segment {@code [tau, t)} is an O(1) combination
     * of {@code prefix[t] - prefix[tau]}. Built once per PELT run and never mutated; grouping the
     * six arrays behind one type keeps the cost/residual-variance helpers cohesive and removes the
     * argument-ordering hazard of passing six same-typed {@code double[]} around.
     */
    private record PrefixMoments(double[] pW, double[] pX, double[] pXX, double[] pY, double[] pXY, double[] pYY) {

        static PrefixMoments of(double[] values, double[] weights) {
            int n = values.length;
            double[] pW = new double[n + 1];
            double[] pX = new double[n + 1];
            double[] pXX = new double[n + 1];
            double[] pY = new double[n + 1];
            double[] pXY = new double[n + 1];
            double[] pYY = new double[n + 1];
            for (int i = 0; i < n; i++) {
                double w = weights[i];
                double x = i;
                double y = values[i];
                double wx = w * x;
                double wy = w * y;
                pW[i + 1] = pW[i] + w;
                pX[i + 1] = pX[i] + wx;
                pXX[i + 1] = pXX[i] + wx * x;
                pY[i + 1] = pY[i] + wy;
                pXY[i + 1] = pXY[i] + wx * y;
                pYY[i + 1] = pYY[i] + wy * y;
            }
            return new PrefixMoments(pW, pX, pXX, pY, pXY, pYY);
        }

        /** Profiled-variance Gaussian segment cost for {@code [tau, t)}. */
        double cost(int tau, int t, double sigma2) {
            int segmentLength = t - tau;
            double rss = Stats.stabilizeRss(residualVariance(tau, t) * segmentLength, segmentLength, sigma2);
            return (segmentLength / 2.0) * (Math.log(rss / segmentLength) + 1.0);
        }

        /**
         * Residual variance of the weighted degree-{@link #SEGMENT_DEGREE} (linear) fit over {@code [tau, t)},
         * computed in O(1) from the prefix-summed weighted moments.
         *
         * This reproduces {@link LeastSquaresOnlineRegression#residualVariance()} for a degree-1 model: it forms
         * the same normalised moment system, falls back to the mean-only total variance when the 2x2 system is
         * ill-conditioned (the analytic analogue of that method's SVD condition guard, using the eigenvalues of
         * the symmetric PSD moment matrix as its singular values), and clamps to {@code [0, total variance]}.
         * Specialised to degree 1 because PELT only proposes constant/linear segments ({@code SEGMENT_DEGREE}).
         */
        double residualVariance(int tau, int t) {
            double w = pW[t] - pW[tau];
            if (w <= 0.0) {
                return 0.0;
            }
            double meanX = (pX[t] - pX[tau]) / w;
            double meanY = (pY[t] - pY[tau]) / w;
            double varX = (pXX[t] - pXX[tau]) / w - meanX * meanX;
            double covXY = (pXY[t] - pXY[tau]) / w - meanX * meanY;
            double varY = (pYY[t] - pYY[tau]) / w - meanY * meanY;

            double var = Math.max(varY, LeastSquaresOnlineRegression.variancePrecisionFloor(meanY));
            if (varX <= MIN_X_VARIANCE) {
                return var; // no spread in x (a single point or zero weights): mean-only fit
            }
            double residual = varY - covXY * covXY / varX;
            if (Double.isFinite(residual) == false) {
                return var;
            }
            return Math.max(0.0, Math.min(residual, var));
        }
    }

    /**
     * Down-weights local excursions for the structural fit using a redescending Tukey biweight on residuals
     * from a rolling-median baseline. Each residual is judged against a <em>local</em> robust scale - the
     * MAD of the residuals in a window of about {@code minSegmentLength} around it, capped by the global
     * composite scale - so the scale adapts to the noise level of the surrounding regime. This is essential
     * for heteroscedastic series: a spike sitting on a low-variance regime is many local sigma and is
     * suppressed, even though it would be only a fraction of a sigma against the global scale (which is
     * dominated by any high-variance regime elsewhere). Leaving such a spike at full weight pulls a nearby
     * PELT boundary off the true change. The global cap keeps a short or noisy window from over-estimating
     * the local scale and so under-suppressing. A tiny weight floor avoids degenerate all zero weight
     * segments.
     */
    public static double[] localDeviationWeights(double[] values, int minSegmentLength) {
        int n = values.length;
        double[] weights = new double[n];
        if (n < 3) {
            Arrays.fill(weights, 1.0);
            return weights;
        }
        double[] residuals = Stats.rollingMedianResiduals(values, WEIGHT_HALF_WINDOW);
        // The symmetric rolling-median residual collapses to ~0 at the very ends (a point is its own median
        // when the window shrinks to it), so an endpoint spike would keep full weight and create a spurious
        // trends. Re-residual the boundary points against a robust (Theil-Sen) line over a local boundary
        // window: on a trend the endpoint lies on the line (residual ~0, full weight, trends preserved),
        // while a spike is an outlier the robust line ignores (large residual, down-weighted).
        Stats.applyBoundaryLineResiduals(values, residuals, WEIGHT_HALF_WINDOW, BOUNDARY_LINE_WINDOW);
        double maxAbs = 0.0;
        for (double v : values) {
            maxAbs = Math.max(maxAbs, Math.abs(v));
        }
        double globalScale = Stats.compositeScale(residuals, maxAbs);
        if (globalScale <= 0.0) {
            Arrays.fill(weights, 1.0);
            return weights;
        }
        // Window for the local scale: about half a minimum segment each side, so the MAD has enough points
        // to be stable while still adapting between regimes (and a regime of the minimum length is not
        // dominated by its neighbours). Floored at the rolling-median half-window so it is never degenerately
        // small.
        int scaleHalfWindow = Math.max(WEIGHT_HALF_WINDOW, minSegmentLength / 2);
        // The local scale is floored by a fraction of the global scale (and the data's quantization step).
        // Flooring stops the local MAD collapsing in a quiet stretch, which would otherwise make ordinary
        // fluctuations read as many local sigma and be spuriously down-weighted, while still letting the
        // scale grow to track a genuinely high-variance regime. The first-difference granularity floors it
        // from below for integer data.
        double globalFloor = SCALE_FLOOR_FRACTION * globalScale;
        double quantum = Stats.quantizationStep(values, 0, n);
        double scaleFloor = Math.max(globalFloor, quantum);
        for (int i = 0; i < n; i++) {
            int lo = Math.max(0, i - scaleHalfWindow);
            int hi = Math.min(n, i + scaleHalfWindow + 1);
            double scale = Math.max(Stats.localRobustScale(residuals, lo, hi, maxAbs), scaleFloor);
            double u = Math.abs(residuals[i]) / scale;
            // Cauchy weight loss rho = log(1 + (u/c)^2) grows only logarithmically, so a gross excursion's
            // contribution to the segment cost saturates rather than dominating it. That is what we want
            // on heavy-tailed data: a frequent large residual population is discounted, not hard-rejected
            // (hard rejection collapses the effective sample and destabilises the fit). True point spikes
            // are detected by the pulse stream regardless.
            double z = u / CAUCHY_C;
            weights[i] = Math.max(MIN_WEIGHT, 1.0 / (1.0 + z * z));
        }
        return weights;
    }
}
