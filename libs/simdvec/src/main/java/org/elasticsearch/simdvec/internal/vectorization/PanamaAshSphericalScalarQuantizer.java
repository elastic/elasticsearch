/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec.internal.vectorization;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.DoubleVector;
import jdk.incubator.vector.FloatVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.Vector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorShape;
import jdk.incubator.vector.VectorSpecies;

import org.elasticsearch.simdvec.AshSphericalScalarQuantizer;

import static jdk.incubator.vector.VectorOperators.ADD;
import static jdk.incubator.vector.VectorOperators.ASHR;
import static jdk.incubator.vector.VectorOperators.D2F;
import static jdk.incubator.vector.VectorOperators.D2I;
import static jdk.incubator.vector.VectorOperators.F2D;
import static jdk.incubator.vector.VectorOperators.GE;
import static jdk.incubator.vector.VectorOperators.GT;
import static jdk.incubator.vector.VectorOperators.I2B;
import static jdk.incubator.vector.VectorOperators.I2D;
import static jdk.incubator.vector.VectorOperators.I2F;
import static jdk.incubator.vector.VectorOperators.LE;
import static jdk.incubator.vector.VectorOperators.LT;
import static jdk.incubator.vector.VectorOperators.XOR;
import static org.elasticsearch.simdvec.internal.vectorization.PanamaESVectorUtilSupport.fma;
import static org.elasticsearch.simdvec.internal.vectorization.PanamaVectorConstants.BYTES_FOR_4BYTE_SPECIES;

public final class PanamaAshSphericalScalarQuantizer extends AshSphericalScalarQuantizer {

    private static final VectorSpecies<Float> FLOAT_SPECIES = PanamaVectorConstants.PREFERRED_FLOAT_SPECIES;
    private static final VectorSpecies<Integer> INTEGER_SPECIES = PanamaVectorConstants.PREFERRED_INTEGER_SPECIES;

    public PanamaAshSphericalScalarQuantizer(int bitsPerDim) {
        super(bitsPerDim);
    }

    private void writeLevels(IntVector code, IntVector magnitude, byte[] dest, int offset, int count) {
        // As in the scalar path, complement negative magnitudes before adding the midpoint.
        writeSignedLevels(magnitude.lanewise(XOR, code.lanewise(ASHR, 31)), dest, offset, count);
    }

    private void writeSignedLevels(IntVector signed, byte[] dest, int offset, int count) {
        IntVector levels = signed.add(midpoint());
        // A half vector of ints can hold fewer values than the smallest byte vector.
        // For short, full groups, avoid a masked byte store in the inner loop.
        if (levels.length() <= 4 && count == levels.length()) {
            dest[offset] = (byte) levels.lane(0);
            dest[offset + 1] = (byte) levels.lane(1);
            if (levels.length() == 4) {
                dest[offset + 2] = (byte) levels.lane(2);
                dest[offset + 3] = (byte) levels.lane(3);
            }
            return;
        }
        ByteVector bytes = (ByteVector) levels.convertShape(I2B, BYTES_FOR_4BYTE_SPECIES, 0);
        if (count == BYTES_FOR_4BYTE_SPECIES.length()) {
            bytes.intoArray(dest, offset);
        } else {
            bytes.intoArray(dest, offset, BYTES_FOR_4BYTE_SPECIES.indexInRange(0, count));
        }
    }

    @Override
    protected float quantizeExact1Bit(float[] z, int zOffset, float[] out, int outOffset, int d, byte[] unsignedLevels) {
        // on smaller vector sizes, the JVM is better at auto-vectorizing the scalar impl
        // On AVX512, the vector code + mask gets us significant speedups
        if (PanamaVectorConstants.PREFERRED_VECTOR_BITSIZE <= 256) {
            return super.quantizeExact1Bit(z, zOffset, out, outOffset, d, unsignedLevels);
        }
        IntVector halfConst = FloatVector.broadcast(FLOAT_SPECIES, 0.5f).reinterpretAsInts();
        IntVector signBit = IntVector.broadcast(INTEGER_SPECIES, 0x80000000);

        int i = 0;
        int limit = FLOAT_SPECIES.loopBound(d);
        for (; i < limit; i += FLOAT_SPECIES.length()) {
            IntVector vec = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i).reinterpretAsInts();
            // Use the sign bit from vec, but the rest of the value from halfConst
            IntVector result = halfConst.or(vec.and(signBit));
            result.reinterpretAsFloats().intoArray(out, outOffset + i);
            if (unsignedLevels != null) {
                writeLevels(result, IntVector.zero(INTEGER_SPECIES), unsignedLevels, outOffset + i, FLOAT_SPECIES.length());
            }
        }
        if (i < d) {
            var mask = FLOAT_SPECIES.indexInRange(i, d);
            IntVector vec = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i, mask).reinterpretAsInts();
            IntVector result = halfConst.or(vec.and(signBit));  // don't need to mask this
            result.reinterpretAsFloats().intoArray(out, outOffset + i, mask);
            if (unsignedLevels != null) {
                writeLevels(result, IntVector.zero(INTEGER_SPECIES), unsignedLevels, outOffset + i, d - i);
            }
        }

        return (float) Math.sqrt(0.25 * d);
    }

    @Override
    protected float calculateBaseLevel(float[] z, int zOffset, int[] absZF) {
        FloatVector halfConst = FloatVector.broadcast(FLOAT_SPECIES, 0.5f);

        FloatVector acc = FloatVector.zero(FLOAT_SPECIES);
        int i = 0;

        // manually unrolling splits up the data dependency on the single acc value
        int sectionLength = FLOAT_SPECIES.length() * 4;
        if (absZF.length >= sectionLength) {
            FloatVector acc0 = FloatVector.zero(FLOAT_SPECIES);
            FloatVector acc1 = FloatVector.zero(FLOAT_SPECIES);
            FloatVector acc2 = FloatVector.zero(FLOAT_SPECIES);
            FloatVector acc3 = FloatVector.zero(FLOAT_SPECIES);
            int limit = (absZF.length / sectionLength) * sectionLength;
            for (; i < limit; i += sectionLength) {
                FloatVector abs0 = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i).abs();
                FloatVector abs1 = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i + FLOAT_SPECIES.length()).abs();
                FloatVector abs2 = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i + FLOAT_SPECIES.length() * 2).abs();
                FloatVector abs3 = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i + FLOAT_SPECIES.length() * 3).abs();
                abs0.reinterpretAsInts().intoArray(absZF, i);
                abs1.reinterpretAsInts().intoArray(absZF, i + FLOAT_SPECIES.length());
                abs2.reinterpretAsInts().intoArray(absZF, i + FLOAT_SPECIES.length() * 2);
                abs3.reinterpretAsInts().intoArray(absZF, i + FLOAT_SPECIES.length() * 3);
                acc0 = fma(halfConst, abs0, acc0);
                acc1 = fma(halfConst, abs1, acc1);
                acc2 = fma(halfConst, abs2, acc2);
                acc3 = fma(halfConst, abs3, acc3);
            }
            acc = acc0.add(acc1).add(acc2).add(acc3);
        }
        int limit = FLOAT_SPECIES.loopBound(absZF.length);
        for (; i < limit; i += FLOAT_SPECIES.length()) {
            FloatVector abs = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i).abs();
            abs.reinterpretAsInts().intoArray(absZF, i);
            acc = fma(halfConst, abs, acc);
        }
        if (i < absZF.length) {
            var mask = FLOAT_SPECIES.indexInRange(i, absZF.length);
            FloatVector abs = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i, mask).abs();
            abs.reinterpretAsInts().intoArray(absZF, i, mask.cast(INTEGER_SPECIES));
            acc = fma(halfConst, abs, acc);
        }
        return acc.reduceLanes(ADD);
    }

    @Override
    protected void set2BitOutput(float threshold, float[] z, int zOffset, float[] out, int outOffset, int d, byte[] unsignedLevels) {
        final int limit = FLOAT_SPECIES.loopBound(d);
        FloatVector halfConst = FloatVector.broadcast(FLOAT_SPECIES, 0.5f);
        IntVector oneHalfConst = FloatVector.broadcast(FLOAT_SPECIES, 1.5f).reinterpretAsInts();
        IntVector signBit = IntVector.broadcast(INTEGER_SPECIES, 0x80000000);

        int i = 0;
        for (; i < limit; i += FLOAT_SPECIES.length()) {
            FloatVector vec = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i);
            // Math.copySign(Math.abs(v) >= threshold ? 1.5f : 0.5f, v);
            VectorMask<Integer> nextLevel = vec.abs().compare(GE, threshold).cast(INTEGER_SPECIES);
            IntVector result = halfConst.reinterpretAsInts().blend(oneHalfConst, nextLevel).or(vec.reinterpretAsInts().and(signBit));
            result.reinterpretAsFloats().intoArray(out, outOffset + i);
            if (unsignedLevels != null) {
                writeLevels(
                    result,
                    IntVector.zero(INTEGER_SPECIES).blend(1, nextLevel),
                    unsignedLevels,
                    outOffset + i,
                    FLOAT_SPECIES.length()
                );
            }
        }
        if (i < d) {
            var mask = FLOAT_SPECIES.indexInRange(i, d);
            FloatVector vec = FloatVector.fromArray(FLOAT_SPECIES, z, zOffset + i, mask);
            // Math.copySign(Math.abs(v) >= threshold ? 1.5f : 0.5f, v);
            VectorMask<Integer> nextLevel = vec.abs().compare(GE, threshold).cast(INTEGER_SPECIES);
            IntVector result = halfConst.reinterpretAsInts().blend(oneHalfConst, nextLevel).or(vec.reinterpretAsInts().and(signBit));
            result.reinterpretAsFloats().intoArray(out, outOffset + i, mask);
            if (unsignedLevels != null) {
                writeLevels(result, IntVector.zero(INTEGER_SPECIES).blend(1, nextLevel), unsignedLevels, outOffset + i, d - i);
            }
        }
    }

    private static final VectorSpecies<Double> DOUBLE_SPECIES = PanamaVectorConstants.PREFERRED_DOUBLE_SPECIES;
    private static final VectorSpecies<Float> HALF_FLOAT_SPECIES;
    private static final VectorSpecies<Integer> HALF_INTEGER_SPECIES;

    static {
        VectorSpecies<Float> halfFloat;
        VectorSpecies<Integer> halfInteger;
        try {
            VectorShape halfDoubleBits = VectorShape.forBitSize(DOUBLE_SPECIES.vectorBitSize() / 2);
            halfFloat = VectorSpecies.of(float.class, halfDoubleBits);
            halfInteger = VectorSpecies.of(int.class, halfDoubleBits);
        } catch (IllegalArgumentException e) {
            halfFloat = null;
            halfInteger = null;
        }
        HALF_FLOAT_SPECIES = halfFloat;
        HALF_INTEGER_SPECIES = halfInteger;
    }

    private FloatVector generalCode(FloatVector input, DoubleVector levels, byte[] dest, int offset, int count) {
        if (dest == null) {
            return ((FloatVector) levels.convertShape(D2F, HALF_FLOAT_SPECIES, 0)).add(0.5f)
                .reinterpretAsInts()
                .or(input.reinterpretAsInts().and(Integer.MIN_VALUE))
                .reinterpretAsFloats();
        }
        // Both outputs share the signed level: m for a positive input, ~m == -m - 1 for a negative one.
        // Adding 0.5 gives the centered code and adding the integer midpoint gives the unsigned byte.
        IntVector magnitudes = (IntVector) levels.convertShape(D2I, HALF_INTEGER_SPECIES, 0);
        IntVector signed = magnitudes.lanewise(XOR, input.reinterpretAsInts().lanewise(ASHR, 31));
        writeSignedLevels(signed, dest, offset, count);
        return ((FloatVector) signed.convert(I2F, 0)).add(0.5f);
    }

    @Override
    protected void setGeneralOutput(
        float[] z,
        int zOffset,
        float[] out,
        int outOffset,
        int d,
        int nSteps,
        int bestStep,
        double bestMag,
        byte[] unsignedLevels
    ) {
        if (HALF_FLOAT_SPECIES == null) {
            // uh oh, can't get half vector sizes for some reason, fallback
            super.setGeneralOutput(z, zOffset, out, outOffset, d, nSteps, bestStep, bestMag, unsignedLevels);
            return;
        }

        /*
         * Calcs need to be done at double precision, so pull a half-vector of floats
         * each iteration and expand up to doubles
         */
        final int limit = HALF_FLOAT_SPECIES.loopBound(d);
        DoubleVector nStepsVec = DoubleVector.broadcast(DOUBLE_SPECIES, (double) nSteps);
        DoubleVector bestStepVec = DoubleVector.broadcast(DOUBLE_SPECIES, (double) bestStep);
        DoubleVector bestMagVec = DoubleVector.broadcast(DOUBLE_SPECIES, bestMag);

        int i = 0;
        for (; i < limit; i += HALF_FLOAT_SPECIES.length()) {
            FloatVector vec = FloatVector.fromArray(HALF_FLOAT_SPECIES, z, zOffset + i);
            // double scaled = bestStep * (double) Math.abs(v);
            Vector<Double> scaled = vec.abs().convertShape(F2D, DOUBLE_SPECIES, 0).mul(bestStepVec);
            // int levels = (int) Math.min(scaled / bestMag, nSteps);
            // truncate to integer and convert back
            DoubleVector levels = (DoubleVector) scaled.div(bestMagVec).min(nStepsVec).convert(D2I, 0).convert(I2D, 0);

            // level correction checks (do it all in doubles for simplicity)
            var posMask = levels.compare(LT, nSteps).and(levels.add(1).mul(bestMagVec).compare(LE, scaled));
            var negMask = levels.compare(GT, 0).and(levels.mul(bestMagVec).compare(GT, scaled));
            levels = levels.add(1, posMask);
            levels = levels.add(-1, negMask.andNot(posMask));

            generalCode(vec, levels, unsignedLevels, outOffset + i, HALF_FLOAT_SPECIES.length()).intoArray(out, outOffset + i);
        }
        if (i < d) {
            var mask = HALF_FLOAT_SPECIES.indexInRange(i, d);
            FloatVector vec = FloatVector.fromArray(HALF_FLOAT_SPECIES, z, zOffset + i, mask);
            Vector<Double> scaled = vec.abs().convertShape(F2D, DOUBLE_SPECIES, 0).mul(bestStepVec);
            DoubleVector levels = (DoubleVector) scaled.div(bestMagVec).min(nStepsVec).convert(D2I, 0).convert(I2D, 0);

            var posMask = levels.compare(LT, nSteps).and(levels.add(1).mul(bestMagVec).compare(LE, scaled));
            var negMask = levels.compare(GT, 0).and(levels.mul(bestMagVec).compare(GT, scaled));
            levels = levels.add(1, posMask);
            levels = levels.add(-1, negMask.andNot(posMask));

            generalCode(vec, levels, unsignedLevels, outOffset + i, d - i).intoArray(out, outOffset + i, mask);
        }
    }
}
