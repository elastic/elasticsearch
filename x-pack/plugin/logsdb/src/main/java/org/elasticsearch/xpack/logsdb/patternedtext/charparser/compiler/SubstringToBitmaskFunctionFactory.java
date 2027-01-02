/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.compiler;

import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.SubstringToIntegerMap;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.SubstringView;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.AndStringConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.AnyString;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.EqualsStringConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.LengthStringConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.NotEqualsStringConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.OrStringConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.StringConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.StringSetConstraint;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.constraints.StringToIntMapConstraint;

import java.io.IOException;

public class SubstringToBitmaskFunctionFactory {
    public static BitmaskGenerator from(int bitmask, StringConstraint stringConstraint) {
        return switch (stringConstraint) {
            case StringToIntMapConstraint constraint -> SubstringToIntegerMap.builder().addAll(constraint.map().keySet(), bitmask).build();
            case StringSetConstraint constraint -> SubstringToIntegerMap.builder().addAll(constraint.keys(), bitmask).build();
            case EqualsStringConstraint constraint -> new EqualsGenerator(new SubstringView(constraint.targetValue()), bitmask);
            case NotEqualsStringConstraint constraint -> new NotEqualsGenerator(new SubstringView(constraint.targetValue()), bitmask);
            case LengthStringConstraint constraint -> new LengthGenerator(constraint.requiredLength(), bitmask);
            case AnyString ignored -> new ConstantGenerator(bitmask);
            case OrStringConstraint orConstraint -> SubstringToBitmaskChain.builder()
                .add(orConstraint.first(), bitmask)
                .add(orConstraint.second(), bitmask)
                .build();
            case AndStringConstraint andConstraint -> new AndGenerator(
                from(bitmask, andConstraint.first()),
                from(bitmask, andConstraint.second())
            );
            default -> throw new IllegalArgumentException(
                "Unsupported StringConstraint type: " + stringConstraint.getClass().getSimpleName()
            );
        };
    }

    /** The bitmask when the substring equals the target, else 0. */
    record EqualsGenerator(SubstringView target, int bitmask) implements BitmaskGenerator {
        @Override
        public int applyAsInt(SubstringView input) {
            return target.equals(input) ? bitmask : 0;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("k", "eq").field("target", target.toString()).field("bm", bitmask).endObject();
        }
    }

    /** The bitmask when the substring does not equal the target, else 0. */
    record NotEqualsGenerator(SubstringView target, int bitmask) implements BitmaskGenerator {
        @Override
        public int applyAsInt(SubstringView input) {
            return target.equals(input) ? 0 : bitmask;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("k", "neq").field("target", target.toString()).field("bm", bitmask).endObject();
        }
    }

    /** The bitmask when the substring has exactly the required number of characters, else 0. */
    record LengthGenerator(int requiredLength, int bitmask) implements BitmaskGenerator {
        @Override
        public int applyAsInt(SubstringView input) {
            return input.length() == requiredLength ? bitmask : 0;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("k", "len").field("n", requiredLength).field("bm", bitmask).endObject();
        }
    }

    /** Always the bitmask, whatever the substring. */
    record ConstantGenerator(int bitmask) implements BitmaskGenerator {
        @Override
        public int applyAsInt(SubstringView input) {
            return bitmask;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("k", "any").field("bm", bitmask).endObject();
        }
    }

    /** The AND of two generators: both constraints must hold. */
    record AndGenerator(BitmaskGenerator first, BitmaskGenerator second) implements BitmaskGenerator {
        @Override
        public int applyAsInt(SubstringView input) {
            return first.applyAsInt(input) & second.applyAsInt(input);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject().field("k", "and");
            builder.field("a");
            first.toXContent(builder, params);
            builder.field("b");
            second.toXContent(builder, params);
            return builder.endObject();
        }
    }
}
