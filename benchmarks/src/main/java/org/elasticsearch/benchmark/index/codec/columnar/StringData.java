/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.util.BytesRef;

import java.nio.charset.StandardCharsets;
import java.util.Random;

/**
 * Keyword column shapes, spanning the range that decides how a string column is stored: a handful of
 * distinct values, a moderate vocabulary with a skewed distribution, a large one drawn uniformly, and a
 * column where nearly every value is distinct.
 */
public enum StringData {

    /** A log level: a few values, heavily skewed. Every row is covered by a tiny dictionary. */
    LOG_LEVEL {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = { "INFO", "DEBUG", "WARN", "ERROR", "TRACE" };
            return skewed(vocabulary, count, random, 2.0);
        }
    },

    /** A host name: thousands of values sharing long prefixes and suffixes, skewed towards a few hosts. */
    HOSTNAME {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = new String[5_000];
            for (int i = 0; i < vocabulary.length; i++) {
                vocabulary[i] = "ip-10-" + (i / 254 % 256) + "-" + (i % 254 + 1) + ".eu-west-1.compute.internal";
            }
            return skewed(vocabulary, count, random, 1.5);
        }
    },

    /** A pod name: a large vocabulary drawn uniformly, so no dictionary of any size covers much of it. */
    POD_NAME {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = new String[50_000];
            for (int i = 0; i < vocabulary.length; i++) {
                vocabulary[i] = "checkout-7d9f8b6c4-" + Integer.toString(i, 36) + "xk";
            }
            return skewed(vocabulary, count, random, 0.0);
        }
    },

    /** An IP address: short, and near enough all distinct. */
    IP_ADDRESS {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = new BytesRef[count];
            for (int i = 0; i < count; i++) {
                final int v = random.nextInt();
                values[i] = bytes("10." + (v >>> 16 & 0xff) + "." + (v >>> 8 & 0xff) + "." + (v & 0xff));
            }
            return values;
        }
    },

    /** ClickBench {@code HitColor}: a single character drawn from a handful of values. */
    HIT_COLOR {
        @Override
        BytesRef[] generate(int count, Random random) {
            return skewed(new String[] { "a", "b", "c", "d", "e", "f", "0", "5" }, count, random, 1.5);
        }
    },

    /**
     * ClickBench {@code SearchPhrase}: empty in most rows, with a long tail of distinct phrases. A
     * dictionary holding the empty string alone already covers most of the column.
     */
    MOSTLY_EMPTY {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = new BytesRef[count];
            final BytesRef empty = bytes("");
            for (int i = 0; i < count; i++) {
                values[i] = random.nextDouble() < 0.88 ? empty : bytes("search phrase " + random.nextInt(count / 4 + 1));
            }
            return values;
        }
    },

    /** ClickBench {@code URL}: long, near-unique, and sharing prefixes. */
    URL {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] hosts = { "www.example.com", "shop.example.org", "news.example.net", "m.example.co" };
            final BytesRef[] values = new BytesRef[count];
            for (int i = 0; i < count; i++) {
                values[i] = bytes(
                    "http://"
                        + hosts[random.nextInt(hosts.length)]
                        + "/catalog/"
                        + random.nextInt(50_000)
                        + "/item?id="
                        + random.nextInt(count)
                        + "&ref=search"
                );
            }
            return values;
        }
    },

    /**
     * A small repeated head over a tail distinct to the index, at a share just under the coverage bar. The
     * head is all an input summary can record, since the tail outgrows it, so the summed counts fall short
     * of the bar while the mass they lost is credited in full and the bound clears it. A merge cannot settle
     * this either way from the summaries, so it writes the column plain against them.
     */
    UNDECIDED_HEAD {
        @Override
        BytesRef[] generate(int count, Random random) {
            return headOverDistinctTail(45, count, random);
        }
    },

    /**
     * The same shape with the head above the bar, which the summed counts settle on their own. It is the
     * control for {@link #UNDECIDED_HEAD}: same vocabulary and same bytes, settled by the counts alone.
     */
    SETTLED_HEAD {
        @Override
        BytesRef[] generate(int count, Random random) {
            return headOverDistinctTail(55, count, random);
        }
    },

    /**
     * Textbench {@code ServiceName} on an index sorted by it: a handful of values, in runs. Clustering this
     * strong is the case a per-page dictionary exploits best.
     */
    CLUSTERED_SERVICE {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] services = {
                "frontend",
                "cartservice",
                "checkoutservice",
                "paymentservice",
                "shippingservice",
                "emailservice",
                "recommendationservice",
                "productcatalogservice" };
            // An index sorted by this field hands the values over in term order, not in whatever order
            // they happen to be listed above.
            java.util.Arrays.sort(services);
            final BytesRef[] values = new BytesRef[count];
            int service = 0;
            int remaining = 0;
            for (int i = 0; i < count; i++) {
                if (remaining == 0) {
                    remaining = count / services.length;
                    service = Math.min(service + 1, services.length - 1);
                }
                remaining--;
                values[i] = bytes(services[service]);
            }
            return values;
        }
    },

    /**
     * The values of {@link #CLUSTERED_SERVICE} as the primary sort of the index: a handful of values in term
     * order, each in one run of about an eighth of the column. A run is longer than a chunk, so a term or a
     * prefix matches whole chunks between the chunk it starts in and the chunk it ends in.
     */
    SORTED_SERVICE {
        @Override
        boolean ordered() {
            return true;
        }

        @Override
        BytesRef[] generate(int count, Random random) {
            return CLUSTERED_SERVICE.generate(count, random);
        }
    },

    /**
     * A host name on an index sorted by it: thousands of values, each in one run, in term order. This is
     * the shape a primary sort produces, and the one where a filter can find its documents by bisection
     * rather than by comparing every value.
     */
    SORTED_HOSTNAME {
        @Override
        boolean ordered() {
            return true;
        }

        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = new String[5_000];
            for (int i = 0; i < vocabulary.length; i++) {
                vocabulary[i] = "ip-10-" + (i / 254 % 256) + "-" + (i % 254 + 1) + ".eu-west-1.compute.internal";
            }
            java.util.Arrays.sort(vocabulary);
            final BytesRef[] values = new BytesRef[count];
            for (int i = 0; i < count; i++) {
                // Runs of equal length, so every host holds the same share of the column.
                values[i] = bytes(vocabulary[Math.min((int) ((long) i * vocabulary.length / count), vocabulary.length - 1)]);
            }
            return values;
        }
    },

    /**
     * A host name on an index sorted by it, descending: the values of {@link #SORTED_HOSTNAME} in reverse term
     * order. Each host holds a long run, so a chunk is often wholly inside a range.
     */
    DESCENDING_HOSTNAME {
        @Override
        boolean ordered() {
            return true;
        }

        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = SORTED_HOSTNAME.generate(count, random);
            for (int i = 0, j = count - 1; i < j; i++, j--) {
                final BytesRef swap = values[i];
                values[i] = values[j];
                values[j] = swap;
            }
            return values;
        }
    },

    /**
     * A pod name on an index sorted by it: the same large vocabulary as {@link #POD_NAME}, in term order,
     * each name in one run. A vocabulary this large is beyond what a bounded dictionary can hold, so the
     * column stays plain — but the values arrive in runs, which is the shape both the compressor and the
     * bisection over a sorted column exploit best.
     */
    SORTED_POD_NAME {
        @Override
        boolean ordered() {
            return true;
        }

        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = new String[50_000];
            for (int i = 0; i < vocabulary.length; i++) {
                vocabulary[i] = "checkout-7d9f8b6c4-" + Integer.toString(i, 36) + "xk";
            }
            java.util.Arrays.sort(vocabulary);
            final BytesRef[] values = new BytesRef[count];
            for (int i = 0; i < count; i++) {
                values[i] = bytes(vocabulary[Math.min((int) ((long) i * vocabulary.length / count), vocabulary.length - 1)]);
            }
            return values;
        }
    },

    /**
     * A pod name on an index sorted by it, descending: the values of {@link #SORTED_POD_NAME} in reverse term
     * order. A descending column is not bisected, so a plain skip index is the only thing that narrows a search.
     */
    DESCENDING_POD_NAME {
        @Override
        boolean ordered() {
            return true;
        }

        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = SORTED_POD_NAME.generate(count, random);
            for (int i = 0, j = count - 1; i < j; i++, j--) {
                final BytesRef swap = values[i];
                values[i] = values[j];
                values[j] = swap;
            }
            return values;
        }
    },

    /**
     * A pod name on an index sorted by something else first — a region, say, and then the pod name and its
     * timestamp. The values arrive in runs as they would under a primary sort, but the runs restart with
     * every region, so the column as a whole never becomes ordered. It is the shape a secondary sort key
     * takes, and it separates what a compressor gets from runs of equal values from what a search gets
     * from a column it can bisect.
     */
    CLUSTERED_POD_NAME {
        @Override
        BytesRef[] generate(int count, Random random) {
            final int regions = 8;
            final String[] vocabulary = new String[50_000];
            for (int i = 0; i < vocabulary.length; i++) {
                vocabulary[i] = "checkout-7d9f8b6c4-" + Integer.toString(i, 36) + "xk";
            }
            java.util.Arrays.sort(vocabulary);
            final BytesRef[] values = new BytesRef[count];
            final int perRegion = count / regions;
            for (int region = 0; region < regions; region++) {
                final int from = region * perRegion;
                final int to = region == regions - 1 ? count : from + perRegion;
                for (int i = from; i < to; i++) {
                    final int within = i - from;
                    final int term = (int) ((long) within * vocabulary.length / Math.max(1, to - from));
                    values[i] = bytes(vocabulary[Math.min(term, vocabulary.length - 1)]);
                }
            }
            return values;
        }
    },

    /**
     * An opaque session identifier, with as many distinct values as a segment holds documents. A term is
     * held about once per segment and about once per segment in every other segment too, which is the band
     * where a segment's summary records nothing and the merged column holds the term often enough to name
     * it. Its bytes do not compress, so escaping one costs its full length once per occurrence.
     */
    SESSION_ID {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = new String[100_000];
            final char[] alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ".toCharArray();
            final char[] chars = new char[32];
            for (int i = 0; i < vocabulary.length; i++) {
                for (int c = 0; c < chars.length; c++) {
                    chars[c] = alphabet[random.nextInt(alphabet.length)];
                }
                vocabulary[i] = new String(chars);
            }
            return skewed(vocabulary, count, random, 0.0);
        }
    },

    /** Random hex of one width, 16 bytes: a short key, so a chunk holds as many values as it can and a filter is at its largest. */
    RANDOM_FIXED_WIDTH {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = new BytesRef[count];
            for (int i = 0; i < count; i++) {
                values[i] = bytes(String.format(java.util.Locale.ROOT, "%016x", random.nextLong()));
            }
            return values;
        }
    },

    /** Random letters of 4 to 40 bytes, so no two values share a length for long and the length filter prunes little. */
    RANDOM_VARIABLE_WIDTH {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = new BytesRef[count];
            final StringBuilder builder = new StringBuilder(40);
            for (int i = 0; i < count; i++) {
                builder.setLength(0);
                final int length = 4 + random.nextInt(37);
                for (int c = 0; c < length; c++) {
                    builder.append((char) ('a' + random.nextInt(26)));
                }
                values[i] = bytes(builder.toString());
            }
            return values;
        }
    },

    /** A trace id: entirely distinct, and long enough that the values dominate the column. */
    TRACE_ID {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = new BytesRef[count];
            final StringBuilder builder = new StringBuilder(32);
            for (int i = 0; i < count; i++) {
                builder.setLength(0);
                builder.append(Long.toHexString(random.nextLong())).append(Long.toHexString(random.nextLong()));
                values[i] = bytes(builder.toString());
            }
            return values;
        }
    },

    /**
     * The same vocabulary and value multiset as {@link #CLUSTERED_POD_NAME}, with document order
     * permuted uniformly at random. Cardinality, value length, and vocabulary size are identical to
     * {@code CLUSTERED_POD_NAME}; the only difference is that no value clusters near similar values in
     * document order. Comparing the two isolates the contribution of doc-order clustering from the
     * contribution of cardinality and value length, which no existing pair of shapes does.
     */
    SHUFFLED_POD_NAME {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] clustered = CLUSTERED_POD_NAME.generate(count, random);
            // Fisher-Yates shuffle: each position i swaps with a uniformly chosen position in [i, count).
            for (int i = count - 1; i > 0; i--) {
                final int j = random.nextInt(i + 1);
                final BytesRef tmp = clustered[i];
                clustered[i] = clustered[j];
                clustered[j] = tmp;
            }
            return clustered;
        }
    },

    /** Time-ordered identifiers: a millisecond timestamp prefix that rises with bounded disorder, then random bits. Every value is distinct. */
    UUID_V7 {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = new BytesRef[count];
            final StringBuilder builder = new StringBuilder(36);
            for (int i = 0; i < count; i++) {
                final long millis = 1_700_000_000_000L + i / 8 + random.nextInt(200);
                builder.setLength(0);
                hex(builder, millis >>> 16, 8).append('-');
                hex(builder, millis & 0xFFFF, 4).append("-7");
                hex(builder, random.nextInt(1 << 12), 3).append('-');
                hex(builder, 0x8000 | random.nextInt(1 << 14), 4).append('-');
                hex(builder, random.nextLong() & 0xFFFFFFFFFFFFL, 12);
                values[i] = bytes(builder.toString());
            }
            return values;
        }
    },

    /** {@link #CLUSTERED_POD_NAME} behind a long prefix that every value shares. */
    LONG_PREFIX_CLUSTERED_POD_NAME {
        @Override
        BytesRef[] generate(int count, Random random) {
            final BytesRef[] values = CLUSTERED_POD_NAME.generate(count, random);
            for (int i = 0; i < count; i++) {
                values[i] = bytes("https://example.internal/services/checkout/pods/" + values[i].utf8ToString());
            }
            return values;
        }
    },

    /**
     * The secondary field of an index sort whose primary groups hold 2,048 documents, an eighth of the 16,384 values of a
     * default chunk. Each group repeats 64 hosts of its own in order, so a chunk spans several groups and the range of its
     * values is wide.
     */
    SECONDARY_SORT_SMALL_GROUPS {
        @Override
        BytesRef[] generate(int count, Random random) {
            return secondarySort(count, random, 2_048);
        }
    },

    /** {@link #SECONDARY_SORT_SMALL_GROUPS} with groups of 16,384 documents, the values of a default chunk. */
    SECONDARY_SORT_CHUNK_GROUPS {
        @Override
        BytesRef[] generate(int count, Random random) {
            return secondarySort(count, random, 16_384);
        }
    },

    /** {@link #SECONDARY_SORT_SMALL_GROUPS} with groups of 131,072 documents, eight default chunks. */
    SECONDARY_SORT_LARGE_GROUPS {
        @Override
        BytesRef[] generate(int count, Random random) {
            return secondarySort(count, random, 131_072);
        }
    },

    /** Runs of 64 equal values, each run a term chosen uniformly from the whole vocabulary: few value changes, no pruning. */
    RUNS_UNRELATED_POD_NAME {
        @Override
        BytesRef[] generate(int count, Random random) {
            final String[] vocabulary = podVocabulary();
            final BytesRef[] values = new BytesRef[count];
            BytesRef run = null;
            for (int i = 0; i < count; i++) {
                if (i % 64 == 0) {
                    run = bytes(vocabulary[random.nextInt(vocabulary.length)]);
                }
                values[i] = run;
            }
            return values;
        }
    };

    private static BytesRef[] secondarySort(int count, Random random, int requestedGroupSize) {
        final String[] vocabulary = podVocabulary();
        final int hostsPerGroup = 64;
        final BytesRef[] values = new BytesRef[count];
        // NOTE: two groups at least, as these shapes are not in order and a single group would be.
        final int groupSize = Math.min(requestedGroupSize, Math.max(1, count / 2));
        for (int from = 0; from < count; from += groupSize) {
            final int to = Math.min(count, from + groupSize);
            final String[] hosts = new String[hostsPerGroup];
            for (int i = 0; i < hostsPerGroup; i++) {
                hosts[i] = vocabulary[random.nextInt(vocabulary.length)];
            }
            java.util.Arrays.sort(hosts);
            for (int i = from; i < to; i++) {
                values[i] = bytes(hosts[(int) ((long) (i - from) * hostsPerGroup / (to - from))]);
            }
        }
        return values;
    }

    private static String[] podVocabulary() {
        final String[] vocabulary = new String[50_000];
        for (int i = 0; i < vocabulary.length; i++) {
            vocabulary[i] = "checkout-7d9f8b6c4-" + Integer.toString(i, 36) + "xk";
        }
        java.util.Arrays.sort(vocabulary);
        return vocabulary;
    }

    private static StringBuilder hex(StringBuilder builder, long value, int digits) {
        for (int shift = (digits - 1) * 4; shift >= 0; shift -= 4) {
            builder.append(Character.forDigit((int) ((value >>> shift) & 0xF), 16));
        }
        return builder;
    }

    abstract BytesRef[] generate(int count, Random random);

    /** Whether the values are in term order, ascending or descending, which is what a plain skip index needs to be written. */
    boolean ordered() {
        return false;
    }

    /** {@code headPercent} of the values drawn from sixteen repeated paths, the rest distinct to the index. */
    private static BytesRef[] headOverDistinctTail(int headPercent, int count, Random random) {
        final BytesRef[] head = new BytesRef[16];
        for (int i = 0; i < head.length; i++) {
            head[i] = bytes("/api/v2/checkout/session/" + Integer.toString(i, 36));
        }
        final BytesRef[] values = new BytesRef[count];
        for (int i = 0; i < count; i++) {
            values[i] = random.nextInt(100) < headPercent
                ? head[random.nextInt(head.length)]
                : bytes("/api/v2/checkout/session/" + Integer.toString(i, 36) + "-" + Integer.toString(i * 31 + 7, 36));
        }
        return values;
    }

    /** Draws from {@code vocabulary} with a Zipf-like skew; {@code exponent} 0 draws uniformly. */
    private static BytesRef[] skewed(String[] vocabulary, int count, Random random, double exponent) {
        final BytesRef[] terms = new BytesRef[vocabulary.length];
        for (int i = 0; i < terms.length; i++) {
            terms[i] = bytes(vocabulary[i]);
        }
        final BytesRef[] values = new BytesRef[count];
        for (int i = 0; i < count; i++) {
            final int pick = exponent == 0.0
                ? random.nextInt(terms.length)
                : (int) (Math.pow(random.nextDouble(), exponent) * terms.length);
            values[i] = terms[Math.min(pick, terms.length - 1)];
        }
        return values;
    }

    private static BytesRef bytes(String value) {
        return new BytesRef(value.getBytes(StandardCharsets.UTF_8));
    }
}
