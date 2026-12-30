/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.compress.NotXContentException;
import org.elasticsearch.common.xcontent.BoundedXContentCopy;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlock;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlock;
import org.elasticsearch.compute.data.ExponentialHistogramBlock;
import org.elasticsearch.compute.data.ExponentialHistogramScratch;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlock;
import org.elasticsearch.compute.data.TDigestBlock;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.time.ZoneId;
import java.util.Iterator;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.core.util.NumericUtils.unsignedLongAsNumber;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.DEFAULT_DATE_NANOS_FORMATTER;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.DEFAULT_DATE_TIME_FORMATTER;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.aggregateMetricDoubleBlockToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateRangeToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.doubleRangeToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.geoGridToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.histogramBlockToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.ipToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.spatialToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.tDigestBlockToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.versionToString;

public abstract class PositionToXContent {
    protected final Block block;

    PositionToXContent(Block block) {
        this.block = block;
    }

    public XContentBuilder positionToXContent(XContentBuilder builder, ToXContent.Params params, int position) throws IOException {
        if (builder.isFilteredOut()) {
            // A response filtered with filter_path drops this value. Do not render it: for a _source or _unmapped_fields value that would
            // be
            // parsing it token by token on the network thread only to drop it.
            return builder;
        }
        if (block.isNull(position)) {
            return builder.nullValue();
        }
        int count = block.getValueCount(position);
        int start = block.getFirstValueIndex(position);
        if (count == 1) {
            return valueToXContent(builder, params, start);
        }
        builder.startArray();
        int end = start + count;
        for (int i = start; i < end; i++) {
            valueToXContent(builder, params, i);
        }
        return builder.endArray();
    }

    protected abstract XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
        throws IOException;

    /**
     * How many parser events one fragment of a serialised value copies. A value that has to be parsed and written again, such as a
     * {@code _source} in a pretty printed, filtered or non-JSON response or a {@code FLATTENED} value, is written this many events at a
     * time so that no single fragment holds the network thread for long.
     */
    static final int MAX_EVENTS_PER_FRAGMENT = 2048;

    /**
     * Whether {@link #positionToFragments} can return more than one fragment. A caller that has no such column in a row keeps writing
     * the row as one fragment, which is cheaper.
     */
    boolean splits() {
        return false;
    }

    /**
     * The value at a position as fragments to write in order, none of which does an unbounded amount of work. Written together they
     * give exactly what {@link #positionToXContent} writes, and for most types that is a single fragment.
     */
    Iterator<ToXContent> positionToFragments(int position) {
        return Iterators.single((builder, params) -> positionToXContent(builder, params, position));
    }

    /**
     * A position that holds serialised xcontent, which is parsed and written again unless the response can copy its bytes as they are,
     * see {@link BoundedXContentCopy#copySerialized}.
     */
    private abstract static class Serialized extends PositionToXContent {
        private final boolean allowRaw;
        private final boolean source;

        /**
         * @param allowRaw whether the bytes may be copied as they are when the builder can
         * @param source   whether the bytes are a stored {@code _source}, which is read as {@link BoundedXContentCopy#copySource} does
         */
        Serialized(Block block, boolean allowRaw, boolean source) {
            super(block);
            this.allowRaw = allowRaw;
            this.source = source;
        }

        @Override
        boolean splits() {
            return true;
        }

        @Override
        Iterator<ToXContent> positionToFragments(int position) {
            if (block.isNull(position)) {
                return super.positionToFragments(position);
            }
            int count = block.getValueCount(position);
            int start = block.getFirstValueIndex(position);
            if (count == 1) {
                return valueFragments(start);
            }
            // Where the filter drops this part the generator drops the brackets as well, so nothing needs to ask here.
            return Iterators.concat(
                Iterators.single((builder, params) -> builder.startArray()),
                Iterators.flatMap(Iterators.forRange(start, start + count, this::valueFragments), Function.identity()),
                Iterators.single((builder, params) -> builder.endArray())
            );
        }

        private Iterator<ToXContent> valueFragments(int valueIndex) {
            // Fetched when the first fragment is written, so that a value which a filter drops is not fetched, and not before the
            // fragments of the values ahead of it. The BytesRef is a new one and not the scratch of the writer: a value that spans
            // the pages of the block is copied into the one it is given, and the scratch is shared with the other columns and rows, which
            // are fetched while the fragments of this value are still being written. A value that does not span pages is a view of
            // the block, which outlives the response.
            Supplier<BytesReference> bytes = () -> new BytesArray(((BytesRefBlock) block).getBytesRef(valueIndex, new BytesRef()));
            return source
                ? BoundedXContentCopy.copySource(bytes, MAX_EVENTS_PER_FRAGMENT)
                : BoundedXContentCopy.copySerialized(bytes, MAX_EVENTS_PER_FRAGMENT, allowRaw);
        }
    }

    /**
     * Re-emits an already serialised value token by token, converting between content types on the way if needed.
     */
    private static XContentBuilder copyStructure(XContentBuilder builder, BytesArray bytes) throws IOException {
        try (XContentParser parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, bytes)) {
            parser.nextToken();
            return builder.copyCurrentStructure(parser);
        }
    }

    public static PositionToXContent positionToXContent(ColumnInfoImpl columnInfo, Block block, ZoneId zoneId, BytesRef scratch) {
        return switch (columnInfo.type()) {
            case LONG, COUNTER_LONG -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(((LongBlock) block).getLong(valueIndex));
                }
            };
            case INTEGER, COUNTER_INTEGER -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(((IntBlock) block).getInt(valueIndex));
                }
            };
            case DOUBLE, COUNTER_DOUBLE -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(((DoubleBlock) block).getDouble(valueIndex));
                }
            };
            case UNSIGNED_LONG -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    long l = ((LongBlock) block).getLong(valueIndex);
                    return builder.value(unsignedLongAsNumber(l));
                }
            };
            case KEYWORD, TEXT -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    BytesRef val = ((BytesRefBlock) block).getBytesRef(valueIndex, scratch);
                    if (builder.contentType() == XContentType.CBOR && val.offset != 0) {
                        // cbor needs a zero offset because of a bug in jackson
                        // https://github.com/FasterXML/jackson-dataformats-binary/issues/366
                        val = BytesRef.deepCopyOf(scratch);
                    }
                    return builder.utf8Value(val.bytes, val.offset, val.length);
                }
            };
            case IP -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    BytesRef val = ((BytesRefBlock) block).getBytesRef(valueIndex, scratch);
                    return builder.value(ipToString(val));
                }
            };
            case DATETIME -> {
                var dateTimeFormatter = DEFAULT_DATE_TIME_FORMATTER.withZone(zoneId);
                yield new PositionToXContent(block) {
                    @Override
                    protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                        throws IOException {
                        long longVal = ((LongBlock) block).getLong(valueIndex);
                        return builder.value(dateTimeFormatter.formatMillis(longVal));
                    }
                };
            }
            case DATE_NANOS -> {
                var dateNanosFormatter = DEFAULT_DATE_NANOS_FORMATTER.withZone(zoneId);
                yield new PositionToXContent(block) {
                    @Override
                    protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                        throws IOException {
                        long longVal = ((LongBlock) block).getLong(valueIndex);
                        return builder.value(dateNanosFormatter.formatNanos(longVal));
                    }
                };
            }
            case GEO_POINT, GEO_SHAPE, CARTESIAN_POINT, CARTESIAN_SHAPE -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(spatialToString(((BytesRefBlock) block).getBytesRef(valueIndex, scratch)));
                }
            };
            case GEOHASH, GEOTILE, GEOHEX -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    long longVal = ((LongBlock) block).getLong(valueIndex);
                    return builder.value(geoGridToString(longVal, columnInfo.type()));
                }
            };
            case BOOLEAN -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(((BooleanBlock) block).getBoolean(valueIndex));
                }
            };
            case VERSION -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    BytesRef val = ((BytesRefBlock) block).getBytesRef(valueIndex, scratch);
                    return builder.value(versionToString(val));
                }
            };
            case AGGREGATE_METRIC_DOUBLE -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(aggregateMetricDoubleBlockToString((AggregateMetricDoubleBlock) block, valueIndex));
                }
            };
            case TDIGEST -> new PositionToXContent(block) {
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(tDigestBlockToString((TDigestBlock) block, valueIndex));
                }
            };
            case HISTOGRAM -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(histogramBlockToString((BytesRefBlock) block, valueIndex));
                }
            };
            case EXPONENTIAL_HISTOGRAM -> new PositionToXContent(block) {

                ExponentialHistogramScratch scratch = new ExponentialHistogramScratch();

                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    ExponentialHistogram histogram = ((ExponentialHistogramBlock) block).getExponentialHistogram(valueIndex, scratch);
                    ExponentialHistogramXContent.serialize(builder, histogram);
                    return builder;
                }
            };
            case DATE_RANGE -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    var from = ((LongRangeBlock) block).getFromBlock().getLong(valueIndex);
                    var to = ((LongRangeBlock) block).getToBlock().getLong(valueIndex);
                    return builder.value(dateRangeToString(from, to));
                }
            };
            case DOUBLE_RANGE -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    var from = ((DoubleRangeBlock) block).getDoubleFromBlock().getDouble(valueIndex);
                    var to = ((DoubleRangeBlock) block).getDoubleToBlock().getDouble(valueIndex);
                    return builder.value(doubleRangeToString(from, to));
                }
            };
            case NULL -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.nullValue();
                }
            };
            case UNSUPPORTED -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value((String) null);
                }
            };
            case SOURCE -> new Serialized(block, true, true) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    BytesRef val = ((BytesRefBlock) block).getBytesRef(valueIndex, scratch);
                    BytesArray bytes = new BytesArray(val);
                    XContentType sourceType = XContentHelper.xContentTypeOfSource(bytes);
                    if (sourceType == null) {
                        // Not recognisable as xcontent, even as YAML stored without its leading "---", e.g. a compressed
                        // _source. Leave it to the general-purpose parser factory.
                        try {
                            return copyStructure(builder, bytes);
                        } catch (NotXContentException e) {
                            // Neither: e.g. corrupt bytes. An exception here would reach the response after it has started,
                            // and the client would get neither a result nor an error, so this is a null.
                            return builder.nullValue();
                        }
                    }
                    if (XContentHelper.xContentType(bytes) == null) {
                        // Only the fallback recognised it: YAML stored without its leading "---", or JSON that starts with a
                        // comment. Copying the bytes as they are could put a comment into the response, so write the tokens.
                        try (
                            XContentParser parser = XContentHelper.createParserNotCompressed(
                                XContentParserConfiguration.EMPTY,
                                bytes,
                                sourceType
                            )
                        ) {
                            parser.nextToken();
                            return builder.copyCurrentStructure(parser);
                        }
                    }
                    /*
                     * _source is already serialised, so copy its bytes into the response instead of parsing and
                     * re-emitting every token. rawValue only does the raw copy when the output is JSON of the same content
                     * type, without pretty printing or filtering; otherwise it falls back to a token-by-token copy.
                     */
                    return builder.rawValue(bytes.streamInput(), sourceType);
                }
            };
            // A flattened value is always written again, so its output does not depend on how it was stored.
            case FLATTENED -> new Serialized(block, false, false) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return copyStructure(builder, new BytesArray(((BytesRefBlock) block).getBytesRef(valueIndex, scratch)));
                }
            };
            case DENSE_VECTOR -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    return builder.value(((FloatBlock) block).getFloat(valueIndex));
                }
            };
            case TSID_DATA_TYPE -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    BytesRef bytesRef = ((BytesRefBlock) block).getBytesRef(valueIndex, scratch);
                    return builder.value(TimeSeriesIdFieldMapper.encodeTsid(bytesRef));
                }
            };
            case DATE_PERIOD, TIME_DURATION, DOC_DATA_TYPE, SHORT, BYTE, OBJECT, FLOAT, HALF_FLOAT, SCALED_FLOAT, PARTIAL_AGG,
                TIME_SERIES_METADATA_DATA_TYPE, NESTED -> throw new IllegalArgumentException(
                    "can't convert values of type [" + columnInfo.type() + "]"
                );
        };
    }
}
