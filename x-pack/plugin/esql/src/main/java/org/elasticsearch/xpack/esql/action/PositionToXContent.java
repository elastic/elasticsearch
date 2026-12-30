/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.compress.NotXContentException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlock;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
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
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestBlock;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.time.ZoneId;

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
     * Re-emits an already serialised value token by token, converting between content types on the way if needed.
     */
    private static XContentBuilder copyStructure(XContentBuilder builder, BytesArray bytes) throws IOException {
        try (XContentParser parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, bytes)) {
            parser.nextToken();
            return builder.copyCurrentStructure(parser);
        }
    }

    /**
     * Writes one value of a column of the {@link DataType#NESTED} type, written by {@link CollectionContainerCodec}, as an array of
     * its nested objects. Each child field that has a value is written as a column of its type writes it. The objects are decoded
     * with {@code blockFactory}, so its circuit breaker accounts for them while they are written.
     */
    static XContentBuilder nestedToXContent(
        XContentBuilder builder,
        ToXContent.Params params,
        BlockFactory blockFactory,
        BytesRef value,
        ZoneId zoneId
    ) throws IOException {
        try (CollectionContainer collection = CollectionContainerCodec.decode(blockFactory, value)) {
            Page page = collection.page();
            BytesRef scratch = new BytesRef();
            PositionToXContent[] fields = new PositionToXContent[page.getBlockCount()];
            for (int field = 0; field < fields.length; field++) {
                ColumnInfoImpl column = new ColumnInfoImpl(collection.names().get(field), collection.types().get(field), null);
                fields[field] = positionToXContent(column, page.getBlock(field), zoneId, scratch);
            }
            builder.startArray();
            for (int position = 0; position < page.getPositionCount(); position++) {
                builder.startObject();
                for (int field = 0; field < fields.length; field++) {
                    if (page.getBlock(field).isNull(position) == false) {
                        builder.field(collection.names().get(field));
                        fields[field].positionToXContent(builder, params, position);
                    }
                }
                builder.endObject();
            }
            return builder.endArray();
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
            case SOURCE -> new PositionToXContent(block) {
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
            case FLATTENED -> new PositionToXContent(block) {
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
            case NESTED -> new PositionToXContent(block) {
                @Override
                protected XContentBuilder valueToXContent(XContentBuilder builder, ToXContent.Params params, int valueIndex)
                    throws IOException {
                    BytesRef value = ((BytesRefBlock) block).getBytesRef(valueIndex, scratch);
                    return nestedToXContent(builder, params, block.blockFactory(), value, zoneId);
                }
            };
            case DATE_PERIOD, TIME_DURATION, DOC_DATA_TYPE, SHORT, BYTE, OBJECT, FLOAT, HALF_FLOAT, SCALED_FLOAT, PARTIAL_AGG,
                TIME_SERIES_METADATA_DATA_TYPE -> throw new IllegalArgumentException(
                    "can't convert values of type [" + columnInfo.type() + "]"
                );
        };
    }
}
