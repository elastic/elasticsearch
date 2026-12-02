/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.grouping;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class BucketSerializationTests extends AbstractExpressionSerializationTests<Bucket> {
    @Override
    protected Bucket createTestInstance() {
        return createRandomBucket(configuration());
    }

    public static Bucket createRandomBucket(Configuration configuration) {
        Source source = randomSource();
        Expression field = randomChild();
        Expression buckets = randomChild();
        Expression from = randomChild();
        Expression to = randomChild();
        Expression options = randomChild();
        long offset = randomLongBetween(-Duration.ofDays(1).toMillis(), Duration.ofDays(1).toMillis());
        return new Bucket(source, field, buckets, from, to, options, configuration, offset, Rounding.RoundingConvention.UP);
    }

    @Override
    protected Bucket mutateInstance(Bucket instance) throws IOException {
        Source source = instance.source();
        Expression field = instance.field();
        Expression buckets = instance.buckets();
        Expression from = instance.from();
        Expression to = instance.to();
        Expression options = randomChild();
        long offset = instance.offset();
        switch (between(0, 5)) {
            case 0 -> field = randomValueOtherThan(field, AbstractExpressionSerializationTests::randomChild);
            case 1 -> buckets = randomValueOtherThan(buckets, AbstractExpressionSerializationTests::randomChild);
            case 2 -> from = randomValueOtherThan(from, AbstractExpressionSerializationTests::randomChild);
            case 3 -> to = randomValueOtherThan(to, AbstractExpressionSerializationTests::randomChild);
            case 4 -> offset = randomValueOtherThan(
                offset,
                () -> randomLongBetween(-Duration.ofDays(1).toMillis(), Duration.ofDays(1).toMillis())
            );
            case 5 -> to = randomValueOtherThan(options, AbstractExpressionSerializationTests::randomChild);
        }
        return new Bucket(source, field, buckets, from, to, options, configuration(), offset, Rounding.RoundingConvention.UP);
    }

    /**
     * {@code include_empty_buckets} is read only on the coordinator, so it is dropped for a peer that predates it
     * rather than failing the plan fragment (which silently drops a {@code skip_unavailable} remote).
     */
    public void testIncludeEmptyBucketsDroppedForOldPeer() throws IOException {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(Bucket.ESQL_BUCKET_INCLUDE_EMPTY);
        Bucket copy = copyInstance(bucketWithOptions(oldVersion, optionsMap(Bucket.INCLUDE_EMPTY_BUCKETS)), oldVersion);
        assertNull(copy.options());
    }

    public void testUnknownOptionsRejectedForOldPeer() {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(Bucket.ESQL_BUCKET_INCLUDE_EMPTY);
        for (Expression options : List.of(optionsMap("some_data_node_option"), optionsMap(Bucket.INCLUDE_EMPTY_BUCKETS, "other"))) {
            Bucket instance = bucketWithOptions(oldVersion, options);
            EsqlIllegalArgumentException e = expectThrows(EsqlIllegalArgumentException.class, () -> copyInstance(instance, oldVersion));
            assertThat(e.getMessage(), containsString("bucket with options is not supported in peer node's version [" + oldVersion + "]"));
        }
        Bucket nonMap = bucketWithOptions(oldVersion, randomChildSupportedOn(oldVersion));
        EsqlIllegalArgumentException e = expectThrows(EsqlIllegalArgumentException.class, () -> copyInstance(nonMap, oldVersion));
        assertThat(e.getMessage(), containsString("bucket with options is not supported in peer node's version [" + oldVersion + "]"));
    }

    private Bucket bucketWithOptions(TransportVersion version, Expression options) {
        return new Bucket(
            randomSource(),
            randomChildSupportedOn(version),
            randomChildSupportedOn(version),
            randomChildSupportedOn(version),
            randomChildSupportedOn(version),
            options,
            configuration(),
            0L,
            Rounding.RoundingConvention.DOWN
        );
    }

    private static MapExpression optionsMap(String... keys) {
        List<Expression> entries = new ArrayList<>();
        for (String key : keys) {
            entries.add(Literal.keyword(Source.EMPTY, key));
            entries.add(Literal.TRUE);
        }
        return new MapExpression(Source.EMPTY, entries);
    }

    public void testOffsetBackcompatSerialization() throws IOException {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(Bucket.ESQL_BUCKET_OFFSET);
        Bucket instance = new Bucket(
            randomSource(),
            randomChildSupportedOn(oldVersion),
            randomChildSupportedOn(oldVersion),
            randomChildSupportedOn(oldVersion),
            randomChildSupportedOn(oldVersion),
            null,
            configuration(),
            0L,
            Rounding.RoundingConvention.DOWN
        );
        Bucket copy = copyInstance(instance, oldVersion);
        assertThat(copy.offset(), equalTo(0L));
    }

    public void testOffsetBackcompatSerializationRejectsNonZeroOffset() throws IOException {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(Bucket.ESQL_BUCKET_OFFSET);
        Bucket instance = new Bucket(
            randomSource(),
            randomChildSupportedOn(oldVersion),
            randomChildSupportedOn(oldVersion),
            randomChildSupportedOn(oldVersion),
            randomChildSupportedOn(oldVersion),
            null,
            configuration(),
            randomLongBetween(1, 1000),
            Rounding.RoundingConvention.DOWN
        );
        EsqlIllegalArgumentException e = expectThrows(EsqlIllegalArgumentException.class, () -> copyInstance(instance, oldVersion));
        assertThat(e.getMessage(), containsString("bucket with offset is not supported in peer node's version [" + oldVersion + "]"));
    }
}
