/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.internal.hadoop.metadata.IndexReference;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.DataSourceCapabilities;
import org.elasticsearch.xpack.esql.datasources.DataSourceCredentials;
import org.elasticsearch.xpack.esql.datasources.DataSourceModule;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.hamcrest.Matchers.containsString;

/** Tests for Parquet footer row-group statistics pruning ({@code withPruningConditions}). */
public class ParquetSourcePruningTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testRowGroupFooterStatsSkipOverlapAndZeroProjection() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).named("id").required(INT64).named("grp").named("rg_stats");
        byte[] data = writeParquet(schema, 10, (rg, f) -> {
            List<Group> rows = new ArrayList<>(10);
            for (int r = 0; r < 10; r++) {
                rows.add(f.newGroup().append("id", rg * 100 + r).append("grp", rg == 1 ? 20L : 10L));
            }
            return rows;
        }, 3);
        ReferenceAttribute idAttr = new ReferenceAttribute(SRC, "id", DataType.INTEGER);
        ReferenceAttribute grpAttr = new ReferenceAttribute(SRC, "grp", DataType.LONG);

        ParquetFormatReader reader = pruner(new Equals(SRC, idAttr, new Literal(SRC, 105, DataType.INTEGER)));
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        assertEquals(10L, countRows(reader, data, ctxBuilder().readCounters(counters).build(), true));
        ParquetReaderStatus status = counters.snapshot();
        assertEquals(3L, status.rowGroupsTotal());
        assertEquals(1L, status.rowGroupsKept());
        assertTrue(status.predicateColumns().isEmpty());
        assertFalse(status.lateMaterializationUsed());
        assertFalse(status.predicatePushdownUsed());
        assertFalse(status.pageIndexUsed());

        assertEquals(
            20L,
            countRows(pruner(new Equals(SRC, grpAttr, new Literal(SRC, 10L, DataType.LONG))), data, ctxBuilder().build(), true)
        );
        ParquetFormatReader zeroProj = pruner(new In(SRC, idAttr, List.of(new Literal(SRC, 105, DataType.INTEGER)))).withPushedFilter(null);
        assertEquals(10L, countRows(zeroProj, data, ctxBuilder().projectedColumns(List.of()).build(), true));
    }

    public void testHivePartitionPhysicalCollisionAndEndToEndAcceptance() throws Exception {
        MessageType schema = Types.buildMessage().required(INT32).named("id").required(INT32).named("year").named("hive_collision");
        byte[] data = writeParquet(schema, 1, (rg, f) -> List.of(f.newGroup().append("id", rg == 0 ? 1 : 2).append("year", 2025)), 2);

        ReferenceAttribute idAttr = new ReferenceAttribute(SRC, "id", DataType.INTEGER);
        ReferenceAttribute yearAttr = new ReferenceAttribute(SRC, "year", DataType.INTEGER);
        StoragePath filePath = StoragePath.of("memory://year=2024/a.parquet");
        FileSplit split = FileSplit.withReadSchema(
            "file",
            filePath,
            0L,
            data.length,
            "parquet",
            Map.of(),
            Map.of("year", 2024),
            null,
            List.of(DatasetField.value("id", DataType.INTEGER, false), DatasetField.value("year", DataType.INTEGER, false))
        );
        StorageProvider mem = memProvider(data);
        EncryptionService noopEnc = new EncryptionService() {
            @Override
            public EncryptedData encrypt(byte[] b) {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte[] decrypt(EncryptedData e) {
                throw new UnsupportedOperationException();
            }
        };
        DataSourcePlugin memPlugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("memory");
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings s) {
                return Map.of("memory", StorageProviderFactory.noConfigKeys(() -> mem));
            }
        };
        List<DataSourcePlugin> plugins = List.of(new ParquetDataSourcePlugin(), memPlugin);
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (
            DataSourceModule mod = new DataSourceModule(
                plugins,
                DataSourceCapabilities.build(plugins),
                Settings.EMPTY,
                blockFactory,
                exec,
                new DataSourceCredentials(noopEnc),
                () -> false
            )
        ) {
            ExternalSourceFactory factory = mod.sourceFactories().get("file");
            SourceOperatorContext ctx = SourceOperatorContext.builder()
                .sourceType("file")
                .path(filePath)
                .projectedColumns(List.of("id", "year"))
                .attributes(List.of(idAttr, yearAttr))
                .partitionColumnNames(Set.of("year"))
                .split(split)
                .pruningConditions(
                    List.of(
                        new Equals(SRC, yearAttr, new Literal(SRC, 2024, DataType.INTEGER)),
                        new Equals(SRC, idAttr, new Literal(SRC, 2, DataType.INTEGER))
                    )
                )
                .executor(Runnable::run)
                .build();
            DriverContext dc = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
            List<Integer> ids = new ArrayList<>();
            List<Integer> years = new ArrayList<>();
            try (SourceOperator op = factory.operatorFactory().create(ctx).get(dc)) {
                while (op.isFinished() == false) {
                    Page page = op.getOutput();
                    if (page != null) {
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            ids.add(((IntBlock) page.getBlock(0)).getInt(i));
                            years.add(((IntBlock) page.getBlock(1)).getInt(i));
                        }
                        page.releaseBlocks();
                    }
                }
            }
            assertEquals(List.of(2), ids);
            assertEquals(List.of(2024), years);
        } finally {
            exec.shutdownNow();
        }
    }

    public void testInvalidUtf8KeywordDeclinesPruning() throws IOException {
        MessageType schema = Types.buildMessage().required(BINARY).as(LogicalTypeAnnotation.stringType()).named("s").named("utf8");
        byte[] data = writeParquet(
            schema,
            1,
            (rg, f) -> List.of(
                f.newGroup().append("s", rg == 0 ? Binary.fromConstantByteArray(new byte[] { (byte) 0xff }) : Binary.fromString("ok"))
            ),
            2
        );
        Expression eqRepl = new Equals(
            SRC,
            new ReferenceAttribute(SRC, "s", DataType.KEYWORD),
            new Literal(SRC, new BytesRef("\uFFFD"), DataType.KEYWORD)
        );
        assertEquals(
            countRows(new ParquetFormatReader(blockFactory, true), data, ctxBuilder().build(), false),
            countRows(pruner(eqRepl), data, ctxBuilder().build(), false)
        );
    }

    public void testInt32DateNarrowingAndExtremeBounds() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).as(LogicalTypeAnnotation.dateType()).named("d").named("date_test");
        byte[] data = writeParquet(schema, 1, (rg, f) -> List.of(f.newGroup().append("d", rg == 0 ? 0 : 10)), 2);
        ReferenceAttribute dAttr = new ReferenceAttribute(SRC, "d", DataType.DATETIME);

        assertEquals(
            1L,
            countRows(
                pruner(
                    new GreaterThanOrEqual(SRC, dAttr, new Literal(SRC, Long.MIN_VALUE, DataType.DATETIME), null),
                    new LessThanOrEqual(SRC, dAttr, new Literal(SRC, 0L, DataType.DATETIME), null)
                ),
                data,
                ctxBuilder().build(),
                true
            )
        );
        assertEquals(
            1L,
            countRows(
                pruner(new LessThan(SRC, dAttr, new Literal(SRC, 86_400_000L, DataType.DATETIME), null)),
                data,
                ctxBuilder().build(),
                true
            )
        );
        assertEquals(
            1L,
            countRows(
                pruner(new GreaterThanOrEqual(SRC, dAttr, new Literal(SRC, 1L, DataType.DATETIME), null)),
                data,
                ctxBuilder().build(),
                true
            )
        );
        assertEquals(
            2L,
            countRows(pruner(new GreaterThan(SRC, dAttr, new Literal(SRC, -1L, DataType.DATETIME), null)), data, ctxBuilder().build(), true)
        );
    }

    public void testErrorPolicyFiniteBudgetAndStrictPerFileDecode() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("part")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("bad_int")
            .named("err");
        byte[] data = writeParquet(
            schema,
            1,
            (rg, f) -> List.of(f.newGroup().append("part", rg).append("bad_int", rg == 0 ? "not_a_number" : "7")),
            2
        );
        List<DatasetField> declared = List.of(
            DatasetField.value("part", DataType.INTEGER, false),
            DatasetField.value("bad_int", DataType.INTEGER, true)
        );
        FormatReader disjointReader = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("bad_int"))
            .withPruningConditions(
                List.of(new Equals(SRC, new ReferenceAttribute(SRC, "part", DataType.INTEGER), new Literal(SRC, 1, DataType.INTEGER)))
            );

        // Hive row-group contract: a disjoint row group holding a bad row counts as unread under both finite
        // budgets and strict mode, so RG0 is skipped with zero warnings and RG1 succeeds.
        for (ErrorPolicy policy : List.of(
            new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0L, 0.0, false),
            new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 0.1, false),
            new ErrorPolicy(ErrorPolicy.Mode.NULL_FIELD, 0L, 0.0, false),
            ErrorPolicy.PERMISSIVE,
            ErrorPolicy.LENIENT,
            ErrorPolicy.STRICT
        )) {
            ParquetReaderCounters c = (ParquetReaderCounters) disjointReader.newReadCounters();
            AtomicInteger warnings = new AtomicInteger();
            assertEquals(
                1L,
                countRows(
                    disjointReader,
                    data,
                    ctxBuilder().readSchema(declared)
                        .errorPolicy(policy)
                        .sharedErrorBudget(SharedErrorBudget.forPolicy(policy, "err.parquet"))
                        .informationalWarningSink(w -> warnings.incrementAndGet())
                        .readCounters(c)
                        .build(),
                    true
                )
            );
            assertEquals(2L, c.snapshot().rowGroupsTotal());
            assertEquals(1L, c.snapshot().rowGroupsKept());
            assertEquals(0, warnings.get());
        }

        // Kept row groups holding a bad row still obey the error policy: strict and finite SKIP_ROW fail,
        // while LENIENT skips the bad row and records a warning.
        FormatReader keptBadReader = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("bad_int"))
            .withPruningConditions(
                List.of(
                    new GreaterThanOrEqual(
                        SRC,
                        new ReferenceAttribute(SRC, "part", DataType.INTEGER),
                        new Literal(SRC, 0, DataType.INTEGER),
                        null
                    )
                )
            );
        for (ErrorPolicy failPolicy : List.of(
            ErrorPolicy.STRICT,
            new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0L, 0.0, false),
            new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 0.1, false)
        )) {
            expectThrows(
                Exception.class,
                () -> countRows(
                    keptBadReader,
                    data,
                    ctxBuilder().readSchema(declared)
                        .errorPolicy(failPolicy)
                        .sharedErrorBudget(SharedErrorBudget.forPolicy(failPolicy, "err.parquet"))
                        .informationalWarningSink(w -> {})
                        .build(),
                    false
                )
            );
        }
        AtomicInteger keptWarnings = new AtomicInteger();
        assertEquals(
            1L,
            countRows(
                keptBadReader,
                data,
                ctxBuilder().readSchema(declared)
                    .errorPolicy(ErrorPolicy.LENIENT)
                    .informationalWarningSink(w -> keptWarnings.incrementAndGet())
                    .build(),
                false
            )
        );
        assertTrue(keptWarnings.get() > 0);
    }

    public void testWholeReadDropExcludesDisjointRowGroupFromErrorBudget() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).named("id").required(INT32).named("flag").named("whole_drop");
        byte[] data = writeParquet(schema, 1, (rg, f) -> List.of(f.newGroup().append("id", rg + 1).append("flag", rg)), 2);
        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.INTEGER, false),
            DatasetField.value("flag", DataType.BOOLEAN, true)
        );
        ReferenceAttribute idAttr = new ReferenceAttribute(SRC, "id", DataType.INTEGER);
        FormatReader reader = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("flag"))
            .withPruningConditions(List.of(new Equals(SRC, idAttr, new Literal(SRC, 2, DataType.INTEGER))));

        // Hive contract: RG0 (id=1) is disjoint so only RG1 (1 row) is charged against the budget.
        ErrorPolicy oneErrorPolicy = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1L, 0.0, false);
        assertEquals(
            0L,
            countRows(
                reader,
                data,
                ctxBuilder().readSchema(declared)
                    .errorPolicy(oneErrorPolicy)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(oneErrorPolicy, "whole_drop.parquet"))
                    .informationalWarningSink(w -> {})
                    .build(),
                false
            )
        );

        // Surviving RG1 (1 row) still trips a zero-error budget, and STRICT still validates the file footer.
        ErrorPolicy zeroErrorPolicy = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 0L, 0.0, false);
        ParsingException zeroBudgetEx = expectThrows(
            ParsingException.class,
            () -> countRows(
                reader,
                data,
                ctxBuilder().readSchema(declared)
                    .errorPolicy(zeroErrorPolicy)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(zeroErrorPolicy, "whole_drop.parquet"))
                    .informationalWarningSink(w -> {})
                    .build(),
                false
            )
        );
        assertThat(zeroBudgetEx.getMessage(), containsString("[1] dropped rows"));
        assertThat(zeroBudgetEx.getMessage(), containsString("over [max_errors] of [0]"));

        InvalidArgumentException strictEx = expectThrows(
            InvalidArgumentException.class,
            () -> countRows(
                reader,
                data,
                ctxBuilder().readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "whole_drop.parquet"))
                    .informationalWarningSink(w -> {})
                    .build(),
                false
            )
        );
        assertThat(strictEx.getMessage(), containsString("column [flag]"));
        assertThat(strictEx.getMessage(), containsString("cannot be read as its declared type [boolean]"));

        // All row groups disjoint: SKIP_ROW charges 0 rows (passes max_errors=0), while STRICT still fails footer validation.
        FormatReader allDisjoint = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("flag"))
            .withPruningConditions(List.of(new Equals(SRC, idAttr, new Literal(SRC, 99, DataType.INTEGER))));
        assertEquals(
            0L,
            countRows(
                allDisjoint,
                data,
                ctxBuilder().readSchema(declared)
                    .errorPolicy(zeroErrorPolicy)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(zeroErrorPolicy, "whole_drop.parquet"))
                    .informationalWarningSink(w -> {})
                    .build(),
                false
            )
        );
        InvalidArgumentException allDisjointStrictEx = expectThrows(
            InvalidArgumentException.class,
            () -> countRows(
                allDisjoint,
                data,
                ctxBuilder().readSchema(declared)
                    .errorPolicy(ErrorPolicy.STRICT)
                    .sharedErrorBudget(SharedErrorBudget.forPolicy(ErrorPolicy.STRICT, "whole_drop.parquet"))
                    .informationalWarningSink(w -> {})
                    .build(),
                false
            )
        );
        assertThat(allDisjointStrictEx.getMessage(), containsString("column [flag]"));
        assertThat(allDisjointStrictEx.getMessage(), containsString("cannot be read as its declared type [boolean]"));
    }

    public void testPreEpochTimestampMillisDateNanosNotIsNotNullUnderNullField() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .optional(INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("pre_epoch_not_is_not_null");
        // RG0 holds a pre-epoch TIMESTAMP(MILLIS) (-1000ms): non-null in Parquet statistics, but
        // decodes to null when declared DATE_NANOS under null_field.
        byte[] data = writeParquet(
            schema,
            1,
            (rg, f) -> List.of(f.newGroup().append("id", rg + 1).append("ts", rg == 0 ? -1000L : 1000L)),
            2
        );
        List<DatasetField> declared = List.of(
            DatasetField.value("id", DataType.INTEGER, false),
            DatasetField.value("ts", DataType.DATE_NANOS, true)
        );
        ErrorPolicy nullField = ErrorPolicy.fromConfig(Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "null_field"), ErrorPolicy.STRICT);
        ReferenceAttribute tsAttr = new ReferenceAttribute(SRC, "ts", DataType.DATE_NANOS);
        Expression notIsNotNull = new Not(SRC, new IsNotNull(SRC, tsAttr));

        FormatReader hintDisabled = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("ts"));
        FormatReader hintEnabled = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("ts"))
            .withPruningConditions(List.of(notIsNotNull));

        FormatReadContext ctxDisabled = ctxBuilder().projectedColumns(List.of("id", "ts"))
            .readSchema(declared)
            .errorPolicy(nullField)
            .informationalWarningSink(w -> {})
            .build();
        FormatReadContext ctxEnabled = ctxBuilder().projectedColumns(List.of("id", "ts"))
            .readSchema(declared)
            .errorPolicy(nullField)
            .informationalWarningSink(w -> {})
            .build();

        List<Integer> disabledIds = new ArrayList<>();
        List<Long> disabledTs = new ArrayList<>();
        try (
            CloseableIterator<Page> it = hintDisabled.read(storageObject(data, StoragePath.of("memory://pre_epoch.parquet")), ctxDisabled)
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                IntBlock idBlock = (IntBlock) page.getBlock(0);
                LongBlock tsBlock = (LongBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    disabledIds.add(idBlock.getInt(i));
                    disabledTs.add(tsBlock.isNull(i) ? null : tsBlock.getLong(i));
                }
                page.releaseBlocks();
            }
        }
        assertEquals(List.of(1, 2), disabledIds);
        assertEquals(java.util.Arrays.asList(null, 1_000_000_000L), disabledTs);

        List<Integer> enabledIds = new ArrayList<>();
        List<Long> enabledTs = new ArrayList<>();
        try (CloseableIterator<Page> it = hintEnabled.read(storageObject(data, StoragePath.of("memory://pre_epoch.parquet")), ctxEnabled)) {
            while (it.hasNext()) {
                Page page = it.next();
                IntBlock idBlock = (IntBlock) page.getBlock(0);
                LongBlock tsBlock = (LongBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    enabledIds.add(idBlock.getInt(i));
                    enabledTs.add(tsBlock.isNull(i) ? null : tsBlock.getLong(i));
                }
                page.releaseBlocks();
            }
        }
        assertEquals(disabledIds, enabledIds);
        assertEquals(disabledTs, enabledTs);
    }

    public void testZeroProjectionWithPruningStaysMetadataOnlyCountOnly() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("zero_proj_pruning");
        String pad = "x".repeat(256);
        byte[] data = writeParquet(schema, 10, (rg, f) -> {
            List<Group> rows = new ArrayList<>(10);
            for (int r = 0; r < 10; r++) {
                rows.add(f.newGroup().append("id", rg * 100 + r).append("payload", pad + rg + "_" + r));
            }
            return rows;
        }, 3);
        ReferenceAttribute idAttr = new ReferenceAttribute(SRC, "id", DataType.INTEGER);
        ParquetFormatReader unprunedZeroProj = new ParquetFormatReader(blockFactory, true).withPushedFilter(null);
        ParquetFormatReader zeroProj = pruner(new Equals(SRC, idAttr, new Literal(SRC, 105, DataType.INTEGER))).withPushedFilter(null);

        List<long[]> unprunedGets = new ArrayList<>();
        try (
            CloseableIterator<Page> it = unprunedZeroProj.read(
                recordingStorageObject(data, StoragePath.of("memory://zero_proj_unpruned.parquet"), unprunedGets),
                ctxBuilder().projectedColumns(List.of()).build()
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                assertEquals("zero-column read must emit zero-block count-only pages", 0, page.getBlockCount());
                page.releaseBlocks();
            }
        }

        List<long[]> gets = new ArrayList<>();
        ParquetReaderCounters counters = (ParquetReaderCounters) zeroProj.newReadCounters();
        long rows = 0;
        try (
            CloseableIterator<Page> it = zeroProj.read(
                recordingStorageObject(data, StoragePath.of("memory://zero_proj.parquet"), gets),
                ctxBuilder().projectedColumns(List.of()).readCounters(counters).build()
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                assertEquals("zero-column read must emit zero-block count-only pages", 0, page.getBlockCount());
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertEquals(10L, rows);
        assertEquals(
            "pruned zero-column read must perform only the same footer GETs as unpruned count-only",
            unprunedGets.stream().map(Arrays::toString).toList(),
            gets.stream().map(Arrays::toString).toList()
        );
        ParquetReaderStatus status = counters.snapshot();
        assertEquals(3L, status.rowGroupsTotal());
        assertEquals(1L, status.rowGroupsKept());
        assertFalse(status.lateMaterializationUsed());
        assertFalse(status.predicatePushdownUsed());
        assertFalse(status.pageIndexUsed());

        // Row limit on the pruned count-only path must also cap surviving rows accurately.
        long limitedRows = countRows(zeroProj, data, ctxBuilder().projectedColumns(List.of()).rowLimit(4).build(), true);
        assertEquals(4L, limitedRows);
    }

    public void testInferredIncompatibleColumnNullFillsAndDeclinesIsNullPruning() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .optional(INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("inferred_nanos_as_datetime");
        // RG0 has non-null TIMESTAMP(NANOS); RG1 has null. Under inferred first_file_wins DATETIME,
        // validatePlannerTypesAgainstFile null-fills ts on this file, so ts IS NULL matches both groups.
        byte[] data = writeParquet(schema, 1, (rg, f) -> {
            Group g = f.newGroup().append("id", rg + 1);
            if (rg == 0) {
                g.append("ts", 1_000_000L);
            }
            return List.of(g);
        }, 2);
        List<DatasetField> inferredDatetime = List.of(
            DatasetField.value("id", DataType.INTEGER, false),
            DatasetField.value("ts", DataType.DATETIME, true)
        );
        ErrorPolicy nullField = ErrorPolicy.fromConfig(Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "null_field"), ErrorPolicy.STRICT);
        ReferenceAttribute tsAttr = new ReferenceAttribute(SRC, "ts", DataType.DATETIME);
        Expression tsIsNull = new IsNull(SRC, tsAttr);

        FormatReader unpruned = new ParquetFormatReader(blockFactory, true);
        FormatReader pruned = new ParquetFormatReader(blockFactory, true).withPruningConditions(List.of(tsIsNull));

        assertEquals(
            List.of(1, 2),
            readIntColumn(
                unpruned,
                data,
                ctxBuilder().projectedColumns(List.of("id", "ts"))
                    .readSchema(inferredDatetime)
                    .errorPolicy(nullField)
                    .informationalWarningSink(w -> {})
                    .build()
            )
        );
        assertEquals(
            List.of(1, 2),
            readIntColumn(
                pruned,
                data,
                ctxBuilder().projectedColumns(List.of("id", "ts"))
                    .readSchema(inferredDatetime)
                    .errorPolicy(nullField)
                    .informationalWarningSink(w -> {})
                    .build()
            )
        );
        // Even when ts is omitted from projectedColumns, inferred incompatibility must still decline pruning.
        assertEquals(
            List.of(1, 2),
            readIntColumn(
                pruned,
                data,
                ctxBuilder().projectedColumns(List.of("id"))
                    .readSchema(inferredDatetime)
                    .errorPolicy(nullField)
                    .informationalWarningSink(w -> {})
                    .build()
            )
        );
        assertEquals(
            2L,
            countRows(
                pruned,
                data,
                ctxBuilder().projectedColumns(List.of())
                    .readSchema(inferredDatetime)
                    .errorPolicy(nullField)
                    .informationalWarningSink(w -> {})
                    .build(),
                true
            )
        );
    }

    public void testOrdinaryDateRangeOverflowDeclinesPushdown() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .as(LogicalTypeAnnotation.dateType())
            .named("d")
            .required(INT32)
            .named("id")
            .named("ordinary_date_overflow");
        byte[] data = writeParquet(schema, 1, (rg, f) -> List.of(f.newGroup().append("d", 0).append("id", 1)), 1);
        ReferenceAttribute dAttr = new ReferenceAttribute(SRC, "d", DataType.DATETIME);

        Expression lteMax = new LessThanOrEqual(SRC, dAttr, new Literal(SRC, Long.MAX_VALUE, DataType.DATETIME), null);
        Expression gteMin = new GreaterThanOrEqual(SRC, dAttr, new Literal(SRC, Long.MIN_VALUE, DataType.DATETIME), null);
        assertNull(new ParquetPushedExpressions(List.of(lteMax)).toFilterPredicate(schema));
        assertNull(new ParquetPushedExpressions(List.of(gteMin)).toFilterPredicate(schema));

        ParquetFormatReader lteReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(lteMax))
        );
        ParquetFormatReader gteReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(gteMin))
        );
        FormatReadContext ctx = ctxBuilder().projectedColumns(List.of("id")).build();
        assertEquals(List.of(1), readIntColumn(lteReader, data, ctx));
        assertEquals(List.of(1), readIntColumn(gteReader, data, ctx));
    }

    public void testOrdinaryDottedResolverStopsAtFirstRepeatedPrefix() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .requiredGroup()
            .requiredGroup()
            .repeated(INT32)
            .named("c")
            .named("b")
            .named("a")
            .requiredGroup()
            .required(INT32)
            .named("c")
            .named("a.b")
            .named("ordinary_dotted_stop");
        byte[] data = writeParquet(schema, 1, (rg, f) -> {
            Group g = f.newGroup().append("id", 1);
            Group a = g.addGroup("a");
            a.addGroup("b").append("c", 99);
            g.addGroup("a.b").append("c", 5);
            return List.of(g);
        }, 1);
        Expression eq99 = new Equals(SRC, new ReferenceAttribute(SRC, "a.b.c", DataType.INTEGER), new Literal(SRC, 99, DataType.INTEGER));
        assertNull(new ParquetPushedExpressions(List.of(eq99)).toFilterPredicate(schema));

        ParquetFormatReader ordinaryReader = new ParquetFormatReader(blockFactory, false).withPushedFilter(
            new ParquetPushedExpressions(List.of(eq99))
        );
        assertEquals(List.of(1), readIntColumn(ordinaryReader, data, ctxBuilder().projectedColumns(List.of("id")).build()));
    }

    public void testDisjointRowGroupSkipsDictionaryAndPageIndexProbes() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("val")
            .named("probe_gate");
        // RG0 has 1500 single-row pages with dictionary {"alpha", "gamma"} (min/max overlaps "beta").
        // RG1 has 1500 single-row pages so RG1's ColumnIndex + OffsetIndex + footer push RG0's
        // data, dictionary, and ColumnIndex strictly below FOOTER_TAIL_PREFETCH_BYTES.
        byte[] data = writeParquet(schema, 1500, 1, true, (rg, f) -> {
            List<Group> rows = new ArrayList<>(1500);
            for (int r = 0; r < 1500; r++) {
                String v = rg == 0 ? (r % 2 == 0 ? "alpha" : "gamma") : (r == 0 ? "beta" : "delta_padding_for_index_separation_" + r);
                rows.add(f.newGroup().append("id", rg).append("val", v));
            }
            return rows;
        }, 2);

        List<BlockMetaData> blocks;
        try (
            ParquetFileReader metaReader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    storageObject(data, StoragePath.of("memory://probe_gate.parquet")),
                    FooterByteCache.fromSettings(Settings.EMPTY),
                    blockFactory.breaker()
                ),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            blocks = List.copyOf(metaReader.getRowGroups());
        }
        assertEquals(2, blocks.size());

        long tailStart = Math.max(0L, (long) data.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES);
        int footerLen = ByteBuffer.wrap(data, data.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        long footerStart = data.length - 8L - footerLen;

        List<long[]> rg0Ranges = new ArrayList<>();
        boolean sawDict = false;
        boolean sawCi = false;
        for (ColumnChunkMetaData col : blocks.get(0).getColumns()) {
            assertThat(col.getStartingPos() + col.getTotalSize(), org.hamcrest.Matchers.lessThan(tailStart));
            rg0Ranges.add(new long[] { col.getStartingPos(), col.getStartingPos() + col.getTotalSize() });
            if (col.getPath().toDotString().equals("val") && col.getDictionaryPageOffset() > 0) {
                sawDict = true;
            }
            IndexReference ci = col.getColumnIndexReference();
            if (ci != null && ci.getLength() > 0) {
                assertThat(ci.getOffset() + ci.getLength(), org.hamcrest.Matchers.lessThan(tailStart));
                rg0Ranges.add(new long[] { ci.getOffset(), ci.getOffset() + ci.getLength() });
                sawCi = true;
            }
            IndexReference oi = col.getOffsetIndexReference();
            if (oi != null && oi.getLength() > 0 && oi.getOffset() + oi.getLength() < tailStart) {
                rg0Ranges.add(new long[] { oi.getOffset(), oi.getOffset() + oi.getLength() });
            }
        }
        assertTrue(sawDict && sawCi);

        ReferenceAttribute idAttr = new ReferenceAttribute(SRC, "id", DataType.INTEGER);
        ReferenceAttribute valAttr = new ReferenceAttribute(SRC, "val", DataType.KEYWORD);
        ParquetFormatReader prunedReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(new Equals(SRC, valAttr, new Literal(SRC, new BytesRef("beta"), DataType.KEYWORD))))
        ).withPruningConditions(List.of(new Equals(SRC, idAttr, new Literal(SRC, 1, DataType.INTEGER))));

        for (ParquetFormatReader reader : List.of(prunedReader, prunedReader.withSkipFilterLevelUsefulness())) {
            List<long[]> gets = new CopyOnWriteArrayList<>();
            StorageObject tracking = recordingStorageObject(data, StoragePath.of("memory://probe_gate.parquet"), gets);
            long rows = 0;
            try (CloseableIterator<Page> it = reader.read(tracking, ctxBuilder().build())) {
                while (it.hasNext()) {
                    Page page = it.next();
                    rows += page.getPositionCount();
                    page.releaseBlocks();
                }
            }
            assertEquals(1L, rows);
            for (long[] get : gets) {
                long getStart = get[0];
                long getEnd = get[0] + get[1];
                if (getStart < data.length && getEnd > footerStart) {
                    continue;
                }
                for (long[] rg0 : rg0Ranges) {
                    boolean overlaps = getStart < rg0[1] && getEnd > rg0[0];
                    assertFalse(
                        "Disjoint RG0 range [" + rg0[0] + ", " + rg0[1] + ") must not be read by GET [" + getStart + ", " + getEnd + ")",
                        overlaps
                    );
                }
            }
        }
    }

    public void testUint32AndScaleZeroDecimalDeclaredNarrowingDeclinesPruning() throws IOException {
        ErrorPolicy unlimitedNullField = ErrorPolicy.fromConfig(Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "null_field"), ErrorPolicy.STRICT);

        // UINT_32 declared as INTEGER: parquet-mr compares unsigned (-1 -> 4294967295), while ES|QL
        // compares signed, so `x > -1` would drop row groups containing 1 unless pruning declines.
        MessageType uint32Schema = Types.buildMessage()
            .required(INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("x")
            .named("uint32_int");
        byte[] uint32Data = writeParquet(uint32Schema, 1, (rg, f) -> List.of(f.newGroup().append("x", 1)), 1);
        List<DatasetField> uint32Declared = List.of(DatasetField.value("x", DataType.INTEGER, true));
        Expression gtNegOne = new GreaterThan(
            SRC,
            new ReferenceAttribute(SRC, "x", DataType.INTEGER),
            new Literal(SRC, -1, DataType.INTEGER),
            null
        );
        for (ErrorPolicy policy : List.of(unlimitedNullField, ErrorPolicy.STRICT)) {
            FormatReader unpruned = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("x"));
            FormatReader pruned = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("x"))
                .withPruningConditions(List.of(gtNegOne));
            assertEquals(
                readIntColumn(unpruned, uint32Data, ctxBuilder().readSchema(uint32Declared).errorPolicy(policy).build()),
                readIntColumn(pruned, uint32Data, ctxBuilder().readSchema(uint32Declared).errorPolicy(policy).build())
            );
            assertEquals(
                List.of(1),
                readIntColumn(pruned, uint32Data, ctxBuilder().readSchema(uint32Declared).errorPolicy(policy).build())
            );
        }

        // INT64 DECIMAL(scale=0) declared as LONG: PageColumnReader decodes DECIMAL via double (rounding
        // 2^53 + 1 to 2^53), so footer stats hold 9007199254740993 while the scan emits 9007199254740992.
        MessageType decSchema = Types.buildMessage()
            .required(INT64)
            .as(LogicalTypeAnnotation.decimalType(0, 18))
            .named("x")
            .named("dec0_long");
        long rawVal = 9007199254740993L;
        long roundedVal = 9007199254740992L;
        byte[] decData = writeParquet(decSchema, 1, (rg, f) -> List.of(f.newGroup().append("x", rawVal)), 1);
        List<DatasetField> decDeclared = List.of(DatasetField.value("x", DataType.LONG, true));
        Expression inRounded = new In(
            SRC,
            new ReferenceAttribute(SRC, "x", DataType.LONG),
            List.of(new Literal(SRC, roundedVal, DataType.LONG))
        );
        for (ErrorPolicy policy : List.of(unlimitedNullField, ErrorPolicy.STRICT)) {
            FormatReader unpruned = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("x"));
            FormatReader pruned = new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("x"))
                .withPruningConditions(List.of(inRounded));
            assertEquals(
                readLongColumn(unpruned, decData, ctxBuilder().readSchema(decDeclared).errorPolicy(policy).build()),
                readLongColumn(pruned, decData, ctxBuilder().readSchema(decDeclared).errorPolicy(policy).build())
            );
            assertEquals(
                List.of(roundedVal),
                readLongColumn(pruned, decData, ctxBuilder().readSchema(decDeclared).errorPolicy(policy).build())
            );
        }
    }

    public void testTwoPathDottedAmbiguityDeclinesPruning() throws IOException {
        ErrorPolicy unlimitedNullField = ErrorPolicy.fromConfig(Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "null_field"), ErrorPolicy.STRICT);

        // Two-path fixture 1: a -> b (repeated) -> c (42) alongside "a.b" -> c (7).
        // Projection selects ["a", "b", "c"]; pruning must decline instead of falling through to ["a.b", "c"].
        MessageType repeatedAndScalar = Types.buildMessage()
            .required(INT32)
            .named("id")
            .requiredGroup()
            .repeatedGroup()
            .required(INT32)
            .named("c")
            .named("b")
            .named("a")
            .requiredGroup()
            .optional(INT32)
            .named("c")
            .named("a.b")
            .named("two_path_repeated");
        byte[] repeatedData = writeParquet(repeatedAndScalar, 1, (rg, f) -> {
            Group g = f.newGroup().append("id", 1);
            g.addGroup("a").addGroup("b").append("c", 42);
            g.addGroup("a.b").append("c", 7);
            return List.of(g);
        }, 1);
        Expression eq42 = new Equals(SRC, new ReferenceAttribute(SRC, "a.b.c", DataType.INTEGER), new Literal(SRC, 42, DataType.INTEGER));
        FormatReader unprunedRepeated = new ParquetFormatReader(blockFactory, true);
        FormatReader prunedRepeated = pruner(eq42);
        assertEquals(
            readIntColumn(
                unprunedRepeated,
                repeatedData,
                ctxBuilder().projectedColumns(List.of("id")).errorPolicy(unlimitedNullField).build()
            ),
            readIntColumn(
                prunedRepeated,
                repeatedData,
                ctxBuilder().projectedColumns(List.of("id")).errorPolicy(unlimitedNullField).build()
            )
        );
        assertEquals(
            List.of(1),
            readIntColumn(
                prunedRepeated,
                repeatedData,
                ctxBuilder().projectedColumns(List.of("id")).errorPolicy(unlimitedNullField).build()
            )
        );

        // Two-path fixture 2: both paths scalar (a -> b -> c = 42 and "a.b" -> c = 7) — ambiguous dotted name
        // must also decline pruning so projection and pruning cannot bind to different physical paths.
        MessageType scalarAmbiguous = Types.buildMessage()
            .required(INT32)
            .named("id")
            .requiredGroup()
            .requiredGroup()
            .required(INT32)
            .named("c")
            .named("b")
            .named("a")
            .requiredGroup()
            .optional(INT32)
            .named("c")
            .named("a.b")
            .named("two_path_scalar");
        byte[] scalarData = writeParquet(scalarAmbiguous, 1, (rg, f) -> {
            Group g = f.newGroup().append("id", 2);
            g.addGroup("a").addGroup("b").append("c", 42);
            g.addGroup("a.b").append("c", 7);
            return List.of(g);
        }, 1);
        ParquetReaderCounters scalarCounters = (ParquetReaderCounters) prunedRepeated.newReadCounters();
        assertEquals(
            List.of(2),
            readIntColumn(
                prunedRepeated,
                scalarData,
                ctxBuilder().projectedColumns(List.of("id")).errorPolicy(unlimitedNullField).readCounters(scalarCounters).build()
            )
        );
        assertEquals(0L, scalarCounters.snapshot().rowGroupsTotal());
    }

    public void testRemintWithOrdinaryFilterAndNonMillisTemporalUnits() throws Exception {
        MessageType schema = Types.buildMessage().required(INT32).named("id").required(INT32).named("val").named("remint");
        byte[] data = writeParquet(schema, 10, (rg, f) -> {
            List<Group> rows = new ArrayList<>(10);
            for (int r = 0; r < 10; r++) {
                rows.add(f.newGroup().append("id", rg * 100 + r).append("val", r));
            }
            return rows;
        }, 3);

        // Drive a schema-adapted FileSplit (val widened INT32 -> LONG via SchemaReconciliation) through
        // FileSourceFactory / AsyncExternalSourceOperatorFactory#readerForFile, with a stale plan-time
        // pushedFilter (`val == 5`) that readerForMapping must re-mint from pushedExpressions (`val == 3L`)
        // while keeping pruningConditions (`id >= 100`).
        StoragePath splitPath = StoragePath.of("memory://adapted/remint.parquet");
        StorageProvider mem = memProvider(data);
        ParquetFormatReader baseReader = new ParquetFormatReader(blockFactory, true);
        SourceMetadata fileMeta = baseReader.metadata(storageObject(data, splitPath));
        StoragePath siblingPath = StoragePath.of("memory://adapted/sibling.parquet");
        SourceMetadata siblingMeta = new SimpleSourceMetadata(
            List.of(DatasetField.value("id", DataType.INTEGER, false), DatasetField.value("val", DataType.LONG, false)),
            "parquet",
            siblingPath.toString()
        );
        SchemaReconciliation.Result reconciled = SchemaReconciliation.reconcileUnionByName(
            Map.of(splitPath, fileMeta, siblingPath, siblingMeta),
            w -> {}
        );
        FileSplit split = FileSplit.withReadSchema(
            "file",
            splitPath,
            0L,
            data.length,
            "parquet",
            Map.of(),
            Map.of(),
            reconciled.perFileInfo().get(splitPath).mapping(),
            fileMeta.schema()
        );
        EncryptionService noopEnc = new EncryptionService() {
            @Override
            public EncryptedData encrypt(byte[] b) {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte[] decrypt(EncryptedData e) {
                throw new UnsupportedOperationException();
            }
        };
        DataSourcePlugin memPlugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("memory");
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings s) {
                return Map.of("memory", StorageProviderFactory.noConfigKeys(() -> mem));
            }
        };
        List<DataSourcePlugin> plugins = List.of(new ParquetDataSourcePlugin(), memPlugin);
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (
            DataSourceModule mod = new DataSourceModule(
                plugins,
                DataSourceCapabilities.build(plugins),
                Settings.EMPTY,
                blockFactory,
                exec,
                new DataSourceCredentials(noopEnc),
                () -> false
            )
        ) {
            ExternalSourceFactory factory = mod.sourceFactories().get("file");
            ReferenceAttribute idAttr = new ReferenceAttribute(SRC, "id", DataType.INTEGER);
            ReferenceAttribute valAttr = new ReferenceAttribute(SRC, "val", DataType.LONG);
            Object staleVal5Filter = baseReader.filterPushdownSupport()
                .pushFilters(
                    List.of(new Equals(SRC, new ReferenceAttribute(SRC, "val", DataType.INTEGER), new Literal(SRC, 5, DataType.INTEGER)))
                )
                .pushedFilter();
            SourceOperatorContext ctx = SourceOperatorContext.builder()
                .sourceType("file")
                .path(splitPath)
                .attributes(List.of(idAttr, valAttr))
                .unifiedSchema(reconciled.unifiedSchema())
                .sliceQueue(new ExternalSliceQueue(List.of(split)))
                .pushedFilter(staleVal5Filter)
                .pushedExpressions(List.of(new Equals(SRC, valAttr, new Literal(SRC, 3L, DataType.LONG))))
                .pruningConditions(List.of(new GreaterThanOrEqual(SRC, idAttr, new Literal(SRC, 100, DataType.INTEGER), null)))
                .executor(Runnable::run)
                .build();
            DriverContext dc = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
            List<Integer> ids = new ArrayList<>();
            List<Long> vals = new ArrayList<>();
            ParquetReaderStatus status;
            try (SourceOperator op = factory.operatorFactory().create(ctx).get(dc)) {
                while (op.isFinished() == false) {
                    Page page = op.getOutput();
                    if (page != null) {
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            ids.add(((IntBlock) page.getBlock(0)).getInt(i));
                            vals.add(((LongBlock) page.getBlock(1)).getLong(i));
                        }
                        page.releaseBlocks();
                    }
                }
                AsyncExternalSourceOperator.Status opStatus = (AsyncExternalSourceOperator.Status) op.status();
                status = (ParquetReaderStatus) opStatus.formatReader();
            }
            assertEquals(List.of(103, 203), ids);
            assertEquals(List.of(3L, 3L), vals);
            assertEquals(2L, status.rowsEmitted());
            assertEquals(3L, status.rowGroupsTotal());
            assertEquals(2L, status.rowGroupsKept());
            assertTrue(status.lateMaterializationUsed());
            assertEquals(List.of("val"), status.predicateColumns());
            assertEquals(PerColumnStatus.MATERIALIZATION_LATE, status.columns().get("id").materialization());
        } finally {
            exec.shutdownNow();
        }

        for (LogicalTypeAnnotation.TimeUnit unit : List.of(LogicalTypeAnnotation.TimeUnit.MICROS, LogicalTypeAnnotation.TimeUnit.NANOS)) {
            MessageType tsSchema = Types.buildMessage()
                .required(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, unit))
                .named("ts")
                .named("ts_" + unit);
            long scale = unit == LogicalTypeAnnotation.TimeUnit.MICROS ? 1_000L : 1L;
            byte[] tsData = writeParquet(tsSchema, 10, (rg, f) -> {
                List<Group> group = new ArrayList<>(10);
                long base = (rg == 0 ? 1_000_000_000L : 5_000_000_000L) / scale;
                for (int r = 0; r < 10; r++) {
                    group.add(f.newGroup().append("ts", base + r));
                }
                return group;
            }, 2);
            assertEquals(
                10L,
                countRows(
                    pruner(
                        new GreaterThanOrEqual(
                            SRC,
                            new ReferenceAttribute(SRC, "ts", DataType.DATE_NANOS),
                            new Literal(SRC, 5_000_000_000L, DataType.DATE_NANOS),
                            null
                        )
                    ),
                    tsData,
                    ctxBuilder().build(),
                    true
                )
            );
        }
    }

    private ParquetFormatReader pruner(Expression... exprs) {
        return new ParquetFormatReader(blockFactory, true).withPruningConditions(List.of(exprs));
    }

    private static FormatReadContext.Builder ctxBuilder() {
        return FormatReadContext.builder().batchSize(64);
    }

    private static byte[] writeParquet(
        MessageType schema,
        int rgRowLimit,
        BiFunction<Integer, SimpleGroupFactory, List<Group>> fn,
        int numGroups
    ) throws IOException {
        return writeParquet(schema, rgRowLimit, rgRowLimit, false, fn, numGroups);
    }

    private static byte[] writeParquet(
        MessageType schema,
        int rgRowLimit,
        int pageRowLimit,
        boolean dictionaryEncoding,
        BiFunction<Integer, SimpleGroupFactory, List<Group>> fn,
        int numGroups
    ) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        OutputFile outputFile = new OutputFile() {
            @Override
            public PositionOutputStream create(long b) {
                return posStream(out);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long b) {
                return posStream(out);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }

            @Override
            public String getPath() {
                return "memory://pruning_test.parquet";
            }
        };
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withRowGroupRowCountLimit(rgRowLimit)
                .withPageSize(64 * 1024)
                .withPageRowCountLimit(pageRowLimit)
                .withDictionaryEncoding(dictionaryEncoding)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int rg = 0; rg < numGroups; rg++) {
                for (Group g : fn.apply(rg, factory)) {
                    writer.write(g);
                }
            }
        }
        return out.toByteArray();
    }

    private static PositionOutputStream posStream(ByteArrayOutputStream out) {
        return new PositionOutputStream() {
            private long pos;

            @Override
            public long getPos() {
                return pos;
            }

            @Override
            public void write(int b) {
                out.write(b);
                pos++;
            }

            @Override
            public void write(byte[] b, int off, int len) {
                out.write(b, off, len);
                pos += len;
            }
        };
    }

    private long countRows(FormatReader reader, byte[] data, FormatReadContext ctx, boolean assertZeroLateMat) throws IOException {
        long rows = 0;
        try (CloseableIterator<Page> it = reader.read(storageObject(data, StoragePath.of("memory://pruning_test.parquet")), ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            if (assertZeroLateMat && it instanceof OptimizedParquetColumnIterator opt) {
                assertEquals(0L, opt.rowsEliminatedByLateMaterializationForTests());
            }
        }
        return rows;
    }

    private List<Integer> readIntColumn(FormatReader reader, byte[] data, FormatReadContext ctx) throws IOException {
        List<Integer> values = new ArrayList<>();
        try (CloseableIterator<Page> it = reader.read(storageObject(data, StoragePath.of("memory://pruning_test.parquet")), ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                IntBlock block = (IntBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    values.add(block.getInt(i));
                }
                page.releaseBlocks();
            }
        }
        return values;
    }

    private List<Long> readLongColumn(FormatReader reader, byte[] data, FormatReadContext ctx) throws IOException {
        List<Long> values = new ArrayList<>();
        try (CloseableIterator<Page> it = reader.read(storageObject(data, StoragePath.of("memory://pruning_test.parquet")), ctx)) {
            while (it.hasNext()) {
                Page page = it.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    values.add(block.getLong(i));
                }
                page.releaseBlocks();
            }
        }
        return values;
    }

    private static StorageProvider memProvider(byte[] data) {
        return new StorageProvider() {
            @Override
            public StorageChildren listChildren(StoragePath p, int limit) {
                return null;
            }

            @Override
            public StorageObject newObject(StoragePath p) {
                return storageObject(data, p);
            }

            @Override
            public StorageObject newObject(StoragePath p, long l) {
                return storageObject(data, p);
            }

            @Override
            public StorageObject newObject(StoragePath p, long l, Instant lm) {
                return storageObject(data, p);
            }

            @Override
            public StorageIterator listObjects(StoragePath p, boolean r) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists(StoragePath p) {
                return true;
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("memory");
            }

            @Override
            public void close() {}
        };
    }

    private static StorageObject storageObject(byte[] data, StoragePath path) {
        return recordingStorageObject(data, path, null);
    }

    private static StorageObject recordingStorageObject(byte[] data, StoragePath path, List<long[]> gets) {
        return new AbstractTestStorageObject() {
            @Override
            public String version() {
                return "v1";
            }

            @Override
            public InputStream newStream() {
                if (gets != null) {
                    gets.add(new long[] { 0L, data.length });
                }
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long pos, long len) {
                if (gets != null) {
                    gets.add(new long[] { pos, len });
                }
                return new ByteArrayInputStream(data, (int) pos, (int) Math.min(len, data.length - pos));
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }
        };
    }
}
