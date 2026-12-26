/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.knn;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.index.codec.vectors.diskbbq.AshConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.knn.data.DatasetConfig;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class TestConfigurationTests extends ESTestCase {

    /** Prevent reuse of GPU graphs built with the previous ef_construction default. */
    public void testGpuHnswIndexPathIncludesEfConstruction() throws Exception {
        var builder = new TestConfiguration.Builder().setIndexType("gpu_hnsw").setDocVectors(List.of("docs")).setDimensions(128);
        var dirConfig = KnnIndexTester.getDirectoryTypeConfig("default");
        assertThat(KnnIndexTester.formatIndexPath(builder.build(), dirConfig), containsString("-gpu_hnsw-100.index"));
        var previousConfig = builder.setHnswEfConstruction(200).build();
        assertThat(KnnIndexTester.formatIndexPath(previousConfig, dirConfig), containsString("-gpu_hnsw-200.index"));
    }

    public void testSlicedIvfIndexPathIncludesLayoutVersion() throws Exception {
        String json = """
            {
              "dataset": {
                "file": {
                  "doc_vectors": ["/path/to/docs"],
                  "query_vectors": "/path/to/queries",
                  "num_partitions": 2,
                  "slices": true
                }
              },
              "dimensions": 128,
              "index_type": "ivf",
              "quantize_bits": 4
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertTrue(config.usesSlicedIvf());
            assertThat(
                KnnIndexTester.formatIndexPath(config, KnnIndexTester.getDirectoryTypeConfig("default")),
                containsString("-slice-key-v1.index")
            );
        }
    }

    public void testAshDerivesConfigFromDimsUnlessProjectionIsConfigured() throws Exception {
        String base = """
            {
              "dataset": {
                "file": {
                  "doc_vectors": ["/path/to/docs"],
                  "query_vectors": "/path/to/queries"
                }
              },
              "dimensions": 3072,
              "index_type": "ivf",
              "quantization_type": "ash"%s
            }
            """;
        String defaultDir = "default";

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), Strings.format(base, ""))) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertTrue(KnnIndexTester.usesDimsDerivedAsh(config));
            AshConfigResolver resolver = KnnIndexTester.ashConfigResolver(config);
            assertEquals(IvfSegmentConfig.AshConfig.forDims(3072, null), resolver.resolve(3072));
            String indexPath = KnnIndexTester.formatIndexPath(config, KnnIndexTester.getDirectoryTypeConfig(defaultDir));
            assertThat(indexPath, containsString("-dims"));
            assertThat(indexPath, containsString("-codes-v2"));
        }

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), Strings.format(base, ", \"quantize_bits\": 2"))) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertTrue(KnnIndexTester.usesDimsDerivedAsh(config));
            assertEquals(2, KnnIndexTester.ashConfigResolver(config).resolve(3072).bitsPerDim());
        }

        try (
            XContentParser parser = createParser(XContentType.JSON.xContent(), Strings.format(base, ", \"projected_dims_fraction\": 0.5"))
        ) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertFalse(KnnIndexTester.usesDimsDerivedAsh(config));
            IvfSegmentConfig.AshConfig resolved = KnnIndexTester.ashConfigResolver(config).resolve(3072);
            assertEquals(IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM, resolved.bitsPerDim());
            assertEquals(1024, resolved.projectedDims(3072));
            assertThat(
                KnnIndexTester.formatIndexPath(config, KnnIndexTester.getDirectoryTypeConfig(defaultDir)),
                not(containsString("-dims"))
            );
        }
    }

    public void testParameterParsing() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "query_vectors": "/path/to/queries",
              "dimensions": 128,
              "num_candidates": [10, 20],
              "k": [5, 10],
              "visit_percentage": [0.5],
              "over_sampling_factor": [2.0],
              "search_threads": [1],
              "num_searchers": [1],
              "filter_selectivity": [0.8],
              "filter_cache": [true],
              "early_termination": [false],
              "seed": [123]
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertEquals(128, config.dimensions());
            assertEquals(1, config.docVectors().size());
            assertTrue(config.docVectors().get(0).equals(PathUtils.get("/path/to/docs")));
            assertTrue(config.queryVectors().equals(PathUtils.get("/path/to/queries")));

            List<SearchParameters> params = config.searchParams();
            assertEquals(4, params.size());

            // Verify combinations
            // Order: numCandidates, k, ...
            // result = [[10, 5], [10, 10], [20, 5], [20, 10]]

            assertEquals(10, params.get(0).numCandidates());
            assertEquals(5, params.get(0).topK());

            assertEquals(10, params.get(1).numCandidates());
            assertEquals(10, params.get(1).topK());

            assertEquals(20, params.get(2).numCandidates());
            assertEquals(5, params.get(2).topK());

            assertEquals(20, params.get(3).numCandidates());
            assertEquals(10, params.get(3).topK());
        }
    }

    public void testExactSearchParsingDefaults() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertEquals(1, config.searchParams().size());
            assertFalse(config.searchParams().get(0).exact());
            assertFalse(config.searchParams().get(0).exactQuantized());
        }
    }

    public void testExactSearchParsing() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "quantize_bits": 4,
              "exact": [true],
              "exact_quantized": [true]
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertEquals(1, config.searchParams().size());
            assertTrue(config.searchParams().get(0).exact());
            assertTrue(config.searchParams().get(0).exactQuantized());
        }
    }

    public void testQueryQuantizeBitsParsing() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "index_type": "ivf",
              "quantize_bits": 1,
              "query_quantize_bits": 1
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertEquals(KnnIndexTester.IndexType.IVF, config.indexType());
            assertEquals(1, config.quantizeBits().intValue());
            assertEquals(1, config.queryQuantizeBits().intValue());
        }
    }

    public void testNumDeletedDocsParsing() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "num_docs": 1000,
              "num_deleted_docs": 100,
              "delete_seed": 42
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertEquals(1000, config.numDocs());
            assertEquals(100, config.numDeletedDocs());
            assertEquals(42L, config.deleteSeed());
        }
    }

    public void testNumDeletedDocsValidation() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "num_docs": 100,
              "num_deleted_docs": 100
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> TestConfiguration.fromXContent(parser));
            assertTrue(e.getMessage(), e.getMessage().contains("num_deleted_docs"));
        }
    }

    public void testHelp() throws Exception {
        KnnIndexTester.main(new String[] { "--help" });
    }

    public void testDatasetConfigParsePartitionGenerated() throws Exception {
        String json = """
            {
              "dataset": {
                "random_generated": {
                  "num_partitions": 50,
                  "partition_distribution": "zipf",
                  "generator_seed": 99
                }
              },
              "dimensions": 64,
              "num_docs": 1000,
              "num_queries": 10
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertThat(config.datasetConfig(), instanceOf(DatasetConfig.RandomGenerated.class));
            DatasetConfig.RandomGenerated pg = (DatasetConfig.RandomGenerated) config.datasetConfig();
            assertEquals(50, pg.numPartitions());
            assertEquals(DatasetConfig.PartitionDistribution.ZIPF, pg.partitionDistribution());
            assertEquals(99L, pg.generatorSeed());
            assertEquals(64, config.dimensions());
            assertEquals(1000, config.numDocs());
        }
    }

    public void testDatasetConfigParseExplicitGcp() throws Exception {
        String json = """
            {
              "dataset": {
                "gcp": {
                  "name": "explicit-dataset"
                }
              },
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128
            }
            """;

        // Use PARSER.apply to test only the parsing, not build() which requires GCS
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration.Builder builder = TestConfiguration.PARSER.apply(parser, null);
            assertThat(builder.datasetConfig(), instanceOf(DatasetConfig.GcpDataset.class));
            assertEquals("explicit-dataset", ((DatasetConfig.GcpDataset) builder.datasetConfig()).name());
        }
    }

    public void testDatasetConfigPartitionGeneratedDefaults() throws Exception {
        String json = """
            {
              "dataset": {
                "random_generated": {}
              },
              "dimensions": 32,
              "num_docs": 500,
              "num_queries": 5
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertThat(config.datasetConfig(), instanceOf(DatasetConfig.RandomGenerated.class));
            DatasetConfig.RandomGenerated pg = (DatasetConfig.RandomGenerated) config.datasetConfig();
            assertEquals(42L, pg.generatorSeed());
        }
    }

    public void testDatasetConfigRoundtripPartitionGenerated() throws Exception {
        // Parse a partition_generated config
        String json = """
            {
              "dataset": {
                "random_generated": {
                  "num_partitions": 25,
                  "partition_distribution": "uniform",
                  "generator_seed": 777
                }
              },
              "dimensions": 64,
              "num_docs": 2000,
              "num_queries": 20
            }
            """;

        TestConfiguration.Builder builder;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            builder = TestConfiguration.PARSER.apply(parser, null);
        }

        // Serialize via toXContent
        String serialized = Strings.toString(builder, false, false);

        // Re-parse the serialized output and verify the dataset config survived the roundtrip
        try (XContentParser parser2 = createParser(XContentType.JSON.xContent(), serialized)) {
            TestConfiguration config2 = TestConfiguration.fromXContent(parser2);
            assertThat(config2.datasetConfig(), instanceOf(DatasetConfig.RandomGenerated.class));
            DatasetConfig.RandomGenerated pg = (DatasetConfig.RandomGenerated) config2.datasetConfig();
            assertEquals(25, pg.numPartitions());
            assertEquals(DatasetConfig.PartitionDistribution.UNIFORM, pg.partitionDistribution());
            assertEquals(777L, pg.generatorSeed());
        }
    }

    public void testDatasetConfigUnknownTypeThrows() throws Exception {
        String json = """
            {
              "dataset": {
                "unknown_type": {
                  "foo": "bar"
                }
              },
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            expectThrows(IllegalArgumentException.class, () -> TestConfiguration.fromXContent(parser));
        }
    }

    public void testDatasetConfigParseFileDataset() throws Exception {
        String json = """
            {
              "dataset": {
                "file": {
                  "doc_vectors": ["/data/docs1.fvec", "/data/docs2.fvec"],
                  "query_vectors": "/data/queries.fvec"
                }
              },
              "dimensions": 128,
              "num_docs": 5000,
              "num_queries": 50
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertThat(config.datasetConfig(), instanceOf(DatasetConfig.FileDataset.class));
            DatasetConfig.FileDataset fd = (DatasetConfig.FileDataset) config.datasetConfig();
            assertThat(fd.docVectors(), contains("/data/docs1.fvec", "/data/docs2.fvec"));
            assertEquals("/data/queries.fvec", fd.queryVectors());
            assertThat(config.docVectors(), hasSize(2));
            assertEquals(PathUtils.get("/data/docs1.fvec"), config.docVectors().get(0));
            assertEquals(PathUtils.get("/data/queries.fvec"), config.queryVectors());
        }
    }

    public void testDatasetConfigParseFileDatasetNoQueries() throws Exception {
        String json = """
            {
              "dataset": {
                "file": {
                  "doc_vectors": ["/data/docs.fvec"]
                }
              },
              "dimensions": 64,
              "num_docs": 100,
              "num_queries": 10
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            TestConfiguration config = TestConfiguration.fromXContent(parser);
            assertThat(config.datasetConfig(), instanceOf(DatasetConfig.FileDataset.class));
            DatasetConfig.FileDataset fd = (DatasetConfig.FileDataset) config.datasetConfig();
            assertThat(fd.docVectors(), contains("/data/docs.fvec"));
            assertNull(fd.queryVectors());
            assertNull(config.queryVectors());
        }
    }

    public void testDatasetConfigFileDatasetMissingDocVectorsThrows() throws Exception {
        String json = """
            {
              "dataset": {
                "file": {
                  "query_vectors": "/data/queries.fvec"
                }
              },
              "dimensions": 128
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            expectThrows(Exception.class, () -> TestConfiguration.fromXContent(parser));
        }
    }

    public void testDatasetConfigRoundtripFileDataset() throws Exception {
        String json = """
            {
              "dataset": {
                "file": {
                  "doc_vectors": ["/data/docs.fvec"],
                  "query_vectors": "/data/queries.fvec"
                }
              },
              "dimensions": 64,
              "num_docs": 500,
              "num_queries": 10
            }
            """;

        TestConfiguration.Builder builder;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            builder = TestConfiguration.PARSER.apply(parser, null);
        }

        String serialized = Strings.toString(builder, false, false);

        try (XContentParser parser2 = createParser(XContentType.JSON.xContent(), serialized)) {
            TestConfiguration.Builder builder2 = TestConfiguration.PARSER.apply(parser2, null);
            assertThat(builder2.datasetConfig(), instanceOf(DatasetConfig.FileDataset.class));
            DatasetConfig.FileDataset fd = (DatasetConfig.FileDataset) builder2.datasetConfig();
            assertThat(fd.docVectors(), contains("/data/docs.fvec"));
            assertEquals("/data/queries.fvec", fd.queryVectors());
        }
    }

    public void testExactQuantizedRequiresQuantizedIndex() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "exact": [true],
              "exact_quantized": [true]
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> TestConfiguration.fromXContent(parser));
            assertTrue(e.getMessage(), e.getMessage().contains("exact_quantized requires a quantized index"));
        }
    }

    /** A sweep that mixes raw and quantized scores would silently benchmark the same IVF scorer twice. */
    public void testExactQuantizedRejectsIvf() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "index_type": "ivf",
              "quantize_bits": 4,
              "exact": [true],
              "exact_quantized": [false, true]
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> TestConfiguration.fromXContent(parser));
            assertThat(e.getMessage(), containsString("exact_quantized is not supported for index_type: ivf"));
        }
    }

    /** ASH can derive its bit width, so the IVF restriction also applies without explicit quantize_bits. */
    public void testExactQuantizedRejectsIvfInSearchParams() throws Exception {
        String json = """
            {
              "doc_vectors": ["/path/to/docs"],
              "dimensions": 128,
              "index_type": "ivf",
              "quantization_type": "ash",
              "exact": [true],
              "search_params": [{"exact_quantized": false}, {"exact_quantized": true}]
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> TestConfiguration.fromXContent(parser));
            assertThat(e.getMessage(), containsString("exact_quantized is not supported for index_type: ivf"));
        }
    }

    /** With search_params, the top-level value is only a default. */
    public void testSearchParamsCanDisableExactQuantizedForIvf() throws Exception {
        TestConfiguration config = new TestConfiguration.Builder().setDocVectors(List.of("/path/to/docs"))
            .setDimensions(128)
            .setIndexType("ivf")
            .setQuantizeBits(4)
            .setExact(List.of(true))
            .setExactQuantized(List.of(true))
            .setSearchParams(List.of(new SearchParameters.Builder().setExactQuantized(false)))
            .build();

        assertFalse(config.searchParams().getFirst().exactQuantized());
    }

    public void testDatasetConfigInvalidDistributionThrows() throws Exception {
        String json = """
            {
              "dataset": {
                "partition_generated": {
                  "num_partitions": 10,
                  "partition_distribution": "invalid_distribution",
                  "generator_seed": 1
                }
              },
              "dimensions": 32,
              "num_docs": 100,
              "num_queries": 5
            }
            """;

        try (XContentParser parser = createParser(XContentType.JSON.xContent(), json)) {
            // Distribution is validated at parse time via the enum
            expectThrows(IllegalArgumentException.class, () -> TestConfiguration.fromXContent(parser));
        }
    }

}
