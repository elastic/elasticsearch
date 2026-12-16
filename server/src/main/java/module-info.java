/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

import org.elasticsearch.plugins.internal.RestExtension;
import org.elasticsearch.reservedstate.ReservedStateHandlerProvider;

/** The Elasticsearch Server Module. */
module org.elasticsearch.server {
    requires java.logging;
    requires java.security.jgss;
    requires java.sql;
    requires java.management;
    requires jdk.unsupported;
    requires java.net.http; // required by ingest-geoip's dependency maxmind.geoip2 https://github.com/elastic/elasticsearch/issues/93553

    requires org.elasticsearch.cli;
    requires org.elasticsearch.base;
    requires org.elasticsearch.nativeaccess;
    requires org.elasticsearch.geo;
    requires org.elasticsearch.lz4;
    requires org.elasticsearch.xcontent;
    requires org.elasticsearch.logging;
    requires org.elasticsearch.plugin;
    requires org.elasticsearch.plugin.analysis;
    requires org.elasticsearch.grok;
    requires org.elasticsearch.useragent.api;
    requires org.elasticsearch.iplocation.api;
    requires org.elasticsearch.tdigest;
    requires org.elasticsearch.exponentialhistogram;
    requires transitive org.elasticsearch.lucene.store;
    requires org.elasticsearch.simdvec;
    requires org.elasticsearch.simdjson;
    requires org.elasticsearch.columnar;
    requires org.elasticsearch.entitlement;
    requires org.elasticsearch.zstd;

    requires hppc;
    requires HdrHistogram;
    requires jopt.simple;
    requires log4j2.ecs.layout;
    requires org.lz4.java;

    requires org.apache.logging.log4j;
    requires org.apache.logging.log4j.core;

    requires org.apache.lucene.analysis.common;
    requires org.apache.lucene.backward_codecs;
    requires org.apache.lucene.core;
    requires org.apache.lucene.grouping;
    requires org.apache.lucene.highlighter;
    requires org.apache.lucene.join;
    requires org.apache.lucene.memory;
    requires org.apache.lucene.misc;
    requires org.apache.lucene.queries;
    requires org.apache.lucene.queryparser;
    requires org.apache.lucene.sandbox;
    requires org.apache.lucene.suggest;

    exports org.elasticsearch;
    exports org.elasticsearch.action;
    exports org.elasticsearch.action.admin.cluster.allocation;
    exports org.elasticsearch.action.admin.cluster.configuration;
    exports org.elasticsearch.action.admin.cluster.coordination;
    exports org.elasticsearch.action.admin.cluster.desirednodes;
    exports org.elasticsearch.action.admin.cluster.health;
    exports org.elasticsearch.action.admin.cluster.node.capabilities;
    exports org.elasticsearch.action.admin.cluster.node.hotthreads;
    exports org.elasticsearch.action.admin.cluster.node.info;
    exports org.elasticsearch.action.admin.cluster.node.reload;
    exports org.elasticsearch.action.admin.cluster.node.shutdown;
    exports org.elasticsearch.action.admin.cluster.node.stats;
    exports org.elasticsearch.action.admin.cluster.node.tasks.cancel;
    exports org.elasticsearch.action.admin.cluster.node.tasks.get;
    exports org.elasticsearch.action.admin.cluster.node.tasks.list;
    exports org.elasticsearch.action.admin.cluster.node.usage;
    exports org.elasticsearch.action.admin.cluster.remote;
    exports org.elasticsearch.action.admin.cluster.repositories.cleanup;
    exports org.elasticsearch.action.admin.cluster.repositories.delete;
    exports org.elasticsearch.action.admin.cluster.repositories.get;
    exports org.elasticsearch.action.admin.cluster.repositories.put;
    exports org.elasticsearch.action.admin.cluster.repositories.verify;
    exports org.elasticsearch.action.admin.cluster.reroute;
    exports org.elasticsearch.action.admin.cluster.settings;
    exports org.elasticsearch.action.admin.cluster.shards;
    exports org.elasticsearch.action.admin.cluster.snapshots.clone;
    exports org.elasticsearch.action.admin.cluster.snapshots.create;
    exports org.elasticsearch.action.admin.cluster.snapshots.delete;
    exports org.elasticsearch.action.admin.cluster.snapshots.features;
    exports org.elasticsearch.action.admin.cluster.snapshots.get;
    exports org.elasticsearch.action.admin.cluster.snapshots.get.shard;
    exports org.elasticsearch.action.admin.cluster.snapshots.restore;
    exports org.elasticsearch.action.admin.cluster.snapshots.status;
    exports org.elasticsearch.action.admin.cluster.state;
    exports org.elasticsearch.action.admin.cluster.stats;
    exports org.elasticsearch.action.admin.cluster.storedscripts;
    exports org.elasticsearch.action.admin.cluster.tasks;
    exports org.elasticsearch.action.admin.indices.alias;
    exports org.elasticsearch.action.admin.indices.alias.get;
    exports org.elasticsearch.action.admin.indices.analyze;
    exports org.elasticsearch.action.admin.indices.cache.clear;
    exports org.elasticsearch.action.admin.indices.close;
    exports org.elasticsearch.action.admin.indices.create;
    exports org.elasticsearch.action.admin.indices.dangling;
    exports org.elasticsearch.action.admin.indices.dangling.delete;
    exports org.elasticsearch.action.admin.indices.dangling.find;
    exports org.elasticsearch.action.admin.indices.dangling.import_index;
    exports org.elasticsearch.action.admin.indices.dangling.list;
    exports org.elasticsearch.action.admin.indices.delete;
    exports org.elasticsearch.action.admin.indices.diskusage;
    exports org.elasticsearch.action.admin.indices.flush;
    exports org.elasticsearch.action.admin.indices.forcemerge;
    exports org.elasticsearch.action.admin.indices.get;
    exports org.elasticsearch.action.admin.indices.mapping.get;
    exports org.elasticsearch.action.admin.indices.mapping.put;
    exports org.elasticsearch.action.admin.indices.open;
    exports org.elasticsearch.action.admin.indices.readonly;
    exports org.elasticsearch.action.admin.indices.recovery;
    exports org.elasticsearch.action.admin.indices.refresh;
    exports org.elasticsearch.action.admin.indices.resolve;
    exports org.elasticsearch.action.admin.indices.rollover;
    exports org.elasticsearch.action.admin.indices.segments;
    exports org.elasticsearch.action.admin.indices.settings.get;
    exports org.elasticsearch.action.admin.indices.settings.put;
    exports org.elasticsearch.action.admin.indices.shards;
    exports org.elasticsearch.action.admin.indices.shrink;
    exports org.elasticsearch.action.admin.indices.stats;
    exports org.elasticsearch.action.admin.indices.template.delete;
    exports org.elasticsearch.action.admin.indices.template.get;
    exports org.elasticsearch.action.admin.indices.template.post;
    exports org.elasticsearch.action.admin.indices.template.put;
    exports org.elasticsearch.action.admin.indices.validate.query;
    exports org.elasticsearch.action.bulk;
    exports org.elasticsearch.action.datastreams;
    exports org.elasticsearch.action.delete;
    exports org.elasticsearch.action.explain;
    exports org.elasticsearch.action.fieldcaps;
    exports org.elasticsearch.action.get;
    exports org.elasticsearch.action.index;
    exports org.elasticsearch.action.ingest;
    exports org.elasticsearch.action.resync;
    exports org.elasticsearch.action.search;
    exports org.elasticsearch.action.support;
    exports org.elasticsearch.action.support.broadcast;
    exports org.elasticsearch.action.support.broadcast.node;
    exports org.elasticsearch.action.support.broadcast.unpromotable;
    exports org.elasticsearch.action.support.master;
    exports org.elasticsearch.action.support.nodes;
    exports org.elasticsearch.action.support.local;
    exports org.elasticsearch.action.support.replication;
    exports org.elasticsearch.action.support.single.shard;
    exports org.elasticsearch.action.support.tasks;
    exports org.elasticsearch.action.termvectors;
    exports org.elasticsearch.action.update;
    exports org.elasticsearch.bootstrap;
    exports org.elasticsearch.client.internal;
    exports org.elasticsearch.client.internal.node;
    exports org.elasticsearch.client.internal.support;
    exports org.elasticsearch.client.internal.transport;
    exports org.elasticsearch.cluster;
    exports org.elasticsearch.cluster.action.index;
    exports org.elasticsearch.cluster.action.shard;
    exports org.elasticsearch.cluster.block;
    exports org.elasticsearch.cluster.coordination;
    exports org.elasticsearch.cluster.coordination.stateless;
    exports org.elasticsearch.cluster.health;
    exports org.elasticsearch.cluster.metadata;
    exports org.elasticsearch.cluster.node;
    exports org.elasticsearch.cluster.project;
    exports org.elasticsearch.cluster.routing;
    exports org.elasticsearch.cluster.routing.allocation;
    exports org.elasticsearch.cluster.routing.allocation.allocator;
    exports org.elasticsearch.cluster.routing.allocation.command;
    exports org.elasticsearch.cluster.routing.allocation.decider;
    exports org.elasticsearch.cluster.service;
    exports org.elasticsearch.cluster.version;
    exports org.elasticsearch.common;
    exports org.elasticsearch.common.blobstore;
    exports org.elasticsearch.common.blobstore.fs;
    exports org.elasticsearch.common.blobstore.support;
    exports org.elasticsearch.common.breaker;
    exports org.elasticsearch.common.bytes;
    exports org.elasticsearch.common.cache;
    exports org.elasticsearch.common.cli;
    exports org.elasticsearch.common.collect;
    exports org.elasticsearch.common.component;
    exports org.elasticsearch.common.compress;
    exports org.elasticsearch.common.document;
    exports org.elasticsearch.common.file;
    exports org.elasticsearch.common.geo;
    exports org.elasticsearch.common.hash;
    exports org.elasticsearch.injection.api;
    exports org.elasticsearch.injection.guice;
    exports org.elasticsearch.injection.guice.binder;
    exports org.elasticsearch.injection.guice.internal;
    exports org.elasticsearch.injection.guice.matcher;
    exports org.elasticsearch.injection.guice.multibindings;
    exports org.elasticsearch.injection.guice.name;
    exports org.elasticsearch.injection.guice.spi;
    exports org.elasticsearch.injection.guice.util;
    exports org.elasticsearch.common.io;
    exports org.elasticsearch.common.io.stream;
    exports org.elasticsearch.common.logging;
    exports org.elasticsearch.common.logging.activity;
    exports org.elasticsearch.common.lucene;
    exports org.elasticsearch.common.lucene.index;
    exports org.elasticsearch.common.lucene.search;
    exports org.elasticsearch.common.lucene.search.function;
    exports org.elasticsearch.common.lucene.store;
    exports org.elasticsearch.common.lucene.uid;
    exports org.elasticsearch.common.metrics;
    exports org.elasticsearch.common.network;
    exports org.elasticsearch.common.path;
    exports org.elasticsearch.common.recycler;
    exports org.elasticsearch.common.regex;
    exports org.elasticsearch.common.scheduler;
    exports org.elasticsearch.common.settings;
    exports org.elasticsearch.common.streams;
    exports org.elasticsearch.common.text;
    exports org.elasticsearch.common.time;
    exports org.elasticsearch.common.transport;
    exports org.elasticsearch.common.unit;
    exports org.elasticsearch.common.util;
    exports org.elasticsearch.common.util.concurrent;
    exports org.elasticsearch.common.util.iterable;
    exports org.elasticsearch.common.util.set;
    exports org.elasticsearch.common.xcontent;
    exports org.elasticsearch.common.xcontent.support;
    exports org.elasticsearch.discovery;
    exports org.elasticsearch.env;
    exports org.elasticsearch.escf;
    exports org.elasticsearch.features;
    exports org.elasticsearch.gateway;
    exports org.elasticsearch.health;
    exports org.elasticsearch.health.node;
    exports org.elasticsearch.health.node.tracker;
    exports org.elasticsearch.health.node.selection;
    exports org.elasticsearch.health.stats;
    exports org.elasticsearch.http;
    exports org.elasticsearch.index;
    exports org.elasticsearch.index.analysis;
    exports org.elasticsearch.index.bulk.stats;
    exports org.elasticsearch.index.cache;
    exports org.elasticsearch.index.cache.bitset;
    exports org.elasticsearch.index.cache.query;
    exports org.elasticsearch.index.cache.request;
    exports org.elasticsearch.index.codec;
    exports org.elasticsearch.index.codec.lucene50;
    exports org.elasticsearch.index.codec.lucene60;
    exports org.elasticsearch.index.codec.lucene70;
    exports org.elasticsearch.index.codec.lucene80;
    exports org.elasticsearch.index.codec.lucene84;
    exports org.elasticsearch.index.codec.lucene86;
    exports org.elasticsearch.index.codec.lucene87;
    exports org.elasticsearch.index.codec.columnar;
    exports org.elasticsearch.index.codec.tsdb;
    exports org.elasticsearch.index.codec.bloomfilter;
    exports org.elasticsearch.index.codec.storedfields;
    exports org.elasticsearch.index.codec.zstd;
    exports org.elasticsearch.index.engine;
    exports org.elasticsearch.index.fielddata;
    exports org.elasticsearch.index.fielddata.fieldcomparator;
    exports org.elasticsearch.index.fielddata.ordinals;
    exports org.elasticsearch.index.fielddata.plain;
    exports org.elasticsearch.index.fieldvisitor;
    exports org.elasticsearch.index.flush;
    exports org.elasticsearch.index.get;
    exports org.elasticsearch.index.mapper;
    exports org.elasticsearch.index.mapper.flattened;
    exports org.elasticsearch.index.mapper.vectors;
    exports org.elasticsearch.index.merge;
    exports org.elasticsearch.index.query;
    exports org.elasticsearch.index.query.functionscore;
    exports org.elasticsearch.index.query.support;
    exports org.elasticsearch.index.recovery;
    exports org.elasticsearch.index.refresh;
    exports org.elasticsearch.index.reindex;
    exports org.elasticsearch.index.search;
    exports org.elasticsearch.index.search.stats;
    exports org.elasticsearch.index.seqno;
    exports org.elasticsearch.index.shard;
    exports org.elasticsearch.index.similarity;
    exports org.elasticsearch.index.snapshots;
    exports org.elasticsearch.index.snapshots.blobstore;
    exports org.elasticsearch.index.stats;
    exports org.elasticsearch.index.store;
    exports org.elasticsearch.index.termvectors;
    exports org.elasticsearch.index.translog;
    exports org.elasticsearch.index.warmer;
    exports org.elasticsearch.indices;
    exports org.elasticsearch.indices.analysis;
    exports org.elasticsearch.indices.breaker;
    exports org.elasticsearch.indices.cluster;
    exports org.elasticsearch.indices.fielddata.cache;
    exports org.elasticsearch.indices.recovery;
    exports org.elasticsearch.indices.recovery.plan;
    exports org.elasticsearch.indices.store;
    exports org.elasticsearch.indices.system;
    exports org.elasticsearch.inference;
    exports org.elasticsearch.ingest;
    exports org.elasticsearch.internal
        to
            org.elasticsearch.serverless.version,
            org.elasticsearch.serverless.buildinfo,
            org.elasticsearch.serverless.constants;
    exports org.elasticsearch.lucene.analysis.miscellaneous;
    exports org.elasticsearch.lucene.grouping;
    exports org.elasticsearch.lucene.queries;
    exports org.elasticsearch.lucene.search;
    exports org.elasticsearch.lucene.search.cost;
    exports org.elasticsearch.lucene.search.uhighlight;
    exports org.elasticsearch.lucene.search.vectorhighlight;
    exports org.elasticsearch.lucene.similarity;
    exports org.elasticsearch.lucene.util;
    exports org.elasticsearch.monitor;
    exports org.elasticsearch.monitor.fs;
    exports org.elasticsearch.monitor.jvm;
    exports org.elasticsearch.monitor.os;
    exports org.elasticsearch.monitor.process;
    exports org.elasticsearch.node;
    exports org.elasticsearch.node.internal to org.elasticsearch.xpack.stateless.sigterm;
    exports org.elasticsearch.persistent;
    exports org.elasticsearch.persistent.decider;
    exports org.elasticsearch.plugins;
    exports org.elasticsearch.plugins.interceptor to org.elasticsearch.security, org.elasticsearch.serverless.rest;
    exports org.elasticsearch.plugins.spi;
    exports org.elasticsearch.repositories;
    exports org.elasticsearch.repositories.blobstore;
    exports org.elasticsearch.repositories.fs;
    exports org.elasticsearch.reservedstate;
    exports org.elasticsearch.reservedstate.service
        to
            org.elasticsearch.multiproject,
            org.elasticsearch.serverless.multiproject,
            org.elasticsearch.serverless.stateless;
    exports org.elasticsearch.rest;
    exports org.elasticsearch.rest.action;
    exports org.elasticsearch.rest.action.admin.cluster;
    exports org.elasticsearch.rest.action.admin.cluster.dangling;
    exports org.elasticsearch.rest.action.admin.indices;
    exports org.elasticsearch.rest.action.cat;
    exports org.elasticsearch.rest.action.document;
    exports org.elasticsearch.rest.action.ingest;
    exports org.elasticsearch.rest.action.search;
    exports org.elasticsearch.script;
    exports org.elasticsearch.script.field;
    exports org.elasticsearch.script.field.vectors;
    exports org.elasticsearch.search;
    exports org.elasticsearch.search.scheduling;
    exports org.elasticsearch.search.aggregations;
    exports org.elasticsearch.search.aggregations.bucket;
    exports org.elasticsearch.search.aggregations.bucket.composite;
    exports org.elasticsearch.search.aggregations.bucket.countedterms;
    exports org.elasticsearch.search.aggregations.bucket.filter;
    exports org.elasticsearch.search.aggregations.bucket.geogrid;
    exports org.elasticsearch.search.aggregations.bucket.global;
    exports org.elasticsearch.search.aggregations.bucket.histogram;
    exports org.elasticsearch.search.aggregations.bucket.missing;
    exports org.elasticsearch.search.aggregations.bucket.nested;
    exports org.elasticsearch.search.aggregations.bucket.range;
    exports org.elasticsearch.search.aggregations.bucket.sampler;
    exports org.elasticsearch.search.aggregations.bucket.sampler.random;
    exports org.elasticsearch.search.aggregations.bucket.terms;
    exports org.elasticsearch.search.aggregations.bucket.terms.heuristic;
    exports org.elasticsearch.search.aggregations.metrics;
    exports org.elasticsearch.search.aggregations.pipeline;
    exports org.elasticsearch.search.aggregations.support;
    exports org.elasticsearch.search.aggregations.support.values;
    exports org.elasticsearch.search.builder;
    exports org.elasticsearch.search.collapse;
    exports org.elasticsearch.search.dfs;
    exports org.elasticsearch.search.fetch;
    exports org.elasticsearch.search.fetch.subphase;
    exports org.elasticsearch.search.fetch.subphase.highlight;
    exports org.elasticsearch.search.internal;
    exports org.elasticsearch.search.lookup;
    exports org.elasticsearch.search.profile;
    exports org.elasticsearch.search.profile.aggregation;
    exports org.elasticsearch.search.profile.dfs;
    exports org.elasticsearch.search.profile.query;
    exports org.elasticsearch.search.profile.rescore;
    exports org.elasticsearch.search.query;
    exports org.elasticsearch.search.rank;
    exports org.elasticsearch.search.rank.context;
    exports org.elasticsearch.search.rank.feature;
    exports org.elasticsearch.search.rank.rerank;
    exports org.elasticsearch.search.rescore;
    exports org.elasticsearch.search.retriever;
    exports org.elasticsearch.search.retriever.rankdoc;
    exports org.elasticsearch.search.runtime;
    exports org.elasticsearch.search.searchafter;
    exports org.elasticsearch.search.slice;
    exports org.elasticsearch.search.sort;
    exports org.elasticsearch.search.suggest;
    exports org.elasticsearch.search.suggest.completion;
    exports org.elasticsearch.search.suggest.completion.context;
    exports org.elasticsearch.search.suggest.phrase;
    exports org.elasticsearch.search.suggest.term;
    exports org.elasticsearch.search.vectors;
    exports org.elasticsearch.shutdown;
    exports org.elasticsearch.snapshots;
    exports org.elasticsearch.sourcebatch;
    exports org.elasticsearch.synonyms;
    exports org.elasticsearch.tasks;
    exports org.elasticsearch.threadpool;
    exports org.elasticsearch.transport;
    exports org.elasticsearch.usage;
    exports org.elasticsearch.watcher;

    opens org.elasticsearch.common.logging to org.apache.logging.log4j.core;

    exports org.elasticsearch.action.datastreams.lifecycle;
    exports org.elasticsearch.action.datastreams.autosharding;
    exports org.elasticsearch.action.downsample;
    exports org.elasticsearch.plugins.internal
        to
            org.elasticsearch.inference,
            org.elasticsearch.metering,
            org.elasticsearch.settings.secure,
            org.elasticsearch.serverless.constants,
            org.elasticsearch.serverless.apifiltering,
            org.elasticsearch.serverless.multiproject,
            org.elasticsearch.serverless.stateless,
            org.elasticsearch.internal.security,
            org.elasticsearch.xpack.core,
            org.elasticsearch.xpack.gpu,
            org.elasticsearch.xpack.diskbbq,
            org.elasticsearch.xpack.stateless,
            co.elastic.elasticsearch.serverless.datarecovery;

    exports org.elasticsearch.telemetry.instrumentation;
    exports org.elasticsearch.telemetry.tracing;
    exports org.elasticsearch.telemetry;
    exports org.elasticsearch.telemetry.metric;

    provides org.elasticsearch.xcontent.ErrorOnUnknown with org.elasticsearch.common.xcontent.SuggestingErrorOnUnknown;
    provides org.elasticsearch.xcontent.XContentBuilderExtension with org.elasticsearch.common.xcontent.XContentElasticsearchExtension;
    provides org.elasticsearch.cli.CliToolProvider
        with
            org.elasticsearch.cluster.coordination.NodeToolCliProvider,
            org.elasticsearch.index.shard.ShardToolCliProvider;

    uses org.elasticsearch.reservedstate.service.FileSettingsServiceProvider;
    uses ReservedStateHandlerProvider;
    uses org.elasticsearch.jdk.ModuleQualifiedExportsService;
    uses org.elasticsearch.node.internal.TerminationHandlerProvider;
    uses org.elasticsearch.internal.VersionExtension;
    uses org.elasticsearch.internal.BuildExtension;
    uses org.elasticsearch.features.FeatureSpecification;
    uses org.elasticsearch.plugins.internal.LoggingDataProvider;
    uses org.elasticsearch.common.UUIDSource;

    provides org.elasticsearch.features.FeatureSpecification
        with
            org.elasticsearch.action.bulk.BulkFeatures,
            org.elasticsearch.features.InfrastructureFeatures,
            org.elasticsearch.rest.action.admin.cluster.ClusterRerouteFeatures,
            org.elasticsearch.rest.action.admin.cluster.GetSnapshotsFeatures,
            org.elasticsearch.snapshots.SnapshotEncryptedDataFeatures,
            org.elasticsearch.index.mapper.MapperFeatures,
            org.elasticsearch.index.IndexFeatures,
            org.elasticsearch.search.SearchFeatures,
            org.elasticsearch.synonyms.SynonymFeatures,
            org.elasticsearch.script.ScriptFeatures,
            org.elasticsearch.search.retriever.RetrieversFeatures,
            org.elasticsearch.action.admin.cluster.stats.ClusterStatsFeatures,
            org.elasticsearch.ingest.IngestFeatures,
            org.elasticsearch.action.admin.indices.resolve.ResolveIndexFeatures,
            org.elasticsearch.indices.recovery.RecoveryFeatures;

    uses org.elasticsearch.plugins.internal.SettingsExtension;
    uses RestExtension;
    uses org.elasticsearch.action.admin.cluster.node.info.ComponentVersionNumber;

    provides org.apache.lucene.codecs.PostingsFormat
        with
            org.elasticsearch.index.codec.lucene50.Lucene50PostingsFormat,
            org.elasticsearch.index.codec.lucene84.Lucene84PostingsFormat,
            org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat,
            org.elasticsearch.index.codec.bloomfilter.ES85BloomFilterPostingsFormat,
            org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat,
            org.elasticsearch.index.codec.postings.ES812PostingsFormat;
    provides org.apache.lucene.codecs.DocValuesFormat
        with
            org.elasticsearch.index.codec.tsdb.ES87TSDBDocValuesFormat,
            org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat,
            org.elasticsearch.index.codec.tsdb.es819.ES819Version3TSDBDocValuesFormat,
            org.elasticsearch.index.codec.tsdb.es95.ES95TSDBDocValuesFormat,
            org.elasticsearch.index.codec.bloomfilter.ES94BloomFilterDocValuesFormat;
    provides org.apache.lucene.codecs.KnnVectorsFormat
        with
            org.elasticsearch.index.codec.vectors.ES813FlatVectorFormat,
            org.elasticsearch.index.codec.vectors.ES813Int8FlatVectorFormat,
            org.elasticsearch.index.codec.vectors.ES814HnswScalarQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.ES815HnswBitVectorsFormat,
            org.elasticsearch.index.codec.vectors.ES815BitFlatVectorFormat,
            org.elasticsearch.index.codec.vectors.es816.ES816BinaryQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es816.ES816HnswBinaryQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es818.ES818BinaryQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es818.ES818HnswBinaryQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.ES920DiskBBQVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskBBQVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskASHVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat,
            org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat,
            org.elasticsearch.index.codec.vectors.es93.ES93FlatVectorFormat,
            org.elasticsearch.index.codec.vectors.es93.ES93HnswVectorsFormat,
            org.elasticsearch.index.codec.vectors.es93.ES93ScalarQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es93.ES93HnswScalarQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es93.ES93BinaryQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es93.ES93HnswBinaryQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es94.ES94HnswScalarQuantizedVectorsFormat,
            org.elasticsearch.index.codec.vectors.es94.ES94ScalarQuantizedVectorsFormat;

    provides org.apache.lucene.codecs.Codec
        with
            org.elasticsearch.index.codec.lucene80.Lucene80Codec,
            org.elasticsearch.index.codec.lucene84.Lucene84Codec,
            org.elasticsearch.index.codec.lucene86.Lucene86Codec,
            org.elasticsearch.index.codec.lucene87.Lucene87Codec,
            org.elasticsearch.index.codec.bwc.Elasticsearch814Codec,
            org.elasticsearch.index.codec.bwc.Elasticsearch816Codec,
            org.elasticsearch.index.codec.bwc.Elasticsearch900Codec,
            org.elasticsearch.index.codec.bwc.Elasticsearch900Lucene101Codec,
            org.elasticsearch.index.codec.bwc.Elasticsearch92Lucene103Codec,
            org.elasticsearch.index.codec.bwc.Elasticsearch93Lucene104Codec,
            org.elasticsearch.index.codec.Elasticsearch96Codec,
            org.elasticsearch.index.codec.bwc.ES93TSDBDefaultCompressionLucene103Codec,
            org.elasticsearch.index.codec.bwc.ES94TSDBBestCompressionLucene104Codec;

    provides org.apache.lucene.index.SortFieldProvider
        with
            org.elasticsearch.index.fielddata.plain.MultiValuedBinaryDocValuesSortField.Provider,
            org.elasticsearch.index.fielddata.plain.ColumnarNumericSortField.Provider,
            org.elasticsearch.index.ComputedKeySortField.Provider;

    provides org.apache.logging.log4j.core.util.ContextDataProvider with org.elasticsearch.common.logging.DynamicContextDataProvider;

    exports org.elasticsearch.cluster.routing.allocation.shards
        to
            org.elasticsearch.shardhealth,
            org.elasticsearch.xpack.stateless.shardhealth,
            org.elasticsearch.serverless.apifiltering;
    exports org.elasticsearch.lucene.spatial;
    exports org.elasticsearch.inference.configuration;
    exports org.elasticsearch.inference.validation;
    exports org.elasticsearch.monitor.metrics;
    exports org.elasticsearch.plugins.internal.rewriter to org.elasticsearch.inference;
    exports org.elasticsearch.lucene.util.automaton;
    exports org.elasticsearch.index.codec.perfield;
    // TODO: revert to qualified exports when ModuleQualifiedExportsService supports libraries too
    exports org.elasticsearch.index.codec.vectors; // to org.elasticsearch.test.knn, org.elasticsearch.gpu;
    exports org.elasticsearch.index.codec.vectors.es818 to org.elasticsearch.test.knn;
    exports org.elasticsearch.inference.telemetry;
    exports org.elasticsearch.index.codec.vectors.diskbbq to org.elasticsearch.test.knn, org.elasticsearch.xpack.diskbbq;
    exports org.elasticsearch.index.codec.vectors.diskbbq.next to org.elasticsearch.test.knn, org.elasticsearch.xpack.diskbbq;
    exports org.elasticsearch.index.codec.vectors.diskbbq.es94 to org.elasticsearch.test.knn, org.elasticsearch.xpack.diskbbq;
    exports org.elasticsearch.index.codec.vectors.diskbbq.es95 to org.elasticsearch.test.knn, org.elasticsearch.xpack.diskbbq;
    exports org.elasticsearch.index.codec.vectors.diskbbq.es97 to org.elasticsearch.test.knn, org.elasticsearch.xpack.diskbbq;
    exports org.elasticsearch.index.codec.vectors.cluster to org.elasticsearch.test.knn;
    exports org.elasticsearch.index.codec.vectors.es93;
    exports org.elasticsearch.index.codec.vectors.es94 to org.elasticsearch.test.knn;
    exports org.elasticsearch.search.crossproject;
    exports org.elasticsearch.index.mapper.blockloader;
    exports org.elasticsearch.index.mapper.blockloader.docvalues;
    exports org.elasticsearch.index.mapper.blockloader.docvalues.fn;
    exports org.elasticsearch.index.mapper.blockloader.docvalues.tracking;
    exports org.elasticsearch.index.mapper.blockloader.script;
    exports org.elasticsearch.readiness to org.elasticsearch.xpack.stateless.sigterm;
    exports org.elasticsearch.inference.metadata;
    exports org.elasticsearch.search.diversification;
    exports org.elasticsearch.search.diversification.mmr;
    exports org.elasticsearch.inference.completion;
    exports org.elasticsearch.dlm;
}
