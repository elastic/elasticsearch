/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.yaml.YamlXContent;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.AliasConfig;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.EnrichConfig;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.TestDataset;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader.ViewConfig;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks {@code spec_data.yml}: every file it refers to exists and every name it refers to is declared, so a mistake there fails
 * here rather than as a missing resource in the middle of loading a test cluster.
 */
public class SpecDataManifestTests extends ESTestCase {

    private static final SpecDataManifest MANIFEST = SpecDataManifest.load();

    public void testReferencedFilesExist() {
        List<String> missing = new ArrayList<>();
        for (TestDataset dataset : MANIFEST.datasets().values()) {
            checkResource(missing, "/index/mappings/" + dataset.mappingFileName());
            if (dataset.dataFileName() != null) {
                checkResource(missing, "/data/" + dataset.dataFileName());
            }
            if (dataset.settingFileName() != null) {
                checkResource(missing, "/index/settings/" + dataset.settingFileName());
            }
        }
        for (EnrichConfig policy : MANIFEST.enrichPolicies().values()) {
            checkResource(missing, "/enrich/policy/" + policy.policyFileName());
        }
        for (String inferenceId : MANIFEST.inferenceConfigs().keySet()) {
            checkResource(missing, "/inference/" + inferenceId + ".json");
        }
        for (ViewConfig view : MANIFEST.views().values()) {
            checkResource(missing, "/views/" + view.name() + ".esql");
        }
        assertThat("resources referenced by spec_data.yml that do not exist", missing, empty());
    }

    public void testReferencedNamesAreDeclared() {
        List<String> undeclared = new ArrayList<>();
        for (EnrichConfig policy : MANIFEST.enrichPolicies().values()) {
            if (MANIFEST.datasets().containsKey(policy.index()) == false) {
                undeclared.add("enrich policy [" + policy.policyName() + "] source index [" + policy.index() + "]");
            }
        }
        for (AliasConfig alias : MANIFEST.aliases().values()) {
            if (MANIFEST.datasets().containsKey(alias.indexName()) == false) {
                undeclared.add("alias [" + alias.aliasName() + "] index [" + alias.indexName() + "]");
            }
        }
        for (TestDataset dataset : MANIFEST.datasets().values()) {
            for (String inferenceId : dataset.inferenceEndpoints()) {
                if (MANIFEST.inferenceConfigs().containsKey(inferenceId) == false) {
                    undeclared.add("index [" + dataset.indexName() + "] inference endpoint [" + inferenceId + "]");
                }
            }
        }
        assertThat("names used in spec_data.yml that it does not declare", undeclared, empty());
    }

    public void testParsesAllFields() {
        SpecDataManifest manifest = parse("""
            indices:
              - index: "idx"
                mapping: "mapping-idx.json"
                data: "idx.csv"
                settings: "idx-settings.json"
                subfields: false
                data_stream: true
                dynamic: "false"
                type_mapping:
                  "a": "keyword"
                  "b": null
                dynamic_type_mapping:
                  "c": "text"
                inference:
                  - "endpoint"
                capabilities:
                  - "fillnull"
              - index: "minimal"
                mapping: "mapping-minimal.json"
            enrich:
              - policy: "p"
                file: "p.json"
                index: "idx"
            inference:
              - id: "endpoint"
                task_type: "rerank"
            views:
              - name: "v"
            aliases:
              - alias: "a"
                index: "idx"
            """);
        TestDataset idx = manifest.datasets().get("idx");
        assertThat(idx.mappingFileName(), equalTo("mapping-idx.json"));
        assertThat(idx.dataFileName(), equalTo("idx.csv"));
        assertThat(idx.settingFileName(), equalTo("idx-settings.json"));
        assertFalse(idx.allowSubFields());
        assertTrue(idx.dataStream());
        assertThat(idx.dynamic(), equalTo("false"));
        assertThat(idx.typeMapping().get("a"), equalTo("keyword"));
        assertTrue(idx.typeMapping().containsKey("b"));
        assertThat(idx.typeMapping().get("b"), nullValue());
        assertThat(idx.dynamicTypeMapping(), equalTo(Map.of("c", "text")));
        assertThat(idx.inferenceEndpoints(), equalTo(List.of("endpoint")));
        assertThat(idx.requiredCapabilities(), equalTo(List.of(EsqlCapabilities.Cap.FILLNULL)));

        TestDataset minimal = manifest.datasets().get("minimal");
        assertThat(minimal.dataFileName(), nullValue());
        assertThat(minimal.settingFileName(), nullValue());
        assertTrue(minimal.allowSubFields());
        assertFalse(minimal.dataStream());
        assertThat(minimal.typeMapping(), nullValue());
        assertThat(minimal.requiredCapabilities(), empty());

        assertThat(manifest.enrichPolicies().get("p").index(), equalTo("idx"));
        assertThat(manifest.inferenceConfigs().get("endpoint").type().toString(), equalTo("rerank"));
        assertThat(manifest.views().get("v").requiredCapabilities(), empty());
        assertThat(manifest.aliases().get("a").indexName(), equalTo("idx"));
    }

    public void testRejectsUnknownKey() {
        assertParseError("""
            indices:
              - index: "idx"
                mapping: "mapping-idx.json"
                setting: "idx-settings.json"
            """, "unknown keys [setting] in indices entry [idx]");
    }

    public void testRejectsUnknownSection() {
        assertParseError("""
            index:
              - index: "idx"
                mapping: "mapping-idx.json"
            """, "unknown keys [index] in spec_data.yml");
    }

    public void testRejectsDuplicateName() {
        assertParseError("""
            views:
              - name: "v"
              - name: "v"
            """, "duplicate name [v] in [views]");
    }

    public void testRejectsUnknownCapability() {
        assertParseError("""
            views:
              - name: "v"
                capabilities:
                  - "no_such_capability"
            """, "unknown capability [no_such_capability]");
    }

    public void testRejectsUnknownDataGenerator() {
        assertParseError("""
            indices:
              - index: "idx"
                mapping: "mapping-idx.json"
                data_generator: "no_such_generator"
            """, "unknown data_generator [no_such_generator] for index [idx]");
    }

    public void testRejectsDataAndDataGenerator() {
        assertParseError("""
            indices:
              - index: "idx"
                mapping: "mapping-idx.json"
                data: "idx.csv"
                data_generator: "few_series"
            """, "sets both [data] and [data_generator]");
    }

    public void testRejectsMissingName() {
        assertParseError("""
            indices:
              - mapping: "mapping-idx.json"
            """, "missing [index]");
    }

    private static void checkResource(List<String> missing, String path) {
        if (CsvTestsDataLoader.class.getResource(path) == null) {
            missing.add(path);
        }
    }

    private static SpecDataManifest parse(String yaml) {
        return SpecDataManifest.parse(XContentHelper.convertToMap(YamlXContent.yamlXContent, yaml, false));
    }

    private static void assertParseError(String yaml, String expectedMessage) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> parse(yaml));
        assertThat(e.getMessage(), containsString(expectedMessage));
    }
}
