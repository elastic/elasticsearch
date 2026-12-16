/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.upgrades;

import com.carrotsearch.randomizedtesting.annotations.Name;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

/**
 * Full cluster restart coverage for the doc values format settings that strict columnar indices reject when they are set explicitly.
 *
 * <p>The old cluster accepts them, so a template that combines a strict columnar {@code index.mode} with one of them can be stored and
 * can create indices. The rejection is gated on the index version an index is created with. So after the restart the index the old
 * cluster created keeps loading with the setting, while a new index created from the same unchanged template is rejected. Once the
 * template no longer sets the setting, the index is created.
 *
 * <p>Each guarded setting is combined with each strict columnar mode in two shapes: a template that sets both the mode and the setting,
 * and a template that gets the mode from one component template and the setting from another, which no single template validation
 * sees together until an index is created.
 *
 * <p>A mode the old cluster does not support is skipped. The settings themselves exist in every version that supports the columnar
 * modes, so the old cluster must accept every combination of a supported mode.
 */
public class ColumnarDocValuesSettingsFullClusterRestartIT extends ParameterizedFullClusterRestartTestCase {

    private static final List<String> STRICT_COLUMNAR_MODES = List.of("columnar", "logsdb_columnar", "vectordb_columnar");

    /** The boolean settings that select or tune the doc values format, which a strict columnar index must not set. */
    private static final List<String> GUARDED_SETTINGS = List.of(
        "index.time_series.es87tsdb_codec.enabled",
        "index.time_series.es95_codec.enabled",
        "index.use_time_series_doc_values_format",
        "index.use_time_series_doc_values_format_large_block_size",
        "index.use_time_series_doc_values_format_large_binary_block_size"
    );

    /** Never the default of any of the settings for all modes, but it does not matter: any explicit value is rejected. */
    private static final boolean OFFENDING_VALUE = false;

    @ClassRule
    public static final ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .version(OLD_CLUSTER_VERSION, isOldClusterDetachedVersion())
        .setting("xpack.security.enabled", "false")
        .setting("xpack.ml.enabled", "false")
        .build();

    public ColumnarDocValuesSettingsFullClusterRestartIT(@Name("cluster") FullClusterRestartUpgradeStatus upgradeStatus) {
        super(upgradeStatus);
    }

    @Override
    protected ElasticsearchCluster getUpgradeCluster() {
        return cluster;
    }

    /** A single index template sets both the strict columnar mode and the guarded setting. */
    public void testSettingAndModeInSameTemplate() throws Exception {
        assumeOldClusterAcceptsGuardedSettings();
        if (isRunningAgainstOldCluster()) {
            for (Combination combination : supportedCombinations("direct")) {
                putIndexTemplate(combination, List.of(), settingsJson(combination.mode(), combination.setting()));
                createIndexAndAssertSetting(combination.oldIndex(), combination);
            }
        } else {
            verifyUpgradedCluster("direct", combination -> {
                // The template is fixed in the place that holds the setting, which here is the template itself.
                putIndexTemplate(combination, List.of(), settingsJson(combination.mode(), null));
            });
        }
    }

    /**
     * The mode comes from one component template and the guarded setting from another. The offending setting is removed by updating the
     * component template that holds it, the way an operator would fix a shared building block.
     */
    public void testSettingAndModeInDifferentComponentTemplates() throws Exception {
        assumeOldClusterAcceptsGuardedSettings();
        if (isRunningAgainstOldCluster()) {
            for (Combination combination : supportedCombinations("component")) {
                putComponentTemplate(combination.modeComponent(), settingsJson(combination.mode(), null));
                putComponentTemplate(combination.settingComponent(), settingsJson(null, combination.setting()));
                putIndexTemplate(combination, List.of(combination.modeComponent(), combination.settingComponent()), "{}");
                createIndexAndAssertSetting(combination.oldIndex(), combination);
            }
        } else {
            verifyUpgradedCluster(
                "component",
                combination -> putComponentTemplate(combination.settingComponent(), settingsJson(null, null))
            );
        }
    }

    /**
     * Assume that the old cluster version predates the version that start rejecting the settings
     * in columnar modes.
     */
    private static void assumeOldClusterAcceptsGuardedSettings() {
        assumeTrue(
            "the old cluster already rejects the doc values format settings on strict columnar indices",
            getOldClusterIndexVersion().before(IndexVersions.COLUMNAR_REJECTS_DOC_VALUES_FORMAT_SETTINGS)
        );
    }

    /**
     * What the upgraded cluster must do for every combination the old cluster stored: keep the old index, reject a new index created
     * from the unchanged template, and create it once {@code fix} has removed the setting.
     */
    private void verifyUpgradedCluster(String shape, TemplateFix fix) throws Exception {
        List<Combination> stored = new ArrayList<>();
        for (Combination combination : allCombinations(shape)) {
            if (indexTemplateExists(combination.templateName())) {
                stored.add(combination);
            }
        }
        assumeFalse("the old cluster does not support any strict columnar index mode", stored.isEmpty());

        for (Combination combination : stored) {
            // The index the old cluster created has the older index version, so it still loads with the setting.
            ensureGreen(combination.oldIndex());
            assertThat(getIndexSettingsAsMap(combination.oldIndex()), hasKey(combination.setting()));

            // A new index gets the current index version, so the same template is now rejected, and nothing is created.
            ResponseException rejected = expectThrows(
                ResponseException.class,
                () -> client().performRequest(new Request("PUT", "/" + combination.newIndex()))
            );
            assertThat(rejected.getResponse().getStatusLine().getStatusCode(), equalTo(400));
            assertThat(rejected.getMessage(), containsString("[" + combination.setting() + "]"));
            assertThat(rejected.getMessage(), containsString("[index.mode=" + combination.mode() + "]"));
            assertFalse("rejected index [" + combination.newIndex() + "] was created", indexExists(combination.newIndex()));

            fix.apply(combination);
            assertOK(client().performRequest(new Request("PUT", "/" + combination.newIndex())));
            ensureGreen(combination.newIndex());
            var settings = getIndexSettingsAsMap(combination.newIndex());
            assertThat(settings.get("index.mode"), equalTo(combination.mode()));
            assertThat(settings, not(hasKey(combination.setting())));
            // The index of the old cluster is untouched by the fix.
            assertThat(getIndexSettingsAsMap(combination.oldIndex()), hasKey(combination.setting()));
        }
    }

    @FunctionalInterface
    private interface TemplateFix {
        void apply(Combination combination) throws IOException;
    }

    /** One guarded setting in one strict columnar mode, in one template shape. The names keep the combinations apart. */
    private record Combination(String shape, String mode, String setting, int modeOrdinal, int settingOrdinal) {

        String templateName() {
            return "fcr-dv-" + shape + "-m" + modeOrdinal + "-s" + settingOrdinal;
        }

        String modeComponent() {
            return templateName() + "-mode";
        }

        String settingComponent() {
            return templateName() + "-setting";
        }

        String oldIndex() {
            return templateName() + "-old";
        }

        String newIndex() {
            return templateName() + "-new";
        }
    }

    private static List<Combination> allCombinations(String shape) {
        List<Combination> combinations = new ArrayList<>();
        for (int m = 0; m < STRICT_COLUMNAR_MODES.size(); m++) {
            for (int s = 0; s < GUARDED_SETTINGS.size(); s++) {
                combinations.add(new Combination(shape, STRICT_COLUMNAR_MODES.get(m), GUARDED_SETTINGS.get(s), m, s));
            }
        }
        return combinations;
    }

    /** The combinations of the modes the old cluster supports. */
    private static List<Combination> supportedCombinations(String shape) throws IOException {
        List<String> supportedModes = new ArrayList<>();
        for (String mode : STRICT_COLUMNAR_MODES) {
            if (oldClusterSupportsMode(mode)) {
                supportedModes.add(mode);
            }
        }
        assumeFalse("the old cluster does not support any strict columnar index mode", supportedModes.isEmpty());
        return allCombinations(shape).stream().filter(c -> supportedModes.contains(c.mode())).toList();
    }

    /** Check that the old cluster can handle the specified mode */
    private static boolean oldClusterSupportsMode(String mode) throws IOException {
        String probe = "fcr-dv-probe-" + mode;
        Request request = new Request("PUT", "/_index_template/" + probe);
        request.setJsonEntity(Strings.format("""
            { "index_patterns": [ "%s-*" ], "priority": 500, "template": { "settings": %s } }""", probe, settingsJson(mode, null)));
        try {
            assertOK(client().performRequest(request));
        } catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() == 400) {
                return false;
            }
            throw e;
        }
        assertOK(client().performRequest(new Request("DELETE", "/_index_template/" + probe)));
        return true;
    }

    private static String settingsJson(String mode, String guardedSetting) {
        List<String> entries = new ArrayList<>();
        if (mode != null) {
            entries.add(Strings.format("\"index.mode\": \"%s\"", mode));
        }
        if (guardedSetting != null) {
            entries.add(Strings.format("\"%s\": %s", guardedSetting, OFFENDING_VALUE));
        }
        entries.add("\"index.number_of_shards\": 1");
        entries.add("\"index.number_of_replicas\": 0");
        return "{ " + String.join(", ", entries) + " }";
    }

    private static void putIndexTemplate(Combination combination, List<String> composedOf, String settings) throws IOException {
        Request request = new Request("PUT", "/_index_template/" + combination.templateName());
        request.setJsonEntity(Strings.format("""
            {
              "index_patterns": [ "%s-*" ],
              "priority": 500,
              "composed_of": %s,
              "template": { "settings": %s }
            }""", combination.templateName(), composedOf.stream().map(c -> "\"" + c + "\"").toList(), settings));
        assertOK(client().performRequest(request));
    }

    private static void putComponentTemplate(String name, String settings) throws IOException {
        Request request = new Request("PUT", "/_component_template/" + name);
        request.setJsonEntity(Strings.format("""
            { "template": { "settings": %s } }""", settings));
        assertOK(client().performRequest(request));
    }

    private void createIndexAndAssertSetting(String index, Combination combination) throws IOException {
        assertOK(client().performRequest(new Request("PUT", "/" + index)));
        ensureGreen(index);
        var settings = getIndexSettingsAsMap(index);
        assertThat(settings.get("index.mode"), equalTo(combination.mode()));
        assertThat(settings.get(combination.setting()), equalTo(Boolean.toString(OFFENDING_VALUE)));
    }

    private static boolean indexTemplateExists(String name) throws IOException {
        try {
            return client().performRequest(new Request("GET", "/_index_template/" + name)).getStatusLine().getStatusCode() == 200;
        } catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() == 404) {
                return false;
            }
            throw e;
        }
    }
}
