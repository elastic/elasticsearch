/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.ml;

import org.elasticsearch.common.Numbers;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.license.License;
import org.elasticsearch.license.LicensedFeature;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

public final class MachineLearningField {

    public static final Setting<Boolean> AUTODETECT_PROCESS = Setting.boolSetting(
        "xpack.ml.autodetect_process",
        true,
        Setting.Property.NodeScope
    );
    public static final Setting<ByteSizeValue> MAX_MODEL_MEMORY_LIMIT = Setting.memorySizeSetting(
        "xpack.ml.max_model_memory_limit",
        ByteSizeValue.ZERO,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    public static final Setting<Integer> MAX_LAZY_ML_NODES = Setting.intSetting(
        "xpack.ml.max_lazy_ml_nodes",
        0,
        0,
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    /**
     * This boolean value indicates if `max_machine_memory_percent` should be ignored and an automatic calculation is used instead.
     *
     * This calculation takes into account total node size and the size of the JVM on that node.
     *
     * If the calculation fails, we fall back to `max_machine_memory_percent`.
     */
    public static final Setting<Boolean> USE_AUTO_MACHINE_MEMORY_PERCENT = Setting.boolSetting(
        "xpack.ml.use_auto_machine_memory_percent",
        false,
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    /**
     * When set, overrides automatic ML node platform detection for built-in model variant selection
     * (e.g. ELSER, E5). The configured list of architectures is used in place of querying ML node
     * OS info. When empty (default), architectures are auto-detected from running ML nodes.
     * Example values: {@code ["linux-x86_64"]}, {@code ["linux-aarch64"]}.
     */
    public static final Setting<List<String>> MODEL_PLATFORM_ARCHITECTURES = Setting.stringListSetting(
        "xpack.ml.model_platform_architectures",
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    /**
     * When set to {@code false}, the pytorch_inference process skips TorchScript
     * model graph validation (the operation allowlist/forbidden list check).
     * This is an emergency escape hatch — disabling validation removes the
     * security check that blocks models with dangerous operations.
     */
    public static final Setting<Boolean> MODEL_GRAPH_VALIDATION_ENABLED = Setting.boolSetting(
        "xpack.ml.trained_models.graph_validation_enabled",
        true,
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    /**
     * Controls whether the ML controller launches the {@code pytorch_inference}
     * process inside the Sandbox2 security sandbox. This setting implements a
     * staged 9.6 dark launch: the default is {@code false}, so sandboxing is
     * disabled out of the box and the process falls back to the legacy
     * in-process seccomp system call filter, which gives {@code pytorch_inference}
     * less process and filesystem isolation for untrusted models than the
     * sandbox provides. That trade-off applies to the shipped default state, not
     * to some exceptional opt-out - understand it before changing this setting
     * either way. Operators can opt in by setting this to {@code true} once their
     * deployment has been qualified; note that {@code true} is not yet supported
     * for on-prem deployments until a later stage of the rollout plan.
     */
    public static final Setting<Boolean> SANDBOX_ENABLED = Setting.boolSetting(
        "xpack.ml.trained_models.sandbox_enabled",
        false,
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    public static final TimeValue STATE_PERSIST_RESTORE_TIMEOUT = TimeValue.timeValueMinutes(30);
    public static final String ML_FEATURE_FAMILY = "machine-learning";
    public static final LicensedFeature.Momentary ML_API_FEATURE = LicensedFeature.momentary(
        ML_FEATURE_FAMILY,
        "api",
        License.OperationMode.PLATINUM
    );

    public static final LicensedFeature.Momentary CATEGORIZE_TEXT_AGG_FEATURE = LicensedFeature.momentary(
        ML_FEATURE_FAMILY,
        "categorize-text-agg",
        License.OperationMode.PLATINUM
    );
    public static final LicensedFeature.Momentary CHANGE_POINT_AGG_FEATURE = LicensedFeature.momentary(
        ML_FEATURE_FAMILY,
        "change-point-agg",
        License.OperationMode.PLATINUM
    );

    // This is the last version when we changed the ML job snapshot format.
    public static final MlConfigVersion MIN_SUPPORTED_SNAPSHOT_VERSION = MlConfigVersion.V_8_3_0;

    private MachineLearningField() {}

    public static String valuesToId(String... values) {
        String combined = Arrays.stream(values).filter(Objects::nonNull).collect(Collectors.joining());
        byte[] bytes = combined.getBytes(StandardCharsets.UTF_8);
        MurmurHash3.Hash128 hash = MurmurHash3.hash128(bytes, 0, bytes.length, 0, new MurmurHash3.Hash128());
        byte[] hashedBytes = new byte[16];
        System.arraycopy(Numbers.longToBytes(hash.h1), 0, hashedBytes, 0, 8);
        System.arraycopy(Numbers.longToBytes(hash.h2), 0, hashedBytes, 8, 8);
        return new BigInteger(hashedBytes) + "_" + combined.length();
    }

}
