/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.core.LocalStateCompositeXPackPlugin;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.transform.Transform;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;

/**
 * The set-up shared by the tests of what the transform plugin does when its source index is being restored from a snapshot on a
 * stateless cluster.
 */
public abstract class AbstractStatelessTransformRestoringShardIT extends AbstractStatelessRestoringShardIT {

    /**
     * Runs the transform plugin inside the x-pack core plugin, as the transform plugin's own tests do, which is what gives it the license
     * state, the x-pack settings and node attribute, and the named writeables of its tasks and sync config, none of which the stateless
     * test cluster has because it does not run the x-pack core plugin. The transform plugin's own copy of this class is a test class of
     * that plugin and cannot be used from here.
     */
    public static class LocalStateTransform extends LocalStateCompositeXPackPlugin {
        public LocalStateTransform(Settings settings, Path configPath) {
            super(settings, configPath);
            @SuppressWarnings("resource")
            final LocalStateTransform thisVar = this;
            plugins.add(new Transform(settings) {
                @Override
                protected XPackLicenseState getLicenseState() {
                    return thisVar.getLicenseState();
                }
            });
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(LocalStateTransform.class);
        return plugins;
    }

    /**
     * Security is off because the transform's privilege check needs a security context, which only exists with the security plugin, and
     * these tests are not about privileges.
     *
     * <p>Incoming recoveries are not throttled, whatever the base class drew at random. Putting a transform creates the transform's
     * internal index, and these tests do that while the restore is held up. A node that is limited to one incoming recovery has that one
     * taken by the restore, so the internal index would not get its primary until the restore is over, and the put would not finish.
     */
    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(XPackSettings.SECURITY_ENABLED.getKey(), false).put(unthrottledIncomingRecoveryNodeSettings());
    }

    /**
     * Preview and start are only run by a node with the transform role, so the index nodes take it on top of their own.
     */
    @Override
    protected Settings.Builder settingsForRoles(DiscoveryNodeRole... roles) {
        if (Arrays.asList(roles).contains(DiscoveryNodeRole.INDEX_ROLE)) {
            final var withTransform = new ArrayList<>(Arrays.asList(roles));
            withTransform.add(DiscoveryNodeRole.TRANSFORM_ROLE);
            return super.settingsForRoles(withTransform.toArray(DiscoveryNodeRole[]::new));
        }
        return super.settingsForRoles(roles);
    }
}
