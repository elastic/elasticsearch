/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.test.rest

import org.elasticsearch.gradle.internal.docker.ServerLauncherNativeImage
import org.gradle.testfixtures.ProjectBuilder
import spock.lang.Specification
import spock.lang.TempDir

/**
 * Covers which files of an extracted distribution {@link RestTestBasePlugin} fingerprints by content for REST test tasks.
 * <p>
 * The native server launcher must not be fingerprinted because it is not reproducible (see
 * {@link RestTestBasePlugin#NON_REPRODUCIBLE_DISTRIBUTION_FILES}); everything else that is not a jar must still be.
 */
class RestTestBasePluginDistributionInputsSpec extends Specification {

    @TempDir
    File tmp

    def "content fingerprint excludes jars and the native server launcher only"() {
        given:
        def distro = new File(tmp, "extracted")
        [
            "elasticsearch-9.5.8-SNAPSHOT/bin/elasticsearch",
            "elasticsearch-9.5.8-SNAPSHOT/config/elasticsearch.yml",
            "elasticsearch-9.5.8-SNAPSHOT/lib/elasticsearch-9.5.8.jar",
            "elasticsearch-9.5.8-SNAPSHOT/lib/tools/server-launcher/server-launcher",
            "elasticsearch-9.5.8-SNAPSHOT/lib/tools/server-launcher/elasticsearch-server-launcher-9.5.8.jar",
            "elasticsearch-9.5.8-SNAPSHOT/lib/tools/server-launcher/server-launcher.options",
            "elasticsearch-9.5.8-SNAPSHOT/modules/foo/server-launcher",
        ].each {
            def f = new File(distro, it)
            f.parentFile.mkdirs()
            f.text = it
        }
        def project = ProjectBuilder.builder().withProjectDir(tmp).build()

        when:
        def selected = project.fileTree(distro)
            .matching { RestTestBasePlugin.distributionNonJarFiles(it) }
            .files
            .collect { distro.toPath().relativize(it.toPath()).toString().replace(File.separatorChar, '/' as char) }
            .toSorted()

        then:
        selected == [
            "elasticsearch-9.5.8-SNAPSHOT/bin/elasticsearch",
            "elasticsearch-9.5.8-SNAPSHOT/config/elasticsearch.yml",
            "elasticsearch-9.5.8-SNAPSHOT/lib/tools/server-launcher/server-launcher.options",
            "elasticsearch-9.5.8-SNAPSHOT/modules/foo/server-launcher",
        ]
    }

    def "native launcher input records presence and native-image settings"() {
        given:
        def project = ProjectBuilder.builder().withProjectDir(tmp).build()
        def launcher = new File(tmp, "elasticsearch-9.5.8-SNAPSHOT/lib/tools/server-launcher/server-launcher")
        def files = project.fileTree(tmp).matching { it.include(RestTestBasePlugin.NON_REPRODUCIBLE_DISTRIBUTION_FILES) }
        def input = new RestTestBasePlugin.NativeLauncherInput("default-native-launcher", files)

        expect:
        input.nativeLauncher == "absent"
        input.asArguments().isEmpty()

        when:
        launcher.parentFile.mkdirs()
        launcher.text = "native"

        then:
        input.nativeLauncher == ServerLauncherNativeImage.settings()
    }
}
