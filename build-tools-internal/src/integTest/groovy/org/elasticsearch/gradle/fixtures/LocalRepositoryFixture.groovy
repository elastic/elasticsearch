/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.fixtures

import net.bytebuddy.ByteBuddy
import net.bytebuddy.description.annotation.AnnotationDescription
import net.bytebuddy.dynamic.DynamicType
import org.junit.rules.ExternalResource
import org.junit.rules.TemporaryFolder

import java.lang.annotation.Inherited
import java.lang.annotation.Retention
import java.lang.annotation.RetentionPolicy

class LocalRepositoryFixture extends ExternalResource {

    private TemporaryFolder temporaryFolder

    LocalRepositoryFixture() {
        this.temporaryFolder = new TemporaryFolder()
    }

    @Override
    protected void before() throws Throwable {
        super.before()
        temporaryFolder.before()
    }

    @Override
    protected void after() {
        super.after()
        temporaryFolder.after()
    }

    void generateJar(String group, String module, String version, String... clazzNames) {
        def jarFile = jarFile(group, module, version)
        if (clazzNames.size() == 0) {
            jarFile.write("blubb")
        } else {
            clazzNames.each { clazzName ->
                DynamicType.Unloaded<?> dynamicType = new ByteBuddy().subclass(Object.class)
                        .name(clazzName)
                        .make()
                if (jarFile.exists()) {
                    dynamicType.inject(jarFile);
                } else {
                    dynamicType.toJar(jarFile);
                }
            }
        }

    }

    /**
     * Adds runtime annotations, which are inherited, to a jar that was generated with {@link #generateJar}. They are named like the
     * binary name of a nested annotation, such as {@code org.acme.Outer$Annotation}, which is also what the test classes refer to them by,
     * as the generated outer class is empty.
     */
    void generateInheritedAnnotations(String group, String module, String version, String... annotationNames) {
        def jarFile = jarFile(group, module, version)
        annotationNames.each { annotationName ->
            new ByteBuddy().makeAnnotation()
                .name(annotationName)
                .annotateType(
                    AnnotationDescription.Builder.ofType(Retention).define("value", RetentionPolicy.RUNTIME).build(),
                    AnnotationDescription.Builder.ofType(Inherited).build()
                )
                .make()
                .inject(jarFile)
        }
    }

    private File jarFile(String group, String module, String version) {
        def targetFolder = new File(repoDir, "${group.replace('.', '/')}/$module/$version")
        targetFolder.mkdirs()
        new File(targetFolder, "${module}-${version}.jar")
    }

    void configureBuild(File buildFile) {
        buildFile << """
        repositories {
          maven {
            name = "local-test"
            url = "${getRepoDir().toURI()}"
            metadataSources {
              artifact()
            }
          }
        }
        """
    }

    File getRepoDir() {
        new File(temporaryFolder.root, 'local-repo')
    }
}
