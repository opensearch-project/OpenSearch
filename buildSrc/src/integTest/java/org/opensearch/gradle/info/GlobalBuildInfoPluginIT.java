/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.gradle.info;

import org.opensearch.gradle.test.GradleIntegrationTestCase;
import org.gradle.testkit.runner.BuildResult;
import org.gradle.testkit.runner.GradleRunner;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

public class GlobalBuildInfoPluginIT extends GradleIntegrationTestCase {
    public void testJenkinsIsCi() throws IOException {
        assertCi(true, Map.of("JENKINS_URL", "https://jenkins.example.com/"));
    }

    public void testGitHubActionsIsCi() throws IOException {
        assertCi(true, Map.of("GITHUB_ACTIONS", "true"));
    }

    public void testLocalBuildIsNotCi() throws IOException {
        assertCi(false, Map.of());
    }

    public void testExplicitFalseIsNotCi() throws IOException {
        assertCi(false, Map.of("GITHUB_ACTIONS", "false", "CI", "false"));
    }

    private void assertCi(boolean expected, Map<String, String> ciEnvironment) throws IOException {
        Path projectDir = testkitTmpDir.newFolder().toPath();
        Files.writeString(projectDir.resolve("settings.gradle"), "rootProject.name = 'global-build-info-test'\n");
        Files.writeString(projectDir.resolve("build.gradle"), """
            plugins {
                id 'opensearch.global-build-info'
            }

            tasks.register('printCi') {
                doLast {
                    println "BuildParams.isCi(): ${org.opensearch.gradle.info.BuildParams.isCi()}"
                }
            }
            """);

        Map<String, String> environment = new HashMap<>(System.getenv());
        environment.remove("JENKINS_URL");
        environment.remove("GITHUB_ACTIONS");
        environment.remove("CI");
        environment.putAll(ciEnvironment);

        BuildResult result = GradleRunner.create()
            .withProjectDir(projectDir.toFile())
            .withTestKitDir(testkitTmpDir.newFolder())
            .withPluginClasspath()
            .withEnvironment(environment)
            .withArguments("printCi", "--max-workers=1")
            .build();

        assertTaskSuccessful(result, ":printCi");
        assertOutputContains(result.getOutput(), "BuildParams.isCi(): " + expected);
    }
}
