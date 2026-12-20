package org.pipelineframework.deployment.release;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MavenSettingsReaderTest {
    @TempDir
    Path tempDir;

    @Test
    void ignoresInactiveProfilesWhenActiveProfilesIsEmptyAndHonorsActiveByDefault() throws Exception {
        Path settings = tempDir.resolve("settings.xml");
        Files.writeString(settings, """
            <settings>
              <profiles>
                <profile>
                  <id>dormant-staging</id>
                  <repositories>
                    <repository>
                      <id>staging</id>
                      <url>https://staging.example.test/maven</url>
                    </repository>
                  </repositories>
                </profile>
                <profile>
                  <id>default-mirror</id>
                  <activation>
                    <activeByDefault>true</activeByDefault>
                  </activation>
                  <repositories>
                    <repository>
                      <id>default-repo</id>
                      <url>https://default.example.test/maven</url>
                    </repository>
                  </repositories>
                </profile>
              </profiles>
            </settings>
            """);

        MavenSettingsReader.Settings parsed = new MavenSettingsReader().read(settings);
        assertEquals(List.of("default-repo"),
            parsed.repositories().stream().map(MavenSettingsReader.Repository::id).toList());
    }

    @Test
    void explicitActiveProfilesOverrideActiveByDefault() throws Exception {
        Path settings = tempDir.resolve("settings.xml");
        Files.writeString(settings, """
            <settings>
              <activeProfiles>
                <activeProfile>explicit</activeProfile>
              </activeProfiles>
              <profiles>
                <profile>
                  <id>explicit</id>
                  <repositories>
                    <repository>
                      <id>explicit-repo</id>
                      <url>https://explicit.example.test/maven</url>
                    </repository>
                  </repositories>
                </profile>
                <profile>
                  <id>default-mirror</id>
                  <activation>
                    <activeByDefault>true</activeByDefault>
                  </activation>
                  <repositories>
                    <repository>
                      <id>default-repo</id>
                      <url>https://default.example.test/maven</url>
                    </repository>
                  </repositories>
                </profile>
              </profiles>
            </settings>
            """);

        MavenSettingsReader.Settings parsed = new MavenSettingsReader().read(settings);
        assertEquals(List.of("explicit-repo"),
            parsed.repositories().stream().map(MavenSettingsReader.Repository::id).toList());
    }
}
