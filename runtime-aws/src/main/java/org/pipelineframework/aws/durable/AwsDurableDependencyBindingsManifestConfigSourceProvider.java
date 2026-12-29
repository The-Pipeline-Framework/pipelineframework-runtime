package org.pipelineframework.aws.durable;

import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.function.BiFunction;

import org.eclipse.microprofile.config.spi.ConfigSource;
import org.eclipse.microprofile.config.spi.ConfigSourceProvider;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.DependencyBindingsManifestConfigSource;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.S3ManifestLocation;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.S3ObjectFetcher;

/**
 * Early MicroProfile {@link ConfigSourceProvider} that resolves an immutable, version-pinned S3
 * dependency bindings manifest ({@code TPF_DEPENDENCY_BINDINGS_S3_URI},
 * {@code TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID}, {@code TPF_DEPENDENCY_BINDINGS_DIGEST}) before
 * SmallRye {@code ConfigSourceFactory} instances execute.
 *
 * <p>Because SmallRye Config passes the same pre-factory {@code ConfigSourceContext} snapshot to
 * every non-profile {@code ConfigSourceFactory}, resolving the verified manifest here guarantees
 * that downstream application {@code ConfigSourceFactory} implementations inspecting
 * {@code context.getValue("tpf.dependency.bindings.json")} receive the verified canonical JSON
 * without duplicate S3 reads or customer-app code changes.
 *
 * <p>Inspects system properties, environment variables, and classpath {@code application.properties}
 * (including active profile keys and {@code application-<profile>.properties}) so host mode flags
 * such as {@code pipeline.host.read-only=true} and mutual exclusion against inline
 * {@code tpf.dependency.bindings.json} are honored before any S3 network call.
 *
 * <p>Performs zero AWS network calls outside pinned REST worker or read-only host modes, and zero
 * calls whenever inline {@code TPF_DEPENDENCY_BINDINGS_JSON} is used or no S3 URI is configured.
 */
public final class AwsDurableDependencyBindingsManifestConfigSourceProvider implements ConfigSourceProvider {
    private static final String PROFILE_TOKEN_PATTERN = "^[A-Za-z0-9._-]+$";

    private final BiFunction<String, String, String> propertyLookup;
    private final S3ObjectFetcher s3Objects;

    public AwsDurableDependencyBindingsManifestConfigSourceProvider() {
        this(AwsDurableDependencyBindingsManifestConfigSourceProvider::systemOrEnv,
            AwsDurablePinnedWorkerConfigSourceFactory.defaultS3ObjectFetcher());
    }

    AwsDurableDependencyBindingsManifestConfigSourceProvider(
        BiFunction<String, String, String> propertyLookup,
        S3ObjectFetcher s3Objects) {
        this.propertyLookup = Objects.requireNonNull(propertyLookup);
        this.s3Objects = Objects.requireNonNull(s3Objects);
    }

    @Override
    public Iterable<ConfigSource> getConfigSources(ClassLoader forClassLoader) {
        ClasspathConfig classpathConfig = loadClasspathConfig(forClassLoader);
        boolean pinnedWorker = isTrue(
            AwsDurablePinnedWorkerConfigSourceFactory.PREFIX + "pinned-rest-worker",
            "TPF_AWS_DURABLE_PINNED_REST_WORKER",
            classpathConfig.effectiveProperties());
        boolean readOnlyHost = isTrue(
            AwsDurablePinnedWorkerConfigSourceFactory.READ_ONLY_HOST_PROPERTY,
            "PIPELINE_HOST_READ_ONLY",
            classpathConfig.effectiveProperties());
        // Only activate for unambiguous pinned worker or read-only host modes. Coordinator,
        // transition-worker-only, unvalidated, and conflicting modes fall through to the
        // ConfigSourceFactory validation gates with zero S3 calls.
        if (pinnedWorker == readOnlyHost) {
            return List.of();
        }
        Optional<String> s3Uri = lookupEffective(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_URI_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_S3_URI",
            classpathConfig.effectiveProperties());
        if (s3Uri.isEmpty()) {
            return List.of();
        }
        Optional<String> directInlineJson = lookupDirect(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_JSON_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_JSON");
        if (directInlineJson.isPresent() || classpathConfig.hasInlineBindingsJson()) {
            throw new IllegalArgumentException(
                AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_JSON_PROPERTY
                    + " and " + AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_URI_PROPERTY
                    + " are mutually exclusive");
        }
        Optional<String> s3VersionId = lookupEffective(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID",
            classpathConfig.effectiveProperties());
        Optional<String> digest = lookupEffective(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_DIGEST_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_DIGEST",
            classpathConfig.effectiveProperties());
        if (s3VersionId.isEmpty() || digest.isEmpty()) {
            throw new IllegalArgumentException(
                "Both " + AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY
                    + " and " + AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_DIGEST_PROPERTY
                    + " are required with " + AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_URI_PROPERTY);
        }
        S3ManifestLocation location = AwsDurablePinnedWorkerConfigSourceFactory.parseDependencyBindingsS3Uri(
            s3Uri.get(), s3VersionId.get());
        final String verifiedJson;
        try {
            verifiedJson = AwsDurablePinnedWorkerConfigSourceFactory.fetchAndVerifyDependencyBindingsManifest(
                location, digest.get(), s3Objects);
        } catch (IllegalArgumentException | IllegalStateException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new IllegalStateException("Pinned dependency bindings S3 manifest could not be loaded");
        }
        return List.of(new DependencyBindingsManifestConfigSource(
            location.uri(), location.versionId(), digest.get(), verifiedJson));
    }

    private ClasspathConfig loadClasspathConfig(ClassLoader forClassLoader) {
        ClassLoader effectiveLoader = forClassLoader != null
            ? forClassLoader
            : Thread.currentThread().getContextClassLoader();
        if (effectiveLoader == null) {
            effectiveLoader = AwsDurableDependencyBindingsManifestConfigSourceProvider.class.getClassLoader();
        }
        if (effectiveLoader == null) {
            return ClasspathConfig.EMPTY;
        }
        Map<String, String> rawBase = readResourceProperties(effectiveLoader, "application.properties");
        List<String> profiles = activeProfiles(rawBase);

        var effectiveProps = new LinkedHashMap<String, String>();
        boolean hasInlineJson = false;
        String inlineKey = AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_JSON_PROPERTY;

        for (var entry : rawBase.entrySet()) {
            String key = entry.getKey();
            if (!key.startsWith("%")) {
                effectiveProps.put(key, entry.getValue());
                if (inlineKey.equals(key) && isNonBlank(entry.getValue())) {
                    hasInlineJson = true;
                }
            }
        }
        for (String profile : profiles) {
            for (var entry : rawBase.entrySet()) {
                String unprefixed = matchProfileKey(entry.getKey(), profile);
                if (unprefixed != null) {
                    effectiveProps.put(unprefixed, entry.getValue());
                    if (inlineKey.equals(unprefixed) && isNonBlank(entry.getValue())) {
                        hasInlineJson = true;
                    }
                }
            }
            Map<String, String> profileResource = readResourceProperties(
                effectiveLoader, "application-" + profile + ".properties");
            for (var entry : profileResource.entrySet()) {
                String key = entry.getKey();
                if (!key.startsWith("%")) {
                    effectiveProps.put(key, entry.getValue());
                    if (inlineKey.equals(key) && isNonBlank(entry.getValue())) {
                        hasInlineJson = true;
                    }
                }
            }
        }
        return new ClasspathConfig(Map.copyOf(effectiveProps), hasInlineJson);
    }

    private List<String> activeProfiles(Map<String, String> rawBase) {
        String raw = propertyLookup.apply("quarkus.profile", "QUARKUS_PROFILE");
        if (!isNonBlank(raw)) {
            raw = propertyLookup.apply("smallrye.config.profile", "SMALLRYE_CONFIG_PROFILE");
        }
        if (!isNonBlank(raw)) {
            raw = rawBase.get("quarkus.profile");
        }
        if (!isNonBlank(raw)) {
            raw = rawBase.get("smallrye.config.profile");
        }
        if (!isNonBlank(raw)) {
            // Quarkus defaults to "prod" at runtime (e.g. AWS Lambda) when no profile is set.
            return List.of("prod");
        }
        var profiles = new ArrayList<String>();
        for (String token : raw.split(",")) {
            String trimmed = token.trim();
            if (!trimmed.isEmpty() && trimmed.matches(PROFILE_TOKEN_PATTERN)) {
                profiles.add(trimmed);
            }
        }
        return profiles.isEmpty() ? List.of("prod") : List.copyOf(profiles);
    }

    private static String matchProfileKey(String key, String activeProfile) {
        if (key == null || !key.startsWith("%")) {
            return null;
        }
        int dot = key.indexOf('.');
        if (dot <= 1 || dot == key.length() - 1) {
            return null;
        }
        String profileList = key.substring(1, dot);
        for (String candidate : profileList.split(",")) {
            if (activeProfile.equals(candidate.trim())) {
                return key.substring(dot + 1);
            }
        }
        return null;
    }

    private static Map<String, String> readResourceProperties(ClassLoader loader, String resourcePath) {
        final Enumeration<URL> resources;
        try {
            resources = loader.getResources(resourcePath);
        } catch (IOException ignored) {
            return Map.of();
        }
        var merged = new LinkedHashMap<String, String>();
        while (resources.hasMoreElements()) {
            URL url = resources.nextElement();
            var props = new Properties();
            try (var in = url.openStream();
                 var reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
                props.load(reader);
            } catch (IOException ignored) {
                continue;
            }
            // Earlier classpath entries win over later entries, matching SmallRye/ClassLoader lookup.
            for (String name : props.stringPropertyNames()) {
                merged.putIfAbsent(name, props.getProperty(name));
            }
        }
        return merged;
    }

    private boolean isTrue(String propertyName, String envName, Map<String, String> classpathProps) {
        return lookupEffective(propertyName, envName, classpathProps)
            .map(String::trim)
            .filter("true"::equalsIgnoreCase)
            .isPresent();
    }

    private Optional<String> lookupDirect(String propertyName, String envName) {
        String value = propertyLookup.apply(propertyName, envName);
        return isNonBlank(value) ? Optional.of(value) : Optional.empty();
    }

    private Optional<String> lookupEffective(
        String propertyName,
        String envName,
        Map<String, String> classpathProps) {
        String direct = propertyLookup.apply(propertyName, envName);
        if (direct != null) {
            return isNonBlank(direct) ? Optional.of(direct) : Optional.empty();
        }
        String fromClasspath = classpathProps.get(propertyName);
        return isNonBlank(fromClasspath) ? Optional.of(fromClasspath) : Optional.empty();
    }

    private static boolean isNonBlank(String value) {
        return value != null && !value.isBlank();
    }

    private static String systemOrEnv(String propertyName, String envName) {
        String sysProp = System.getProperty(propertyName);
        if (sysProp != null) {
            return sysProp;
        }
        return System.getenv(envName);
    }

    private record ClasspathConfig(Map<String, String> effectiveProperties, boolean hasInlineBindingsJson) {
        static final ClasspathConfig EMPTY = new ClasspathConfig(Map.of(), false);
    }
}
