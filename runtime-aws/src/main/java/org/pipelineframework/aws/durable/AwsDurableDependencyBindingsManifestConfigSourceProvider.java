package org.pipelineframework.aws.durable;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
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
 * <p>Performs zero AWS network calls outside pinned REST worker or read-only host modes, and zero
 * calls whenever inline {@code TPF_DEPENDENCY_BINDINGS_JSON} is used or no S3 URI is configured.
 */
public final class AwsDurableDependencyBindingsManifestConfigSourceProvider implements ConfigSourceProvider {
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
        boolean pinnedWorker = isTrue(
            AwsDurablePinnedWorkerConfigSourceFactory.PREFIX + "pinned-rest-worker",
            "TPF_AWS_DURABLE_PINNED_REST_WORKER");
        boolean readOnlyHost = isTrue(
            AwsDurablePinnedWorkerConfigSourceFactory.READ_ONLY_HOST_PROPERTY,
            "PIPELINE_HOST_READ_ONLY");
        // Only activate for unambiguous pinned worker or read-only host modes. Coordinator,
        // transition-worker-only, unvalidated, and conflicting modes fall through to the
        // ConfigSourceFactory validation gates with zero S3 calls.
        if (pinnedWorker == readOnlyHost) {
            return List.of();
        }
        Optional<String> s3Uri = lookupNonBlank(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_URI_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_S3_URI");
        if (s3Uri.isEmpty()) {
            return List.of();
        }
        Optional<String> inlineJson = lookupNonBlank(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_JSON_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_JSON");
        if (inlineJson.isPresent()) {
            throw new IllegalArgumentException(
                AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_JSON_PROPERTY
                    + " and " + AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_URI_PROPERTY
                    + " are mutually exclusive");
        }
        Optional<String> s3VersionId = lookupNonBlank(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID");
        Optional<String> digest = lookupNonBlank(
            AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_DIGEST_PROPERTY,
            "TPF_DEPENDENCY_BINDINGS_DIGEST");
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

    private boolean isTrue(String propertyName, String envName) {
        return lookupNonBlank(propertyName, envName)
            .map(String::trim)
            .filter("true"::equalsIgnoreCase)
            .isPresent();
    }

    private Optional<String> lookupNonBlank(String propertyName, String envName) {
        String value = propertyLookup.apply(propertyName, envName);
        return value == null || value.isBlank() ? Optional.empty() : Optional.of(value);
    }

    private static String systemOrEnv(String propertyName, String envName) {
        String sysProp = System.getProperty(propertyName);
        if (sysProp != null) {
            return sysProp;
        }
        return System.getenv(envName);
    }
}
