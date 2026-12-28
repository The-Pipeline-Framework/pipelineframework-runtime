package org.pipelineframework.aws.durable;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.pipelineframework.runtime.aws.query.AwsReadQueryRequestGuardFilter;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;

class AwsDurableBoundedWorkerSnapStartTest {

    public interface FakeCracResource {
        void beforeCheckpoint(Object context) throws Exception;
        void afterRestore(Object context) throws Exception;
    }

    @Test
    void primeReadOnlyHostRunsQuarkusAndSslOnceAndClearsSecretsOnEveryCheckpoint() {
        var primed = new AtomicBoolean(false);
        var quarkusStarts = new AtomicInteger();
        var sslPrimes = new AtomicInteger();
        var secretClears = new AtomicInteger();

        AwsDurableBoundedWorkerStreamHandler.primeReadOnlyHostForSnapStart(
            primed,
            quarkusStarts::incrementAndGet,
            sslPrimes::incrementAndGet,
            secretClears::incrementAndGet);
        AwsDurableBoundedWorkerStreamHandler.primeReadOnlyHostForSnapStart(
            primed,
            quarkusStarts::incrementAndGet,
            sslPrimes::incrementAndGet,
            secretClears::incrementAndGet);

        assertEquals(1, quarkusStarts.get());
        assertEquals(1, sslPrimes.get());
        assertEquals(2, secretClears.get());
    }

    @Test
    void cracResourceProxyInvokesBeforeCheckpointAndAfterRestore() throws Exception {
        var beforeCount = new AtomicInteger();
        var afterCount = new AtomicInteger();

        FakeCracResource resource = (FakeCracResource) AwsDurableBoundedWorkerStreamHandler.createCracResourceProxy(
            FakeCracResource.class,
            beforeCount::incrementAndGet,
            afterCount::incrementAndGet);

        resource.beforeCheckpoint(null);
        resource.afterRestore(null);

        assertEquals(1, beforeCount.get());
        assertEquals(1, afterCount.get());
        assertEquals("AwsDurableReadOnlySnapStartResource", resource.toString());
        assertEquals(resource, resource);
    }

    @Test
    void isReadOnlyHostHonorsSystemPropertyOverride() {
        String original = System.getProperty(AwsDurableBoundedWorkerStreamHandler.READ_ONLY_HOST_PROPERTY);
        try {
            System.setProperty(AwsDurableBoundedWorkerStreamHandler.READ_ONLY_HOST_PROPERTY, "true");
            assertTrue(AwsDurableBoundedWorkerStreamHandler.isReadOnlyHost());
            System.setProperty(AwsDurableBoundedWorkerStreamHandler.READ_ONLY_HOST_PROPERTY, "false");
            assertFalse(AwsDurableBoundedWorkerStreamHandler.isReadOnlyHost());
        } finally {
            if (original == null) {
                System.clearProperty(AwsDurableBoundedWorkerStreamHandler.READ_ONLY_HOST_PROPERTY);
            } else {
                System.setProperty(AwsDurableBoundedWorkerStreamHandler.READ_ONLY_HOST_PROPERTY, original);
            }
        }
    }

    @Test
    void configSourceFactoryDefersQuerySigningSecretUnderSnapStartInit() {
        String arn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/query-signing/r4/env_prod/v1";
        var ssmCalls = new AtomicInteger();
        var factory = new AwsDurablePinnedWorkerConfigSourceFactory(
            req -> {
                throw new AssertionError("Secrets Manager must not be called");
            },
            req -> {
                ssmCalls.incrementAndGet();
                throw new AssertionError("SSM query-signing secret must NOT be fetched before SnapStart snapshot");
            });

        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(Map.of(
                AwsDurablePinnedWorkerConfigSourceFactory.READ_ONLY_HOST_PROPERTY, "true",
                AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_ARN_PROPERTY, arn,
                AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_VERSION_PROPERTY, "4",
                AwsDurablePinnedWorkerConfigSourceFactory.SNAPSTART_INIT_TYPE_ENV,
                AwsDurablePinnedWorkerConfigSourceFactory.SNAPSTART_INIT_TYPE_VALUE), "env", 300))
            .withSources(factory)
            .build();

        assertEquals(0, ssmCalls.get());
        assertEquals("true", config.getValue(AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, String.class));
        assertTrue(config.getOptionalValue(AwsReadQueryRequestGuardFilter.SIGNING_KEY_PROPERTY, String.class).isEmpty());
        assertEquals(arn, config.getValue(
            AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_ARN_PROPERTY, String.class));
        assertEquals("4", config.getValue(
            AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_VERSION_PROPERTY, String.class));
    }
}
