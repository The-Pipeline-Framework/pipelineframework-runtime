/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.runtime.aws.query;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Priorities;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.container.PreMatching;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import jakarta.ws.rs.ext.Provider;

import org.eclipse.microprofile.config.Config;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterResponse;

/**
 * JAX-RS {@link ContainerRequestFilter} enforcing {@code v1-query} HMAC-SHA256 request
 * verification on AWS-hosted read-only query applications.
 *
 * <p>Behavior:
 * <ul>
 *   <li>Active only when {@code pipeline.host.read-only=true} and
 *       {@code pipeline.host.read-query.guard-enabled=true}. Clean no-op when
 *       {@code pipeline.host.read-only=false} or when the guard is disabled/unconfigured in
 *       local development.</li>
 *   <li>When active, fails closed {@code 404 Not Found} ({@code Cache-Control: no-store}) on any
 *       non-{@code /app/queries/*} request.</li>
 *   <li>Reads the raw request body bounded to {@code <= 16 KB} (returning {@code 413} if exceeded),
 *       verifies exact path, {@code X-TPF-Query-Id}, {@code X-TPF-Platform-Id}, timestamp skew,
 *       and constant-time {@code v1-query} HMAC-SHA256, and restores a fresh
 *       {@link ByteArrayInputStream} for downstream JAX-RS JSON deserialization (including reactive
 *       {@code Uni<...>} endpoints).</li>
 *   <li>Fails closed {@code 401 Unauthorized} ({@code Cache-Control: no-store}) on missing,
 *       duplicate, malformed, mismatched, expired/future, or invalid signatures and when the
 *       signing key is unconfigured or invalid, without ever logging or echoing secrets or MACs.</li>
 * </ul>
 */
@Provider
@PreMatching
@Priority(Priorities.AUTHENTICATION)
@ApplicationScoped
public class AwsReadQueryRequestGuardFilter implements ContainerRequestFilter, ContainerResponseFilter {
    private static final Logger LOG = Logger.getLogger(AwsReadQueryRequestGuardFilter.class.getName());
    static final String GUARD_TIMING_PROPERTY = AwsReadQueryRequestGuardFilter.class.getName() + ".timing";

    public static final String READ_ONLY_PROPERTY = "pipeline.host.read-only";
    public static final String READ_ONLY_ENV = "PIPELINE_HOST_READ_ONLY";
    public static final String GUARD_ENABLED_PROPERTY = "pipeline.host.read-query.guard-enabled";
    public static final String GUARD_ENABLED_ENV = "PIPELINE_HOST_READ_QUERY_GUARD_ENABLED";
    public static final String SIGNING_KEY_PROPERTY = "tpf.aws.read-query.signing-key";
    public static final String SIGNING_KEY_ENV = "TPF_AWS_READ_QUERY_SIGNING_KEY";
    public static final String QUERY_SIGNING_PARAMETER_ARN_ENV = "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN";
    public static final String QUERY_SIGNING_PARAMETER_VERSION_ENV = "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION";
    public static final String MAX_CLOCK_SKEW_SECONDS_PROPERTY = "pipeline.host.read-query.max-clock-skew-seconds";
    public static final String MAX_CLOCK_SKEW_SECONDS_ENV = "PIPELINE_HOST_READ_QUERY_MAX_CLOCK_SKEW_SECONDS";

    private static final String CACHE_CONTROL_NO_STORE = "no-store";
    private static final String CONTENT_TYPE_OPTIONS_HEADER = "X-Content-Type-Options";
    private static final String CONTENT_TYPE_OPTIONS_NOSNIFF = "nosniff";

    private static final Object LAZY_SSM_LOCK = new Object();
    private static final AtomicBoolean FIRST_REQUEST_AFTER_RESET = new AtomicBoolean(true);
    private static volatile CachedSigningKey cachedSsmKey;
    private static volatile SsmClient lazySsmClient;

    @Inject
    Config config;

    private volatile Clock clock = Clock.systemUTC();
    private volatile Function<GetParameterRequest, GetParameterResponse> ssmParameterLoader;

    public AwsReadQueryRequestGuardFilter() {
    }

    public AwsReadQueryRequestGuardFilter(Config config, Clock clock) {
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    AwsReadQueryRequestGuardFilter(
        Config config,
        Clock clock,
        Function<GetParameterRequest, GetParameterResponse> ssmParameterLoader
    ) {
        this(config, clock);
        this.ssmParameterLoader = Objects.requireNonNull(ssmParameterLoader, "ssmParameterLoader");
    }

    /**
     * Clears and zeroes any lazily cached SSM query-signing secret bytes and closes any
     * lazily initialized SSM client so neither secret material nor client sockets/credentials
     * survive a Lambda SnapStart checkpoint or persist across restore.
     */
    public static void clearCachedSecrets() {
        synchronized (LAZY_SSM_LOCK) {
            CachedSigningKey existing = cachedSsmKey;
            cachedSsmKey = null;
            if (existing != null) {
                Arrays.fill(existing.secretBytes(), (byte) 0);
            }
            SsmClient client = lazySsmClient;
            lazySsmClient = null;
            if (client != null) {
                try {
                    client.close();
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup across checkpoint/restore boundary.
                }
            }
            FIRST_REQUEST_AFTER_RESET.set(true);
        }
    }

    static boolean hasCachedSecretForTest() {
        return cachedSsmKey != null;
    }

    static boolean hasLazySsmClientForTest() {
        return lazySsmClient != null;
    }

    public void useClock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public void resetClock() {
        this.clock = Clock.systemUTC();
    }

    /**
     * Returns {@code true} only when both {@code pipeline.host.read-only=true} and
     * {@code pipeline.host.read-query.guard-enabled=true}.
     */
    public boolean isActive() {
        boolean readOnly = readReadOnlyFlag();
        if (!readOnly) {
            return false;
        }
        return readGuardEnabledFlag();
    }

    @Override
    public void filter(ContainerRequestContext requestContext) {
        if (!isActive()) {
            return;
        }
        long requestStartNanos = System.nanoTime();
        boolean firstAfterReset = FIRST_REQUEST_AFTER_RESET.compareAndSet(true, false);

        // Fast non-blocking gates (safe on event-loop thread, zero body read).
        String rawPath = extractRawPath(requestContext.getUriInfo());
        if (!ReadQueryRequestSignatureVerifier.isReadQueryPath(rawPath)) {
            recordTiming(requestContext, requestStartNanos, System.nanoTime(), firstAfterReset, false, 0L, 0L);
            requestContext.abortWith(errorResponse(
                Response.Status.NOT_FOUND, "{\"error\":\"NOT_FOUND\"}"));
            return;
        }

        Long declaredLength = parseDeclaredContentLength(requestContext);
        if (declaredLength != null && declaredLength > ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES) {
            recordTiming(requestContext, requestStartNanos, System.nanoTime(), firstAfterReset, false, 0L, 0L);
            requestContext.abortWith(errorResponse(
                Response.Status.REQUEST_ENTITY_TOO_LARGE, "{\"error\":\"PAYLOAD_TOO_LARGE\"}"));
            return;
        }

        String method = requestContext.getMethod();
        String platformId = singleHeader(requestContext, ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER);
        String timestamp = singleHeader(requestContext, ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER);
        String queryId = singleHeader(requestContext, ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER);
        String signature = singleHeader(requestContext, ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER);

        long maxClockSkewSeconds = readMaxClockSkewSeconds();
        long nowEpochSeconds = clock.instant().getEpochSecond();

        if (!ReadQueryRequestSignatureVerifier.isAllowedMethod(method)
            || !ReadQueryRequestSignatureVerifier.isValidQueryId(queryId)
            || !(ReadQueryRequestSignatureVerifier.PATH_PREFIX + queryId).equals(rawPath)
            || !ReadQueryRequestSignatureVerifier.isValidPlatformId(platformId)
            || !ReadQueryRequestSignatureVerifier.isTimestampWithinSkew(
                timestamp, nowEpochSeconds, maxClockSkewSeconds)
            || !ReadQueryRequestSignatureVerifier.hasValidSignatureFormat(signature)) {
            recordTiming(requestContext, requestStartNanos, System.nanoTime(), firstAfterReset, false, 0L, 0L);
            requestContext.abortWith(errorResponse(
                Response.Status.UNAUTHORIZED, "{\"error\":\"UNAUTHORIZED\"}"));
            return;
        }

        Runnable verifyBodyAndMac = () -> verifyBodyAndSignature(
            requestContext, method, rawPath, queryId, platformId, timestamp, signature,
            nowEpochSeconds, maxClockSkewSeconds, requestStartNanos, firstAfterReset);

        if (ReactiveOffload.shouldOffload(requestContext)) {
            ReactiveOffload.offload(requestContext, verifyBodyAndMac);
            return;
        }
        verifyBodyAndMac.run();
    }

    @Override
    public void filter(ContainerRequestContext requestContext, ContainerResponseContext responseContext) {
        Object raw = requestContext.getProperty(GUARD_TIMING_PROPERTY);
        if (!(raw instanceof GuardTiming timing)) {
            return;
        }
        long responseNanos = System.nanoTime();
        long guardMs = nanosToMillis(timing.guardEndNanos() - timing.requestStartNanos());
        long handlerMs = nanosToMillis(responseNanos - timing.guardEndNanos());
        long totalMs = nanosToMillis(responseNanos - timing.requestStartNanos());
        long ssmClientInitMs = nanosToMillis(timing.ssmClientInitNanos());
        long ssmGetParameterMs = nanosToMillis(timing.ssmGetParameterNanos());
        int status = responseContext == null ? -1 : responseContext.getStatus();
        Level level = (timing.coldSsm() || timing.firstAfterReset()) ? Level.INFO : Level.FINE;
        if (LOG.isLoggable(level)) {
            LOG.log(level,
                "Read-query guard timing: firstAfterReset={0} coldSsm={1} ssmClientInitMs={2} "
                    + "ssmGetParameterMs={3} guardMs={4} handlerMs={5} totalMs={6} status={7}",
                new Object[] {
                    timing.firstAfterReset(),
                    timing.coldSsm(),
                    Long.toString(ssmClientInitMs),
                    Long.toString(ssmGetParameterMs),
                    Long.toString(guardMs),
                    Long.toString(handlerMs),
                    Long.toString(totalMs),
                    Integer.toString(status)
                });
        }
    }

    private void verifyBodyAndSignature(
        ContainerRequestContext requestContext,
        String method,
        String rawPath,
        String queryId,
        String platformId,
        String timestamp,
        String signature,
        long nowEpochSeconds,
        long maxClockSkewSeconds,
        long requestStartNanos,
        boolean firstAfterReset) {
        boolean coldSsm = false;
        long ssmClientInitNanos = 0L;
        long ssmGetParameterNanos = 0L;
        try {
            final byte[] rawBody;
            try {
                rawBody = readBoundedBody(
                    requestContext.getEntityStream(), ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES);
            } catch (BodyTooLargeException tooLarge) {
                requestContext.abortWith(errorResponse(
                    Response.Status.REQUEST_ENTITY_TOO_LARGE, "{\"error\":\"PAYLOAD_TOO_LARGE\"}"));
                return;
            } catch (IOException readFailure) {
                LOG.log(Level.WARNING, "Failed reading read-query request body ({0})",
                    readFailure.getClass().getSimpleName());
                requestContext.abortWith(errorResponse(
                    Response.Status.UNAUTHORIZED, "{\"error\":\"UNAUTHORIZED\"}"));
                return;
            }

            final byte[] secretBytes;
            Optional<String> rawSecret = readConfigString(SIGNING_KEY_PROPERTY, SIGNING_KEY_ENV);
            if (rawSecret.isPresent()) {
                try {
                    secretBytes = ReadQueryRequestSignatureVerifier.validateSecretBytes(rawSecret.get());
                } catch (IllegalStateException invalidSecret) {
                    LOG.log(Level.WARNING, "Rejecting read-query request because query signing key is invalid");
                    requestContext.abortWith(errorResponse(
                        Response.Status.UNAUTHORIZED, "{\"error\":\"UNAUTHORIZED\"}"));
                    return;
                }
            } else {
                SsmResolutionResult resolution = resolveLazySsmSecretBytes();
                coldSsm = resolution.coldSsm();
                ssmClientInitNanos = resolution.ssmClientInitNanos();
                ssmGetParameterNanos = resolution.ssmGetParameterNanos();
                if (resolution.secretBytes().isEmpty()) {
                    LOG.log(Level.WARNING, "Rejecting read-query request because query signing key is not configured");
                    requestContext.abortWith(errorResponse(
                        Response.Status.UNAUTHORIZED, "{\"error\":\"UNAUTHORIZED\"}"));
                    return;
                }
                secretBytes = resolution.secretBytes().get();
            }

            boolean verified = ReadQueryRequestSignatureVerifier.verify(
                secretBytes,
                method,
                rawPath,
                queryId,
                platformId,
                timestamp,
                signature,
                rawBody,
                nowEpochSeconds,
                maxClockSkewSeconds);
            if (!verified) {
                requestContext.abortWith(errorResponse(
                    Response.Status.UNAUTHORIZED, "{\"error\":\"UNAUTHORIZED\"}"));
                return;
            }

            requestContext.setEntityStream(new ByteArrayInputStream(rawBody));
        } finally {
            recordTiming(
                requestContext, requestStartNanos, System.nanoTime(), firstAfterReset,
                coldSsm, ssmClientInitNanos, ssmGetParameterNanos);
        }
    }

    private SsmResolutionResult resolveLazySsmSecretBytes() {
        Optional<String> arn = readConfigString(
            AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_ARN_PROPERTY,
            QUERY_SIGNING_PARAMETER_ARN_ENV);
        Optional<String> version = readConfigString(
            AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_VERSION_PROPERTY,
            QUERY_SIGNING_PARAMETER_VERSION_ENV);
        if (arn.isEmpty() || version.isEmpty()) {
            return new SsmResolutionResult(Optional.empty(), false, 0L, 0L);
        }
        String cacheId = arn.get().trim() + ":" + version.get().trim();
        CachedSigningKey current = cachedSsmKey;
        if (current != null && cacheId.equals(current.cacheId())) {
            return new SsmResolutionResult(Optional.of(current.secretBytes().clone()), false, 0L, 0L);
        }
        synchronized (LAZY_SSM_LOCK) {
            current = cachedSsmKey;
            if (current != null && cacheId.equals(current.cacheId())) {
                return new SsmResolutionResult(Optional.of(current.secretBytes().clone()), false, 0L, 0L);
            }
            long clientInitNanos = 0L;
            long getParameterNanos = 0L;
            try {
                var request = AwsDurablePinnedWorkerConfigSourceFactory.parameterRequest(
                    arn.get().trim(), version.get().trim(), "query-signing", true);
                Function<GetParameterRequest, GetParameterResponse> loader = ssmParameterLoader;
                if (loader == null) {
                    SsmClient client = lazySsmClient;
                    if (client == null) {
                        long initStart = System.nanoTime();
                        client = buildDefaultSsmClient();
                        clientInitNanos = System.nanoTime() - initStart;
                        lazySsmClient = client;
                    }
                    loader = client::getParameter;
                }
                long fetchStart = System.nanoTime();
                final GetParameterResponse response;
                try {
                    response = loader.apply(request.read());
                } finally {
                    getParameterNanos = System.nanoTime() - fetchStart;
                }
                String validated = AwsDurablePinnedWorkerConfigSourceFactory.verifiedQuerySigningParameter(
                    request, response);
                byte[] secretBytes = ReadQueryRequestSignatureVerifier.validateSecretBytes(validated);
                CachedSigningKey previous = cachedSsmKey;
                cachedSsmKey = new CachedSigningKey(cacheId, secretBytes);
                if (previous != null) {
                    Arrays.fill(previous.secretBytes(), (byte) 0);
                }
                return new SsmResolutionResult(
                    Optional.of(secretBytes.clone()), true, clientInitNanos, getParameterNanos);
            } catch (RuntimeException failure) {
                LOG.log(Level.WARNING, "Rejecting read-query request because pinned query signing key could not be loaded ({0})",
                    failure.getClass().getSimpleName());
                return new SsmResolutionResult(Optional.empty(), true, clientInitNanos, getParameterNanos);
            }
        }
    }

    private static void recordTiming(
        ContainerRequestContext requestContext,
        long requestStartNanos,
        long guardEndNanos,
        boolean firstAfterReset,
        boolean coldSsm,
        long ssmClientInitNanos,
        long ssmGetParameterNanos) {
        requestContext.setProperty(
            GUARD_TIMING_PROPERTY,
            new GuardTiming(
                requestStartNanos,
                guardEndNanos,
                firstAfterReset,
                coldSsm,
                ssmClientInitNanos,
                ssmGetParameterNanos));
    }

    private static long nanosToMillis(long nanos) {
        return Math.max(0L, nanos / 1_000_000L);
    }

    private record SsmResolutionResult(
        Optional<byte[]> secretBytes,
        boolean coldSsm,
        long ssmClientInitNanos,
        long ssmGetParameterNanos) {
    }

    private record GuardTiming(
        long requestStartNanos,
        long guardEndNanos,
        boolean firstAfterReset,
        boolean coldSsm,
        long ssmClientInitNanos,
        long ssmGetParameterNanos) {
    }

    static SsmClient buildDefaultSsmClient() {
        return SsmClient.builder()
            .httpClientBuilder(UrlConnectionHttpClient.builder())
            .overrideConfiguration(cfg -> cfg
                .apiCallTimeout(Duration.ofSeconds(15))
                .apiCallAttemptTimeout(Duration.ofSeconds(5)))
            .build();
    }

    private record CachedSigningKey(String cacheId, byte[] secretBytes) {
    }

    static String extractRawPath(UriInfo uriInfo) {
        if (uriInfo == null) {
            return "";
        }
        URI requestUri = uriInfo.getRequestUri();
        if (requestUri != null && requestUri.getRawPath() != null) {
            return requestUri.getRawPath();
        }
        URI absolutePath = uriInfo.getAbsolutePath();
        if (absolutePath != null && absolutePath.getRawPath() != null) {
            return absolutePath.getRawPath();
        }
        String path = uriInfo.getPath(false);
        if (path == null || path.isEmpty()) {
            return "/";
        }
        return path.startsWith("/") ? path : "/" + path;
    }

    static byte[] readBoundedBody(InputStream stream, int maxBytes) throws IOException {
        if (stream == null) {
            return new byte[0];
        }
        int cap = Math.max(0, maxBytes);
        var out = new ByteArrayOutputStream(Math.min(cap, 4096));
        byte[] buf = new byte[4096];
        int total = 0;
        while (true) {
            int remainingAllowance = cap - total + 1;
            int toRead = Math.min(buf.length, remainingAllowance);
            int read = stream.read(buf, 0, toRead);
            if (read < 0) {
                break;
            }
            total += read;
            if (total > cap) {
                throw new BodyTooLargeException();
            }
            out.write(buf, 0, read);
        }
        return out.toByteArray();
    }

    private static Long parseDeclaredContentLength(ContainerRequestContext requestContext) {
        String raw = singleHeader(requestContext, HttpHeaders.CONTENT_LENGTH);
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            long parsed = Long.parseLong(raw.trim());
            return parsed >= 0 ? parsed : null;
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static String singleHeader(ContainerRequestContext requestContext, String headerName) {
        if (requestContext.getHeaders() == null) {
            return null;
        }
        List<String> values = requestContext.getHeaders().get(headerName);
        if (values == null || values.size() != 1) {
            return null;
        }
        String value = values.getFirst();
        return (value == null || value.isEmpty()) ? null : value;
    }

    private boolean readReadOnlyFlag() {
        Optional<String> raw = readConfigString(READ_ONLY_PROPERTY, READ_ONLY_ENV);
        if (raw.isEmpty()) {
            return false;
        }
        String normalized = raw.get().trim();
        return "true".equalsIgnoreCase(normalized);
    }

    private boolean readGuardEnabledFlag() {
        Optional<String> raw = readConfigString(GUARD_ENABLED_PROPERTY, GUARD_ENABLED_ENV);
        if (raw.isEmpty()) {
            return false;
        }
        String normalized = raw.get().trim();
        if ("false".equalsIgnoreCase(normalized)) {
            return false;
        }
        // Fail closed on "true" or any unrecognized non-blank boolean token.
        return true;
    }

    private long readMaxClockSkewSeconds() {
        Optional<String> raw = readConfigString(MAX_CLOCK_SKEW_SECONDS_PROPERTY, MAX_CLOCK_SKEW_SECONDS_ENV);
        if (raw.isEmpty()) {
            return ReadQueryRequestSignatureVerifier.DEFAULT_MAX_CLOCK_SKEW_SECONDS;
        }
        try {
            long parsed = Long.parseLong(raw.get().trim());
            if (parsed < 0 || parsed > ReadQueryRequestSignatureVerifier.DEFAULT_MAX_CLOCK_SKEW_SECONDS) {
                return ReadQueryRequestSignatureVerifier.DEFAULT_MAX_CLOCK_SKEW_SECONDS;
            }
            return parsed;
        } catch (NumberFormatException invalid) {
            return ReadQueryRequestSignatureVerifier.DEFAULT_MAX_CLOCK_SKEW_SECONDS;
        }
    }

    private Optional<String> readConfigString(String propertyKey, String envFallbackKey) {
        if (config == null) {
            return Optional.empty();
        }
        return config.getOptionalValue(propertyKey, String.class)
            .filter(v -> !v.isBlank())
            .or(() -> config.getOptionalValue(envFallbackKey, String.class).filter(v -> !v.isBlank()));
    }

    private static Response errorResponse(Response.Status status, String jsonBody) {
        return Response.status(status)
            .type(MediaType.APPLICATION_JSON_TYPE)
            .header(HttpHeaders.CACHE_CONTROL, CACHE_CONTROL_NO_STORE)
            .header(CONTENT_TYPE_OPTIONS_HEADER, CONTENT_TYPE_OPTIONS_NOSNIFF)
            .entity(jsonBody)
            .build();
    }

    private static final class BodyTooLargeException extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    /**
     * Zero-dependency Quarkus REST reactive-thread bridge: when a downstream read-query
     * resource returns a reactive type (for example {@code Uni<T>}), Quarkus REST invokes a
     * standard {@link ContainerRequestFilter} on the Vert.x event-loop thread where blocking reads
     * on {@code getEntityStream()} are disallowed. This helper detects that condition via cached
     * reflective handles on {@code BlockingOperationSupport} and
     * {@code ResteasyReactiveContainerRequestContext}, suspends the request, runs bounded body
     * read and HMAC verification on a virtual worker thread, and resumes cleanly. On blocking
     * endpoints, non-Quarkus JAX-RS runtimes, and unit tests, {@link #shouldOffload} returns
     * {@code false} with zero thread hop.
     */
    private static final class ReactiveOffload {
        private static final Method IS_BLOCKING_ALLOWED;
        private static final Class<?> REACTIVE_CONTEXT_TYPE;
        private static final Method SUSPEND_METHOD;
        private static final Method RESUME_METHOD;
        private static final Method RESUME_THROWABLE_METHOD;
        private static final ExecutorService WORKER = Executors.newVirtualThreadPerTaskExecutor();

        static {
            Method isBlockingAllowed = null;
            Class<?> reactiveCtxType = null;
            Method suspend = null;
            Method resume = null;
            Method resumeThrowable = null;
            try {
                Class<?> blockingSupport = Class.forName(
                    "org.jboss.resteasy.reactive.common.core.BlockingOperationSupport");
                isBlockingAllowed = blockingSupport.getMethod("isBlockingAllowed");
                reactiveCtxType = Class.forName(
                    "org.jboss.resteasy.reactive.server.spi.ResteasyReactiveContainerRequestContext");
                suspend = reactiveCtxType.getMethod("suspend");
                resume = reactiveCtxType.getMethod("resume");
                resumeThrowable = reactiveCtxType.getMethod("resume", Throwable.class);
            } catch (ClassNotFoundException | NoSuchMethodException ignored) {
                isBlockingAllowed = null;
                reactiveCtxType = null;
                suspend = null;
                resume = null;
                resumeThrowable = null;
            }
            IS_BLOCKING_ALLOWED = isBlockingAllowed;
            REACTIVE_CONTEXT_TYPE = reactiveCtxType;
            SUSPEND_METHOD = suspend;
            RESUME_METHOD = resume;
            RESUME_THROWABLE_METHOD = resumeThrowable;
        }

        private ReactiveOffload() {
        }

        static boolean shouldOffload(ContainerRequestContext ctx) {
            if (IS_BLOCKING_ALLOWED == null || REACTIVE_CONTEXT_TYPE == null || !REACTIVE_CONTEXT_TYPE.isInstance(ctx)) {
                return false;
            }
            try {
                return !Boolean.TRUE.equals(IS_BLOCKING_ALLOWED.invoke(null));
            } catch (ReflectiveOperationException ignored) {
                return false;
            }
        }

        static void offload(ContainerRequestContext ctx, Runnable task) {
            try {
                SUSPEND_METHOD.invoke(ctx);
            } catch (ReflectiveOperationException failure) {
                throw new IllegalStateException("Failed to suspend reactive request context", failure);
            }
            WORKER.execute(() -> {
                try {
                    task.run();
                    RESUME_METHOD.invoke(ctx);
                } catch (Throwable failure) {
                    try {
                        RESUME_THROWABLE_METHOD.invoke(ctx, failure);
                    } catch (ReflectiveOperationException resumeFailure) {
                        LOG.log(Level.WARNING, "Failed to resume reactive request context", resumeFailure);
                    }
                }
            });
        }
    }
}
