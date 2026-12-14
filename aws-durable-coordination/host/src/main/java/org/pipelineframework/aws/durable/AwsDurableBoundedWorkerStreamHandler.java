package org.pipelineframework.aws.durable;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Filter;
import java.util.logging.Formatter;
import java.util.logging.Handler;
import java.util.logging.LogManager;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestStreamHandler;

/**
 * AWS Lambda worker host wrapper enforcing a hard per-invocation log output byte ceiling
 * (default {@code 65,536} bytes = 64 KiB) outside untrusted customer step code.
 *
 * <p>Intercepts <b>both</b> redirected {@link System#out}/{@link System#err} writes (including
 * {@link Throwable#printStackTrace()}) <b>and</b> JUL / JBoss LogManager root logger records
 * (neutralizing {@code ConsoleHandler} caching of {@code FileDescriptor.out}) under one shared
 * per-invocation sandbox budget so spawned Vert.x/Mutiny worker threads cannot bypass the cap.
 *
 * <p>Bootstrap/SnapStart initialization logs before {@link #handleRequest} are left uncapped.
 * When the per-invocation budget is exhausted, exactly one {@value #TRUNCATION_MARKER_PREFIX}
 * line is emitted and remaining output for that invocation is suppressed; the budget resets
 * cleanly for every subsequent Lambda invocation.
 *
 * <p>Deliberately exposes the Lambda Java {@code Class::handleRequest} method signature without
 * implementing {@link RequestStreamHandler} directly so Quarkus {@code amazon-lambda-http}
 * deployments sharing the host dependency do not detect duplicate Lambda handlers.
 */
public final class AwsDurableBoundedWorkerStreamHandler {

    public static final String MAX_LOG_BYTES_ENV = "TPF_WORKER_MAX_LOG_BYTES_PER_INVOKE";
    public static final long DEFAULT_MAX_LOG_BYTES_PER_INVOKE = 65_536L;
    public static final String TRUNCATION_MARKER_PREFIX = "[TPF-LOG-TRUNCATED]";

    private static final Object STREAM_LOCK = new Object();
    private static final AtomicReference<InvocationLogBudget> ACTIVE_BUDGET = new AtomicReference<>();
    private static volatile boolean streamsInstalled;
    private static volatile PrintStream originalOut;
    private static volatile PrintStream originalErr;

    private final RequestStreamHandler delegate;
    private final long maxLogBytesPerInvoke;
    private final boolean manageGlobalStreams;

    public static final String QUARKUS_STREAM_HANDLER_CLASS =
        "io.quarkus.amazon.lambda.runtime.QuarkusStreamHandler";

    public AwsDurableBoundedWorkerStreamHandler() {
        this(resolveMaxLogBytesFromEnv());
    }

    private AwsDurableBoundedWorkerStreamHandler(long maxLogBytesPerInvoke) {
        this(initAndInstantiateQuarkusStreamHandler(maxLogBytesPerInvoke), maxLogBytesPerInvoke, true);
    }

    private static RequestStreamHandler initAndInstantiateQuarkusStreamHandler(long maxLogBytesPerInvoke) {
        if (maxLogBytesPerInvoke > 0L) {
            ensureGlobalInterceptionInstalled();
        }
        try {
            Class<?> handlerClass = Class.forName(QUARKUS_STREAM_HANDLER_CLASS);
            return (RequestStreamHandler) handlerClass.getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException(
                "Unable to instantiate " + QUARKUS_STREAM_HANDLER_CLASS + " on worker classpath", failure);
        }
    }

    AwsDurableBoundedWorkerStreamHandler(
        RequestStreamHandler delegate,
        long maxLogBytesPerInvoke,
        boolean manageGlobalStreams
    ) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        if (maxLogBytesPerInvoke < 0L) {
            throw new IllegalArgumentException("maxLogBytesPerInvoke must be non-negative");
        }
        this.maxLogBytesPerInvoke = maxLogBytesPerInvoke;
        this.manageGlobalStreams = manageGlobalStreams;
        if (manageGlobalStreams && maxLogBytesPerInvoke > 0L) {
            ensureGlobalInterceptionInstalled();
        }
    }

    public void handleRequest(InputStream input, OutputStream output, Context context) throws IOException {
        if (maxLogBytesPerInvoke <= 0L) {
            delegate.handleRequest(input, output, context);
            return;
        }
        if (manageGlobalStreams) {
            ensureGlobalInterceptionInstalled();
            ensureRootLogManagerFilterInstalled();
        }
        PrintStream markerTarget = originalOut != null ? originalOut : System.out;
        InvocationLogBudget budget = new InvocationLogBudget(maxLogBytesPerInvoke, markerTarget);
        InvocationLogBudget previous = ACTIVE_BUDGET.getAndSet(budget);
        try {
            delegate.handleRequest(input, output, context);
        } finally {
            ACTIVE_BUDGET.set(previous);
        }
    }

    /**
     * Exposed for package-local unit tests verifying budget accounting against custom PrintStreams
     * and JUL loggers without mutating JVM-wide stdout/stderr permanently.
     */
    static InvocationLogBudget beginScopedBudget(long maxBytes, PrintStream markerTarget) {
        InvocationLogBudget budget = new InvocationLogBudget(maxBytes, markerTarget);
        ACTIVE_BUDGET.set(budget);
        return budget;
    }

    static void clearScopedBudget() {
        ACTIVE_BUDGET.set(null);
    }

    static PrintStream wrapPrintStream(PrintStream underlying) {
        return new PrintStream(new BoundedOutputStream(underlying), true, StandardCharsets.UTF_8);
    }

    static Filter createLogRecordBudgetFilter(Handler targetHandler) {
        return new BudgetEnforcingLogFilter(targetHandler);
    }

    static long resolveMaxLogBytesFromEnv() {
        return parseMaxLogBytes(System.getenv(MAX_LOG_BYTES_ENV));
    }

    static long parseMaxLogBytes(String raw) {
        if (raw == null || raw.isBlank()) {
            return DEFAULT_MAX_LOG_BYTES_PER_INVOKE;
        }
        try {
            long parsed = Long.parseLong(raw.trim());
            return Math.max(0L, parsed);
        } catch (NumberFormatException ignored) {
            return DEFAULT_MAX_LOG_BYTES_PER_INVOKE;
        }
    }

    private static void ensureGlobalInterceptionInstalled() {
        if (streamsInstalled) {
            return;
        }
        synchronized (STREAM_LOCK) {
            if (streamsInstalled) {
                return;
            }
            originalOut = System.out;
            originalErr = System.err;
            System.setOut(wrapPrintStream(originalOut));
            System.setErr(wrapPrintStream(originalErr));
            streamsInstalled = true;
        }
        ensureRootLogManagerFilterInstalled();
    }

    private static void ensureRootLogManagerFilterInstalled() {
        Logger root = LogManager.getLogManager().getLogger("");
        if (root == null) {
            return;
        }
        Handler[] handlers = root.getHandlers();
        if (handlers == null) {
            return;
        }
        for (Handler handler : handlers) {
            if (handler == null) {
                continue;
            }
            Filter existing = handler.getFilter();
            if (!(existing instanceof BudgetEnforcingLogFilter)) {
                handler.setFilter(new BudgetEnforcingLogFilter(handler, existing));
            }
        }
    }

    /**
     * Thread-safe byte budget shared across all threads executing within one Lambda invocation.
     */
    static final class InvocationLogBudget {
        private final long maxBytes;
        private final PrintStream markerTarget;
        private final AtomicLong usedBytes = new AtomicLong(0L);
        private final AtomicBoolean markerEmitted = new AtomicBoolean(false);

        InvocationLogBudget(long maxBytes, PrintStream markerTarget) {
            this.maxBytes = maxBytes;
            this.markerTarget = Objects.requireNonNull(markerTarget, "markerTarget must not be null");
        }

        /**
         * Attempts to reserve up to {@code requestedBytes}. Returns the number of bytes allowed
         * to be emitted ({@code 0..requestedBytes}); emits the single truncation marker once when
         * the budget is exhausted.
         */
        int tryConsume(int requestedBytes) {
            if (requestedBytes <= 0) {
                return 0;
            }
            while (true) {
                long current = usedBytes.get();
                if (current >= maxBytes) {
                    emitMarkerOnce();
                    return 0;
                }
                long remaining = maxBytes - current;
                int allowed = (int) Math.min(remaining, requestedBytes);
                long next = current + allowed;
                if (usedBytes.compareAndSet(current, next)) {
                    if (allowed < requestedBytes) {
                        emitMarkerOnce();
                    }
                    return allowed;
                }
            }
        }

        /**
         * Accounts a whole log record of {@code recordBytes}. Returns {@code true} if the record
         * fits within the remaining budget, or {@code false} (emitting the single truncation marker)
         * when it would exceed the cap.
         */
        boolean tryConsumeWholeRecord(int recordBytes) {
            if (recordBytes <= 0) {
                return true;
            }
            while (true) {
                long current = usedBytes.get();
                if (current + recordBytes > maxBytes) {
                    usedBytes.set(maxBytes);
                    emitMarkerOnce();
                    return false;
                }
                if (usedBytes.compareAndSet(current, current + recordBytes)) {
                    return true;
                }
            }
        }

        long usedBytes() {
            return usedBytes.get();
        }

        boolean truncated() {
            return markerEmitted.get();
        }

        private void emitMarkerOnce() {
            if (markerEmitted.compareAndSet(false, true)) {
                markerTarget.println(TRUNCATION_MARKER_PREFIX
                    + " Worker invocation log output exceeded limit (" + maxBytes
                    + " bytes); remaining output suppressed for this invocation.");
                markerTarget.flush();
            }
        }
    }

    private static final class BoundedOutputStream extends OutputStream {
        private final OutputStream delegate;

        private BoundedOutputStream(OutputStream delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        }

        @Override
        public void write(int b) throws IOException {
            InvocationLogBudget budget = ACTIVE_BUDGET.get();
            if (budget == null) {
                delegate.write(b);
                return;
            }
            if (budget.tryConsume(1) == 1) {
                delegate.write(b);
            }
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            Objects.checkFromIndexSize(off, len, b.length);
            if (len == 0) {
                return;
            }
            InvocationLogBudget budget = ACTIVE_BUDGET.get();
            if (budget == null) {
                delegate.write(b, off, len);
                return;
            }
            int allowed = budget.tryConsume(len);
            if (allowed > 0) {
                delegate.write(b, off, allowed);
            }
        }

        @Override
        public void flush() throws IOException {
            delegate.flush();
        }
    }

    private static final class BudgetEnforcingLogFilter implements Filter {
        private final Handler handler;
        private final Filter delegate;

        private BudgetEnforcingLogFilter(Handler handler) {
            this(handler, null);
        }

        private BudgetEnforcingLogFilter(Handler handler, Filter delegate) {
            this.handler = handler;
            this.delegate = delegate;
        }

        @Override
        public boolean isLoggable(LogRecord record) {
            if (record == null) {
                return false;
            }
            if (delegate != null && !delegate.isLoggable(record)) {
                return false;
            }
            InvocationLogBudget budget = ACTIVE_BUDGET.get();
            if (budget == null) {
                return true;
            }
            int estimatedBytes = estimateFormattedBytes(record);
            return budget.tryConsumeWholeRecord(estimatedBytes);
        }

        private int estimateFormattedBytes(LogRecord record) {
            Formatter formatter = handler == null ? null : handler.getFormatter();
            if (formatter != null) {
                try {
                    String formatted = formatter.format(record);
                    if (formatted != null) {
                        return formatted.getBytes(StandardCharsets.UTF_8).length;
                    }
                } catch (RuntimeException ignored) {
                    // Fall back to message byte length.
                }
            }
            String message = record.getMessage();
            int len = message == null ? 0 : message.getBytes(StandardCharsets.UTF_8).length;
            return Math.max(1, len + 32);
        }
    }
}
