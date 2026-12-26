package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.pipelineframework.command.CommandRetryTestAccess;
import org.pipelineframework.step.NonRetryableException;

class TransitionFailureEnvelopeTest {

  @Test
  void preservesFailedStepAcrossWorkerFailureEnvelope() {
    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(
        new IllegalStateException("archive failed"),
        13);

    TransitionWorkerFailureException failure =
        (TransitionWorkerFailureException) TransitionFailureRuntimeAdapter.toException(envelope);

    assertEquals(13, envelope.failedStepIndex());
    assertEquals(IllegalStateException.class.getName(), envelope.failureClass());
    assertEquals("archive failed", envelope.message());
    assertEquals(13, failure.failedStepIndex());
  }

  @Test
  void serializesClassifiedNonRetryableCause() {
    Throwable failure = new IllegalStateException(
        "outer failure",
        new CustomNonRetryableException("do not retry"));

    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(failure, 4);
    RuntimeException decoded = TransitionFailureRuntimeAdapter.toException(envelope);

    assertEquals(CustomNonRetryableException.class.getName(), envelope.failureClass());
    assertEquals("do not retry", envelope.message());
    assertEquals(4, envelope.failedStepIndex());
    assertEquals("do not retry", assertInstanceOf(NonRetryableException.class, decoded).getMessage());
  }

  @Test
  void normalizesMissingThrowableMessage() {
    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(new IllegalStateException(), -1);

    assertEquals("", envelope.message());
  }

  @Test
  void preservesExactRetryableCommandAcrossPortableFailureRoundTrip() {
    Throwable retryable = CommandRetryTestAccess.retryableFailure(
        "archive:confirmation-7", new IllegalStateException("archive failed"));

    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(retryable, 3);
    TransitionWorkerFailureException decoded =
        (TransitionWorkerFailureException) TransitionFailureRuntimeAdapter.toException(envelope);

    assertEquals(3, envelope.failedStepIndex());
    assertEquals(Optional.of("archive:confirmation-7"), envelope.failedCommandId());
    assertEquals(Optional.of("archive:confirmation-7"), decoded.failedCommandId());
  }

  @Test
  void preservesStepIndexAndCommandIdAcrossNonRetryableFailureRoundTrip() {
    Throwable failure = new TransitionWorkerFailureException(
        "order rejected",
        new NonRetryableException("order rejected"),
        2,
        Optional.of("cmd-finalize-order"));

    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(failure, 2);
    RuntimeException decoded = TransitionFailureRuntimeAdapter.toException(envelope);

    assertEquals(NonRetryableException.class.getName(), envelope.failureClass());
    assertEquals(2, envelope.failedStepIndex());
    assertEquals(Optional.of("cmd-finalize-order"), envelope.failedCommandId());
    NonRetryableException nonRetryable = assertInstanceOf(NonRetryableException.class, decoded);
    TransitionWorkerFailureException cause = assertInstanceOf(
        TransitionWorkerFailureException.class, nonRetryable.getCause());
    assertEquals(2, cause.failedStepIndex());
    assertEquals(Optional.of("cmd-finalize-order"), cause.failedCommandId());
  }

  @Test
  void preservesIllegalArgumentExceptionAsNonRetryableAcrossPortableFailureRoundTrip() {
    Throwable failure = new IllegalStateException(
        "outer wrapper",
        new IllegalArgumentException("Enter 1 to 5 public GitHub repository URLs."));

    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(failure, 3);
    RuntimeException decoded = TransitionFailureRuntimeAdapter.toException(envelope);

    assertEquals(IllegalArgumentException.class.getName(), envelope.failureClass());
    assertEquals("Enter 1 to 5 public GitHub repository URLs.", envelope.message());
    assertEquals(3, envelope.failedStepIndex());
    NonRetryableException nonRetryable = assertInstanceOf(NonRetryableException.class, decoded);
    TransitionWorkerFailureException cause = assertInstanceOf(
        TransitionWorkerFailureException.class, nonRetryable.getCause());
    assertEquals(3, cause.failedStepIndex());
  }

  @Test
  void preservesSuppressedAndCompositeIllegalArgumentExceptionsAsNonRetryable() {
    IllegalStateException suppressedOuter = new IllegalStateException("outer");
    suppressedOuter.addSuppressed(new IllegalArgumentException("bad suppressed input"));
    TransitionFailureEnvelope suppressedEnvelope = TransitionFailureRuntimeAdapter.from(suppressedOuter, 2);
    assertEquals(IllegalArgumentException.class.getName(), suppressedEnvelope.failureClass());
    assertEquals("bad suppressed input", suppressedEnvelope.message());
    assertInstanceOf(NonRetryableException.class, TransitionFailureRuntimeAdapter.toException(suppressedEnvelope));

    io.smallrye.mutiny.CompositeException composite = new io.smallrye.mutiny.CompositeException(
        new IllegalStateException("primary"),
        new IllegalArgumentException("bad composite input"));
    TransitionFailureEnvelope compositeEnvelope = TransitionFailureRuntimeAdapter.from(composite, 5);
    assertEquals(IllegalArgumentException.class.getName(), compositeEnvelope.failureClass());
    assertEquals("bad composite input", compositeEnvelope.message());
    assertInstanceOf(NonRetryableException.class, TransitionFailureRuntimeAdapter.toException(compositeEnvelope));
  }

  @Test
  void preservesWorkerOnlyIllegalArgumentSubclassAsNonRetryableWithoutCoordinatorClass() {
    Throwable workerOnly = new CustomIllegalArgumentException("invalid worker url");
    TransitionFailureEnvelope envelope = TransitionFailureRuntimeAdapter.from(workerOnly, 7);
    assertEquals(IllegalArgumentException.class.getName(), envelope.failureClass());
    assertEquals("invalid worker url", envelope.message());

    ClassLoader original = Thread.currentThread().getContextClassLoader();
    try {
      Thread.currentThread().setContextClassLoader(new ClassLoader(null) {});
      RuntimeException decoded = TransitionFailureRuntimeAdapter.toException(envelope);
      NonRetryableException nonRetryable = assertInstanceOf(NonRetryableException.class, decoded);
      TransitionWorkerFailureException cause = assertInstanceOf(
          TransitionWorkerFailureException.class, nonRetryable.getCause());
      assertEquals(7, cause.failedStepIndex());
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  private static final class CustomIllegalArgumentException extends IllegalArgumentException {
    private CustomIllegalArgumentException(String message) {
      super(message);
    }
  }

  private static final class CustomNonRetryableException extends NonRetryableException {
    private CustomNonRetryableException(String message) {
      super(message);
    }
  }
}
