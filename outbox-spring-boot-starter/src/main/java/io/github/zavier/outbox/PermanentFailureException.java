package io.github.zavier.outbox;

/**
 * Throw from {@link OutboxHandler#handle} when retrying cannot help, for
 * example an invalid phone number or an object that no longer exists.
 */
public class PermanentFailureException extends RuntimeException {

    public PermanentFailureException(String message) {
        super(message);
    }

    public PermanentFailureException(String message, Throwable cause) {
        super(message, cause);
    }
}
