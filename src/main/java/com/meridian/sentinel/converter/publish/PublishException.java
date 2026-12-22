package com.meridian.sentinel.converter.publish;

public final class PublishException extends RuntimeException {

    private final int deliveredMessages;

    public PublishException(String message, Throwable cause) {
        this(message, cause, 0);
    }

    public PublishException(String message, Throwable cause, int deliveredMessages) {
        super(message, cause);
        this.deliveredMessages = deliveredMessages;
    }

    public PublishException(String message) {
        this(message, null, 0);
    }

    public int deliveredMessages() {
        return deliveredMessages;
    }

    public PublishException withDeliveredMessages(int count) {
        return new PublishException(getMessage(), this, count);
    }
}
