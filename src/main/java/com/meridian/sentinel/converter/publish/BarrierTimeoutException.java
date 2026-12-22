package com.meridian.sentinel.converter.publish;

public final class BarrierTimeoutException extends RuntimeException {

    private final int deliveredMessages;

    public BarrierTimeoutException(String message) {
        this(message, 0);
    }

    public BarrierTimeoutException(String message, int deliveredMessages) {
        super(message);
        this.deliveredMessages = deliveredMessages;
    }

    public int deliveredMessages() {
        return deliveredMessages;
    }

    public BarrierTimeoutException withDeliveredMessages(int count) {
        return new BarrierTimeoutException(
                getMessage() + " after " + count + " delivered messages",
                count);
    }
}
