package io.synadia.nats.connector.api;

public enum NatsReplicas {

    ONE(1),
    THREE(3),
    FIVE(5);

    private final int value;

    NatsReplicas(int value) {
        this.value = value;
    }

    public int toInt() {
        return value;
    }
}
