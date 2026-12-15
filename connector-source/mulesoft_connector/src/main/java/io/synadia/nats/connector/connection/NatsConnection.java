package io.synadia.nats.connector.connection;

import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.KeyValueManagement;

import java.io.IOException;

/**
 * Wraps an {@link io.nats.client.Connection} and provides access to
 * Core NATS, JetStream, Key-Value, and Object Store APIs.
 */
public class NatsConnection {

    private final Connection connection;

    public NatsConnection(Connection connection) {
        this.connection = connection;
    }

    public Connection getConnection() {
        return connection;
    }

    public JetStream jetStream() throws IOException {
        return connection.jetStream();
    }

    public JetStreamManagement jetStreamManagement() throws IOException {
        return connection.jetStreamManagement();
    }

    public KeyValueManagement keyValueManagement() throws IOException {
        return connection.keyValueManagement();
    }

    public boolean isConnected() {
        return connection.getStatus() == Connection.Status.CONNECTED;
    }

    public void disconnect() throws InterruptedException {
        connection.close();
    }
}
