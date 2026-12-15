package io.synadia.nats.connector.connection;

import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.KeyValueManagement;
import io.nats.service.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Wraps an {@link io.nats.client.Connection} and provides access to
 * Core NATS, JetStream, Key-Value, and Object Store APIs.
 * Optionally registers a NATS Micro service for discoverability.
 */
public class NatsConnection {

    private static final Logger log = LoggerFactory.getLogger(NatsConnection.class);

    private final Connection connection;
    private Service microService;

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

    public void setMicroService(Service microService) {
        this.microService = microService;
    }

    public Service getMicroService() {
        return microService;
    }

    public boolean isConnected() {
        return connection.getStatus() == Connection.Status.CONNECTED;
    }

    public void disconnect() throws InterruptedException {
        if (microService != null) {
            try {
                microService.stop();
                log.info("NATS Micro service stopped: {}", microService.getName());
            } catch (Exception e) {
                log.warn("Error stopping NATS Micro service", e);
            }
        }
        connection.close();
    }
}
