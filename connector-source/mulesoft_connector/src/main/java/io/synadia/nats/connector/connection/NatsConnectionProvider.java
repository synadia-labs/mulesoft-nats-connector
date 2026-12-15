package io.synadia.nats.connector.connection;

import io.nats.client.AuthHandler;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.service.Endpoint;
import io.nats.service.Group;
import io.nats.service.Service;
import io.nats.service.ServiceEndpoint;
import org.mule.runtime.api.connection.CachedConnectionProvider;
import org.mule.runtime.api.connection.ConnectionException;
import org.mule.runtime.api.connection.ConnectionValidationResult;
import org.mule.runtime.extension.api.annotation.Alias;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.ParameterGroup;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Password;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.FileInputStream;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Map;

/**
 * Connection provider for NATS.
 * Supports user/password, token, NKey, credentials file, and TLS authentication.
 */
@Alias("connection")
@DisplayName("NATS Connection")
public class NatsConnectionProvider implements CachedConnectionProvider<NatsConnection> {

    private static final Logger log = LoggerFactory.getLogger(NatsConnectionProvider.class);

    // ── Server ───────────────────────────────────────────────────────────────

    @Parameter
    @DisplayName("Server URL")
    @Summary("NATS server URL(s), comma-separated (e.g. nats://localhost:4222)")
    @Placement(order = 1, tab = "General")
    private String url;

    @Parameter
    @Optional
    @DisplayName("Connection Name")
    @Summary("Optional name for this connection (visible in NATS server monitoring)")
    @Placement(order = 2, tab = "General")
    private String connectionName;

    @Parameter
    @Optional(defaultValue = "60")
    @DisplayName("Max Reconnects")
    @Summary("Maximum number of reconnection attempts (-1 for unlimited)")
    @Placement(order = 3, tab = "General")
    private int maxReconnects;

    @Parameter
    @Optional(defaultValue = "2000")
    @DisplayName("Reconnect Wait (ms)")
    @Summary("Time in milliseconds to wait between reconnection attempts")
    @Placement(order = 4, tab = "General")
    private long reconnectWaitMs;

    // ── Authentication ───────────────────────────────────────────────────────

    @Parameter
    @Optional
    @DisplayName("Username")
    @Summary("Username for user/password authentication")
    @Placement(order = 1, tab = "Authentication")
    private String username;

    @Parameter
    @Optional
    @Password
    @DisplayName("Password")
    @Summary("Password for user/password authentication")
    @Placement(order = 2, tab = "Authentication")
    private String password;

    @Parameter
    @Optional
    @Password
    @DisplayName("Token")
    @Summary("Authentication token")
    @Placement(order = 3, tab = "Authentication")
    private String token;

    @Parameter
    @Optional
    @Password
    @DisplayName("NKey Seed")
    @Summary("NKey seed (starts with 'S') for NKey authentication")
    @Placement(order = 4, tab = "Authentication")
    private String nkeySeed;

    @Parameter
    @Optional
    @DisplayName("Credentials File")
    @Summary("Path to a .creds file for JWT/NKey authentication")
    @Placement(order = 5, tab = "Authentication")
    private String credentialsFile;

    // ── TLS ──────────────────────────────────────────────────────────────────

    @Parameter
    @Optional
    @DisplayName("TLS Truststore Path")
    @Summary("Path to the JKS truststore file for TLS connections")
    @Placement(order = 1, tab = "TLS")
    private String truststorePath;

    @Parameter
    @Optional
    @Password
    @DisplayName("TLS Truststore Password")
    @Placement(order = 2, tab = "TLS")
    private String truststorePassword;

    @Parameter
    @Optional
    @DisplayName("TLS Keystore Path")
    @Summary("Path to the JKS keystore file for mutual TLS")
    @Placement(order = 3, tab = "TLS")
    private String keystorePath;

    @Parameter
    @Optional
    @Password
    @DisplayName("TLS Keystore Password")
    @Placement(order = 4, tab = "TLS")
    private String keystorePassword;

    // ── Micro Service (Discovery) ───────────────────────────────────────────

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Enable Micro Service")
    @Summary("Register as a NATS Micro service for discoverability via 'nats micro list'")
    @Placement(order = 1, tab = "Micro Service")
    private boolean microServiceEnabled;

    @Parameter
    @Optional(defaultValue = "nats-mule-connector")
    @DisplayName("Service Name")
    @Summary("Name of the NATS Micro service (visible in 'nats micro list')")
    @Placement(order = 2, tab = "Micro Service")
    private String microServiceName;

    @Parameter
    @Optional(defaultValue = "1.0.0")
    @DisplayName("Service Version")
    @Summary("Version of the NATS Micro service (must be valid semver)")
    @Placement(order = 3, tab = "Micro Service")
    private String microServiceVersion;

    @Parameter
    @Optional(defaultValue = "MuleSoft Mule 4 NATS Connector — Core NATS, JetStream, KV Store, Object Store")
    @DisplayName("Service Description")
    @Summary("Description of the NATS Micro service")
    @Placement(order = 4, tab = "Micro Service")
    private String microServiceDescription;

    // ── CachedConnectionProvider ─────────────────────────────────────────────

    @Override
    public NatsConnection connect() throws ConnectionException {
        try {
            Options.Builder builder = new Options.Builder();

            // Server URL(s)
            for (String s : url.split(",")) {
                builder.server(s.trim());
            }

            if (connectionName != null && !connectionName.isBlank()) {
                builder.connectionName(connectionName);
            }
            builder.maxReconnects(maxReconnects);
            builder.reconnectWait(Duration.ofMillis(reconnectWaitMs));

            // Authentication — only one method should be configured
            if (credentialsFile != null && !credentialsFile.isBlank()) {
                builder.authHandler(Nats.credentials(credentialsFile));
            } else if (nkeySeed != null && !nkeySeed.isBlank()) {
                builder.authHandler(Nats.staticCredentials(null, nkeySeed.toCharArray()));
            } else if (token != null && !token.isBlank()) {
                builder.token(token.toCharArray());
            } else if (username != null && !username.isBlank()) {
                builder.userInfo(username, password);
            }

            // TLS
            SSLContext sslContext = buildSslContext();
            if (sslContext != null) {
                builder.sslContext(sslContext);
            }

            io.nats.client.Connection nc = Nats.connect(builder.build());
            log.info("Connected to NATS server: {} (status: {})", url, nc.getStatus());

            NatsConnection natsConnection = new NatsConnection(nc);

            // Register NATS Micro service for discoverability
            if (microServiceEnabled) {
                try {
                    Service microService = buildMicroService(nc);
                    microService.startService();
                    natsConnection.setMicroService(microService);
                    log.info("NATS Micro service registered: {} v{}", microServiceName, microServiceVersion);
                } catch (Exception e) {
                    log.warn("Failed to register NATS Micro service (connector will still work): {}", e.getMessage());
                }
            }

            return natsConnection;

        } catch (Exception e) {
            throw new ConnectionException("Failed to connect to NATS server: " + url, e);
        }
    }

    @Override
    public void disconnect(NatsConnection connection) {
        try {
            connection.disconnect();
            log.info("Disconnected from NATS server: {}", url);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while disconnecting from NATS", e);
        }
    }

    @Override
    public ConnectionValidationResult validate(NatsConnection connection) {
        if (connection.isConnected()) {
            return ConnectionValidationResult.success();
        }
        return ConnectionValidationResult.failure("NATS connection is not active",
                new ConnectionException("Connection status: " +
                        connection.getConnection().getStatus()));
    }

    // ── Micro Service helper ────────────────────────────────────────────────

    private Service buildMicroService(io.nats.client.Connection nc) {
        // Define endpoint groups for each subsystem
        Group coreGroup = new Group("core");
        Group jetStreamGroup = new Group("jetstream");
        Group kvGroup = new Group("kv");
        Group osGroup = new Group("os");

        // A simple handler that returns service status as JSON
        io.nats.service.ServiceMessageHandler statusHandler = msg ->
                msg.respond(nc, ("{\"status\":\"running\",\"service\":\"" + microServiceName + "\"}").getBytes());

        return Service.builder()
                .connection(nc)
                .name(microServiceName)
                .version(microServiceVersion)
                .description(microServiceDescription)
                .metadata(Map.of(
                        "runtime", "MuleSoft Mule 4",
                        "connector", "nats-connector",
                        "java.version", System.getProperty("java.version", "unknown")
                ))
                // Core NATS endpoints
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(coreGroup)
                        .endpointName("publish")
                        .endpointSubject("publish")
                        .endpointMetadata(Map.of("description", "Publish messages to NATS subjects"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(coreGroup)
                        .endpointName("request-reply")
                        .endpointSubject("request-reply")
                        .endpointMetadata(Map.of("description", "Request-reply messaging"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(coreGroup)
                        .endpointName("subscribe")
                        .endpointSubject("subscribe")
                        .endpointMetadata(Map.of("description", "Subscribe to NATS subjects"))
                        .handler(statusHandler)
                        .build())
                // JetStream endpoints
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(jetStreamGroup)
                        .endpointName("publish")
                        .endpointSubject("publish")
                        .endpointMetadata(Map.of("description", "Publish to JetStream streams"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(jetStreamGroup)
                        .endpointName("subscribe")
                        .endpointSubject("subscribe")
                        .endpointMetadata(Map.of("description", "Subscribe to JetStream consumers"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(jetStreamGroup)
                        .endpointName("management")
                        .endpointSubject("management")
                        .endpointMetadata(Map.of("description", "Stream CRUD, purge, view, get-message"))
                        .handler(statusHandler)
                        .build())
                // Key-Value Store endpoints
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(kvGroup)
                        .endpointName("operations")
                        .endpointSubject("operations")
                        .endpointMetadata(Map.of("description", "KV get, put, update, delete, keys"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(kvGroup)
                        .endpointName("management")
                        .endpointSubject("management")
                        .endpointMetadata(Map.of("description", "KV bucket create, delete, list"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(kvGroup)
                        .endpointName("watch")
                        .endpointSubject("watch")
                        .endpointMetadata(Map.of("description", "Watch KV bucket for changes"))
                        .handler(statusHandler)
                        .build())
                // Object Store endpoints
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(osGroup)
                        .endpointName("operations")
                        .endpointSubject("operations")
                        .endpointMetadata(Map.of("description", "OS get, put, delete, list, update-meta"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(osGroup)
                        .endpointName("management")
                        .endpointSubject("management")
                        .endpointMetadata(Map.of("description", "OS bucket create, delete, list"))
                        .handler(statusHandler)
                        .build())
                .addServiceEndpoint(ServiceEndpoint.builder()
                        .group(osGroup)
                        .endpointName("watch")
                        .endpointSubject("watch")
                        .endpointMetadata(Map.of("description", "Watch OS bucket for changes"))
                        .handler(statusHandler)
                        .build())
                .build();
    }

    // ── TLS helper ───────────────────────────────────────────────────────────

    private SSLContext buildSslContext() throws Exception {
        if (truststorePath == null && keystorePath == null) {
            return null;
        }

        TrustManagerFactory tmf = null;
        if (truststorePath != null) {
            KeyStore trustStore = KeyStore.getInstance("JKS");
            try (FileInputStream fis = new FileInputStream(truststorePath)) {
                trustStore.load(fis, truststorePassword != null ? truststorePassword.toCharArray() : null);
            }
            tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
        }

        KeyManagerFactory kmf = null;
        if (keystorePath != null) {
            KeyStore keyStore = KeyStore.getInstance("JKS");
            try (FileInputStream fis = new FileInputStream(keystorePath)) {
                keyStore.load(fis, keystorePassword != null ? keystorePassword.toCharArray() : null);
            }
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, keystorePassword != null ? keystorePassword.toCharArray() : null);
        }

        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(
                kmf != null ? kmf.getKeyManagers() : null,
                tmf != null ? tmf.getTrustManagers() : null,
                null);
        return sslContext;
    }
}
