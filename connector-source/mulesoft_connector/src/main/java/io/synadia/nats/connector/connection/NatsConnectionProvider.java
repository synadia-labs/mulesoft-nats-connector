package io.synadia.nats.connector.connection;

import io.nats.client.AuthHandler;
import io.nats.client.Nats;
import io.nats.client.Options;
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
            return new NatsConnection(nc);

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
