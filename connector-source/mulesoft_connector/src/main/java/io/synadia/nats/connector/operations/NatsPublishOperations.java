package io.synadia.nats.connector.operations;

import io.nats.client.Message;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import io.synadia.nats.connector.NatsConfiguration;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.extension.api.annotation.Alias;
import org.mule.runtime.extension.api.annotation.param.Config;
import org.mule.runtime.extension.api.annotation.param.Connection;
import org.mule.runtime.extension.api.annotation.param.Content;
import org.mule.runtime.extension.api.annotation.param.MediaType;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.time.Duration;
import java.util.Map;

/**
 * Core NATS operations: publish and request/reply.
 */
public class NatsPublishOperations {

    private static final Logger log = LoggerFactory.getLogger(NatsPublishOperations.class);

    /**
     * Publishes a message to a NATS subject (fire-and-forget).
     */
    @DisplayName("Publish")
    @Alias("publish")
    public void publish(@Connection NatsConnection connection,
                        @DisplayName("Subject") String subject,
                        @Content @DisplayName("Payload") InputStream payload,
                        @Optional @DisplayName("Headers") Map<String, String> headers) throws Exception {

        byte[] data = payload != null ? payload.readAllBytes() : new byte[0];

        NatsMessage.Builder builder = NatsMessage.builder()
                .subject(subject)
                .data(data);

        if (headers != null && !headers.isEmpty()) {
            builder.headers(toNatsHeaders(headers));
        }

        connection.getConnection().publish(builder.build());
        log.debug("Published to '{}' ({} bytes)", subject, data.length);
    }

    /**
     * Sends a request to a NATS subject and waits for a reply.
     */
    @DisplayName("Request")
    @Alias("request")
    @MediaType("application/octet-stream")
    public InputStream request(@Connection NatsConnection connection,
                               @Config NatsConfiguration config,
                               @DisplayName("Subject") String subject,
                               @Content @DisplayName("Payload") InputStream payload,
                               @Optional @DisplayName("Headers") Map<String, String> headers,
                               @Optional @DisplayName("Timeout (ms)")
                               @Summary("Timeout in ms; defaults to the global default timeout") Long timeoutMs)
            throws Exception {

        long timeout = timeoutMs != null ? timeoutMs : config.getDefaultTimeoutMs();
        byte[] data = payload != null ? payload.readAllBytes() : new byte[0];

        NatsMessage.Builder builder = NatsMessage.builder()
                .subject(subject)
                .data(data);

        if (headers != null && !headers.isEmpty()) {
            builder.headers(toNatsHeaders(headers));
        }

        Message reply = connection.getConnection().request(builder.build(), Duration.ofMillis(timeout));

        if (reply == null) {
            log.warn("Request to '{}' timed out after {} ms", subject, timeout);
            return null;
        }

        log.debug("Request to '{}' got reply ({} bytes)", subject, reply.getData().length);
        return new ByteArrayInputStream(reply.getData());
    }

    static Headers toNatsHeaders(Map<String, String> headers) {
        Headers natsHeaders = new Headers();
        headers.forEach(natsHeaders::add);
        return natsHeaders;
    }
}
