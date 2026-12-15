package io.synadia.nats.connector.sources;

import io.nats.client.Dispatcher;
import io.synadia.nats.connector.api.NatsMessageAttributes;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.api.connection.ConnectionProvider;
import org.mule.runtime.extension.api.annotation.Alias;
import org.mule.runtime.extension.api.annotation.param.Connection;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.mule.runtime.extension.api.runtime.operation.Result;
import org.mule.runtime.extension.api.runtime.source.Source;
import org.mule.runtime.extension.api.runtime.source.SourceCallback;
import org.mule.runtime.extension.api.annotation.param.MediaType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.InputStream;

/**
 * Message source that subscribes to a Core NATS subject.
 *
 * Usage in a Mule flow:
 * <pre>
 *   &lt;nats:subscribe-listener config-ref="NATS_Config" subject="orders.&gt;"/&gt;
 * </pre>
 */
@Alias("subscribe-listener")
@DisplayName("Subscribe")
@MediaType(MediaType.APPLICATION_OCTET_STREAM)
public class NatsSubscribeSource extends Source<InputStream, NatsMessageAttributes> {

    private static final Logger log = LoggerFactory.getLogger(NatsSubscribeSource.class);

    @org.mule.runtime.extension.api.annotation.param.Connection
    private ConnectionProvider<NatsConnection> connectionProvider;

    @Parameter
    @DisplayName("Subject")
    @Summary("NATS subject to subscribe to (supports wildcards: *, >)")
    private String subject;

    @Parameter
    @Optional
    @DisplayName("Queue Group")
    @Summary("Optional queue group name for load-balanced consumption")
    private String queueGroup;

    private NatsConnection connection;
    private Dispatcher dispatcher;

    @Override
    public void onStart(SourceCallback<InputStream, NatsMessageAttributes> sourceCallback) {
        try {
            connection = connectionProvider.connect();
        } catch (Exception e) {
            throw new RuntimeException("Failed to connect to NATS for subscription", e);
        }

        dispatcher = connection.getConnection().createDispatcher(msg -> {
            try {
                NatsMessageAttributes attributes = NatsMessageAttributes.fromCoreMessage(msg);

                Result<InputStream, NatsMessageAttributes> result = Result.<InputStream, NatsMessageAttributes>builder()
                        .output(new ByteArrayInputStream(msg.getData() != null ? msg.getData() : new byte[0]))
                        .attributes(attributes)
                        .build();

                sourceCallback.handle(result);

            } catch (Exception e) {
                log.error("Error processing message from subject '{}'", msg.getSubject(), e);
            }
        });

        if (queueGroup != null && !queueGroup.isBlank()) {
            dispatcher.subscribe(subject, queueGroup);
            log.info("Subscribed to '{}' (queue group: '{}')", subject, queueGroup);
        } else {
            dispatcher.subscribe(subject);
            log.info("Subscribed to '{}'", subject);
        }
    }

    @Override
    public void onStop() {
        if (dispatcher != null && dispatcher.isActive()) {
            dispatcher.unsubscribe(subject);
            log.info("Unsubscribed from '{}'", subject);
        }
        if (connection != null) {
            connectionProvider.disconnect(connection);
        }
    }
}
