package io.synadia.nats.connector.sources;

import io.nats.client.JetStream;
import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import io.nats.client.PullSubscribeOptions;
import io.nats.client.api.ConsumerConfiguration;
import io.synadia.nats.connector.api.NatsMessageAttributes;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.api.connection.ConnectionProvider;
import org.mule.runtime.extension.api.annotation.Alias;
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
import java.time.Duration;
import java.util.List;

/**
 * Message source that consumes from a JetStream consumer (pull-based).
 *
 * Usage in a Mule flow:
 * <pre>
 *   &lt;nats:jetstream-listener config-ref="NATS_Config"
 *       stream="ORDERS" subject="orders.&gt;"
 *       durable-name="mule-consumer" batch-size="10"/&gt;
 * </pre>
 */
@Alias("jetstream-listener")
@DisplayName("JetStream Subscribe")
@MediaType(MediaType.APPLICATION_OCTET_STREAM)
public class NatsJetStreamSubscribeSource extends Source<InputStream, NatsMessageAttributes> {

    private static final Logger log = LoggerFactory.getLogger(NatsJetStreamSubscribeSource.class);

    @org.mule.runtime.extension.api.annotation.param.Connection
    private ConnectionProvider<NatsConnection> connectionProvider;

    @Parameter
    @DisplayName("Stream")
    @Summary("Name of the JetStream stream to consume from")
    private String stream;

    @Parameter
    @DisplayName("Subject")
    @Summary("Subject filter for the consumer (supports wildcards)")
    private String subject;

    @Parameter
    @Optional
    @DisplayName("Durable Name")
    @Summary("Durable consumer name — messages are tracked across restarts")
    private String durableName;

    @Parameter
    @Optional(defaultValue = "10")
    @DisplayName("Batch Size")
    @Summary("Number of messages to fetch per pull request")
    private int batchSize;

    @Parameter
    @Optional(defaultValue = "5000")
    @DisplayName("Poll Interval (ms)")
    @Summary("Time in milliseconds to wait for messages in each poll cycle")
    private long pollIntervalMs;

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Auto Ack")
    @Summary("Automatically acknowledge messages after successful processing")
    private boolean autoAck;

    private NatsConnection connection;
    private JetStreamSubscription subscription;
    private volatile boolean running;
    private Thread pollingThread;

    @Override
    public void onStart(SourceCallback<InputStream, NatsMessageAttributes> sourceCallback) {
        try {
            connection = connectionProvider.connect();
        } catch (Exception e) {
            throw new RuntimeException("Failed to connect to NATS for JetStream subscription", e);
        }

        JetStream js;
        try {
            js = connection.jetStream();
        } catch (Exception e) {
            throw new RuntimeException("Failed to create JetStream context", e);
        }

        ConsumerConfiguration.Builder ccBuilder = ConsumerConfiguration.builder()
                .filterSubject(subject);

        if (durableName != null && !durableName.isBlank()) {
            ccBuilder.durable(durableName);
        }

        PullSubscribeOptions pullOptions = PullSubscribeOptions.builder()
                .stream(stream)
                .configuration(ccBuilder.build())
                .build();

        try {
            subscription = js.subscribe(subject, pullOptions);
        } catch (Exception e) {
            throw new RuntimeException("Failed to subscribe to JetStream", e);
        }
        running = true;

        log.info("JetStream consumer started — stream: '{}', subject: '{}', durable: '{}'",
                stream, subject, durableName != null ? durableName : "<ephemeral>");

        pollingThread = new Thread(() -> pollLoop(sourceCallback), "nats-js-poll-" + stream);
        pollingThread.setDaemon(true);
        pollingThread.start();
    }

    private void pollLoop(SourceCallback<InputStream, NatsMessageAttributes> sourceCallback) {
        while (running) {
            try {
                List<Message> messages = subscription.fetch(batchSize, Duration.ofMillis(pollIntervalMs));

                for (Message msg : messages) {
                    if (!running) break;

                    try {
                        NatsMessageAttributes attributes = NatsMessageAttributes.fromJetStreamMessage(msg);

                        Result<InputStream, NatsMessageAttributes> result =
                                Result.<InputStream, NatsMessageAttributes>builder()
                                        .output(new ByteArrayInputStream(
                                                msg.getData() != null ? msg.getData() : new byte[0]))
                                        .attributes(attributes)
                                        .build();

                        sourceCallback.handle(result);

                        if (autoAck) {
                            msg.ack();
                        }

                    } catch (Exception e) {
                        log.error("Error processing JetStream message from '{}' seq {}",
                                msg.getSubject(),
                                msg.metaData() != null ? msg.metaData().streamSequence() : "?", e);
                        // message processing error logged above
                    }
                }

            } catch (Exception e) {
                if (running) {
                    log.error("Error fetching from JetStream consumer", e);
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
    }

    @Override
    public void onStop() {
        running = false;

        if (pollingThread != null) {
            pollingThread.interrupt();
        }

        if (subscription != null && subscription.isActive()) {
            subscription.unsubscribe();
            log.info("JetStream consumer stopped — stream: '{}', subject: '{}'", stream, subject);
        }

        if (connection != null) {
            connectionProvider.disconnect(connection);
        }
    }
}
