package io.synadia.nats.connector.operations;

import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.extension.api.annotation.Alias;
import org.mule.runtime.extension.api.annotation.param.Connection;
import org.mule.runtime.extension.api.annotation.param.Content;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.util.Map;

/**
 * NATS Reply operation — sends a response to a request/reply exchange.
 */
public class NatsReplyOperations {

    private static final Logger log = LoggerFactory.getLogger(NatsReplyOperations.class);

    /**
     * Sends a reply to a NATS request by publishing to the replyTo subject
     * from the incoming message attributes. Use this after a Subscribe listener
     * to implement the responder side of request/reply.
     */
    @DisplayName("Send Reply")
    @Alias("send-reply")
    public void sendReply(@Connection NatsConnection connection,
                          @DisplayName("Reply To") @Summary("The replyTo subject from the incoming request (use attributes.replyTo)") String replyTo,
                          @Content @DisplayName("Payload") InputStream payload,
                          @Optional @DisplayName("Headers") Map<String, String> headers) throws Exception {

        if (replyTo == null || replyTo.isBlank()) {
            log.warn("Reply skipped — no replyTo subject provided");
            return;
        }

        byte[] data = payload != null ? payload.readAllBytes() : new byte[0];

        NatsMessage.Builder builder = NatsMessage.builder()
                .subject(replyTo)
                .data(data);

        if (headers != null && !headers.isEmpty()) {
            Headers natsHeaders = new Headers();
            headers.forEach(natsHeaders::add);
            builder.headers(natsHeaders);
        }

        connection.getConnection().publish(builder.build());
        log.debug("Replied to '{}' ({} bytes)", replyTo, data.length);
    }
}
