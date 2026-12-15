package io.synadia.nats.connector.api;

import java.io.Serializable;
import java.util.Map;

/**
 * Attributes for a NATS message — exposed as {@code attributes} in the Mule message.
 */
public class NatsMessageAttributes implements Serializable {

    private final String subject;
    private final String replyTo;
    private final Map<String, String> headers;
    private final boolean jetStream;
    private final String stream;
    private final long streamSequence;
    private final long consumerSequence;

    public NatsMessageAttributes(String subject, String replyTo, Map<String, String> headers,
                                  boolean jetStream, String stream,
                                  long streamSequence, long consumerSequence) {
        this.subject = subject;
        this.replyTo = replyTo;
        this.headers = headers;
        this.jetStream = jetStream;
        this.stream = stream;
        this.streamSequence = streamSequence;
        this.consumerSequence = consumerSequence;
    }

    public String getSubject() { return subject; }
    public String getReplyTo() { return replyTo; }
    public Map<String, String> getHeaders() { return headers; }
    public boolean isJetStream() { return jetStream; }
    public String getStream() { return stream; }
    public long getStreamSequence() { return streamSequence; }
    public long getConsumerSequence() { return consumerSequence; }

    public static NatsMessageAttributes fromCoreMessage(io.nats.client.Message msg) {
        return new NatsMessageAttributes(
                msg.getSubject(),
                msg.getReplyTo(),
                extractHeaders(msg),
                false, null, 0, 0);
    }

    public static NatsMessageAttributes fromJetStreamMessage(io.nats.client.Message msg) {
        var meta = msg.metaData();
        return new NatsMessageAttributes(
                msg.getSubject(),
                msg.getReplyTo(),
                extractHeaders(msg),
                true,
                meta != null ? meta.getStream() : null,
                meta != null ? meta.streamSequence() : 0,
                meta != null ? meta.consumerSequence() : 0);
    }

    private static Map<String, String> extractHeaders(io.nats.client.Message msg) {
        if (msg.getHeaders() == null || msg.getHeaders().isEmpty()) {
            return Map.of();
        }
        var map = new java.util.HashMap<String, String>();
        for (String key : msg.getHeaders().keySet()) {
            var values = msg.getHeaders().get(key);
            if (values != null && !values.isEmpty()) {
                map.put(key, values.get(0));
            }
        }
        return map;
    }
}
