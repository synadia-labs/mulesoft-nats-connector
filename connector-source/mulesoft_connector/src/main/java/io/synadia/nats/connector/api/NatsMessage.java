package io.synadia.nats.connector.api;

import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;

import java.io.Serializable;
import java.util.Map;

/**
 * Represents a NATS message with subject, payload, and optional headers.
 */
public class NatsMessage implements Serializable {

    private String subject;
    private byte[] data;
    private Map<String, String> headers;
    private String replyTo;

    public NatsMessage() {}

    public NatsMessage(String subject, byte[] data, Map<String, String> headers, String replyTo) {
        this.subject = subject;
        this.data = data;
        this.headers = headers;
        this.replyTo = replyTo;
    }

    public String getSubject() { return subject; }
    public void setSubject(String subject) { this.subject = subject; }

    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }

    public Map<String, String> getHeaders() { return headers; }
    public void setHeaders(Map<String, String> headers) { this.headers = headers; }

    public String getReplyTo() { return replyTo; }
    public void setReplyTo(String replyTo) { this.replyTo = replyTo; }
}
