package io.synadia.nats.connector.api;

import java.io.Serializable;

/**
 * Attributes for a NATS Key-Value watch event — exposed as {@code attributes} in the Mule message.
 */
public class NatsKvWatchAttributes implements Serializable {

    private final String bucket;
    private final String key;
    private final String operation;
    private final long revision;
    private final String created;

    public NatsKvWatchAttributes(String bucket, String key, String operation, long revision, String created) {
        this.bucket = bucket;
        this.key = key;
        this.operation = operation;
        this.revision = revision;
        this.created = created;
    }

    public String getBucket() { return bucket; }
    public String getKey() { return key; }
    public String getOperation() { return operation; }
    public long getRevision() { return revision; }
    public String getCreated() { return created; }
}
