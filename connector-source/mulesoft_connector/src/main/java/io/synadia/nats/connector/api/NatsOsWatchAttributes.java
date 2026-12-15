package io.synadia.nats.connector.api;

import java.io.Serializable;

/**
 * Attributes for a NATS Object Store watch event — exposed as {@code attributes} in the Mule message.
 */
public class NatsOsWatchAttributes implements Serializable {

    private final String bucket;
    private final String objectName;
    private final long size;
    private final long chunks;
    private final boolean deleted;
    private final String modified;

    public NatsOsWatchAttributes(String bucket, String objectName, long size, long chunks, boolean deleted, String modified) {
        this.bucket = bucket;
        this.objectName = objectName;
        this.size = size;
        this.chunks = chunks;
        this.deleted = deleted;
        this.modified = modified;
    }

    public String getBucket() { return bucket; }
    public String getObjectName() { return objectName; }
    public long getSize() { return size; }
    public long getChunks() { return chunks; }
    public boolean isDeleted() { return deleted; }
    public String getModified() { return modified; }
}
