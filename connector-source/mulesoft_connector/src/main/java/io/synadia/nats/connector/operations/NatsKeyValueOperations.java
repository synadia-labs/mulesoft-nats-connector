package io.synadia.nats.connector.operations;

import io.nats.client.KeyValueManagement;
import io.nats.client.api.KeyValueConfiguration;
import io.nats.client.api.KeyValueEntry;
import io.nats.client.api.KeyValueStatus;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.extension.api.annotation.Alias;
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
import java.util.ArrayList;
import java.util.List;

/**
 * NATS Key-Value Store operations.
 */
public class NatsKeyValueOperations {

    private static final Logger log = LoggerFactory.getLogger(NatsKeyValueOperations.class);

    /**
     * Gets a value from a Key-Value bucket.
     */
    @DisplayName("KV Get")
    @Alias("kv-get")
    @MediaType("application/octet-stream")
    public InputStream kvGet(@Connection NatsConnection connection,
                             @DisplayName("Bucket") String bucket,
                             @DisplayName("Key") String key) throws Exception {

        var kv = connection.getConnection().keyValue(bucket);
        KeyValueEntry entry = kv.get(key);

        if (entry == null) {
            log.debug("KV get '{}' from bucket '{}' — not found", key, bucket);
            return null;
        }

        log.debug("KV get '{}' from bucket '{}' — {} bytes, revision {}", key, bucket,
                entry.getValue().length, entry.getRevision());
        return new ByteArrayInputStream(entry.getValue());
    }

    /**
     * Puts a value into a Key-Value bucket. Returns the revision number.
     */
    @DisplayName("KV Put")
    @Alias("kv-put")
    public long kvPut(@Connection NatsConnection connection,
                      @DisplayName("Bucket") String bucket,
                      @DisplayName("Key") String key,
                      @Content @DisplayName("Value") InputStream value) throws Exception {

        var kv = connection.getConnection().keyValue(bucket);
        byte[] data = value != null ? value.readAllBytes() : new byte[0];
        long revision = kv.put(key, data);

        log.debug("KV put '{}' into bucket '{}' — revision {}", key, bucket, revision);
        return revision;
    }

    /**
     * Updates a value in a Key-Value bucket only if the revision matches (CAS - Compare And Swap).
     * This is the equivalent of "nats kv edit" — it prevents overwriting concurrent changes.
     * Returns the new revision number.
     */
    @DisplayName("KV Update")
    @Alias("kv-update")
    public long kvUpdate(@Connection NatsConnection connection,
                         @DisplayName("Bucket") String bucket,
                         @DisplayName("Key") String key,
                         @Content @DisplayName("Value") InputStream value,
                         @DisplayName("Expected Revision")
                         @Summary("The revision number you expect the key to be at. Update fails if it has changed.") long expectedRevision) throws Exception {

        var kv = connection.getConnection().keyValue(bucket);
        byte[] data = value != null ? value.readAllBytes() : new byte[0];
        long newRevision = kv.update(key, data, expectedRevision);

        log.debug("KV update '{}' in bucket '{}' — expected rev {}, new rev {}", key, bucket, expectedRevision, newRevision);
        return newRevision;
    }

    /**
     * Deletes a key from a Key-Value bucket.
     */
    @DisplayName("KV Delete")
    @Alias("kv-delete")
    @MediaType("text/plain")
    public String kvDelete(@Connection NatsConnection connection,
                         @DisplayName("Bucket") String bucket,
                         @DisplayName("Key") String key,
                         @Optional(defaultValue = "true") @DisplayName("Purge")
                         @Summary("Purge the key completely (true) or soft-delete with a marker (false)") boolean purge) throws Exception {

        log.info("KV delete called — bucket='{}', key='{}', purge={}", bucket, key, purge);

        var kv = connection.getConnection().keyValue(bucket);

        // Verify key exists before delete
        KeyValueEntry before = kv.get(key);
        log.info("KV key '{}' before delete — exists={}, operation={}", key,
                before != null, before != null ? before.getOperation() : "N/A");

        if (purge) {
            kv.purge(key);
            log.info("KV purge('{}') completed, now calling purgeDeletes()", key);
            kv.purgeDeletes();
            log.info("KV purgeDeletes() completed for bucket '{}'", bucket);
        } else {
            kv.delete(key);
            log.info("KV soft-delete('{}') completed", key);
        }

        // Verify key is gone after delete
        KeyValueEntry after = kv.get(key);
        log.info("KV key '{}' after delete — exists={}, operation={}", key,
                after != null, after != null ? after.getOperation() : "N/A");

        // Also check keys list
        List<String> remainingKeys = kv.keys();
        log.info("KV remaining keys in bucket '{}': {}", bucket, remainingKeys);

        String status = String.format("key=%s, purge=%s, existsAfter=%s, remainingKeys=%s",
                key, purge, after != null, remainingKeys);
        return status;
    }

    /**
     * Lists all keys in a Key-Value bucket.
     */
    @DisplayName("KV Keys")
    @Alias("kv-keys")
    public List<String> kvKeys(@Connection NatsConnection connection,
                               @DisplayName("Bucket") String bucket) throws Exception {

        var kv = connection.getConnection().keyValue(bucket);
        List<String> keys = kv.keys();

        log.debug("KV keys from bucket '{}' — {} keys", bucket, keys.size());
        return new ArrayList<>(keys);
    }

    /**
     * Creates a Key-Value bucket. Returns bucket name.
     */
    @DisplayName("KV Create Bucket")
    @Alias("kv-create-bucket")
    @MediaType("text/plain")
    public String kvCreateBucket(
            @Connection NatsConnection connection,
            @DisplayName("Bucket Name") String bucket,
            @Optional(defaultValue = "-1")
            @DisplayName("Max History Per Key")
            @Summary("Maximum number of history entries per key (-1 for server default)") int maxHistoryPerKey,
            @Optional(defaultValue = "-1")
            @DisplayName("Max Bucket Size (bytes)")
            @Summary("Maximum total size of the bucket in bytes (-1 for unlimited)") long maxBucketSize,
            @Optional(defaultValue = "0")
            @DisplayName("TTL (seconds)")
            @Summary("Time-to-live for entries in seconds (0 for no expiry)") long ttlSeconds) throws Exception {

        KeyValueManagement kvm = connection.keyValueManagement();

        KeyValueConfiguration.Builder builder = KeyValueConfiguration.builder()
                .name(bucket);

        if (maxHistoryPerKey > 0) {
            builder.maxHistoryPerKey(maxHistoryPerKey);
        }
        if (maxBucketSize > 0) {
            builder.maxBucketSize(maxBucketSize);
        }
        if (ttlSeconds > 0) {
            builder.ttl(java.time.Duration.ofSeconds(ttlSeconds));
        }

        KeyValueStatus status = kvm.create(builder.build());

        log.debug("KV bucket '{}' created/verified", bucket);
        return status.getBucketName();
    }

    /**
     * Lists all Key-Value bucket names.
     */
    @DisplayName("KV List Buckets")
    @Alias("kv-list-buckets")
    public List<String> kvListBuckets(@Connection NatsConnection connection) throws Exception {

        KeyValueManagement kvm = connection.keyValueManagement();
        List<String> names = kvm.getBucketNames();

        log.debug("KV list buckets — {} buckets", names.size());
        return new ArrayList<>(names);
    }

    /**
     * Deletes a Key-Value bucket.
     */
    @DisplayName("KV Delete Bucket")
    @Alias("kv-delete-bucket")
    public void kvDeleteBucket(@Connection NatsConnection connection,
                               @DisplayName("Bucket Name") String bucket) throws Exception {

        KeyValueManagement kvm = connection.keyValueManagement();
        kvm.delete(bucket);

        log.info("KV bucket '{}' deleted", bucket);
    }
}
