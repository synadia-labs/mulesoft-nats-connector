package io.synadia.nats.connector.operations;

import io.nats.client.api.ObjectInfo;
import io.nats.client.api.ObjectStoreConfiguration;
import io.nats.client.api.ObjectStoreStatus;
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
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * NATS Object Store operations.
 */
public class NatsObjectStoreOperations {

    private static final Logger log = LoggerFactory.getLogger(NatsObjectStoreOperations.class);

    /**
     * Gets an object from an Object Store bucket.
     */
    @DisplayName("Object Store Get")
    @Alias("os-get")
    @MediaType("application/octet-stream")
    public InputStream osGet(@Connection NatsConnection connection,
                             @DisplayName("Bucket") String bucket,
                             @DisplayName("Object Name") String name) throws Exception {

        var os = connection.getConnection().objectStore(bucket);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        os.get(name, out);

        byte[] data = out.toByteArray();
        log.debug("OS get '{}' from bucket '{}' — {} bytes", name, bucket, data.length);
        return new ByteArrayInputStream(data);
    }

    /**
     * Puts an object into an Object Store bucket. Returns object name.
     */
    @DisplayName("Object Store Put")
    @Alias("os-put")
    @MediaType("text/plain")
    public String osPut(@Connection NatsConnection connection,
                        @DisplayName("Bucket") String bucket,
                        @DisplayName("Object Name") String name,
                        @Content @DisplayName("Data") InputStream data) throws Exception {

        var os = connection.getConnection().objectStore(bucket);
        byte[] bytes = data != null ? data.readAllBytes() : new byte[0];
        ObjectInfo info = os.put(name, new ByteArrayInputStream(bytes));

        log.debug("OS put '{}' into bucket '{}' — {} bytes, {} chunks", name, bucket, info.getSize(), info.getChunks());
        return info.getObjectName();
    }

    /**
     * Deletes an object from an Object Store bucket.
     */
    @DisplayName("Object Store Delete")
    @Alias("os-delete")
    public void osDelete(@Connection NatsConnection connection,
                         @DisplayName("Bucket") String bucket,
                         @DisplayName("Object Name") String name) throws Exception {

        var os = connection.getConnection().objectStore(bucket);
        os.delete(name);

        log.debug("OS delete '{}' from bucket '{}'", name, bucket);
    }

    /**
     * Updates the metadata (description, name) of an existing object without re-uploading data.
     * Equivalent to "nats object edit".
     */
    @DisplayName("Object Store Update Meta")
    @Alias("os-update-meta")
    @MediaType("text/plain")
    public String osUpdateMeta(@Connection NatsConnection connection,
                               @DisplayName("Bucket") String bucket,
                               @DisplayName("Object Name") String name,
                               @Optional @DisplayName("New Name")
                               @Summary("Rename the object (leave empty to keep current name)") String newName,
                               @Optional @DisplayName("Description")
                               @Summary("New description for the object") String description) throws Exception {

        var os = connection.getConnection().objectStore(bucket);

        io.nats.client.api.ObjectMeta.Builder builder = io.nats.client.api.ObjectMeta.builder(
                newName != null && !newName.isBlank() ? newName : name);

        if (description != null) {
            builder.description(description);
        }

        io.nats.client.api.ObjectInfo info = os.updateMeta(name, builder.build());

        log.debug("OS update meta '{}' in bucket '{}' — new name: '{}', description: '{}'",
                name, bucket, info.getObjectName(), info.getDescription());
        return String.format("object=%s, description=%s, size=%d",
                info.getObjectName(),
                info.getDescription() != null ? info.getDescription() : "",
                info.getSize());
    }

    /**
     * Lists all object names in an Object Store bucket.
     */
    @DisplayName("Object Store List")
    @Alias("os-list")
    public List<String> osList(@Connection NatsConnection connection,
                               @DisplayName("Bucket") String bucket) throws Exception {

        var os = connection.getConnection().objectStore(bucket);
        List<ObjectInfo> objects = os.getList();

        List<String> result = new ArrayList<>();
        for (ObjectInfo info : objects) {
            if (!info.isDeleted()) {
                result.add(info.getObjectName());
            }
        }

        log.debug("OS list from bucket '{}' — {} objects", bucket, result.size());
        return result;
    }

    /**
     * Creates an Object Store bucket. Returns the bucket name.
     */
    @DisplayName("Object Store Create Bucket")
    @Alias("os-create-bucket")
    @MediaType("text/plain")
    public String osCreateBucket(
            @Connection NatsConnection connection,
            @DisplayName("Bucket Name") String bucket,
            @Optional(defaultValue = "-1")
            @DisplayName("Max Bucket Size (bytes)")
            @Summary("Maximum total size of the bucket in bytes (-1 for unlimited)") long maxBucketSize) throws Exception {

        var osm = connection.getConnection().objectStoreManagement();

        ObjectStoreConfiguration.Builder builder = ObjectStoreConfiguration.builder()
                .name(bucket);

        if (maxBucketSize > 0) {
            builder.maxBucketSize(maxBucketSize);
        }

        ObjectStoreStatus status = osm.create(builder.build());

        log.debug("OS bucket '{}' created/verified", bucket);
        return status.getBucketName();
    }

    /**
     * Lists all Object Store bucket names.
     */
    @DisplayName("Object Store List Buckets")
    @Alias("os-list-buckets")
    public List<String> osListBuckets(@Connection NatsConnection connection) throws Exception {

        var osm = connection.getConnection().objectStoreManagement();
        List<String> names = osm.getBucketNames();

        log.debug("OS list buckets — {} buckets", names.size());
        return new ArrayList<>(names);
    }

    /**
     * Deletes an Object Store bucket.
     */
    @DisplayName("Object Store Delete Bucket")
    @Alias("os-delete-bucket")
    public void osDeleteBucket(@Connection NatsConnection connection,
                               @DisplayName("Bucket Name") String bucket) throws Exception {

        var osm = connection.getConnection().objectStoreManagement();
        osm.delete(bucket);

        log.info("OS bucket '{}' deleted", bucket);
    }
}
