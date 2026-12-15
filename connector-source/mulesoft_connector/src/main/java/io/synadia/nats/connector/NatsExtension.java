package io.synadia.nats.connector;

import io.synadia.nats.connector.connection.NatsConnectionProvider;
import io.synadia.nats.connector.operations.NatsJetStreamOperations;
import io.synadia.nats.connector.operations.NatsKeyValueOperations;
import io.synadia.nats.connector.operations.NatsObjectStoreOperations;
import io.synadia.nats.connector.operations.NatsPublishOperations;
import org.mule.runtime.extension.api.annotation.Configurations;
import org.mule.runtime.extension.api.annotation.Extension;
import org.mule.runtime.extension.api.annotation.dsl.xml.Xml;
import org.mule.sdk.api.annotation.JavaVersionSupport;

import static org.mule.sdk.api.meta.JavaVersion.JAVA_17;
import static org.mule.sdk.api.meta.JavaVersion.JAVA_21;

/**
 * NATS Connector extension for MuleSoft Mule 4.
 *
 * Provides connectivity to NATS servers with support for:
 * - Core NATS publish, request/reply
 * - JetStream publish and consume
 * - Key-Value Store operations
 * - Object Store operations
 * - Inbound message sources (listeners) for Core NATS and JetStream
 */
@Xml(prefix = "nats")
@Extension(name = "NATS")
@JavaVersionSupport({JAVA_17, JAVA_21})
@Configurations(NatsConfiguration.class)
public class NatsExtension {
}
