# NATS MuleSoft Connector — Architecture Document

## 1. Introduction

The Synadia NATS Connector is a MuleSoft Mule 4 custom extension that enables Mule applications to interact with NATS messaging infrastructure. It provides a bridge between MuleSoft's integration platform and the four core NATS APIs: Core NATS, JetStream, Key-Value Store, and Object Store.

This document describes the connector's internal architecture, how it maps to the NATS Java client (jnats) APIs, and the design decisions behind the implementation.

## 2. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Mule 4 Runtime                               │
│                                                                     │
│  ┌──────────────┐    ┌──────────────┐    ┌───────────────────────┐  │
│  │  Mule Flow   │    │  Mule Flow   │    │      Mule Flow        │  │
│  │  (HTTP →     │    │  (Listener → │    │  (Scheduler →         │  │
│  │   Publish)   │    │   Process)   │    │   KV Operations)      │  │
│  └──────┬───────┘    └──────┬───────┘    └───────────┬───────────┘  │
│         │                   │                        │              │
│  ═══════╪═══════════════════╪════════════════════════╪══════════    │
│         │          NATS Connector Extension          │              │
│  ═══════╪═══════════════════╪════════════════════════╪══════════    │
│         │                   │                        │              │
│  ┌──────▼───────────────────▼────────────────────────▼───────────┐  │
│  │                    NatsExtension                               │  │
│  │                    (XML prefix: nats)                          │  │
│  │                                                                │  │
│  │  ┌─────────────────────────────────────────────────────────┐   │  │
│  │  │               NatsConfiguration                         │   │  │
│  │  │  - Default timeout                                      │   │  │
│  │  │  - References: ConnectionProvider, Operations, Sources  │   │  │
│  │  └────────────────────────┬────────────────────────────────┘   │  │
│  │                           │                                    │  │
│  │  ┌────────────────────────▼────────────────────────────────┐   │  │
│  │  │            NatsConnectionProvider                       │   │  │
│  │  │  - Server URL(s), reconnect settings                    │   │  │
│  │  │  - Auth: user/pass, token, NKey, .creds, none           │   │  │
│  │  │  - TLS: truststore, keystore (JKS)                      │   │  │
│  │  │  - Micro Service: name, version, description            │   │  │
│  │  │  - Implements CachedConnectionProvider                   │   │  │
│  │  └────────────────────────┬────────────────────────────────┘   │  │
│  │                           │                                    │  │
│  │  ┌────────────────────────▼────────────────────────────────┐   │  │
│  │  │               NatsConnection (wrapper)                  │   │  │
│  │  │  - getConnection() → io.nats.client.Connection          │   │  │
│  │  │  - jetStream() → JetStream                              │   │  │
│  │  │  - jetStreamManagement() → JetStreamManagement          │   │  │
│  │  │  - keyValueManagement() → KeyValueManagement            │   │  │
│  │  │  - getMicroService() → io.nats.service.Service          │   │  │
│  │  └────────────────────────┬────────────────────────────────┘   │  │
│  │                           │                                    │  │
│  │         ┌─────────────────┼─────────────────┐                  │  │
│  │         ▼                 ▼                 ▼                  │  │
│  │  ┌─────────────┐  ┌─────────────┐   ┌─────────────┐           │  │
│  │  │ Operations  │  │  Sources    │   │  API Models  │           │  │
│  │  │ (5 classes) │  │ (4 classes) │   │ (8 classes)  │           │  │
│  │  └─────────────┘  └─────────────┘   └─────────────┘           │  │
│  └────────────────────────────────────────────────────────────────┘  │
│         │                   │                                       │
└─────────┼───────────────────┼───────────────────────────────────────┘
          │                   │
          ▼                   ▼
┌──────────────────────────────────────────────────────┐
│                 jnats 2.26.4                         │
│  io.nats.client.Connection                           │
│  io.nats.client.JetStream / JetStreamManagement      │
│  io.nats.client.KeyValue / KeyValueManagement         │
│  io.nats.client.ObjectStore / ObjectStoreManagement   │
│  io.nats.service.Service (Micro API)                  │
└──────────────────────┬───────────────────────────────┘
                       │ TCP / TLS
                       ▼
              ┌─────────────────┐
              │   NATS Server   │
              │   (nats-server)  │
              └─────────────────┘
```

## 3. Package Structure

```
io.synadia.nats.connector
├── NatsExtension.java                          Extension entry point
├── NatsConfiguration.java                      Global config + wiring
│
├── connection/
│   ├── NatsConnectionProvider.java             Connection lifecycle (auth, TLS, reconnect)
│   └── NatsConnection.java                     Connection wrapper (facade over jnats)
│
├── operations/
│   ├── NatsPublishOperations.java              Core NATS: publish, request
│   ├── NatsReplyOperations.java                Core NATS: send-reply
│   ├── NatsJetStreamOperations.java            JetStream: publish, streams, get message
│   ├── NatsKeyValueOperations.java             KV Store: get, put, update, delete, buckets
│   └── NatsObjectStoreOperations.java          Object Store: get, put, update-meta, delete, buckets
│
├── sources/
│   ├── NatsSubscribeSource.java                Core NATS subscription listener
│   ├── NatsJetStreamSubscribeSource.java       JetStream pull consumer listener
│   ├── NatsKvWatchSource.java                  KV Store watcher listener
│   └── NatsOsWatchSource.java                  Object Store watcher listener
│
└── api/
    ├── NatsMessage.java                        Message model
    ├── NatsMessageAttributes.java              Core/JetStream message attributes
    ├── NatsKvWatchAttributes.java              KV watch event attributes
    ├── NatsOsWatchAttributes.java              OS watch event attributes
    ├── NatsStorageType.java                    Enum: File, Memory
    ├── NatsRetentionPolicy.java                Enum: Limits, Interest, WorkQueue
    ├── NatsDiscardPolicy.java                  Enum: Old, New
    ├── NatsCompressionOption.java              Enum: None, S2
    ├── NatsReplicas.java                       Enum: ONE, THREE, FIVE
    └── NatsStreamSource.java                   Stream source/mirror config model
```

## 4. Mule SDK Extension Model

The connector follows the standard Mule 4 SDK extension architecture:

### 4.1 Extension Declaration

`NatsExtension` is the entry point, annotated with:
- `@Extension(name = "NATS")` — registers the extension with the Mule runtime
- `@Xml(prefix = "nats")` — all XML elements use the `nats:` prefix
- `@JavaVersionSupport({JAVA_17, JAVA_21})` — declares compatible Java versions
- `@Configurations(NatsConfiguration.class)` — references the configuration class

### 4.2 Configuration

`NatsConfiguration` acts as the central wiring point:
- `@ConnectionProviders` — registers `NatsConnectionProvider`
- `@Operations` — registers the 5 operation classes
- `@Sources` — registers the 4 source (listener) classes
- Holds the global `defaultTimeoutMs` parameter

### 4.3 Connection Management

`NatsConnectionProvider` implements `CachedConnectionProvider<NatsConnection>`, meaning Mule caches and reuses the connection across operations in the same flow. This is efficient because a single NATS connection multiplexes all operations.

The lifecycle:
1. **connect()** — builds `io.nats.client.Options`, configures auth/TLS, calls `Nats.connect()`
2. **validate()** — checks `connection.getStatus() == CONNECTED`
3. **disconnect()** — calls `connection.close()`

### 4.4 Operations vs Sources

| Concept | Mule SDK Role | Trigger |
|---|---|---|
| **Operation** | Outbound action invoked by a flow step | Flow execution reaches the step |
| **Source** (Listener) | Inbound message generator that starts a flow | External event (message arrival, key change) |

Operations receive a `@Connection NatsConnection` parameter injected by the runtime. Sources receive a `ConnectionProvider<NatsConnection>` and manage their own connection lifecycle.

## 5. jnats API Mapping

The connector acts as a thin adapter layer between the Mule SDK model and the jnats client library. Each connector operation maps to one or more jnats API calls.

### 5.1 Connection Layer

```
NatsConnectionProvider.connect()
    ├─→ io.nats.client.Nats.connect(Options)
    │       └─→ returns io.nats.client.Connection
    └─→ buildMicroService(nc)
            └─→ io.nats.service.Service.builder()...build()
                    └─→ service.startService() (async, non-blocking)

NatsConnection (wrapper)
    ├─→ .getConnection()          → io.nats.client.Connection
    ├─→ .jetStream()              → io.nats.client.JetStream
    ├─→ .jetStreamManagement()    → io.nats.client.JetStreamManagement
    ├─→ .keyValueManagement()     → io.nats.client.KeyValueManagement
    └─→ .getMicroService()        → io.nats.service.Service
```

A single `io.nats.client.Connection` instance supports all NATS protocols simultaneously. The connector obtains the specialized API interfaces (JetStream, KeyValue, ObjectStore) from this connection on demand. The Micro service is also registered on this same connection.

### 5.2 Core NATS API Mapping

| Connector | jnats API Call |
|---|---|
| `publish` | `Connection.publish(Message)` |
| `request` | `Connection.request(Message, Duration)` |
| `send-reply` | `Connection.publish(Message)` (to replyTo subject) |
| `subscribe-listener` | `Connection.createDispatcher()` → `Dispatcher.subscribe(subject)` |

**Data flow — Publish:**
```
Mule payload (InputStream)
  → byte[] (readAllBytes)
    → NatsMessage.builder().subject(s).data(bytes).build()
      → Connection.publish(message)
        → NATS Server
```

**Data flow — Subscribe (inbound):**
```
NATS Server → message arrives
  → Dispatcher callback fires
    → NatsMessageAttributes.fromCoreMessage(msg)
    → Result<InputStream, NatsMessageAttributes>
      → sourceCallback.handle(result)
        → Mule flow starts
```

### 5.3 JetStream API Mapping

| Connector | jnats API Call |
|---|---|
| `js-publish` | `JetStream.publish(Message)` → `PublishAck` |
| `js-create-stream` | `JetStreamManagement.addStream(StreamConfiguration)` |
| `js-update-stream` | `JetStreamManagement.updateStream(StreamConfiguration)` |
| `js-delete-stream` | `JetStreamManagement.deleteStream(name)` |
| `js-list-streams` | `JetStreamManagement.getStreamNames()` |
| `js-stream-info` | `JetStreamManagement.getStreamInfo(name)` |
| `js-purge-stream` | `JetStreamManagement.purgeStream(name)` |
| `js-view-stream` | `JetStreamManagement.getMessage(name, seq)` (loop) |
| `js-get-message` | `JetStreamManagement.getMessage(name, MessageGetRequest)` |
| `jetstream-listener` | `JetStream.subscribe(subject, PullSubscribeOptions)` → polling thread |

**JetStream Publish flow:**
```
Mule payload (InputStream)
  → byte[] → NatsMessage
    → JetStream.publish(message)
      → PublishAck { stream, seqno, duplicate }
        → formatted String returned to Mule
```

**JetStream Consumer (pull-based):**
```
onStart():
  JetStream.subscribe(subject, PullSubscribeOptions) → JetStreamSubscription

pollLoop (daemon thread):
  while running:
    subscription.fetch(batchSize, pollInterval)
      → List<Message>
        → for each: NatsMessageAttributes.fromJetStreamMessage(msg)
          → sourceCallback.handle(result)
            → Mule flow starts
          → msg.ack() (if autoAck)
```

**Stream Configuration mapping:**
```
Connector enums              →  jnats enums
NatsStorageType.File         →  StorageType.File
NatsRetentionPolicy.Limits   →  RetentionPolicy.Limits
NatsDiscardPolicy.Old        →  DiscardPolicy.Old
NatsCompressionOption.S2     →  CompressionOption.S2
NatsReplicas.THREE           →  3 (int)
```

**MessageGetRequest factory methods:**
```
sequence only       → MessageGetRequest.forSequence(seq)
lastBySubject       → MessageGetRequest.lastForSubject(subject)
firstBySubject      → MessageGetRequest.firstForSubject(subject)
nextBySubject + seq → MessageGetRequest.nextForSubject(seq, subject)
```

### 5.4 Key-Value Store API Mapping

| Connector | jnats API Call |
|---|---|
| `kv-get` | `Connection.keyValue(bucket)` → `KeyValue.get(key)` |
| `kv-put` | `KeyValue.put(key, bytes)` |
| `kv-update` | `KeyValue.update(key, bytes, expectedRevision)` |
| `kv-delete` (purge=true) | `KeyValue.purge(key)` + `KeyValue.purgeDeletes()` |
| `kv-delete` (purge=false) | `KeyValue.delete(key)` |
| `kv-keys` | `KeyValue.keys()` |
| `kv-create-bucket` | `KeyValueManagement.create(KeyValueConfiguration)` |
| `kv-delete-bucket` | `KeyValueManagement.delete(bucket)` |
| `kv-list-buckets` | `KeyValueManagement.getBucketNames()` |
| `kv-watch-listener` | `KeyValue.watch(filter, KeyValueWatcher, options)` |

**KV access pattern:**
```
Connection.keyValue(bucketName)
  → returns KeyValue instance (bucket handle)
    → KeyValue.get(key) / .put(key, data) / .delete(key) / etc.
```

**KV Watch (inbound):**
```
onStart():
  Connection.keyValue(bucket)
    → KeyValue.watch(keyFilter, watcher, options)
      → NatsKeyValueWatchSubscription

watcher.watch(KeyValueEntry) callback:
  → NatsKvWatchAttributes { bucket, key, operation, revision, created }
  → sourceCallback.handle(result)
    → Mule flow starts
```

**KV Update (Compare And Swap):**
```
KeyValue.update(key, newData, expectedRevision)
  → if current revision == expectedRevision: update succeeds, returns new revision
  → if current revision != expectedRevision: throws JetStreamApiException
```

### 5.5 Object Store API Mapping

| Connector | jnats API Call |
|---|---|
| `os-get` | `Connection.objectStore(bucket)` → `ObjectStore.get(name, OutputStream)` |
| `os-put` | `ObjectStore.put(name, InputStream)` |
| `os-update-meta` | `ObjectStore.updateMeta(name, ObjectMeta)` |
| `os-delete` | `ObjectStore.delete(name)` |
| `os-list` | `ObjectStore.getList()` → filter `!isDeleted()` |
| `os-create-bucket` | `ObjectStoreManagement.create(ObjectStoreConfiguration)` |
| `os-delete-bucket` | `ObjectStoreManagement.delete(bucket)` |
| `os-list-buckets` | `ObjectStoreManagement.getBucketNames()` |
| `os-watch-listener` | `ObjectStore.watch(ObjectStoreWatcher, options)` |

**Object Store access pattern:**
```
Connection.objectStore(bucketName)
  → returns ObjectStore instance (bucket handle)
    → ObjectStore.get(name, out) / .put(name, in) / .delete(name) / etc.

Connection.objectStoreManagement()
  → returns ObjectStoreManagement (bucket management)
    → .create(config) / .delete(bucket) / .getBucketNames()
```

**OS Watch (inbound):**
```
onStart():
  Connection.objectStore(bucket)
    → ObjectStore.watch(watcher, options)
      → NatsObjectStoreWatchSubscription

watcher.watch(ObjectInfo) callback:
  → NatsOsWatchAttributes { bucket, objectName, size, chunks, deleted, modified }
  → JSON event payload: {"object":"name","size":1024,"deleted":false}
  → sourceCallback.handle(result)
    → Mule flow starts
```

### 5.6 NATS Micro Service API Mapping

The connector registers itself as a NATS Micro service on startup, making the Mule application discoverable via `nats micro list`, `nats micro info`, and `nats micro stats`.

| Connector | jnats Micro API Call |
|---|---|
| Service registration | `Service.builder().connection(nc).name(...).version(...).description(...).metadata(...).addServiceEndpoint(...).build()` |
| Service start | `Service.startService()` → responds to `$SRV.PING`, `$SRV.INFO`, `$SRV.STATS` |
| Service stop | `Service.stop()` (called on disconnect) |

**Service endpoint groups (12 total):**

| Group | Endpoints | Description |
|---|---|---|
| `core` | publish, request-reply, subscribe | Core NATS messaging |
| `jetstream` | publish, subscribe, management | JetStream streaming |
| `kv` | operations, management, watch | Key-Value Store |
| `os` | operations, management, watch | Object Store |

**Service metadata:**
```
{
  "runtime": "MuleSoft Mule 4",
  "connector": "nats-connector",
  "java.version": "<runtime JDK version>"
}
```

**Discovery flow:**
```
nats micro list
  → $SRV.PING broadcast
    → Service responds with PingResponse { name, version, id }
      → CLI displays: nats-mule-connector v1.0.0 <instance-id>

nats micro info nats-mule-connector
  → $SRV.INFO.nats-mule-connector
    → Service responds with InfoResponse { name, version, description, metadata, endpoints[] }

nats micro stats nats-mule-connector
  → $SRV.STATS.nats-mule-connector
    → Service responds with StatsResponse { name, version, endpoints[].stats }
```

## 6. Data Flow Patterns

### 6.1 Outbound (Operation)

```
                    Mule Flow
                       │
            ┌──────────▼──────────┐
            │   HTTP Listener     │  (or other trigger)
            └──────────┬──────────┘
                       │  payload = InputStream
                       │  attributes = HTTP attributes
            ┌──────────▼──────────┐
            │  NATS Operation     │  e.g., nats:publish, nats:kv-put
            │  (connector code)   │
            └──────────┬──────────┘
                       │  payload → byte[] → jnats call
            ┌──────────▼──────────┐
            │  jnats client       │
            └──────────┬──────────┘
                       │  TCP/TLS
            ┌──────────▼──────────┐
            │   NATS Server       │
            └─────────────────────┘
```

### 6.2 Inbound (Source/Listener)

```
            ┌─────────────────────┐
            │   NATS Server       │
            └──────────┬──────────┘
                       │  message / event
            ┌──────────▼──────────┐
            │  jnats callback     │  (Dispatcher, poll loop, or watch)
            └──────────┬──────────┘
                       │
            ┌──────────▼──────────┐
            │  NATS Source         │  builds Result<InputStream, Attributes>
            │  (connector code)    │
            └──────────┬──────────┘
                       │  sourceCallback.handle(result)
            ┌──────────▼──────────┐
            │   Mule Flow         │  payload = message data
            │   (processors)      │  attributes = message metadata
            └─────────────────────┘
```

### 6.3 Inbound Mechanism Comparison

| Source | jnats Mechanism | Threading Model |
|---|---|---|
| Core NATS Subscribe | `Dispatcher` (push-based) | jnats internal dispatch thread |
| JetStream Subscribe | `PullSubscribeOptions` + polling | Dedicated daemon thread per consumer |
| KV Watch | `KeyValue.watch()` callback | jnats internal dispatch thread |
| OS Watch | `ObjectStore.watch()` callback | jnats internal dispatch thread |

## 7. Authentication Architecture

The connector supports five authentication methods, configured on the connection. Only one should be active at a time. The priority order in `NatsConnectionProvider.connect()`:

```
1. Credentials file (.creds)  → Nats.credentials(path) → AuthHandler
2. NKey seed                  → Nats.staticCredentials(null, seed) → AuthHandler
3. Token                      → Options.Builder.token(chars)
4. Username + Password        → Options.Builder.userInfo(user, pass)
5. None                       → (no auth configured)
```

**TLS** is orthogonal to authentication and can be combined with any auth method:
```
NatsConnectionProvider.buildSslContext()
  → JKS Truststore → TrustManagerFactory
  → JKS Keystore → KeyManagerFactory (mutual TLS)
  → SSLContext.init(kmf, tmf)
  → Options.Builder.sslContext(ctx)
```

## 8. Connection Lifecycle

```
┌──────────────────────────────────────────────────────┐
│          CachedConnectionProvider                     │
│                                                       │
│  connect()                                            │
│    │  Nats.connect(options)                           │
│    │    └─→ io.nats.client.Connection nc              │
│    │  if microServiceEnabled:                         │
│    │    buildMicroService(nc)                          │
│    │      └─→ Service with 12 endpoints (4 groups)    │
│    │    service.startService()                         │
│    │      └─→ responds to PING/INFO/STATS discovery   │
│    └─→ NatsConnection { nc, microService }            │
│                                                       │
│  validate()                                           │
│    │  nc.getStatus() == CONNECTED ?                   │
│    ├─→ yes: ConnectionValidationResult.success()      │
│    └─→ no:  ConnectionValidationResult.failure()      │
│                                                       │
│  disconnect()                                         │
│    │  microService.stop() (if registered)             │
│    └─→ nc.close()                                     │
│                                                       │
│  Reconnection (handled by jnats internally):          │
│    - maxReconnects (default: 60)                      │
│    - reconnectWait (default: 2000ms)                  │
│    - jnats auto-reconnects transparently              │
└──────────────────────────────────────────────────────┘
```

The `CachedConnectionProvider` strategy means Mule creates one connection per configuration and reuses it across all operations and flows that reference that config. This aligns well with NATS, where a single TCP connection can handle all pub/sub, JetStream, KV, and Object Store operations concurrently via protocol multiplexing.

## 9. API Model Layer

The `api` package provides the data models that bridge jnats types to Mule-friendly types:

### 9.1 Message Attributes

| Class | Used By | Fields |
|---|---|---|
| `NatsMessageAttributes` | Core NATS + JetStream listeners | subject, replyTo, headers, jetStream, stream, streamSequence, consumerSequence |
| `NatsKvWatchAttributes` | KV Watch listener | bucket, key, operation, revision, created |
| `NatsOsWatchAttributes` | OS Watch listener | bucket, objectName, size, chunks, deleted, modified |

These implement `Serializable` and are exposed as `attributes` in the Mule message, accessible via DataWeave (e.g., `attributes.subject`, `attributes.key`).

### 9.2 Enum Mappings

The connector defines its own enums for JetStream stream configuration, which are mapped to jnats enums at runtime:

| Connector Enum | jnats Enum | Values |
|---|---|---|
| `NatsStorageType` | `StorageType` | File, Memory |
| `NatsRetentionPolicy` | `RetentionPolicy` | Limits, Interest, WorkQueue |
| `NatsDiscardPolicy` | `DiscardPolicy` | Old, New |
| `NatsCompressionOption` | `CompressionOption` | None, S2 |
| `NatsReplicas` | int | ONE→1, THREE→3, FIVE→5 |

Separate enums are needed because the Mule SDK generates UI picklists from them in the visual editor (CodeBuilder). Using jnats enums directly would create a compile-time dependency between the Mule runtime and jnats internals.

## 10. Technology Stack

| Layer | Technology | Version |
|---|---|---|
| Runtime | MuleSoft Mule 4 | 4.13.2 |
| SDK | Mule Modules Parent | 1.9.0 |
| SDK API | Mule SDK API | 0.11.0 |
| NATS Client | jnats | 2.26.4 |
| Java | JDK | 17 or 21 |
| Build | Apache Maven | 3.8+ |
| Packaging | mule-extension (JAR) | — |

## 11. Design Decisions

### 11.1 Thin adapter layer
The connector intentionally keeps minimal logic between the Mule SDK and jnats. Operations are thin wrappers that translate Mule parameters to jnats API calls. This ensures the connector benefits from jnats improvements automatically and reduces the surface area for bugs.

### 11.2 CachedConnectionProvider
A single NATS connection handles all operations because NATS multiplexes everything over one TCP connection. `CachedConnectionProvider` ensures we don't create a new connection per operation, which would be wasteful.

### 11.3 Pull-based JetStream consumer
The JetStream listener uses pull-based consumption (`PullSubscribeOptions` + polling thread) rather than push-based. This gives the Mule flow control over message processing rate and aligns with Mule's backpressure model.

### 11.4 Separate enum types
Connector-specific enums (e.g., `NatsStorageType`) decouple the Mule extension metadata from jnats internals. This allows the CodeBuilder visual editor to render user-friendly picklists and avoids exposing jnats types in the Mule schema.

### 11.5 KV purge + purgeDeletes
The `kv-delete` operation defaults to `purge=true` and calls both `purge(key)` and `purgeDeletes()`. This ensures the key is fully removed from the bucket, not just soft-deleted with a marker. This matches user expectations for a "delete" operation.

### 11.6 Watch listeners as Sources
KV and Object Store watchers are implemented as Mule Sources (listeners) rather than operations, because they are event-driven — they fire when external changes occur. This integrates naturally with Mule's flow model where a Source triggers the flow.

### 11.7 NATS Micro service registration
The connector registers a NATS Micro service on every connection, making the Mule application discoverable via `nats micro list`. This is enabled by default but can be disabled via the `microServiceEnabled` parameter. The service uses the same `io.nats.client.Connection` — no additional connections are created. The 12 service endpoints (across 4 groups) describe the connector's capabilities but are not invoked by Mule flows; they exist purely for service discovery and observability. If Micro registration fails (e.g., due to permissions), the connector still functions normally — it logs a warning and continues.
