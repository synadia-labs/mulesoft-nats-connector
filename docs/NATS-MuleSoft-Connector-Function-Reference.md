# NATS MuleSoft Connector — Function Reference & CLI Mapping

## Overview

This document lists all operations and sources (listeners) provided by the Synadia NATS Connector for MuleSoft Mule 4, along with their parameters, return types, and the equivalent NATS CLI commands.

---

## 1. Core NATS

### Operations

| Connector Operation | Alias | Description | Returns | NATS CLI Equivalent |
|---|---|---|---|---|
| **Publish** | `nats:publish` | Fire-and-forget publish to a subject | void | `nats publish <subject> <data>` |
| **Request** | `nats:request` | Request/reply — sends and waits for a response | `InputStream` (reply data) | `nats request <subject> <data>` |
| **Send Reply** | `nats:send-reply` | Sends a reply to an incoming request (responder side) | void | `nats reply <subject> <response>` |

### Sources (Listeners)

| Connector Source | Alias | Description | NATS CLI Equivalent |
|---|---|---|---|
| **Subscribe** | `nats:subscribe-listener` | Subscribes to a subject, fires for each message | `nats subscribe <subject>` |

### Publish

```xml
<nats:publish config-ref="NATS_CONFIG" subject="demo.hello">
    <nats:payload>#[payload]</nats:payload>
</nats:publish>
```

**Parameters:**
| Parameter | Required | Description |
|---|---|---|
| `subject` | Yes | NATS subject to publish to |
| `payload` | Yes | Message data (InputStream) |
| `headers` | No | Key-value map of message headers |

**CLI:**
```bash
nats publish demo.hello "Hello World"
nats publish demo.hello --headers "Key:Value" "Hello World"
```

### Request

```xml
<nats:request config-ref="NATS_CONFIG" subject="demo.echo">
    <nats:payload>#[payload]</nats:payload>
</nats:request>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `subject` | Yes | — | NATS subject to send request to |
| `payload` | Yes | — | Request data (InputStream) |
| `headers` | No | — | Key-value map of message headers |
| `timeoutMs` | No | 30000 | Timeout in milliseconds |

**CLI:**
```bash
nats request demo.echo "ping" --timeout=5s
```

### Send Reply

```xml
<nats:send-reply config-ref="NATS_CONFIG" replyTo="#[attributes.replyTo]">
    <nats:payload>#["Echo: " ++ payload]</nats:payload>
</nats:send-reply>
```

**Parameters:**
| Parameter | Required | Description |
|---|---|---|
| `replyTo` | Yes | The replyTo subject from the incoming request attributes |
| `payload` | Yes | Reply data (InputStream) |
| `headers` | No | Key-value map of message headers |

**CLI:**
```bash
nats reply demo.echo "Echo: {{1}}"
```

### Subscribe Listener

```xml
<nats:subscribe-listener config-ref="NATS_CONFIG" subject="orders.>" queueGroup="workers"/>
```

**Parameters:**
| Parameter | Required | Description |
|---|---|---|
| `subject` | Yes | Subject to subscribe to (supports `*` and `>` wildcards) |
| `queueGroup` | No | Queue group for load-balanced consumption |

**Message Attributes:** `subject`, `replyTo`, `headers`

**CLI:**
```bash
nats subscribe "orders.>"
nats subscribe "orders.>" --queue workers
```

---

## 2. JetStream

### Operations

| Connector Operation | Alias | Description | Returns | NATS CLI Equivalent |
|---|---|---|---|---|
| **JS Publish** | `nats:js-publish` | Publish to a JetStream subject | `String` (ack summary) | `nats publish <subject> <data>` (to JS stream) |
| **JS Create Stream** | `nats:js-create-stream` | Create or update a stream | `String` (config summary) | `nats stream add <name>` |
| **JS Update Stream** | `nats:js-update-stream` | Update an existing stream config | `String` (config summary) | `nats stream edit <name>` |
| **JS Delete Stream** | `nats:js-delete-stream` | Delete a stream | `String` (result) | `nats stream rm <name>` |
| **JS List Streams** | `nats:js-list-streams` | List all stream names | `List<String>` | `nats stream ls` |
| **JS Stream Info** | `nats:js-stream-info` | Get detailed stream info | `String` (info summary) | `nats stream info <name>` |
| **JS Purge Stream** | `nats:js-purge-stream` | Purge all messages from a stream | `String` (purge result) | `nats stream purge <name>` |
| **JS View Stream** | `nats:js-view-stream` | View messages in a stream | `String` (JSON array) | `nats stream view <name>` |
| **JS Get Message** | `nats:js-get-message` | Get a specific message from a stream | `String` (JSON object) | `nats stream get <name>` |

### Sources (Listeners)

| Connector Source | Alias | Description | NATS CLI Equivalent |
|---|---|---|---|
| **JetStream Subscribe** | `nats:jetstream-listener` | Pull-based consumer on a JetStream stream | `nats consumer next <stream> <consumer>` |

### JS Publish

```xml
<nats:js-publish config-ref="NATS_CONFIG" subject="orders.new">
    <nats:payload>#[payload]</nats:payload>
</nats:js-publish>
```

**Parameters:**
| Parameter | Required | Description |
|---|---|---|
| `subject` | Yes | JetStream subject to publish to |
| `payload` | Yes | Message data (InputStream) |
| `headers` | No | Key-value map of message headers |
| `messageId` | No | Deduplication message ID |

**Returns:** `"stream=ORDERS, sequence=42, duplicate=false"`

**CLI:**
```bash
nats publish orders.new '{"item":"widget","qty":5}'
nats publish orders.new --headers "Nats-Msg-Id:order-123" '{"item":"widget"}'
```

### JS Create Stream

```xml
<nats:js-create-stream config-ref="NATS_CONFIG"
    streamName="ORDERS" subjects="orders.>" storageType="File"
    retentionPolicy="Limits" replicas="ONE" description="Order events"/>
```

**Key Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `streamName` | Yes | — | Stream name |
| `subjects` | Yes | — | Comma-separated subjects |
| `description` | No | — | Stream description |
| `storageType` | No | File | `File` or `Memory` |
| `retentionPolicy` | No | Limits | `Limits`, `Interest`, or `WorkQueue` |
| `discardPolicy` | No | Old | `Old` or `New` |
| `compression` | No | None | `None` or `S2` |
| `replicas` | No | ONE | `ONE`, `THREE`, or `FIVE` |
| `maxMessages` | No | -1 | Max messages (-1 = unlimited) |
| `maxBytes` | No | -1 | Max total bytes (-1 = unlimited) |
| `maxAgeSeconds` | No | -1 | Max message age in seconds |
| `maxConsumers` | No | -1 | Max consumers |

**CLI:**
```bash
nats stream add ORDERS --subjects "orders.>" --storage file --retention limits --replicas 1
```

### JS Update Stream

```xml
<nats:js-update-stream config-ref="NATS_CONFIG"
    streamName="ORDERS" description="Updated description" maxMessages="10000"/>
```

Only the provided parameters are updated; others keep their current values.

**CLI:**
```bash
nats stream edit ORDERS --description "Updated description" --max-msgs 10000
```

### JS Delete Stream

```xml
<nats:js-delete-stream config-ref="NATS_CONFIG" streamName="ORDERS"/>
```

**CLI:**
```bash
nats stream rm ORDERS -f
```

### JS List Streams

```xml
<nats:js-list-streams config-ref="NATS_CONFIG"/>
```

**Returns:** `List<String>` — e.g., `["ORDERS", "EVENTS", "LOGS"]`

**CLI:**
```bash
nats stream ls
```

### JS Stream Info

```xml
<nats:js-stream-info config-ref="NATS_CONFIG" streamName="ORDERS"/>
```

**Returns:** `"stream=ORDERS, subjects=[orders.>], storage=File, retention=Limits, replicas=1, messages=42, bytes=8192, consumers=2"`

**CLI:**
```bash
nats stream info ORDERS
```

### JS Purge Stream

```xml
<nats:js-purge-stream config-ref="NATS_CONFIG" streamName="ORDERS"/>
```

**Returns:** `"stream=ORDERS, purged=42, success=true"`

**CLI:**
```bash
nats stream purge ORDERS -f
```

### JS View Stream

```xml
<nats:js-view-stream config-ref="NATS_CONFIG" streamName="ORDERS" maxMessages="50"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `streamName` | Yes | — | Stream to view |
| `maxMessages` | No | 100 | Maximum messages to retrieve |

**Returns:** JSON — `{"stream":"ORDERS","totalMessages":42,"messages":[{"seq":1,"subject":"orders.new","time":"...","data":"..."},...]}`

**CLI:**
```bash
nats stream view ORDERS --last 50
```

### JS Get Message

```xml
<!-- By sequence -->
<nats:js-get-message config-ref="NATS_CONFIG" streamName="ORDERS" sequence="1"/>

<!-- Last for subject -->
<nats:js-get-message config-ref="NATS_CONFIG" streamName="ORDERS" lastBySubject="orders.new"/>

<!-- First for subject -->
<nats:js-get-message config-ref="NATS_CONFIG" streamName="ORDERS" firstBySubject="orders.new"/>

<!-- Next for subject after sequence -->
<nats:js-get-message config-ref="NATS_CONFIG" streamName="ORDERS" sequence="5" nextBySubject="orders.new"/>
```

**Parameters (provide one combination):**
| Parameter | Description |
|---|---|
| `sequence` | Get message at this sequence number |
| `lastBySubject` | Get the last message for this subject |
| `firstBySubject` | Get the first message for this subject |
| `nextBySubject` + `sequence` | Get next message for subject after the given sequence |

**Returns:** JSON — `{"stream":"ORDERS","seq":1,"subject":"orders.new","time":"...","data":"..."}`

**CLI:**
```bash
nats stream get ORDERS 1
nats stream get ORDERS --last-for "orders.new"
```

### JetStream Subscribe Listener

```xml
<nats:jetstream-listener config-ref="NATS_CONFIG"
    stream="ORDERS" subject="orders.>"
    durableName="mule-processor" batchSize="10"
    pollIntervalMs="3000" autoAck="true"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `stream` | Yes | — | Stream name |
| `subject` | Yes | — | Subject filter (wildcards supported) |
| `durableName` | No | — | Durable consumer name (survives restarts) |
| `batchSize` | No | 10 | Messages per pull request |
| `pollIntervalMs` | No | 5000 | Poll interval in milliseconds |
| `autoAck` | No | true | Auto-acknowledge after processing |

**Message Attributes:** `subject`, `replyTo`, `headers`, `stream`, `streamSequence`, `consumerSequence`

**CLI:**
```bash
nats consumer add ORDERS mule-processor --filter "orders.>" --pull --ack explicit
nats consumer next ORDERS mule-processor --count 10
```

---

## 3. Key-Value Store

### Operations

| Connector Operation | Alias | Description | Returns | NATS CLI Equivalent |
|---|---|---|---|---|
| **KV Get** | `nats:kv-get` | Get value by key | `InputStream` (value data) | `nats kv get <bucket> <key>` |
| **KV Put** | `nats:kv-put` | Put a value (create or overwrite) | `long` (revision number) | `nats kv put <bucket> <key> <value>` |
| **KV Update** | `nats:kv-update` | Update with revision check (CAS) | `long` (new revision) | `nats kv update <bucket> <key> <value> --revision <rev>` |
| **KV Delete** | `nats:kv-delete` | Delete/purge a key | `String` (status) | `nats kv purge <bucket> <key>` / `nats kv del <bucket> <key>` |
| **KV Keys** | `nats:kv-keys` | List all keys in a bucket | `List<String>` | `nats kv ls <bucket>` |
| **KV Create Bucket** | `nats:kv-create-bucket` | Create a KV bucket | `String` (bucket name) | `nats kv add <bucket>` |
| **KV Delete Bucket** | `nats:kv-delete-bucket` | Delete a KV bucket | void | `nats kv del <bucket> -f` |
| **KV List Buckets** | `nats:kv-list-buckets` | List all bucket names | `List<String>` | `nats kv ls` |

### Sources (Listeners)

| Connector Source | Alias | Description | NATS CLI Equivalent |
|---|---|---|---|
| **KV Watch** | `nats:kv-watch-listener` | Watch a bucket for key changes | `nats kv watch <bucket>` |

### KV Get

```xml
<nats:kv-get config-ref="NATS_CONFIG" bucket="orders_bucket" key="order-123"/>
```

**Returns:** `InputStream` with the value data, or `null` if key not found.

**CLI:**
```bash
nats kv get orders_bucket order-123
```

### KV Put

```xml
<nats:kv-put config-ref="NATS_CONFIG" bucket="orders_bucket" key="order-123">
    <nats:value>#[payload]</nats:value>
</nats:kv-put>
```

**Returns:** `long` — the new revision number.

**CLI:**
```bash
nats kv put orders_bucket order-123 '{"status":"pending"}'
```

### KV Update (Compare And Swap)

```xml
<nats:kv-update config-ref="NATS_CONFIG" bucket="orders_bucket"
    key="order-123" expectedRevision="3">
    <nats:value>#[payload]</nats:value>
</nats:kv-update>
```

**Parameters:**
| Parameter | Required | Description |
|---|---|---|
| `bucket` | Yes | Bucket name |
| `key` | Yes | Key to update |
| `value` | Yes | New value (InputStream) |
| `expectedRevision` | Yes | Expected current revision (fails if mismatch) |

**Returns:** `long` — the new revision number. Throws an error if the revision doesn't match.

**CLI:**
```bash
nats kv update orders_bucket order-123 '{"status":"shipped"}' --revision 3
```

### KV Delete

```xml
<nats:kv-delete config-ref="NATS_CONFIG" bucket="orders_bucket" key="order-123" purge="true"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `bucket` | Yes | — | Bucket name |
| `key` | Yes | — | Key to delete |
| `purge` | No | true | `true` = hard delete (purge + compact), `false` = soft delete (marker only) |

**CLI:**
```bash
# Hard delete (purge)
nats kv purge orders_bucket order-123
# Soft delete
nats kv del orders_bucket order-123
```

### KV Keys

```xml
<nats:kv-keys config-ref="NATS_CONFIG" bucket="orders_bucket"/>
```

**Returns:** `List<String>` — e.g., `["order-123", "order-456"]`

**CLI:**
```bash
nats kv ls orders_bucket
```

### KV Create Bucket

```xml
<nats:kv-create-bucket config-ref="NATS_CONFIG" bucket="orders_bucket"
    maxHistoryPerKey="5" maxBucketSize="-1" ttlSeconds="0"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `bucket` | Yes | — | Bucket name (A-Z, a-z, 0-9, `-`, `_` only) |
| `maxHistoryPerKey` | No | -1 | Max history entries per key |
| `maxBucketSize` | No | -1 | Max total bucket size in bytes |
| `ttlSeconds` | No | 0 | TTL for entries (0 = no expiry) |

**CLI:**
```bash
nats kv add orders_bucket --history 5
```

### KV Delete Bucket

```xml
<nats:kv-delete-bucket config-ref="NATS_CONFIG" bucket="orders_bucket"/>
```

**CLI:**
```bash
nats kv del orders_bucket -f
```

### KV List Buckets

```xml
<nats:kv-list-buckets config-ref="NATS_CONFIG"/>
```

**Returns:** `List<String>` — e.g., `["orders_bucket", "config-store"]`

**CLI:**
```bash
nats kv ls
```

### KV Watch Listener

```xml
<nats:kv-watch-listener config-ref="NATS_CONFIG"
    bucket="orders_bucket" keyFilter=">"
    includeDeletes="true" updatesOnly="true"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `bucket` | Yes | — | Bucket to watch |
| `keyFilter` | No | `>` | Key pattern (`>` = all, `*` wildcard) |
| `includeDeletes` | No | false | Include DELETE/PURGE events |
| `updatesOnly` | No | true | Skip initial values, only new changes |

**Message Attributes:** `bucket`, `key`, `operation` (PUT/DELETE/PURGE), `revision`, `created`

**CLI:**
```bash
nats kv watch orders_bucket
nats kv watch orders_bucket --include-history
```

---

## 4. Object Store

### Operations

| Connector Operation | Alias | Description | Returns | NATS CLI Equivalent |
|---|---|---|---|---|
| **OS Get** | `nats:os-get` | Get an object by name | `InputStream` (object data) | `nats object get <bucket> <name>` |
| **OS Put** | `nats:os-put` | Put/overwrite an object | `String` (object name) | `nats object put <bucket> <name>` |
| **OS Update Meta** | `nats:os-update-meta` | Update object metadata (rename, description) | `String` (info summary) | `nats object edit <bucket> <name>` |
| **OS Delete** | `nats:os-delete` | Delete an object | void | `nats object del <bucket> <name>` |
| **OS List** | `nats:os-list` | List object names in a bucket | `List<String>` | `nats object ls <bucket>` |
| **OS Create Bucket** | `nats:os-create-bucket` | Create an Object Store bucket | `String` (bucket name) | `nats object add <bucket>` |
| **OS Delete Bucket** | `nats:os-delete-bucket` | Delete an Object Store bucket | void | `nats object del <bucket> -f` |
| **OS List Buckets** | `nats:os-list-buckets` | List all bucket names | `List<String>` | `nats object ls` |

### Sources (Listeners)

| Connector Source | Alias | Description | NATS CLI Equivalent |
|---|---|---|---|
| **OS Watch** | `nats:os-watch-listener` | Watch a bucket for object changes | `nats object watch <bucket>` |

### OS Get

```xml
<nats:os-get config-ref="NATS_CONFIG" bucket="file-store" name="readme.txt"/>
```

**Returns:** `InputStream` with the object data.

**CLI:**
```bash
nats object get file-store readme.txt
```

### OS Put

```xml
<nats:os-put config-ref="NATS_CONFIG" bucket="file-store" name="readme.txt">
    <nats:data>#[payload]</nats:data>
</nats:os-put>
```

**Returns:** `String` — the object name.

> **Note:** Calling `os-put` with an existing name overwrites the object (acts as update).

**CLI:**
```bash
nats object put file-store readme.txt
echo "file content" | nats object put file-store readme.txt
```

### OS Update Meta

```xml
<nats:os-update-meta config-ref="NATS_CONFIG" bucket="file-store"
    name="readme.txt" newName="readme-v2.txt" description="Updated readme"/>
```

**Parameters:**
| Parameter | Required | Description |
|---|---|---|
| `bucket` | Yes | Bucket name |
| `name` | Yes | Current object name |
| `newName` | No | New name (rename). Leave empty to keep current name. |
| `description` | No | New description |

Updates metadata only — does not re-upload the object data.

**CLI:**
```bash
nats object edit file-store readme.txt --description "Updated readme"
```

### OS Delete

```xml
<nats:os-delete config-ref="NATS_CONFIG" bucket="file-store" name="readme.txt"/>
```

**CLI:**
```bash
nats object del file-store readme.txt
```

### OS List

```xml
<nats:os-list config-ref="NATS_CONFIG" bucket="file-store"/>
```

**Returns:** `List<String>` — object names (excludes deleted objects).

**CLI:**
```bash
nats object ls file-store
```

### OS Create Bucket

```xml
<nats:os-create-bucket config-ref="NATS_CONFIG" bucket="file-store" maxBucketSize="-1"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `bucket` | Yes | — | Bucket name |
| `maxBucketSize` | No | -1 | Max total bucket size in bytes (-1 = unlimited) |

**CLI:**
```bash
nats object add file-store
```

### OS Delete Bucket

```xml
<nats:os-delete-bucket config-ref="NATS_CONFIG" bucket="file-store"/>
```

**CLI:**
```bash
nats object del file-store -f
```

### OS List Buckets

```xml
<nats:os-list-buckets config-ref="NATS_CONFIG"/>
```

**Returns:** `List<String>` — e.g., `["file-store", "image-store"]`

**CLI:**
```bash
nats object ls
```

### OS Watch Listener

```xml
<nats:os-watch-listener config-ref="NATS_CONFIG"
    bucket="file-store" includeDeletes="true" updatesOnly="true"/>
```

**Parameters:**
| Parameter | Required | Default | Description |
|---|---|---|---|
| `bucket` | Yes | — | Bucket to watch |
| `includeDeletes` | No | false | Include DELETE events |
| `updatesOnly` | No | true | Skip initial values |

**Message Attributes:** `bucket`, `objectName`, `size`, `chunks`, `deleted`, `modified`

**CLI:**
```bash
nats object watch file-store
```

---

---

## 5. NATS Micro Service (Discovery)

The connector automatically registers as a NATS Micro service when connecting. This is not an operation or listener — it runs transparently in the background and makes the Mule application discoverable on the NATS network.

**Configuration** (on the `<nats:connection>` element):

| Parameter | Default | Description |
|---|---|---|
| `microServiceEnabled` | true | Enable/disable Micro service registration |
| `microServiceName` | nats-mule-connector | Service name |
| `microServiceVersion` | 1.0.0 | Service version (semver) |
| `microServiceDescription` | MuleSoft Mule 4 NATS Connector... | Service description |

**NATS CLI commands for discovery:**

```bash
# List all running micro services
nats micro list

# Get detailed info (endpoints, metadata)
nats micro info nats-mule-connector

# View endpoint statistics
nats micro stats nats-mule-connector
```

**Registered endpoint groups:**

| Group | Endpoints |
|---|---|
| `core` | publish, request-reply, subscribe |
| `jetstream` | publish, subscribe, management |
| `kv` | operations, management, watch |
| `os` | operations, management, watch |

---

## Summary: Operation Count

| Category | Operations | Listeners | Total |
|---|---|---|---|
| Core NATS | 3 | 1 | 4 |
| JetStream | 9 | 1 | 10 |
| Key-Value Store | 8 | 1 | 9 |
| Object Store | 8 | 1 | 9 |
| **Total** | **28** | **4** | **32** |

## CLI Quick Reference Mapping

| NATS CLI Command | Mule Connector Equivalent |
|---|---|
| `nats publish` | `nats:publish` |
| `nats request` | `nats:request` |
| `nats reply` | `nats:send-reply` |
| `nats subscribe` | `nats:subscribe-listener` |
| `nats stream add` | `nats:js-create-stream` |
| `nats stream edit` | `nats:js-update-stream` |
| `nats stream rm` | `nats:js-delete-stream` |
| `nats stream ls` | `nats:js-list-streams` |
| `nats stream info` | `nats:js-stream-info` |
| `nats stream purge` | `nats:js-purge-stream` |
| `nats stream view` | `nats:js-view-stream` |
| `nats stream get` | `nats:js-get-message` |
| `nats publish` (to JS subject) | `nats:js-publish` |
| `nats consumer next` | `nats:jetstream-listener` |
| `nats kv get` | `nats:kv-get` |
| `nats kv put` | `nats:kv-put` |
| `nats kv update` | `nats:kv-update` |
| `nats kv del` / `nats kv purge` | `nats:kv-delete` |
| `nats kv ls <bucket>` | `nats:kv-keys` |
| `nats kv ls` | `nats:kv-list-buckets` |
| `nats kv add` | `nats:kv-create-bucket` |
| `nats kv del <bucket>` | `nats:kv-delete-bucket` |
| `nats kv watch` | `nats:kv-watch-listener` |
| `nats object get` | `nats:os-get` |
| `nats object put` | `nats:os-put` |
| `nats object edit` | `nats:os-update-meta` |
| `nats object del <name>` | `nats:os-delete` |
| `nats object ls <bucket>` | `nats:os-list` |
| `nats object ls` | `nats:os-list-buckets` |
| `nats object add` | `nats:os-create-bucket` |
| `nats object del <bucket>` | `nats:os-delete-bucket` |
| `nats object watch` | `nats:os-watch-listener` |
| `nats micro list` | Automatic — connector registers on connect |
| `nats micro info` | Automatic — returns service info + endpoints |
| `nats micro stats` | Automatic — returns endpoint statistics |
