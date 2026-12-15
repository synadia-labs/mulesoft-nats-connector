# NATS MuleSoft Connector — Installation Guide

## Overview

This guide covers how to build, install, and configure the Synadia NATS Connector for MuleSoft Mule 4, and how to use it in a Mule application via VS Code with MuleSoft CodeBuilder.

## Prerequisites

| Requirement | Version | Notes |
|---|---|---|
| Java JDK | 17 or 21 | Mule SDK supports Java 17 and 21 only |
| Apache Maven | 3.8+ | For building the connector |
| VS Code | Latest | With MuleSoft CodeBuilder extension |
| NATS Server | 2.10+ | Running locally or remotely |

## Project Locations

| Component | Path |
|---|---|
| **NATS Connector** (Mule extension) | `Java/mulesoft_connector/` |
| **Demo Application** (Mule app) | `Mule/nats-mule-demo/` |

## Step 1: Build and Install the NATS Connector

The connector is a Mule 4 extension packaged as a `mule-extension` artifact. It must be installed to your local Maven repository before it can be used by a Mule application.

### 1.1 Navigate to the connector project

```bash
cd Java/mulesoft_connector/
```

### 1.2 Build and install to local Maven repository

```bash
mvn clean install
```

This compiles the connector, runs the Mule extension annotation processor, and installs the artifact to `~/.m2/repository/io/synadia/nats-connector/<version>/`.

A successful build produces:

```
~/.m2/repository/io/synadia/nats-connector/<version>/
├── nats-connector-<version>.jar
├── nats-connector-<version>-mule-plugin.jar
├── nats-connector-<version>-javadoc.jar
└── nats-connector-<version>.pom
```

### 1.3 Verify the installed version

Check the version in the connector's `pom.xml`:

```xml
<groupId>io.synadia</groupId>
<artifactId>nats-connector</artifactId>
<version>1.17.0-SNAPSHOT</version>
<packaging>mule-extension</packaging>
```

## Step 2: Add the Connector to a Mule Application

### 2.1 Add the Maven dependency

In your Mule application's `pom.xml`, add the NATS connector as a dependency with the `mule-plugin` classifier:

```xml
<dependency>
    <groupId>io.synadia</groupId>
    <artifactId>nats-connector</artifactId>
    <version>1.17.0-SNAPSHOT</version>
    <classifier>mule-plugin</classifier>
</dependency>
```

### 2.2 Verify the version matches

The version in the Mule application's `pom.xml` **must exactly match** the version installed in Step 1. A mismatch will cause build failures.

## Step 3: Configure VS Code CodeBuilder

### 3.1 Open the Mule application

Open the Mule application folder (e.g., `Mule/nats-mule-demo/`) in VS Code.

### 3.2 Clear cached artifacts

**IMPORTANT:** VS Code CodeBuilder aggressively caches SNAPSHOT artifacts. After every connector rebuild, you must clear these caches:

```bash
cd Mule/nats-mule-demo/
rm -rf .mule/ .tooling-project/ target/
```

### 3.3 Reload VS Code

After clearing caches, reload the VS Code window:

- Press `Cmd+Shift+P` (macOS) or `Ctrl+Shift+P` (Windows/Linux)
- Type **"Reload Window"** and select it

### 3.4 Verify the connector is loaded

Once reloaded, the NATS connector components should appear in CodeBuilder's visual palette:

- **Operations:** Publish, Request, Send Reply, JetStream Publish, JetStream Create Stream, JetStream Delete Stream, JetStream Update Stream, JetStream List Streams, JetStream Stream Info, JetStream Purge Stream, JetStream View Stream, JetStream Get Message, KV Get, KV Put, KV Update, KV Delete, KV Keys, KV Create Bucket, KV Delete Bucket, KV List Buckets, Object Store Get, Object Store Put, Object Store Delete, Object Store Update Meta, Object Store List, Object Store Create Bucket, Object Store Delete Bucket, Object Store List Buckets
- **Sources (Listeners):** Subscribe, JetStream Subscribe, KV Watch, Object Store Watch

## Step 4: Configure the NATS Connection

### 4.1 Add the NATS namespace

In your Mule XML configuration files, add the NATS namespace:

```xml
<mule xmlns:nats="http://www.mulesoft.org/schema/mule/nats"
      xsi:schemaLocation="
        http://www.mulesoft.org/schema/mule/nats
        http://www.mulesoft.org/schema/mule/nats/current/mule-nats.xsd">
```

### 4.2 Define a global NATS configuration

Create a global configuration with your NATS server details. This is typically placed in a `global-configs.xml` file:

```xml
<nats:config name="NATS_CONFIG">
    <nats:connection
        url="nats://localhost:4222"
        connectionName="mule_connection"/>
</nats:config>
```

### 4.3 Authentication options

The connector supports five authentication methods, configured on the connection:

#### No authentication (default)
```xml
<nats:connection url="nats://localhost:4222"/>
```

#### Username / Password
```xml
<nats:connection url="nats://localhost:4222"
    username="myuser"
    password="mypassword"/>
```

#### Token
```xml
<nats:connection url="nats://localhost:4222"
    token="my-secret-token"/>
```

#### NKey Seed
```xml
<nats:connection url="nats://localhost:4222"
    nkeySeed="SUACSSL3UAHUDXKFSNVUZRF5UHPMWZ6BFDTJ7M6USDXIIEQHEFTDIYAI4"/>
```

#### Credentials File (.creds)
```xml
<nats:connection url="nats://localhost:4222"
    credentialsFile="/path/to/user.creds"/>
```

### 4.4 TLS Configuration

For TLS-secured connections, configure the truststore (and optionally keystore for mutual TLS):

```xml
<nats:connection url="tls://localhost:4222"
    truststorePath="/path/to/truststore.jks"
    truststorePassword="changeit"
    keystorePath="/path/to/keystore.jks"
    keystorePassword="changeit"/>
```

### 4.5 NATS Micro Service (Discovery)

The connector automatically registers as a NATS Micro service, making your Mule application discoverable via `nats micro list`. This is enabled by default.

```xml
<nats:connection url="nats://localhost:4222"
    microServiceEnabled="true"
    microServiceName="my-mule-app"
    microServiceVersion="1.0.0"
    microServiceDescription="My MuleSoft integration application"/>
```

| Parameter | Default | Description |
|---|---|---|
| `microServiceEnabled` | true | Enable/disable Micro service registration |
| `microServiceName` | nats-mule-connector | Service name (visible in `nats micro list`) |
| `microServiceVersion` | 1.0.0 | Service version (must be valid semver) |
| `microServiceDescription` | MuleSoft Mule 4 NATS Connector... | Service description |

**Verify with the NATS CLI:**
```bash
nats micro list
nats micro info nats-mule-connector
nats micro stats nats-mule-connector
```

### 4.6 Reconnection settings

The connector automatically handles reconnection:

```xml
<nats:connection url="nats://localhost:4222"
    maxReconnects="60"
    reconnectWaitMs="2000"/>
```

| Parameter | Default | Description |
|---|---|---|
| `maxReconnects` | 60 | Max reconnection attempts (-1 for unlimited) |
| `reconnectWaitMs` | 2000 | Wait time between reconnect attempts (ms) |

## Step 5: Run the Mule Application

### 5.1 Start the NATS server

Ensure your NATS server is running:

```bash
nats-server
```

Or with JetStream enabled:

```bash
nats-server -js
```

### 5.2 Run from VS Code CodeBuilder

1. Open the Mule application in VS Code
2. Right-click on a Mule XML file or use the CodeBuilder run button
3. The application starts on the configured HTTP port (e.g., 8999)

### 5.3 Run from command line (alternative)

```bash
cd Mule/nats-mule-demo/
mvn clean package mule:run
```

## Updating the Connector

When making changes to the connector source code, follow this process every time:

1. **Bump the version** in BOTH `pom.xml` files:
   - `Java/mulesoft_connector/pom.xml` — the connector version
   - `Mule/nats-mule-demo/pom.xml` — the dependency version

2. **Rebuild and install:**
   ```bash
   cd Java/mulesoft_connector/
   mvn clean install
   ```

3. **Clear demo caches:**
   ```bash
   cd Mule/nats-mule-demo/
   rm -rf .mule/ .tooling-project/ target/
   ```

4. **Reload VS Code window** (`Cmd+Shift+P` → "Reload Window")

> **Why bump the version?** CodeBuilder caches SNAPSHOT artifacts aggressively and does NOT detect updates to the same SNAPSHOT version. Bumping the version forces CodeBuilder to load the new artifact.

## Troubleshooting

### Connector not appearing in CodeBuilder palette
- Verify `mvn clean install` succeeded without errors
- Ensure the version in both `pom.xml` files match exactly
- Clear caches (`.mule/`, `.tooling-project/`, `target/`) and reload VS Code

### "Cannot resolve dependency" errors
- Run `mvn clean install` on the connector project first
- Check that the artifact exists in `~/.m2/repository/io/synadia/nats-connector/<version>/`

### Connection refused errors at runtime
- Verify the NATS server is running on the configured URL and port
- Check firewall rules if connecting to a remote server
- Ensure JetStream is enabled if using JetStream, KV, or Object Store operations (`nats-server -js`)

### DataWeave expression errors in loggers
- Always prefix logger expressions with `output text/plain ---` when concatenating strings with `payload`, `attributes`, or `vars`
- Use single quotes `'...'` for string literals inside `message="#[...]"` attributes
- Store `attributes.queryParams` in variables before connector operations (operations replace `payload` and `attributes`)

### Stale SNAPSHOT after connector changes
- You **must** bump the SNAPSHOT version number for every change
- Clear all three cache directories: `.mule/`, `.tooling-project/`, `target/`
- Reload the VS Code window after clearing caches
