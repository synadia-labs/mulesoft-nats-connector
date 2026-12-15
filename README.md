# MuleSoft NATS Connector for MS Visual Studio Code Builder

MuleSoft's integration capabilities are extensive. NATS is one of top event platforms. Combining the two gives one the ability to address an extremely large number of use cases. 

This project aims to address two types of scenarios:

+ MuleSoft customers seeking a heterogeneous eventing platform that supports both messaging and streaming
+ NATS customers that are looking at MuleSoft as their integration platform of choice. 

The NATS connector can be used in any MuleSoft project and leverages all the core capabilities of NATS:

+ Messaging:  pub-sub, p2p, req-reply
+ Streaming: akin to Kafka
+ Caching: akin to Redis -  via the KV store
+ Large Object storage - akin to AWSS3 



There are three aspects to this:
+ The **Producer**: In the Producer client code we need to:
  +  insert certain headers, that the NATS server can recognize and generate trace events
  +  include OTEL logic that will emit a client trace event
+ The **Consumer**: In the Consumer Client code, we need to extract the headers from the message, and generate a trace event.
+ The **OTEL Exporter**: The Exporter subscribes to trace events (both client and server), converts the NATS wire format into OTEL wire format, and sends the ensuing OTEL message to Jaeger for visualization.

The **docs/synadia-otel-tracing.docx** document contains details on the architecture and on how to execute the demo. 

![image](docs/OTEL_NATS_1.png)


## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Java | jdk 23 + | https://openjdk.org/install/ |
| maven|3.9.9+|https://maven.apache.org/download.cgi|
| nats-server| 2.12+| https://nats.io/download/|
| docker |v29.7.2 |https://docs.docker.com/get-started/get-docker/| 
| docker-compose | v5.5.0 | https://docs.docker.com/compose/install/ |
| Jaeger | v2.2.0 | https://www.jaegertracing.io/download/ | 

Note: you don't need to downloads NATS server or Jaeger as the <ins>docker-compose.yml</ins> file will pull them automatically from DockerHub


## Demos

| Demo | Topic | Docs |
|---|---|---|
|  General tracing + OTEL export| use a Lef Node - Hub node configuration; publish on Leaf node, consume on Hub node - trace interaction | docs/synadia-otel-tracing.docx, Demo chapter |

## Repo Layout
