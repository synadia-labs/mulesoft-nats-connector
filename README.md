# MuleSoft NATS Connector for MS Visual Studio Code Builder

MuleSoft's integration capabilities are extensive. NATS is one of top event platforms. Combining the two gives one the ability to address an extremely large number of use cases. 

This project aims to address two types of scenarios:

+ MuleSoft customers seeking a heterogeneous eventing platform that supports both messaging and streaming
+ NATS customers that are looking at MuleSoft as their integration platform of choice. 

The NATS connector can be used in any MuleSoft project and leverages all the core capabilities of NATS:

+ Messaging:  pub-sub, p2p, req-reply
+ Streaming: akin to Kafka
+ Caching: akin to Redis -  via the KV store
+ Large Object storage - akin to AWS S3 - via the ObjectStore


## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Java | jdk 23 + | https://openjdk.org/install/ |
| maven|3.9.9+|https://maven.apache.org/download.cgi|
| nats-server| 2.12+| https://nats.io/download/ |
| nats-cli| 0.32 | https://github.com/nats-io/natscli | 
| docker |v29.7.2 |https://docs.docker.com/get-started/get-docker/ | 
| docker-compose | v5.5.0 | https://docs.docker.com/compose/install/ |
| Postman | latest version | https://www.postman.com/downloads/ |
| VS Code| latest version | https://code.visualstudio.com/download |
| Mule Conector SDK | 4.0 | https://docs.mulesoft.com/connector-builder/ |


## Guidelines

The docs folder has 3 relevant documents:

1) architecture (NATS-MuleSoft-Connector-Architecture.md) - describes the general structure of the connector architecture, and the mappings between the Mule connector functions and the Java NATS APIs.
2) connector features (NATS-MuleSoft-Connector-Function-Reference.md) - describes the mapping between the Mule Connector Functions and the NATS CLI commands
3) Connector installation guide (NATS-MuleSoft-Connector-Installation-Guide.md)


## Demos

1) Start the NATS server

    nats-server -c conector-demo/nats-mule-demo/src/test/nats/mule_nats_server.conf
   
2) Launch VS CodeBuilder and start the nats-mule-demo project
   
3) Use the POSTMAN collection to test all the use cases identified in the collection

##    NOTE 1: 
You can also use the NATS CLI to interact with the demo. You can for instance publish a message via the connector and have a NATS CLI listener receiving the message. This ilustrates complete interoperablility. 

##    NOTE 2: 
Additionally the NATS connector is enabled using theNATS microservice API, thus any Mule project leveraging the NATS connector will be a discoverable microservice on NATS.

![image](docs/mule-connector-micro.png)

