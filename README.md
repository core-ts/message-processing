# mq-one

A lightweight TypeScript library for building reliable asynchronous message processing pipelines.

The library is transport-independent and can be used with RabbitMQ, Kafka, Amazon SQS, Azure Service Bus, NATS, or any custom messaging system.

It provides reusable components for:

- Message validation
- Business processing
- Immediate retry
- Retry queue
- Dead-letter handling
- Retry metadata management
- Logging

Instead of mixing these concerns inside every consumer, the framework separates them into reusable components.

## Examples:
- [rabbitmq-sample](https://github.com/typescript-tutorial/rabbitmq-sample): An example to consume message from rabbitmq.
- [activemq-sample](https://github.com/typescript-tutorial/activemq-sample): An example to consume message from activemq.
- [pubsub-sample](https://github.com/typescript-tutorial/pubsub-sample): An example to consume message from pubsub.
- [ibmmq-sample](https://github.com/typescript-tutorial/ibmmq-sample): An example to consume message from ibmmq.
- [kafka-sample](https://github.com/typescript-tutorial/kafka-sample): An example to consume message from kafka.
- [nats-sample](https://github.com/typescript-tutorial/nats-sample): An example to consume message from nats.
- [sqs-sample](https://github.com/typescript-tutorial/sqs-sample): An example to consume message from AWS sqs.

---

# Features

- Transport independent
- Generic TypeScript API
- Validation before processing
- Immediate retry with configurable delays
- Retry queue support
- Dead-letter/error handler support
- Retry count stored in message headers
- Configurable logging
- Lightweight with no messaging-system dependency

---

# Architecture

```
                Message
                   │
                   ▼
            Parse (optional)
                   │
                   ▼
                Validate
                   │
         ┌─────────┴──────────┐
         │                    │
       Invalid              Valid
         │                    │
         ▼                    ▼
       Ignore            Business Logic
                              │
                      ┌───────┴────────┐
                      │                │
                  Success          Failure
                      │                │
                      ▼                ▼
                    Finish      Retry Strategy
                                      │
                    ┌─────────────────┴──────────────────┐
                    │                                    │
            Immediate Retry                         Retry Queue
                    │                                    │
              Retry Delays                       Re-publish Message
                    │                                    │
                    └─────────────────┬──────────────────┘
                                      │
                                      ▼
                             Retry Limit Reached
                                      │
                                      ▼
                             Dead Letter Handler
```

---

# Installation

```bash
npm install mq-one
```

or

```bash
yarn add mq-one
```


---

# Concepts

The framework separates responsibilities into independent components.

| Component | Responsibility |
|-----------|----------------|
| Handler | Coordinates the processing pipeline |
| validate | Validates incoming messages |
| write | Executes business logic |
| retry | Sends failed messages to a retry queue |
| handleError | Handles permanently failed messages |
| RetryWriter | Retries immediately with delays |
| RetrySender | Retries sending operations |

---

# Basic Usage

```ts
import { Handler } from "mq-one";

const handler = new Handler<Order>(
    saveOrder,
    validateOrder,
    [],
    saveDeadLetter,
    console.error,
    console.log
);

await handler.handle(message);
```

---

# Validation

Validation runs before business logic.

```ts
async function validateOrder(order: Order) {
    const errors = [];

    if (!order.id) {
        errors.push({
            field: "id",
            code: "required"
        });
    }

    return errors;
}
```

If validation returns errors, business processing is skipped.

---

# Business Logic

Business logic only focuses on processing.

```ts
async function saveOrder(order: Order): Promise<number> {
    await repository.save(order);
    return 1;
}
```

The framework manages retries and error handling.

---

# Retry Queue

Instead of retrying immediately, failed messages can be sent back to another queue.

```ts
const handler = new Handler(
    saveOrder,
    validateOrder,
    [],
    saveDeadLetter,
    console.error,
    console.log,
    retrySender,
    5
);
```

Whenever processing fails:

```
     Consumer

         ↓

  Business Failed

         ↓

Publish to Retry Queue

         ↓

 Consume Again Later
```

This prevents consumers from being blocked for long periods.

---

# Immediate Retry

Immediate retry is useful for temporary failures such as:

- Database unavailable
- Temporary network issues
- HTTP timeout
- Cloud services, such as Google Firestore
  - When Application cannot write data to Google Firestore, normally the network between Application and Google Cloud is down
  - If Application retry after 1 second, normally it is still down
  - The best approach is to retry after 30 seconds, then 60 seconds, then 180 seconds 
```ts
const delays = [
    30000,
    60000,
    180000
];

await writeWithRetry(
    order,
    saveOrder,
    delays
);
```

Retry sequence:

```
     Try

      ↓

 Wait 30 seconds

      ↓

    Retry

      ↓

 Wait 60 seconds

      ↓

    Retry

      ↓

Wait 180 seconds

      ↓

    Retry
```

---

# RetryWriter

`RetryWriter` wraps any write operation with retry logic.

```ts
const writer = new RetryWriter(
    saveOrder,
    [30000, 60000, 180000]
);

await writer.write(order);
```

---

# RetrySender

`RetrySender` wraps any send operation.

```ts
const sender = new RetrySender(
    publishOrder,
    [30000, 60000]
);

await sender.send(order);
```

---

# Retry Metadata

Retry count is stored in message headers.

```
{
    retryCount: "3"
}
```

This keeps retry information separate from the business payload.

The header name is configurable.

```ts
new Handler(
    write,
    validate,
    [],
    deadLetter,
    console.error,
    console.log,
    retry,
    10,
    "retry"
);
```

---

# Dead Letter Handler

After the retry limit is exceeded, the framework invokes the configured error handler.

```ts
async function saveDeadLetter(
    order: Order,
    headers?: StringMap
) {
    await repository.save(order);
}
```

Possible implementations include:

- Dead Letter Queue
- Database
- Log file
- Email notification
- Monitoring system

---

# Logging

Optional logging callbacks provide visibility into processing.

```ts
const handler = new Handler(
    write,
    validate,
    [],
    deadLetter,
    console.error,
    console.log
);
```

The framework logs events such as:

- Message received
- Validation failure
- Retry started
- Retry completed
- Retry exhausted
- Dead-letter processing

---

# Helper Functions

## write()

Executes business logic and optionally sends failed messages to a retry queue.

```ts
await write(
    processOrder,
    order,
    headers,
    deadLetter,
    retrySender,
    5
);
```

---

## writeWithRetry()

Retries immediately using configurable delays.

```ts
await writeWithRetry(
    order,
    processOrder,
    [30000, 60000, 180000]
);
```

---

## createRetry()

Creates a retry delay array from a numbered configuration object.

```ts
const delays = createRetry({
    1: 30000,
    2: 60000,
    3: 180000
});
```

Produces:

```ts
[30000, 60000, 180000]
```

---

# Design Philosophy

The library follows a simple processing pipeline.

```
Receive Message

      ↓

   Validate

      ↓

Business Logic

      ↓

Retry Strategy

      ↓

  Dead Letter
```

Each stage has a single responsibility and can be replaced independently.

The messaging system is intentionally abstracted away, allowing the same processing pipeline to be reused across different transports.

---

# Typical Integrations

This library can be combined with:

- RabbitMQ
- Apache Kafka
- Amazon SQS
- Azure Service Bus
- Google Pub/Sub
- NATS
- Redis Streams
- Custom messaging systems

Only the transport layer changes; the processing pipeline remains the same.

---

# License

MIT

# mq-one

A lightweight, transport-independent mq-one library for Node.js and TypeScript.

This library provides a reusable processing pipeline for asynchronous messages, including:

- Message validation
- Automatic retries
- Retry queues
- Dead-letter handling
- Logging
- JSON deserialization
- Error handling

It is designed to work with any messaging system, including:

- RabbitMQ
- Apache Kafka
- Amazon SQS
- Azure Service Bus
- Google Pub/Sub
- NATS
- Custom message transports

The transport library is responsible for receiving and sending messages. This library is responsible for processing them.

---

# Why mq-one?

Most messaging libraries only provide APIs for sending and receiving messages.

```
RabbitMQ
 Kafka
  SQS

   ↓

receive()

   ↓

 send()
```

However, real-world applications usually require much more:

- Parse JSON
- Validate messages
- Retry failed operations
- Retry later if external services are unavailable
- Move permanently failed messages to a dead-letter queue
- Log failures
- Track retry count

Instead of implementing these concerns in every application, mq-one provides a reusable processing pipeline.

```
            Receive Message
                   │
                   ▼
            Deserialize JSON
                   │
                   ▼
               Validate
                   │
                   ▼
             Business Logic
                   │
                   ▼
                Success
                   │
                   ▼
              Retry Logic
                   │
         ┌─────────┴─────────┐
         ▼                   ▼
 Retry Immediately      Retry Later
         │                   │
         └─────────┬─────────┘
                   ▼
            Dead Letter Queue
```

---

# Features

- Generic processing pipeline
- Transport independent
- JSON parsing
- Validation support
- Immediate retry
- Delayed retry
- Retry count tracking
- Dead-letter handling
- Configurable retry limits
- Generic logging
- Type-safe APIs

---

# Processing Pipeline

The default processing flow is:

```
      Receive

          ↓

     Parse JSON

          ↓

      Validate

          ↓

Execute Business Logic

          ↓

       Success
```

If processing fails:

```
       Failure

          ↓

    Retry Strategy

          ↓

        Retry

          ↓

Dead Letter Queue (optional)
```

---

# Retry Mechanisms

One of the main goals of this library is to support different retry strategies.

Not every failure should be retried in the same way.

The library supports **two completely different retry models**.

---

## 1. Immediate Retry

Use immediate retry for temporary failures inside the current process.

Typical examples:

- Database deadlock
- Temporary network glitch
- HTTP timeout
- Transient service error

```
   Write

     ↓

    Fail

     ↓

Wait 1 second

     ↓

   Retry

     ↓

Wait 5 seconds

     ↓

   Retry

     ↓

  Success
```

This retry strategy is implemented by:

- `writeWithRetry()`
- `RetryWriter`
- `RetrySender`

Example:

```ts
const retries = [1000, 5000, 10000];

await writeWithRetry(order, saveOrder, retries);
```

---

## 2. Delayed Retry (Retry Queue)

Immediate retry is not always appropriate.

Imagine your application writes data to Google Firestore.

If Firestore becomes unavailable because of a network outage, retrying after one second will probably fail again.

Instead, retry much later.

Example schedule:

```
1st retry → 60 seconds

2nd retry → 180 seconds

3rd retry → 360 seconds
```

Instead of blocking the current process, the message is published back to a retry queue.

```
      Consumer

          ↓

        Write

          ↓

         Fail

          ↓

Publish to Retry Queue

          ↓

         Wait

          ↓

     Consume Again
```

This strategy is implemented by:

- `write()`
- `RetryService`

---

# Retry Count

Retry count is stored inside the message header.

```
retryCount = 1

retryCount = 2

retryCount = 3
```

Because the retry count travels with the message:

- it survives application restarts
- it survives crashes
- it works in distributed systems
- it works with multiple consumers

No in-memory retry tracking is required.

---

# Retry Limit

Every retry queue should define a retry limit.

Example:

```
 Retry Limit = 5

       ↓

    Retry 1

       ↓

    Retry 2

       ↓

    Retry 3

       ↓

    Retry 4

       ↓

    Retry 5

       ↓

Dead Letter Queue
```

After the retry limit is exceeded, the message is forwarded to the error handler.

---

# Dead Letter Handling

Messages that cannot be processed successfully after all retry attempts should not be retried forever.

Instead, they are sent to an error handler.

Typical implementations include:

- Dead Letter Queue
- Error Queue
- Database
- File
- Alert System

Example:

```ts
const handler = new ErrorHandler(logError);
```

---

# Validation

Messages can be validated before business processing.

```
       Receive

          ↓

       Validate

          ↓

       Invalid

          ↓

Discard / Error Handler
```

Example:

```ts
const errors = await validate(order);

if (errors.length > 0) {
    ...
}
```

---

# JSON Parsing

The handler automatically supports JSON messages.

```
  RabbitMQ

      ↓

 JSON String

      ↓

   Object

      ↓

Business Logic
```

JSON parsing can also be disabled when processing plain text.

---

# Generic Transport

The processing framework knows nothing about RabbitMQ.

It only requires two operations:

```
Receive

Send
```

This allows the same processing pipeline to work with:

- RabbitMQ
- Kafka
- SQS
- Azure Service Bus
- Google Pub/Sub
- NATS

without changing business logic.

---

# Example

```ts
const handler = createHandler(
    saveOrder,
    validateOrder,
    retryService.retry,
    5
);

consumer.consume(handler.handle);
```

Business code only implements:

- validation
- business logic

Everything else is handled by the framework.

---

# Design Philosophy

This library intentionally separates **message transport** from **mq-one**.

```
Business Application

        │

        ▼

      mq-one
--------------------------
   Validation
     Retry
  Retry Queue
  Dead Letter
    Logging
  JSON Parsing

        │

        ▼

Transport Library
--------------------------
    RabbitMQ
      Kafka
       SQS
Azure Service Bus

        │

        ▼

  Message Broker
```

Transport libraries should focus on:

- Connecting
- Publishing
- Consuming

Processing libraries should focus on:

- Validation
- Retry
- Error handling
- Business workflow

Keeping these responsibilities separate makes both layers simpler, easier to test, and reusable across different messaging systems.

---

# License

MIT


# mq-one

## Message Queue
A message queue is a communication method used in software systems to exchange information between different components or services asynchronously. It provides a way to send messages between producers (senders) and consumers (receivers) without requiring both parties to interact with the message queue at the same time. This decoupling allows for more scalable, reliable, and flexible system architectures.

Note: You can refer to [Standardize-7-message-queues-in-GOLANG](https://www.linkedin.com/pulse/standardize-message-queues-golang-duc-nguyen-ekabc) and [Message Queue](https://www.linkedin.com/pulse/message-queue-go-nodejs-duc-nguyen-lb81c) at my [Linked In](https://vn.linkedin.com/in/duc-nguyen-437240239?trk=article-ssr-frontend-pulse_publisher-author-card) for more ideas.

## Standardize and Unify Message Queues in nodejs
In distributed systems, message queues like Kafka, RabbitMQ, Active MQ, IBM MQ, NATS, Google Pub/Sub and Amazon SQS are crucial. They help to decouple services, ensure reliability, and enable asynchronous communication.

In Java, they have JMS (Java Message Service), which provides a standard API for messaging that can be used across different message-oriented middleware (MOM) systems, such as IBM MQ, ActiveMQ, and others.

However, in nodejs, each of these message brokers has its own APIs and patterns for publishing and consuming messages, leading to code that’s tightly coupled to a specific technology, presenting a challenge: how do you maintain flexibility and simplicity when integrating these diverse systems?

### The Problems
#### Diverse APIs and Increased Complexity
Each message queue comes with its own set of complexities:
- Kafka: Requires handling partitions, consumer groups, and offset management.
- RabbitMQ: Involves exchanges, bindings, and manual message acknowledgments.
- Google Pub/Sub: Offers a simpler interface but still has its own quirks and configurations.

As a result, codebases that rely heavily on message queues often become entangled with the specifics of the chosen technology. If you decide to migrate from RabbitMQ to Kafka, for example, you’ll likely need to rewrite large portions of your codebase. Moreover, developers must spend time learning the intricacies of each new message queue, which can slow down development.
#### Handling pure-technical MQ parameters
Another challenge is dealing with pure-technical parameters like delay-seconds, count-threshold, and byte-threshold. These parameters are essential for configuring the message queue but don’t belong to the business logic layer. To keep the business logic clean and focused, we should wrap the message queue library to move these technical details to the infrastructure layer.
### The Solution: Standardizing Message Queues
To mitigate these issues, you can create a standardized interface for message publishing and consuming in GOLANG. This involves developing an abstraction layer that hides the complexities of individual message queues behind a unified API. By standardizing the way your application interacts with message queues, you can decouple your business logic from the specifics of the underlying message broker.
#### Key Features of a Standardized Interface:
- <b>Unified Publishing and Consuming</b>: A single set of functions for publishing and consuming messages, regardless of the underlying message queue.
- <b>Plug-and-Play Support</b>: Easily switch between different message queues by changing configurations, with minimal code changes.
- <b>Consistent Error Handling and Retries</b>: Implement standardized error handling, retries, and logging across all message queues.
- <b>Configuration Abstraction</b>: Standardize configuration options so that switching message queues doesn’t require reconfiguring the entire system.
- <b>Separate MQ technical parameters out of business logic</b>: We should move MQ technical parameters like delay-seconds, count-threshold, and byte-threshold to the infrastructure layer, to keep the business logic clean and focused.
- <b>Advanced Features</b>: In the wrapper library, we allow to use GO libraries at native level, to let developers access to advanced features of specific message queues through optional extensions, preserving flexibility without sacrificing simplicity.
#### The Pros and Cons of Standardization
<b>Pros</b>:
- <b>Faster Learning Curve</b>: New developers joining your team don’t need to learn the intricacies of multiple message queues. Instead, they can focus on the standardized interface, getting up to speed faster and contributing more effectively.
- <b>Simplified Codebase</b>: A standardized interface reduces the complexity of your codebase by decoupling it from specific message queue implementations.
- <b>Ease of Switching</b>: You can switch message queues with minimal effort, reducing the risk and cost of migrations.
- <b>Access to Advanced Features</b>: We allow to use GO libraries at native level, to allow developers to access to advanced features of a specific message queue like Kafka, IBM MQ.

<b>Cons</b>:
- <b>Potential Performance Overhead</b>: The abstraction layer might introduce slight performance penalties if not optimized for each message queue.

### Available Examples:
I and my team, we standardize 9 GO libraries, of 7 message queues, and created these 9 samples. You can refer to these examples and see how easy to use:
#### RabbitMQ
- An open-source message broker that supports multiple messaging protocols. It provides features like message routing, persistence, and acknowledgment.
- RabbitMQ nodejs library is at [rabbitmq-ext](https://www.npmjs.com/package/rabbitmq-ext), to wrap and simplify [amqplib](https://www.npmjs.com/package/amqplib). The sample is at [rabbitmq-sample](https://github.com/typescript-tutorial/rabbitmq-sample)
- RabbitMQ GO library is at [rabbitmq](https://github.com/core-go/rabbitmq), to wrap and simplify [rabbitmq/amqp091-go](https://github.com/rabbitmq/amqp091-go). The sample is at [go-rabbit-mq-sample](https://github.com/project-samples/go-rabbit-mq-sample)
#### Apache Kafka
- A distributed streaming platform that handles high-throughput, low-latency mq-one. It is often used for building real-time data pipelines and streaming applications.
- Kafka nodejs library is at [kafka-plus](https://www.npmjs.com/package/kafka-plus), to wrap and simplify [kafkajs](https://www.npmjs.com/package/kafkajs). The sample is at [kafka-sample](https://github.com/typescript-tutorial/kafka-sample)
- Kafka GO library is at [kafka](https://github.com/core-go/kafka), to wrap and simplify 3 Kafka GO libraries: [segmentio/kafka-go](https://github.com/segmentio/kafka-go), [IBM/sarama](https://github.com/IBM/sarama) and [confluent](https://github.com/confluentinc/confluent-kafka-go). The sample is at [go-kafka-sample](https://github.com/project-samples/go-kafka-sample)
#### Amazon SQS (Simple Queue Service)
- A fully managed message queue service offered by AWS. It provides a reliable, scalable, and cost-effective way to decouple and coordinate distributed software systems and microservices.
- SQS GO library is at [sqs](https://github.com/core-go/sqs), to wrap and simplify [aws-sdk-go/service/sqs](https://github.com/aws/aws-sdk-go/tree/main/service/sqs). The sample is at [go-amazon-sqs-sample](https://github.com/project-samples/go-amazon-sqs-sample)
#### Google Cloud Pub/Sub
- A fully managed messaging service that allows for event-driven systems and real-time analytics on Google Cloud Platform.
- Pub/Sub nodejs library is at [google-pubsub](https://www.npmjs.com/package/google-pubsub), to wrap and simplify [@google-cloud/pubsub](https://www.npmjs.com/package/@google-cloud/pubsub). The sample is at [pubsub-sample](https://github.com/typescript-tutorial/pubsub-sample)
- Pub/Sub GO library is at [core-go/pubsub](https://github.com/core-go/pubsub), to wrap and simplify [go/pubsub](https://pkg.go.dev/cloud.google.com/go/pubsub). The sample is at [go-pubsub-sample](https://github.com/project-samples/go-pubsub-sample)
#### IBM MQ
- IBM MQ nodejs library is at [ibmmq-plus](https://www.npmjs.com/package/ibmmq-plus), to wrap and simplify [ibmmq](https://www.npmjs.com/package/ibmmq). The sample is at [ibmmq-sample](https://github.com/typescript-tutorial/ibmmq-sample)
- IBM MQ at [ibmmq](https://github.com/core-go/ibmmq), to wrap and simplify [ibmmq](https://github.com/ibm-messaging/mq-golang). The sample is at [go-ibm-mq-sample](https://github.com/project-samples/go-ibm-mq-sample)
#### Active MQ
- Active MQ nodejs library is at [activemq](https://www.npmjs.com/package/activemq), to wrap and simplify [amqplib](https://www.npmjs.com/package/amqplib). The sample is at [activemq-sample](https://github.com/typescript-tutorial/activemq-sample)
- Active MQ at [activemq](https://github.com/core-go/activemq), to wrap and simplify [go-stomp](https://github.com/go-stomp/stomp). The sample is at [go-active-mq-sample](https://github.com/project-samples/go-active-mq-sample)
#### NATS
- NATS nodejs library is at [nats-plus](https://www.npmjs.com/package/nats-plus), to wrap and simplify [nats](https://www.npmjs.com/package/nats). The sample is at [nats-sample](https://github.com/typescript-tutorial/nats-sample)
- NATS at [nats](https://github.com/core-go/nats), to wrap and simplify [nats.go](https://github.com/nats-io/nats.go). The sample is at [go-nats-sample](https://github.com/project-samples/go-nats-sample)

### Conclusion: Balancing Simplicity and Flexibility
Standardizing message publishing and consuming in Golang can significantly streamline your development process, especially in complex, distributed systems. It simplifies your code, makes it more maintainable, and makes it easier to switch between different message queues as your needs change. By adopting a standardized approach, you create a more resilient and adaptable system that can easily evolve as your project grows.

By also isolating technical parameters, you keep your business logic clean and focused, leading to better-structured and more maintainable code.

You might lose some advanced features, but the trade-off is worth it for the flexibility and simplicity you gain.
