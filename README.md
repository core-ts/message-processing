# message-processing

A small, transport-agnostic TypeScript library for processing messages, validating payloads, writing data, retrying failed operations, and handling messages that cannot be processed successfully.

The library is designed to sit between a message transport (such as NATS, RabbitMQ, Kafka, or a queue adapter) and application-specific processing logic. It provides reusable processing and retry functions, while the application supplies the actual message consumer, producer, persistence operation, validation function, and logging callbacks.

> **Scope:** This README describes the API and behavior in the supplied `message-processing` source. The implementation shown does not connect to a broker, create queues, schedule delayed messages, persist retry state, or implement validation rules. Those responsibilities belong to the application or its transport adapter.

## Contents

- [Core concepts](#core-concepts)
- [Processing flow](#processing-flow)
- [Quick start](#quick-start)
- [Processors](#processors)
- [Retry strategies](#retry-strategies)
- [Functions](#functions)
- [Types and aliases](#types-and-aliases)
- [Logging and message formatting](#logging-and-message-formatting)
- [Behavior and implementation notes](#behavior-and-implementation-notes)

## Core concepts

The library separates message transport from message processing:

- **Transport adapter:** receives or publishes messages. It is supplied by the application.
- **Processor:** optionally parses JSON, validates a payload, and calls the application write function.
- **Retry mechanism:** either repeats a failed write after configured delays or republishes the message with a retry-count attribute.
- **Error handler:** provides an application callback for messages that have reached an error path.
- **Logging callbacks:** allow the application to provide its own logger without coupling this library to a logging package.

The library uses generic types so the payload and the result of a producer callback can be defined by the application.

## Processing flow

### `Processor`

`Processor` is intended for a consumer that should process a message locally and optionally repeat the write operation after failures.

```text
Transport receives message
          |
          v
Processor.process(data, attributes)
          |
          v
Optional JSON parsing
          |
          v
Optional validation
     /          \
 invalid        valid
   |              |
 return 0      write(data)
                  |
             /         \
         success     failure  
            |           |
          result   configured retries?
                    /       \
                  yes        no
                   |          |
             timed retries  handleError
                   |          |
             result or -1   reject
```

### `RetryProcessor`

`RetryProcessor` is intended for a consumer whose failed write should be sent back through a producer callback for another processing attempt. It increments a string-valued retry counter in the message attributes before invoking that callback.

```text
Transport receives message
          |
          v
RetryProcessor.process(data, attributes)
          |
          v
Optional JSON parsing and validation
          |
          v
     write(data)
          |
       success --------------------> return write result
          |
       failure
          |
          v
     Increment retry-count attribute
          |
          +---- count <= limit ----> retry(data, attributes)
          |                            |
          |                         success: return 0
          |                         failure: reject
          |
          +---- count > limit -----> handleError(data, attributes)
                                       |
                                     reject
```

`RetryProcessor` does not implement the broker-specific retry queue or delay policy. The supplied `retry` callback decides how and where to publish the message. The transport adapter must preserve the attributes if the retry counter is to survive delivery.

## Quick start

The examples below assume the package is installed and imported as `message-processing`.

### Process a message with validation

```ts
import { Processor, ErrorMessage } from "message-processing"

interface User {
  id: string
  username: string
}

async function validateUser(user: User): Promise<ErrorMessage[]> {
  const errors: ErrorMessage[] = []

  if (!user.id) {
    errors.push({ field: "id", code: "required" })
  }

  if (!user.username) {
    errors.push({ field: "username", code: "required" })
  }

  return errors
}

const processor = new Processor<User, void>(
  async (user) => {
    await saveUser(user)
    return 1
  },
  validateUser,
  undefined,
  async (user, header) => {
    await sendToErrorHandler(user, header)
  },
  (message) => logger.error(message),
  (message) => logger.info(message),
)

// Called by the application's message-consumer callback.
await processor.process(user, messageHeaders)
```

The write callback returns a `number`. The library returns that number when the write succeeds. The example's `saveUser`, `sendToErrorHandler`, and `logger` are application-provided functions.

### Retry by republishing a failed message

```ts
import { RetryProcessor, ErrorMessage } from "message-processing"

interface Order {
  id: string
  total: number
}

const processor = new RetryProcessor<Order, void>(
  async (order) => {
    await saveOrder(order)
    return 1
  },
  async (order, header) => {
    // The transport adapter publishes the message and its updated headers.
    await publishForRetry(order, header)
  },
  async (order): Promise<ErrorMessage[]> => {
    const errors: ErrorMessage[] = []
    if (!order.id) {
      errors.push({ field: "id", code: "required" })
    }
    return errors
  },
  async (order, header) => {
    await publishToDeadLetterQueue(order, header)
  },
  (message) => logger.error(message),
  (message) => logger.info(message),
  3,               // maximum number of retry republishes
  "retryCount",    // attribute used to store the retry count
)

await processor.process(order, messageHeaders)
```

In this example, a failed write is republished while the incremented retry count is less than or equal to `3`. Once the incremented count exceeds the limit, the `handleError` callback is invoked and the processing call rejects with the original write error.

## Processors

### `Processor<T, R>`

```ts
new Processor<T, R>(
  write,
  validate?,
  retries?,
  handleError?,
  logError?,
  logInfo?,
  json?,
)
```

| Parameter | Type | Description |
|---|---|---|
| `write` | `(data: T) => Promise<number>` | Application operation performed for a valid message. |
| `validate` | `(obj: T) => Promise<ErrorMessage[]>` | Optional asynchronous validation callback. An empty array means no validation errors. |
| `retries` | `number[]` | Optional delay values used by `writeWithRetry` after write failures. |
| `handleError` | `(obj: T, header?: StringMap) => Promise<void>` | Optional callback invoked on the terminal write-error path. |
| `logError` | `(msg: string) => void` | Optional error logger. |
| `logInfo` | `(msg: string) => void` | Optional information logger. |
| `json` | `boolean` | JSON parsing is enabled by default. Pass `false` to disable it. |

`process(data, attributes?)` performs these steps:

1. Logs the received data when `logInfo` is provided.
2. If `data` is a string and JSON mode is enabled, parses it with `JSON.parse`.
3. Returns `-2` when JSON parsing fails.
4. Runs `validate` when supplied. If validation returns one or more errors, logs them and returns `0` without calling `write`.
5. Calls `write` directly through `writeOnce` when no retry delays are configured, or uses `writeWithRetry` when the retry array is non-empty.

The constructor's `R` type parameter is not used by the shown `Processor` implementation. The write callback and `process` result use `number`.

### `RetryProcessor<T, R>`

```ts
new RetryProcessor<T, R>(
  write,
  retry,
  validate?,
  handleError?,
  logError?,
  logInfo?,
  limitRetry?,
  retryCountName?,
  json?,
)
```

| Parameter | Type | Description |
|---|---|---|
| `write` | `(data: T) => Promise<number>` | Application operation attempted before republishing. |
| `retry` | `(data: T, header?: StringMap) => Promise<R>` | Application/transport callback used to republish a failed message. |
| `validate` | `(obj: T) => Promise<ErrorMessage[]>` | Optional asynchronous validation callback. |
| `handleError` | `(obj: T, header?: StringMap) => Promise<void>` | Optional callback used after the retry limit is exceeded. |
| `logError` | `(msg: string) => void` | Optional error logger. |
| `logInfo` | `(msg: string) => void` | Optional information logger. |
| `limitRetry` | `number` | Maximum retry republish count. Defaults to `0`. |
| `retryCountName` | `string` | Attribute key used for the retry counter. Defaults to `"retryCount"`. |
| `json` | `boolean` | JSON parsing is enabled by default. Pass `false` to disable it. |

`process(data, attributes?)` parses and validates in the same way as `Processor`, then delegates the write/retry decision to `write`.

When the write fails:

- The counter is read from `attributes[retryCountName]` when it contains a numeric string; otherwise it starts at zero.
- The counter is incremented and written back as a string.
- If the incremented counter is within `limitRetry`, the `retry` callback is invoked and `process` returns `0` when that callback succeeds.
- If the incremented counter exceeds `limitRetry`, `handleError` is called when supplied, and the original write error is thrown.
- If the retry callback fails, its error is thrown.

The attributes object is modified in place when the counter is updated. When no attributes object is provided, the implementation creates one internally; the caller does not receive that newly created object directly.

## Retry strategies

The library contains two different retry approaches. They solve different problems and should not be treated as interchangeable.

### 1. Timed retries of the same write operation

Use `writeWithRetry`, `writeTo`, `RetryWriter`, or `Processor` with a non-empty `retries` array when the same process should call the write function again after waiting.

```ts
import { createRetry, RetryWriter } from "message-processing"

const retryDelays = createRetry({
  1: 500,
  2: 1000,
  3: 3000,
})

const writer = new RetryWriter<User>(
  async (user) => {
    await saveUser(user)
    return 1
  },
  retryDelays,
  async (user) => {
    await recordFailedUser(user)
    return 0
  },
  (message) => logger.error(message),
)

await writer.write(user)
```

The retry array is used by the implementation as a sequence of wait values between attempts. See [Retry-array behavior](#retry-array-behavior) below for the exact attempt-count semantics.

### 2. Republish a failed message with a retry counter

Use `RetryProcessor` or the `write` function when a failed message should be handed back to a producer/transport callback. The callback receives the message and its updated string-valued header/attributes.

This approach allows the application to use a broker's retry subject, retry queue, or other routing convention, but the library itself does not select a destination or add a delay.

### `createRetry`

```ts
function createRetry(obj?: NumberMap): number[]
```

Creates a retry-delay array from a numeric-keyed object. The function reads keys starting at `1` and stops at the first missing, falsy, or non-number value. It reads at most 200 entries.

```ts
const delays = createRetry({
  1: 1000,
  2: 5000,
  3: 15000,
})
// [1000, 5000, 15000]
```

The keys must be consecutive starting from `1`. For example, an object with keys `1` and `3` produces an array containing only the value at key `1`.

### `writeWithRetry`

```ts
function writeWithRetry<T>(
  data: T,
  write: (data: T) => Promise<number>,
  retries: number[],
  handleError?: (data: T, header?: StringMap) => Promise<void>,
  logError?: (msg: string) => void,
): Promise<number>
```

Runs the write callback repeatedly until it succeeds or the retry loop is exhausted. It waits using `setTimeout` between attempts. If all attempts fail, it logs the final failure, invokes `handleError` when supplied, and rejects with a new `Error` containing the attempt count and last error.

In the supplied implementation, `retries.length` is the **total number of write attempts**, not the number of retries after an initial attempt. For an array of three values, the write callback can run three times and only the first two values are used as waits between attempts; the final array value is not used as a delay.

### `RetryWriter<T>` and `writeTo`

```ts
new RetryWriter<T>(
  write,
  retries,
  writeError?,
  logError?,
)
```

`RetryWriter` is a class wrapper around `writeTo`. Its `write(data)` method delegates to `writeTo` with the configured write callback, retry delays, fallback callback, and logger.

`writeTo` has this signature:

```ts
function writeTo<T>(
  data: T,
  write: (data: T) => Promise<number>,
  retries?: number[],
  writeError?: (data: T) => Promise<number>,
  logError?: (msg: string) => void,
): Promise<number>
```

When no retry delays are supplied, `writeTo` calls the write callback once. If it fails, it invokes `writeError` when supplied; otherwise it rethrows the error. When retry delays are supplied, it repeats the write according to the retry loop and invokes `writeError` after the last failed attempt when supplied.

### `RetrySender<T, R>` and `send`

```ts
new RetrySender<T, R>(
  send,
  retries,
  writeError?,
  logError?,
)
```

`RetrySender` is the producer-oriented counterpart to `RetryWriter`. Its `send(data, attributes?)` method delegates to the exported `send` function.

```ts
function send<T, R>(
  data: T,
  sendTo: (data: T, attributes?: StringMap) => Promise<R>,
  retries?: number[],
  writeError?: (data: T, attributes?: StringMap) => Promise<R>,
  logError?: (msg: string) => void,
): Promise<R>
```

The implementation retries the send callback using the same delay-loop structure as `writeTo`. The source currently does not forward the `attributes` argument to `sendTo` or `writeError` from this function; see [Known behavior to account for](#known-behavior-to-account-for).

## Functions

### `writeOnce`

```ts
function writeOnce<T>(
  writeTo: (data: T) => Promise<number>,
  data: T,
  attributes?: StringMap,
  handleError?: (data: T, header?: StringMap) => Promise<void>,
  logError?: (msg: string) => void,
): Promise<number>
```

Calls the write callback once. If it fails, it logs the data and error, invokes `handleError(data, attributes)` when supplied, and then rethrows the original write error. It does not retry.

### `write`

```ts
function write<T, R>(
  writeTo: (data: T) => Promise<number>,
  data: T,
  attributes?: StringMap,
  handleError?: (data: T, header?: StringMap) => Promise<void>,
  retry?: (data: T, header?: StringMap) => Promise<R>,
  limitRetry?: number,
  retryCountName?: string,
  logError?: (msg: string) => void,
  logInfo?: (msg: string) => void,
): Promise<number>
```

Attempts the write once. If it fails and a `retry` callback is supplied, it increments a retry counter in `attributes` and either invokes the retry callback or routes the message to `handleError` after the retry limit is exceeded.

- A successful initial write returns the write callback's number.
- A successful retry callback returns `0`.
- If no retry callback is supplied, the error handler is invoked when supplied and the original write error is rethrown.
- If the retry limit is exceeded, the error handler is invoked when supplied and the original write error is rethrown.
- If the retry callback fails, the retry callback's error is rethrown.

`retryCountName` defaults to `"retryCount"`; `limitRetry` defaults to `0` when it is falsy. The counter is stored as a string in the attributes object.

### `RetryService<T, R>`

```ts
new RetryService<T, R>(
  send: (data: T, attributes?: StringMap) => Promise<R>,
  logError?,
  logInfo?,
)
```

Provides a `retry(data, header?)` method that calls the configured send callback once. It logs a success message when the callback resolves and logs/rethrows the error when it rejects. Despite the class name, this class does not implement a retry loop itself.

### `ErrorHandler<T>`

```ts
new ErrorHandler<T>(logError?)
```

Provides `error(data, header?)`, which logs `Fail to consume message` when `data` is truthy and a logger is configured. The method resolves `Promise<void>`; it does not throw or persist the failed message.

### `toString`

```ts
function toString(value: any, attributes?: StringMap): string
```

Formats a value for log messages:

- Strings are returned as-is when there are no attributes.
- Non-string values are passed to `JSON.stringify` when there are no attributes.
- When attributes are present and non-empty, the serialized attributes are appended after a space.

This is a logging helper, not a general-purpose serializer or a safe serializer for circular objects.

## Types and aliases

### Message and callback types

| Export | Definition | Meaning |
|---|---|---|
| `RetryConfig` | `{ name: string; limit: number }` | Retry configuration shape. It is declared in the source but is not consumed by the functions/classes shown. |
| `StringMap` | `{ [key: string]: string }` | String-valued message headers or attributes. |
| `Handle<T>` | `(data: T, header?: StringMap) => Promise<number>` | Asynchronous message handler type. |
| `Process<T>` | `(data: T, header?: StringMap) => Promise<number>` | Processing callback type. |
| `Consume<T>` | `(handle: (data: T, header?: StringMap) => Promise<number>) => void` | Consumer-registration callback type. |
| `Produce<T, R>` | `(data: T) => Promise<R>` | Producer callback type. |
| `ErrorMessage` | `{ field: string; code: string; param?: string \| number \| Date; message?: string }` | Validation-error information shape. |
| `NumberMap` | `{ [key: number]: number }` | Numeric-keyed values used by `createRetry`. |

The following are aliases in the source; they do not add separate runtime behavior:

- Consumer aliases of `Consume<T>`: `Read<T>`, `Subscribe<T>`, `Receive<T>`, `Get<T>`, and `Fetch<T>`.
- Producer aliases of `Produce<T, R>`: `Write<T, R>`, `Publish<T, R>`, `Send<T, R>`, `Put<T, R>`, and `Set<T, R>`.

## Logging and message formatting

Logging is injected through optional callbacks with the shape `(message: string) => void`. The library does not depend on a specific logging library.

Common messages include:

- `Received message: ...`
- `Message is invalid: ...`
- `Fail to write ... Error: ...`
- `Retrying ...`
- `Write successfully after ... retries: ...`
- `Failed to write after ... retries: ...`
- `No more retry. Retry limitation: ...`
- `Fail to consume message: ...`

`Processor` and `RetryProcessor` log the received payload before attempting JSON parsing. When attributes are available, some error messages include them through `toString(data, attributes)`.

## Behavior and implementation notes

The following points describe the supplied implementation as written. They are important when integrating the library or writing tests around it.

### Return values are not a single universal status system

Different methods use `number` results for different purposes:

| Result | Meaning in the relevant code path |
|---|---|
| `-2` | `Processor.process` or `RetryProcessor.process` could not parse a string as JSON while JSON mode was enabled. |
| `0` | Validation failed; also returned after a successful republish in `write`; and may be a valid application write result. |
| `-1` | `Processor.process` caught an exhausted `writeWithRetry` failure. |
| Other number | Usually the value returned by the application write callback. |

`RetryProcessor.process` does not catch errors from the `write` helper, so write/retry failures reject its promise rather than being converted to `-1`.

### JSON parsing and TypeScript types

The processors parse a value only when it is a runtime string and JSON mode is enabled. Their `process` method is nevertheless declared with `data: T`, not `data: string | T`. Applications receiving raw JSON strings may need to perform an appropriate type conversion at the adapter boundary, or parse the payload before calling `process`.

JSON parsing is enabled unless the final constructor argument is explicitly `false`.

### Retry-array behavior

For `writeWithRetry`, `writeTo`, and `send`, the retry loop performs at most `retries.length` calls to the write/send callback. Values are used as waits between attempts, so the final array entry is not used as a delay. For example, `[100, 200, 300]` results in up to three attempts with waits of 100 ms and 200 ms between them.

An empty or missing retry array takes the one-attempt path in `writeTo` and `send`. `Processor` also uses `writeOnce` when its retry array is empty.

### Error-handler invocation in `writeWithRetry`

`writeWithRetry` calls `handleError(data)` after exhausting attempts but does not `await` the returned promise. Consequently, `writeWithRetry` does not wait for asynchronous error handling to finish before it rejects. The `attributes` argument received by `Processor.process` is also not passed to this `handleError` call.

By contrast, `writeOnce` and the exported `write` function await their error-handler callbacks.

### Header forwarding in `RetrySender` / `send`

Although `RetrySender.send` and the `sendTo` callback types accept `attributes`, the supplied `send` implementation does not pass attributes to `sendTo` or to `writeError`. Code that relies on the retry sender to preserve message headers should account for this behavior.

`RetryService.retry` is different: it forwards the supplied header to its configured send callback.

### Other source-level details

- `RetryService.retry` performs one send attempt; it does not use a delay array.
- `ErrorHandler.error` resolves after logging and does not itself move a message to a dead-letter destination.
- `RetryConfig` is exported as a type but is not used by the shown retry functions or processor constructors.
- `createRetry` stops at the first missing, falsy, or non-number entry and reads at most 200 indexed entries.
- `writeWithRetry` wraps the last failure in a new `Error`, so callers do not receive the original error object directly from that function.
- `writeOnce` and `write` rethrow the original write error on their terminal non-retry paths, unless an awaited `handleError` callback itself rejects.
- The library passes the message payload to application callbacks; it does not clone payloads or attributes before mutation.

## Integration guidance

When integrating this library with a message broker or application:

1. Keep broker-specific subscription and publishing code in the transport adapter.
2. Pass the processor method as the consumer's message handler, taking care to preserve the method context (the processor constructors bind `process`).
3. Define validation and persistence in application callbacks.
4. Decide whether failures should be retried locally with delays or republished through a retry callback.
5. Preserve string-valued attributes/headers when using `RetryProcessor`, since the retry count is stored there.
6. Define and test the application's handling for validation failures, exhausted retries, JSON parse failures, and dead-letter/error handling.
7. Verify the exact retry-attempt and header-forwarding behavior before depending on it in production.

## Examples:
- [redis-messaging-sample](https://github.com/typescript-tutorial/redis-messaging-sample): An example to consume message from Redis.
- [rabbitmq-sample](https://github.com/typescript-tutorial/rabbitmq-sample): An example to consume message from rabbitmq.
- [activemq-sample](https://github.com/typescript-tutorial/activemq-sample): An example to consume message from activemq.
- [pubsub-sample](https://github.com/typescript-tutorial/pubsub-sample): An example to consume message from pubsub.
- [ibmmq-sample](https://github.com/typescript-tutorial/ibmmq-sample): An example to consume message from ibmmq.
- [kafka-sample](https://github.com/typescript-tutorial/kafka-sample): An example to consume message from kafka.
- [nats-sample](https://github.com/typescript-tutorial/nats-sample): An example to consume message from nats.
- [sqs-sample](https://github.com/typescript-tutorial/sqs-sample): An example to consume message from AWS sqs.

## Related Projects

| Library | Responsibility                           |
|----------|------------------------------------------|
| [`health-service`](https://www.npmjs.com/package/health-service) | Health checks | 
| [`config-plus`](https://www.npmjs.com/package/config-plus) | Configuration |
| [`logger-core`](https://www.npmjs.com/package/logger-core) | Structured logging |
| [`validation-core`](https://www.npmjs.com/package/validation-core) | Data validation |
| [`rabbitmq-transport`](https://www.npmjs.com/package/rabbitmq-transport) | RabbitMQ transport and Health Check |
| [`activemq`](https://www.npmjs.com/package/activemq) | ActiveMQ transport and Health Check |
| [`kafka-plus`](https://www.npmjs.com/package/kafka-plus) | Kafka transport and Health Check |
| [`google-pubsub`](https://www.npmjs.com/package/google-pubsub) | Google Pubsub transport and Health Check |
| [`nats-plus`](https://www.npmjs.com/package/nats-plus) | NATS transport and Health Check |
| [`ibmmq-plus`](https://www.npmjs.com/package/ibmmq-plus) | IBM MQ transport and Health Check |
| [`redis-messaging`](https://github.com/core-ts/redis-messaging) | Redis Pubsub transport and Health Check |
| [`mysql2-core`](https://www.npmjs.com/package/mysql2-core) | MySQL access and Health Check |
| [`mongodb-kit`](https://www.npmjs.com/package/mongodb-kit) | MongoDB access and Health Check |

## License

MIT

# message-processing

A lightweight, transport-independent framework for building reliable message processing pipelines in TypeScript.

`message-processing` separates **message transport** from **message processing**, allowing you to build clean, testable, and production-ready event-driven applications.

The library works with any message broker, including:

- ActiveMQ: [activemq](https://www.npmjs.com/package/activemq), to wrap and simplify [rhea](https://www.npmjs.com/package/rhea)
- RabbitMQ: [rabbitmq-transport](https://www.npmjs.com/package/rabbitmq-transport), to wrap and simplify [amqplib](https://www.npmjs.com/package/amqplib)
- Apache Kafka: [kafka-plus](https://www.npmjs.com/package/kafka-plus), to wrap and simplify [kafkajs](https://www.npmjs.com/package/kafkajs)
- Google Pub/Sub: [google-pubsub](https://www.npmjs.com/package/google-pubsub), to wrap and simplify [@google-cloud/pubsub](https://www.npmjs.com/package/@google-cloud/pubsub)
- NATS: [nats-plus](https://www.npmjs.com/package/nats-plus), to wrap and simplify [nats](https://www.npmjs.com/package/nats)
- IBM MQ: [ibmmq-plus](https://www.npmjs.com/package/ibmmq-plus), to wrap and simplify [ibmmq](https://www.npmjs.com/package/ibmmq)
- Redis: [redis-messaging](https://github.com/core-ts/redis-messaging), to wrap and simplify [redis](https://www.npmjs.com/package/redis)
- Amazon SQS
- Azure Service Bus
- Custom message transports

The transport library is responsible for receiving and sending messages. This library is responsible for processing them.

# Why message-processing?
Most messaging libraries only provide APIs to publish and consume messages.

Production applications usually need much more:

- Deserialize messages
- Validate data
- Execute business logic
- Retry transient failures
- Retry after a delay
- Handle permanent failures
- Log processing
- Dead Letter Queue (DLQ)

Instead of implementing these concerns repeatedly in every consumer, `message-processing` provides reusable processing components.

### Examples:
- [redis-messaging-sample](https://github.com/typescript-tutorial/redis-messaging-sample): An example to consume message from Redis.
- [rabbitmq-sample](https://github.com/typescript-tutorial/rabbitmq-sample): An example to consume message from rabbitmq.
- [activemq-sample](https://github.com/typescript-tutorial/activemq-sample): An example to consume message from activemq.
- [pubsub-sample](https://github.com/typescript-tutorial/pubsub-sample): An example to consume message from pubsub.
- [ibmmq-sample](https://github.com/typescript-tutorial/ibmmq-sample): An example to consume message from ibmmq.
- [kafka-sample](https://github.com/typescript-tutorial/kafka-sample): An example to consume message from kafka.
- [nats-sample](https://github.com/typescript-tutorial/nats-sample): An example to consume message from nats.
- [sqs-sample](https://github.com/typescript-tutorial/sqs-sample): An example to consume message from AWS sqs.

---

# Architecture

## Processor (Immediate Retry)

`Processor` performs retries inside the current process. It is suitable for transient failures such as temporary database errors or short network interruptions.

```text
                    Message Broker
                           │
                           ▼
                     Message Consumer
                           │
                           ▼
                       Processor
                           │
                           ▼
                 JSON Deserialization
                           │
                           ▼
                  Message Validation
                           │
                         Valid? ────────────────────┐
                           │            No          │
                           │ Yes                    ▼
                           │                 Error Handler
                           ▼
                    Business Logic
                           │
                           ▼
                    Write to Database
                           │
             ┌─────────────┴─────────────┐
             │                           │
          Success                     Failure
             │                           │
             ▼                           ▼
            Done                     Immediate Retry
                                         │
                          ┌──────────────┴──────────────┐
                          │                             │
                       Success                  Retry Exhausted
                          │                             │
                          ▼                             ▼
                         Done                     Error Handler
```

---

## RetryProcessor (Retry Queue)

`RetryProcessor` republishes failed messages to a retry queue. It is designed for failures that are expected to last longer, such as cloud service outages or unavailable external systems.

```text
                    Message Broker
                           │
                           ▼
                    Message Consumer
                           │
                           ▼
                    RetryProcessor
                           │
                           ▼
                 JSON Deserialization
                           │
                           ▼
                   Message Validation
                           │
                         Valid? ──────────No──────────┐
                           │                          │
                           │ Yes                      ▼
                           │                    Error Handler
                           ▼
                    Business Logic
                           │
                           ▼
                    Write to destination (For example: Database)
                           │
             ┌─────────────┴─────────────┐
             │                           │
          Success                     Failure
             │                           │
             ▼                           ▼
            Done                 Increase Retry Count
                                         │
                                         ▼
                               Retry Count < Limit?
                                 │               │
                                 │ Yes           │ No
                                 │               │
                                 ▼               ▼
                    Publish to Retry Queue     Error Handler / Dead Letter Queue
                                 │      
                                 │
                                 ▼
                          Delayed Consumer
                                 │
                                 └───────────────► RetryProcessor
```

---

# Features

- Transport independent
- Automatic JSON deserialization
- Message validation
- Generic message processing
- Immediate retry
- Delayed retry using retry queues
- Dead Letter Queue support
- Configurable retry limits
- Retry count management
- Error handling
- Logging
- Strongly typed APIs

---

# Installation

```bash
npm install message-processing
```

or

```bash
yarn add message-processing
```


---

# Concepts

The library separates responsibilities into independent components.

| Component      | Responsibility                                                                             |
|----------------|--------------------------------------------------------------------------------------------|
| Processor      | Coordinates the processing pipeline, performs immediate retries inside the current process |
| RetryProcessor | Coordinates the processing pipeline, republishes failed messages to a retry queue          |
| validate       | Validates incoming messages                                                                |
| write          | Executes business logic                                                                    |
| retry          | Sends failed messages to a retry queue                                                     |
| handleError    | Handles permanently failed messages                                                        |
| RetryWriter    | Retries immediately with delays                                                            |
| RetrySender    | Retries sending operations                                                                 |

---

# Two Retry Strategies

The library supports two different retry models.

## 1. Processor

`Processor` performs immediate retries inside the current process.

This strategy is suitable for temporary failures such as:

- MySQL deadlock
- Temporary network timeout (For example: cloud services, such as Google Firestore)
- Database connection reset
- Short infrastructure interruptions

```
   Consumer
       ↓
   Processor
       ↓
 Business Logic
       ↓
   Database
       ↓
   Failure
       ↓
Retry immediately
       ↓
    Success
```

Example:

```ts
const processor = new Processor(
    writer,
    validator,
    [1000, 5000, 10000]
);
```

---

### Immediate Retry Configuration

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

### Delayed Retry Configuration

Delayed retries are usually much longer.

Example:

```ts
const retries = createRetry({
    1: 60000,
    2: 180000,
    3: 360000
});
```

This strategy avoids repeatedly retrying when an external service is unavailable.

---

## 2. RetryProcessor

`RetryProcessor` republishes failed messages to a retry queue.

This strategy is recommended when failures are expected to last longer.

Typical scenarios include:

- Google Firestore unavailable
- External REST API unavailable
- Third-party service outage
- Cloud infrastructure failure

Instead of retrying immediately, the message is published to a retry queue.

```
  Consumer
      ↓
RetryProcessor
      ↓
Business Logic
      ↓
   Failure
      ↓
 Retry Queue
      ↓
Delayed Consumer
      ↓
Business Logic
```

Retry counts are stored inside message headers.

Once the retry limit is exceeded, the message can be forwarded to a Dead Letter Queue.

Example:

```ts
const processor = new RetryProcessor(
    writer,
    retryService.retry,
    validator,
    errorHandler.error,
    console.error,
    console.log,
    5
);
```

---

# Retry Count

Retry queues automatically maintain retry counts.

```
    Message
       ↓
 retryCount = 1
       ↓
 retryCount = 2
       ↓
 retryCount = 3
       ↓
Dead Letter Queue
```

The retry header name is configurable.

Default:

```
retryCount
```

---

# Validation

Messages are validated before business logic executes.

```
Receive Message
       ↓
Deserialize JSON
       ↓
   Validate
       ↓
 Business Logic
```

Invalid messages never reach the database.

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

---

# Error Handling

Permanent failures can be handled by a custom error handler.

Typical implementations include:

- Dead Letter Queue
- Error database
- Audit log
- Notification service

Example:

```ts
const errorHandler = new ErrorHandler(console.error);
```

---

# Logging

Optional logging hooks are available throughout the processing pipeline.

```ts
console.log

console.error
```

or your own logging framework.

---

# Other Functions

## RetryWriter

`RetryWriter` wraps any write operation with retry logic.

```ts
const writer = new RetryWriter(
    saveOrder,
    [30000, 60000, 180000]
);

await writer.write(order);
```

---

## RetrySender

`RetrySender` wraps any send operation.

```ts
const sender = new RetrySender(
    publishOrder,
    [30000, 60000]
);

await sender.send(order);
```

---

## Dead Letter Handler

After the retry limit is exceeded, the library invokes the configured error handler.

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

# Transport Independence

The library has no dependency on any messaging system.

It can be used with:

- RabbitMQ
- Kafka
- ActiveMQ
- NATS
- Redis Streams
- Amazon SQS
- Google Pub/Sub
- Azure Service Bus

or any custom message transport.

---

# Typical Architecture

```
RabbitMQ Transport
        ↓
    Consumer
        ↓
    Processor
        ↓
  Business Logic
        ↓
     Writer
        ↓
   Destination (For example: Database)
```

or

```
Kafka Transport
       ↓
   Consumer
       ↓
 RetryProcessor
       ↓
 Business Logic
       ↓
  Retry Queue
       ↓
  Destination (For example: Database)
```

The processing layer remains identical regardless of the transport.

---

# Related Projects

| Library | Responsibility                           |
|----------|------------------------------------------|
| [`health-service`](https://www.npmjs.com/package/health-service) | Health checks | 
| [`config-plus`](https://www.npmjs.com/package/config-plus) | Configuration |
| [`logger-core`](https://www.npmjs.com/package/logger-core) | Structured logging |
| [`validation-core`](https://www.npmjs.com/package/validation-core) | Data validation |
| [`rabbitmq-transport`](https://www.npmjs.com/package/rabbitmq-transport) | RabbitMQ transport and Health Check |
| [`activemq`](https://www.npmjs.com/package/activemq) | ActiveMQ transport and Health Check |
| [`kafka-plus`](https://www.npmjs.com/package/kafka-plus) | Kafka transport and Health Check |
| [`google-pubsub`](https://www.npmjs.com/package/google-pubsub) | Google Pubsub transport and Health Check |
| [`nats-plus`](https://www.npmjs.com/package/nats-plus) | NATS transport and Health Check |
| [`ibmmq-plus`](https://www.npmjs.com/package/ibmmq-plus) | IBM MQ transport and Health Check |
| [`redis-messaging`](https://github.com/core-ts/redis-messaging) | Redis Pubsub transport and Health Check |
| [`mysql2-core`](https://www.npmjs.com/package/mysql2-core) | MySQL access and Health Check |
| [`mongodb-kit`](https://www.npmjs.com/package/mongodb-kit) | MongoDB access and Health Check |

---

# License

MIT
