# CoURIER

An asynchronous, in-memory message broker built with Python and `asyncio`.

Courier is a learning project focused on understanding how message brokers work internally. It implements message publishing, concurrent consumers, acknowledgement handling, retries, delayed delivery, dead-letter queues, message lifecycle management, and graceful shutdown.

The project is being developed incrementally, with an emphasis on understanding the underlying concepts, concurrency mechanisms, failure handling, and design decisions rather than relying on an existing message-broker framework.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Project Goals](#2-project-goals)
3. [Technology Stack](#3-technology-stack)
4. [Architecture Overview](#4-architecture-overview)
5. [Core Components](#5-core-components)
6. [Implementation History](#6-implementation-history)
7. [Message Lifecycle Management](#7-message-lifecycle-management)
8. [Message Acknowledgement](#8-message-acknowledgement)
9. [Retry Mechanism](#9-retry-mechanism)
10. [Delayed Message Queue](#10-delayed-message-queue)
11. [Dead Letter Queue](#11-dead-letter-queue)
12. [Concurrency and Synchronization](#12-concurrency-and-synchronization)
13. [Pending Message Tracking](#13-pending-message-tracking)
14. [Graceful Shutdown](#14-graceful-shutdown)
15. [Logging and Observability](#15-logging-and-observability)
16. [Message Processing Flow](#16-message-processing-flow)
17. [Current Implementation Status](#17-current-implementation-status)
18. [Limitations](#18-limitations)
19. [TODO and Future Improvements](#19-todo-and-future-improvements)

---

# 1. Project Overview

Courier is a lightweight asynchronous message broker implemented using Python's `asyncio` library.

The primary objective is to understand how a message broker manages messages throughout their lifecycle.

A producer publishes messages to the broker. The broker stores them in a queue, and multiple workers consume and process them concurrently.

If processing succeeds, the worker acknowledges the message. If processing fails, the broker schedules a retry. Messages that continue failing after the configured retry limit are moved into a Dead Letter Queue (DLQ).

The broker also tracks message states, prevents invalid state transitions, and waits for all published messages to reach a terminal state before shutting down.

### High-level capabilities

- Asynchronous message publishing.
- Multiple concurrent consumers.
- Message acknowledgement (ACK).
- Negative acknowledgement (NACK).
- In-flight message tracking.
- Retry handling.
- Delayed message delivery.
- Priority-based retry scheduling.
- Dead Letter Queue.
- Message failure metadata.
- Explicit message lifecycle states.
- State transition validation.
- Pending message tracking.
- Graceful shutdown.

---

# 2. Project Goals

The project is designed around the following learning objectives:

1. Understand how message brokers manage producers and consumers.
2. Understand asynchronous programming and concurrency using `asyncio`.
3. Learn how queues coordinate multiple workers.
4. Understand why message acknowledgement is necessary.
5. Implement retry mechanisms for failed message processing.
6. Understand exponential backoff and jitter.
7. Implement delayed message delivery.
8. Learn how synchronization primitives prevent race conditions.
9. Understand Dead Letter Queues and failure metadata.
10. Implement explicit message lifecycle management.
11. Understand queue accounting and task completion.
12. Build a reliable shutdown mechanism.
13. Gradually introduce production-oriented engineering practices.

---

# 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11+ | Main programming language |
| asyncio | Asynchronous execution and concurrency |
| asyncio.Queue | Main message queue |
| asyncio.PriorityQueue | Delayed retry queue |
| asyncio.Condition | Synchronization between scheduler and retry producer |
| asyncio.Task | Background worker and scheduler execution |
| dataclasses | Message data representation |
| Enum | Message lifecycle states |
| uuid | Unique message identifiers |
| datetime | Message timestamps and retry deadlines |

The project currently uses in-memory data structures. It does not depend on an external message broker or persistent database.

---

# 4. Architecture Overview

Courier consists of a producer, a broker, multiple workers, a delayed retry scheduler, and a Dead Letter Queue.

### Architecture

```mermaid
flowchart TD
    P[Producer] --> B[Message Broker]

    B --> MQ[Main Message Queue]

    MQ --> W1[Worker 1]
    MQ --> W2[Worker 2]
    MQ --> W3[Worker 3]

    W1 --> A[ACK / NACK]
    W2 --> A
    W3 --> A

    A -->|Success| C[Completed Messages]
    A -->|Failure with retries remaining| R[Delayed Retry Queue]
    A -->|Retry limit exceeded| D[Dead Letter Queue]

    R --> S[Retry Scheduler]
    S --> MQ
```

### Component responsibilities

**Producer**

Creates and publishes messages to the broker.

**Message Broker**

Manages the main queue, workers, in-flight messages, retry handling, and message completion.

**Main Message Queue**

Stores messages waiting to be processed.

**Workers**

Consume messages and execute the message-processing logic concurrently.

**Delayed Retry Queue**

Stores failed messages with their scheduled retry deadlines.

**Retry Scheduler**

Monitors the earliest retry deadline and returns eligible messages to the main queue.

**Dead Letter Queue**

Stores messages that cannot be processed after exhausting their retry attempts.

---

# 5. Core Components

## 5.1 Message

The `Message` dataclass represents an individual message handled by the broker.

Its fields include:

| Field | Purpose |
|---|---|
| `payload` | Actual message data |
| `id` | Unique UUID identifying the message |
| `created_at` | Message creation timestamp |
| `retry_count` | Number of retries performed |
| `last_error` | Most recent processing error |
| `failed_at` | Timestamp of the most recent failure |
| `next_retry_at` | Scheduled time for the next retry |
| `state` | Current lifecycle state |

The message identifier is generated automatically using UUID.

A simplified representation:

```python
@dataclass
class Message:
    payload: dict
    id: str
    created_at: datetime
    retry_count: int = 0
    last_error: str | None = None
    failed_at: datetime | None = None
    next_retry_at: datetime | None = None
    state: MessageState = MessageState.PENDING
```

The actual implementation uses default factories for generated values such as UUIDs and timestamps.

## 5.2 MessageQueue

The `MessageQueue` class is responsible for managing the broker's internal operations.

Its responsibilities include:

- Publishing messages.
- Consuming messages.
- Managing workers.
- Tracking in-flight messages.
- Acknowledging successful processing.
- Handling failed processing.
- Scheduling retries.
- Managing the DLQ.
- Tracking pending messages.
- Coordinating background tasks.
- Performing graceful shutdown.

## 5.3 Worker

Workers are asynchronous tasks responsible for processing messages.

Multiple workers operate concurrently and retrieve messages from the same main queue.

Each worker:

1. Requests a message from the broker.
2. Processes its payload.
3. Acknowledges successful processing.
4. Sends a negative acknowledgement when processing fails.

Worker cancellation is handled separately from ordinary processing exceptions.

---

# 6. Implementation History

This section documents the development stages and the improvements introduced along the way.

## Stage 1: Basic Message Queue

The project started with a simple asynchronous queue.

The initial implementation introduced:

- A message representation.
- A main `asyncio.Queue`.
- A publishing operation.
- A consuming operation.

The producer could publish messages, and workers could retrieve them.

At this stage, the broker did not have retry handling or acknowledgement management.

## Stage 2: Multiple Concurrent Workers

The next improvement was introducing multiple workers.

Instead of processing messages sequentially, the broker could now process several messages concurrently.

Workers were created using asynchronous tasks.

Conceptually:

```python
workers = [
    asyncio.create_task(worker())
    for _ in range(worker_count)
]
```

The main queue distributes available messages among workers.

This introduced the first important concurrency concept in the project: multiple consumers can work independently while sharing the same queue.

## Stage 3: Message Acknowledgement

A message being consumed does not necessarily mean it has been successfully processed.

This distinction led to the introduction of ACK and NACK.

### ACK

An acknowledgement indicates that the message was processed successfully.

### NACK

A negative acknowledgement indicates that processing failed.

The broker uses these operations to determine whether a message should be considered completed or handled again.

## Stage 4: In-Flight Message Tracking

An in-flight message is a message that has been removed from the main queue and is currently being processed by a worker.

The broker introduced:

```python
self.inflight_messages = {}
```

Messages are stored using their unique IDs as dictionary keys.

This provides a central location for tracking messages currently being processed.

It also helps prevent duplicate acknowledgement operations.

For example, ACK or NACK operations can first check whether the message exists in the in-flight dictionary.

After processing reaches an appropriate outcome, the message is removed from this dictionary.

## Stage 5: Retry Handling

The next improvement was handling temporary processing failures.

Instead of immediately discarding failed messages, the broker attempts to process them again.

A retry counter was introduced:

```python
MAX_RETRIES = 3
```

The retry counter is incremented when another attempt is scheduled.

With three allowed retries, a message can have:

- One initial attempt.
- First retry.
- Second retry.
- Third retry.

This means a maximum of four processing attempts.

Once the retry limit is exhausted, the message is moved to the DLQ.

## Stage 6: Failure Metadata

Retry handling introduced another requirement: understanding why messages failed.

The following fields were introduced:

```python
last_error: str | None = None
failed_at: datetime | None = None
```

These fields provide useful debugging information.

`last_error` stores the most recent processing error.

`failed_at` stores the timestamp of the most recent failure.

This information is particularly useful when inspecting messages in the Dead Letter Queue.

## Stage 7: Dead Letter Queue

A Dead Letter Queue was introduced to store messages that cannot be processed successfully within the configured retry limit.

The broker maintains a separate queue:

```python
self.dlq = asyncio.Queue()
```

When a message exhausts its retry attempts, it is moved into this queue instead of being retried indefinitely.

This provides a way to inspect failed messages separately from messages still being processed.

## Stage 8: Delayed Retry Mechanism

An immediate retry can cause problems when a downstream operation is temporarily unavailable.

For example, repeatedly retrying a failed operation without waiting can create unnecessary processing pressure.

To address this, the broker introduced delayed retry scheduling.

A message is no longer immediately returned to the main queue after a failure.

Instead, it is scheduled for a future retry.

The implementation introduced:

```python
self.delayed_queue = asyncio.PriorityQueue()
```

Each delayed entry contains:

```python
(
    retry_at.timestamp(),
    message.id,
    message
)
```

The timestamp determines the retry deadline.

The message ID acts as a tie-breaker when two entries have identical timestamps.

The message itself is stored as the final tuple element.

## Stage 9: Retry Scheduler

A separate asynchronous scheduler was introduced to monitor delayed messages.

Its responsibility is to:

1. Wait until a delayed message becomes available.
2. Inspect the earliest retry deadline.
3. Calculate the remaining delay.
4. Wait until the deadline if necessary.
5. Remove the eligible message from the delayed queue.
6. Return the message to the main queue.

This allows workers to continue processing other messages while failed messages wait for their retry deadlines.

The scheduler uses the priority queue to determine which message should become eligible first.

## Stage 10: Scheduler Synchronization

A synchronization problem appeared when the scheduler was waiting for a retry deadline.

Suppose the scheduler is waiting for a message scheduled several seconds later.

A new message might arrive with an earlier retry deadline.

Without synchronization, the scheduler could continue sleeping until the old deadline.

To solve this, the implementation introduced:

```python
self.retry_condition = asyncio.Condition()
```

The retry scheduler waits on this condition.

When a new delayed message is scheduled, the producer notifies the condition.

The scheduler wakes up and checks the earliest deadline again.

The implementation also uses `asyncio.wait_for()` to wait for the remaining time until a retry becomes eligible.

This ensures that a newly scheduled earlier message can be considered without unnecessarily waiting for the previous deadline.

**Implementation note:** The current learning implementation accesses the priority queue's internal `_queue` attribute to inspect its earliest item. This is a private implementation detail and should eventually be replaced with a safer abstraction.

## Stage 11: Pending Message Tracking

Another issue appeared when waiting for all messages to finish.

The main queue's `join()` method only accounts for unfinished tasks associated with that queue.

However, a message scheduled for delayed retry is temporarily outside the main queue.

Therefore, the main queue may appear empty even though messages are still waiting in the delayed queue.

To solve this, the broker introduced a separate pending-message counter.

```python
self.pending_messages = 0
self.pending_condition = asyncio.Condition()
```

The broker provides three important operations:

- `register_message()`
- `complete_message()`
- `wait_until_all_done()`

When a new message is published, the pending counter is incremented.

When a message reaches a terminal state, the counter is decremented.

A message waiting for retry remains pending.

The broker can therefore wait until every published message has reached a terminal outcome.

## Stage 12: Graceful Shutdown

The broker was improved to avoid stopping workers while messages were still being processed or waiting for retries.

The shutdown sequence waits for all pending messages to finish.

After completion, background tasks are stopped.

The intended shutdown order is:

1. Wait for all published messages to reach terminal states.
2. Stop worker tasks.
3. Stop the retry scheduler.
4. Wait for background tasks to finish.

This prevents normal shutdown from abandoning messages that are still waiting for delayed retry.

## Stage 13: Explicit Message Lifecycle Management

A message previously had no explicit state describing where it was in the broker.

To improve this, an enumeration was introduced.

```python
class MessageState(str, Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    RETRY_WAIT = "RETRY_WAIT"
    COMPLETED = "COMPLETED"
    DEAD_LETTERED = "DEAD_LETTERED"
```

The `Message` dataclass now includes:

```python
state: MessageState = MessageState.PENDING
```

This makes the message lifecycle explicit.

The broker updates the state whenever a message changes its position in the processing workflow.

## Stage 14: State Transition Validation

Simply storing a message state is not enough.

The broker should also prevent invalid transitions.

For example:

- A completed message should not return to processing.
- A dead-lettered message should not be retried automatically.
- A pending message should not directly become completed.

An allowed transition mapping was introduced.

```python
ALLOWED_TRANSITIONS = {
    MessageState.PENDING: {
        MessageState.PROCESSING
    },

    MessageState.PROCESSING: {
        MessageState.COMPLETED,
        MessageState.RETRY_WAIT,
        MessageState.DEAD_LETTERED
    },

    MessageState.RETRY_WAIT: {
        MessageState.PENDING
    },

    MessageState.COMPLETED: set(),

    MessageState.DEAD_LETTERED: set()
}
```

The `Message` class now has a centralized transition method:

```python
def transition_to(self, new_state: MessageState):
    allowed_states = ALLOWED_TRANSITIONS[self.state]

    if new_state not in allowed_states:
        raise ValueError(
            f"Invalid state transition: "
            f"{self.state.value} -> {new_state.value}"
        )

    old_state = self.state
    self.state = new_state

    print(
        f"[STATE_CHANGE] message_id={self.short_id} "
        f"{old_state.value} -> {new_state.value}"
    )
```

The exact implementation may include additional formatting, but the important design decision is that state changes go through one validation method.

This prevents individual broker methods from modifying lifecycle states without validation.

## Stage 15: Centralized Message ID Formatting

The broker originally displayed complete UUIDs in logs.

This made log output unnecessarily long.

A computed property was introduced:

```python
@property
def short_id(self) -> str:
    return self.id[-6:]
```

The broker can now use:

```python
message.short_id
```

for human-readable logs.

The original UUID remains unchanged and continues to be used for internal tracking, dictionary keys, and message identification.

This separates internal identity from log presentation.

---

# 7. Message Lifecycle Management

The current message lifecycle is:

```mermaid
stateDiagram-v2
    [*] --> PENDING: Publish

    PENDING --> PROCESSING: Consume

    PROCESSING --> COMPLETED: ACK

    PROCESSING --> RETRY_WAIT: NACK with retries remaining

    RETRY_WAIT --> PENDING: Retry scheduler

    PROCESSING --> DEAD_LETTERED: Retry limit exceeded

    COMPLETED --> [*]
    DEAD_LETTERED --> [*]
```

### State descriptions

| State | Description |
|---|---|
| PENDING | Message is waiting in the main queue |
| PROCESSING | A worker is processing the message |
| RETRY_WAIT | Message is waiting for its retry deadline |
| COMPLETED | Message was successfully processed |
| DEAD_LETTERED | Message exhausted its retry attempts |

### Where transitions happen

| Operation | State transition |
|---|---|
| Publish | Initial state is PENDING |
| Consume | PENDING → PROCESSING |
| Schedule retry | PROCESSING → RETRY_WAIT |
| Retry scheduler | RETRY_WAIT → PENDING |
| ACK | PROCESSING → COMPLETED |
| Terminal NACK | PROCESSING → DEAD_LETTERED |

Newly created messages already start in PENDING, so publishing does not need to perform a redundant PENDING-to-PENDING transition.

---

# 8. Message Acknowledgement

Acknowledgement is responsible for informing the broker about the outcome of message processing.

## ACK flow

When processing succeeds:

1. Verify that the message is currently in flight.
2. Remove it from in-flight tracking.
3. Transition its state to COMPLETED.
4. Mark the main queue task as done.
5. Decrement the pending-message counter.

## NACK flow

When processing fails:

1. Verify that the message is currently in flight.
2. Remove it from in-flight tracking.
3. Check whether another retry is allowed.
4. If another retry is allowed, schedule delayed delivery.
5. Otherwise, move the message to the DLQ.
6. Mark the current main queue task as done.
7. Decrement the pending counter only if the message has reached a terminal state.

An important distinction is that scheduling another retry does not complete the message.

The pending counter must remain unchanged while a message is waiting for retry.

---

# 9. Retry Mechanism

Retry handling allows the broker to recover from temporary processing failures.

The current configuration includes:

```python
MAX_RETRIES = 3
```

This permits three retries after the initial attempt.

### Retry flow

```mermaid
flowchart TD
    A[Worker processes message] --> B{Processing successful?}

    B -->|Yes| C[ACK]
    C --> D[COMPLETED]

    B -->|No| E{Retries remaining?}

    E -->|Yes| F[Increment retry count]
    F --> G[Schedule delayed retry]
    G --> H[RETRY_WAIT]

    H --> I[Retry scheduler]
    I --> J[PENDING]
    J --> A

    E -->|No| K[Move to DLQ]
    K --> L[DEAD_LETTERED]
```

The broker does not immediately retry failed messages.

Instead, it delegates retry scheduling to the delayed queue and scheduler.

This prevents one repeatedly failing message from occupying a worker continuously.

---

# 10. Delayed Message Queue

The delayed queue is implemented using `asyncio.PriorityQueue`.

Its purpose is to store messages according to their retry deadlines.

Each entry contains:

```python
(
    retry_timestamp,
    message_id,
    message
)
```

The priority queue ensures that the earliest retry deadline is considered first.

The scheduler checks the earliest entry and determines whether it is ready for delivery.

### Why a separate queue?

Without a separate delayed queue, workers could repeatedly retrieve messages that are not yet eligible for retry.

A dedicated delayed queue allows workers to continue processing other available messages.

### Retry scheduler synchronization

The scheduler uses `asyncio.Condition` to coordinate with code scheduling new retries.

The condition is particularly important when a newly scheduled message has an earlier deadline than the message currently being awaited.

The scheduler wakes up, reevaluates the queue, and selects the earliest eligible deadline.

---

# 11. Dead Letter Queue

The Dead Letter Queue stores messages that cannot be processed successfully after exhausting their retry attempts.

The DLQ is separate from the main queue.

It preserves the message payload and its associated failure metadata.

A DLQ message can contain:

```python
{
    "payload": {
        "customer": "Sam",
        "destination": "Mumbai",
        "package": "Mouse"
    },
    "retry_count": 3,
    "last_error": "Processing failed",
    "failed_at": "failure timestamp",
    "state": "DEAD_LETTERED"
}
```

The actual message also retains its unique ID, creation timestamp, and other fields.

### Why use a DLQ?

- Prevents endlessly retrying permanently failing messages.
- Keeps failed messages separate from normal processing.
- Preserves failure information for debugging.
- Provides a foundation for future message inspection and replay functionality.

---

# 12. Concurrency and Synchronization

Concurrency is one of the most important aspects of Courier.

The broker uses multiple asynchronous workers and a separate retry scheduler.

Several synchronization mechanisms are involved.

## 12.1 asyncio.Queue

The main queue distributes messages among workers.

It also maintains unfinished-task accounting through `put()` and `task_done()`.

## 12.2 asyncio.PriorityQueue

The delayed queue orders retry entries by their scheduled timestamps.

## 12.3 asyncio.Condition

Conditions coordinate access between asynchronous tasks that need to wait for specific changes.

The project currently uses conditions for:

- Retry scheduler notifications.
- Pending-message completion notifications.

## 12.4 asyncio.wait_for

The retry scheduler uses `asyncio.wait_for()` to wait for a retry deadline without blocking the event loop.

## 12.5 Task cancellation

Workers and background tasks are stopped using asynchronous task cancellation.

`asyncio.CancelledError` is handled separately from ordinary processing exceptions.

Cancellation should be propagated rather than treated as an ordinary message-processing failure.

---

# 13. Pending Message Tracking

The pending-message counter is responsible for tracking messages that have been published but have not yet reached a terminal state.

The basic accounting rules are:

| Event | Pending counter |
|---|---|
| New message published | +1 |
| Message scheduled for retry | No change |
| Message returned from delayed queue | No change |
| Message successfully acknowledged | -1 |
| Message moved to DLQ | -1 |

The broker uses a condition to notify shutdown logic when the counter reaches zero.

Conceptually:

```python
async def wait_until_all_done(self):
    async with self.pending_condition:
        while self.pending_messages > 0:
            await self.pending_condition.wait()
```

The loop is important because a condition notification does not guarantee that the required condition remains true.

The pending counter is separate from `asyncio.Queue`'s unfinished-task counter.

These two mechanisms solve different problems.

---

# 14. Graceful Shutdown

The broker should not terminate simply because the main queue becomes empty.

A message may still be:

- Processing inside a worker.
- Waiting in the delayed retry queue.
- Scheduled for another processing attempt.

The pending-message tracker accounts for these situations.

The shutdown procedure waits until all published messages have reached a terminal state.

Only then are workers and background tasks stopped.

This is a graceful shutdown for normal operation, not a guarantee of recovery after an unexpected process crash.

---

# 15. Logging and Observability

Logging has been improved throughout development to make the broker easier to inspect.

Current log categories include:

| Log prefix | Purpose |
|---|---|
| `[QUEUE]` | Message publishing |
| `[STATE_CHANGE]` | Message lifecycle transitions |
| `[WORKER]` | Worker processing information |
| `[RETRY_SCHEDULED]` | Retry scheduling |
| `[READY_STATE]` | Message returned to the main queue |
| `[ACK]` | Successful processing |
| `[NACK]` | Failed processing |
| `[MOVE_TO_DLQ]` | Message moved to the DLQ |
| `[SHUTDOWN]` | Shutdown progress |

### Short message IDs

The broker uses a centralized `short_id` property for log output.

This avoids repeatedly slicing UUID strings throughout the codebase.

The complete UUID remains available for internal operations.

### Lifecycle logging

State transitions are logged centrally through `transition_to()`.

This provides a consistent record of message state changes.

The current implementation uses `print()` for logging. A structured logging system is a future improvement.

---

# 16. Message Processing Flow

The following diagram shows the complete high-level flow of a message through the broker.

```mermaid
flowchart TD
    A[Create Message] --> B[Publish Message]
    B --> C[Register Pending Message]
    C --> D[Main Queue]

    D --> E[Worker Consumes Message]
    E --> F[Transition to PROCESSING]

    F --> G[Execute Processing Logic]

    G --> H{Processing Result}

    H -->|Success| I[ACK]
    I --> J[Transition to COMPLETED]
    J --> K[Complete Pending Message]

    H -->|Failure| L[Record Failure Metadata]
    L --> M{Retry Limit Reached?}

    M -->|No| N[Increment Retry Count]
    N --> O[Schedule Delayed Retry]
    O --> P[Delayed Priority Queue]
    P --> Q[Retry Scheduler]
    Q --> R[Return to Main Queue]
    R --> E

    M -->|Yes| S[Move to DLQ]
    S --> T[Transition to DEAD_LETTERED]
    T --> K

    K --> U{All Messages Complete?}
    U -->|No| V[Continue Processing]
    V --> D
    U -->|Yes| W[Graceful Shutdown]
```

---

# 17. Current Implementation Status

The following features have been implemented in the current development version.

| Feature | Status |
|---|---|
| Basic message representation | Implemented |
| Asynchronous message publishing | Implemented |
| Main message queue | Implemented |
| Multiple concurrent workers | Implemented |
| In-flight message tracking | Implemented |
| ACK/NACK | Implemented |
| Retry count | Implemented |
| Failure metadata | Implemented |
| Dead Letter Queue | Implemented |
| Delayed retry queue | Implemented |
| Priority-based retry scheduling | Implemented |
| Retry scheduler | Implemented |
| Scheduler synchronization | Implemented |
| Pending-message tracking | Implemented |
| Graceful shutdown | Implemented |
| Explicit message states | Implemented |
| State transition validation | Implemented |
| Centralized short message IDs | Implemented |
| Lifecycle transition logging | Implemented |

The implementation has been exercised using multiple workers and simulated processing failures.

One observed run processed six messages:

- Four messages reached COMPLETED.
- Two messages reached DEAD_LETTERED.
- Both dead-lettered messages exhausted three retries.
- The retry scheduler returned eligible messages to the main queue.
- The broker completed its shutdown sequence.

This verifies the observed execution paths, but automated tests are still required.

---

# 18. Limitations

Courier is currently an in-memory learning implementation.

It is not yet a production-ready distributed message broker.

### 18.1 No message persistence

Messages exist in memory.

If the Python process crashes or the machine restarts, queued messages, delayed messages, and DLQ entries are lost.

### 18.2 No distributed execution

The broker currently operates within one Python process.

It does not support multiple broker instances sharing a message store.

### 18.3 No persistent acknowledgement records

ACK/NACK information is not stored in a durable database.

### 18.4 No message visibility or management API

There is currently no external interface for inspecting queues, workers, message states, or DLQ entries.

### 18.5 Limited observability

The implementation primarily uses console output.

It does not yet provide structured logging, metrics, tracing, or a monitoring dashboard.

### 18.6 No automated test suite

The broker has been exercised through manual execution and simulated failures.

Unit tests, integration tests, and concurrency-focused tests still need to be implemented.

### 18.7 Private priority queue access

The scheduler currently accesses the internal `_queue` attribute of `asyncio.PriorityQueue` to inspect the earliest retry entry.

This is an implementation detail rather than a public API and should eventually be encapsulated or replaced.

---

# 19. TODO and Future Improvements

The following roadmap contains the improvements that remain to be implemented.

## Phase 1: Retry Policy Improvements

- [ ] Introduce a maximum backoff delay.
- [ ] Verify and refine exponential backoff and jitter behavior.
- [ ] Introduce error classification.
- [ ] Distinguish transient errors from permanent errors.
- [ ] Allow permanent failures to move directly to the DLQ.
- [ ] Improve retry metadata and logs.
- [ ] Define and test retry policy edge cases.

## Phase 2: Message Reliability

- [ ] Add protection against duplicate message publication where appropriate.
- [ ] Review duplicate ACK/NACK handling.
- [ ] Review worker failure and unexpected cancellation scenarios.
- [ ] Define behavior for messages abandoned during unexpected worker failure.
- [ ] Review pending-counter consistency under exceptional conditions.
- [ ] Define message replay semantics.
- [ ] Add a mechanism to inspect and replay DLQ messages.

## Phase 3: Testing

- [ ] Unit tests for the Message class.
- [ ] Unit tests for lifecycle transitions.
- [ ] Tests for valid and invalid state transitions.
- [ ] Tests for publishing and consuming.
- [ ] Tests for ACK/NACK.
- [ ] Tests for retry count and retry limits.
- [ ] Tests for delayed retry scheduling.
- [ ] Tests for earlier retry deadlines arriving while the scheduler waits.
- [ ] Tests for DLQ behavior.
- [ ] Tests for pending-message accounting.
- [ ] Tests for graceful shutdown.
- [ ] Tests for worker cancellation.
- [ ] Integration tests with multiple workers.
- [ ] Concurrency and race-condition tests.

## Phase 4: Code Quality and Architecture

- [ ] Replace `print()` statements with Python's `logging` module.
- [ ] Introduce configurable broker settings.
- [ ] Improve separation between broker logic and message-processing logic.
- [ ] Encapsulate delayed queue scheduling operations.
- [ ] Remove reliance on private `asyncio.PriorityQueue` internals.
- [ ] Improve type annotations.
- [ ] Add meaningful exception classes.
- [ ] Review state transition and queue accounting responsibilities.
- [ ] Add documentation for public methods.

## Phase 5: Observability

- [ ] Add structured logging.
- [ ] Add message processing duration metrics.
- [ ] Add retry count metrics.
- [ ] Add queue depth metrics.
- [ ] Add in-flight message metrics.
- [ ] Add DLQ size metrics.
- [ ] Add worker status reporting.
- [ ] Add broker health information.

## Phase 6: Persistence

- [ ] Introduce persistent message storage.
- [ ] Persist message lifecycle information.
- [ ] Persist retry deadlines.
- [ ] Persist DLQ messages.
- [ ] Recover pending messages after restart.
- [ ] Recover delayed messages after restart.
- [ ] Define crash recovery and consistency behavior.

## Phase 7: Advanced Broker Features

- [ ] Configurable worker count.
- [ ] Queue capacity and backpressure.
- [ ] Message priority support.
- [ ] Message expiration and TTL.
- [ ] Multiple named queues.
- [ ] Consumer registration and management.
- [ ] Message filtering and routing.
- [ ] Configurable retry policies per queue.
- [ ] Message replay and redelivery controls.

## Phase 8: Deployment and Documentation

- [ ] Dockerize the broker.
- [ ] Add a Docker Compose development environment if required.
- [ ] Add CI pipeline.
- [ ] Add automated test execution in CI.
- [ ] Add deployment documentation.
- [ ] Add configuration documentation.
- [ ] Document architecture decisions.
- [ ] Document operational limitations.

---

## Development Philosophy

Courier is being built incrementally.

Each new feature should solve a clearly identified problem and should be understood before moving to the next implementation stage.

The project prioritizes:

1. Understanding asynchronous execution.
2. Correct message lifecycle management.
3. Reliable failure handling.
4. Correct concurrency and synchronization.
5. Maintainable architecture.
6. Automated verification.
7. Gradual introduction of production engineering practices.

The objective is not to reproduce the entire feature set of an established message broker immediately. It is to build a working understanding of the underlying systems, improve the implementation step by step, and eventually develop a more reliable and extensible broker.