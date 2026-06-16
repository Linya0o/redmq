# RedMQ Python

A Python implementation of a lightweight message queue based on Redis Streams, ported from the Go [redmq](https://github.com/xiaoxuxiansheng/redmq) project.

## Features

- **Message Production & Consumption**: Send and receive messages via Redis Streams
- **Consumer Groups**: Support for multiple consumers in a group for parallel processing
- **Automatic Retry**: Configurable retry limits for failed message processing
- **Dead Letter Queue**: Automatic delivery of failed messages to dead letter handling
- **Thread-safe**: Consumer runs in a background thread with graceful shutdown

## Installation

```bash
pip install redis>=4.0.0
```

## Quick Start

### 1. Setup Redis Client

```python
from redmq import RedisClient

# Connect to Redis
client = RedisClient(
    host='localhost',
    port=6379,
    password=None,  # Optional
    db=0,
)

# Or connect via URL
# client = RedisClient.from_url('redis://localhost:6379/0')
```

### 2. Create a Topic and Consumer Group

```python
# Create a consumer group (run once before starting consumers)
client.xgroup_create(topic='my_topic', group_id='my_group')
```

### 3. Produce Messages

```python
from redmq import Producer, WithMsgQueueLen

# Create producer with custom queue length
producer = Producer(client, WithMsgQueueLen(1000))

# Send a message
msg_id = producer.send_msg(
    topic='my_topic',
    key='data',
    value='{"message": "Hello, World!"}',
)
print(f"Message sent with ID: {msg_id}")

# Send multiple messages
messages = [
    ('key1', 'value1'),
    ('key2', 'value2'),
]
msg_ids = producer.send_messages('my_topic', messages)
```

### 4. Consume Messages

```python
from redmq import Consumer, WithMaxRetryLimit, WithReceiveTimeout

def handle_message(msg):
    """Callback function to process received messages."""
    print(f"Received message: {msg.key} = {msg.val}")
    # Process your message here
    # Raise an exception if processing fails (will trigger retry)

# Create consumer with custom options
consumer = Consumer(
    client=client,
    topic='my_topic',
    group_id='my_group',
    consumer_id='consumer_1',
    callback=handle_message,
    WithMaxRetryLimit(5),      # Retry up to 5 times before dead letter
    WithReceiveTimeout(2.0),   # 2 second timeout for receiving messages
)

# Consumer runs in background thread
# Wait or do other work...
import time
time.sleep(60)

# Stop the consumer when done
consumer.stop()
```

### 5. Custom Dead Letter Handler

```python
from redmq import DeadLetterMailbox, MsgEntity

class MyDeadLetterHandler(DeadLetterMailbox):
    def deliver(self, msg: MsgEntity) -> None:
        # Custom handling for failed messages
        print(f"Message {msg.msg_id} failed after max retries")
        # Send to external monitoring, store in database, etc.

# Use custom dead letter handler
consumer = Consumer(
    client=client,
    topic='my_topic',
    group_id='my_group',
    consumer_id='consumer_1',
    callback=handle_message,
    WithDeadLetterMailbox(MyDeadLetterHandler()),
)
```

## Configuration Options

### Producer Options

| Option | Function | Default | Description |
|--------|----------|---------|-------------|
| Queue Length | `WithMsgQueueLen(n)` | 500 | Maximum messages in stream |

### Consumer Options

| Option | Function | Default | Description |
|--------|----------|---------|-------------|
| Receive Timeout | `WithReceiveTimeout(seconds)` | 2.0s | Timeout for receiving messages |
| Max Retry Limit | `WithMaxRetryLimit(n)` | 3 | Retries before dead letter |
| Dead Letter Mailbox | `WithDeadLetterMailbox(mailbox)` | Logger | Custom dead letter handler |
| Dead Letter Timeout | `WithDeadLetterDeliverTimeout(seconds)` | 1.0s | Timeout for dead letter delivery |
| Handle Timeout | `WithHandleMsgsTimeout(seconds)` | 1.0s | Timeout for message handling |

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│  Producer   │────▶│ Redis Stream │────▶│  Consumer   │
│             │     │   (Topic)    │     │   (Group)   │
└─────────────┘     └──────────────┘     └─────────────┘
                           │                    │
                           │                    ▼
                           │            ┌──────────────┐
                           │            │ Retry Logic  │
                           │            └──────────────┘
                           │                    │
                           │                    ▼
                           │            ┌──────────────┐
                           └───────────▶│ Dead Letter  │
                                        │   Queue      │
                                        └──────────────┘
```

## API Reference

### RedisClient

```python
RedisClient(host='localhost', port=6379, password=None, db=0, ...)
```

- `xadd(topic, key, value, max_len)`: Add message to stream
- `xack(topic, group_id, msg_id)`: Acknowledge message
- `xreadgroup(group_id, consumer_id, topic, timeout_ms)`: Read new messages
- `xreadgroup_pending(group_id, consumer_id, topic)`: Read pending messages
- `xgroup_create(topic, group_id, id='0-0', mkstream=True)`: Create consumer group
- `ping()`: Test connection
- `close()`: Close connection pool

### Producer

```python
Producer(client, *options)
```

- `send_msg(topic, key, value)`: Send single message
- `send_messages(topic, messages)`: Send multiple messages

### Consumer

```python
Consumer(client, topic, group_id, consumer_id, callback, *options)
```

- `stop()`: Stop the consumer gracefully

## Error Handling

The library provides custom exceptions:

- `RedisClientError`: Base exception for Redis operations
- `NoMsgError`: Raised when no messages are available

## License

MIT License
