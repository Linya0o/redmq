"""
Example usage of RedMQ Python.

This script demonstrates how to use the RedMQ message queue library.
"""

import time
import json
from redmq import (
    RedisClient,
    Producer,
    Consumer,
    DeadLetterMailbox,
    MsgEntity,
    WithMsgQueueLen,
    WithMaxRetryLimit,
    WithReceiveTimeout,
)


def example_producer():
    """Demonstrate producing messages."""
    print("=== Producer Example ===")
    
    # Connect to Redis
    client = RedisClient(host='localhost', port=6379)
    
    # Create producer with custom options
    producer = Producer(
        client,
        WithMsgQueueLen(1000),
    )
    
    # Send single messages
    for i in range(5):
        msg_id = producer.send_msg(
            topic='example_topic',
            key='data',
            value=json.dumps({'id': i, 'message': f'Hello {i}'}),
        )
        print(f"Sent message {i}: ID = {msg_id}")
    
    # Send multiple messages at once
    messages = [
        ('batch_key1', json.dumps({'batch': 1})),
        ('batch_key2', json.dumps({'batch': 2})),
        ('batch_key3', json.dumps({'batch': 3})),
    ]
    msg_ids = producer.send_messages('example_topic', messages)
    print(f"Sent batch messages: {msg_ids}")
    
    return client


def example_consumer(client: RedisClient):
    """Demonstrate consuming messages."""
    print("\n=== Consumer Example ===")
    
    # Track received messages
    received_count = [0]
    
    def handle_message(msg: MsgEntity) -> None:
        """Callback to process received messages."""
        received_count[0] += 1
        print(f"Received message #{received_count[0]}:")
        print(f"  ID: {msg.msg_id}")
        print(f"  Key: {msg.key}")
        print(f"  Value: {msg.val}")
        
        # Simulate processing
        data = json.loads(msg.val)
        print(f"  Processed data: {data}")
    
    # Create consumer with custom options
    consumer = Consumer(
        client=client,
        topic='example_topic',
        group_id='example_group',
        consumer_id='consumer_1',
        callback=handle_message,
        WithMaxRetryLimit(3),
        WithReceiveTimeout(2.0),
    )
    
    print("Consumer started, waiting for messages...")
    
    # Let it run for a while
    try:
        time.sleep(10)
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    
    # Stop the consumer
    consumer.stop()
    print(f"Consumer stopped. Total messages received: {received_count[0]}")


class CustomDeadLetterHandler(DeadLetterMailbox):
    """Custom dead letter handler that stores failed messages."""
    
    def __init__(self):
        self.failed_messages = []
    
    def deliver(self, msg: MsgEntity) -> None:
        """Handle failed messages."""
        print(f"⚠️  Dead Letter: Message {msg.msg_id} failed after max retries")
        print(f"   Key: {msg.key}")
        print(f"   Value: {msg.val}")
        self.failed_messages.append(msg)


def example_with_dead_letter(client: RedisClient):
    """Demonstrate dead letter handling with failing messages."""
    print("\n=== Dead Letter Example ===")
    
    # Send a message that will fail processing
    producer = Producer(client)
    msg_id = producer.send_msg(
        topic='fail_topic',
        key='data',
        value='{"will_fail": true}',
    )
    print(f"Sent message that will fail: {msg_id}")
    
    # Custom dead letter handler
    dead_letter_handler = CustomDeadLetterHandler()
    
    process_attempts = [0]
    
    def failing_handler(msg: MsgEntity) -> None:
        """Handler that always fails."""
        process_attempts[0] += 1
        print(f"Processing attempt {process_attempts[0]} for message {msg.msg_id}")
        raise Exception("Intentional failure for demonstration")
    
    # Create consumer with low retry limit for demo
    consumer = Consumer(
        client=client,
        topic='fail_topic',
        group_id='fail_group',
        consumer_id='failing_consumer',
        callback=failing_handler,
        WithMaxRetryLimit(2),  # Only 2 retries for quick demo
        WithReceiveTimeout(1.0),
        WithDeadLetterMailbox(dead_letter_handler),
    )
    
    print("Consumer started, message will fail and go to dead letter...")
    
    # Wait for retries and dead letter delivery
    time.sleep(8)
    
    consumer.stop()
    
    print(f"\nDead letter handler received {len(dead_letter_handler.failed_messages)} message(s)")


def main():
    """Run all examples."""
    print("RedMQ Python Examples\n")
    print("=" * 50)
    
    # Check Redis connection first
    client = RedisClient(host='localhost', port=6379)
    
    if not client.ping():
        print("❌ Cannot connect to Redis!")
        print("Please start Redis server and try again.")
        print("  docker run -d -p 6379:6379 redis:latest")
        return
    
    print("✓ Connected to Redis\n")
    
    # Create consumer groups (run once)
    try:
        client.xgroup_create(topic='example_topic', group_id='example_group', mkstream=True)
        client.xgroup_create(topic='fail_topic', group_id='fail_group', mkstream=True)
        print("✓ Created consumer groups\n")
    except Exception as e:
        print(f"Note: {e}\n")
    
    # Run producer example
    example_producer()
    
    # Run consumer example
    example_consumer(client)
    
    # Run dead letter example
    example_with_dead_letter(client)
    
    # Cleanup
    client.close()
    print("\n" + "=" * 50)
    print("Examples completed!")


if __name__ == '__main__':
    main()
