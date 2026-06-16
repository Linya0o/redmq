"""
Consumer implementation for RedMQ.

This module provides the Consumer class for consuming messages from Redis Streams
with support for consumer groups, retries, and dead letter queues.
"""

import logging
import threading
import time
from typing import Callable, Dict, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from .redis_client import RedisClient, MsgEntity
    from .options import ConsumerOptions, ConsumerOption
    from .dead_letter import DeadLetterMailbox

from .redis_client import RedisClient, NoMsgError
from .options import ConsumerOptions


logger = logging.getLogger(__name__)


# Type alias for the message callback function
MsgCallback = Callable[['MsgEntity'], None]


class Consumer:
    """
    Message consumer for RedMQ.
    
    The Consumer reads messages from Redis Streams topics as part of a consumer group.
    It supports automatic retry handling and dead letter queue delivery for failed messages.
    
    Example:
        >>> from redmq import RedisClient, Consumer
        >>> 
        >>> def handle_message(msg):
        ...     print(f"Received: {msg.key} = {msg.val}")
        ...     # Process the message
        ...     # If processing fails, raise an exception to trigger retry
        >>> 
        >>> client = RedisClient(host='localhost', port=6379)
        >>> consumer = Consumer(
        ...     client=client,
        ...     topic='my_topic',
        ...     group_id='my_group',
        ...     consumer_id='consumer_1',
        ...     callback=handle_message,
        ... )
        >>> # Consumer runs in background thread
        >>> # To stop: consumer.stop()
    """
    
    def __init__(
        self,
        client: 'RedisClient',
        topic: str,
        group_id: str,
        consumer_id: str,
        callback: MsgCallback,
        *options: 'ConsumerOption',
    ):
        """
        Initialize the Consumer.
        
        Args:
            client: RedisClient instance for connecting to Redis
            topic: The topic/stream name to consume from
            group_id: The consumer group ID
            consumer_id: Unique identifier for this consumer within the group
            callback: Function to call when a message is received
            *options: Optional configuration options
            
        Raises:
            ValueError: If required parameters are missing or invalid
        """
        self._validate_params(client, topic, group_id, consumer_id, callback)
        
        self.client = client
        self.topic = topic
        self.group_id = group_id
        self.consumer_id = consumer_id
        self.callback = callback
        
        self.opts = ConsumerOptions()
        
        # Apply any provided options
        for opt in options:
            opt(self.opts)
        
        # Track failure counts for each message
        self._failure_counts: Dict['MsgEntity', int] = {}
        
        # Threading for background consumption
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        
        # Start the consumer in a background thread
        self._start()
    
    def _validate_params(
        self,
        client: 'RedisClient',
        topic: str,
        group_id: str,
        consumer_id: str,
        callback: MsgCallback,
    ) -> None:
        """Validate initialization parameters."""
        if callback is None:
            raise ValueError("callback function cannot be None")
        
        if client is None:
            raise ValueError("client cannot be None")
        
        if not topic or not group_id or not consumer_id:
            raise ValueError("topic, group_id, and consumer_id cannot be empty")
    
    def _start(self) -> None:
        """Start the consumer in a background thread."""
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        logger.info(f"Consumer started: topic={self.topic}, group={self.group_id}, id={self.consumer_id}")
    
    def stop(self) -> None:
        """
        Stop the consumer gracefully.
        
        This signals the consumer thread to stop and waits for it to finish.
        """
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=5.0)
            logger.info(f"Consumer stopped: topic={self.topic}, group={self.group_id}")
    
    def _run(self) -> None:
        """
        Main consumer loop.
        
        Continuously receives and processes messages until stopped.
        """
        while not self._stop_event.is_set():
            try:
                # Receive new messages
                msgs = self._receive()
                
                # Handle received messages
                if msgs:
                    self._handle_messages(msgs)
                
                # Deliver dead letters for messages that exceeded retry limit
                self._deliver_dead_letters()
                
                # Receive pending messages (previously delivered but not acked)
                pending_msgs = self._receive_pending()
                
                # Handle pending messages
                if pending_msgs:
                    self._handle_messages(pending_msgs)
                    
            except Exception as e:
                logger.error(f"Error in consumer loop: {e}")
                # Small delay to prevent tight error loop
                time.sleep(0.1)
    
    def _receive(self) -> List['MsgEntity']:
        """
        Receive new messages from the stream.
        
        Returns:
            List of new messages, or empty list if none available
        """
        try:
            timeout_ms = int(self.opts.receive_timeout * 1000)
            return self.client.xreadgroup(
                group_id=self.group_id,
                consumer_id=self.consumer_id,
                topic=self.topic,
                timeout_ms=timeout_ms,
            )
        except NoMsgError:
            return []
        except Exception as e:
            logger.error(f"Failed to receive messages: {e}")
            return []
    
    def _receive_pending(self) -> List['MsgEntity']:
        """
        Receive pending messages assigned to this consumer.
        
        Returns:
            List of pending messages, or empty list if none available
        """
        try:
            return self.client.xreadgroup_pending(
                group_id=self.group_id,
                consumer_id=self.consumer_id,
                topic=self.topic,
            )
        except NoMsgError:
            return []
        except Exception as e:
            logger.error(f"Failed to receive pending messages: {e}")
            return []
    
    def _handle_messages(self, msgs: List['MsgEntity']) -> None:
        """
        Process a batch of messages.
        
        For each message:
        - Call the callback function
        - If successful, acknowledge the message
        - If failed, increment failure count
        
        Args:
            msgs: List of messages to process
        """
        for msg in msgs:
            try:
                # Call the user-provided callback
                self.callback(msg)
                
                # Success - acknowledge the message
                self._acknowledge(msg)
                
                # Remove from failure tracking if present
                if msg in self._failure_counts:
                    del self._failure_counts[msg]
                    
            except Exception as e:
                # Failed - increment failure counter
                logger.warning(f"Message processing failed (msg_id={msg.msg_id}): {e}")
                self._failure_counts[msg] = self._failure_counts.get(msg, 0) + 1
    
    def _acknowledge(self, msg: 'MsgEntity') -> bool:
        """
        Acknowledge a message.
        
        Args:
            msg: The message to acknowledge
            
        Returns:
            True if acknowledgment was successful
        """
        try:
            success = self.client.xack(
                topic=self.topic,
                group_id=self.group_id,
                msg_id=msg.msg_id,
            )
            if not success:
                logger.warning(f"Failed to acknowledge message: {msg.msg_id}")
            return success
        except Exception as e:
            logger.error(f"Error acknowledging message {msg.msg_id}: {e}")
            return False
    
    def _deliver_dead_letters(self) -> None:
        """
        Deliver messages that have exceeded the retry limit to the dead letter queue.
        """
        # Create a list of messages to remove to avoid modifying dict during iteration
        to_remove = []
        
        for msg, failure_count in self._failure_counts.items():
            if failure_count >= self.opts.max_retry_limit:
                try:
                    # Deliver to dead letter mailbox
                    self.opts.dead_letter_mailbox.deliver(msg)
                    
                    # Acknowledge the message to remove it from pending
                    self._acknowledge(msg)
                    
                    to_remove.append(msg)
                except Exception as e:
                    logger.error(f"Failed to deliver dead letter (msg_id={msg.msg_id}): {e}")
        
        # Remove processed messages from failure tracking
        for msg in to_remove:
            del self._failure_counts[msg]
