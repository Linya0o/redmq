"""
Producer implementation for RedMQ.

This module provides the Producer class for sending messages to Redis Streams.
"""

import logging
from typing import List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from .redis_client import RedisClient
    from .options import ProducerOptions, ProducerOption

from .redis_client import RedisClient
from .options import ProducerOptions


logger = logging.getLogger(__name__)


class Producer:
    """
    Message producer for RedMQ.
    
    The Producer is responsible for sending messages to Redis Streams topics.
    It supports configurable message queue length limits.
    
    Example:
        >>> from redmq import RedisClient, Producer, WithMsgQueueLen
        >>> 
        >>> client = RedisClient(host='localhost', port=6379)
        >>> producer = Producer(client, WithMsgQueueLen(1000))
        >>> msg_id = producer.send_msg('my_topic', 'data', '{"key": "value"}')
        >>> print(f"Message sent with ID: {msg_id}")
    """
    
    def __init__(
        self,
        client: 'RedisClient',
        *options: 'ProducerOption',
    ):
        """
        Initialize the Producer.
        
        Args:
            client: RedisClient instance for connecting to Redis
            *options: Optional configuration options (e.g., WithMsgQueueLen)
        """
        self.client = client
        self.opts = ProducerOptions()
        
        # Apply any provided options
        for opt in options:
            opt(self.opts)
    
    def send_msg(self, topic: str, key: str, value: str) -> str:
        """
        Send a message to a topic.
        
        Args:
            topic: The topic/stream name to send the message to
            key: The field name for the message data
            value: The field value for the message data
            
        Returns:
            The message ID assigned by Redis
            
        Raises:
            Exception: If sending the message fails
        """
        return self.client.xadd(
            topic=topic,
            key=key,
            value=value,
            max_len=self.opts.msg_queue_len,
        )
    
    def send_messages(
        self,
        topic: str,
        messages: List[tuple[str, str]],
    ) -> List[str]:
        """
        Send multiple messages to a topic.
        
        Args:
            topic: The topic/stream name to send messages to
            messages: List of (key, value) tuples
            
        Returns:
            List of message IDs assigned by Redis
        """
        msg_ids = []
        for key, value in messages:
            msg_id = self.send_msg(topic, key, value)
            msg_ids.append(msg_id)
        return msg_ids
