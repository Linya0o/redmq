"""
RedMQ Python - A Redis-based message queue implementation.

A lightweight message queue solution based on Redis Streams, supporting:
- Message production and consumption
- Consumer groups for parallel processing
- Automatic retry with configurable limits
- Dead letter queue for failed messages
"""

from .redis_client import RedisClient, MsgEntity, RedisClientError, NoMsgError
from .producer import Producer
from .consumer import Consumer, MsgCallback
from .dead_letter import DeadLetterMailbox, DeadLetterLogger
from .options import (
    ProducerOptions,
    ConsumerOptions,
    WithMsgQueueLen,
    WithReceiveTimeout,
    WithMaxRetryLimit,
    WithDeadLetterMailbox,
    WithDeadLetterDeliverTimeout,
    WithHandleMsgsTimeout,
)

__all__ = [
    # Core classes
    'RedisClient',
    'MsgEntity',
    'Producer',
    'Consumer',
    
    # Options
    'ProducerOptions',
    'ConsumerOptions',
    
    # Callback type
    'MsgCallback',
    
    # Dead letter queue
    'DeadLetterMailbox',
    'DeadLetterLogger',
    
    # Option functions
    'WithMsgQueueLen',
    'WithReceiveTimeout',
    'WithMaxRetryLimit',
    'WithDeadLetterMailbox',
    'WithDeadLetterDeliverTimeout',
    'WithHandleMsgsTimeout',
    
    # Exceptions
    'RedisClientError',
    'NoMsgError',
]

__version__ = '1.0.0'
