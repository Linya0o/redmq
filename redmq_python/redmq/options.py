"""
Options and configuration for RedMQ.

This module provides option types and factory functions for configuring
Producer and Consumer instances.
"""

from dataclasses import dataclass, field
from typing import Optional, Callable
import time


@dataclass
class ProducerOptions:
    """Configuration options for Producer."""
    msg_queue_len: int = 500
    
    def __post_init__(self):
        """Apply default repairs after initialization."""
        if self.msg_queue_len <= 0:
            self.msg_queue_len = 500


@dataclass
class ConsumerOptions:
    """Configuration options for Consumer."""
    # Timeout for receiving messages in each round
    receive_timeout: float = 2.0  # seconds
    # Maximum retry count before message is sent to dead letter queue
    max_retry_limit: int = 3
    # Dead letter mailbox implementation
    dead_letter_mailbox: Optional['DeadLetterMailbox'] = None
    # Timeout for dead letter delivery
    dead_letter_deliver_timeout: float = 1.0  # seconds
    # Timeout for handling messages
    handle_msgs_timeout: float = 1.0  # seconds
    
    def __post_init__(self):
        """Apply default repairs after initialization."""
        if self.receive_timeout < 0:
            self.receive_timeout = 2.0
        
        if self.max_retry_limit < 0:
            self.max_retry_limit = 3
        
        if self.dead_letter_mailbox is None:
            from .dead_letter import DeadLetterLogger
            self.dead_letter_mailbox = DeadLetterLogger()
        
        if self.dead_letter_deliver_timeout <= 0:
            self.dead_letter_deliver_timeout = 1.0
        
        if self.handle_msgs_timeout <= 0:
            self.handle_msgs_timeout = 1.0


# Type aliases for option functions
ProducerOption = Callable[[ProducerOptions], None]
ConsumerOption = Callable[[ConsumerOptions], None]


def WithMsgQueueLen(length: int) -> ProducerOption:
    """Set the maximum length of the message queue."""
    def _option(opts: ProducerOptions):
        opts.msg_queue_len = length
    return _option


def WithReceiveTimeout(timeout: float) -> ConsumerOption:
    """Set the timeout for receiving messages (in seconds)."""
    def _option(opts: ConsumerOptions):
        opts.receive_timeout = timeout
    return _option


def WithMaxRetryLimit(max_retry: int) -> ConsumerOption:
    """Set the maximum retry limit before sending to dead letter queue."""
    def _option(opts: ConsumerOptions):
        opts.max_retry_limit = max_retry
    return _option


def WithDeadLetterMailbox(mailbox: 'DeadLetterMailbox') -> ConsumerOption:
    """Set a custom dead letter mailbox implementation."""
    def _option(opts: ConsumerOptions):
        opts.dead_letter_mailbox = mailbox
    return _option


def WithDeadLetterDeliverTimeout(timeout: float) -> ConsumerOption:
    """Set the timeout for dead letter delivery (in seconds)."""
    def _option(opts: ConsumerOptions):
        opts.dead_letter_deliver_timeout = timeout
    return _option


def WithHandleMsgsTimeout(timeout: float) -> ConsumerOption:
    """Set the timeout for handling messages (in seconds)."""
    def _option(opts: ConsumerOptions):
        opts.handle_msgs_timeout = timeout
    return _option
