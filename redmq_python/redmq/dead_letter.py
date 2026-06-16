"""
Dead letter queue implementation for RedMQ.

This module provides the interface and default implementation for handling
messages that fail processing after maximum retry attempts.
"""

import logging
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .redis_client import MsgEntity


logger = logging.getLogger(__name__)


class DeadLetterMailbox(ABC):
    """
    Abstract base class for dead letter mailbox implementations.
    
    When a message fails processing after reaching the maximum retry limit,
    it is delivered to the dead letter mailbox for further handling.
    """
    
    @abstractmethod
    def deliver(self, msg: 'MsgEntity') -> None:
        """
        Deliver a failed message to the dead letter mailbox.
        
        Args:
            msg: The message entity that failed processing
        """
        pass


class DeadLetterLogger(DeadLetterMailbox):
    """
    Default dead letter mailbox implementation that logs failed messages.
    
    This implementation simply logs the message ID when a message fails
    after reaching the maximum retry limit.
    """
    
    def deliver(self, msg: 'MsgEntity') -> None:
        """
        Log the failed message.
        
        Args:
            msg: The message entity that failed processing
        """
        logger.error(
            "Message failed after exceeding retry limit, msg_id: %s",
            msg.msg_id
        )
