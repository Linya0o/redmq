"""
Redis client for RedMQ.

This module provides a Redis client wrapper that supports Redis Streams operations
for message queue functionality.
"""

import logging
from dataclasses import dataclass
from typing import Optional, List
import redis


logger = logging.getLogger(__name__)


@dataclass
class MsgEntity:
    """Message entity representing a message from Redis Streams."""
    msg_id: str
    key: str
    val: str
    
    def __hash__(self):
        return hash((self.msg_id, self.key, self.val))
    
    def __eq__(self, other):
        if not isinstance(other, MsgEntity):
            return False
        return (self.msg_id == other.msg_id and 
                self.key == other.key and 
                self.val == other.val)


class RedisClientError(Exception):
    """Base exception for Redis client errors."""
    pass


class NoMsgError(RedisClientError):
    """Exception raised when no messages are available."""
    pass


class RedisClient:
    """
    Redis client for message queue operations.
    
    This client wraps the redis-py library to provide convenient methods
    for Redis Streams operations used in the message queue.
    """
    
    def __init__(
        self,
        host: str = 'localhost',
        port: int = 6379,
        password: Optional[str] = None,
        db: int = 0,
        max_connections: int = 100,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
    ):
        """
        Initialize the Redis client.
        
        Args:
            host: Redis server hostname
            port: Redis server port
            password: Redis password (optional)
            db: Redis database number
            max_connections: Maximum number of connections in the pool
            socket_timeout: Socket timeout in seconds
            socket_connect_timeout: Connection timeout in seconds
        """
        self.host = host
        self.port = port
        self.password = password
        self.db = db
        
        # Create connection pool
        self.pool = redis.ConnectionPool(
            host=host,
            port=port,
            password=password,
            db=db,
            max_connections=max_connections,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_connect_timeout,
            decode_responses=True,
        )
        
        self._client = redis.Redis(connection_pool=self.pool)
    
    @classmethod
    def from_url(cls, url: str, **kwargs) -> 'RedisClient':
        """
        Create a Redis client from a URL.
        
        Args:
            url: Redis URL (e.g., redis://localhost:6379/0)
            **kwargs: Additional arguments passed to redis.Redis
            
        Returns:
            RedisClient instance
        """
        client = redis.Redis.from_url(url, decode_responses=True, **kwargs)
        instance = cls.__new__(cls)
        instance._client = client
        instance.pool = client.connection_pool
        instance.host = kwargs.get('host', 'localhost')
        instance.port = kwargs.get('port', 6379)
        instance.password = kwargs.get('password', None)
        instance.db = kwargs.get('db', 0)
        return instance
    
    def xadd(
        self,
        topic: str,
        key: str,
        value: str,
        max_len: int = 500,
    ) -> str:
        """
        Add a message to a stream.
        
        Args:
            topic: Stream name (topic)
            key: Message field name
            value: Message field value
            max_len: Maximum length of the stream (trimmed automatically)
            
        Returns:
            The message ID assigned by Redis
            
        Raises:
            RedisClientError: If topic is empty or operation fails
        """
        if not topic:
            raise RedisClientError("topic cannot be empty")
        
        try:
            # Use MAXLEN to trim the stream to max_len entries
            msg_id = self._client.xadd(
                topic,
                {key: value},
                maxlen=max_len,
                approximate=False,
            )
            return msg_id
        except redis.RedisError as e:
            raise RedisClientError(f"XADD failed: {e}")
    
    def xack(self, topic: str, group_id: str, msg_id: str) -> bool:
        """
        Acknowledge a message in a consumer group.
        
        Args:
            topic: Stream name
            group_id: Consumer group ID
            msg_id: Message ID to acknowledge
            
        Returns:
            True if acknowledgment was successful
            
        Raises:
            RedisClientError: If parameters are empty or operation fails
        """
        if not topic or not group_id or not msg_id:
            raise RedisClientError("topic, group_id, and msg_id cannot be empty")
        
        try:
            result = self._client.xack(topic, group_id, msg_id)
            return result == 1
        except redis.RedisError as e:
            raise RedisClientError(f"XACK failed: {e}")
    
    def xreadgroup(
        self,
        group_id: str,
        consumer_id: str,
        topic: str,
        timeout_ms: int = 2000,
    ) -> List[MsgEntity]:
        """
        Read messages from a stream as part of a consumer group.
        
        Args:
            group_id: Consumer group ID
            consumer_id: Consumer ID
            topic: Stream name
            timeout_ms: Blocking timeout in milliseconds
            
        Returns:
            List of MsgEntity objects
            
        Raises:
            NoMsgError: If no messages are available
            RedisClientError: If parameters are empty or operation fails
        """
        if not group_id or not consumer_id or not topic:
            raise RedisClientError("group_id, consumer_id, and topic cannot be empty")
        
        try:
            # '>' means only new messages not yet delivered to other consumers
            messages = self._client.xreadgroup(
                groupname=group_id,
                consumername=consumer_id,
                streams={topic: '>'},
                count=None,
                block=timeout_ms,
            )
            
            if not messages:
                raise NoMsgError("No messages available")
            
            # Parse the response format: [(stream_name, [(msg_id, {field: value}), ...])]
            result = []
            for stream_name, stream_messages in messages:
                if stream_messages:
                    for msg_id, fields in stream_messages:
                        # Extract key-value from the fields dict
                        for key, val in fields.items():
                            result.append(MsgEntity(
                                msg_id=msg_id,
                                key=key,
                                val=val,
                            ))
            
            return result
        except NoMsgError:
            raise
        except redis.RedisError as e:
            raise RedisClientError(f"XREADGROUP failed: {e}")
    
    def xreadgroup_pending(
        self,
        group_id: str,
        consumer_id: str,
        topic: str,
    ) -> List[MsgEntity]:
        """
        Read pending messages assigned to this consumer.
        
        This retrieves messages that were delivered to this consumer but
        not yet acknowledged.
        
        Args:
            group_id: Consumer group ID
            consumer_id: Consumer ID
            topic: Stream name
            
        Returns:
            List of MsgEntity objects for pending messages
            
        Raises:
            NoMsgError: If no pending messages exist
            RedisClientError: If parameters are empty or operation fails
        """
        if not group_id or not consumer_id or not topic:
            raise RedisClientError("group_id, consumer_id, and topic cannot be empty")
        
        try:
            # '0-0' means get all pending messages for this consumer
            messages = self._client.xreadgroup(
                groupname=group_id,
                consumername=consumer_id,
                streams={topic: '0-0'},
                count=None,
                block=None,  # Don't block for pending messages
            )
            
            if not messages:
                raise NoMsgError("No pending messages available")
            
            # Parse the response
            result = []
            for stream_name, stream_messages in messages:
                if stream_messages:
                    for msg_id, fields in stream_messages:
                        for key, val in fields.items():
                            result.append(MsgEntity(
                                msg_id=msg_id,
                                key=key,
                                val=val,
                            ))
            
            return result
        except NoMsgError:
            raise
        except redis.RedisError as e:
            raise RedisClientError(f"XREADGROUP PENDING failed: {e}")
    
    def xgroup_create(
        self,
        topic: str,
        group_id: str,
        id: str = '0-0',
        mkstream: bool = True,
    ) -> bool:
        """
        Create a consumer group for a stream.
        
        Args:
            topic: Stream name
            group_id: Consumer group ID
            id: Starting message ID (default '0-0' means from beginning)
            mkstream: Create the stream if it doesn't exist
            
        Returns:
            True if group was created successfully
            
        Raises:
            RedisClientError: If operation fails
        """
        try:
            self._client.xgroup_create(
                name=topic,
                groupname=group_id,
                id=id,
                mkstream=mkstream,
            )
            return True
        except redis.exceptions.ResponseError as e:
            if 'BUSYGROUP' in str(e):
                # Group already exists
                return False
            raise RedisClientError(f"XGROUP CREATE failed: {e}")
        except redis.RedisError as e:
            raise RedisClientError(f"XGROUP CREATE failed: {e}")
    
    def ping(self) -> bool:
        """
        Test the Redis connection.
        
        Returns:
            True if connection is successful
        """
        try:
            return self._client.ping()
        except redis.RedisError:
            return False
    
    def close(self):
        """Close the Redis connection pool."""
        self.pool.disconnect()
