"""Tests for RedMQ Python library."""

import pytest
import time
from unittest.mock import Mock, MagicMock, patch

# Test imports work correctly
def test_imports():
    """Test that all public APIs can be imported."""
    from redmq import (
        RedisClient,
        MsgEntity,
        Producer,
        Consumer,
        DeadLetterMailbox,
        DeadLetterLogger,
        ProducerOptions,
        ConsumerOptions,
        WithMsgQueueLen,
        WithReceiveTimeout,
        WithMaxRetryLimit,
        WithDeadLetterMailbox,
        WithDeadLetterDeliverTimeout,
        WithHandleMsgsTimeout,
        RedisClientError,
        NoMsgError,
    )
    
    # Verify classes exist
    assert RedisClient is not None
    assert Producer is not None
    assert Consumer is not None
    assert DeadLetterLogger is not None
    
    # Verify functions exist
    assert callable(WithMsgQueueLen)
    assert callable(WithReceiveTimeout)
    assert callable(WithMaxRetryLimit)


def test_msg_entity():
    """Test MsgEntity dataclass."""
    from redmq import MsgEntity
    
    msg = MsgEntity(msg_id='123', key='test', val='value')
    
    assert msg.msg_id == '123'
    assert msg.key == 'test'
    assert msg.val == 'value'
    
    # Test equality
    msg2 = MsgEntity(msg_id='123', key='test', val='value')
    assert msg == msg2
    
    # Test hash (for use in dict keys)
    msg_set = {msg, msg2}
    assert len(msg_set) == 1  # Same content should be same hash


def test_producer_options():
    """Test ProducerOptions configuration."""
    from redmq import ProducerOptions, WithMsgQueueLen
    
    # Default options
    opts = ProducerOptions()
    assert opts.msg_queue_len == 500
    
    # Custom options via function
    opts2 = ProducerOptions()
    WithMsgQueueLen(1000)(opts2)
    assert opts2.msg_queue_len == 1000
    
    # Negative value should be repaired to default
    opts3 = ProducerOptions(msg_queue_len=-1)
    assert opts3.msg_queue_len == 500


def test_consumer_options():
    """Test ConsumerOptions configuration."""
    from redmq import ConsumerOptions, WithMaxRetryLimit, WithReceiveTimeout
    
    # Default options
    opts = ConsumerOptions()
    assert opts.receive_timeout == 2.0
    assert opts.max_retry_limit == 3
    assert opts.dead_letter_mailbox is not None
    
    # Custom options
    opts2 = ConsumerOptions()
    WithMaxRetryLimit(5)(opts2)
    WithReceiveTimeout(3.0)(opts2)
    assert opts2.max_retry_limit == 5
    assert opts2.receive_timeout == 3.0


def test_dead_letter_logger():
    """Test DeadLetterLogger implementation."""
    from redmq import DeadLetterLogger, MsgEntity
    
    logger = DeadLetterLogger()
    msg = MsgEntity(msg_id='test-123', key='data', val='value')
    
    # Should not raise any exception
    logger.deliver(msg)


def test_redis_client_error():
    """Test custom exceptions."""
    from redmq import RedisClientError, NoMsgError
    
    # Test RedisClientError
    try:
        raise RedisClientError("Test error")
    except RedisClientError as e:
        assert str(e) == "Test error"
    
    # Test NoMsgError
    try:
        raise NoMsgError("No messages")
    except NoMsgError as e:
        assert str(e) == "No messages"


class TestProducerWithMock:
    """Test Producer with mocked Redis client."""
    
    def test_producer_send_msg(self):
        """Test sending a single message."""
        from redmq import Producer, WithMsgQueueLen
        
        # Create mock client
        mock_client = Mock()
        mock_client.xadd.return_value = '123456-0'
        
        # Create producer
        producer = Producer(mock_client, WithMsgQueueLen(100))
        
        # Send message
        msg_id = producer.send_msg('topic', 'key', 'value')
        
        # Verify
        assert msg_id == '123456-0'
        mock_client.xadd.assert_called_once_with(
            topic='topic',
            key='key',
            value='value',
            max_len=100,
        )
    
    def test_producer_send_messages(self):
        """Test sending multiple messages."""
        from redmq import Producer
        
        mock_client = Mock()
        mock_client.xadd.side_effect = ['id1', 'id2', 'id3']
        
        producer = Producer(mock_client)
        
        messages = [('k1', 'v1'), ('k2', 'v2'), ('k3', 'v3')]
        msg_ids = producer.send_messages('topic', messages)
        
        assert msg_ids == ['id1', 'id2', 'id3']
        assert mock_client.xadd.call_count == 3


class TestConsumerWithMock:
    """Test Consumer with mocked Redis client."""
    
    def test_consumer_validation(self):
        """Test consumer parameter validation."""
        from redmq import Consumer
        
        mock_client = Mock()
        
        # Test missing callback
        with pytest.raises(ValueError, match="callback"):
            Consumer(mock_client, 'topic', 'group', 'consumer', None)
        
        # Test missing client
        with pytest.raises(ValueError, match="client"):
            Consumer(None, 'topic', 'group', 'consumer', lambda x: None)
        
        # Test empty topic
        with pytest.raises(ValueError, match="topic"):
            Consumer(mock_client, '', 'group', 'consumer', lambda x: None)
    
    def test_consumer_stop(self):
        """Test consumer stop method."""
        from redmq import Consumer
        
        mock_client = Mock()
        mock_client.xreadgroup.return_value = []
        mock_client.xreadgroup_pending.return_value = []
        
        callback = Mock()
        
        consumer = Consumer(
            client=mock_client,
            topic='topic',
            group_id='group',
            consumer_id='consumer',
            callback=callback,
        )
        
        # Give it time to start
        time.sleep(0.1)
        
        # Stop should not raise
        consumer.stop()


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
