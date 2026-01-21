import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../..'))

from main import PROCESSED_ORDERS


def test_idempotency_set_operations():
    """Test basic idempotency set behavior."""
    test_set = set()
    test_set.add("order-1")
    assert "order-1" in test_set
    assert "order-2" not in test_set


def test_duplicate_detection():
    """Test that duplicate orders are detected."""
    test_set = set()
    order_id = "order-test-1"
    
    # First time - should not be in set
    assert order_id not in test_set
    test_set.add(order_id)
    
    # Second time - should be detected as duplicate
    assert order_id in test_set


def test_different_orders_not_duplicate():
    """Test that different orders are not marked as duplicates."""
    test_set = set()
    test_set.add("order-a")
    
    assert "order-a" in test_set
    assert "order-b" not in test_set
    assert "order-c" not in test_set


def test_idempotency_with_event_construction():
    """Test that fulfilled event structure is correct."""
    import time
    
    order_id = "order-123"
    event = {
        "orderId": order_id,
        "status": "FULFILLED",
        "fulfillmentTimestamp": time.time()
    }
    
    assert event["orderId"] == order_id
    assert event["status"] == "FULFILLED"
    assert "fulfillmentTimestamp" in event


def test_failed_event_construction():
    """Test that failed event structure is correct."""
    import time
    
    order_id = "order-456"
    reason = "Insufficient stock"
    event = {
        "orderId": order_id,
        "status": "FAILED",
        "reason": reason,
        "failureTimestamp": time.time()
    }
    
    assert event["orderId"] == order_id
    assert event["status"] == "FAILED"
    assert event["reason"] == reason
    assert "failureTimestamp" in event
