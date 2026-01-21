import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../..'))

from main import validate_order


def test_valid_order():
    order = {
        "orderId": "order-1",
        "productId": "product-1",
        "quantity": 2,
        "userId": "user-1"
    }
    is_valid, error = validate_order(order)
    assert is_valid is True
    assert error is None


def test_missing_order_id():
    order = {
        "productId": "product-1",
        "quantity": 2,
        "userId": "user-1"
    }
    is_valid, error = validate_order(order)
    assert is_valid is False
    assert "orderId" in error


def test_missing_user_id():
    order = {
        "orderId": "order-1",
        "productId": "product-1",
        "quantity": 2
    }
    is_valid, error = validate_order(order)
    assert is_valid is False
    assert "userId" in error


def test_invalid_quantity_negative():
    order = {
        "orderId": "order-2",
        "productId": "product-1",
        "quantity": -1,
        "userId": "user-1"
    }
    is_valid, error = validate_order(order)
    assert is_valid is False
    assert "quantity" in error


def test_invalid_quantity_zero():
    order = {
        "orderId": "order-3",
        "productId": "product-1",
        "quantity": 0,
        "userId": "user-1"
    }
    is_valid, error = validate_order(order)
    assert is_valid is False


def test_invalid_quantity_string():
    order = {
        "orderId": "order-4",
        "productId": "product-1",
        "quantity": "five",
        "userId": "user-1"
    }
    is_valid, error = validate_order(order)
    assert is_valid is False


def test_missing_product_id():
    order = {
        "orderId": "order-5",
        "quantity": 2,
        "userId": "user-1"
    }
    is_valid, error = validate_order(order)
    assert is_valid is False
    assert "productId" in error
