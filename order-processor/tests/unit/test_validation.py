def validate_order(data):
    if "orderId" not in data:
        return False
    if "productId" not in data:
        return False
    if "quantity" not in data or data["quantity"] <= 0:
        return False
    return True


def test_valid_order():
    order = {
        "orderId": "order-1",
        "productId": "product-1",
        "quantity": 2
    }
    assert validate_order(order) is True


def test_invalid_quantity():
    order = {
        "orderId": "order-2",
        "productId": "product-1",
        "quantity": -1
    }
    assert validate_order(order) is False
