from fastapi import FastAPI
from pydantic import BaseModel
from opentelemetry import trace
import uvicorn

app = FastAPI()

inventory = {
    "product-1": 10
}

class InventoryRequest(BaseModel):
    productId: str
    quantity: int


@app.get("/health")
def health():
    return {"status": "UP"}


@app.post("/inventory/reserve")
def reserve_inventory(req: InventoryRequest):
    available = inventory.get(req.productId, 0)

    if req.quantity <= available:
        inventory[req.productId] -= req.quantity
        return {
            "success": True,
            "remainingQuantity": inventory[req.productId]
        }

    return {
        "success": False,
        "remainingQuantity": available
    }


if __name__ == "__main__":
    # 🔥 THIS LINE IS CRITICAL
    uvicorn.run(app, host="0.0.0.0", port=8000)
