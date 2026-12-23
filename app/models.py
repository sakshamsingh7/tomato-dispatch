from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class GeoPoint(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    address: Optional[str] = None


class RegisterRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=6, max_length=128)
    role: Literal["customer", "restaurant", "rider", "admin"]
    name: Optional[str] = Field(default=None, max_length=120)
    lat: Optional[float] = Field(default=None, ge=-90.0, le=90.0)
    lng: Optional[float] = Field(default=None, ge=-180.0, le=180.0)
    capacity: int = Field(default=2, ge=1, le=10)


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=1, max_length=128)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=1000)
    restaurants: int = Field(default=0, ge=0, le=500)
    customers: int = Field(default=0, ge=0, le=1000)
    near: GeoPoint = Field(default_factory=lambda: GeoPoint(lat=28.5355, lng=77.3910))
    rider_capacity: int = Field(default=2, ge=1, le=10)


class OrderItemInput(BaseModel):
    model_config = ConfigDict(extra="allow")

    name: Optional[str] = None
    item_id: Optional[str] = None
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(default=0.0, ge=0.0)

    @model_validator(mode="before")
    @classmethod
    def normalize_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "qty" in d and "quantity" not in d:
                d["quantity"] = d["qty"]
            if "unit_price" in d and "price" not in d:
                d["price"] = d["unit_price"]
            if "name" not in d and "item_id" in d:
                d["name"] = str(d["item_id"])
            return d
        return data


class CreateOrderRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    restaurant_id: str = Field(..., min_length=1)
    items: List[OrderItemInput] = Field(default_factory=list)
    total: Optional[float] = Field(default=None, gt=0.0)
    delivery_location: Optional[GeoPoint] = None
    pickup_location: Optional[GeoPoint] = None
    delivery_address: Optional[str] = None
    notes: Optional[str] = Field(default=None, max_length=500)

    @model_validator(mode="before")
    @classmethod
    def normalize_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "amount" in d and "total" not in d:
                d["total"] = d["amount"]
            if "dropoff" in d and "delivery_location" not in d and isinstance(d["dropoff"], dict):
                d["delivery_location"] = d["dropoff"]
            if "dropoff_location" in d and "delivery_location" not in d and isinstance(d["dropoff_location"], dict):
                d["delivery_location"] = d["dropoff_location"]
            if "delivery_lat" in d and "delivery_lng" in d and "delivery_location" not in d:
                d["delivery_location"] = {"lat": d["delivery_lat"], "lng": d["delivery_lng"]}
            if "dropoff_lat" in d and "dropoff_lng" in d and "delivery_location" not in d:
                d["delivery_location"] = {"lat": d["dropoff_lat"], "lng": d["dropoff_lng"]}
            if "pickup" in d and "pickup_location" not in d and isinstance(d["pickup"], dict):
                d["pickup_location"] = d["pickup"]
            return d
        return data

    @model_validator(mode="after")
    def compute_and_validate_total(self) -> "CreateOrderRequest":
        if self.total is None:
            if not self.items:
                raise ValueError("Either 'items' with positive prices or a positive 'total' must be provided")
            computed = round(sum(item.price * item.quantity for item in self.items), 2)
            if computed <= 0:
                raise ValueError("Computed order total from items must be greater than 0")
            self.total = computed
        else:
            self.total = round(float(self.total), 2)
        return self


class UpdateOrderStatusRequest(BaseModel):
    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
    reason: Optional[str] = Field(default=None, max_length=300)

    @field_validator("status", mode="before")
    @classmethod
    def uppercase_status(cls, v: Any) -> Any:
        if isinstance(v, str):
            return v.strip().upper()
        return v


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    speed_kmh: Optional[float] = Field(default=None, ge=0.0, le=180.0)
    heading: Optional[float] = Field(default=None, ge=0.0, le=360.0)
    timestamp: Optional[float] = None


class PaymentWebhookData(BaseModel):
    order_id: str = Field(..., min_length=1)
    amount: Optional[float] = Field(default=None, gt=0.0)


class PaymentWebhookRequest(BaseModel):
    id: str = Field(..., min_length=1)
    type: str = Field(..., min_length=1)
    data: PaymentWebhookData


class SupportAskRequest(BaseModel):
    order_id: str = Field(..., min_length=1)
    question: str = Field(..., min_length=1, max_length=1000)

    @model_validator(mode="before")
    @classmethod
    def normalize_question(cls, data: Any) -> Any:
        if isinstance(data, dict):
            d = dict(data)
            if "question" not in d:
                for alias in ("message", "query", "prompt", "text"):
                    if alias in d:
                        d["question"] = d[alias]
                        break
            return d
        return data
