from pydantic import BaseModel, Field
from typing import Optional, Dict, Any

class StartOrderRequest(BaseModel):
    payment_id: str
    address: Optional[Dict[str, Any]] = Field(default_factory=dict)

class StatusResponse(BaseModel):
    status: str
    approved: bool
    cancelled: bool
    address: Optional[Dict[str, Any]]
    recent_error: Optional[str]
    dispatch_fail_reason: Optional[str]
