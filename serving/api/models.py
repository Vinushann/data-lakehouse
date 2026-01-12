"""
Pydantic Models for Data Lakehouse API
"""

from typing import Optional
from datetime import datetime
from pydantic import BaseModel, EmailStr


class HealthCheck(BaseModel):
    """Health check response model"""
    status: str
    database: str
    timestamp: datetime


class User(BaseModel):
    """User data model"""
    id: int
    first_name: str
    last_name: str
    username: Optional[str] = None
    email: Optional[str] = None
    mobile_no: Optional[str] = None
    country_code: Optional[str] = None
    phone: Optional[str] = None
    iso_code: Optional[str] = None
    zipcode: Optional[str] = None
    city: Optional[str] = None
    address: Optional[str] = None
    state: Optional[str] = None
    shop_name: Optional[str] = None
    description: Optional[str] = None
    stripe_customer_id: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    synced_at: Optional[datetime] = None

    class Config:
        from_attributes = True


class UserStats(BaseModel):
    """User statistics model"""
    total_users: int
    unique_cities: int
    unique_states: int
    first_user_date: Optional[datetime] = None
    latest_user_date: Optional[datetime] = None


class CityStats(BaseModel):
    """City statistics model"""
    city: str
    user_count: int
    percentage: float
