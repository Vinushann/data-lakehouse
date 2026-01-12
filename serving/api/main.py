"""
Data Lakehouse REST API
FastAPI application for serving analytics data
"""

import os
from typing import List, Optional
from datetime import datetime

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
import asyncpg

from models import User, UserStats, CityStats, HealthCheck

# ============================================
# Configuration
# ============================================

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://analytics:analyticspassword@analytics-db:5432/analytics"
)

# ============================================
# FastAPI Application
# ============================================

app = FastAPI(
    title="Data Lakehouse API",
    description="REST API for accessing Data Lakehouse analytics",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Database connection pool
pool: Optional[asyncpg.Pool] = None


# ============================================
# Lifecycle Events
# ============================================

@app.on_event("startup")
async def startup():
    """Initialize database connection pool on startup"""
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)


@app.on_event("shutdown")
async def shutdown():
    """Close database connection pool on shutdown"""
    global pool
    if pool:
        await pool.close()


# ============================================
# Health Endpoints
# ============================================

@app.get("/health", response_model=HealthCheck, tags=["Health"])
async def health_check():
    """Check API and database health"""
    db_status = "healthy"
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as e:
        db_status = f"unhealthy: {str(e)}"
    
    return HealthCheck(
        status="healthy" if db_status == "healthy" else "degraded",
        database=db_status,
        timestamp=datetime.utcnow()
    )


# ============================================
# User Endpoints
# ============================================

@app.get("/api/v1/users", response_model=List[User], tags=["Users"])
async def get_users(
    limit: int = Query(default=100, le=1000, description="Maximum records to return"),
    offset: int = Query(default=0, ge=0, description="Number of records to skip"),
    city: Optional[str] = Query(default=None, description="Filter by city")
):
    """
    Get list of users with optional filtering
    """
    query = "SELECT * FROM raw.users"
    params = []
    
    if city:
        query += " WHERE LOWER(city) = LOWER($1)"
        params.append(city)
    
    query += f" ORDER BY id LIMIT ${len(params) + 1} OFFSET ${len(params) + 2}"
    params.extend([limit, offset])
    
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, *params)
    
    return [User(**dict(row)) for row in rows]


@app.get("/api/v1/users/{user_id}", response_model=User, tags=["Users"])
async def get_user(user_id: int):
    """
    Get a specific user by ID
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM raw.users WHERE id = $1",
            user_id
        )
    
    if not row:
        raise HTTPException(status_code=404, detail="User not found")
    
    return User(**dict(row))


@app.get("/api/v1/users/search/{email}", response_model=User, tags=["Users"])
async def search_user_by_email(email: str):
    """
    Search for a user by email
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM raw.users WHERE LOWER(email) = LOWER($1)",
            email
        )
    
    if not row:
        raise HTTPException(status_code=404, detail="User not found")
    
    return User(**dict(row))


# ============================================
# Statistics Endpoints
# ============================================

@app.get("/api/v1/stats/users", response_model=UserStats, tags=["Statistics"])
async def get_user_stats():
    """
    Get overall user statistics
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT
                COUNT(*) as total_users,
                COUNT(DISTINCT city) as unique_cities,
                COUNT(DISTINCT state) as unique_states,
                MIN(created_at) as first_user_date,
                MAX(created_at) as latest_user_date
            FROM raw.users
        """)
    
    return UserStats(**dict(row))


@app.get("/api/v1/stats/cities", response_model=List[CityStats], tags=["Statistics"])
async def get_city_stats(
    limit: int = Query(default=20, le=100, description="Number of top cities")
):
    """
    Get user statistics by city
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT
                city,
                COUNT(*) as user_count,
                ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as percentage
            FROM raw.users
            WHERE city IS NOT NULL AND city != ''
            GROUP BY city
            ORDER BY user_count DESC
            LIMIT $1
        """, limit)
    
    return [CityStats(**dict(row)) for row in rows]


# ============================================
# Main Entry Point
# ============================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
