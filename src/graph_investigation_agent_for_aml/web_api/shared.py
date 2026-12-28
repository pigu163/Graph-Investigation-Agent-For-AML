"""Shared API application, authentication and database connection."""

import os
import secrets
from typing import Annotated

import psycopg
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row

app = FastAPI(title="AML investigation API")
SCORE_LIMITATION = "This score is a snapshot at scored_at. Earlier events may be missing due to ingestion delays, and later arrivals can change the current score."
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:3000", "http://127.0.0.1:3000"],
                   allow_methods=["GET", "POST"], allow_headers=["Authorization", "Content-Type"])


def authorize(authorization: Annotated[str | None, Header()] = None):
    token = os.getenv("AML_API_TOKEN", "")
    if token and not secrets.compare_digest(authorization or "", f"Bearer {token}"):
        raise HTTPException(status_code=401, detail="Authentication required")


@app.exception_handler(psycopg.Error)
async def database_unavailable(request, exc):
    return JSONResponse(status_code=503, content={"detail": "Database unavailable or schema not initialized"})


def db_connect():
    return psycopg.connect(connect_timeout=3, row_factory=dict_row)
