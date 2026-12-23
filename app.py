"""
Capture Moments - AWS-Powered Photographer Booking System
Single-file Flask backend supporting both:
  - AWS Mode: Amazon DynamoDB + Amazon SNS via Boto3 default credential chain (IAM Roles / EC2 Instance Profile)
  - Local Demo Mode: Persistent JSON storage at instance/demo_data.json + simulated SNS notifications

Security note: Zero hardcoded AWS credentials. Environment variables hold only non-secret configuration.
"""

from __future__ import annotations

import csv
import datetime as dt
import functools
import io
import json
import logging
import os
import re
import secrets
import tempfile
import threading
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    EndpointConnectionError,
    NoCredentialsError,
    PartialCredentialsError,
)
from flask import (
    Flask,
    Response,
    abort,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.exceptions import HTTPException
from werkzeug.security import check_password_hash, generate_password_hash
from werkzeug.utils import secure_filename

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
UPLOAD_DIR = BASE_DIR / "static" / "images" / "uploads"
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"
SECRET_KEY_PATH = INSTANCE_DIR / ".flask_secret"

INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

ALLOWED_UPLOAD_EXTENSIONS = {"png", "jpg", "jpeg", "webp"}
MAX_UPLOAD_BYTES = 5 * 1024 * 1024  # 5 MB

APP_MODE_REQUESTED = os.getenv("APP_MODE", "auto").strip().lower()
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-south-1")).strip()
CAPTURE_MOMENTS_USE_AWS = os.getenv("CAPTURE_MOMENTS_USE_AWS", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
APP_CURRENCY = os.getenv("APP_CURRENCY", "INR").strip().upper()
CURRENCY_SYMBOL = {"INR": "₹", "USD": "$", "EUR": "€", "GBP": "£"}.get(APP_CURRENCY, "₹")

TABLE_NAMES = {
    "users": os.getenv("DYNAMODB_USERS_TABLE", "CaptureMoments_Users").strip(),
    "photographers": os.getenv("DYNAMODB_PHOTOGRAPHERS_TABLE", "CaptureMoments_Photographers").strip(),
    "bookings": os.getenv("DYNAMODB_BOOKINGS_TABLE", "CaptureMoments_Bookings").strip(),
    "reviews": os.getenv("DYNAMODB_REVIEWS_TABLE", "CaptureMoments_Reviews").strip(),
    "notifications": os.getenv("DYNAMODB_NOTIFICATIONS_TABLE", "CaptureMoments_Notifications").strip(),
}

PHOTOGRAPHY_CATEGORIES = [
    {
        "slug": "Weddings",
        "title": "Weddings & Elopements",
        "subtitle": "Timeless ceremonies, candid vows & editorial portraits",
        "image": "/static/images/cat-wedding.jpg",
    },
    {
        "slug": "Portraits",
        "title": "Portraits & Headshots",
        "subtitle": "Natural-light studio portraits and personal branding",
        "image": "/static/images/cat-portrait.jpg",
    },
    {
        "slug": "Corporate Events",
        "title": "Corporate & Summits",
        "subtitle": "Keynotes, galas, launches & executive coverage",
        "image": "/static/images/cat-corporate.jpg",
    },
    {
        "slug": "Product & Brand",
        "title": "Product & Commercial",
        "subtitle": "Tactile still life, lookbooks & campaign imagery",
        "image": "/static/images/cat-product.jpg",
    },
    {
        "slug": "Maternity & Family",
        "title": "Maternity & Family",
        "subtitle": "Warm documentary stories across every milestone",
        "image": "/static/images/cat-maternity.jpg",
    },
    {
        "slug": "Fashion & Editorial",
        "title": "Fashion & Editorial",
        "subtitle": "Architectural lookbooks & magazine-ready direction",
        "image": "/static/images/cat-fashion.jpg",
    },
    {
        "slug": "Destination & Travel",
        "title": "Destination & Travel",
        "subtitle": "Location storytelling across heritage venues & coasts",
        "image": "/static/images/cat-travel.jpg",
    },
    {
        "slug": "Food & Culinary",
        "title": "Food & Hospitality",
        "subtitle": "Overhead culinary styling & boutique hotel narratives",
        "image": "/static/images/cat-food.jpg",
    },
]

CATEGORY_NAMES = [c["slug"] for c in PHOTOGRAPHY_CATEGORIES]
TIME_SLOTS = ["Morning", "Afternoon", "Evening", "Full Day"]
TIME_SLOT_LABELS = {
    "Morning": "Morning (07:00 – 11:30)",
    "Afternoon": "Afternoon (12:30 – 16:30)",
    "Evening": "Golden Hour / Evening (17:00 – 21:30)",
    "Full Day": "Full Day Coverage (08:00 – 21:00)",
}
BOOKING_STATUSES = ["PENDING", "CONFIRMED", "COMPLETED", "CANCELLED", "DECLINED"]
ACTIVE_BLOCKING_STATUSES = {"PENDING", "CONFIRMED"}
VALID_ROLES = {"client", "photographer", "admin"}
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _load_or_create_secret_key() -> str:
    env_key = os.getenv("FLASK_SECRET_KEY", "").strip()
    if env_key and env_key != "change-this-to-a-long-random-string-in-production":
        return env_key
    if SECRET_KEY_PATH.exists():
        stored = SECRET_KEY_PATH.read_text(encoding="utf-8").strip()
        if len(stored) >= 32:
            return stored
    generated = secrets.token_hex(32)
    SECRET_KEY_PATH.write_text(generated, encoding="utf-8")
    return generated


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] capture-moments: %(message)s",
)
logger = logging.getLogger("capture_moments")


# ---------------------------------------------------------------------------
# Exceptions & Utility Helpers
# ---------------------------------------------------------------------------


class AppError(Exception):
    def __init__(self, message: str, status_code: int = 400, code: str = "BAD_REQUEST", details: Any = None):
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.details = details


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def generate_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def generate_reference_code() -> str:
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")
    token = secrets.token_hex(2).upper()
    return f"CM-{today}-{token}"


def to_dynamo(value: Any) -> Any:
    """Recursively convert Python floats to Decimal for DynamoDB compatibility."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return Decimal(str(round(value, 4)))
    if isinstance(value, int):
        return value
    if isinstance(value, list):
        return [to_dynamo(v) for v in value]
    if isinstance(value, dict):
        return {k: to_dynamo(v) for k, v in value.items()}
    return value


def from_dynamo(value: Any) -> Any:
    """Recursively convert DynamoDB Decimal values back to int/float for JSON serialization."""
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    if isinstance(value, list):
        return [from_dynamo(v) for v in value]
    if isinstance(value, dict):
        return {k: from_dynamo(v) for k, v in value.items()}
    return value


def safe_int(value: Any, default: int = 0, min_val: int | None = None, max_val: int | None = None) -> int:
    try:
        parsed = int(float(value))
    except (TypeError, ValueError):
        parsed = default
    if min_val is not None:
        parsed = max(min_val, parsed)
    if max_val is not None:
        parsed = min(max_val, parsed)
    return parsed


def safe_float(value: Any, default: float = 0.0, min_val: float | None = None, max_val: float | None = None) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        parsed = default
    if min_val is not None:
        parsed = max(min_val, parsed)
    if max_val is not None:
        parsed = min(max_val, parsed)
    return round(parsed, 2)


def validate_email(email: str) -> str:
    cleaned = (email or "").strip().lower()
    if not EMAIL_RE.match(cleaned):
        raise AppError("Please provide a valid email address.", 400, "INVALID_EMAIL")
    return cleaned


def validate_date(date_str: str, allow_past: bool = False) -> str:
    cleaned = (date_str or "").strip()
    if not DATE_RE.match(cleaned):
        raise AppError("Date must be in YYYY-MM-DD format.", 400, "INVALID_DATE")
    try:
        parsed = dt.date.fromisoformat(cleaned)
    except ValueError as exc:
        raise AppError("Invalid calendar date provided.", 400, "INVALID_DATE") from exc
    if not allow_past and parsed < dt.date.today():
        raise AppError("Event date cannot be in the past.", 400, "PAST_DATE")
    return cleaned


def clean_text(value: Any, max_len: int = 500) -> str:
    return str(value or "").strip()[:max_len]


def format_currency(amount: float | int) -> str:
    value = int(round(float(amount or 0)))
    return f"{CURRENCY_SYMBOL}{value:,}"


def slots_overlap(slot_a: str, slot_b: str) -> bool:
    if slot_a == "Full Day" or slot_b == "Full Day":
        return True
    return slot_a == slot_b


def sanitize_user(user: dict[str, Any] | None) -> dict[str, Any] | None:
    if not user:
        return None
    copy = dict(user)
    copy.pop("password_hash", None)
    copy.setdefault("favorites", [])
    return copy


def allowed_upload_file(filename: str) -> bool:
    return "." in filename and filename.rsplit(".", 1)[1].lower() in ALLOWED_UPLOAD_EXTENSIONS


def is_safe_image_url(url: str) -> bool:
    cleaned = (url or "").strip()
    if not cleaned:
        return False
    if cleaned.startswith("/static/images/"):
        return True
    if cleaned.startswith("https://") or cleaned.startswith("http://"):
        return True
    return False


# ---------------------------------------------------------------------------
# Realistic Photography Seed Data (Local Demo Mode Only)
# ---------------------------------------------------------------------------


def build_seed_data() -> dict[str, Any]:
    now = dt.date.today()

    def future_date(days: int) -> str:
        return (now + dt.timedelta(days=days)).isoformat()

    def past_date(days: int) -> str:
        return (now - dt.timedelta(days=days)).isoformat()

    def iso_days_ago(days: int, hour: int = 10) -> str:
        ts = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)
        ts = ts.replace(hour=hour, minute=15, second=0, microsecond=0)
        return ts.isoformat().replace("+00:00", "Z")

    users = [
        {
            "user_id": "usr_admin_01",
            "email": "admin@capturemoments.studio",
            "password_hash": generate_password_hash("Admin@123"),
            "full_name": "Meera Sundaram",
            "phone": "+91 98200 10001",
            "role": "admin",
            "city": "Bengaluru",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(180),
        },
        {
            "user_id": "usr_cli_01",
            "email": "aarav.mehta@example.com",
            "password_hash": generate_password_hash("Client@123"),
            "full_name": "Aarav Mehta",
            "phone": "+91 98201 44512",
            "role": "client",
            "city": "Mumbai",
            "favorites": ["pho_01", "pho_03", "pho_06"],
            "active": True,
            "created_at": iso_days_ago(95),
        },
        {
            "user_id": "usr_cli_02",
            "email": "diya.nair@example.com",
            "password_hash": generate_password_hash("Client@123"),
            "full_name": "Diya Nair",
            "phone": "+91 98450 32198",
            "role": "client",
            "city": "Bengaluru",
            "favorites": ["pho_02", "pho_05"],
            "active": True,
            "created_at": iso_days_ago(80),
        },
        {
            "user_id": "usr_cli_03",
            "email": "rohan.kulkarni@example.com",
            "password_hash": generate_password_hash("Client@123"),
            "full_name": "Rohan Kulkarni",
            "phone": "+91 98111 77823",
            "role": "client",
            "city": "New Delhi",
            "favorites": ["pho_04", "pho_07"],
            "active": True,
            "created_at": iso_days_ago(62),
        },
        {
            "user_id": "usr_pho_01",
            "email": "ananya.kapoor@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Ananya Kapoor",
            "phone": "+91 98204 88100",
            "role": "photographer",
            "city": "Mumbai",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(160),
        },
        {
            "user_id": "usr_pho_02",
            "email": "vikram.rao@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Vikram Rao",
            "phone": "+91 98452 66112",
            "role": "photographer",
            "city": "Bengaluru",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(150),
        },
        {
            "user_id": "usr_pho_03",
            "email": "ishita.sen@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Ishita Sen",
            "phone": "+91 98114 99201",
            "role": "photographer",
            "city": "New Delhi",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(142),
        },
        {
            "user_id": "usr_pho_04",
            "email": "kabir.malhotra@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Kabir Malhotra",
            "phone": "+91 98290 34110",
            "role": "photographer",
            "city": "Jaipur",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(135),
        },
        {
            "user_id": "usr_pho_05",
            "email": "nisha.reddy@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Nisha Reddy",
            "phone": "+91 98490 55802",
            "role": "photographer",
            "city": "Hyderabad",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(128),
        },
        {
            "user_id": "usr_pho_06",
            "email": "dev.fernandes@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Dev Fernandes",
            "phone": "+91 98221 77045",
            "role": "photographer",
            "city": "Goa",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(120),
        },
        {
            "user_id": "usr_pho_07",
            "email": "tara.iyer@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Tara Iyer",
            "phone": "+91 98401 41209",
            "role": "photographer",
            "city": "Chennai",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(112),
        },
        {
            "user_id": "usr_pho_08",
            "email": "siddharth.joshi@capturemoments.studio",
            "password_hash": generate_password_hash("Studio@123"),
            "full_name": "Siddharth Joshi",
            "phone": "+91 98295 88321",
            "role": "photographer",
            "city": "Udaipur",
            "favorites": [],
            "active": True,
            "created_at": iso_days_ago(100),
        },
    ]

    photographers = [
        {
            "photographer_id": "pho_01",
            "user_id": "usr_pho_01",
            "studio_name": "Atelier Lumière Weddings",
            "display_name": "Ananya Kapoor",
            "specialty": "Weddings",
            "categories": ["Weddings", "Destination & Travel", "Portraits"],
            "city": "Mumbai",
            "bio": "Editorial wedding storyteller crafting luminous, unhurried imagery rooted in genuine emotion and timeless film palettes. Over nine years documenting heritage courtyard weddings, intimate coastal vows, and multi-day celebrations across India and Europe.",
            "years_experience": 9,
            "starting_price": 65000,
            "currency": APP_CURRENCY,
            "camera_gear": ["Leica SL2-S", "Sony A1", "35mm f/1.4 GM", "85mm f/1.2", "Profoto A10"],
            "cover_image": "/static/images/hero-wedding.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_01_1",
                    "title": "Golden Courtyard Vows",
                    "category": "Weddings",
                    "image_url": "/static/images/hero-wedding.jpg",
                    "caption": "Late afternoon bridal walk through a sunlit heritage veranda.",
                },
                {
                    "id": "pf_01_2",
                    "title": "Ivory Floral Mandap",
                    "category": "Weddings",
                    "image_url": "/static/images/cat-wedding.jpg",
                    "caption": "Botanical ceremony arch framed by misty garden light.",
                },
                {
                    "id": "pf_01_3",
                    "title": "Coastal Old-Town Escape",
                    "category": "Destination & Travel",
                    "image_url": "/static/images/cat-travel.jpg",
                    "caption": "Pre-wedding editorial through terracotta alleys at sunset.",
                },
                {
                    "id": "pf_01_4",
                    "title": "Window-Lit Bridal Portrait",
                    "category": "Portraits",
                    "image_url": "/static/images/cat-portrait.jpg",
                    "caption": "Soft diffused studio light against warm limewash walls.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_01_a",
                    "name": "Intimate Vows Session",
                    "duration_hours": 4,
                    "deliverables": "220 color-graded photos, private online gallery, 48-hour sneak peeks",
                    "price": 65000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_01_b",
                    "name": "Signature Wedding Day",
                    "duration_hours": 10,
                    "deliverables": "2 photographers, 650 edited images, heirloom linen album (40 pages), sneak peeks",
                    "price": 125000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_01_c",
                    "name": "Royal Weekend Narrative",
                    "duration_hours": 24,
                    "deliverables": "3-person crew, pre-wedding film frames, 1,200 edited photos, 2 parent albums",
                    "price": 240000,
                    "popular": False,
                },
            ],
            "blocked_dates": [
                {"date": future_date(6), "reason": "Destination wedding travel day"},
                {"date": future_date(18), "reason": "Studio color-grading retreat"},
            ],
            "verified": True,
            "featured": True,
            "active": True,
            "avg_rating": 4.9,
            "review_count": 2,
            "completed_shoots": 148,
            "email": "ananya.kapoor@capturemoments.studio",
            "phone": "+91 98204 88100",
            "created_at": iso_days_ago(160),
            "updated_at": iso_days_ago(2),
        },
        {
            "photographer_id": "pho_02",
            "user_id": "usr_pho_02",
            "studio_name": "Quiet Frame Studio",
            "display_name": "Vikram Rao",
            "specialty": "Portraits",
            "categories": ["Portraits", "Corporate Events", "Fashion & Editorial"],
            "city": "Bengaluru",
            "bio": "Natural-light portraitist and executive branding specialist. Known for calm direction that brings effortless warmth and authority to founders, authors, actors, and modern creative teams.",
            "years_experience": 7,
            "starting_price": 14500,
            "currency": APP_CURRENCY,
            "camera_gear": ["Hasselblad X2D 100C", "Sony A7R V", "50mm f/1.2", "Westcott Scrim Jim"],
            "cover_image": "/static/images/cat-portrait.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_02_1",
                    "title": "Linen & Daylight Study",
                    "category": "Portraits",
                    "image_url": "/static/images/cat-portrait.jpg",
                    "caption": "Founder portrait series photographed purely with north window light.",
                },
                {
                    "id": "pf_02_2",
                    "title": "Keynote Presence",
                    "category": "Corporate Events",
                    "image_url": "/static/images/cat-corporate.jpg",
                    "caption": "Annual design leadership summit in central Bengaluru.",
                },
                {
                    "id": "pf_02_3",
                    "title": "Loft Studio Craft",
                    "category": "Portraits",
                    "image_url": "/static/images/photographer-studio.jpg",
                    "caption": "Inside the Indiranagar natural-light loft space.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_02_a",
                    "name": "Express Headshot Edit",
                    "duration_hours": 1,
                    "deliverables": "2 looks, 12 retouched high-res portraits, web & LinkedIn crops",
                    "price": 14500,
                    "popular": False,
                },
                {
                    "package_id": "pkg_02_b",
                    "name": "Personal Brand Story",
                    "duration_hours": 3,
                    "deliverables": "4 wardrobe changes, loft + outdoor locations, 40 edited images",
                    "price": 32000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_02_c",
                    "name": "Leadership Team Suite",
                    "duration_hours": 6,
                    "deliverables": "Up to 15 team members, consistent lighting setup, 24-hour press turnaround",
                    "price": 58000,
                    "popular": False,
                },
            ],
            "blocked_dates": [{"date": future_date(4), "reason": "Commercial studio booking"}],
            "verified": True,
            "featured": True,
            "active": True,
            "avg_rating": 4.9,
            "review_count": 2,
            "completed_shoots": 214,
            "email": "vikram.rao@capturemoments.studio",
            "phone": "+91 98452 66112",
            "created_at": iso_days_ago(150),
            "updated_at": iso_days_ago(3),
        },
        {
            "photographer_id": "pho_03",
            "user_id": "usr_pho_03",
            "studio_name": "Meridian Event Press",
            "display_name": "Ishita Sen",
            "specialty": "Corporate Events",
            "categories": ["Corporate Events", "Portraits", "Product & Brand"],
            "city": "New Delhi",
            "bio": "Fast-turnaround photojournalism for global summits, product launches, diplomatic receptions, and executive fireside chats. Delivering curated press selects live on-site within hours.",
            "years_experience": 11,
            "starting_price": 28000,
            "currency": APP_CURRENCY,
            "camera_gear": ["Canon EOS R3", "Canon EOS R5", "24-70mm f/2.8 L", "70-200mm f/2.8 L"],
            "cover_image": "/static/images/cat-corporate.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_03_1",
                    "title": "Architectural Summit Keynote",
                    "category": "Corporate Events",
                    "image_url": "/static/images/cat-corporate.jpg",
                    "caption": "Main stage illumination and atmospheric crowd composition.",
                },
                {
                    "id": "pf_03_2",
                    "title": "Product Launch Still Life",
                    "category": "Product & Brand",
                    "image_url": "/static/images/cat-product.jpg",
                    "caption": "Media kit product hero table for fragrance debut.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_03_a",
                    "name": "Half-Day Executive Brief",
                    "duration_hours": 4,
                    "deliverables": "150 edited photos, 10 same-evening press selects, full usage rights",
                    "price": 28000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_03_b",
                    "name": "Full-Day Summit Coverage",
                    "duration_hours": 9,
                    "deliverables": "2 photographers, live cloud selects every 2 hrs, 450 edited frames",
                    "price": 62000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_03_c",
                    "name": "Multi-Track Conference",
                    "duration_hours": 18,
                    "deliverables": "3 photographers across 2 days, speaker portraits, sponsor deliverables",
                    "price": 135000,
                    "popular": False,
                },
            ],
            "blocked_dates": [],
            "verified": True,
            "featured": True,
            "active": True,
            "avg_rating": 4.8,
            "review_count": 1,
            "completed_shoots": 310,
            "email": "ishita.sen@capturemoments.studio",
            "phone": "+91 98114 99201",
            "created_at": iso_days_ago(142),
            "updated_at": iso_days_ago(4),
        },
        {
            "photographer_id": "pho_04",
            "user_id": "usr_pho_04",
            "studio_name": "Sandstone Editorial",
            "display_name": "Kabir Malhotra",
            "specialty": "Fashion & Editorial",
            "categories": ["Fashion & Editorial", "Destination & Travel", "Portraits"],
            "city": "Jaipur",
            "bio": "Architectural fashion photographer blending sculptural daylight, heritage sandstone locations, and contemporary silhouettes for independent apparel labels, jewelry houses, and magazines.",
            "years_experience": 8,
            "starting_price": 38000,
            "currency": APP_CURRENCY,
            "camera_gear": ["Fujifilm GFX 100 II", "GF 45-100mm f/4", "Profoto B10X Plus"],
            "cover_image": "/static/images/cat-fashion.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_04_1",
                    "title": "Dusk Colonnade Lookbook",
                    "category": "Fashion & Editorial",
                    "image_url": "/static/images/cat-fashion.jpg",
                    "caption": "Autumn outerwear campaign framed in warm Rajasthan sandstone.",
                },
                {
                    "id": "pf_04_2",
                    "title": "Terracotta Alley Story",
                    "category": "Destination & Travel",
                    "image_url": "/static/images/cat-travel.jpg",
                    "caption": "Editorial travel spread at golden hour.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_04_a",
                    "name": "Capsule Lookbook",
                    "duration_hours": 4,
                    "deliverables": "Up to 8 looks, moodboard alignment, 35 retouched editorial plates",
                    "price": 38000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_04_b",
                    "name": "Seasonal Campaign Shoot",
                    "duration_hours": 8,
                    "deliverables": "Location scouting, tethered live review, 80 retouched campaign & e-com images",
                    "price": 78000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_04_c",
                    "name": "Destination Editorial",
                    "duration_hours": 16,
                    "deliverables": "Two-day shoot, full production support, lookbook + social reel frames",
                    "price": 152000,
                    "popular": False,
                },
            ],
            "blocked_dates": [{"date": future_date(11), "reason": "Autumn campaign shoot in Jodhpur"}],
            "verified": True,
            "featured": True,
            "active": True,
            "avg_rating": 4.8,
            "review_count": 1,
            "completed_shoots": 96,
            "email": "kabir.malhotra@capturemoments.studio",
            "phone": "+91 98290 34110",
            "created_at": iso_days_ago(135),
            "updated_at": iso_days_ago(5),
        },
        {
            "photographer_id": "pho_05",
            "user_id": "usr_pho_05",
            "studio_name": "Solstice Family Archive",
            "display_name": "Nisha Reddy",
            "specialty": "Maternity & Family",
            "categories": ["Maternity & Family", "Portraits", "Weddings"],
            "city": "Hyderabad",
            "bio": "Gentle, documentary maternity, newborn, and heirloom family photography. Sessions take place outdoors at sunset or inside the calm comfort of your home with zero forced posing.",
            "years_experience": 6,
            "starting_price": 16500,
            "currency": APP_CURRENCY,
            "camera_gear": ["Sony A7 IV", "35mm f/1.4 GM", "50mm f/1.2 GM", "Fujifilm X100VI"],
            "cover_image": "/static/images/cat-maternity.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_05_1",
                    "title": "Golden Meadow Maternity",
                    "category": "Maternity & Family",
                    "image_url": "/static/images/cat-maternity.jpg",
                    "caption": "Quiet backlit embrace during the final weeks before baby arrives.",
                },
                {
                    "id": "pf_05_2",
                    "title": "Garden Ceremony Memory",
                    "category": "Weddings",
                    "image_url": "/static/images/cat-wedding.jpg",
                    "caption": "Intimate backyard family celebration.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_05_a",
                    "name": "Golden Hour Maternity",
                    "duration_hours": 2,
                    "deliverables": "Outdoor park or home setting, 45 hand-edited photos, styling guide",
                    "price": 16500,
                    "popular": True,
                },
                {
                    "package_id": "pkg_05_b",
                    "name": "Newborn At-Home Story",
                    "duration_hours": 3,
                    "deliverables": "Unhurried baby-led pacing, 60 images, 10 fine-art cotton prints",
                    "price": 24000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_05_c",
                    "name": "Bump-to-Baby Duo",
                    "duration_hours": 5,
                    "deliverables": "Maternity + newborn sessions combined, linen keepsake box with 20 prints",
                    "price": 36000,
                    "popular": False,
                },
            ],
            "blocked_dates": [],
            "verified": True,
            "featured": False,
            "active": True,
            "avg_rating": 5.0,
            "review_count": 1,
            "completed_shoots": 132,
            "email": "nisha.reddy@capturemoments.studio",
            "phone": "+91 98490 55802",
            "created_at": iso_days_ago(128),
            "updated_at": iso_days_ago(6),
        },
        {
            "photographer_id": "pho_06",
            "user_id": "usr_pho_06",
            "studio_name": "Salt & Sun Stories",
            "display_name": "Dev Fernandes",
            "specialty": "Destination & Travel",
            "categories": ["Destination & Travel", "Weddings", "Food & Culinary"],
            "city": "Goa",
            "bio": "Boutique hospitality, coastal elopements, and sun-drenched travel assignments. Partnering with design hotels, destination couples, and independent magazines from Goa to Sri Lanka.",
            "years_experience": 7,
            "starting_price": 34000,
            "currency": APP_CURRENCY,
            "camera_gear": ["Leica Q3", "Sony A7R V", "24-70mm f/2.8 GM II", "DJI Mavic 3 Pro"],
            "cover_image": "/static/images/cat-travel.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_06_1",
                    "title": "Sunlit Heritage Lanes",
                    "category": "Destination & Travel",
                    "image_url": "/static/images/cat-travel.jpg",
                    "caption": "Architectural travel essay capturing dusk light on terracotta walls.",
                },
                {
                    "id": "pf_06_2",
                    "title": "Artisan Supper Club",
                    "category": "Food & Culinary",
                    "image_url": "/static/images/cat-food.jpg",
                    "caption": "Tabletop storytelling for a coastal farm-to-table residency.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_06_a",
                    "name": "Coastal Couple Walk",
                    "duration_hours": 3,
                    "deliverables": "Two scenic locations, drone frame set, 90 color-graded photographs",
                    "price": 34000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_06_b",
                    "name": "Hospitality Weekend",
                    "duration_hours": 10,
                    "deliverables": "Interiors, dining, lifestyle talent & aerial coverage, 120 licensing-ready assets",
                    "price": 74000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_06_c",
                    "name": "Intimate Destination Elopement",
                    "duration_hours": 8,
                    "deliverables": "Full ceremony & sunset portraits, analog film roll add-on, 450 edited frames",
                    "price": 92000,
                    "popular": False,
                },
            ],
            "blocked_dates": [{"date": future_date(9), "reason": "Resort campaign shoot"}],
            "verified": True,
            "featured": False,
            "active": True,
            "avg_rating": 4.9,
            "review_count": 1,
            "completed_shoots": 88,
            "email": "dev.fernandes@capturemoments.studio",
            "phone": "+91 98221 77045",
            "created_at": iso_days_ago(120),
            "updated_at": iso_days_ago(2),
        },
        {
            "photographer_id": "pho_07",
            "user_id": "usr_pho_07",
            "studio_name": "Form & Travertine Studio",
            "display_name": "Tara Iyer",
            "specialty": "Product & Brand",
            "categories": ["Product & Brand", "Food & Culinary", "Fashion & Editorial"],
            "city": "Chennai",
            "bio": "Minimalist commercial tabletop photographer specializing in skincare, fragrance, ceramics, artisanal beverages, and D2C launches using sculptural natural shadows and curated stone surfaces.",
            "years_experience": 5,
            "starting_price": 19000,
            "currency": APP_CURRENCY,
            "camera_gear": ["Phase One IQ4", "Nikon Z8", "105mm Micro", "Godox AD600 Pro"],
            "cover_image": "/static/images/cat-product.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_07_1",
                    "title": "Botanical Fragrance Series",
                    "category": "Product & Brand",
                    "image_url": "/static/images/cat-product.jpg",
                    "caption": "Amber vessel study with crisp architectural leaf shadows.",
                },
                {
                    "id": "pf_07_2",
                    "title": "Artisan Table Overhead",
                    "category": "Food & Culinary",
                    "image_url": "/static/images/cat-food.jpg",
                    "caption": "Rustic walnut styling for small-batch culinary brand.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_07_a",
                    "name": "SKU Launch Starter",
                    "duration_hours": 3,
                    "deliverables": "Up to 6 SKUs, custom stone/linen styling, 20 retouched e-com & hero shots",
                    "price": 19000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_07_b",
                    "name": "Brand Campaign Library",
                    "duration_hours": 7,
                    "deliverables": "15 stylized setups, art direction deck, 50 high-res print & web assets",
                    "price": 46000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_07_c",
                    "name": "Quarterly Content Retainer",
                    "duration_hours": 14,
                    "deliverables": "2 studio days, seasonal prop sourcing, 110 assets + stop-motion clips",
                    "price": 86000,
                    "popular": False,
                },
            ],
            "blocked_dates": [],
            "verified": True,
            "featured": False,
            "active": True,
            "avg_rating": 4.7,
            "review_count": 0,
            "completed_shoots": 74,
            "email": "tara.iyer@capturemoments.studio",
            "phone": "+91 98401 41209",
            "created_at": iso_days_ago(112),
            "updated_at": iso_days_ago(1),
        },
        {
            "photographer_id": "pho_08",
            "user_id": "usr_pho_08",
            "studio_name": "Saffron Table & Lens",
            "display_name": "Siddharth Joshi",
            "specialty": "Food & Culinary",
            "categories": ["Food & Culinary", "Product & Brand", "Destination & Travel"],
            "city": "Udaipur",
            "bio": "Moody editorial culinary and luxury hospitality photographer capturing Michelin-caliber tasting menus, heritage palace kitchens, craft cocktails, and chef portraits across western India.",
            "years_experience": 6,
            "starting_price": 22000,
            "currency": APP_CURRENCY,
            "camera_gear": ["Sony A7R V", "90mm f/2.8 Macro", "35mm f/1.4 GM", "Tether Tools Pro"],
            "cover_image": "/static/images/cat-food.jpg",
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": "pf_08_1",
                    "title": "Rustic Sourdough & Olive Oil",
                    "category": "Food & Culinary",
                    "image_url": "/static/images/cat-food.jpg",
                    "caption": "Side-lit walnut flatlay commissioned for seasonal tasting menu.",
                },
                {
                    "id": "pf_08_2",
                    "title": "Lake City Courtyard Light",
                    "category": "Destination & Travel",
                    "image_url": "/static/images/cat-travel.jpg",
                    "caption": "Boutique heritage property twilight exterior.",
                },
            ],
            "packages": [
                {
                    "package_id": "pkg_08_a",
                    "name": "Seasonal Menu Refresh",
                    "duration_hours": 4,
                    "deliverables": "15 dishes styled on location, 35 retouched photos for print & delivery apps",
                    "price": 22000,
                    "popular": True,
                },
                {
                    "package_id": "pkg_08_b",
                    "name": "Restaurant Grand Story",
                    "duration_hours": 8,
                    "deliverables": "Dishes, interiors, chef portraits & bar program, 85 curated assets",
                    "price": 49000,
                    "popular": False,
                },
                {
                    "package_id": "pkg_08_c",
                    "name": "Cookbook Visual Essay",
                    "duration_hours": 20,
                    "deliverables": "Multi-day production, prop library included, full CMYK print grading",
                    "price": 115000,
                    "popular": False,
                },
            ],
            "blocked_dates": [],
            "verified": False,
            "featured": False,
            "active": True,
            "avg_rating": 4.6,
            "review_count": 0,
            "completed_shoots": 53,
            "email": "siddharth.joshi@capturemoments.studio",
            "phone": "+91 98295 88321",
            "created_at": iso_days_ago(100),
            "updated_at": iso_days_ago(7),
        },
    ]

    bookings = [
        {
            "booking_id": "bkg_01",
            "reference_code": "CM-20261202-A19F",
            "client_id": "usr_cli_01",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44512",
            "photographer_id": "pho_01",
            "photographer_name": "Ananya Kapoor",
            "studio_name": "Atelier Lumière Weddings",
            "package_id": "pkg_01_b",
            "package_name": "Signature Wedding Day",
            "event_type": "Weddings",
            "event_date": future_date(14),
            "time_slot": "Full Day",
            "duration_hours": 10,
            "venue": "Taj Lands End Courtyard, Bandra West",
            "city": "Mumbai",
            "guest_count": 180,
            "total_price": 125000,
            "deposit_amount": 31250,
            "status": "CONFIRMED",
            "notes": "Focus on candid family moments during sunset pheras and warm courtyard lighting.",
            "photographer_note": "Scouting confirmed! Call sheet will be shared 3 days prior.",
            "cancel_reason": "",
            "review_submitted": False,
            "created_at": iso_days_ago(12),
            "updated_at": iso_days_ago(10),
        },
        {
            "booking_id": "bkg_02",
            "reference_code": "CM-20261215-B42C",
            "client_id": "usr_cli_01",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44512",
            "photographer_id": "pho_03",
            "photographer_name": "Ishita Sen",
            "studio_name": "Meridian Event Press",
            "package_id": "pkg_03_b",
            "package_name": "Full-Day Summit Coverage",
            "event_type": "Corporate Events",
            "event_date": future_date(22),
            "time_slot": "Full Day",
            "duration_hours": 9,
            "venue": "India Habitat Centre, Lodhi Road",
            "city": "New Delhi",
            "guest_count": 320,
            "total_price": 62000,
            "deposit_amount": 15500,
            "status": "PENDING",
            "notes": "Need 15 press-ready images for LinkedIn announcement before 6 PM.",
            "photographer_note": "",
            "cancel_reason": "",
            "review_submitted": False,
            "created_at": iso_days_ago(2),
            "updated_at": iso_days_ago(2),
        },
        {
            "booking_id": "bkg_03",
            "reference_code": "CM-20261110-C77D",
            "client_id": "usr_cli_01",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44512",
            "photographer_id": "pho_02",
            "photographer_name": "Vikram Rao",
            "studio_name": "Quiet Frame Studio",
            "package_id": "pkg_02_b",
            "package_name": "Personal Brand Story",
            "event_type": "Portraits",
            "event_date": past_date(28),
            "time_slot": "Morning",
            "duration_hours": 3,
            "venue": "Quiet Frame Loft, Indiranagar",
            "city": "Bengaluru",
            "guest_count": 1,
            "total_price": 32000,
            "deposit_amount": 8000,
            "status": "COMPLETED",
            "notes": "Editorial founder headshots for speaking deck and website relaunch.",
            "photographer_note": "Full gallery delivered with print & web exports.",
            "cancel_reason": "",
            "review_submitted": True,
            "created_at": iso_days_ago(42),
            "updated_at": iso_days_ago(25),
        },
        {
            "booking_id": "bkg_04",
            "reference_code": "CM-20261103-D18A",
            "client_id": "usr_cli_02",
            "client_name": "Diya Nair",
            "client_email": "diya.nair@example.com",
            "client_phone": "+91 98450 32198",
            "photographer_id": "pho_05",
            "photographer_name": "Nisha Reddy",
            "studio_name": "Solstice Family Archive",
            "package_id": "pkg_05_a",
            "package_name": "Golden Hour Maternity",
            "event_type": "Maternity & Family",
            "event_date": past_date(18),
            "time_slot": "Evening",
            "duration_hours": 2,
            "venue": "Botanical Meadow Trail, Jubilee Hills",
            "city": "Hyderabad",
            "guest_count": 2,
            "total_price": 16500,
            "deposit_amount": 4125,
            "status": "COMPLETED",
            "notes": "Warm linen outfits and candid relaxed poses.",
            "photographer_note": "Loved capturing this chapter for you both!",
            "cancel_reason": "",
            "review_submitted": True,
            "created_at": iso_days_ago(33),
            "updated_at": iso_days_ago(16),
        },
        {
            "booking_id": "bkg_05",
            "reference_code": "CM-20261218-E90K",
            "client_id": "usr_cli_02",
            "client_name": "Diya Nair",
            "client_email": "diya.nair@example.com",
            "client_phone": "+91 98450 32198",
            "photographer_id": "pho_02",
            "photographer_name": "Vikram Rao",
            "studio_name": "Quiet Frame Studio",
            "package_id": "pkg_02_a",
            "package_name": "Express Headshot Edit",
            "event_type": "Portraits",
            "event_date": future_date(8),
            "time_slot": "Afternoon",
            "duration_hours": 1,
            "venue": "Quiet Frame Loft, Indiranagar",
            "city": "Bengaluru",
            "guest_count": 1,
            "total_price": 14500,
            "deposit_amount": 3625,
            "status": "CONFIRMED",
            "notes": "Updated executive portrait for board bio.",
            "photographer_note": "Studio wardrobe steamer ready for your session.",
            "cancel_reason": "",
            "review_submitted": False,
            "created_at": iso_days_ago(5),
            "updated_at": iso_days_ago(4),
        },
        {
            "booking_id": "bkg_06",
            "reference_code": "CM-20261025-F55P",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "client_email": "rohan.kulkarni@example.com",
            "client_phone": "+91 98111 77823",
            "photographer_id": "pho_04",
            "photographer_name": "Kabir Malhotra",
            "studio_name": "Sandstone Editorial",
            "package_id": "pkg_04_b",
            "package_name": "Seasonal Campaign Shoot",
            "event_type": "Fashion & Editorial",
            "event_date": past_date(35),
            "time_slot": "Full Day",
            "duration_hours": 8,
            "venue": "Johari Heritage Courtyard",
            "city": "Jaipur",
            "guest_count": 12,
            "total_price": 78000,
            "deposit_amount": 19500,
            "status": "COMPLETED",
            "notes": "Autumn resortwear campaign — 10 hero looks.",
            "photographer_note": "Retouched TIFF master set uploaded.",
            "cancel_reason": "",
            "review_submitted": True,
            "created_at": iso_days_ago(50),
            "updated_at": iso_days_ago(30),
        },
        {
            "booking_id": "bkg_07",
            "reference_code": "CM-20261219-G11Q",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "client_email": "rohan.kulkarni@example.com",
            "client_phone": "+91 98111 77823",
            "photographer_id": "pho_01",
            "photographer_name": "Ananya Kapoor",
            "studio_name": "Atelier Lumière Weddings",
            "package_id": "pkg_01_a",
            "package_name": "Intimate Vows Session",
            "event_type": "Weddings",
            "event_date": future_date(29),
            "time_slot": "Evening",
            "duration_hours": 4,
            "venue": "Alibaug Villa Lawn",
            "city": "Mumbai",
            "guest_count": 45,
            "total_price": 65000,
            "deposit_amount": 16250,
            "status": "PENDING",
            "notes": "Intimate engagement dinner and twilight couple portraits.",
            "photographer_note": "",
            "cancel_reason": "",
            "review_submitted": False,
            "created_at": iso_days_ago(1),
            "updated_at": iso_days_ago(1),
        },
        {
            "booking_id": "bkg_08",
            "reference_code": "CM-20261128-H23W",
            "client_id": "usr_cli_02",
            "client_name": "Diya Nair",
            "client_email": "diya.nair@example.com",
            "client_phone": "+91 98450 32198",
            "photographer_id": "pho_06",
            "photographer_name": "Dev Fernandes",
            "studio_name": "Salt & Sun Stories",
            "package_id": "pkg_06_a",
            "package_name": "Coastal Couple Walk",
            "event_type": "Destination & Travel",
            "event_date": future_date(38),
            "time_slot": "Evening",
            "duration_hours": 3,
            "venue": "Fontainhas & Miramar Promenade",
            "city": "Goa",
            "guest_count": 2,
            "total_price": 34000,
            "deposit_amount": 8500,
            "status": "CANCELLED",
            "notes": "Anniversary weekend shoot.",
            "photographer_note": "",
            "cancel_reason": "Travel dates moved due to conference schedule.",
            "review_submitted": False,
            "created_at": iso_days_ago(14),
            "updated_at": iso_days_ago(9),
        },
        {
            "booking_id": "bkg_09",
            "reference_code": "CM-20261015-J64M",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "client_email": "rohan.kulkarni@example.com",
            "client_phone": "+91 98111 77823",
            "photographer_id": "pho_03",
            "photographer_name": "Ishita Sen",
            "studio_name": "Meridian Event Press",
            "package_id": "pkg_03_a",
            "package_name": "Half-Day Executive Brief",
            "event_type": "Corporate Events",
            "event_date": past_date(52),
            "time_slot": "Morning",
            "duration_hours": 4,
            "venue": "The Imperial Ballroom, Janpath",
            "city": "New Delhi",
            "guest_count": 110,
            "total_price": 28000,
            "deposit_amount": 7000,
            "status": "COMPLETED",
            "notes": "Press breakfast and founder panel.",
            "photographer_note": "Press pack sent within 3 hours.",
            "cancel_reason": "",
            "review_submitted": True,
            "created_at": iso_days_ago(60),
            "updated_at": iso_days_ago(50),
        },
        {
            "booking_id": "bkg_10",
            "reference_code": "CM-20261119-K88Z",
            "client_id": "usr_cli_01",
            "client_name": "Aarav Mehta",
            "client_email": "aarav.mehta@example.com",
            "client_phone": "+91 98201 44512",
            "photographer_id": "pho_07",
            "photographer_name": "Tara Iyer",
            "studio_name": "Form & Travertine Studio",
            "package_id": "pkg_07_a",
            "package_name": "SKU Launch Starter",
            "event_type": "Product & Brand",
            "event_date": future_date(16),
            "time_slot": "Morning",
            "duration_hours": 3,
            "venue": "Studio Shipping Drop-off",
            "city": "Chennai",
            "guest_count": 1,
            "total_price": 19000,
            "deposit_amount": 4750,
            "status": "DECLINED",
            "notes": "Glass candle jars shoot.",
            "photographer_note": "Fragile glass prop lead time needed 5 extra days — happy to rebook next week.",
            "cancel_reason": "",
            "review_submitted": False,
            "created_at": iso_days_ago(8),
            "updated_at": iso_days_ago(7),
        },
    ]

    reviews = [
        {
            "photographer_id": "pho_01",
            "review_id": "rev_01",
            "booking_id": "hist_01",
            "client_id": "usr_cli_02",
            "client_name": "Diya Nair",
            "rating": 5,
            "title": "Every frame feels like a quiet cinema still",
            "comment": "Ananya has an extraordinary gift for calming a busy wedding morning while catching the most tender unspoken moments. Our gallery left the entire family speechless.",
            "event_type": "Weddings",
            "photographer_reply": "Thank you so much Diya — capturing your garden vows was pure magic for our entire team.",
            "replied_at": iso_days_ago(40),
            "created_at": iso_days_ago(44),
        },
        {
            "photographer_id": "pho_01",
            "review_id": "rev_02",
            "booking_id": "hist_02",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "rating": 5,
            "title": "Seamless direction and unforgettable golden light",
            "comment": "From pre-wedding scouting to delivering sneak peeks in 36 hours, Atelier Lumière operates with remarkable poise.",
            "event_type": "Weddings",
            "photographer_reply": "",
            "replied_at": "",
            "created_at": iso_days_ago(21),
        },
        {
            "photographer_id": "pho_02",
            "review_id": "rev_03",
            "booking_id": "bkg_03",
            "client_id": "usr_cli_01",
            "client_name": "Aarav Mehta",
            "rating": 5,
            "title": "Effortless portraits that genuinely look like me",
            "comment": "I usually dread cameras, yet Vikram kept the Indiranagar loft calm and collaborative. My new site photos doubled keynote inquiries.",
            "event_type": "Portraits",
            "photographer_reply": "Thrilled to hear they are working so well for your relaunch, Aarav!",
            "replied_at": iso_days_ago(23),
            "created_at": iso_days_ago(24),
        },
        {
            "photographer_id": "pho_02",
            "review_id": "rev_04",
            "booking_id": "hist_04",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "rating": 5,
            "title": "Consistent editorial polish across our whole team",
            "comment": "Booked Quiet Frame for our leadership suite and every single portrait felt warm, intentional, and cohesive.",
            "event_type": "Corporate Events",
            "photographer_reply": "",
            "replied_at": "",
            "created_at": iso_days_ago(38),
        },
        {
            "photographer_id": "pho_03",
            "review_id": "rev_05",
            "booking_id": "bkg_09",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "rating": 5,
            "title": "Press selects arrived before our panel wrapped",
            "comment": "Ishita anticipates lighting changes and speaker gestures better than anyone we have hired for Delhi summits.",
            "event_type": "Corporate Events",
            "photographer_reply": "Always a pleasure partnering with your communications team, Rohan.",
            "replied_at": iso_days_ago(48),
            "created_at": iso_days_ago(49),
        },
        {
            "photographer_id": "pho_04",
            "review_id": "rev_06",
            "booking_id": "bkg_06",
            "client_id": "usr_cli_03",
            "client_name": "Rohan Kulkarni",
            "rating": 5,
            "title": "Magazine-caliber lookbook with zero chaos",
            "comment": "Kabir scouted sandstone arches that matched our fabric palette perfectly. Clean tethered previews made sign-off effortless.",
            "event_type": "Fashion & Editorial",
            "photographer_reply": "That dusk light in Johari Courtyard was unforgettable — excited for spring!",
            "replied_at": iso_days_ago(28),
            "created_at": iso_days_ago(29),
        },
        {
            "photographer_id": "pho_05",
            "review_id": "rev_07",
            "booking_id": "bkg_04",
            "client_id": "usr_cli_02",
            "client_name": "Diya Nair",
            "rating": 5,
            "title": "Gentle, patient, and deeply heartfelt",
            "comment": "Nisha guided us gently in the golden hour meadow and delivered soft film-toned images we will frame forever.",
            "event_type": "Maternity & Family",
            "photographer_reply": "Thank you Diya! Cannot wait to photograph your little one next.",
            "replied_at": iso_days_ago(14),
            "created_at": iso_days_ago(15),
        },
        {
            "photographer_id": "pho_06",
            "review_id": "rev_08",
            "booking_id": "hist_08",
            "client_id": "usr_cli_01",
            "client_name": "Aarav Mehta",
            "rating": 5,
            "title": "Rich textures and coastal warmth",
            "comment": "Dev captured our boutique villa retreat in Goa with effortless storytelling across dining, architecture, and candids.",
            "event_type": "Destination & Travel",
            "photographer_reply": "",
            "replied_at": "",
            "created_at": iso_days_ago(55),
        },
    ]

    notifications = [
        {
            "notification_id": "ntf_01",
            "booking_id": "bkg_01",
            "event_type": "BOOKING_CONFIRMED",
            "recipient_id": "usr_cli_01",
            "recipient_email": "aarav.mehta@example.com",
            "subject": "[Capture Moments] Booking Confirmed: CM-20261202-A19F",
            "message": "Your Signature Wedding Day booking with Atelier Lumière Weddings on " + future_date(14) + " (Full Day) has been confirmed. Venue: Taj Lands End Courtyard, Bandra West.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-a19f001122",
            "status": "SIMULATED",
            "read": False,
            "error_detail": "",
            "created_at": iso_days_ago(10, 14),
        },
        {
            "notification_id": "ntf_02",
            "booking_id": "bkg_02",
            "event_type": "BOOKING_CREATED",
            "recipient_id": "usr_pho_03",
            "recipient_email": "ishita.sen@capturemoments.studio",
            "subject": "[Capture Moments] New Booking Request: CM-20261215-B42C",
            "message": "Aarav Mehta requested Full-Day Summit Coverage on " + future_date(22) + " at India Habitat Centre, Lodhi Road. Please confirm or decline in Studio Dashboard.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-b42c334455",
            "status": "SIMULATED",
            "read": False,
            "error_detail": "",
            "created_at": iso_days_ago(2, 11),
        },
        {
            "notification_id": "ntf_03",
            "booking_id": "bkg_07",
            "event_type": "BOOKING_CREATED",
            "recipient_id": "usr_pho_01",
            "recipient_email": "ananya.kapoor@capturemoments.studio",
            "subject": "[Capture Moments] New Booking Request: CM-20261219-G11Q",
            "message": "Rohan Kulkarni requested Intimate Vows Session on " + future_date(29) + " at Alibaug Villa Lawn. Estimated total: ₹65,000.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-g11q667788",
            "status": "SIMULATED",
            "read": False,
            "error_detail": "",
            "created_at": iso_days_ago(1, 16),
        },
        {
            "notification_id": "ntf_04",
            "booking_id": "bkg_03",
            "event_type": "BOOKING_COMPLETED",
            "recipient_id": "usr_cli_01",
            "recipient_email": "aarav.mehta@example.com",
            "subject": "[Capture Moments] Shoot Completed: Share Your Review",
            "message": "Thank you for shooting with Quiet Frame Studio! Leave a verified review to help other clients discover Vikram Rao.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-c77d990011",
            "status": "SIMULATED",
            "read": True,
            "error_detail": "",
            "created_at": iso_days_ago(25, 9),
        },
        {
            "notification_id": "ntf_05",
            "booking_id": "bkg_04",
            "event_type": "REVIEW_POSTED",
            "recipient_id": "usr_pho_05",
            "recipient_email": "nisha.reddy@capturemoments.studio",
            "subject": "[Capture Moments] New 5-Star Review Received",
            "message": "Diya Nair rated Solstice Family Archive 5/5: 'Gentle, patient, and deeply heartfelt'.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-d18a223344",
            "status": "SIMULATED",
            "read": True,
            "error_detail": "",
            "created_at": iso_days_ago(15, 18),
        },
        {
            "notification_id": "ntf_06",
            "booking_id": "bkg_08",
            "event_type": "BOOKING_CANCELLED",
            "recipient_id": "usr_pho_06",
            "recipient_email": "dev.fernandes@capturemoments.studio",
            "subject": "[Capture Moments] Booking Cancelled: CM-20261128-H23W",
            "message": "Diya Nair cancelled the Coastal Couple Walk scheduled for " + future_date(38) + ". Reason: Travel dates moved due to conference schedule.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-h23w556677",
            "status": "SIMULATED",
            "read": True,
            "error_detail": "",
            "created_at": iso_days_ago(9, 13),
        },
        {
            "notification_id": "ntf_07",
            "booking_id": "bkg_10",
            "event_type": "BOOKING_DECLINED",
            "recipient_id": "usr_cli_01",
            "recipient_email": "aarav.mehta@example.com",
            "subject": "[Capture Moments] Booking Update: CM-20261119-K88Z",
            "message": "Form & Travertine Studio declined SKU Launch Starter on " + future_date(16) + ". Note: Fragile glass prop lead time needed 5 extra days — happy to rebook next week.",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-k88z889900",
            "status": "SIMULATED",
            "read": False,
            "error_detail": "",
            "created_at": iso_days_ago(7, 15),
        },
        {
            "notification_id": "ntf_08",
            "booking_id": "bkg_05",
            "event_type": "BOOKING_CONFIRMED",
            "recipient_id": "usr_cli_02",
            "recipient_email": "diya.nair@example.com",
            "subject": "[Capture Moments] Booking Confirmed: CM-20261218-E90K",
            "message": "Quiet Frame Studio confirmed Express Headshot Edit on " + future_date(8) + " (Afternoon).",
            "channel": "LOCAL_SIMULATED",
            "sns_topic_arn": SNS_TOPIC_ARN or "local://simulated-capture-moments-sns",
            "sns_message_id": "sim-e90k112233",
            "status": "SIMULATED",
            "read": False,
            "error_detail": "",
            "created_at": iso_days_ago(4, 12),
        },
    ]

    return {
        "meta": {"seeded_at": utc_now_iso(), "schema_version": "1.0"},
        "users": users,
        "photographers": photographers,
        "bookings": bookings,
        "reviews": reviews,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Dual-Mode Storage Engine (Amazon DynamoDB + SNS  |  Local JSON Simulation)
# ---------------------------------------------------------------------------


class DataStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode: str = "local"
        self.status_reason: str = "Initializing..."
        self.dynamodb_resource = None
        self.dynamodb_client = None
        self.sns_client = None
        self.tables: dict[str, Any] = {}
        self.initialize()

    def _init_boto_clients(self, fast_probe: bool = False) -> None:
        cfg = (
            BotoConfig(
                region_name=AWS_REGION,
                connect_timeout=1.5,
                read_timeout=2.0,
                retries={"max_attempts": 0},
            )
            if fast_probe
            else BotoConfig(
                region_name=AWS_REGION,
                connect_timeout=5.0,
                read_timeout=10.0,
                retries={"max_attempts": 3, "mode": "standard"},
            )
        )
        # Uses Boto3's default credential provider chain (IAM Role / EC2 Instance Profile / env).
        boto_session = boto3.Session(region_name=AWS_REGION)
        self.dynamodb_resource = boto_session.resource("dynamodb", config=cfg)
        self.dynamodb_client = boto_session.client("dynamodb", config=cfg)
        self.sns_client = boto_session.client("sns", config=cfg)
        self.tables = {k: self.dynamodb_resource.Table(name) for k, name in TABLE_NAMES.items()}

    def initialize(self) -> None:
        if APP_MODE_REQUESTED == "local":
            self.mode = "local"
            self.status_reason = "APP_MODE=local — running with persistent JSON store (instance/demo_data.json) and simulated SNS."
            self._ensure_local_file()
            logger.info(self.status_reason)
            return

        if APP_MODE_REQUESTED == "aws":
            self.mode = "aws"
            self._init_boto_clients(fast_probe=False)
            self.status_reason = (
                f"APP_MODE=aws — connected to Amazon DynamoDB ({AWS_REGION}) via Boto3 default IAM credential chain."
            )
            if not SNS_TOPIC_ARN:
                self.status_reason += " Warning: SNS_TOPIC_ARN is not set; SNS publishes will record as skipped/failed."
            logger.info(self.status_reason)
            return

        # APP_MODE=auto: probe AWS only when deployment signals are present so local dev starts instantly.
        deployment_hint = bool(
            CAPTURE_MOMENTS_USE_AWS
            or os.getenv("AWS_EXECUTION_ENV")
            or os.getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
            or SNS_TOPIC_ARN
        )
        if deployment_hint:
            try:
                self._init_boto_clients(fast_probe=True)
                self.dynamodb_client.describe_table(TableName=TABLE_NAMES["users"])
                self._init_boto_clients(fast_probe=False)
                self.mode = "aws"
                self.status_reason = f"Auto-detected reachable AWS DynamoDB in {AWS_REGION} via IAM credential chain."
                logger.info(self.status_reason)
                return
            except Exception as exc:
                self.status_reason = (
                    f"AWS auto-detection unavailable ({type(exc).__name__}); falling back cleanly to Local Demo Mode."
                )
                logger.warning(self.status_reason)
        else:
            self.status_reason = (
                "Local Demo Mode active (set APP_MODE=aws or CAPTURE_MOMENTS_USE_AWS=true on EC2 with IAM Role for AWS Mode)."
            )
            logger.info(self.status_reason)

        self.mode = "local"
        self._ensure_local_file()

    def _ensure_local_file(self) -> None:
        with self._lock:
            if not DEMO_DATA_PATH.exists():
                self._save_local(build_seed_data())
                logger.info("Seeded local demo database at %s", DEMO_DATA_PATH)
            else:
                # Validate readable JSON without destroying user records
                try:
                    data = json.loads(DEMO_DATA_PATH.read_text(encoding="utf-8"))
                    for key in ("users", "photographers", "bookings", "reviews", "notifications"):
                        data.setdefault(key, [])
                except (json.JSONDecodeError, OSError):
                    backup = INSTANCE_DIR / f"demo_data.corrupt.{int(dt.datetime.now().timestamp())}.json"
                    DEMO_DATA_PATH.replace(backup)
                    self._save_local(build_seed_data())
                    logger.warning("Corrupt demo_data.json backed up to %s and reseeded.", backup)

    def _load_local(self) -> dict[str, Any]:
        with self._lock:
            self._ensure_local_file()
            return json.loads(DEMO_DATA_PATH.read_text(encoding="utf-8"))

    def _save_local(self, data: dict[str, Any]) -> None:
        import time

        with self._lock:
            INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
            serialized = json.dumps(data, indent=2, ensure_ascii=False)
            fd, tmp_name = tempfile.mkstemp(dir=str(INSTANCE_DIR), prefix="demo_", suffix=".tmp")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(serialized)
                    fh.flush()
                    os.fsync(fh.fileno())
                replaced = False
                for attempt in range(6):
                    try:
                        os.replace(tmp_name, DEMO_DATA_PATH)
                        replaced = True
                        break
                    except PermissionError:
                        # Windows / OneDrive sync may transiently lock the destination file
                        time.sleep(0.05 * (attempt + 1))
                if not replaced:
                    DEMO_DATA_PATH.write_text(serialized, encoding="utf-8")
            finally:
                if os.path.exists(tmp_name):
                    try:
                        os.unlink(tmp_name)
                    except OSError:
                        pass

    def _handle_aws_error(self, exc: Exception, context: str) -> AppError:
        logger.error("AWS error during %s: %s", context, exc)
        if isinstance(exc, (NoCredentialsError, PartialCredentialsError)):
            return AppError(
                "AWS credentials not available. Attach an IAM Instance Profile to your EC2 instance or run in APP_MODE=local.",
                503,
                "AWS_NO_CREDENTIALS",
            )
        if isinstance(exc, EndpointConnectionError):
            return AppError(
                f"Unable to reach AWS services in region {AWS_REGION}. Verify network access and AWS_REGION.",
                503,
                "AWS_UNREACHABLE",
            )
        if isinstance(exc, ClientError):
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            msg = exc.response.get("Error", {}).get("Message", str(exc))
            if code in {"AccessDenied", "AccessDeniedException", "UnauthorizedOperation"}:
                return AppError(
                    f"AWS IAM permission denied while executing {context}. Verify deploy/iam-policy.json permissions.",
                    403,
                    "AWS_ACCESS_DENIED",
                    {"aws_code": code},
                )
            if code == "ResourceNotFoundException":
                return AppError(
                    f"Required DynamoDB table or SNS resource not found ({context}). Provision resources using deploy/setup-aws.sh.",
                    503,
                    "AWS_RESOURCE_NOT_FOUND",
                    {"aws_code": code},
                )
            return AppError(f"AWS service error ({code}): {msg}", 502, "AWS_CLIENT_ERROR", {"aws_code": code})
        if isinstance(exc, BotoCoreError):
            return AppError(f"AWS SDK error during {context}: {exc}", 502, "AWS_BOTOCORE_ERROR")
        return AppError(f"Unexpected storage error during {context}.", 500, "STORAGE_ERROR")

    def _scan_all(self, table_key: str) -> list[dict[str, Any]]:
        try:
            table = self.tables[table_key]
            items: list[dict[str, Any]] = []
            resp = table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                items.extend(resp.get("Items", []))
            return [from_dynamo(i) for i in items]
        except Exception as exc:
            raise self._handle_aws_error(exc, f"scan {TABLE_NAMES[table_key]}") from exc

    def health_info(self) -> dict[str, Any]:
        info: dict[str, Any] = {
            "mode": self.mode,
            "requested_mode": APP_MODE_REQUESTED,
            "status_reason": self.status_reason,
            "region": AWS_REGION,
            "tables": TABLE_NAMES,
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "sns_topic_arn": SNS_TOPIC_ARN if SNS_TOPIC_ARN else None,
            "local_storage_path": str(DEMO_DATA_PATH.relative_to(BASE_DIR)) if self.mode == "local" else None,
            "currency": APP_CURRENCY,
            "currency_symbol": CURRENCY_SYMBOL,
            "credential_strategy": "AWS IAM Role / EC2 Instance Profile (Boto3 default chain — no hardcoded keys)",
            "table_health": {},
        }
        if self.mode == "aws" and self.dynamodb_client:
            for key, name in TABLE_NAMES.items():
                try:
                    resp = self.dynamodb_client.describe_table(TableName=name)
                    info["table_health"][key] = resp["Table"]["TableStatus"]
                except Exception as exc:
                    err = self._handle_aws_error(exc, f"describe_table {name}")
                    info["table_health"][key] = f"ERROR: {err.code}"
        else:
            for key in TABLE_NAMES:
                info["table_health"][key] = "LOCAL_JSON_READY"
        return info

    def reseed_local(self) -> dict[str, Any]:
        if self.mode != "local":
            raise AppError("Reseeding demo data is only permitted in Local Demo Mode.", 403, "FORBIDDEN_IN_AWS_MODE")
        seeded = build_seed_data()
        self._save_local(seeded)
        return {
            "users": len(seeded["users"]),
            "photographers": len(seeded["photographers"]),
            "bookings": len(seeded["bookings"]),
            "reviews": len(seeded["reviews"]),
            "notifications": len(seeded["notifications"]),
        }

    # --- Users ---
    def list_users(self) -> list[dict[str, Any]]:
        if self.mode == "local":
            return self._load_local()["users"]
        return self._scan_all("users")

    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        if not user_id:
            return None
        if self.mode == "local":
            return next((u for u in self._load_local()["users"] if u["user_id"] == user_id), None)
        try:
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except Exception as exc:
            raise self._handle_aws_error(exc, "get user") from exc

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        target = email.strip().lower()
        if self.mode == "local":
            return next((u for u in self._load_local()["users"] if u["email"].lower() == target), None)
        try:
            from boto3.dynamodb.conditions import Key

            resp = self.tables["users"].query(
                IndexName="email-index",
                KeyConditionExpression=Key("email").eq(target),
                Limit=1,
            )
            items = resp.get("Items", [])
            return from_dynamo(items[0]) if items else None
        except Exception as exc:
            raise self._handle_aws_error(exc, "query user by email") from exc

    def put_user(self, user: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                idx = next((i for i, u in enumerate(data["users"]) if u["user_id"] == user["user_id"]), None)
                if idx is None:
                    data["users"].append(user)
                else:
                    data["users"][idx] = user
                self._save_local(data)
            return user
        try:
            self.tables["users"].put_item(Item=to_dynamo(user))
            return user
        except Exception as exc:
            raise self._handle_aws_error(exc, "put user") from exc

    # --- Photographers ---
    def list_photographers(self, include_inactive: bool = False) -> list[dict[str, Any]]:
        if self.mode == "local":
            items = self._load_local()["photographers"]
        else:
            items = self._scan_all("photographers")
        if include_inactive:
            return items
        return [p for p in items if p.get("active", True)]

    def get_photographer(self, photographer_id: str) -> dict[str, Any] | None:
        if self.mode == "local":
            return next(
                (p for p in self._load_local()["photographers"] if p["photographer_id"] == photographer_id),
                None,
            )
        try:
            resp = self.tables["photographers"].get_item(Key={"photographer_id": photographer_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except Exception as exc:
            raise self._handle_aws_error(exc, "get photographer") from exc

    def get_photographer_by_user(self, user_id: str) -> dict[str, Any] | None:
        return next((p for p in self.list_photographers(include_inactive=True) if p.get("user_id") == user_id), None)

    def put_photographer(self, photographer: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                idx = next(
                    (i for i, p in enumerate(data["photographers"]) if p["photographer_id"] == photographer["photographer_id"]),
                    None,
                )
                if idx is None:
                    data["photographers"].append(photographer)
                else:
                    data["photographers"][idx] = photographer
                self._save_local(data)
            return photographer
        try:
            self.tables["photographers"].put_item(Item=to_dynamo(photographer))
            return photographer
        except Exception as exc:
            raise self._handle_aws_error(exc, "put photographer") from exc

    def delete_photographer(self, photographer_id: str) -> bool:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                before = len(data["photographers"])
                data["photographers"] = [p for p in data["photographers"] if p["photographer_id"] != photographer_id]
                if len(data["photographers"]) == before:
                    return False
                self._save_local(data)
                return True
        try:
            self.tables["photographers"].delete_item(Key={"photographer_id": photographer_id})
            return True
        except Exception as exc:
            raise self._handle_aws_error(exc, "delete photographer") from exc

    # --- Bookings ---
    def list_bookings(self) -> list[dict[str, Any]]:
        if self.mode == "local":
            items = self._load_local()["bookings"]
        else:
            items = self._scan_all("bookings")
        return sorted(items, key=lambda b: b.get("created_at", ""), reverse=True)

    def list_bookings_by_client(self, client_id: str) -> list[dict[str, Any]]:
        if self.mode == "local":
            items = [b for b in self._load_local()["bookings"] if b.get("client_id") == client_id]
        else:
            try:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["bookings"].query(
                    IndexName="client-date-index",
                    KeyConditionExpression=Key("client_id").eq(client_id),
                )
                items = [from_dynamo(i) for i in resp.get("Items", [])]
            except Exception as exc:
                raise self._handle_aws_error(exc, "query bookings by client") from exc
        return sorted(items, key=lambda b: b.get("created_at", ""), reverse=True)

    def list_bookings_by_photographer(self, photographer_id: str) -> list[dict[str, Any]]:
        if self.mode == "local":
            items = [b for b in self._load_local()["bookings"] if b.get("photographer_id") == photographer_id]
        else:
            try:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["bookings"].query(
                    IndexName="photographer-date-index",
                    KeyConditionExpression=Key("photographer_id").eq(photographer_id),
                )
                items = [from_dynamo(i) for i in resp.get("Items", [])]
            except Exception as exc:
                raise self._handle_aws_error(exc, "query bookings by photographer") from exc
        return sorted(items, key=lambda b: b.get("event_date", ""))

    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        if self.mode == "local":
            return next((b for b in self._load_local()["bookings"] if b["booking_id"] == booking_id), None)
        try:
            resp = self.tables["bookings"].get_item(Key={"booking_id": booking_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except Exception as exc:
            raise self._handle_aws_error(exc, "get booking") from exc

    def put_booking(self, booking: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                idx = next((i for i, b in enumerate(data["bookings"]) if b["booking_id"] == booking["booking_id"]), None)
                if idx is None:
                    data["bookings"].append(booking)
                else:
                    data["bookings"][idx] = booking
                self._save_local(data)
            return booking
        try:
            self.tables["bookings"].put_item(Item=to_dynamo(booking))
            return booking
        except Exception as exc:
            raise self._handle_aws_error(exc, "put booking") from exc

    def delete_booking(self, booking_id: str) -> bool:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                before = len(data["bookings"])
                data["bookings"] = [b for b in data["bookings"] if b["booking_id"] != booking_id]
                if len(data["bookings"]) == before:
                    return False
                self._save_local(data)
                return True
        try:
            self.tables["bookings"].delete_item(Key={"booking_id": booking_id})
            return True
        except Exception as exc:
            raise self._handle_aws_error(exc, "delete booking") from exc

    # --- Reviews ---
    def list_reviews(self, photographer_id: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "local":
            items = self._load_local()["reviews"]
            if photographer_id:
                items = [r for r in items if r.get("photographer_id") == photographer_id]
        elif photographer_id:
            try:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["reviews"].query(
                    KeyConditionExpression=Key("photographer_id").eq(photographer_id)
                )
                items = [from_dynamo(i) for i in resp.get("Items", [])]
            except Exception as exc:
                raise self._handle_aws_error(exc, "query reviews") from exc
        else:
            items = self._scan_all("reviews")
        return sorted(items, key=lambda r: r.get("created_at", ""), reverse=True)

    def get_review(self, photographer_id: str, review_id: str) -> dict[str, Any] | None:
        if self.mode == "local":
            return next(
                (
                    r
                    for r in self._load_local()["reviews"]
                    if r.get("photographer_id") == photographer_id and r.get("review_id") == review_id
                ),
                None,
            )
        try:
            resp = self.tables["reviews"].get_item(Key={"photographer_id": photographer_id, "review_id": review_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except Exception as exc:
            raise self._handle_aws_error(exc, "get review") from exc

    def put_review(self, review: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                idx = next(
                    (
                        i
                        for i, r in enumerate(data["reviews"])
                        if r["photographer_id"] == review["photographer_id"] and r["review_id"] == review["review_id"]
                    ),
                    None,
                )
                if idx is None:
                    data["reviews"].append(review)
                else:
                    data["reviews"][idx] = review
                self._save_local(data)
            return review
        try:
            self.tables["reviews"].put_item(Item=to_dynamo(review))
            return review
        except Exception as exc:
            raise self._handle_aws_error(exc, "put review") from exc

    def delete_review(self, photographer_id: str, review_id: str) -> bool:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                before = len(data["reviews"])
                data["reviews"] = [
                    r
                    for r in data["reviews"]
                    if not (r["photographer_id"] == photographer_id and r["review_id"] == review_id)
                ]
                if len(data["reviews"]) == before:
                    return False
                self._save_local(data)
                return True
        try:
            self.tables["reviews"].delete_item(Key={"photographer_id": photographer_id, "review_id": review_id})
            return True
        except Exception as exc:
            raise self._handle_aws_error(exc, "delete review") from exc

    # --- Notifications & Amazon SNS ---
    def list_notifications(self, recipient_id: str | None = None) -> list[dict[str, Any]]:
        if self.mode == "local":
            items = self._load_local()["notifications"]
            if recipient_id:
                items = [n for n in items if n.get("recipient_id") == recipient_id]
        elif recipient_id:
            try:
                from boto3.dynamodb.conditions import Key

                resp = self.tables["notifications"].query(
                    IndexName="recipient-index",
                    KeyConditionExpression=Key("recipient_id").eq(recipient_id),
                )
                items = [from_dynamo(i) for i in resp.get("Items", [])]
            except Exception as exc:
                raise self._handle_aws_error(exc, "query notifications") from exc
        else:
            items = self._scan_all("notifications")
        return sorted(items, key=lambda n: n.get("created_at", ""), reverse=True)

    def put_notification(self, notification: dict[str, Any]) -> dict[str, Any]:
        if self.mode == "local":
            with self._lock:
                data = self._load_local()
                idx = next(
                    (
                        i
                        for i, n in enumerate(data["notifications"])
                        if n["notification_id"] == notification["notification_id"]
                    ),
                    None,
                )
                if idx is None:
                    data["notifications"].append(notification)
                else:
                    data["notifications"][idx] = notification
                self._save_local(data)
            return notification
        try:
            self.tables["notifications"].put_item(Item=to_dynamo(notification))
            return notification
        except Exception as exc:
            raise self._handle_aws_error(exc, "put notification") from exc

    def publish_notification(
        self,
        *,
        event_type: str,
        recipient_id: str,
        recipient_email: str,
        subject: str,
        message: str,
        booking_id: str = "",
    ) -> dict[str, Any]:
        notification_id = generate_id("ntf")
        created_at = utc_now_iso()
        channel = "LOCAL_SIMULATED"
        sns_message_id = f"sim-{uuid.uuid4().hex[:10]}"
        status = "SIMULATED"
        error_detail = ""
        topic_arn = SNS_TOPIC_ARN or "local://simulated-capture-moments-sns"

        if self.mode == "aws":
            channel = "SNS"
            if SNS_TOPIC_ARN and self.sns_client:
                try:
                    resp = self.sns_client.publish(
                        TopicArn=SNS_TOPIC_ARN,
                        Subject=subject[:100],
                        Message=message,
                        MessageAttributes={
                            "event_type": {"DataType": "String", "StringValue": event_type},
                            "recipient_email": {"DataType": "String", "StringValue": recipient_email or "unknown"},
                            "booking_id": {"DataType": "String", "StringValue": booking_id or "none"},
                        },
                    )
                    sns_message_id = resp.get("MessageId", "")
                    status = "SENT"
                    logger.info("SNS published %s (%s) -> %s", event_type, sns_message_id, recipient_email)
                except Exception as exc:
                    err = self._handle_aws_error(exc, "sns publish")
                    status = "FAILED"
                    sns_message_id = ""
                    error_detail = err.message
                    logger.warning("SNS publish failed for %s: %s", event_type, err.message)
            else:
                status = "FAILED"
                sns_message_id = ""
                error_detail = "SNS_TOPIC_ARN environment variable is not configured."
        else:
            logger.info("[SNS-LOCAL-SIM] %s | To: %s | %s", event_type, recipient_email, subject)

        record = {
            "notification_id": notification_id,
            "created_at": created_at,
            "booking_id": booking_id,
            "event_type": event_type,
            "recipient_id": recipient_id,
            "recipient_email": recipient_email,
            "subject": subject[:140],
            "message": message[:1200],
            "channel": channel,
            "sns_topic_arn": topic_arn,
            "sns_message_id": sns_message_id,
            "status": status,
            "read": False,
            "error_detail": error_detail,
        }
        try:
            self.put_notification(record)
        except AppError as exc:
            logger.warning("Could not persist notification log %s: %s", notification_id, exc.message)
        return record


# ---------------------------------------------------------------------------
# Flask Application Initialization
# ---------------------------------------------------------------------------

app = Flask(__name__, template_folder="templates", static_folder="static")
app.config["SECRET_KEY"] = _load_or_create_secret_key()
app.config["MAX_CONTENT_LENGTH"] = MAX_UPLOAD_BYTES
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = os.getenv("SESSION_COOKIE_SECURE", "false").lower() in {"1", "true", "yes"}

store = DataStore()


# ---------------------------------------------------------------------------
# Domain Business Logic Helpers
# ---------------------------------------------------------------------------


def recalc_photographer_rating(photographer_id: str) -> None:
    photographer = store.get_photographer(photographer_id)
    if not photographer:
        return
    reviews = store.list_reviews(photographer_id)
    count = len(reviews)
    if count > 0:
        avg = round(sum(float(r.get("rating", 0)) for r in reviews) / count, 1)
    else:
        avg = photographer.get("avg_rating", 0.0) if photographer.get("review_count", 0) == 0 else 0.0
    photographer["review_count"] = count
    photographer["avg_rating"] = avg if count > 0 else 0.0
    photographer["updated_at"] = utc_now_iso()
    store.put_photographer(photographer)


def check_slot_availability(
    photographer: dict[str, Any],
    event_date: str,
    time_slot: str,
    exclude_booking_id: str | None = None,
) -> tuple[bool, str]:
    blocked = {b.get("date"): b.get("reason", "Unavailable") for b in photographer.get("blocked_dates", [])}
    if event_date in blocked:
        return False, f"Date {event_date} is blocked by the studio ({blocked[event_date]})."
    existing = store.list_bookings_by_photographer(photographer["photographer_id"])
    for booking in existing:
        if exclude_booking_id and booking["booking_id"] == exclude_booking_id:
            continue
        if booking.get("status") not in ACTIVE_BLOCKING_STATUSES:
            continue
        if booking.get("event_date") == event_date and slots_overlap(booking.get("time_slot", ""), time_slot):
            return (
                False,
                f"{photographer['studio_name']} already has a {booking.get('status').lower()} "
                f"{booking.get('time_slot')} session on {event_date}. Please choose another slot or date.",
            )
    return True, "Available"


def can_manage_photographer(user: dict[str, Any], photographer: dict[str, Any]) -> bool:
    if user.get("role") == "admin":
        return True
    return user.get("role") == "photographer" and photographer.get("user_id") == user.get("user_id")


def compute_booking_stats(bookings: list[dict[str, Any]]) -> dict[str, Any]:
    counts = {s: 0 for s in BOOKING_STATUSES}
    confirmed_revenue = 0.0
    completed_revenue = 0.0
    pending_pipeline = 0.0
    for b in bookings:
        status = b.get("status", "PENDING")
        counts[status] = counts.get(status, 0) + 1
        amt = float(b.get("total_price", 0) or 0)
        if status == "CONFIRMED":
            confirmed_revenue += amt
        elif status == "COMPLETED":
            completed_revenue += amt
        elif status == "PENDING":
            pending_pipeline += amt
    return {
        "total": len(bookings),
        "counts": counts,
        "confirmed_revenue": round(confirmed_revenue, 2),
        "completed_revenue": round(completed_revenue, 2),
        "total_revenue": round(confirmed_revenue + completed_revenue, 2),
        "pending_pipeline": round(pending_pipeline, 2),
    }


def apply_photographer_filters(photographers: list[dict[str, Any]], args: Any, user: dict[str, Any] | None) -> list[dict[str, Any]]:
    q = (args.get("q") or "").strip().lower()
    category = (args.get("category") or "").strip()
    city = (args.get("city") or "").strip()
    max_price = args.get("max_price")
    min_rating = args.get("min_rating")
    event_date = (args.get("date") or "").strip()
    time_slot = (args.get("slot") or "Full Day").strip()
    verified_only = (args.get("verified") or "").lower() in {"1", "true", "yes"}
    featured_only = (args.get("featured") or "").lower() in {"1", "true", "yes"}
    favorites_only = (args.get("favorites_only") or "").lower() in {"1", "true", "yes"}
    sort = (args.get("sort") or "featured").strip().lower()

    fav_set = set((user or {}).get("favorites", []))
    results: list[dict[str, Any]] = []

    for p in photographers:
        if q:
            haystack = " ".join(
                [
                    p.get("studio_name", ""),
                    p.get("display_name", ""),
                    p.get("city", ""),
                    p.get("specialty", ""),
                    " ".join(p.get("categories", [])),
                    p.get("bio", ""),
                ]
            ).lower()
            if q not in haystack:
                continue
        if category and category.lower() != "all":
            cats = {c.lower() for c in p.get("categories", [])}
            cats.add(p.get("specialty", "").lower())
            if category.lower() not in cats:
                continue
        if city and city.lower() != "all" and p.get("city", "").lower() != city.lower():
            continue
        if max_price:
            try:
                if float(p.get("starting_price", 0)) > float(max_price):
                    continue
            except ValueError:
                pass
        if min_rating:
            try:
                if float(p.get("avg_rating", 0)) < float(min_rating):
                    continue
            except ValueError:
                pass
        if verified_only and not p.get("verified", False):
            continue
        if featured_only and not p.get("featured", False):
            continue
        if favorites_only and p["photographer_id"] not in fav_set:
            continue
        if event_date and DATE_RE.match(event_date):
            available, _ = check_slot_availability(p, event_date, time_slot if time_slot in TIME_SLOTS else "Morning")
            if not available:
                continue
        enriched = dict(p)
        enriched["is_favorite"] = p["photographer_id"] in fav_set
        results.append(enriched)

    if sort == "price_asc":
        results.sort(key=lambda x: float(x.get("starting_price", 0)))
    elif sort == "price_desc":
        results.sort(key=lambda x: float(x.get("starting_price", 0)), reverse=True)
    elif sort == "rating":
        results.sort(key=lambda x: (float(x.get("avg_rating", 0)), int(x.get("completed_shoots", 0))), reverse=True)
    elif sort == "experience":
        results.sort(key=lambda x: int(x.get("years_experience", 0)), reverse=True)
    else:
        results.sort(
            key=lambda x: (
                bool(x.get("featured", False)),
                bool(x.get("verified", False)),
                float(x.get("avg_rating", 0)),
                int(x.get("completed_shoots", 0)),
            ),
            reverse=True,
        )
    return results


# ---------------------------------------------------------------------------
# Auth & Request Lifecycle Middleware
# ---------------------------------------------------------------------------


@app.before_request
def load_current_user() -> None:
    user_id = session.get("user_id")
    g.user = None
    g.unread_notifications = 0
    if user_id:
        try:
            user = store.get_user_by_id(user_id)
            if user and user.get("active", True):
                g.user = user
                notes = store.list_notifications(None if user.get("role") == "admin" else user["user_id"])
                g.unread_notifications = sum(1 for n in notes if not n.get("read", False))
            else:
                session.pop("user_id", None)
        except AppError:
            g.user = None


@app.context_processor
def inject_globals() -> dict[str, Any]:
    return {
        "current_user": sanitize_user(getattr(g, "user", None)),
        "app_mode": store.mode,
        "app_region": AWS_REGION,
        "currency_symbol": CURRENCY_SYMBOL,
        "unread_notifications": getattr(g, "unread_notifications", 0),
        "categories": PHOTOGRAPHY_CATEGORIES,
        "time_slots": TIME_SLOTS,
        "time_slot_labels": TIME_SLOT_LABELS,
        "format_currency": format_currency,
        "current_year": dt.datetime.now().year,
    }


def login_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if not g.user:
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Please sign in to continue.", "code": "UNAUTHORIZED"}), 401
            return redirect(url_for("auth_page", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def role_required(*roles: str):
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            if not g.user:
                if request.path.startswith("/api/"):
                    return jsonify({"ok": False, "error": "Authentication required.", "code": "UNAUTHORIZED"}), 401
                return redirect(url_for("auth_page", next=request.path))
            if g.user.get("role") not in roles:
                if request.path.startswith("/api/"):
                    return (
                        jsonify(
                            {
                                "ok": False,
                                "error": "You do not have permission to perform this action.",
                                "code": "FORBIDDEN",
                            }
                        ),
                        403,
                    )
                abort(403)
            return fn(*args, **kwargs)

        return wrapper

    return decorator


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------


@app.errorhandler(AppError)
def handle_app_error(exc: AppError):
    if request.path.startswith("/api/"):
        payload: dict[str, Any] = {"ok": False, "error": exc.message, "code": exc.code}
        if exc.details is not None:
            payload["details"] = exc.details
        return jsonify(payload), exc.status_code
    return render_template("error.html", code=exc.status_code, title="Request Error", message=exc.message), exc.status_code


@app.errorhandler(HTTPException)
def handle_http_exception(exc: HTTPException):
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": exc.description, "code": exc.name.upper().replace(" ", "_")}), exc.code
    return (
        render_template("error.html", code=exc.code or 500, title=exc.name, message=exc.description),
        exc.code or 500,
    )


@app.errorhandler(Exception)
def handle_unexpected_error(exc: Exception):
    logger.exception("Unhandled exception: %s", exc)
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": "An unexpected server error occurred.", "code": "INTERNAL_ERROR"}), 500
    return (
        render_template(
            "error.html",
            code=500,
            title="Something went wrong",
            message="We encountered an unexpected error while processing your request. Please try again.",
        ),
        500,
    )


# ---------------------------------------------------------------------------
# Page Routes
# ---------------------------------------------------------------------------


@app.get("/")
def index():
    all_photographers = store.list_photographers()
    featured = apply_photographer_filters(all_photographers, {"featured": "true", "sort": "featured"}, g.user)[:4]
    if len(featured) < 4:
        featured = apply_photographer_filters(all_photographers, {"sort": "rating"}, g.user)[:4]
    all_reviews = store.list_reviews()[:3]
    all_bookings = store.list_bookings()
    cities = sorted({p.get("city", "") for p in all_photographers if p.get("city")})
    completed_total = sum(int(p.get("completed_shoots", 0)) for p in all_photographers)
    avg_platform_rating = (
        round(sum(float(p.get("avg_rating", 0)) for p in all_photographers if p.get("avg_rating")) / max(1, len([p for p in all_photographers if p.get("avg_rating")])), 1)
    )
    stats = {
        "photographers": len(all_photographers),
        "cities": len(cities),
        "completed_shoots": completed_total,
        "avg_rating": avg_platform_rating,
        "bookings": len(all_bookings),
    }
    curated_packages = []
    for p in featured[:3]:
        popular_pkg = next((pkg for pkg in p.get("packages", []) if pkg.get("popular")), None)
        if not popular_pkg and p.get("packages"):
            popular_pkg = p["packages"][0]
        if popular_pkg:
            curated_packages.append(
                {
                    **popular_pkg,
                    "photographer_id": p["photographer_id"],
                    "studio_name": p["studio_name"],
                    "specialty": p["specialty"],
                    "city": p["city"],
                    "cover_image": p["cover_image"],
                }
            )
    return render_template(
        "index.html",
        featured=featured,
        testimonials=all_reviews,
        cities=cities,
        stats=stats,
        curated_packages=curated_packages,
    )


@app.get("/photographers")
def photographers_page():
    all_photographers = store.list_photographers()
    cities = sorted({p.get("city", "") for p in all_photographers if p.get("city")})
    return render_template("photographers.html", cities=cities)


@app.get("/photographers/<photographer_id>")
def photographer_detail_page(photographer_id: str):
    photographer = store.get_photographer(photographer_id)
    if not photographer or (not photographer.get("active", True) and not (g.user and can_manage_photographer(g.user, photographer))):
        abort(404)
    reviews = store.list_reviews(photographer_id)
    is_favorite = photographer_id in set((g.user or {}).get("favorites", []))
    can_manage = bool(g.user and can_manage_photographer(g.user, photographer))
    eligible_booking_id = None
    if g.user:
        user_bookings = store.list_bookings_by_client(g.user["user_id"])
        for b in user_bookings:
            if (
                b.get("photographer_id") == photographer_id
                and b.get("status") == "COMPLETED"
                and not b.get("review_submitted", False)
            ):
                eligible_booking_id = b["booking_id"]
                break
    related = [
        p
        for p in store.list_photographers()
        if p["photographer_id"] != photographer_id and p.get("specialty") == photographer.get("specialty")
    ][:3]
    if len(related) < 3:
        existing_ids = {photographer_id} | {p["photographer_id"] for p in related}
        extras = [p for p in store.list_photographers() if p["photographer_id"] not in existing_ids]
        related.extend(extras[: 3 - len(related)])
    return render_template(
        "photographer_detail.html",
        photographer=photographer,
        reviews=reviews,
        is_favorite=is_favorite,
        can_manage=can_manage,
        eligible_booking_id=eligible_booking_id,
        related=related,
        today_str=dt.date.today().isoformat(),
    )


@app.get("/packages")
def packages_page():
    all_photographers = store.list_photographers()
    cities = sorted({p.get("city", "") for p in all_photographers if p.get("city")})
    return render_template("packages.html", cities=cities)


@app.get("/bookings")
@login_required
def bookings_page():
    return render_template("bookings.html", today_str=dt.date.today().isoformat())


@app.get("/studio")
@role_required("photographer", "admin")
def studio_page():
    photographer = None
    all_studios = store.list_photographers(include_inactive=True)
    if g.user.get("role") == "photographer":
        photographer = store.get_photographer_by_user(g.user["user_id"])
    elif request.args.get("photographer_id"):
        photographer = store.get_photographer(request.args["photographer_id"])
    elif all_studios:
        photographer = all_studios[0]
    return render_template(
        "studio.html",
        studio=photographer,
        all_studios=all_studios if g.user.get("role") == "admin" else ([photographer] if photographer else []),
        today_str=dt.date.today().isoformat(),
    )


@app.get("/admin")
@role_required("admin")
def admin_page():
    return render_template("admin.html", health=store.health_info())


@app.get("/auth")
def auth_page():
    if g.user:
        if g.user.get("role") == "admin":
            return redirect(url_for("admin_page"))
        if g.user.get("role") == "photographer":
            return redirect(url_for("studio_page"))
        return redirect(url_for("bookings_page"))
    return render_template("auth.html", next_url=request.args.get("next", ""), demo_mode=(store.mode == "local"))


# ---------------------------------------------------------------------------
# API: Health & Metadata
# ---------------------------------------------------------------------------


@app.get("/api/health")
def api_health():
    health = store.health_info()
    return jsonify({"ok": True, "service": "Capture Moments", "timestamp": utc_now_iso(), **health})


@app.get("/api/meta")
def api_meta():
    photographers = store.list_photographers()
    cities = sorted({p.get("city", "") for p in photographers if p.get("city")})
    return jsonify(
        {
            "ok": True,
            "mode": store.mode,
            "currency": APP_CURRENCY,
            "currency_symbol": CURRENCY_SYMBOL,
            "categories": PHOTOGRAPHY_CATEGORIES,
            "cities": cities,
            "time_slots": TIME_SLOTS,
            "time_slot_labels": TIME_SLOT_LABELS,
            "booking_statuses": BOOKING_STATUSES,
            "stats": {
                "photographers": len(photographers),
                "cities": len(cities),
                "completed_shoots": sum(int(p.get("completed_shoots", 0)) for p in photographers),
            },
        }
    )


# ---------------------------------------------------------------------------
# API: Authentication & User Profile
# ---------------------------------------------------------------------------


@app.get("/api/auth/me")
def api_auth_me():
    if not g.user:
        return jsonify({"ok": True, "authenticated": False, "user": None})
    studio = store.get_photographer_by_user(g.user["user_id"]) if g.user.get("role") == "photographer" else None
    return jsonify(
        {
            "ok": True,
            "authenticated": True,
            "user": sanitize_user(g.user),
            "photographer_id": studio["photographer_id"] if studio else None,
            "unread_notifications": g.unread_notifications,
        }
    )


@app.post("/api/auth/register")
def api_auth_register():
    payload = request.get_json(silent=True) or {}
    full_name = clean_text(payload.get("full_name"), 120)
    email = validate_email(payload.get("email", ""))
    password = str(payload.get("password") or "")
    phone = clean_text(payload.get("phone"), 30)
    city = clean_text(payload.get("city"), 80) or "Mumbai"
    role = (payload.get("role") or "client").strip().lower()

    if len(full_name) < 2:
        raise AppError("Full name must be at least 2 characters.", 400, "INVALID_NAME")
    if len(password) < 6:
        raise AppError("Password must be at least 6 characters.", 400, "WEAK_PASSWORD")
    if role not in {"client", "photographer"}:
        raise AppError("Account type must be client or photographer.", 400, "INVALID_ROLE")
    if store.get_user_by_email(email):
        raise AppError("An account with this email already exists. Please sign in.", 409, "EMAIL_EXISTS")

    user_id = generate_id("usr")
    now_iso = utc_now_iso()
    user = {
        "user_id": user_id,
        "email": email,
        "password_hash": generate_password_hash(password),
        "full_name": full_name,
        "phone": phone,
        "role": role,
        "city": city,
        "favorites": [],
        "active": True,
        "created_at": now_iso,
    }
    store.put_user(user)

    studio_id = None
    if role == "photographer":
        studio_name = clean_text(payload.get("studio_name"), 120) or f"{full_name} Photography"
        specialty = clean_text(payload.get("specialty"), 60)
        if specialty not in CATEGORY_NAMES:
            specialty = "Portraits"
        starting_price = safe_int(payload.get("starting_price"), default=18000, min_val=1000, max_val=2000000)
        cat_match = next((c for c in PHOTOGRAPHY_CATEGORIES if c["slug"] == specialty), PHOTOGRAPHY_CATEGORIES[1])
        studio_id = generate_id("pho")
        studio = {
            "photographer_id": studio_id,
            "user_id": user_id,
            "studio_name": studio_name,
            "display_name": full_name,
            "specialty": specialty,
            "categories": [specialty],
            "city": city,
            "bio": clean_text(payload.get("bio"), 800)
            or f"Independent {specialty.lower()} photographer based in {city}, crafting warm, story-driven imagery.",
            "years_experience": safe_int(payload.get("years_experience"), default=2, min_val=0, max_val=60),
            "starting_price": starting_price,
            "currency": APP_CURRENCY,
            "camera_gear": ["Full-Frame Mirrorless", "35mm f/1.4", "85mm f/1.8"],
            "cover_image": cat_match["image"],
            "avatar_image": "/static/images/photographer-studio.jpg",
            "portfolio": [
                {
                    "id": generate_id("pf"),
                    "title": f"{specialty} Signature Sample",
                    "category": specialty,
                    "image_url": cat_match["image"],
                    "caption": "Update your portfolio anytime from the Studio Dashboard.",
                }
            ],
            "packages": [
                {
                    "package_id": generate_id("pkg"),
                    "name": "Essential Session",
                    "duration_hours": 3,
                    "deliverables": "40 edited high-resolution images in a private online gallery",
                    "price": starting_price,
                    "popular": True,
                }
            ],
            "blocked_dates": [],
            "verified": False,
            "featured": False,
            "active": True,
            "avg_rating": 0.0,
            "review_count": 0,
            "completed_shoots": 0,
            "email": email,
            "phone": phone,
            "created_at": now_iso,
            "updated_at": now_iso,
        }
        store.put_photographer(studio)

    session["user_id"] = user_id
    return (
        jsonify(
            {
                "ok": True,
                "user": sanitize_user(user),
                "photographer_id": studio_id,
                "redirect": url_for("studio_page" if role == "photographer" else "bookings_page"),
            }
        ),
        201,
    )


@app.post("/api/auth/login")
def api_auth_login():
    payload = request.get_json(silent=True) or {}
    email = validate_email(payload.get("email", ""))
    password = str(payload.get("password") or "")
    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        raise AppError("Invalid email or password.", 401, "INVALID_CREDENTIALS")
    if not user.get("active", True):
        raise AppError("This account has been deactivated. Contact an administrator.", 403, "ACCOUNT_INACTIVE")

    session["user_id"] = user["user_id"]
    role = user.get("role", "client")
    next_url = (payload.get("next") or "").strip()
    if next_url and next_url.startswith("/") and not next_url.startswith("//"):
        dest = next_url
    elif role == "admin":
        dest = url_for("admin_page")
    elif role == "photographer":
        dest = url_for("studio_page")
    else:
        dest = url_for("bookings_page")

    return jsonify({"ok": True, "user": sanitize_user(user), "redirect": dest})


@app.post("/api/auth/logout")
def api_auth_logout():
    session.clear()
    return jsonify({"ok": True, "redirect": url_for("index")})


@app.post("/api/auth/favorites/<photographer_id>")
@login_required
def api_toggle_favorite(photographer_id: str):
    if not store.get_photographer(photographer_id):
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    user = store.get_user_by_id(g.user["user_id"])
    favorites = list(user.get("favorites", []))
    if photographer_id in favorites:
        favorites.remove(photographer_id)
        saved = False
    else:
        favorites.append(photographer_id)
        saved = True
    user["favorites"] = favorites
    store.put_user(user)
    return jsonify({"ok": True, "saved": saved, "favorites": favorites})


# ---------------------------------------------------------------------------
# API: Photographers, Packages, Availability & Portfolio
# ---------------------------------------------------------------------------


@app.get("/api/photographers")
def api_list_photographers():
    include_inactive = bool(g.user and g.user.get("role") == "admin" and request.args.get("include_inactive") == "true")
    items = store.list_photographers(include_inactive=include_inactive)
    filtered = apply_photographer_filters(items, request.args, g.user)
    return jsonify({"ok": True, "count": len(filtered), "photographers": filtered})


@app.get("/api/photographers/<photographer_id>")
def api_get_photographer(photographer_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    reviews = store.list_reviews(photographer_id)
    fav_set = set((g.user or {}).get("favorites", []))
    enriched = dict(p)
    enriched["is_favorite"] = photographer_id in fav_set
    return jsonify({"ok": True, "photographer": enriched, "reviews": reviews})


@app.post("/api/photographers")
@role_required("admin")
def api_create_photographer():
    payload = request.get_json(silent=True) or {}
    studio_name = clean_text(payload.get("studio_name"), 120)
    display_name = clean_text(payload.get("display_name"), 120)
    city = clean_text(payload.get("city"), 80)
    specialty = clean_text(payload.get("specialty"), 60)
    if not studio_name or not display_name or not city:
        raise AppError("Studio name, photographer name, and city are required.", 400, "MISSING_FIELDS")
    if specialty not in CATEGORY_NAMES:
        specialty = "Weddings"
    cat_match = next((c for c in PHOTOGRAPHY_CATEGORIES if c["slug"] == specialty), PHOTOGRAPHY_CATEGORIES[0])
    starting_price = safe_int(payload.get("starting_price"), default=25000, min_val=1000, max_val=2000000)
    now_iso = utc_now_iso()
    photographer_id = generate_id("pho")
    studio = {
        "photographer_id": photographer_id,
        "user_id": clean_text(payload.get("user_id"), 60) or g.user["user_id"],
        "studio_name": studio_name,
        "display_name": display_name,
        "specialty": specialty,
        "categories": payload.get("categories") if isinstance(payload.get("categories"), list) and payload.get("categories") else [specialty],
        "city": city,
        "bio": clean_text(payload.get("bio"), 1000) or f"Curated {specialty.lower()} studio in {city}.",
        "years_experience": safe_int(payload.get("years_experience"), default=4, min_val=0, max_val=60),
        "starting_price": starting_price,
        "currency": APP_CURRENCY,
        "camera_gear": [clean_text(x, 60) for x in payload.get("camera_gear", ["Sony A7R V", "35mm f/1.4"]) if str(x).strip()],
        "cover_image": payload.get("cover_image") if is_safe_image_url(payload.get("cover_image", "")) else cat_match["image"],
        "avatar_image": "/static/images/photographer-studio.jpg",
        "portfolio": [
            {
                "id": generate_id("pf"),
                "title": f"{studio_name} Feature Frame",
                "category": specialty,
                "image_url": cat_match["image"],
                "caption": "Signature studio highlight.",
            }
        ],
        "packages": [
            {
                "package_id": generate_id("pkg"),
                "name": "Signature Session",
                "duration_hours": 4,
                "deliverables": "100 color-graded images in a private online gallery",
                "price": starting_price,
                "popular": True,
            }
        ],
        "blocked_dates": [],
        "verified": bool(payload.get("verified", True)),
        "featured": bool(payload.get("featured", False)),
        "active": True,
        "avg_rating": 0.0,
        "review_count": 0,
        "completed_shoots": 0,
        "email": clean_text(payload.get("email"), 120) or "hello@capturemoments.studio",
        "phone": clean_text(payload.get("phone"), 30),
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    store.put_photographer(studio)
    return jsonify({"ok": True, "photographer": studio}), 201


@app.put("/api/photographers/<photographer_id>")
@login_required
def api_update_photographer(photographer_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("You do not have permission to edit this studio.", 403, "FORBIDDEN")

    payload = request.get_json(silent=True) or {}
    was_verified = bool(p.get("verified", False))

    for field, max_len in (
        ("studio_name", 120),
        ("display_name", 120),
        ("city", 80),
        ("bio", 1200),
        ("phone", 30),
    ):
        if field in payload and clean_text(payload[field], max_len):
            p[field] = clean_text(payload[field], max_len)

    if "specialty" in payload and payload["specialty"] in CATEGORY_NAMES:
        p["specialty"] = payload["specialty"]
    if "categories" in payload and isinstance(payload["categories"], list):
        valid_cats = [c for c in payload["categories"] if c in CATEGORY_NAMES]
        if valid_cats:
            p["categories"] = valid_cats
    if "years_experience" in payload:
        p["years_experience"] = safe_int(payload["years_experience"], p.get("years_experience", 1), 0, 60)
    if "starting_price" in payload:
        p["starting_price"] = safe_int(payload["starting_price"], p.get("starting_price", 10000), 1000, 5000000)
    if "camera_gear" in payload:
        raw_gear = payload["camera_gear"]
        if isinstance(raw_gear, str):
            raw_gear = [g_item.strip() for g_item in raw_gear.split(",")]
        if isinstance(raw_gear, list):
            p["camera_gear"] = [clean_text(x, 60) for x in raw_gear if str(x).strip()][:15]
    if "cover_image" in payload and is_safe_image_url(payload["cover_image"]):
        p["cover_image"] = payload["cover_image"].strip()

    # Admin-only flags
    if g.user.get("role") == "admin":
        if "verified" in payload:
            p["verified"] = bool(payload["verified"])
        if "featured" in payload:
            p["featured"] = bool(payload["featured"])
        if "active" in payload:
            p["active"] = bool(payload["active"])

    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)

    # Fire SNS when admin newly verifies a photographer
    if g.user.get("role") == "admin" and not was_verified and p.get("verified", False):
        store.publish_notification(
            event_type="PHOTOGRAPHER_VERIFIED",
            recipient_id=p.get("user_id", ""),
            recipient_email=p.get("email", ""),
            subject=f"[Capture Moments] Studio Verified: {p['studio_name']}",
            message=f"Congratulations! {p['studio_name']} is now a Verified Studio on Capture Moments and displays the verified badge across search results.",
        )

    return jsonify({"ok": True, "photographer": p})


@app.delete("/api/photographers/<photographer_id>")
@role_required("admin")
def api_delete_photographer(photographer_id: str):
    if not store.delete_photographer(photographer_id):
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    return jsonify({"ok": True, "deleted": photographer_id})


@app.get("/api/photographers/<photographer_id>/availability")
def api_photographer_availability(photographer_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    bookings = store.list_bookings_by_photographer(photographer_id)
    booked_slots: dict[str, list[str]] = {}
    for b in bookings:
        if b.get("status") in ACTIVE_BLOCKING_STATUSES:
            booked_slots.setdefault(b["event_date"], []).append(b["time_slot"])

    check_date = (request.args.get("date") or "").strip()
    check_slot = (request.args.get("slot") or "Full Day").strip()
    slot_check = None
    if check_date and DATE_RE.match(check_date):
        ok, msg = check_slot_availability(p, check_date, check_slot if check_slot in TIME_SLOTS else "Morning")
        slot_check = {"date": check_date, "slot": check_slot, "available": ok, "message": msg}

    return jsonify(
        {
            "ok": True,
            "photographer_id": photographer_id,
            "blocked_dates": p.get("blocked_dates", []),
            "booked_slots": booked_slots,
            "slot_check": slot_check,
        }
    )


@app.post("/api/photographers/<photographer_id>/blocked-dates")
@login_required
def api_add_blocked_date(photographer_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    payload = request.get_json(silent=True) or {}
    date_str = validate_date(payload.get("date", ""), allow_past=False)
    reason = clean_text(payload.get("reason"), 160) or "Studio unavailable"
    blocked = [b for b in p.get("blocked_dates", []) if b.get("date") != date_str]
    blocked.append({"date": date_str, "reason": reason})
    blocked.sort(key=lambda x: x["date"])
    p["blocked_dates"] = blocked
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "blocked_dates": blocked}), 201


@app.delete("/api/photographers/<photographer_id>/blocked-dates/<date_str>")
@login_required
def api_remove_blocked_date(photographer_id: str, date_str: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    p["blocked_dates"] = [b for b in p.get("blocked_dates", []) if b.get("date") != date_str]
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "blocked_dates": p["blocked_dates"]})


@app.get("/api/packages")
def api_list_packages():
    category = (request.args.get("category") or "").strip()
    city = (request.args.get("city") or "").strip()
    max_price = request.args.get("max_price")
    results = []
    for p in store.list_photographers():
        if category and category.lower() != "all":
            cats = {c.lower() for c in p.get("categories", [])} | {p.get("specialty", "").lower()}
            if category.lower() not in cats:
                continue
        if city and city.lower() != "all" and p.get("city", "").lower() != city.lower():
            continue
        for pkg in p.get("packages", []):
            if max_price:
                try:
                    if float(pkg.get("price", 0)) > float(max_price):
                        continue
                except ValueError:
                    pass
            results.append(
                {
                    **pkg,
                    "photographer_id": p["photographer_id"],
                    "studio_name": p["studio_name"],
                    "display_name": p["display_name"],
                    "specialty": p["specialty"],
                    "city": p["city"],
                    "avg_rating": p.get("avg_rating", 0),
                    "verified": p.get("verified", False),
                    "cover_image": p.get("cover_image"),
                }
            )
    results.sort(key=lambda x: (not bool(x.get("popular", False)), float(x.get("price", 0))))
    return jsonify({"ok": True, "count": len(results), "packages": results})


@app.post("/api/photographers/<photographer_id>/packages")
@login_required
def api_add_package(photographer_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    payload = request.get_json(silent=True) or {}
    name = clean_text(payload.get("name"), 100)
    deliverables = clean_text(payload.get("deliverables"), 400)
    if not name or not deliverables:
        raise AppError("Package name and deliverables are required.", 400, "MISSING_FIELDS")
    price = safe_int(payload.get("price"), default=0, min_val=500, max_val=5000000)
    duration = safe_int(payload.get("duration_hours"), default=4, min_val=1, max_val=72)
    pkg = {
        "package_id": generate_id("pkg"),
        "name": name,
        "duration_hours": duration,
        "deliverables": deliverables,
        "price": price,
        "popular": bool(payload.get("popular", False)),
    }
    packages = list(p.get("packages", []))
    packages.append(pkg)
    p["packages"] = packages
    p["starting_price"] = min(int(x["price"]) for x in packages)
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "package": pkg, "packages": packages}), 201


@app.put("/api/photographers/<photographer_id>/packages/<package_id>")
@login_required
def api_update_package(photographer_id: str, package_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    payload = request.get_json(silent=True) or {}
    packages = list(p.get("packages", []))
    target = next((x for x in packages if x.get("package_id") == package_id), None)
    if not target:
        raise AppError("Package not found.", 404, "NOT_FOUND")
    if "name" in payload and clean_text(payload["name"], 100):
        target["name"] = clean_text(payload["name"], 100)
    if "deliverables" in payload and clean_text(payload["deliverables"], 400):
        target["deliverables"] = clean_text(payload["deliverables"], 400)
    if "price" in payload:
        target["price"] = safe_int(payload["price"], target["price"], 500, 5000000)
    if "duration_hours" in payload:
        target["duration_hours"] = safe_int(payload["duration_hours"], target["duration_hours"], 1, 72)
    if "popular" in payload:
        target["popular"] = bool(payload["popular"])
    p["packages"] = packages
    p["starting_price"] = min(int(x["price"]) for x in packages)
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "package": target, "packages": packages})


@app.delete("/api/photographers/<photographer_id>/packages/<package_id>")
@login_required
def api_delete_package(photographer_id: str, package_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    packages = list(p.get("packages", []))
    remaining = [x for x in packages if x.get("package_id") != package_id]
    if len(remaining) == len(packages):
        raise AppError("Package not found.", 404, "NOT_FOUND")
    if not remaining:
        raise AppError("A studio must keep at least one active package.", 400, "MIN_ONE_PACKAGE")
    p["packages"] = remaining
    p["starting_price"] = min(int(x["price"]) for x in remaining)
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "packages": remaining})


@app.post("/api/photographers/<photographer_id>/portfolio")
@login_required
def api_add_portfolio_item(photographer_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")

    if request.content_type and "multipart/form-data" in request.content_type:
        title = clean_text(request.form.get("title"), 100) or "Untitled Frame"
        category = clean_text(request.form.get("category"), 60) or p.get("specialty", "Portraits")
        caption = clean_text(request.form.get("caption"), 240)
        image_url = (request.form.get("image_url") or "").strip()
        uploaded = request.files.get("image_file")
        if uploaded and uploaded.filename:
            if not allowed_upload_file(uploaded.filename):
                raise AppError("Only PNG, JPG, JPEG, and WEBP images are supported.", 400, "INVALID_FILE_TYPE")
            ext = secure_filename(uploaded.filename).rsplit(".", 1)[1].lower()
            filename = f"{photographer_id}_{uuid.uuid4().hex[:10]}.{ext}"
            dest = UPLOAD_DIR / filename
            uploaded.save(dest)
            image_url = f"/static/images/uploads/{filename}"
    else:
        payload = request.get_json(silent=True) or {}
        title = clean_text(payload.get("title"), 100) or "Untitled Frame"
        category = clean_text(payload.get("category"), 60) or p.get("specialty", "Portraits")
        caption = clean_text(payload.get("caption"), 240)
        image_url = (payload.get("image_url") or "").strip()

    if not is_safe_image_url(image_url):
        raise AppError("Please upload a valid image file or provide an http(s) / local image URL.", 400, "INVALID_IMAGE_URL")

    item = {
        "id": generate_id("pf"),
        "title": title,
        "category": category if category in CATEGORY_NAMES else p.get("specialty", "Portraits"),
        "image_url": image_url,
        "caption": caption,
    }
    portfolio = list(p.get("portfolio", []))
    portfolio.insert(0, item)
    p["portfolio"] = portfolio
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "item": item, "portfolio": portfolio}), 201


@app.delete("/api/photographers/<photographer_id>/portfolio/<item_id>")
@login_required
def api_delete_portfolio_item(photographer_id: str, item_id: str):
    p = store.get_photographer(photographer_id)
    if not p:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    if not can_manage_photographer(g.user, p):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    portfolio = list(p.get("portfolio", []))
    remaining = [x for x in portfolio if x.get("id") != item_id]
    if len(remaining) == len(portfolio):
        raise AppError("Portfolio item not found.", 404, "NOT_FOUND")
    p["portfolio"] = remaining
    p["updated_at"] = utc_now_iso()
    store.put_photographer(p)
    return jsonify({"ok": True, "portfolio": remaining})


# ---------------------------------------------------------------------------
# API: Bookings & Lifecycle Notifications (Amazon SNS / Local Simulated)
# ---------------------------------------------------------------------------


@app.get("/api/bookings")
@login_required
def api_list_bookings():
    role = g.user.get("role")
    if role == "admin":
        bookings = store.list_bookings()
    elif role == "photographer":
        pid = request.args.get("photographer_id")
        studio = store.get_photographer(pid) if pid else store.get_photographer_by_user(g.user["user_id"])
        if studio and can_manage_photographer(g.user, studio):
            bookings = store.list_bookings_by_photographer(studio["photographer_id"])
        else:
            bookings = []
    else:
        bookings = store.list_bookings_by_client(g.user["user_id"])

    status_filter = (request.args.get("status") or "").strip().upper()
    if status_filter and status_filter != "ALL":
        bookings = [b for b in bookings if b.get("status") == status_filter]
    return jsonify({"ok": True, "count": len(bookings), "bookings": bookings, "stats": compute_booking_stats(bookings)})


@app.get("/api/bookings/<booking_id>")
@login_required
def api_get_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        raise AppError("Booking not found.", 404, "NOT_FOUND")
    studio = store.get_photographer(booking["photographer_id"])
    is_owner = booking["client_id"] == g.user["user_id"]
    is_studio = bool(studio and can_manage_photographer(g.user, studio))
    if not (is_owner or is_studio or g.user.get("role") == "admin"):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    return jsonify({"ok": True, "booking": booking})


@app.post("/api/bookings")
@login_required
def api_create_booking():
    payload = request.get_json(silent=True) or {}
    photographer_id = clean_text(payload.get("photographer_id"), 60)
    package_id = clean_text(payload.get("package_id"), 60)
    event_date = validate_date(payload.get("event_date", ""), allow_past=False)
    time_slot = clean_text(payload.get("time_slot"), 40)
    venue = clean_text(payload.get("venue"), 200)
    city = clean_text(payload.get("city"), 80)
    event_type = clean_text(payload.get("event_type"), 60)
    notes = clean_text(payload.get("notes"), 800)
    guest_count = safe_int(payload.get("guest_count"), default=10, min_val=1, max_val=5000)

    if time_slot not in TIME_SLOTS:
        raise AppError(f"Time slot must be one of: {', '.join(TIME_SLOTS)}.", 400, "INVALID_SLOT")
    if len(venue) < 3:
        raise AppError("Please provide an event venue or studio location.", 400, "INVALID_VENUE")

    photographer = store.get_photographer(photographer_id)
    if not photographer or not photographer.get("active", True):
        raise AppError("Selected photographer is unavailable.", 404, "NOT_FOUND")

    pkg = next((x for x in photographer.get("packages", []) if x.get("package_id") == package_id), None)
    if not pkg:
        raise AppError("Selected photography package does not exist.", 400, "INVALID_PACKAGE")

    available, reason = check_slot_availability(photographer, event_date, time_slot)
    if not available:
        raise AppError(reason, 409, "SLOT_UNAVAILABLE")

    total_price = int(round(float(pkg["price"])))
    deposit_amount = int(round(total_price * 0.25))
    now_iso = utc_now_iso()
    booking_id = generate_id("bkg")
    ref_code = generate_reference_code()

    booking = {
        "booking_id": booking_id,
        "reference_code": ref_code,
        "client_id": g.user["user_id"],
        "client_name": clean_text(payload.get("client_name"), 120) or g.user.get("full_name", "Client"),
        "client_email": g.user.get("email", ""),
        "client_phone": clean_text(payload.get("client_phone"), 30) or g.user.get("phone", ""),
        "photographer_id": photographer_id,
        "photographer_name": photographer["display_name"],
        "studio_name": photographer["studio_name"],
        "package_id": package_id,
        "package_name": pkg["name"],
        "event_type": event_type if event_type in CATEGORY_NAMES else photographer.get("specialty", "Portraits"),
        "event_date": event_date,
        "time_slot": time_slot,
        "duration_hours": int(pkg.get("duration_hours", 4)),
        "venue": venue,
        "city": city or photographer.get("city", ""),
        "guest_count": guest_count,
        "total_price": total_price,
        "deposit_amount": deposit_amount,
        "status": "PENDING",
        "notes": notes,
        "photographer_note": "",
        "cancel_reason": "",
        "review_submitted": False,
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    store.put_booking(booking)

    # Emit SNS notifications to photographer and client
    n_studio = store.publish_notification(
        event_type="BOOKING_CREATED",
        recipient_id=photographer.get("user_id", ""),
        recipient_email=photographer.get("email", ""),
        subject=f"[Capture Moments] New Booking Request: {ref_code}",
        message=(
            f"{booking['client_name']} requested '{booking['package_name']}' ({booking['event_type']}) "
            f"on {event_date} ({time_slot}) at {venue}, {booking['city']}. "
            f"Estimated total: {format_currency(total_price)}."
        ),
        booking_id=booking_id,
    )
    n_client = store.publish_notification(
        event_type="BOOKING_CREATED",
        recipient_id=g.user["user_id"],
        recipient_email=g.user.get("email", ""),
        subject=f"[Capture Moments] Request Received: {ref_code}",
        message=(
            f"Your booking request with {photographer['studio_name']} on {event_date} ({time_slot}) "
            f"for '{pkg['name']}' is pending studio confirmation. Ref: {ref_code}. "
            f"Suggested deposit: {format_currency(deposit_amount)}."
        ),
        booking_id=booking_id,
    )

    return jsonify({"ok": True, "booking": booking, "notifications": [n_studio, n_client]}), 201


@app.put("/api/bookings/<booking_id>")
@login_required
def api_reschedule_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        raise AppError("Booking not found.", 404, "NOT_FOUND")
    if booking["client_id"] != g.user["user_id"] and g.user.get("role") != "admin":
        raise AppError("Only the booking client or admin can reschedule.", 403, "FORBIDDEN")
    if booking.get("status") not in {"PENDING", "CONFIRMED"}:
        raise AppError("Only pending or confirmed bookings can be rescheduled.", 400, "INVALID_TRANSITION")

    payload = request.get_json(silent=True) or {}
    photographer = store.get_photographer(booking["photographer_id"])
    new_date = validate_date(payload.get("event_date", booking["event_date"]), allow_past=False)
    new_slot = clean_text(payload.get("time_slot", booking["time_slot"]), 40)
    if new_slot not in TIME_SLOTS:
        raise AppError("Invalid time slot.", 400, "INVALID_SLOT")

    if photographer and (new_date != booking["event_date"] or new_slot != booking["time_slot"]):
        ok, reason = check_slot_availability(photographer, new_date, new_slot, exclude_booking_id=booking_id)
        if not ok:
            raise AppError(reason, 409, "SLOT_UNAVAILABLE")

    old_schedule = f"{booking['event_date']} ({booking['time_slot']})"
    booking["event_date"] = new_date
    booking["time_slot"] = new_slot
    if "venue" in payload and clean_text(payload["venue"], 200):
        booking["venue"] = clean_text(payload["venue"], 200)
    if "notes" in payload:
        booking["notes"] = clean_text(payload["notes"], 800)
    if "guest_count" in payload:
        booking["guest_count"] = safe_int(payload["guest_count"], booking["guest_count"], 1, 5000)
    if booking["status"] == "CONFIRMED" and old_schedule != f"{new_date} ({new_slot})":
        booking["status"] = "PENDING"
    booking["updated_at"] = utc_now_iso()
    store.put_booking(booking)

    if photographer:
        store.publish_notification(
            event_type="BOOKING_RESCHEDULED",
            recipient_id=photographer.get("user_id", ""),
            recipient_email=photographer.get("email", ""),
            subject=f"[Capture Moments] Booking Rescheduled: {booking['reference_code']}",
            message=(
                f"{booking['client_name']} rescheduled {booking['reference_code']} from {old_schedule} "
                f"to {new_date} ({new_slot}) at {booking['venue']}. Please review and confirm."
            ),
            booking_id=booking_id,
        )
    store.publish_notification(
        event_type="BOOKING_RESCHEDULED",
        recipient_id=booking["client_id"],
        recipient_email=booking["client_email"],
        subject=f"[Capture Moments] Reschedule Saved: {booking['reference_code']}",
        message=f"Your booking {booking['reference_code']} is now requested for {new_date} ({new_slot}) at {booking['venue']}.",
        booking_id=booking_id,
    )
    return jsonify({"ok": True, "booking": booking})


@app.patch("/api/bookings/<booking_id>/status")
@login_required
def api_update_booking_status(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        raise AppError("Booking not found.", 404, "NOT_FOUND")
    payload = request.get_json(silent=True) or {}
    new_status = clean_text(payload.get("status"), 30).upper()
    note = clean_text(payload.get("note"), 500)
    if new_status not in BOOKING_STATUSES:
        raise AppError(f"Invalid status. Allowed: {', '.join(BOOKING_STATUSES)}.", 400, "INVALID_STATUS")

    photographer = store.get_photographer(booking["photographer_id"])
    role = g.user.get("role")
    is_client = booking["client_id"] == g.user["user_id"]
    is_studio = bool(photographer and can_manage_photographer(g.user, photographer))
    current = booking["status"]

    if role == "admin":
        pass
    elif new_status == "CANCELLED":
        if not (is_client or is_studio):
            raise AppError("Forbidden.", 403, "FORBIDDEN")
        if current not in {"PENDING", "CONFIRMED"}:
            raise AppError("Only pending or confirmed bookings can be cancelled.", 400, "INVALID_TRANSITION")
    elif new_status in {"CONFIRMED", "DECLINED", "COMPLETED"}:
        if not is_studio:
            raise AppError("Only the assigned photographer or admin can perform this status update.", 403, "FORBIDDEN")
        allowed_prev = {
            "CONFIRMED": {"PENDING"},
            "DECLINED": {"PENDING"},
            "COMPLETED": {"CONFIRMED"},
        }
        if current not in allowed_prev[new_status]:
            raise AppError(f"Cannot change booking from {current} to {new_status}.", 400, "INVALID_TRANSITION")
    else:
        raise AppError("Forbidden status change.", 403, "FORBIDDEN")

    booking["status"] = new_status
    if new_status == "CANCELLED":
        booking["cancel_reason"] = note or "Cancelled by user."
    elif note:
        booking["photographer_note"] = note
    booking["updated_at"] = utc_now_iso()
    store.put_booking(booking)

    if new_status == "COMPLETED" and photographer and current != "COMPLETED":
        photographer["completed_shoots"] = int(photographer.get("completed_shoots", 0)) + 1
        photographer["updated_at"] = utc_now_iso()
        store.put_photographer(photographer)

    # Emit domain-specific SNS event
    event_map = {
        "CONFIRMED": ("BOOKING_CONFIRMED", f"Booking Confirmed: {booking['reference_code']}"),
        "DECLINED": ("BOOKING_DECLINED", f"Booking Update: {booking['reference_code']}"),
        "CANCELLED": ("BOOKING_CANCELLED", f"Booking Cancelled: {booking['reference_code']}"),
        "COMPLETED": ("BOOKING_COMPLETED", "Shoot Completed — Share Your Review"),
        "PENDING": ("BOOKING_RESCHEDULED", f"Booking Reopened: {booking['reference_code']}"),
    }
    evt_type, subj_suffix = event_map[new_status]
    msg_extra = f" Note: {note}" if note else ""
    if new_status == "CANCELLED" and is_client and photographer:
        notification = store.publish_notification(
            event_type=evt_type,
            recipient_id=photographer.get("user_id", ""),
            recipient_email=photographer.get("email", ""),
            subject=f"[Capture Moments] {subj_suffix}",
            message=f"{booking['client_name']} cancelled {booking['reference_code']} on {booking['event_date']} ({booking['time_slot']}).{msg_extra}",
            booking_id=booking_id,
        )
    else:
        notification = store.publish_notification(
            event_type=evt_type,
            recipient_id=booking["client_id"],
            recipient_email=booking["client_email"],
            subject=f"[Capture Moments] {subj_suffix}",
            message=(
                f"Your {booking['package_name']} session with {booking['studio_name']} on "
                f"{booking['event_date']} ({booking['time_slot']}) is now {new_status}.{msg_extra}"
            ),
            booking_id=booking_id,
        )
    return jsonify({"ok": True, "booking": booking, "notification": notification})


@app.delete("/api/bookings/<booking_id>")
@login_required
def api_delete_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        raise AppError("Booking not found.", 404, "NOT_FOUND")
    if g.user.get("role") != "admin":
        if booking["client_id"] != g.user["user_id"] or booking.get("status") not in {"CANCELLED", "DECLINED"}:
            raise AppError("Only admins can remove active bookings; clients may remove cancelled/declined records.", 403, "FORBIDDEN")
    store.delete_booking(booking_id)
    return jsonify({"ok": True, "deleted": booking_id})


# ---------------------------------------------------------------------------
# API: Reviews
# ---------------------------------------------------------------------------


@app.get("/api/photographers/<photographer_id>/reviews")
def api_list_reviews(photographer_id: str):
    return jsonify({"ok": True, "reviews": store.list_reviews(photographer_id)})


@app.post("/api/photographers/<photographer_id>/reviews")
@login_required
def api_create_review(photographer_id: str):
    photographer = store.get_photographer(photographer_id)
    if not photographer:
        raise AppError("Photographer not found.", 404, "NOT_FOUND")
    payload = request.get_json(silent=True) or {}
    rating = safe_int(payload.get("rating"), default=0, min_val=0, max_val=5)
    title = clean_text(payload.get("title"), 120)
    comment = clean_text(payload.get("comment"), 1000)
    booking_id = clean_text(payload.get("booking_id"), 60)

    if rating < 1 or rating > 5:
        raise AppError("Rating must be between 1 and 5 stars.", 400, "INVALID_RATING")
    if len(comment) < 8:
        raise AppError("Please share at least a short review comment (8+ characters).", 400, "INVALID_COMMENT")

    # Link to completed booking if present (prevents duplicate review per booking)
    linked_booking = None
    if booking_id:
        linked_booking = store.get_booking(booking_id)
        if not linked_booking or linked_booking.get("photographer_id") != photographer_id:
            raise AppError("Invalid booking reference for this review.", 400, "INVALID_BOOKING")
        if linked_booking["client_id"] != g.user["user_id"] and g.user.get("role") != "admin":
            raise AppError("Forbidden.", 403, "FORBIDDEN")
        if linked_booking.get("review_submitted"):
            raise AppError("A review has already been submitted for this booking.", 409, "REVIEW_EXISTS")

    review = {
        "photographer_id": photographer_id,
        "review_id": generate_id("rev"),
        "booking_id": booking_id or "",
        "client_id": g.user["user_id"],
        "client_name": g.user.get("full_name", "Verified Client"),
        "rating": rating,
        "title": title or "Memorable session experience",
        "comment": comment,
        "event_type": linked_booking["event_type"] if linked_booking else photographer.get("specialty", "Portraits"),
        "photographer_reply": "",
        "replied_at": "",
        "created_at": utc_now_iso(),
    }
    store.put_review(review)
    if linked_booking:
        linked_booking["review_submitted"] = True
        linked_booking["updated_at"] = utc_now_iso()
        store.put_booking(linked_booking)
    recalc_photographer_rating(photographer_id)

    store.publish_notification(
        event_type="REVIEW_POSTED",
        recipient_id=photographer.get("user_id", ""),
        recipient_email=photographer.get("email", ""),
        subject=f"[Capture Moments] New {rating}-Star Review Received",
        message=f"{review['client_name']} left a {rating}/5 review for {photographer['studio_name']}: '{review['title']}'.",
        booking_id=booking_id or "",
    )
    return jsonify({"ok": True, "review": review}), 201


@app.post("/api/photographers/<photographer_id>/reviews/<review_id>/reply")
@login_required
def api_reply_review(photographer_id: str, review_id: str):
    photographer = store.get_photographer(photographer_id)
    if not photographer or not can_manage_photographer(g.user, photographer):
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    review = store.get_review(photographer_id, review_id)
    if not review:
        raise AppError("Review not found.", 404, "NOT_FOUND")
    payload = request.get_json(silent=True) or {}
    reply = clean_text(payload.get("reply"), 600)
    if not reply:
        raise AppError("Reply text cannot be empty.", 400, "EMPTY_REPLY")
    review["photographer_reply"] = reply
    review["replied_at"] = utc_now_iso()
    store.put_review(review)
    return jsonify({"ok": True, "review": review})


@app.delete("/api/photographers/<photographer_id>/reviews/<review_id>")
@login_required
def api_delete_review(photographer_id: str, review_id: str):
    review = store.get_review(photographer_id, review_id)
    if not review:
        raise AppError("Review not found.", 404, "NOT_FOUND")
    if g.user.get("role") != "admin" and review.get("client_id") != g.user["user_id"]:
        raise AppError("Forbidden.", 403, "FORBIDDEN")
    store.delete_review(photographer_id, review_id)
    recalc_photographer_rating(photographer_id)
    return jsonify({"ok": True, "deleted": review_id})


# ---------------------------------------------------------------------------
# API: Notifications & Admin Console
# ---------------------------------------------------------------------------


@app.get("/api/notifications")
@login_required
def api_list_notifications():
    is_admin = g.user.get("role") == "admin"
    scope_all = is_admin and request.args.get("scope", "all") == "all"
    notes = store.list_notifications(None if scope_all else g.user["user_id"])
    event_filter = (request.args.get("event_type") or "").strip().upper()
    if event_filter and event_filter != "ALL":
        notes = [n for n in notes if n.get("event_type") == event_filter]
    unread = sum(1 for n in notes if not n.get("read", False))
    return jsonify({"ok": True, "notifications": notes, "unread_count": unread, "mode": store.mode})


@app.patch("/api/notifications/<notification_id>/read")
@login_required
def api_mark_notification_read(notification_id: str):
    notes = store.list_notifications(None if g.user.get("role") == "admin" else g.user["user_id"])
    target = next((n for n in notes if n.get("notification_id") == notification_id), None)
    if not target:
        raise AppError("Notification not found.", 404, "NOT_FOUND")
    target["read"] = True
    store.put_notification(target)
    return jsonify({"ok": True, "notification": target})


@app.post("/api/notifications/read-all")
@login_required
def api_mark_all_notifications_read():
    notes = store.list_notifications(None if g.user.get("role") == "admin" else g.user["user_id"])
    updated = 0
    for n in notes:
        if not n.get("read", False):
            n["read"] = True
            store.put_notification(n)
            updated += 1
    return jsonify({"ok": True, "updated": updated})


@app.post("/api/notifications/test")
@role_required("admin")
def api_send_test_notification():
    payload = request.get_json(silent=True) or {}
    subject = clean_text(payload.get("subject"), 100) or "[Capture Moments] AWS SNS Connectivity Test"
    message = (
        clean_text(payload.get("message"), 600)
        or f"Test notification triggered from Admin Console ({store.mode.upper()} mode) at {utc_now_iso()}."
    )
    recipient_email = clean_text(payload.get("recipient_email"), 120) or g.user.get("email", "admin@capturemoments.studio")
    record = store.publish_notification(
        event_type="SYSTEM_TEST",
        recipient_id=g.user["user_id"],
        recipient_email=recipient_email,
        subject=subject,
        message=message,
    )
    return jsonify({"ok": True, "notification": record}), 201


@app.get("/api/admin/overview")
@role_required("admin")
def api_admin_overview():
    users = store.list_users()
    photographers = store.list_photographers(include_inactive=True)
    bookings = store.list_bookings()
    reviews = store.list_reviews()
    notifications = store.list_notifications(None)

    booking_stats = compute_booking_stats(bookings)
    revenue_by_category: dict[str, float] = {}
    for b in bookings:
        if b.get("status") in {"CONFIRMED", "COMPLETED"}:
            cat = b.get("event_type", "Other")
            revenue_by_category[cat] = revenue_by_category.get(cat, 0.0) + float(b.get("total_price", 0) or 0)

    return jsonify(
        {
            "ok": True,
            "kpis": {
                "users": len(users),
                "clients": sum(1 for u in users if u.get("role") == "client"),
                "photographers": len(photographers),
                "verified_photographers": sum(1 for p in photographers if p.get("verified", False)),
                "active_photographers": sum(1 for p in photographers if p.get("active", True)),
                "reviews": len(reviews),
                "notifications": len(notifications),
                "sns_sent": sum(1 for n in notifications if n.get("status") in {"SENT", "SIMULATED"}),
                "sns_failed": sum(1 for n in notifications if n.get("status") == "FAILED"),
                **booking_stats,
            },
            "charts": {
                "by_status": booking_stats["counts"],
                "revenue_by_category": [
                    {"category": k, "revenue": round(v, 2)}
                    for k, v in sorted(revenue_by_category.items(), key=lambda kv: kv[1], reverse=True)
                ],
            },
            "health": store.health_info(),
        }
    )


@app.get("/api/admin/users")
@role_required("admin")
def api_admin_users():
    return jsonify({"ok": True, "users": [sanitize_user(u) for u in store.list_users()]})


@app.patch("/api/admin/users/<user_id>")
@role_required("admin")
def api_admin_update_user(user_id: str):
    if user_id == g.user["user_id"]:
        raise AppError("You cannot deactivate your own admin account.", 400, "SELF_ACTION")
    user = store.get_user_by_id(user_id)
    if not user:
        raise AppError("User not found.", 404, "NOT_FOUND")
    payload = request.get_json(silent=True) or {}
    if "active" in payload:
        user["active"] = bool(payload["active"])
    store.put_user(user)
    return jsonify({"ok": True, "user": sanitize_user(user)})


@app.get("/api/admin/reviews")
@role_required("admin")
def api_admin_reviews():
    reviews = store.list_reviews()
    studio_map = {p["photographer_id"]: p["studio_name"] for p in store.list_photographers(include_inactive=True)}
    for r in reviews:
        r["studio_name"] = studio_map.get(r["photographer_id"], r["photographer_id"])
    return jsonify({"ok": True, "reviews": reviews})


@app.get("/api/admin/bookings/export")
@role_required("admin")
def api_admin_export_bookings():
    bookings = store.list_bookings()
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(
        [
            "Reference Code",
            "Status",
            "Event Date",
            "Time Slot",
            "Event Type",
            "Client Name",
            "Client Email",
            "Studio Name",
            "Package",
            "City",
            "Venue",
            "Guests",
            f"Total ({APP_CURRENCY})",
            f"Deposit ({APP_CURRENCY})",
            "Created At",
        ]
    )
    for b in bookings:
        writer.writerow(
            [
                b.get("reference_code", ""),
                b.get("status", ""),
                b.get("event_date", ""),
                b.get("time_slot", ""),
                b.get("event_type", ""),
                b.get("client_name", ""),
                b.get("client_email", ""),
                b.get("studio_name", ""),
                b.get("package_name", ""),
                b.get("city", ""),
                b.get("venue", ""),
                b.get("guest_count", ""),
                b.get("total_price", ""),
                b.get("deposit_amount", ""),
                b.get("created_at", ""),
            ]
        )
    output = buffer.getvalue()
    return Response(
        output,
        mimetype="text/csv",
        headers={"Content-Disposition": 'attachment; filename="capture_moments_bookings.csv"'},
    )


@app.post("/api/admin/reseed")
@role_required("admin")
def api_admin_reseed():
    counts = store.reseed_local()
    # Keep admin logged in if seeded ID exists
    return jsonify({"ok": True, "counts": counts, "message": "Local demo data restored cleanly."})


# ---------------------------------------------------------------------------
# Local Entrypoint (Production uses Gunicorn on EC2 — see deploy/)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = safe_int(os.getenv("PORT", "5000"), default=5000, min_val=1, max_val=65535)
    debug = os.getenv("FLASK_DEBUG", "false").strip().lower() in {"1", "true", "yes"}
    logger.info("Starting Capture Moments on http://127.0.0.1:%s (mode=%s)", port, store.mode)
    app.run(host="0.0.0.0", port=port, debug=debug, use_reloader=False)
