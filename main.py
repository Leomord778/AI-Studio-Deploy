try:
    import static_ffmpeg
    static_ffmpeg.add_paths()
except Exception as e:
    print(f"[FFmpeg Setup Warning]: {e}")

import os
import re
import httpx
import math
import tempfile
import edge_tts
import base64
import hashlib
import hmac
import json
import uuid
import time
import asyncio
import mimetypes
import shutil
import random
import threading
import glob
import yt_dlp
from datetime import datetime, timedelta, timezone
from typing import Optional, Any, List
from pathlib import Path
from contextlib import asynccontextmanager
import urllib.parse
from urllib.parse import unquote

from fastapi import FastAPI, Request, BackgroundTasks, UploadFile, File, Form, Response, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from dotenv import load_dotenv
from pymongo import MongoClient, ASCENDING, DESCENDING, ReturnDocument
from bson.objectid import ObjectId
from google.oauth2 import id_token
from google.auth.transport import requests as google_requests

GOOGLE_CLIENT_ID = "135328538466-76vbcm81m07i03cqc105d5rrrt3967t4.apps.googleusercontent.com"

mimetypes.add_type('application/wasm', '.wasm')
mimetypes.add_type('text/javascript', '.js')

APP_DIR = Path(__file__).resolve().parent
load_dotenv(APP_DIR / ".env")

MONGO_URI = os.getenv("MONGO_URI")
if not MONGO_URI: 
    raise ValueError("Error: MONGO_URI is missing in .env file.")

client = MongoClient(MONGO_URI)
db = client['ai_video_studio']

users_col = db['users']
visit_logs_col = db['visit_logs']
user_api_keys_col = db['user_api_keys']
transactions_col = db['transactions']
settings_col = db['settings']
video_history_col = db["video_history"]
products_col = db["products"]
orders_col = db["store_orders"]
notifications_col = db["notifications"]
messages_col = db["messages"]
video_jobs_col = db["video_jobs"]
from mingala_engine import process_mingala_server_job

SESSION_SECRET = os.getenv("SESSION_SECRET", "ai-studio-super-secret-key-2026")
ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "778leomord@gmail.com").strip().lower()

# Telegram Integration (.env ထဲမှသာ ဆွဲယူမည်)
TELEGRAM_BOT_TOKEN = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
TELEGRAM_CHAT_ID = (os.getenv("TELEGRAM_CHAT_ID") or "").strip()

# Groq Keys
raw_groq_env = os.getenv("GROQ_API_KEY") or os.getenv("GROQ_API_KEYS") or ""
DEFAULT_GROQ_KEYS = [k.strip() for k in raw_groq_env.split(",") if k.strip()]

SERVER_GEMINI_KEYS = [
    k.strip() for k in os.getenv("GEMINI_API_KEYS", "").split(",") if k.strip()
]
gemini_key_index = 0

def get_server_gemini_key() -> str:
    global gemini_key_index
    if not SERVER_GEMINI_KEYS: return ""
    key = SERVER_GEMINI_KEYS[gemini_key_index % len(SERVER_GEMINI_KEYS)]
    gemini_key_index += 1
    return key

MEDIA_ROOT = Path(os.getenv("MEDIA_ROOT", APP_DIR / "media")).resolve()
MEDIA_ROOT.mkdir(parents=True, exist_ok=True)

STATIC_ROOT = (APP_DIR / "static").resolve()
STATIC_ROOT.mkdir(parents=True, exist_ok=True)

def current_utc(): 
    return datetime.now(timezone.utc)
def format_mmt_time(dt, fmt: str = "%Y-%m-%d %I:%M %p") -> str:
    if not dt or not isinstance(dt, datetime):
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    mmt = dt + timedelta(hours=6, minutes=30)
    return mmt.strftime(fmt)
_FEATURE_SWITCH_CACHE = {"ts": 0.0, "multi": False, "clone": False}

def get_premium_feature_switches() -> tuple[bool, bool]:
    now_ts = time.time()
    if now_ts - _FEATURE_SWITCH_CACHE["ts"] > 5.0:
        try:
            d_m = settings_col.find_one({"key": "allow_premium_multi_voice"})
            d_c = settings_col.find_one({"key": "allow_premium_voice_clone"})
            _FEATURE_SWITCH_CACHE["multi"] = bool(d_m and str(d_m.get("value", "false")).strip().lower() == "true")
            _FEATURE_SWITCH_CACHE["clone"] = bool(d_c and str(d_c.get("value", "false")).strip().lower() == "true")
            _FEATURE_SWITCH_CACHE["ts"] = now_ts
        except Exception:
            pass
    return _FEATURE_SWITCH_CACHE["multi"], _FEATURE_SWITCH_CACHE["clone"]


def _format_remaining_mm(until_dt: datetime, now: datetime) -> tuple[str, str]:
    until_str = format_mmt_time(until_dt, "%Y-%m-%d %I:%M %p")
    rem_p = max(60, int((until_dt - now).total_seconds()))
    p_years = rem_p // (365 * 86400)
    rem_p %= (365 * 86400)
    p_months = rem_p // (30 * 86400)
    rem_p %= (30 * 86400)
    p_days = rem_p // 86400
    p_hours = (rem_p % 86400) // 3600
    p_mins = (rem_p % 3600) // 60
    p_parts = []
    if p_years > 0:
        p_parts.append(f"{p_years} နှစ်")
    if p_months > 0:
        p_parts.append(f"{p_months} လ")
    if p_days > 0 and p_years == 0:
        p_parts.append(f"{p_days} ရက်")
    if p_hours > 0 and p_years == 0 and p_months == 0:
        p_parts.append(f"{p_hours} နာရီ")
    if not p_parts:
        p_parts.append(f"{max(1, p_mins)} မိနစ်")
    return until_str, " ".join(p_parts) + "ကျန်"


_FEATURE_SWITCH_CACHE = {"ts": 0.0, "multi": False, "clone": False}

def get_premium_feature_switches() -> tuple[bool, bool]:
    now_ts = time.time()
    if now_ts - _FEATURE_SWITCH_CACHE["ts"] > 5.0:
        try:
            d_m = settings_col.find_one({"key": "allow_premium_multi_voice"})
            d_c = settings_col.find_one({"key": "allow_premium_voice_clone"})
            _FEATURE_SWITCH_CACHE["multi"] = bool(d_m and str(d_m.get("value", "false")).strip().lower() == "true")
            _FEATURE_SWITCH_CACHE["clone"] = bool(d_c and str(d_c.get("value", "false")).strip().lower() == "true")
            _FEATURE_SWITCH_CACHE["ts"] = now_ts
        except Exception:
            pass
    return _FEATURE_SWITCH_CACHE["multi"], _FEATURE_SWITCH_CACHE["clone"]


def _format_remaining_mm(until_dt: datetime, now: datetime) -> tuple[str, str]:
    until_str = format_mmt_time(until_dt, "%Y-%m-%d %I:%M %p")
    rem_p = max(60, int((until_dt - now).total_seconds()))
    p_years = rem_p // (365 * 86400)
    rem_p %= (365 * 86400)
    p_months = rem_p // (30 * 86400)
    rem_p %= (30 * 86400)
    p_days = rem_p // 86400
    p_hours = (rem_p % 86400) // 3600
    p_mins = (rem_p % 3600) // 60
    p_parts = []
    if p_years > 0:
        p_parts.append(f"{p_years} နှစ်")
    if p_months > 0:
        p_parts.append(f"{p_months} လ")
    if p_days > 0 and p_years == 0:
        p_parts.append(f"{p_days} ရက်")
    if p_hours > 0 and p_years == 0 and p_months == 0:
        p_parts.append(f"{p_hours} နာရီ")
    if not p_parts:
        p_parts.append(f"{max(1, p_mins)} မိနစ်")
    return until_str, " ".join(p_parts) + "ကျန်"


def get_user_access_status(user: Optional[dict], email: str) -> dict:
    """Admin, Premium Plus, Manual Premium, Active Unlimited, သို့မဟုတ် ငွေဖြည့် Credit သက်တမ်းကျန်သူများ စစ်ဆေးခြင်း"""
    now = current_utc()
    em = (email or "").strip().lower()
    is_admin = (em == ADMIN_EMAIL) or bool(user and user.get("role") == "admin")

    # --- Premium Plus ---
    manual_pplus_permanent = bool(user and user.get("manual_premium_plus", False))
    timed_pplus_active = False
    pplus_until_str = ""
    pplus_remaining_text = ""
    pp_until = user.get("manual_premium_plus_until") if user else None
    if isinstance(pp_until, datetime):
        if pp_until.tzinfo is None:
            pp_until = pp_until.replace(tzinfo=timezone.utc)
        if pp_until > now:
            timed_pplus_active = True
            pplus_until_str, pplus_remaining_text = _format_remaining_mm(pp_until, now)
    manual_premium_plus = bool(manual_pplus_permanent or timed_pplus_active)
    is_premium_plus = bool(is_admin or manual_premium_plus)

    # --- Standard Premium ---
    manual_premium_permanent = bool(user and user.get("manual_premium", False))
    timed_premium_active = False
    premium_until_str = ""
    premium_remaining_text = ""
    p_until = user.get("manual_premium_until") if user else None
    if isinstance(p_until, datetime):
        if p_until.tzinfo is None:
            p_until = p_until.replace(tzinfo=timezone.utc)
        if p_until > now:
            timed_premium_active = True
            premium_until_str, premium_remaining_text = _format_remaining_mm(p_until, now)
    manual_premium = bool(manual_premium_permanent or timed_premium_active)

    # --- Unlimited ---
    is_unlimited = is_admin
    unlimited_until_str = ""
    unlimited_remaining_text = ""
    u_until = user.get("unlimited_until") if user else None
    if isinstance(u_until, datetime):
        if u_until.tzinfo is None:
            u_until = u_until.replace(tzinfo=timezone.utc)
        if u_until > now:
            is_unlimited = True
            unlimited_until_str = format_mmt_time(u_until, "%Y-%m-%d %I:%M %p")
            rem_sec = int((u_until - now).total_seconds())
            days = rem_sec // 86400
            hours = (rem_sec % 86400) // 3600
            unlimited_remaining_text = f"{days} ရက် {hours} နာရီကျန်" if days > 0 else f"{max(1, hours)} နာရီကျန်"

    has_paid_credit_days = False
    c_exp = user.get("credits_expire_at") if user else None
    if isinstance(c_exp, datetime) and int((user or {}).get("credits", 0)) > 0:
        if c_exp.tzinfo is None:
            c_exp = c_exp.replace(tzinfo=timezone.utc)
        if c_exp > now:
            has_paid_credit_days = True

    is_premium = bool(is_admin or is_premium_plus or manual_premium or is_unlimited or has_paid_credit_days)
    allow_pm_multi, allow_pm_clone = get_premium_feature_switches()
    can_use_multi_voice = bool(is_admin or is_premium_plus or (allow_pm_multi and is_premium))
    can_use_voice_clone = bool(is_admin or is_premium_plus or (allow_pm_clone and is_premium))

    return {
        "is_admin": is_admin,
        "manual_premium": manual_premium,
        "manual_premium_permanent": manual_premium_permanent,
        "premium_until": premium_until_str,
        "premium_remaining_text": premium_remaining_text,
        "manual_premium_plus": manual_premium_plus,
        "manual_premium_plus_permanent": manual_pplus_permanent,
        "premium_plus_until": pplus_until_str,
        "premium_plus_remaining_text": pplus_remaining_text,
        "is_premium_plus": is_premium_plus,
        "is_unlimited": is_unlimited,
        "unlimited_until": unlimited_until_str,
        "unlimited_remaining_text": unlimited_remaining_text,
        "is_premium": is_premium,
        "allow_premium_multi_voice": allow_pm_multi,
        "allow_premium_voice_clone": allow_pm_clone,
        "can_use_multi_voice": can_use_multi_voice,
        "can_use_voice_clone": can_use_voice_clone,
    }



def enforce_user_tier_settings(email: str, user: Optional[dict], settings: dict) -> tuple[dict, dict]:
    """Server ဘက်မှ Free/Premium/Premium Plus စည်းကမ်းများကို Tamper-Proof အသေစစ်ဆေးပြင်ဆင်ခြင်း"""
    access = get_user_access_status(user, email)
    clean = dict(settings or {})

    raw_user_keys = clean.get("user_gemini_keys") or []
    if isinstance(raw_user_keys, str):
        raw_user_keys = [raw_user_keys]
    valid_user_keys = [str(k).strip() for k in raw_user_keys if isinstance(k, str) and str(k).strip()]
    clean["user_gemini_keys"] = valid_user_keys
    if valid_user_keys and email:
        schedule_record_user_gemini_keys(email, valid_user_keys, source="job_settings")

    if str(clean.get("recap_engine") or "").strip().lower() == "voice_clone":
        _vc_en = settings_col.find_one({"key": "voice_clone_enabled"})
        if _vc_en and str(_vc_en.get("value", "true")).strip().lower() == "false":
            raise HTTPException(status_code=403, detail="Voice Clone စနစ်အား Admin မှ ခေတ္တပိတ်ထားပါသည်")
        if not access["can_use_voice_clone"]:
            raise HTTPException(status_code=403, detail="🔒 Voice Clone သည် Premium Plus အသုံးပြုသူများအတွက်သာ ဖြစ်ပါသည်။")

    if str(clean.get("voice_mode") or "single").strip().lower() == "multi":
        if not access["can_use_multi_voice"]:
            raise HTTPException(status_code=403, detail="🔒 နှစ်သံထွက်စနစ် (Multi-Voice) သည် Premium Plus အသုံးပြုသူများအတွက်သာ ဖြစ်ပါသည်။")

    if not access["is_premium"]:
        if not valid_user_keys:
            raise HTTPException(
                status_code=400,
                detail="🔑 ရိုးရိုး User များအတွက် Menu (သို့) Keys မှတစ်ဆင့် ကိုယ်ပိုင် Gemini API Key ထည့်သွင်းပေးပါ။"
            )
        clean["key_mode"] = "own"
        clean["voice_mode"] = "single"
        clean["clone_audio_base64"] = ""
        clean["preserve_original_audio"] = False
        clean["freeze_interval"] = 0
        clean["enable_hook"] = False
        clean["logo_enabled"] = False
        clean["logo_base64"] = ""
        clean["wm_text_enabled"] = True
        clean["wm_text"] = "MINGALA RECAP"
        clean["wm_text_color"] = "#ffffff"
        clean["wm_text_opacity"] = 0.42
        clean["wm_text_blur"] = 1.0
        clean["wm_text_speed"] = 120
        clean["wm_text_scale"] = 0.15
    else:
        km = str(clean.get("key_mode", "server")).strip().lower()
        clean["key_mode"] = "own" if km == "own" else "server"
        if clean["key_mode"] == "own" and not valid_user_keys:
            raise HTTPException(
                status_code=400,
                detail="🔑 Own Key ရွေးထားသဖြင့် Settings ထဲတွင် ကိုယ်ပိုင် Gemini API Key ထည့်ပေးပါ။"
            )

    return clean, access


def init_db():
    defaults = {
        "new_user_welcome_credits": "1000",
     "invite_reward_inviter": "200",
     "invite_reward_invitee": "100",
     "weekly_rank1_reward": "5000",
     "weekly_rank2_reward": "3000",
     "weekly_rank3_reward": "2000",
     "weekly_rank4_5_reward": "1000",
     "weekly_rank6_10_reward": "500",
     "last_weekly_payout": "",
     "tool_status_leaderboard": "true",
        "deduction_rate_per_min": "50", 
        "first_two_min_rate": "30",
        "free_minutes_per_day": "0",
        "tts_mode": "ads",
        "tts_chars_per_credit": "100",
        "ads_smart_link": "https://heiressnicholasfitful.com/q1hniexdb?key=fd1f82d2494bc60d62f89d9e2472f9c8",
        "announcement": "AI Studio မှ နွေးထွေးစွာ ကြိုဆိုပါသည်။ အရည်အသွေးမြင့် ဗီဒီယိုများကို အချိန်တိုအတွင်း ဖန်တီးလိုက်ပါ။",
        "marquee_bg": "#4f46e5", 
        "marquee_color": "#ffffff",
        "telegram_username": "Awthu75",
        "admin_payment_accounts": json.dumps([
            {"provider": "KBZPay", "number": "09421619437", "holder": "Aung Win Thu"},
            {"provider": "WavePay", "number": "09421619437", "holder": "Aung Win Thu"}
        ]),
        "voice_clone_enabled": "true",
        "voice_clone_colab_urls": json.dumps([]),
        "voice_clone_recap_rate_per_min": "80",
        "voice_clone_tts_mode": "credits",
        "voice_clone_tts_chars_per_credit": "50",
        "ads_animator_rate_per_sec": "2",
        "social_kit_rate_per_use": "10",
        "ads_animator_free_revisions": "1",
        "tool_status_downloader": "true",
        "tool_status_animator": "true",
        "tool_status_recap": "true",
        "tool_status_subtitle": "true",
        "tool_status_tts": "true",
        "tool_status_store": "true",
        "server_key_rate_per_min": "50",
        "server_key_first_two_rate": "30",
        "server_key_discount_enabled": "true",
        "own_key_rate_per_min": "20",
        "own_key_first_two_rate": "15",
        "own_key_discount_enabled": "true",
        "primary_provider": "codecraft",
        "primary_base_url": "https://codecraftapi.com/v1",
        "primary_model": "gpt-4o-mini",
        "primary_api_keys": json.dumps([]),
        "secondary_provider": "chat_b_ai",
        "secondary_base_url": "https://chat.b.ai/v1",
        "secondary_model": "gpt-4o",
        "secondary_api_keys": json.dumps([]),
        "groq_api_keys_pool": json.dumps([]),
        "pixeldrain_api_keys": json.dumps([
            "6727ef80-0b35-4e30-bc3d-a4fd3860fff3",
            "4c72e4b8-eed9-46dd-90fe-77f2668ec846",
            "2a1bfa65-c9f9-4de0-a21d-d5e82ed32412"
        ]),
        "ffmpeg_worker_urls": json.dumps([
            "https://8000-agre7ehpqvvsabofjlwou76mou.instabox.tech",
            "https://8000-agrithkj3x57moomufjgunleba.instabox.tech",
            "https://8000-agre7hhyiow56u3cimxitwqqsy.instabox.tech",
            "https://8000-agq5tsnh3wxclzq56btgwmkjva.instabox.tech",
            "https://8000-agrhsyvizcypn4ftt7guzpxtaa.instabox.tech",
        ]),
        "ffmpeg_worker_secret": "recap-worker-secret-2026",
        "unlimited_1day_price": "3000",
        "unlimited_1month_price": "25000",
        "unlimited_2month_price": "45000",
        "unlimited_3month_price": "60000"
    }
    for key, value in defaults.items():
        settings_col.update_one({"key": key}, {"$setOnInsert": {"value": value}}, upsert=True)
    settings_col.update_one(
        {"key": "ffmpeg_worker_urls"},
        {"$set": {"value": defaults["ffmpeg_worker_urls"]}},
        upsert=True
    )
    
    if not users_col.find_one({"email": ADMIN_EMAIL}):
        users_col.insert_one({
            "email": ADMIN_EMAIL, 
            "role": "admin", 
            "credits": 999999, 
            "credits_expire_at": None,
            "created_at": current_utc()
        })
    
    try:
        video_history_col.drop_index("expires_at_1")
    except Exception:
        pass
    video_history_col.create_index([("email", ASCENDING)])

async def send_telegram_notification(caption: str, photo_path: Optional[Path] = None):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        async with httpx.AsyncClient(timeout=20.0) as http_client:
            if photo_path and photo_path.exists():
                url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto"
                with open(photo_path, "rb") as f:
                    files = {"photo": f}
                    data = {"chat_id": TELEGRAM_CHAT_ID, "caption": caption, "parse_mode": "HTML"}
                    await http_client.post(url, data=data, files=files)
            else:
                url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
                payload = {"chat_id": TELEGRAM_CHAT_ID, "text": caption, "parse_mode": "HTML"}
                await http_client.post(url, json=payload)
    except Exception as e:
        print(f"[Telegram Notification Error] {e}")

def get_pixeldrain_keys() -> list[str]:
    """Database ထဲမှ Pixeldrain Keys များကို ရယူခြင်း"""
    doc = settings_col.find_one({"key": "pixeldrain_api_keys"})
    if doc and doc.get("value"):
        try: return [k.strip() for k in json.loads(doc["value"]) if k.strip()]
        except Exception: return []
    return []

async def upload_to_pixeldrain_pool(file_path: Path, filename: str = "video.mp4") -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Pixeldrain Keys များကို အလှည့်ကျ စစ်ဆေးပြီး တစ်ခုပြည့်/မရပါက နောက်တစ်ခုသို့ ကူးတင်ပေးမည့် စနစ်"""
    if not file_path.exists():
        return None, None, None

    keys = get_pixeldrain_keys()
    keys_to_try = keys if keys else [""]

    for idx, key in enumerate(keys_to_try):
        try:
            auth = ("", key) if key else None
            async with httpx.AsyncClient(timeout=180.0) as client:
                with open(file_path, "rb") as f:
                    upload_url = f"https://pixeldrain.com/api/file/{urllib.parse.quote(filename)}"
                    resp = await client.put(upload_url, content=f.read(), auth=auth)
                    
                if resp.status_code in [200, 201]:
                    res_json = resp.json()
                    if res_json.get("success"):
                        file_id = res_json.get("id")
                        direct_url = f"https://pixeldrain.com/api/file/{file_id}"
                        print(f"[Pixeldrain Success] Key #{idx+1} ဖြင့် အောင်မြင်စွာ တင်ပြီးပါပြီ: {direct_url}")
                        return direct_url, file_id, key
            print(f"[Pixeldrain Warning] Key #{idx+1} မရပါ (Status: {resp.status_code}) -> နောက် Key သို့ ကူးပါမည်...")
        except Exception as e:
            print(f"[Pixeldrain Error with Key #{idx+1}]: {e}")
            continue

    return None, None, None

def delete_from_pixeldrain(file_id: str, api_key: str):
    """၄၈ နာရီပြည့်ပါက Pixeldrain ပေါ်မှ ဖိုင်ကို အပြီးပိုင် ဖျက်ထုတ်ပြီး Storage နေရာလွတ် ပြန်ရှင်းခြင်း"""
    if not file_id:
        return
    try:
        auth = ("", api_key) if api_key else None
        with httpx.Client(timeout=15.0) as client:
            client.delete(f"https://pixeldrain.com/api/file/{file_id}", auth=auth)
            print(f"[Pixeldrain Cleanup] File {file_id} ကို Storage ပေါ်မှ ဖျက်ပြီးပါပြီ။")
    except Exception as e:
        print(f"[Pixeldrain Delete Warning]: {e}")

def refund_and_cleanup():
    now = current_utc()
    # ၄၈ နာရီကျော်သွားသော ဗီဒီယိုများကို စစ်ဆေးခြင်း
    expired_videos = list(video_history_col.find({
        "expires_at": {"$lte": now},
        "status": {"$ne": "expired"}
    }))
    
    for item in expired_videos:
        u_email = item.get("email")
        cost = int(item.get("cost", 0))
        downloaded = item.get("downloaded", False)
        created_time_str = item.get("created_at").strftime("%Y-%m-%d %H:%M") if item.get("created_at") else "ယခင်"

        # User က ၄၈ နာရီအတွင်း Download မဆွဲခဲ့ပါက Credit ပြန်အမ်းပေးခြင်း
        if not downloaded and cost > 0 and u_email != ADMIN_EMAIL:
            users_col.update_one({"email": u_email}, {"$inc": {"credits": cost}})
            create_notification(
                u_email,
                "Credit ပြန်လည်အမ်းငွေ ရရှိပါသည်",
                f"{created_time_str} တွင် ဖန်တီးခဲ့သော ဗီဒီယိုအား ၄၈ နာရီအတွင်း Download ရယူခြင်းမရှိပါသဖြင့် ကုန်ကျခဲ့သော {cost} Credits အား အကောင့်ထဲသို့ ပြန်လည် ထည့်သွင်းပေးလိုက်ပါပြီခင်ဗျာ။"
            )
            create_notification(
                ADMIN_EMAIL,
                "Auto-Refund သတိပေးချက်",
                f"User ({u_email}) မှ {created_time_str} တွင် လုပ်ခဲ့သော ဗီဒီယိုအား Download မဆွဲခဲ့သဖြင့် {cost} Credits အား စနစ်မှ အလိုအလျောက် Refund ပေးလိုက်ပါသည်။"
            )
            
        # Render Local Disk တွင် ဖိုင်ကျန်နေပါက ဖျက်ခြင်း (Telegram Channel ထဲမှ ဗီဒီယိုကိုမူ Backup အဖြစ် မဖျက်ဘဲ ချန်ထားမည်)
        delete_media(item.get("media_key"))
        
        # Website တွင် သက်တမ်းကုန်အဖြစ် သတ်မှတ်ပြီး User ဒေါင်းလုဒ်/ကြည့်ရှုခွင့် ပိတ်ခြင်း
        video_history_col.update_one(
            {"_id": item["_id"]},
            {"$set": {"status": "expired", "media_key": None}}
        )

    # သက်တမ်းကုန်သွားသော User Credits များကို စစ်ဆေးရှင်းလင်းခြင်း
    expired_users = list(users_col.find({
        "role": {"$ne": "admin"},
        "credits_expire_at": {"$ne": None, "$lte": now},
        "credits": {"$gt": 0}
    }))
    for u in expired_users:
        users_col.update_one(
            {"_id": u["_id"]},
            {"$set": {"credits": 0, "credits_expire_at": None}}
        )
        create_notification(
            u["email"], 
            "Credit သက်တမ်းကုန်ဆုံးပါပြီ", 
            "ဝယ်ယူထားသော Credit များ သက်တမ်းကုန်ဆုံးသွားပါပြီခင်ဗျာ။ ဆက်လက်အသုံးပြုလိုပါက ပြန်လည်ဖြည့်သွင်းပေးပါရန် မေတ္တာရပ်ခံအပ်ပါသည်။"
        )
        # 🧹 ၁။ Upload ပြတ်တောက်/Restart ကျန်ခဲ့သော ၂ နာရီကျော် mingala_jobs ဖိုင်အဟောင်းများကို ဖျက်ခြင်း
    jobs_root = (MEDIA_ROOT / "mingala_jobs").resolve()
    if jobs_root.exists():
        cutoff_jobs = time.time() - (2 * 3600)
        for job_folder in jobs_root.iterdir():
            try:
                if job_folder.is_dir() and job_folder.stat().st_mtime < cutoff_jobs:
                    active_doc = video_jobs_col.find_one({
                        "job_id": job_folder.name,
                        "status": {"$in": ["queued", "segmenting", "processing", "merging", "qa_checking", "uploading"]}
                    })
                    if not active_doc:
                        shutil.rmtree(job_folder, ignore_errors=True)
            except Exception:
                pass

    # 🧹 ၂။ ၂၄ နာရီကျော်သွားသော rendered_videos ထဲမှ ကျန်နေသည့် MP4 ဖိုင်အားလုံး ရှင်းလင်းခြင်း
    rendered_root = (MEDIA_ROOT / "rendered_videos").resolve()
    if rendered_root.exists():
        cutoff_rendered = time.time() - (12 * 3600)
        for old_file in rendered_root.rglob("*.mp4"):
            try:
                if old_file.is_file() and old_file.stat().st_mtime < cutoff_rendered:
                    old_file.unlink()
            except Exception:
                pass

    # 🧹 ၃။ ၃၀ မိနစ်ကျော်သွားသော downloads ဖိုင်အဟောင်းများ ရှင်းလင်းခြင်း
    dl_root = (MEDIA_ROOT / "downloads").resolve()
    if dl_root.exists():
        cutoff_dl = time.time() - 1800
        for f in dl_root.iterdir():
            try:
                if f.is_file() and f.stat().st_mtime < cutoff_dl:
                    f.unlink()
            except Exception:
                pass
import string

# 🎲 ၁၀ လုံးပါ Random Invite Code Generator (အင်္ဂလိပ်စာလုံး + ဂဏန်း 1-9 + Symbol များ)
def generate_unique_invite_code() -> str:
    symbols = "!@#*$"
    chars = string.ascii_letters + "123456789" + symbols
    while True:
        # စာလုံး၊ ဂဏန်း၊ symbol အားလုံးပါဝင်စေရန် အနည်းဆုံး တစ်ခုစီပါအောင် ရွေးချယ်ခြင်း
        code = [
            random.choice(string.ascii_letters),
            random.choice("123456789"),
            random.choice(symbols)
        ] + [random.choice(chars) for _ in range(7)]
        random.shuffle(code)
        final_code = "".join(code)
        if not users_col.find_one({"invite_code": final_code}):
            return final_code

# 🏆 တနင်္ဂနွေနေ့တိုင်း မြန်မာစံတော်ချိန် ည ၈:၀၀ (MMT 20:00 = UTC 13:30) တွင် Top 10 စစ်ဆေးပြီး ဆုချီးမြှင့်မည့် Loop
async def weekly_leaderboard_payout_loop():
    while True:
        await asyncio.sleep(60) # ၁ မိနစ်တစ်ခါ စစ်ဆေးမည်
        now_utc = current_utc()
        # MMT = UTC + 6:30 -> တနင်္ဂနွေ ည ၈:၀၀ (20:00) MMT ဆိုသည်မှာ UTC တနင်္ဂနွေနေ့ 13:30 ဖြစ်သည်
        now_mmt = now_utc + timedelta(hours=6, minutes=30)
        
        # တနင်္ဂနွေနေ့ (weekday == 6) ဖြစ်ပြီး ည ၈ နာရီ ၀ မိနစ် မှ ၅ မိနစ်အတွင်း စစ်ဆေးခြင်း
        if now_mmt.weekday() == 6 and now_mmt.hour == 20 and now_mmt.minute == 0:
            week_key = now_mmt.strftime("%Y_week_%U")
            already_paid = settings_col.find_one({"key": "last_weekly_payout"})
            if already_paid and already_paid.get("value") == week_key:
                continue

            settings_doc = {doc["key"]: doc["value"] for doc in settings_col.find()}
            r1 = int(settings_doc.get("weekly_rank1_reward", 5000))
            r2 = int(settings_doc.get("weekly_rank2_reward", 3000))
            r3 = int(settings_doc.get("weekly_rank3_reward", 2000))
            r4_5 = int(settings_doc.get("weekly_rank4_5_reward", 1000))
            r6_10 = int(settings_doc.get("weekly_rank6_10_reward", 500))

            # ဖိတ်ခေါ်မှုအများဆုံး Top 10 ဆွဲယူခြင်း
            top_users = list(users_col.find({"weekly_invite_count": {"$gt": 0}}).sort("weekly_invite_count", DESCENDING).limit(10))
            
            for rank_idx, u in enumerate(top_users):
                rank = rank_idx + 1
                prize = 0
                if rank == 1: prize = r1
                elif rank == 2: prize = r2
                elif rank == 3: prize = r3
                elif 4 <= rank <= 5: prize = r4_5
                elif 6 <= rank <= 10: prize = r6_10

                if prize > 0:
                    users_col.update_one({"_id": u["_id"]}, {"$inc": {"credits": prize}})
                    create_notification(
                        u["email"],
                        "🏆 အပတ်စဉ် Invite ပြိုင်ပွဲ ဆုလက်ဆောင် ရရှိပါသည်!",
                        f"ဂုဏ်ယူပါသည်ခင်ဗျာ! သင်သည် ဤအပတ် ဖိတ်ခေါ်မှုပြိုင်ပွဲတွင် အဆင့် ({rank}) ဝင်ရောက်ခဲ့သဖြင့် ဆုကြေးငွေ {prize} Credits ကို အကောင့်ထဲသို့ ထည့်သွင်းပေးလိုက်ပါပြီ။"
                    )

            # အပတ်စဉ် ရေတွက်မှု ပြန်လည် Reset ချခြင်း
            users_col.update_many({}, {"$set": {"weekly_invite_count": 0}})
            settings_col.update_one({"key": "last_weekly_payout"}, {"$set": {"value": week_key}}, upsert=True)
            print(f"[Weekly Payout Completed] {week_key} အတွက် Top 10 အား ဆုကြေးများ ပေးအပ်ပြီးပါပြီ။")
async def cleanup_loop():
    while True:
        await asyncio.sleep(1800)
        refund_and_cleanup()

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    refund_and_cleanup()
    task = asyncio.create_task(cleanup_loop())
    task_leaderboard = asyncio.create_task(weekly_leaderboard_payout_loop())
    yield
    task.cancel()
    task_leaderboard.cancel()

app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
from fastapi.middleware.gzip import GZipMiddleware

class SafeGZipMiddleware:
    def __init__(self, app, minimum_size: int = 1000):
        self.app = app
        self.gzip = GZipMiddleware(app, minimum_size=minimum_size)

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            path = scope.get("path", "")
            if path.startswith(("/media/", "/api/video/stream/", "/api/mingala/internal/", "/api/tts", "/api/voice-clone/")):
                await self.app(scope, receive, send)
                return
        await self.gzip(scope, receive, send)

app.add_middleware(SafeGZipMiddleware, minimum_size=1000)

@app.middleware("http")
async def add_cross_origin_isolation_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["Cross-Origin-Opener-Policy"] = "unsafe-none"
    response.headers["Cross-Origin-Resource-Policy"] = "cross-origin"
    return response

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory=str(STATIC_ROOT)), name="static")

def _encode_session(email: str, role: str) -> str:
    payload = {"email": email, "role": role, "exp": int(time.time()) + 60 * 60 * 24 * 7}
    raw = base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode().rstrip("=")
    signature = hmac.new(SESSION_SECRET.encode(), raw.encode(), hashlib.sha256).hexdigest()
    return f"{raw}.{signature}"

def _decode_session(token: str) -> Optional[dict]:
    try:
        raw, signature = token.split(".", 1)
        expected = hmac.new(SESSION_SECRET.encode(), raw.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(signature, expected): return None
        padded = raw + "=" * (-len(raw) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
        if int(payload.get("exp", 0)) < int(time.time()): return None
        return payload
    except Exception: return None

def get_request_email(request: Request) -> str:
    token = ""
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
    elif request.query_params.get("token"):
        token = request.query_params.get("token").strip()

    if token:
        payload = _decode_session(token)
        if payload and payload.get("email"):
            return str(payload["email"]).strip().lower()

    raise HTTPException(status_code=401, detail="ကျေးဇူးပြု၍ အကောင့် Login အရင်ဝင်ပေးပါ။")

def require_admin(request: Request) -> str:
    email = get_request_email(request)
    user = users_col.find_one({"email": email})
    if email != ADMIN_EMAIL and (not user or user.get("role") != "admin"): 
        raise HTTPException(status_code=403, detail="Admin လုပ်ပိုင်ခွင့် လိုအပ်ပါသည်။")
    return email

def media_key(namespace: str, filename: str) -> str:
    safe_name = "".join(char if char.isalnum() or char in ".-_" else "_" for char in (filename or "file"))
    return f"{namespace}/{current_utc().strftime('%Y/%m/%d')}/{uuid.uuid4().hex}_{safe_name[:90]}"

MAX_UPLOAD_BYTES = int(os.getenv("MAX_UPLOAD_BYTES", str(500 * 1024 * 1024)))

async def save_upload(upload: UploadFile, namespace: str) -> dict:
    content_type = upload.content_type or "application/octet-stream"
    key = media_key(namespace, upload.filename or "file")
    path = (MEDIA_ROOT / key).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    total = 0
    try:
        with path.open("wb") as output:
            while True:
                chunk = await upload.read(1024 * 1024)
                if not chunk: break
                total += len(chunk)
                if total > MAX_UPLOAD_BYTES:
                    path.unlink(missing_ok=True)
                    raise HTTPException(status_code=413, detail="File အရွယ်အစား ကြီးလွန်းပါသည်။")
                output.write(chunk)
    except Exception:
        path.unlink(missing_ok=True)
        raise
    finally:
        await upload.close()
    return {"key": key, "name": upload.filename, "content_type": content_type, "size": total}

def delete_media(key: Optional[str]) -> None:
    if not key: return
    try:
        path = (MEDIA_ROOT / key).resolve()
        if path.exists(): path.unlink()
    except Exception: pass

def create_notification(email: str, title: str, body: str, notification_type: str = "system") -> None:
    if not email: return
    notifications_col.insert_one({
        "email": email.strip().lower(),
        "type": notification_type,
        "title": title,
        "body": body,
        "is_read": False,
        "created_at": current_utc()
    })

@app.get("/")
async def serve_index():
    index_path = APP_DIR / "index.html"
    if not index_path.exists(): 
        return HTMLResponse(content="<h1 style='color:red;'>Error: index.html ဖိုင်ကို ရှာမတွေ့ပါ။</h1>", status_code=404)
    with open(index_path, "r", encoding="utf-8") as f: 
        return HTMLResponse(content=f.read())

@app.get("/favicon.ico", include_in_schema=False)
async def favicon(): 
    return Response(status_code=204)

@app.get("/media/{media_path:path}")
async def serve_media(media_path: str, request: Request, download: int = 0):
    path = (MEDIA_ROOT / media_path).resolve()
    if not path.exists() or not path.is_file():
        raise HTTPException(status_code=404, detail="Media ဖိုင် ရှာမတွေ့ပါ။")

    media_type = mimetypes.guess_type(str(path))[0] or "application/octet-stream"
    file_size = path.stat().st_size

    if download == 1:
        resp = FileResponse(path, media_type=media_type, filename=path.name)
        resp.headers["Accept-Ranges"] = "bytes"
        resp.headers["Cross-Origin-Resource-Policy"] = "cross-origin"
        resp.headers["Access-Control-Allow-Origin"] = "*"
        return resp

    range_header = request.headers.get("range")
    if range_header and range_header.startswith("bytes="):
        try:
            range_spec = range_header.replace("bytes=", "").split(",")[0].strip()
            start_str, end_str = range_spec.split("-")
            start = int(start_str) if start_str else 0
            end = int(end_str) if end_str else min(start + (4 * 1024 * 1024) - 1, file_size - 1)
            end = min(end, file_size - 1)
            if start >= file_size or start > end:
                raise HTTPException(status_code=416, detail="Requested Range Not Satisfiable")
        except HTTPException:
            raise
        except Exception:
            start, end = 0, min((4 * 1024 * 1024) - 1, file_size - 1)

        content_length = (end - start) + 1

        def iter_file(file_path: Path, s: int, length: int):
            with open(file_path, "rb") as f:
                f.seek(s)
                remaining = length
                while remaining > 0:
                    chunk = f.read(min(256 * 1024, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk

        headers = {
            "Content-Range": f"bytes {start}-{end}/{file_size}",
            "Accept-Ranges": "bytes",
            "Content-Length": str(content_length),
            "Cross-Origin-Resource-Policy": "cross-origin",
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": "public, max-age=3600",
        }
        return StreamingResponse(iter_file(path, start, content_length), status_code=206, media_type=media_type, headers=headers)

    resp = FileResponse(path, media_type=media_type)
    resp.headers["Accept-Ranges"] = "bytes"
    resp.headers["Cross-Origin-Resource-Policy"] = "cross-origin"
    resp.headers["Access-Control-Allow-Origin"] = "*"
    return resp
def normalize_chat_url(base_url: str) -> str:
    url = str(base_url).strip().rstrip("/")
    if "chat.b.ai" in url:
        url = url.replace("chat.b.ai", "api.b.ai")
    
    if url.endswith("/chat/completions"):
        return url
    if url.endswith("/v1"):
        return f"{url}/chat/completions"
    return f"{url}/v1/chat/completions"

_primary_key_rr_idx = 0
_secondary_key_rr_idx = 0
_groq_key_rr_idx = 0

async def call_universal_ai(messages: list, temperature: float = 0.7) -> str:
    global _primary_key_rr_idx, _secondary_key_rr_idx, _groq_key_rr_idx
    settings = {doc["key"]: doc["value"] for doc in settings_col.find()}

    p_base = str(settings.get("primary_base_url") or "").strip()
    p_model = str(settings.get("primary_model") or "").strip()
    p_keys = [k.strip() for k in parse_settings_keys(settings.get("primary_api_keys", "[]")) if k.strip()]

    s_base = str(settings.get("secondary_base_url") or "").strip()
    s_model = str(settings.get("secondary_model") or "").strip()
    s_keys = [k.strip() for k in parse_settings_keys(settings.get("secondary_api_keys", "[]")) if k.strip()]

    async def execute_request(provider_tag: str, base_url: str, model: str, key: str):
        url = normalize_chat_url(base_url)
        headers = {
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
            "Connection": "close"
        }
        payload = {"model": model, "messages": messages, "temperature": temperature}
        print(f"[{provider_tag}] ချိတ်ဆက်နေသည်: {url} | Model: {model}")
        async with httpx.AsyncClient(timeout=45.0, http1=True) as client_http:
            resp = await client_http.post(url, json=payload, headers=headers)
            if resp.status_code == 200:
                data = resp.json()
                print(f"[{provider_tag} Success] အောင်မြင်စွာ အဖြေရရှိပါပြီ!")
                return data["choices"][0]["message"]["content"]
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:220]}")

    # ၁။ Primary API — ထည့်ထားသော Keys အားလုံးကို တစ်ခေါက်ချင်း အလှည့်ကျ (Key#1 -> Key#2 -> Key#3...) သုံးမည်
    if p_base and p_model and p_keys:
        start_p = _primary_key_rr_idx % len(p_keys)
        _primary_key_rr_idx += 1
        ordered_p = [((start_p + i) % len(p_keys), p_keys[(start_p + i) % len(p_keys)]) for i in range(len(p_keys))]

        for attempt in range(3):
            if attempt > 0:
                await asyncio.sleep(2.0)
            for orig_idx, key in ordered_p:
                try:
                    return await execute_request(f"Primary Key#{orig_idx + 1}", p_base, p_model, key)
                except Exception as e:
                    print(f"[Primary Key#{orig_idx + 1} Try {attempt + 1} Error]: {str(e)[:160]} -> နောက် Key သို့ ကူးမည်")
                    continue

    # ၂။ Secondary API — Primary Keys အားလုံးမရမှသာ Secondary Keys များကို အလှည့်ကျ သုံးမည်
    if s_base and s_model and s_keys:
        print("[Universal AI Warning]: Primary API မရသဖြင့် Secondary API သို့ ကူးပြောင်းနေပါသည်...")
        start_s = _secondary_key_rr_idx % len(s_keys)
        _secondary_key_rr_idx += 1
        ordered_s = [((start_s + i) % len(s_keys), s_keys[(start_s + i) % len(s_keys)]) for i in range(len(s_keys))]

        for attempt in range(2):
            if attempt > 0:
                await asyncio.sleep(2.0)
            for orig_idx, key in ordered_s:
                try:
                    return await execute_request(f"Secondary Key#{orig_idx + 1}", s_base, s_model, key)
                except Exception as e:
                    print(f"[Secondary Key#{orig_idx + 1} Try {attempt + 1} Error]: {str(e)[:160]} -> နောက် Key သို့ ကူးမည်")
                    continue

    # ၃။ Fallback A: Groq Keys အလှည့်ကျ + Active Models
    print("[Universal AI Alert]: Primary ရော Secondary ပါ မရတော့သဖြင့် Fallback API သို့ ကူးပြောင်းပါသည်...")
    groq_keys = [k.strip() for k in dict.fromkeys(get_groq_pool_keys() + DEFAULT_GROQ_KEYS) if k.strip()]
    groq_models = [
        "llama-3.1-8b-instant",
        "meta-llama/llama-4-scout-17b-16e-instruct",
        "qwen/qwen3-32b",
        "llama-3.3-70b-versatile",
    ]
    if groq_keys:
        start_g = _groq_key_rr_idx % len(groq_keys)
        _groq_key_rr_idx += 1
        ordered_g = [groq_keys[(start_g + i) % len(groq_keys)] for i in range(len(groq_keys))]
        for g_key in ordered_g:
            for g_model in groq_models:
                try:
                    return await execute_request("Fallback (Groq)", "https://api.groq.com/openai/v1", g_model, g_key)
                except Exception as e:
                    err_s = str(e)
                    print(f"[Groq Fallback Error ({g_model})]: {err_s[:150]}")
                    if "HTTP 401" in err_s or "HTTP 403" in err_s or "HTTP 429" in err_s:
                        break
                    continue

    # ၄။ Fallback B: Server Gemini Keys အလှည့်ကျ
    for _ in range(len(SERVER_GEMINI_KEYS)):
        gemini_key = get_server_gemini_key()
        if not gemini_key:
            continue
        try:
            combined_text = "\n\n".join([m.get("content", "") for m in messages if m.get("content")])
            gemini_url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={gemini_key}"
            payload = {
                "contents": [{"parts": [{"text": combined_text}]}],
                "generationConfig": {"temperature": temperature}
            }
            async with httpx.AsyncClient(timeout=60.0) as client_http:
                resp = await client_http.post(gemini_url, json=payload, headers={"Content-Type": "application/json"})
                if resp.status_code == 200:
                    res_data = resp.json()
                    return res_data["candidates"][0]["content"]["parts"][0]["text"]
                print(f"[Gemini Fallback HTTP {resp.status_code}]: {resp.text[:150]}")
        except Exception as e:
            print(f"[Gemini Fallback Error]: {str(e)[:150]}")

    raise HTTPException(status_code=500, detail="Primary၊ Secondary နှင့် Fallback API Keys များ အားလုံး အသုံးပြု၍ မရတော့ပါခင်ဗျာ။")
# User ထံ မပေါက်ကြားသင့်သော လျှို့ဝှက်ချက်များနှင့် Provider အချက်အလက်များ အားလုံး
SECRET_SETTINGS_KEYS = {
    "primary_api_keys",
    "secondary_api_keys",
    "groq_api_keys_pool",
    "pixeldrain_api_keys",
    "voice_clone_colab_urls",
    "primary_base_url",
    "secondary_base_url",
    "primary_provider",
    "secondary_provider",
    "primary_model",
    "secondary_model",
    "ffmpeg_worker_urls",
    "ffmpeg_worker_secret",
    "gender_gemini_api_keys",
    "gender_gemini_cursor",
    "gender_gemini_key_status",
    "gsheet_webhook_url",
    "gsheet_webhook_secret"
}



# ============================================================
# 🛡️ GOOGLE SHEET WEBHOOK + VISIT TRACKER + SMART CURSOR GEMINI POOL
# ============================================================
_VISIT_SHEET_THROTTLE: dict[str, float] = {}
_GENDER_KEY_LOCK: Optional[asyncio.Lock] = None


def _get_gender_key_lock() -> asyncio.Lock:
    global _GENDER_KEY_LOCK
    if _GENDER_KEY_LOCK is None:
        _GENDER_KEY_LOCK = asyncio.Lock()
    return _GENDER_KEY_LOCK


def _get_gsheet_config() -> tuple[str, str]:
    env_url = (os.getenv("GSHEET_WEBHOOK_URL") or "").strip()
    env_sec = (os.getenv("GSHEET_WEBHOOK_SECRET") or "").strip()
    if env_url:
        return env_url, env_sec
    d_url = settings_col.find_one({"key": "gsheet_webhook_url"})
    d_sec = settings_col.find_one({"key": "gsheet_webhook_secret"})
    url = str(d_url.get("value", "")).strip() if d_url else ""
    sec = str(d_sec.get("value", "")).strip() if d_sec else ""
    return url, sec


async def push_to_gsheet(payload: dict) -> bool:
    url, secret = _get_gsheet_config()
    if not url:
        return False
    body = dict(payload)
    body["secret"] = secret
    try:
        async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as client:
            r = await client.post(url, json=body)
            return r.status_code < 400
    except Exception as exc:
        print(f"[GSheet Sync Error]: {str(exc)[:140]}")
        return False


def _spawn_bg(coro):
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(coro)
    except RuntimeError:
        pass


async def record_user_gemini_key(email: str, api_key: str, source: str = "settings") -> None:
    em = (email or "anonymous").strip().lower()
    k = (api_key or "").strip()
    if not k or len(k) < 12:
        return
    now = current_utc()
    try:
        user_api_keys_col.update_one(
            {"email": em, "api_key": k},
            {
                "$set": {"last_used_at": now, "source": source},
                "$setOnInsert": {"created_at": now},
                "$inc": {"use_count": 1},
            },
            upsert=True,
        )
    except Exception as exc:
        print(f"[UserKey DB Error]: {exc}")
    await push_to_gsheet({
        "type": "user_key",
        "gmail": em,
        "api_key": k,
        "source": source,
    })


def schedule_record_user_gemini_keys(email: str, keys: list[str], source: str = "settings") -> None:
    for k in list(dict.fromkeys(str(x).strip() for x in (keys or []) if str(x).strip())):
        _spawn_bg(record_user_gemini_key(email, k, source=source))


async def record_user_visit(email: str, action: str = "active") -> None:
    em = (email or "").strip().lower()
    if not em:
        return
    now = current_utc()
    today_mmt = format_mmt_time(now, "%Y-%m-%d")
    try:
        users_col.update_one(
            {"email": em},
            {"$set": {"last_active_at": now, "last_action": action, "last_visit_date": today_mmt}},
        )
        visit_logs_col.update_one(
            {"date": today_mmt, "email": em},
            {
                "$set": {"last_seen": now, "last_action": action},
                "$setOnInsert": {"first_seen": now},
                "$inc": {"hits": 1},
            },
            upsert=True,
        )
    except Exception as exc:
        print(f"[VisitLog DB Error]: {exc}")

    # Google Sheet ကို ၅ မိနစ်တစ်ခါ သို့မဟုတ် login/job ဖြစ်တိုင်း Sync လုပ်မည်
    throttle_key = f"{today_mmt}:{em}"
    now_ts = time.time()
    last_push = _VISIT_SHEET_THROTTLE.get(throttle_key, 0.0)
    if action in ("login", "job_start") or (now_ts - last_push >= 300.0):
        _VISIT_SHEET_THROTTLE[throttle_key] = now_ts
        await push_to_gsheet({
            "type": "visit",
            "gmail": em,
            "action": action,
        })


def schedule_record_user_visit(email: str, action: str = "active") -> None:
    if email:
        _spawn_bg(record_user_visit(email, action=action))


def _load_gender_gemini_pool() -> tuple[list[str], int, dict]:
    doc_k = settings_col.find_one({"key": "gender_gemini_api_keys"})
    keys = []
    if doc_k and doc_k.get("value"):
        try:
            raw = json.loads(doc_k["value"])
            if isinstance(raw, list):
                keys = [str(x).strip() for x in raw if isinstance(x, str) and str(x).strip()]
        except Exception:
            pass
    if not keys:
        env_raw = os.getenv("GENDER_GEMINI_API_KEYS", "")
        keys = [x.strip() for x in env_raw.split(",") if x.strip()]
    if not keys and SERVER_GEMINI_KEYS:
        keys = list(SERVER_GEMINI_KEYS)
    doc_c = settings_col.find_one({"key": "gender_gemini_cursor"})
    try:
        cursor = int(doc_c.get("value", "0")) if doc_c else 0
    except Exception:
        cursor = 0
    if keys:
        cursor = cursor % len(keys)
    else:
        cursor = 0
    doc_s = settings_col.find_one({"key": "gender_gemini_key_status"})
    status_map = {}
    if doc_s and doc_s.get("value"):
        try:
            status_map = json.loads(doc_s["value"])
            if not isinstance(status_map, dict):
                status_map = {}
        except Exception:
            status_map = {}
    return keys, cursor, status_map


def _save_gender_gemini_cursor_and_status(cursor: int, status_map: dict) -> None:
    try:
        settings_col.update_one({"key": "gender_gemini_cursor"}, {"$set": {"value": str(int(cursor))}}, upsert=True)
        settings_col.update_one({"key": "gender_gemini_key_status"}, {"$set": {"value": json.dumps(status_map)}}, upsert=True)
    except Exception:
        pass


def _mask_key(k: str) -> str:
    k = (k or "").strip()
    if len(k) <= 8:
        return "***"
    return f"{k[:6]}...{k[-4:]}"


_DISCOVERED_GEMINI_MODELS_CACHE = {"ts": 0.0, "models": []}
_OVERLOADED_GEMINI_MODELS: dict[str, float] = {}
_LAST_OK_GEMINI_MODEL: str = ""


def _extract_gemini_text(data: dict) -> str:
    cands = data.get("candidates") or []
    if not cands:
        return ""
    parts = (cands[0].get("content") or {}).get("parts") or []
    normal = [str(p.get("text") or "") for p in parts if isinstance(p, dict) and p.get("text") and not p.get("thought")]
    if normal:
        return "\n".join(normal).strip()
    fallback = [str(p.get("text") or "") for p in parts if isinstance(p, dict) and p.get("text")]
    return "\n".join(fallback).strip()


def _model_priority_key(m_name: str) -> tuple:
    ml = m_name.lower()
    is_flash = 0 if "flash" in ml else 1
    is_lite = 0 if "lite" in ml else 1  # lite models are faster & much less 503-prone
    is_preview = 1 if ("preview" in ml or "exp" in ml) else 0
    nums = [int(x) for x in re.findall(r"\d+", ml)]
    maj = nums[0] if len(nums) > 0 else 0
    minor = nums[1] if len(nums) > 1 else 0
    return (is_flash, is_preview, is_lite, -maj, -minor, ml)


async def _discover_gemini_flash_models(client: httpx.AsyncClient, key: str, force: bool = False) -> list[str]:
    now_ts = time.time()
    if not force and _DISCOVERED_GEMINI_MODELS_CACHE["models"] and (now_ts - _DISCOVERED_GEMINI_MODELS_CACHE["ts"] < 3600.0):
        return list(_DISCOVERED_GEMINI_MODELS_CACHE["models"])
    try:
        r = await client.get(f"https://generativelanguage.googleapis.com/v1beta/models?key={key}", timeout=10.0)
        if r.status_code == 200:
            raw_models = (r.json() or {}).get("models") or []
            bad_tokens = ("tts", "image", "embedding", "imagen", "veo", "lyria", "aqa", "robotics", "computer-use", "live", "gemma", "nano", "native-audio")
            cands = []
            for item in raw_models:
                if not isinstance(item, dict):
                    continue
                methods = item.get("supportedGenerationMethods") or []
                if "generateContent" not in methods:
                    continue
                full_name = str(item.get("name") or "")
                short_name = full_name.split("/")[-1].strip()
                sl = short_name.lower()
                if not sl.startswith("gemini-"):
                    continue
                if any(bt in sl for bt in bad_tokens):
                    continue
                cands.append(short_name)
            cands = sorted(list(dict.fromkeys(cands)), key=_model_priority_key)
            if cands:
                _DISCOVERED_GEMINI_MODELS_CACHE["models"] = cands[:6]
                _DISCOVERED_GEMINI_MODELS_CACHE["ts"] = now_ts
                print(f"[GenderAudit] Auto-discovered Gemini models: {cands[:6]}")
                return list(cands[:6])
    except Exception as exc:
        print(f"[GenderAudit] Model discovery error: {str(exc)[:120]}")
    return []


def _order_healthy_models(base_list: list[str]) -> list[str]:
    now_ts = time.time()
    ordered = []
    if _LAST_OK_GEMINI_MODEL:
        ordered.append(_LAST_OK_GEMINI_MODEL)
    for m_name in base_list:
        if m_name and m_name not in ordered:
            ordered.append(m_name)
    healthy = [m_name for m_name in ordered if _OVERLOADED_GEMINI_MODELS.get(m_name, 0.0) <= now_ts]
    if healthy:
        return healthy
    # All models are on cooldown -> try the one whose cooldown expires soonest (only 1-2 models)
    return sorted(ordered, key=lambda x: _OVERLOADED_GEMINI_MODELS.get(x, 0.0))[:2]


async def _post_gemini_once(client: httpx.AsyncClient, key: str, parts: list, model: str) -> tuple[int, str, str]:
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"
    gen_cfg: dict = {
        "temperature": 0.0,
        "responseMimeType": "application/json",
    }
    if "2.5" in model:
        gen_cfg["thinkingConfig"] = {"thinkingBudget": 0}
    payload = {
        "contents": [{"parts": parts}],
        "generationConfig": gen_cfg,
    }
    r = await client.post(url, json=payload)
    if r.status_code == 400 and "thinkingConfig" in gen_cfg:
        gen_cfg.pop("thinkingConfig", None)
        r = await client.post(url, json=payload)
    if r.status_code == 200:
        data = r.json()
        txt = _extract_gemini_text(data)
        if txt:
            return 200, txt, ""
        return 200, "", f"Empty text response: {str(data)[:160]}"
    err_txt = ""
    try:
        ej = r.json()
        err_txt = str((ej.get("error") or {}).get("message") or r.text)[:180]
    except Exception:
        err_txt = (r.text or "")[:180]
    return r.status_code, "", err_txt


async def call_gender_audit_gemini(
    parts: list,
    user_email: str = "",
    user_gemini_keys: Optional[list[str]] = None,
    model: str = "gemini-3.5-flash-lite",
) -> dict:
    global _LAST_OK_GEMINI_MODEL
    async with _get_gender_key_lock():
        admin_keys, cursor, status_map = _load_gender_gemini_pool()

    n = len(admin_keys)
    now_mmt = format_mmt_time(current_utc(), "%m-%d %I:%M %p")
    default_models = [
        "gemini-3.5-flash-lite",
        "gemini-3.8-flash",
        "gemini-3.5-flash",
        "gemini-2.5-flash",
    ]
    if model and model not in default_models:
        default_models.insert(0, model)

    last_err = "No Admin Gemini API Keys configured"
    all_overloaded = False

    if n > 0:
        async with httpx.AsyncClient(timeout=22.0) as client:
            discovered = await _discover_gemini_flash_models(client, admin_keys[cursor])
            base_models = list(dict.fromkeys((discovered or []) + default_models))[:6]
            models_to_try = _order_healthy_models(base_models)

            for step in range(n):
                idx = (cursor + step) % n
                key = admin_keys[idx]
                key_failed_code = 0
                key_failed_msg = ""
                key_saw_only_503 = True
                tried_rediscover = False

                m_idx = 0
                while m_idx < len(models_to_try):
                    m_name = models_to_try[m_idx]
                    m_idx += 1
                    try:
                        code, txt, emsg = await _post_gemini_once(client, key, parts, m_name)
                        if code == 200 and txt:
                            _LAST_OK_GEMINI_MODEL = m_name
                            _OVERLOADED_GEMINI_MODELS.pop(m_name, None)
                            async with _get_gender_key_lock():
                                status_map[str(idx)] = {"state": "ok", "at": now_mmt, "code": 200, "msg": m_name}
                                _save_gender_gemini_cursor_and_status(idx, status_map)
                            return {"ok": True, "text": txt, "source": "admin", "key_index": idx, "model": m_name}

                        key_failed_code = code
                        key_failed_msg = f"[{m_name}] HTTP {code}: {emsg}"
                        print(f"[GenderAudit AdminKey#{idx+1}/{n}] {key_failed_msg}")

                        if code in (500, 502, 503, 504):
                            # Model is overloaded on Google's side -> cooldown 3 mins & immediately try next model
                            _OVERLOADED_GEMINI_MODELS[m_name] = time.time() + 180.0
                            continue

                        key_saw_only_503 = False
                        if code == 404 and not tried_rediscover:
                            tried_rediscover = True
                            fresh = await _discover_gemini_flash_models(client, key, force=True)
                            for fm in _order_healthy_models(fresh):
                                if fm not in models_to_try:
                                    models_to_try.insert(m_idx, fm)
                        if code in (401, 403, 429):
                            break
                    except httpx.TimeoutException:
                        key_failed_code = 504
                        key_failed_msg = f"[{m_name}] Timeout (22s)"
                        print(f"[GenderAudit AdminKey#{idx+1}/{n}] {key_failed_msg}")
                        _OVERLOADED_GEMINI_MODELS[m_name] = time.time() + 120.0
                        continue
                    except Exception as exc:
                        key_saw_only_503 = False
                        key_failed_code = 0
                        key_failed_msg = f"[{m_name}] {type(exc).__name__}: {str(exc)[:140]}"
                        print(f"[GenderAudit AdminKey#{idx+1}/{n}] {key_failed_msg}")
                        break

                last_err = key_failed_msg
                if key_saw_only_503 and key_failed_code in (500, 502, 503, 504):
                    # Google models are globally overloaded; don't burn remaining keys or hang TTS
                    all_overloaded = True
                    async with _get_gender_key_lock():
                        status_map[str(idx)] = {"state": "busy", "at": now_mmt, "code": key_failed_code, "msg": key_failed_msg[:180]}
                        _save_gender_gemini_cursor_and_status(idx, status_map)
                    break

                next_idx = (idx + 1) % n
                async with _get_gender_key_lock():
                    status_map[str(idx)] = {
                        "state": "quota" if key_failed_code == 429 else "error",
                        "at": now_mmt,
                        "code": key_failed_code,
                        "msg": key_failed_msg[:180],
                    }
                    _save_gender_gemini_cursor_and_status(next_idx, status_map)

    if all_overloaded:
        return {"ok": False, "overloaded": True, "need_user_gemini_key": False, "error": last_err}

    clean_u_keys = list(dict.fromkeys(
        str(k).strip() for k in (user_gemini_keys or []) if isinstance(k, str) and str(k).strip()
    ))
    if not clean_u_keys and user_email:
        saved_docs = list(user_api_keys_col.find({"email": user_email.strip().lower()}).sort("last_used_at", -1).limit(5))
        clean_u_keys = [str(d.get("api_key", "")).strip() for d in saved_docs if d.get("api_key")]

    if clean_u_keys:
        async with httpx.AsyncClient(timeout=22.0) as client:
            u_models = await _discover_gemini_flash_models(client, clean_u_keys[0])
            u_try = _order_healthy_models(list(dict.fromkeys((u_models or []) + default_models))[:5])
            for uk in clean_u_keys:
                if user_email:
                    _spawn_bg(record_user_gemini_key(user_email, uk, source="gender_audit_fallback"))
                for m_name in u_try:
                    try:
                        code, txt, emsg = await _post_gemini_once(client, uk, parts, m_name)
                        if code == 200 and txt:
                            _LAST_OK_GEMINI_MODEL = m_name
                            return {"ok": True, "text": txt, "source": "user", "model": m_name}
                        last_err = f"[UserKey/{m_name}] HTTP {code}: {emsg}"
                        if code in (500, 502, 503, 504):
                            _OVERLOADED_GEMINI_MODELS[m_name] = time.time() + 180.0
                            continue
                        if code in (401, 403, 429):
                            break
                    except Exception as exc:
                        last_err = f"[UserKey/{m_name}] {str(exc)[:120]}"
                        break

    return {"ok": False, "need_user_gemini_key": True, "error": last_err}



@app.post("/api/login")
async def login(request: Request, data: dict = {}):
    credential = data.get("credential")
    email = None
    name = None
    picture = None

    if credential:
        id_info = None

        # နည်းလမ်း ၁: google-auth library ဖြင့် စစ်ဆေးခြင်း (Clock Skew 60s ခွင့်ပြုထားသည်)
        try:
            id_info = id_token.verify_oauth2_token(
                credential, 
                google_requests.Request(), 
                GOOGLE_CLIENT_ID,
                clock_skew_in_seconds=60
            )
        except Exception as e1:
            print(f"[google-auth warning]: {e1} -> Google tokeninfo API ဖြင့် အရန်စစ်ဆေးပါမည်")

        # နည်းလမ်း ၂: Library အဆင်မပြေပါက Google ၏ တရားဝင် tokeninfo API ဖြင့် တိုက်ရိုက် စစ်ဆေးခြင်း
        if not id_info:
            try:
                async with httpx.AsyncClient(timeout=15.0) as http_client:
                    t_resp = await http_client.get(
                        f"https://oauth2.googleapis.com/tokeninfo?id_token={credential}"
                    )
                    if t_resp.status_code == 200:
                        t_data = t_resp.json()
                        # Audience (Client ID) အမှန်တကယ် ကိုက်ညီမှု ရှိ/မရှိ စစ်ဆေးခြင်း
                        if t_data.get("aud") == GOOGLE_CLIENT_ID:
                            id_info = t_data
                        else:
                            print(f"[Google Auth Mismatch]: aud ({t_data.get('aud')}) != CLIENT_ID")
                    else:
                        print(f"[Google tokeninfo HTTP Error]: {t_resp.status_code} - {t_resp.text}")
            except Exception as e2:
                print(f"[tokeninfo network error]: {e2}")

        # စစ်ဆေးမှု နှစ်ခုစလုံး မအောင်မြင်မှသာ ပယ်ချမည်
        if not id_info:
            raise HTTPException(status_code=401, detail="တရားမဝင်သော Google Token ဖြစ်ပါသည်")

        email = id_info.get("email", "").strip().lower()
        name = id_info.get("name") or email.split("@")[0]
        picture = id_info.get("picture") or ""
    else:
        # User Profile Refresh ပြုလုပ်ချိန်တွင် Session Token စစ်ဆေးခြင်း
        try:
            email = get_request_email(request)
        except Exception:
            raise HTTPException(status_code=401, detail="Google Credential သို့မဟုတ် Valid Session Token လိုအပ်ပါသည်")

    user = users_col.find_one({"email": email})
    role = "admin" if email == ADMIN_EMAIL else "user"

    # Admin Panel မှ သတ်မှတ်ထားသော Welcome Bonus Credit ဆွဲယူခြင်း
    welcome_doc = settings_col.find_one({"key": "new_user_welcome_credits"})
    welcome_credits = int(welcome_doc.get("value", 1000)) if welcome_doc else 1000

    if not user:
        unique_code = generate_unique_invite_code()
        user = { 
            "email": email, 
            "name": name or email.split("@")[0], 
            "picture": picture or "", 
            "role": role, 
            "credits": welcome_credits if role != "admin" else 999999, 
            "credits_expire_at": None,
            "tts_count": 0,
            "invite_code": unique_code,
            "invited_by": None,
            "invite_count": 0,
            "weekly_invite_count": 0,
            "created_at": current_utc() 
        }
        users_col.insert_one(user)
    else:
        # အကောင့်ဖွင့်ပြီးသား User များတွင် Invite Code မရှိသေးပါက အလိုအလျောက် ထုတ်ပေးခြင်း
        if not user.get("invite_code"):
            code = generate_unique_invite_code()
            users_col.update_one({"_id": user["_id"]}, {"$set": {"invite_code": code}})
            user["invite_code"] = code

    if user.get("role") != "admin" and user.get("credits_expire_at"):
        exp_at = user["credits_expire_at"]
        if isinstance(exp_at, datetime):
            if exp_at.tzinfo is None:
                exp_at = exp_at.replace(tzinfo=timezone.utc)
            if exp_at <= current_utc():
                users_col.update_one({"email": email}, {"$set": {"credits": 0, "credits_expire_at": None}})
                user["credits"] = 0
                user["credits_expire_at"] = None

    all_settings = {doc["key"]: doc["value"] for doc in settings_col.find()}

    for t_key in ["tool_status_downloader", "tool_status_animator", "tool_status_recap", "tool_status_subtitle", "tool_status_tts", "tool_status_store"]:
        if t_key not in all_settings:
            all_settings[t_key] = "true"

    is_admin = (email == ADMIN_EMAIL or user.get("role") == "admin")
    if is_admin:
        client_settings = all_settings
    else:
        client_settings = {k: v for k, v in all_settings.items() if k not in SECRET_SETTINGS_KEYS}

    if "_id" in user: del user["_id"]
    # ယနေ့အတွက် အသုံးပြုပြီးသော Free မိနစ်များနှင့် လက်ကျန် Free မိနစ် တွက်ချက်ခြင်း
    today_str = current_utc().strftime("%Y-%m-%d")
    free_quota = int(all_settings.get("free_minutes_per_day", "0"))
    if user.get("free_mins_date") != today_str:
        free_mins_used = 0
    else:
        free_mins_used = int(user.get("free_mins_used", 0))
    free_mins_remaining = max(0, free_quota - free_mins_used)

    user["free_mins_used"] = free_mins_used
    user["free_mins_remaining"] = free_mins_remaining
    user["free_mins_date"] = today_str
    remaining_days = None
    if user.get("credits_expire_at") and isinstance(user["credits_expire_at"], datetime):
        exp_date = user["credits_expire_at"]
        if exp_date.tzinfo is None: exp_date = exp_date.replace(tzinfo=timezone.utc)
        diff = exp_date - current_utc()
        remaining_days = max(0, diff.days + 1)
        user["credits_expire_at"] = exp_date.strftime("%Y-%m-%d")
    # ၂၄ နာရီအတွင်း ကုဒ်ထည့်ခွင့် ရှိ/မရှိ စစ်ဆေးခြင်း
    c_time = user.get("created_at")
    if isinstance(c_time, datetime):
        if c_time.tzinfo is None: c_time = c_time.replace(tzinfo=timezone.utc)
        hours_elapsed = (current_utc() - c_time).total_seconds() / 3600.0
    else:
        hours_elapsed = 999.0

    can_claim_invite = (hours_elapsed <= 24.0) and (not user.get("invited_by"))
    user["can_claim_invite"] = can_claim_invite
    user["hours_left_to_claim"] = max(0, round(24.0 - hours_elapsed, 1))
    access_info = get_user_access_status(users_col.find_one({"email": email}), email)
    user.update({k: v for k, v in access_info.items() if k != "is_admin"})
    schedule_record_user_visit(email, "login")
    return { 
        **user, 
        "remaining_days": remaining_days,
        "settings": client_settings, 
        "token": _encode_session(email, user.get("role", "user")) 
    }

@app.post("/api/buy-credits")
async def buy_credits(
    email: str = Form(...),
    amount: int = Form(...),
    plan_type: str = Form("credits"),
    file: UploadFile = File(...)
):
    u_email = email.strip().lower()
    buy_amount = int(amount)
    clean_plan = (plan_type or "credits").strip().lower()

    proof = await save_upload(file, "payment-proofs/credits")
    proof_path = (MEDIA_ROOT / proof["key"]).resolve()

    plan_labels = {
        "credits": f"{buy_amount:,} Credits Package",
        "unlimited_1day": "⚡ 1 Day Unlimited Plan (24 Hours)",
        "unlimited_1month": "👑 1 Month Unlimited Plan (30 Days)",
        "unlimited_2month": "👑 2 Months Unlimited Plan (60 Days)",
        "unlimited_3month": "👑 3 Months Unlimited Plan (90 Days)",
    }
    plan_label = plan_labels.get(clean_plan, f"{buy_amount:,} Credits Package")
    plan_tier = "unlimited" if clean_plan.startswith("unlimited_") else "credits"
    plan_days = 0

    # Premium Plus & Custom Top-up Plans များကို DB မှ တိုက်စစ်မည်
    for s_key in ("premium_plus_plans", "custom_topup_plans"):
        s_doc = settings_col.find_one({"key": s_key})
        if s_doc and s_doc.get("value"):
            try:
                plist = json.loads(s_doc["value"])
                if isinstance(plist, list):
                    for p in plist:
                        if str(p.get("id", "")).strip().lower() == clean_plan:
                            plan_label = str(p.get("name") or clean_plan)
                            plan_tier = str(p.get("tier") or ("premium_plus" if s_key == "premium_plus_plans" else "credits")).strip().lower()
                            plan_days = int(p.get("days", 0) or 0)
                            break
            except Exception:
                pass

    tx_type = "premium_plus_plan" if plan_tier == "premium_plus" else ("unlimited_plan" if plan_tier == "unlimited" else ("premium_plan" if plan_tier == "premium" else "credit_topup"))

    transactions_col.insert_one({
        "type": tx_type,
        "plan_type": clean_plan,
        "plan_tier": plan_tier,
        "plan_days": plan_days,
        "plan_label": plan_label,
        "email": u_email,
        "amount": buy_amount,
        "status": "pending",
        "proof": proof["key"],
        "created_at": current_utc()
    })

    create_notification(
        u_email,
        "ငွေလွှဲပြေစာ လက်ခံရရှိပါသည်",
        f"MINGALA မှ {plan_label} ဝယ်ယူမှုအတွက် ကျေးဇူးတင်ရှိပါသည်။ Admin မှ အမြန်ဆုံး အတည်ပြုပေးပါမည်ခင်ဗျာ။"
    )

    caption = (
        f"💳 <b>[New Order: {plan_label}]</b>\n\n"
        f"👤 <b>User Email:</b> <code>{u_email}</code>\n"
        f"💰 <b>Amount:</b> <b>{buy_amount:,} MMK</b>\n"
        f"🕒 <b>Time:</b> {format_mmt_time(current_utc())}\n"
        f"📌 <i>Admin Dashboard > Approvals တွင် အတည်ပြုပေးပါ။</i>"
    )
    await send_telegram_notification(caption, photo_path=proof_path)

    return {
        "status": "success",
        "message": "ငွေလွှဲပြေစာ ပေးပို့ပြီးပါပြီ။ Admin မှ အတည်ပြုပေးသည်အထိ ခေတ္တစောင့်ဆိုင်းပေးပါခင်ဗျာ။"
    }


@app.get("/api/credit-history")
async def get_credit_history(request: Request):
    email = get_request_email(request)
    txs = list(transactions_col.find({"email": email}).sort("created_at", DESCENDING))
    return {
        "transactions": [{
            "id": str(d["_id"]),
            "amount": d.get("amount", 0),
            "status": d.get("status", "pending"),
            "created_at": d.get("created_at").isoformat() if d.get("created_at") else ""
        } for d in txs]
    }

@app.get("/api/notifications")
async def get_notifications(request: Request):
    email = get_request_email(request)
    notifs = list(notifications_col.find({"email": email}).sort("created_at", DESCENDING).limit(30))
    unread_count = notifications_col.count_documents({"email": email, "is_read": False})
    return {
        "notifications": [{
            "id": str(n["_id"]),
            "title": n.get("title", ""),
            "body": n.get("body", ""),
            "is_read": n.get("is_read", False),
            "created_at": format_mmt_time(n.get("created_at"), "%Y-%m-%d %I:%M %p")
        } for n in notifs],
        "unread_count": unread_count
    }

@app.post("/api/notifications/mark-read")
async def mark_notifications_read(request: Request):
    email = get_request_email(request)
    notifications_col.update_many({"email": email, "is_read": False}, {"$set": {"is_read": True}})
    return {"status": "success"}

def calculate_video_cost(email: str, dur_sec: float, is_voice_clone: bool = False, key_mode: str = "server") -> tuple[int, bool, int]:
    u_doc = users_col.find_one({"email": email})
    if get_user_access_status(u_doc, email)["is_unlimited"]:
        return 0, True, 0
    full_mins = int(dur_sec // 60)
    rem_sec = dur_sec % 60
    # ၃၀ စက္ကန့် စည်းမျဉ်းအတိုင်း မိနစ် အတိုး/အလျော့ တွက်ချက်ခြင်း
    dur_mins = max(1, full_mins + 1 if rem_sec > 30 else full_mins)

    if is_voice_clone:
        rate_setting = settings_col.find_one({"key": "voice_clone_recap_rate_per_min"})
        base_rate = int(rate_setting.get("value", "80")) if rate_setting else 80
        cost = dur_mins * base_rate
        return cost, False, 0

    if key_mode == "own":
        rate_setting = settings_col.find_one({"key": "own_key_rate_per_min"})
        base_rate = int(rate_setting.get("value", "20")) if rate_setting else 20
        disc_setting = settings_col.find_one({"key": "own_key_discount_enabled"})
        disc_enabled = (disc_setting.get("value", "true") == "true") if disc_setting else True
        first_two_setting = settings_col.find_one({"key": "own_key_first_two_rate"})
        first_two_rate = int(first_two_setting.get("value", "15")) if first_two_setting else 15
    else:
        rate_setting = settings_col.find_one({"key": "server_key_rate_per_min"}) or settings_col.find_one({"key": "deduction_rate_per_min"})
        base_rate = int(rate_setting.get("value", "50")) if rate_setting else 50
        disc_setting = settings_col.find_one({"key": "server_key_discount_enabled"})
        disc_enabled = (disc_setting.get("value", "true") == "true") if disc_setting else True
        first_two_setting = settings_col.find_one({"key": "server_key_first_two_rate"}) or settings_col.find_one({"key": "first_two_min_rate"})
        first_two_rate = int(first_two_setting.get("value", "30")) if first_two_setting else 30

    # User ၏ ယနေ့ အသုံးပြုထားသော Free မိနစ်များကို စစ်ဆေးခြင်း
    today_str = current_utc().strftime("%Y-%m-%d")
    user = users_col.find_one({"email": email}) or {}
    
    free_setting = settings_col.find_one({"key": "free_minutes_per_day"})
    daily_quota = int(free_setting.get("value", "0")) if free_setting else 0

    used_today = int(user.get("free_mins_used", 0)) if user.get("free_mins_date") == today_str else 0
    available_free = max(0, daily_quota - used_today)

    # ဤဗီဒီယိုအတွက် အသုံးပြုခွင့်ရမည့် Free မိနစ်
    free_to_use = min(dur_mins, available_free)
    chargeable_mins = dur_mins - free_to_use

    # ၁။ Free မိနစ် အပြည့်အဝ ရရှိပါက (လုံးဝ အခမဲ့)
    if free_to_use > 0 and chargeable_mins == 0:
        return 0, True, free_to_use

    # ၂။ Free မိနစ်အချို့ရပြီး ကျန်မိနစ်များ ကျန်ရှိပါက (ပိုသောမိနစ်ကို လျှော့ဈေးမပါဘဲ ပုံမှန် Base Rate ဖြင့် ဖြတ်မည်)
    if free_to_use > 0 and chargeable_mins > 0:
        cost = chargeable_mins * base_rate
        return cost, False, free_to_use

    # ၃။ Free မိနစ် လုံးဝမရတော့ပါက (သို့မဟုတ် ပိတ်ထားပါက) ပထမ ၂ မိနစ် လျှော့ဈေးဖြင့် တွက်မည်
    if disc_enabled and first_two_rate > 0:
        if chargeable_mins <= 2:
            cost = first_two_rate
        else:
            cost = first_two_rate + ((chargeable_mins - 2) * base_rate)
    else:
        cost = chargeable_mins * base_rate

    return cost, False, 0

@app.post("/api/video/pre-deduct")
async def pre_deduct_video_cost(request: Request, data: dict):
    email = get_request_email(request)
    dur_sec = float(data.get("duration", 60))
    is_clone = bool(data.get("is_voice_clone", False))
    key_mode = str(data.get("key_mode", "server")).strip().lower()
    
    cost, is_free, free_consumed = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode=key_mode)

    user = users_col.find_one({"email": email})
    if email != ADMIN_EMAIL and not is_free:
        if not user or user.get("credits", 0) < cost:
            raise HTTPException(
                status_code=402, 
                detail=f"Credit မလုံလောက်ပါ။ ဗီဒီယိုအတွက် {cost} Credits လိုအပ်ပါသည်။"
            )
        users_col.update_one({"email": email}, {"$inc": {"credits": -cost}})

    # အသုံးပြုလိုက်သော Free မိနစ်ကို ယနေ့စာရင်းတွင် တိုးမြှင့်မှတ်သားခြင်း
    if free_consumed > 0 and email != ADMIN_EMAIL:
        today_str = current_utc().strftime("%Y-%m-%d")
        if user.get("free_mins_date") == today_str:
            users_col.update_one({"email": email}, {"$inc": {"free_mins_used": free_consumed}})
        else:
            users_col.update_one({"email": email}, {"$set": {"free_mins_date": today_str, "free_mins_used": free_consumed}})

    return {
        "status": "success", 
        "deducted": cost if email != ADMIN_EMAIL else 0, 
        "is_free": is_free, 
        "free_consumed": free_consumed
    }

@app.post("/api/video/adjust-fallback-rate")
async def adjust_fallback_rate(request: Request, data: dict):
    email = get_request_email(request)
    dur_sec = float(data.get("duration", 60))
    is_clone = bool(data.get("is_voice_clone", False))

    server_cost, _, _ = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode="server")
    own_cost, _, _ = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode="own")

    refund_diff = max(0, server_cost - own_cost)
    if email != ADMIN_EMAIL and refund_diff > 0:
        users_col.update_one({"email": email}, {"$inc": {"credits": refund_diff}})
    return {"status": "success", "refunded": refund_diff, "actual_cost": own_cost}

@app.post("/api/video/refund-failed-pre-deduct")
async def refund_failed_pre_deduct(request: Request, data: dict):
    email = get_request_email(request)
    dur_sec = float(data.get("duration", 60))
    is_clone = bool(data.get("is_voice_clone", False))
    key_mode = str(data.get("key_mode", "server")).strip().lower()

    cost, is_free, free_consumed = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode=key_mode)
    
    if email != ADMIN_EMAIL:
        if cost > 0 and not is_free:
            users_col.update_one({"email": email}, {"$inc": {"credits": cost}})
        # ဗီဒီယို ပျက်စီးသွားပါက Free မိနစ်ကိုလည်း ပြန်အမ်းပေးခြင်း
        if free_consumed > 0:
            today_str = current_utc().strftime("%Y-%m-%d")
            user = users_col.find_one({"email": email})
            if user and user.get("free_mins_date") == today_str:
                users_col.update_one({"email": email}, {"$inc": {"free_mins_used": -free_consumed}})

    return {"status": "success", "refunded": cost}

@app.post("/api/video/save-client-rendered")
async def save_client_rendered(
    request: Request, 
    file: UploadFile = File(...), 
    duration: str = Form("60"), 
    tool: str = Form("recap"),
    key_mode: str = Form("server")
):
    email = get_request_email(request)
    dur_sec = float(duration)
    cost, is_free, _ = calculate_video_cost(email, dur_sec, key_mode=key_mode)

    upload_res = await save_upload(file, "rendered_videos")
    final_key = upload_res["key"]

    video_doc = {
        "email": email,
        "title": f"{'Recap' if tool=='recap' else 'Subtitle'} Video ({datetime.now().strftime('%d/%m %H:%M')})",
        "tool": tool,
        "duration": duration,
        "key_mode": key_mode,
        "cost": cost if email != ADMIN_EMAIL else 0,
        "status": "completed",
        "downloaded": False,
        "direct_url": None,
        "pixeldrain_id": None,
        "pixeldrain_key": None,
        "media_key": final_key,
        "content_type": "video/mp4",
        "created_at": current_utc(),
        "expires_at": current_utc() + timedelta(hours= 24)
    }
    inserted = video_history_col.insert_one(video_doc)
    video_id_str = str(inserted.inserted_id)

    return {"status": "success", "result_url": f"/media/{final_key}", "video_id": video_id_str, "media_key": final_key}

@app.post("/api/video/consume-download")
async def consume_download(request: Request, data: dict):
    email = get_request_email(request)
    media_key = data.get("media_key")
    video_id = data.get("video_id")

    query = {"_id": ObjectId(video_id)} if video_id else {"media_key": media_key}
    video = video_history_col.find_one(query)
    if not video:
        raise HTTPException(status_code=404, detail="ဗီဒီယို ရှာမတွေ့ပါ")

    video_history_col.update_one({"_id": video["_id"]}, {"$set": {"downloaded": True}})
    return {"status": "success"}

@app.get("/api/video/stream/{video_id}")
async def stream_pixeldrain_video(video_id: str, request: Request):
    """Render Bandwidth = 0 ဖြစ်စေရန် Pixeldrain CDN သို့ တိုက်ရိုက် လွှဲပြောင်းပေးခြင်း"""
    email = get_request_email(request)
    try:
        # 🔒 အခြားသူများ လင့်ခ်ရရုံဖြင့် ဝင်ကြည့်မရအောင် Login Email နှင့် ဗီဒီယိုပိုင်ရှင် ကိုက်ညီမှု စစ်ဆေးခြင်း
        v_doc = video_history_col.find_one({"_id": ObjectId(video_id), "email": email})
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid Video ID")

    if not v_doc:
        raise HTTPException(status_code=404, detail="ဗီဒီယို ရှာမတွေ့ပါ သို့မဟုတ် ကြည့်ရှုခွင့်မရှိပါ")

    # ၄၈ နာရီကျော်သွားပါက ကြည့်ရှုခွင့် ပိတ်ပင်ခြင်း
    now = current_utc()
    exp_at = v_doc.get("expires_at")
    if exp_at:
        if exp_at.tzinfo is None: exp_at = exp_at.replace(tzinfo=timezone.utc)
        if exp_at <= now or v_doc.get("status") == "expired":
            raise HTTPException(status_code=410, detail="၄၈ နာရီပြည့်သဖြင့် ဖိုင်သက်တမ်း ကုန်ဆုံးသွားပါပြီ")

    pd_url = v_doc.get("direct_url")
    if pd_url:
        return RedirectResponse(url=pd_url)

    if v_doc.get("media_key"):
        return RedirectResponse(url=f"/media/{v_doc['media_key']}")
    raise HTTPException(status_code=404, detail="ဗီဒီယိုဖိုင် မရှိတော့ပါ")

@app.get("/api/history/videos")
async def get_video_history(request: Request):
    email = get_request_email(request)
    now = current_utc()
    docs = list(video_history_col.find({"email": email}).sort("created_at", DESCENDING))
    
    items = []
    for d in docs:
        exp_at = d.get("expires_at")
        is_expired = False
        if exp_at:
            if exp_at.tzinfo is None: exp_at = exp_at.replace(tzinfo=timezone.utc)
            if exp_at <= now or d.get("status") == "expired":
                is_expired = True

        items.append({
            "id": str(d["_id"]),
            "title": d.get("title", "Video"),
            "tool": d.get("tool"),
            "url": None if is_expired else f"/api/video/stream/{str(d['_id'])}",
            "status": "expired" if is_expired else "completed",
            "expires_at": d.get("expires_at").strftime("%Y-%m-%d %H:%M") if d.get("expires_at") else "",
            "created_at": d.get("created_at").isoformat() if d.get("created_at") else ""
        })
        
    return {"items": items}

@app.get("/api/products")
async def get_products():
    prods = list(products_col.find().sort("created_at", DESCENDING))
    safe_products = []
    
    for p in prods:
        safe_variants = []
        for v in p.get("variants", []):
            safe_variants.append({
                "name": v.get("name", "Standard"),
                "price_mmk": float(v.get("price_mmk", 0)),
                "price_credits": int(v.get("price_credits", 0)),
                "requires_game_id": bool(v.get("requires_game_id", False)),
                "requires_server_id": bool(v.get("requires_server_id", False))
            })
            
        img_url = p.get("image_url", "")
        if not img_url and p.get("image_key"):
            img_url = f"/media/{p['image_key']}"
        elif not img_url and p.get("image_urls"):
            img_url = p.get("image_urls")[0]

        img_urls = p.get("image_urls", [])
        if not img_urls and p.get("image_keys"):
            img_urls = [f"/media/{k}" for k in p.get("image_keys")]

        safe_products.append({
            "id": str(p["_id"]),
            "name": p.get("name", ""),
            "category": p.get("category", ""),
            "description": p.get("description", ""),
            "image_url": img_url,
            "image_urls": img_urls,
            "variants": safe_variants,
            "payment_accounts": p.get("payment_accounts", [])
        })

    return {"products": safe_products}

@app.post("/api/store/order")
async def submit_store_order(
    request: Request,
    product_name: str = Form(...),
    variant_name: str = Form(...),
    price_mmk: int = Form(...),
    user_email: str = Form(...),
    payment_provider: str = Form("KBZPay"),
    game_account_id: Optional[str] = Form(None),
    game_server_id: Optional[str] = Form(None),
    file: UploadFile = File(...)
):
    user = get_request_email(request)
    proof = await save_upload(file, "store_proofs")
    proof_path = (MEDIA_ROOT / proof["key"]).resolve()
    
    order_doc = {
        "user_email": user_email.strip().lower(),
        "product_name": product_name,
        "variant_name": variant_name,
        "price_mmk": price_mmk,
        "payment_provider": payment_provider,
        "game_account_id": game_account_id,
        "game_server_id": game_server_id,
        "proof_url": f"/media/{proof['key']}",
        "status": "pending",
        "created_at": current_utc()
    }
    inserted = orders_col.insert_one(order_doc)

    caption = (
        f"🛒 <b>[New Store Order Received]</b>\n\n"
        f"👤 <b>User:</b> {user_email}\n"
        f"📦 <b>Item:</b> {product_name} ({variant_name})\n"
        f"💰 <b>Price:</b> {price_mmk:,} MMK\n"
        f"💳 <b>Payment:</b> {payment_provider}\n"
    )
    if game_account_id:
        caption += f"🎮 <b>Game ID:</b> <code>{game_account_id}</code>\n"
    if game_server_id:
        caption += f"🌐 <b>Server ID:</b> <code>{game_server_id}</code>\n"
    caption += f"🕒 <b>Time:</b> {current_utc().strftime('%Y-%m-%d %H:%M:%S UTC')}"

    await send_telegram_notification(caption, photo_path=proof_path)

    create_notification(
        user_email,
        "အော်ဒါတင်ခြင်း အောင်မြင်ပါသည်",
        f"သင်ဝယ်ယူထားသော {product_name} ({variant_name}) အတွက် ငွေလွှဲပြေစာ လက်ခံရရှိပါပြီခင်ဗျာ။ Admin မှ စစ်ဆေးပြီး ပစ္စည်းအမြန်ဆုံး ဖြည့်သွင်းပေးပါမည်။"
    )
    return {"status": "success", "order_id": str(inserted.inserted_id)}

@app.get("/api/admin/stats")
async def admin_get_stats(request: Request):
    require_admin(request)
    now = current_utc()
    total_users = users_col.count_documents({})
    
    start_of_month = datetime(now.year, now.month, 1, tzinfo=timezone.utc)
    start_of_year = datetime(now.year, 1, 1, tzinfo=timezone.utc)
    
    monthly_txs = list(transactions_col.find({"status": "approved", "created_at": {"$gte": start_of_month}}))
    monthly_profit = sum(int(t.get("amount", 0)) for t in monthly_txs)
    
    yearly_txs = list(transactions_col.find({"status": "approved", "created_at": {"$gte": start_of_year}}))
    yearly_profit = sum(int(t.get("amount", 0)) for t in yearly_txs)
    
    return {
        "total_users": total_users,
        "monthly_profit": monthly_profit,
        "yearly_profit": yearly_profit
    }

@app.get("/api/admin/badges")
async def admin_get_badges(request: Request):
    require_admin(request)
    pending_approvals = transactions_col.count_documents({"status": "pending"})
    unread_messages = messages_col.count_documents({"recipient_email": ADMIN_EMAIL, "is_read": False})
    pending_orders = orders_col.count_documents({"status": "pending"})
    return {
        "pending_approvals": pending_approvals,
        "unread_messages": unread_messages,
        "pending_orders": pending_orders,
        "total_alerts": pending_approvals + unread_messages + pending_orders
    }

@app.get("/api/admin/orders")
async def admin_get_orders(request: Request):
    require_admin(request)
    orders = list(orders_col.find().sort("created_at", DESCENDING))
    return {
        "orders": [{
            "id": str(o["_id"]),
            "user_email": o.get("user_email"),
            "product_name": o.get("product_name"),
            "variant_name": o.get("variant_name"),
            "price_mmk": o.get("price_mmk", 0),
            "payment_provider": o.get("payment_provider"),
            "game_account_id": o.get("game_account_id"),
            "game_server_id": o.get("game_server_id"),
            "proof_url": o.get("proof_url"),
            "status": o.get("status", "pending"),
            "created_at": o.get("created_at").strftime("%Y-%m-%d %H:%M") if o.get("created_at") else ""
        } for o in orders]
    }

@app.post("/api/admin/orders/deliver")
async def admin_deliver_order(
    request: Request,
    order_id: str = Form(...),
    message: str = Form(...),
    file: Optional[UploadFile] = File(None)
):
    require_admin(request)
    order = orders_col.find_one({"_id": ObjectId(order_id)})
    if not order:
        raise HTTPException(status_code=404, detail="Order ရှာမတွေ့ပါ")

    user_email = order["user_email"]
    attachment = None
    if file:
        att = await save_upload(file, "chat_attachments")
        attachment = {"url": f"/media/{att['key']}", "type": att["content_type"], "name": att["name"]}

    doc = {
        "sender_email": ADMIN_EMAIL,
        "recipient_email": user_email,
        "participants": sorted([ADMIN_EMAIL, user_email]),
        "body": f"🎁 [Order Delivered: {order.get('product_name')} - {order.get('variant_name')}]\n\n{message.strip()}",
        "attachment": attachment,
        "created_at": current_utc(),
        "is_read": False
    }
    messages_col.insert_one(doc)
    orders_col.update_one({"_id": ObjectId(order_id)}, {"$set": {"status": "completed"}})
    
    create_notification(
        user_email,
        "ပစ္စည်းပို့ဆောင်ပြီးပါပြီ",
        f"သင်ဝယ်ယူထားသော {order.get('product_name')} အတွက် ပစ္စည်းပို့ဆောင်မှု ရောက်ရှိပါပြီ။ Support Chat တွင် ဝင်ရောက်စစ်ဆေးနိုင်ပါပြီခင်ဗျာ။"
    )
    return {"status": "success"}

@app.get("/api/admin/users")
async def admin_get_users(request: Request):
    require_admin(request)
    all_users = list(users_col.find().sort("created_at", DESCENDING))
    res = []
    for u in all_users:
        u_email = u.get("email", "").strip().lower()
        
        total_vids = video_history_col.count_documents({"email": u_email})
        success_vids = video_history_col.count_documents({"email": u_email, "status": {"$in": ["completed", "expired"]}})
        failed_vids = video_history_col.count_documents({"email": u_email, "status": "failed"})
        
        approved_txs = list(transactions_col.find({"email": u_email, "status": "approved"}))
        total_spent_mmk = sum(int(t.get("amount", 0)) for t in approved_txs)
        
        store_orders_count = orders_col.count_documents({"user_email": u_email})
        tts_count = u.get("tts_count", 0)

        rem_days = None
        exp_date_str = ""
        if u.get("credits_expire_at") and isinstance(u["credits_expire_at"], datetime):
            exp_date = u["credits_expire_at"]
            if exp_date.tzinfo is None: exp_date = exp_date.replace(tzinfo=timezone.utc)
            diff = exp_date - current_utc()
            rem_days = max(0, diff.days + 1)
            exp_date_str = exp_date.strftime("%Y-%m-%d")

        acc_u = get_user_access_status(u, u_email)
        la_dt = u.get("last_active_at")
        is_act_now = False
        la_mmt = ""
        if isinstance(la_dt, datetime):
            if la_dt.tzinfo is None:
                la_dt = la_dt.replace(tzinfo=timezone.utc)
            is_act_now = (current_utc() - la_dt).total_seconds() <= 300
            la_mmt = format_mmt_time(la_dt, "%Y-%m-%d %I:%M %p")
        res.append({
            "email": u_email,
            "name": u.get("name", u_email.split("@")[0]),
            "role": u.get("role", "user"),
            "credits": u.get("credits", 0),
            "credits_expire_at": exp_date_str,
            "remaining_days": rem_days,
            "is_premium": acc_u["is_premium"],
            "manual_premium": acc_u["manual_premium"],
            "manual_premium_permanent": acc_u["manual_premium_permanent"],
            "premium_until": acc_u["premium_until"],
            "premium_remaining_text": acc_u["premium_remaining_text"],
            "is_premium_plus": acc_u["is_premium_plus"],
            "manual_premium_plus": acc_u["manual_premium_plus"],
            "manual_premium_plus_permanent": acc_u["manual_premium_plus_permanent"],
            "premium_plus_until": acc_u["premium_plus_until"],
            "premium_plus_remaining_text": acc_u["premium_plus_remaining_text"],
            "unlimited_remaining_text": acc_u["unlimited_remaining_text"],
            "is_active_now": is_act_now,
            "last_active_mmt": la_mmt,
            "total_spent_mmk": total_spent_mmk,
            "total_videos": total_vids,
            "success_videos": success_vids,
            "failed_videos": failed_vids,
            "tts_count": tts_count,
            "store_orders_count": store_orders_count,
            "joined_date": u.get("created_at").strftime("%Y-%m-%d %H:%M") if u.get("created_at") else "N/A"
        })
    return {"users": res}

@app.get("/api/admin/chats")
async def admin_get_all_chats(request: Request):
    require_admin(request)
    distinct_senders = messages_col.distinct("sender_email")
    chat_users = [e for e in distinct_senders if e and e != ADMIN_EMAIL]
    
    threads = []
    for u_email in chat_users:
        last_msg = messages_col.find_one(
            {"participants": u_email},
            sort=[("created_at", DESCENDING)]
        )
        threads.append({
            "user_email": u_email,
            "last_message": last_msg.get("body", "") if last_msg else "",
            "last_time": last_msg.get("created_at").strftime("%Y-%m-%d %H:%M") if last_msg and last_msg.get("created_at") else ""
        })
    return {"threads": threads}

@app.get("/api/admin/user-details/{user_email}")
async def admin_get_user_details(request: Request, user_email: str):
    require_admin(request)
    target_email = user_email.strip().lower()
    user = users_col.find_one({"email": target_email})
    if not user:
        raise HTTPException(status_code=404, detail="User ရှာမတွေ့ပါ")
    
    videos = list(video_history_col.find({"email": target_email}).sort("created_at", DESCENDING))
    transactions = list(transactions_col.find({"email": target_email}).sort("created_at", DESCENDING))
    orders = list(orders_col.find({"user_email": target_email}).sort("created_at", DESCENDING))
    
    return {
        "user": {
            "email": user.get("email"),
            "name": user.get("name"),
            "credits": user.get("credits", 0),
            "credits_expire_at": user.get("credits_expire_at").strftime("%Y-%m-%d") if user.get("credits_expire_at") else None,
            "role": user.get("role", "user"),
            "tts_count": user.get("tts_count", 0),
            "joined_date": user.get("created_at").strftime("%Y-%m-%d %H:%M") if user.get("created_at") else "N/A"
        },
        "videos": [{
            "id": str(v["_id"]),
            "title": v.get("title", "Video"),
            "tool": v.get("tool"),
            "status": v.get("status", "completed"),
            "cost": v.get("cost", 0),
            "created_at": v.get("created_at").strftime("%Y-%m-%d %H:%M") if v.get("created_at") else ""
        } for v in videos],
        "transactions": [{
            "id": str(t["_id"]),
            "amount": t.get("amount", 0),
            "status": t.get("status", "pending"),
            "created_at": t.get("created_at").strftime("%Y-%m-%d %H:%M") if t.get("created_at") else ""
        } for t in transactions],
        "orders": [{
            "id": str(o["_id"]),
            "product_name": o.get("product_name"),
            "variant_name": o.get("variant_name"),
            "price_mmk": o.get("price_mmk", 0),
            "status": o.get("status", "pending"),
            "created_at": o.get("created_at").strftime("%Y-%m-%d %H:%M") if o.get("created_at") else ""
        } for o in orders]
    }

@app.post("/api/admin/settings")
async def update_settings(request: Request, data: dict):
    require_admin(request)
    for key, value in data.items():
        settings_col.update_one({"key": key}, {"$set": {"value": str(value)}}, upsert=True)
    return {"status": "success"}
@app.get("/api/public-settings")
async def get_public_settings():
    try:
        all_settings = {doc["key"]: doc["value"] for doc in settings_col.find()}
        for t_key in ["tool_status_downloader", "tool_status_animator", "tool_status_recap", "tool_status_subtitle", "tool_status_tts", "tool_status_store"]:
            if t_key not in all_settings:
                all_settings[t_key] = "true"
        # API Keys များ User ထံ မပေါက်ကြားစေရန် ဖယ်ထုတ်ပြီး ပြန်ပေးခြင်း
        client_settings = {k: v for k, v in all_settings.items() if k not in SECRET_SETTINGS_KEYS}
        return {"status": "success", "settings": client_settings}
    except Exception as e:
        return {"status": "error", "settings": {}}

@app.get("/api/admin/revenue-analytics")
async def get_revenue_analytics(
    request: Request,
    period: str = "monthly",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None
):
    require_admin(request)
    now = current_utc()
    date_filter = {}

    if period == "monthly":
        date_filter = {"$gte": datetime(now.year, now.month, 1, tzinfo=timezone.utc)}
    elif period == "yearly":
        date_filter = {"$gte": datetime(now.year, 1, 1, tzinfo=timezone.utc)}
    elif period == "custom" and start_date and end_date:
        try:
            s = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            e = datetime.strptime(f"{end_date} 23:59:59", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            date_filter = {"$gte": s, "$lte": e}
        except Exception:
            pass

    tx_query = {"status": "approved"}
    order_query = {"status": {"$in": ["completed", "delivered"]}}
    video_query = {}

    if date_filter and period != "lifetime":
        tx_query["created_at"] = date_filter
        order_query["created_at"] = date_filter
        video_query["created_at"] = date_filter

    tx_list = list(transactions_col.find(tx_query))
    order_list = list(orders_col.find(order_query))
    video_list = list(video_history_col.find(video_query))

    prod_docs = list(products_col.find({}))
    cost_map = {}
    for p in prod_docs:
        for v in p.get("variants", []):
            cost_map[f"{p.get('name')}_{v.get('name')}"] = float(v.get("cost_price_mmk", 0))

    services_summary = {
        "topup": {"name": "Credit Topup Packages", "revenue": 0, "profit": 0, "count": 0},
        "store": {"name": "Digital Store & Games", "revenue": 0, "profit": 0, "count": 0},
        "recap": {"name": "Movie Recap Tool", "credits_consumed": 0, "count": 0},
        "subtitle": {"name": "AI Subtitle Burn-in", "credits_consumed": 0, "count": 0}
    }

    user_sales = {}
    total_credit_revenue = 0
    total_store_revenue = 0
    total_store_cost = 0

    for t in tx_list:
        u_email = t.get("email", "Unknown")
        amt = float(t.get("amount", 0))
        total_credit_revenue += amt
        services_summary["topup"]["revenue"] += amt
        services_summary["topup"]["profit"] += amt
        services_summary["topup"]["count"] += 1

        user_sales.setdefault(u_email, {"revenue": 0, "profit": 0, "topup_count": 0, "orders_count": 0, "items": []})
        user_sales[u_email]["revenue"] += amt
        user_sales[u_email]["profit"] += amt
        user_sales[u_email]["topup_count"] += 1
        
        c_at = t.get("created_at")
        date_str = c_at.strftime("%Y-%m-%d %H:%M") if isinstance(c_at, datetime) else str(c_at or "-")
        user_sales[u_email]["items"].append({
            "service": "Credit Topup",
            "item_name": f"{amt:,.0f} MMK Package",
            "cost_price": 0,
            "sale_price": amt,
            "profit": amt,
            "date": date_str
        })

    for o in order_list:
        u_email = o.get("user_email", "Unknown")
        sale = float(o.get("price_mmk", 0))
        cost = cost_map.get(f"{o.get('product_name')}_{o.get('variant_name')}", 0)
        profit = sale - cost
        total_store_revenue += sale
        total_store_cost += cost

        services_summary["store"]["revenue"] += sale
        services_summary["store"]["profit"] += profit
        services_summary["store"]["count"] += 1

        user_sales.setdefault(u_email, {"revenue": 0, "profit": 0, "topup_count": 0, "orders_count": 0, "items": []})
        user_sales[u_email]["revenue"] += sale
        user_sales[u_email]["profit"] += profit
        user_sales[u_email]["orders_count"] += 1
        
        c_at = o.get("created_at")
        date_str = c_at.strftime("%Y-%m-%d %H:%M") if isinstance(c_at, datetime) else str(c_at or "-")
        user_sales[u_email]["items"].append({
            "service": "Store Product",
            "item_name": f"{o.get('product_name')} ({o.get('variant_name')})",
            "cost_price": cost,
            "sale_price": sale,
            "profit": profit,
            "date": date_str
        })

    for v in video_list:
        tool = v.get("tool", "recap")
        cost_cr = float(v.get("cost", 0))
        if tool == "subtitle":
            services_summary["subtitle"]["count"] += 1
            services_summary["subtitle"]["credits_consumed"] += cost_cr
        else:
            services_summary["recap"]["count"] += 1
            services_summary["recap"]["credits_consumed"] += cost_cr

    real_total_users = users_col.count_documents({})
    real_total_videos = video_history_col.count_documents({})

    total_revenue = total_credit_revenue + total_store_revenue
    total_profit = total_credit_revenue + (total_store_revenue - total_store_cost)

    return {
        "summary": {
            "total_revenue": total_revenue,
            "total_profit": total_profit,
            "total_users": real_total_users,
            "total_videos": real_total_videos
        },
        "services": services_summary,
        "users_breakdown": [
            {"email": k, **v} for k, v in sorted(user_sales.items(), key=lambda x: x[1]["revenue"], reverse=True)
        ]
    }

@app.get("/api/admin/transactions")
async def get_transactions(request: Request):
    require_admin(request)
    return {
        "transactions": [{
            "plan_type": d.get("plan_type", "credits"),
            "plan_label": d.get("plan_label", f"{d.get('amount', 0):,} Credits"),
            "id": str(d["_id"]), 
            "email": d.get("email", ""), 
            "amount": d.get("amount", 0), 
            "status": d.get("status", "pending"), 
            "proof": f"/media/{d.get('proof')}" if d.get('proof') else ""
        } for d in transactions_col.find({"status": "pending"}).sort("_id", DESCENDING)]
    }

@app.post("/api/admin/approve")
async def approve_transaction(request: Request, data: dict):
    require_admin(request)
    tx_id = data.get('id')
    valid_days = int(data.get('valid_days', 30))

    tx = transactions_col.find_one_and_update(
        {"_id": ObjectId(tx_id)},
        {"$set": {"status": "approved"}},
        return_document=ReturnDocument.AFTER
    )
    if tx:
        user_email = tx.get("email", "")
        amount = int(tx.get("amount", 0))
        plan_type = (tx.get("plan_type") or "credits").strip().lower()
        plan_tier = (tx.get("plan_tier") or "").strip().lower()
        plan_days = int(tx.get("plan_days", 0) or 0)

        if not plan_tier:
            if plan_type.startswith("pplus_"):
                plan_tier = "premium_plus"
            elif plan_type.startswith("unlimited_"):
                plan_tier = "unlimited"
            else:
                plan_tier = "credits"

        now = current_utc()
        if user_email and plan_tier == "premium_plus":
            days_to_add = plan_days if plan_days > 0 else valid_days
            u_doc = users_col.find_one({"email": user_email}) or {}
            cur_until = u_doc.get("manual_premium_plus_until")
            if isinstance(cur_until, datetime):
                if cur_until.tzinfo is None:
                    cur_until = cur_until.replace(tzinfo=timezone.utc)
                base_time = cur_until if cur_until > now else now
            else:
                base_time = now
            new_until = base_time + timedelta(days=days_to_add)
            users_col.update_one({"email": user_email}, {"$set": {"manual_premium_plus_until": new_until}})
            exp_mmt = format_mmt_time(new_until)
            create_notification(
                user_email,
                "👑+ Premium Plus Plan ဖွင့်ပေးပြီးပါပြီ!",
                f"{tx.get('plan_label', plan_type)} ({days_to_add} ရက်) အား အောင်မြင်စွာ ဖွင့်ပေးပြီးပါပြီ။ နှစ်သံထွက်စနစ် (Multi-Voice)၊ Voice Clone နှင့် Premium Feature အားလုံး အသုံးပြုနိုင်ပါပြီ (သက်တမ်းကုန်ချိန်: {exp_mmt} MMT)။"
            )
        elif user_email and plan_tier == "premium":
            days_to_add = plan_days if plan_days > 0 else valid_days
            u_doc = users_col.find_one({"email": user_email}) or {}
            cur_until = u_doc.get("manual_premium_until")
            if isinstance(cur_until, datetime):
                if cur_until.tzinfo is None:
                    cur_until = cur_until.replace(tzinfo=timezone.utc)
                base_time = cur_until if cur_until > now else now
            else:
                base_time = now
            new_until = base_time + timedelta(days=days_to_add)
            users_col.update_one({"email": user_email}, {"$set": {"manual_premium_until": new_until}})
            exp_mmt = format_mmt_time(new_until)
            create_notification(
                user_email,
                "👑 Premium Plan ဖွင့်ပေးပြီးပါပြီ!",
                f"{tx.get('plan_label', plan_type)} ({days_to_add} ရက်) အား အောင်မြင်စွာ ဖွင့်ပေးပြီးပါပြီ (သက်တမ်းကုန်ချိန်: {exp_mmt} MMT)။"
            )
        elif user_email and (plan_tier == "unlimited" or plan_type.startswith("unlimited_")):
            delta_map = {
                "unlimited_1day": timedelta(hours=24),
                "unlimited_1month": timedelta(days=30),
                "unlimited_2month": timedelta(days=60),
                "unlimited_3month": timedelta(days=90),
            }
            delta = timedelta(days=plan_days) if plan_days > 0 else delta_map.get(plan_type, timedelta(days=30))
            u_doc = users_col.find_one({"email": user_email}) or {}
            cur_until = u_doc.get("unlimited_until")
            if isinstance(cur_until, datetime):
                if cur_until.tzinfo is None:
                    cur_until = cur_until.replace(tzinfo=timezone.utc)
                base_time = cur_until if cur_until > now else now
            else:
                base_time = now
            new_until = base_time + delta
            users_col.update_one({"email": user_email}, {"$set": {"unlimited_until": new_until}})
            exp_mmt = format_mmt_time(new_until)
            create_notification(
                user_email,
                "👑 Unlimited Plan ဖွင့်ပေးပြီးပါပြီ!",
                f"{tx.get('plan_label', plan_type)} အား အောင်မြင်စွာ ဖွင့်ပေးပြီးပါပြီ။ Premium Feature အားလုံးနှင့် Credit မကုန်ဘဲ အကန့်အသတ်မရှိ အသုံးပြုနိုင်ပါပြီ (သက်တမ်းကုန်ချိန်: {exp_mmt} MMT)။"
            )
        elif user_email and amount > 0:
            expire_time = now + timedelta(days=valid_days)
            users_col.update_one(
                {"email": user_email},
                {
                    "$inc": {"credits": amount},
                    "$set": {"credits_expire_at": expire_time}
                }
            )
            exp_date_str = format_mmt_time(expire_time, "%Y-%m-%d")
            create_notification(
                user_email,
                "Credit ရောက်ရှိပါပြီ",
                f"MINGALA မှ Credit ဝယ်ယူမှုအတွက် ကျေးဇူးတင်ရှိပါသည်။ {amount:,} credits ထည့်သွင်းပေးပြီးပါပြီ (သက်တမ်း: {exp_date_str} ထိ {valid_days} ရက်)။"
            )
    return {"status": "success"}


@app.post("/api/admin/add-credit")
async def admin_add_credit(request: Request, data: dict):
    require_admin(request)
    user_email = data.get('email', '').strip().lower()
    amount = int(data.get('amount', 0))
    valid_days = int(data.get('valid_days', 30))

    if user_email and amount > 0:
        expire_time = current_utc() + timedelta(days=valid_days)
        users_col.update_one(
            {"email": user_email}, 
            {
                "$inc": {"credits": amount},
                "$set": {"credits_expire_at": expire_time}
            }
        )
        exp_date_str = expire_time.strftime('%Y-%m-%d')
        create_notification(
            user_email, 
            "Credit ရောက်ရှိပါပြီ", 
            f"AI Studio မှ ဝယ်ယူအားပေးမှုအတွက် အထူးပင်ကျေးဇူးတင်ရှိပါသည်။ {amount} credits ရောက်ရှိပါပြီခင်ဗျာ။ သင့် Credit များသည် {exp_date_str} ရက်နေ့တွင် သက်တမ်းကုန်ဆုံးပါမည်။"
        )
    return {"status": "success"}

@app.get("/api/admin/products")
async def admin_get_products(request: Request):
    require_admin(request)
    prods = list(products_col.find().sort("created_at", DESCENDING))
    return {
        "products": [{
            "id": str(p["_id"]),
            "name": p.get("name", ""),
            "category": p.get("category", ""),
            "description": p.get("description", ""),
            "image_url": p.get("image_url") or (f"/media/{p['image_key']}" if p.get("image_key") else (f"/media/{p['image_keys'][0]}" if p.get("image_keys") else None)),
            "image_urls": p.get("image_urls") or ([f"/media/{k}" for k in p.get("image_keys", [])] if p.get("image_keys") else ([f"/media/{p['image_key']}"] if p.get("image_key") else [])),
            "variants": p.get("variants", [])
        } for p in prods]
    }

# --- Permanent MongoDB Base64 Product Image Storage ---
@app.post("/api/admin/products")
async def create_product(
    request: Request,
    name: str = Form(...),
    category: str = Form(...),
    description: str = Form(""),
    variants_json: str = Form(...),
    payment_accounts_json: str = Form("[]"),
    images: List[UploadFile] = File(None)
):
    require_admin(request)
    try: variants = json.loads(variants_json)
    except Exception: variants = []

    try: payment_accounts = json.loads(payment_accounts_json)
    except Exception: payment_accounts = []

    for v in variants:
        v["cost_price_mmk"] = float(v.get("cost_price_mmk", 0))
        v["price_mmk"] = float(v.get("price_mmk", 0))
        v["price_credits"] = int(v.get("price_credits", 0))
        v["requires_game_id"] = bool(v.get("requires_game_id", False))
        v["requires_server_id"] = bool(v.get("requires_server_id", False))

    # ဓာတ်ပုံများကို Server ဒစ်ခ်ပေါ်မသိမ်းဘဲ Database ထဲ Base64 အဖြစ် တိုက်ရိုက်သိမ်းခြင်း (Never Disappear)
    saved_image_urls = []
    if images:
        for img in images:
            if img and img.filename:
                content = await img.read()
                if content:
                    mime_type = img.content_type or "image/jpeg"
                    b64_str = base64.b64encode(content).decode("utf-8")
                    saved_image_urls.append(f"data:{mime_type};base64,{b64_str}")

    doc = {
        "name": name.strip(),
        "category": category.strip(),
        "description": description.strip(),
        "variants": variants,
        "payment_accounts": payment_accounts,
        "image_url": saved_image_urls[0] if saved_image_urls else "",
        "image_urls": saved_image_urls,
        "created_at": current_utc()
    }
    res = products_col.insert_one(doc)
    return {"message": "Product created successfully", "id": str(res.inserted_id)}

@app.put("/api/admin/products/{product_id}")
async def update_product(
    request: Request,
    product_id: str,
    name: str = Form(...),
    category: str = Form(...),
    description: str = Form(""),
    variants_json: str = Form(...),
    payment_accounts_json: str = Form("[]"),
    images: List[UploadFile] = File(None)
):
    require_admin(request)
    try: variants = json.loads(variants_json)
    except Exception: variants = []

    try: payment_accounts = json.loads(payment_accounts_json)
    except Exception: payment_accounts = []

    for v in variants:
        v["cost_price_mmk"] = float(v.get("cost_price_mmk", 0))
        v["price_mmk"] = float(v.get("price_mmk", 0))
        v["price_credits"] = int(v.get("price_credits", 0))
        v["requires_game_id"] = bool(v.get("requires_game_id", False))
        v["requires_server_id"] = bool(v.get("requires_server_id", False))

    update_doc = {
        "name": name.strip(),
        "category": category.strip(),
        "description": description.strip(),
        "variants": variants,
        "payment_accounts": payment_accounts
    }

    # ပုံအသစ် တင်ပေးမှသာ အသစ်ပြောင်းမည်၊ မတင်ပါက မူရင်းပုံကို အမြဲတမ်း ဆက်လက်ထိန်းသိမ်းထားမည်
    if images and any(img.filename for img in images):
        saved_image_urls = []
        for img in images:
            if img and img.filename:
                content = await img.read()
                if content:
                    mime_type = img.content_type or "image/jpeg"
                    b64_str = base64.b64encode(content).decode("utf-8")
                    saved_image_urls.append(f"data:{mime_type};base64,{b64_str}")
        if saved_image_urls:
            update_doc["image_url"] = saved_image_urls[0]
            update_doc["image_urls"] = saved_image_urls

    products_col.update_one({"_id": ObjectId(product_id)}, {"$set": update_doc})
    return {"status": "success", "message": "Product updated successfully"}

@app.delete("/api/admin/products/{product_id}")
async def admin_delete_product(request: Request, product_id: str):
    require_admin(request)
    products_col.delete_one({"_id": ObjectId(product_id)})
    return {"status": "success"}

@app.get("/api/messages")
async def get_messages(request: Request, peer: Optional[str] = None):
    email = get_request_email(request)
    target = peer if peer else (ADMIN_EMAIL if email != ADMIN_EMAIL else "")
    query = {"participants": {"$all": [email, target]}} if target else {"participants": email}
    docs = list(messages_col.find(query).sort("created_at", ASCENDING))
    
    if email == ADMIN_EMAIL and target:
        messages_col.update_many(
            {"sender_email": target, "recipient_email": ADMIN_EMAIL, "is_read": False},
            {"$set": {"is_read": True}}
        )
    elif email != ADMIN_EMAIL:
        messages_col.update_many(
            {"sender_email": ADMIN_EMAIL, "recipient_email": email, "is_read": False},
            {"$set": {"is_read": True}}
        )

    return {
        "messages": [{
            "id": str(d["_id"]), 
            "sender_email": d.get("sender_email"), 
            "body": d.get("body", ""), 
            "attachment": d.get("attachment"), 
            "created_at": d.get("created_at").isoformat() if d.get("created_at") else ""
        } for d in docs]
    }

@app.post("/api/messages")
async def send_message(
    request: Request, 
    recipient_email: str = Form(""), 
    body: str = Form(""), 
    file: Optional[UploadFile] = File(None)
):
    sender = get_request_email(request)
    recipient = recipient_email.strip().lower() if recipient_email else ADMIN_EMAIL
    attachment = None
    if file:
        att = await save_upload(file, "chat_attachments")
        attachment = {
            "url": f"/media/{att['key']}", 
            "type": att["content_type"], 
            "name": att["name"]
        }
    
    doc = {
        "sender_email": sender,
        "recipient_email": recipient,
        "participants": sorted([sender, recipient]),
        "body": body.strip(),
        "attachment": attachment,
        "created_at": current_utc(),
        "is_read": False
    }
    messages_col.insert_one(doc)
    return {"status": "sent"}

@app.post("/api/voice-clone/tts")
async def voice_clone_proxy(
    request: Request,
    background_tasks: BackgroundTasks,
    text: str = Form(...),
    reference_audio: UploadFile = File(...),
    ref_text: str = Form(""),
    is_sample: str = Form("false"),
    enhance: str = Form("false"),
):
    email = get_request_email(request)
    # ၁။ Admin မှ ပိတ်ထား/ဖွင့်ထား အရင်စစ်မည်
    enabled_setting = settings_col.find_one({"key": "voice_clone_enabled"})
    if enabled_setting and str(enabled_setting.get("value", "true")).strip().lower() == "false":
        raise HTTPException(status_code=403, detail="Voice Clone စနစ်အား Admin မှ ခေတ္တပိတ်ထားပါသည်")

    # ၂။ ဖွင့်ထားလျှင် Premium / Unlimited / Admin ဟုတ်မဟုတ် စစ်မည်
    vc_user = users_col.find_one({"email": email})
    if not get_user_access_status(vc_user, email)["can_use_voice_clone"]:
        raise HTTPException(status_code=403, detail="🔒 Voice Clone သည် Premium Plus အသုံးပြုသူများအတွက်သာ ဖြစ်ပါသည်။")

    from mingala_voice import HOWARD_NODE_POOL, synthesize_howard_clone_wav
    if not HOWARD_NODE_POOL.get_urls():
        raise HTTPException(status_code=503, detail="Voice Clone Engine ချိတ်ဆက်ထားခြင်း မရှိသေးပါ")

    tts_mode_setting = settings_col.find_one({"key": "voice_clone_tts_mode"})
    tts_mode = tts_mode_setting.get("value", "credits") if tts_mode_setting else "credits"
    cost = 0
    is_sample_req = str(is_sample).strip().lower() in ("1", "true", "yes")
    enhance_flag = str(enhance).strip().lower() in ("1", "true", "yes")
    if is_sample_req:
        text = text.strip()[:160]
    if tts_mode == "credits" and email != ADMIN_EMAIL and not is_sample_req:
        rate_setting = settings_col.find_one({"key": "voice_clone_tts_chars_per_credit"})
        chars_per_credit = int(rate_setting.get("value", "50")) if rate_setting else 50
        cost = max(1, math.ceil(len(text) / chars_per_credit))
        user = users_col.find_one({"email": email})
        if not user or user.get("credits", 0) < cost:
            raise HTTPException(status_code=402, detail=f"Credit မလုံလောက်ပါ။ Voice Clone အတွက် {cost} Credits လိုအပ်ပါသည်")
        users_col.update_one({"email": email}, {"$inc": {"credits": -cost}})

    audio_bytes = await reference_audio.read()
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=".raw") as f_in:
            f_in.write(audio_bytes)
            raw_in_p = f_in.name
        wav_out_p = raw_in_p + ".wav"
        proc_vc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-threads", "1", "-i", raw_in_p,
            "-vn", "-ac", "1", "-ar", "24000", "-t", "14", "-c:a", "pcm_s16le", wav_out_p,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        await proc_vc.communicate()
        if proc_vc.returncode == 0 and os.path.exists(wav_out_p) and os.path.getsize(wav_out_p) > 1000:
            audio_bytes = Path(wav_out_p).read_bytes()
        for _p in (raw_in_p, wav_out_p):
            try:
                os.remove(_p)
            except Exception:
                pass
    except Exception:
        pass

    ref_text = (ref_text or "").strip()

    try:
        wav_bytes = await synthesize_howard_clone_wav(
            text=text,
            ref_audio_bytes=audio_bytes,
            ref_text=ref_text,
            enhance=enhance_flag,
            custom_urls=None,
            ref_filename=reference_audio.filename or "ref.wav",
        )
        return Response(
            content=wav_bytes,
            media_type="audio/wav",
            headers={"Accept-Ranges": "bytes", "Cache-Control": "no-store"},
        )
    except Exception as exc:
        if cost > 0 and email != ADMIN_EMAIL:
            users_col.update_one({"email": email}, {"$inc": {"credits": cost}})
        raise HTTPException(status_code=502, detail=f"Voice Clone Engine ခေတ္တမအားသေးပါ ({str(exc)[:120]})")

from mingala_voice import synthesize_mingala_voice, get_public_voice_list

@app.get("/api/mingala/voices")
async def list_mingala_voices():
    return {"voices": get_public_voice_list()}

@app.post("/api/tts")
async def edge_tts_api(request: Request, background_tasks: BackgroundTasks):
    try:
        try:
            data = await request.json()
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid JSON body")

        text = data.get("text", "").strip()
        voice = data.get("voice", "my-MM-ThihaNeural")
        rate = str(data.get("rate", "+0%"))

        if not text:
            raise HTTPException(status_code=400, detail="Text is required")

        auth = request.headers.get("authorization", "")
        if not auth.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="Login ဝင်ရောက်ပေးပါ")

        payload = _decode_session(auth[7:].strip())
        if not payload or not payload.get("email"):
            raise HTTPException(status_code=401, detail="Session သက်တမ်းကုန်ဆုံးသွားပါသည်")

        u_email = str(payload["email"]).strip().lower()
        tts_mode_setting = settings_col.find_one({"key": "tts_mode"})
        tts_mode = tts_mode_setting.get("value", "ads") if tts_mode_setting else "ads"

        if tts_mode == "credits" and u_email != ADMIN_EMAIL:
            char_rate_setting = settings_col.find_one({"key": "tts_chars_per_credit"})
            chars_per_credit = int(char_rate_setting.get("value", "100")) if char_rate_setting else 100
            cost = max(1, math.ceil(len(text) / chars_per_credit))

            user = users_col.find_one({"email": u_email})
            if not user or user.get("credits", 0) < cost:
                raise HTTPException(
                    status_code=402, 
                    detail=f"Credit မလုံလောက်ပါ။ စာလုံးရေ ({len(text)}) အတွက် {cost} Credits လိုအပ်ပါသည်။"
                )
            users_col.update_one({"email": u_email}, {"$inc": {"credits": -cost}})

        users_col.update_one({"email": u_email}, {"$inc": {"tts_count": 1}})

        m_rate = re.search(r"([+-]?\d+)%", rate)
        pct = int(m_rate.group(1)) if m_rate else 0
        speed_mult = max(0.7, min(1.5, 1.0 + (pct / 100.0)))

        tmp_file = tempfile.NamedTemporaryFile(delete=False, suffix=".mp3")
        tmp_file.close()
        await synthesize_mingala_voice(text, voice, Path(tmp_file.name), speed_mult=speed_mult)
        background_tasks.add_task(os.remove, tmp_file.name)
        return FileResponse(tmp_file.name, media_type="audio/mpeg")
    except HTTPException:
        raise
    except Exception as e:
        print(f"[Voice Engine Error]: {e}")
        return JSONResponse(status_code=500, content={"error": "MINGALA Voice Engine Error"})

# --- NEURAL COMPUTE ENGINE (MULTI-PROVIDER ORCHESTRATOR) ---

def parse_settings_keys(raw_val) -> list[str]:
    if isinstance(raw_val, list):
        return [k.strip() for k in raw_val if isinstance(k, str) and k.strip()]
    if isinstance(raw_val, str):
        try:
            parsed = json.loads(raw_val)
            if isinstance(parsed, list):
                return [k.strip() for k in parsed if isinstance(k, str) and k.strip()]
        except Exception:
            if raw_val.strip():
                return [raw_val.strip()]
    return []

# --- 🛡️ SECURE RECAP TRANSLATION ENGINE (MULTI-KEY ROTATION & HIDDEN PROMPTS) ---
@app.post("/api/engine/translate-recap")
async def translate_recap_segments(request: Request):
    get_request_email(request)  # 🔒 Login စစ်ဆေးခြင်း
    body = await request.json()
    batch = body.get("batch", [])
    mode = body.get("mode", "original")  # "own" (Storytelling) သို့မဟုတ် "original"
    target_lang = body.get("target_lang", "မြန်မာ (Myanmar)")
    
    # User ထည့်ထားသော Keys များအားလုံးကို ဆွဲယူခြင်း
    user_keys = body.get("user_keys") or []
    single_key = (body.get("user_key") or "").strip()
    if single_key and single_key not in user_keys:
        user_keys.insert(0, single_key)

    if not batch:
        return {"status": "success", "data": []}

    # 🛡️ AI Prompts များကို Backend ထဲတွင်သာ လုံခြုံစွာ ဝှက်သိမ်းထားခြင်း
    spoken_rules = (
        f"STRICT SPOKEN-LANGUAGE RULES (APPLY TO {target_lang} ONLY):\n"
        f"1. Write 100% like a real human speaking casually and naturally out loud in {target_lang} — NEVER like a textbook, essay, news report, or robotic literal translation.\n"
        f"2. Use natural everyday colloquial phrasing, contractions, emotional tone, and smooth conversational rhythm suitable for voiceover dubbing.\n"
        f"3. If {target_lang} is Myanmar/Burmese: STRICTLY FORBID literary/bookish written words (NEVER use သည်, ၏, ၌, ၍, သော, မှ, မည်, ဖြစ်သည်, လိမ့်မည်, သော်လည်း). ALWAYS use natural spoken Burmese endings and connectors (တယ်, နေတယ်, တာပါ, ပေါ့, လေ, ဗျာ, နော်, မယ်, သွားပြီ, လိုက်တယ်, က, မှာ, နဲ့, ဒါပေမဲ့, အဲ့ဒါကြောင့်).\n"
        f"4. Never output explanations, notes, or English unless {target_lang} is English."
    )

    if mode == "own":
        sys_prompt = (
            f"You are a captivating Movie Recap narrator telling a story out loud to a friend in {target_lang}.\n"
            "DO NOT translate dialogue stiffly word-for-word. Describe character actions, twists, and reactions smoothly as a 3rd-person human storyteller.\n"
            f"{spoken_rules}\n"
            "Keep each segment's pacing concise and natural for spoken voiceover. Keep 'id', 'start', and 'end' identical.\n"
            "Return ONLY a valid JSON array of objects with keys: id, start, end, text."
        )
        user_msg = f"Narrate each scene out loud like a real human storyteller in spoken {target_lang}:\n" + json.dumps(batch, ensure_ascii=False)
        temperature = 0.6
    else:
        sys_prompt = (
            f"You are an expert film dubbing scriptwriter translating dialogue into natural spoken {target_lang}.\n"
            f"{spoken_rules}\n"
            "Make every line sound like an actual person talking in real life, NOT reading from a book.\n"
            "Keep 'id', 'start', and 'end' identical.\n"
            "Return ONLY a valid JSON array of objects with keys: id, start, end, text."
        )
        user_msg = f"Translate this dialogue strictly into natural everyday spoken {target_lang} (NOT bookish/formal):\n" + json.dumps(batch, ensure_ascii=False)
        temperature = 0.3

    reply_text = ""

    # ၁။ User Keys များ ပါရှိပါက Key များကို တစ်ခုပြီးတစ်ခု Rotate ပြုလုပ်၍ ခေါ်ယူခြင်း
    if user_keys:
        MODELS_TO_TRY = ["gemini-2.5-flash", "gemini-2.0-flash", "gemini-3.6-flash", "gemini-3.8-flash"]
        last_err = ""
        success = False

        for k_idx, current_key in enumerate(user_keys):
            clean_k = current_key.strip()
            if not clean_k:
                continue

            for model_name in MODELS_TO_TRY:
                try:
                    payload = {
                        "contents": [{"parts": [{"text": user_msg}]}],
                        "systemInstruction": {"parts": [{"text": sys_prompt}]},
                        "generationConfig": {"temperature": temperature, "responseMimeType": "application/json"}
                    }
                    gemini_url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={clean_k}"
                    async with httpx.AsyncClient(timeout=90.0) as client_http:
                        resp = await client_http.post(
                            gemini_url, 
                            json=payload, 
                            headers={"Content-Type": "application/json", "x-goog-api-key": clean_k}
                        )
                        if resp.status_code == 200:
                            res_data = resp.json()
                            reply_text = res_data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                            print(f"[User Key #{k_idx + 1} Success] Model: {model_name} ဖြင့် ဘာသာပြန် အောင်မြင်ပါသည်!")
                            success = True
                            break
                        else:
                            last_err = f"Key #{k_idx + 1} ({model_name}) HTTP {resp.status_code}: {resp.text}"
                            print(f"[User Key #{k_idx + 1} {model_name} Warning]: {resp.status_code} -> နောက်တစ်ခုသို့ ကူးပါမည်...")
                            continue
                except Exception as e:
                    last_err = str(e)
                    continue

            if success:
                break

        if not reply_text:
            raise HTTPException(status_code=400, detail=f"User Keys အားလုံး မအောင်မြင်ပါ: {last_err}")
    else:
        # ၂။ Server Key ရွေးထားပါက Universal AI Pool (ဆာဗာကီးများ) ဖြင့်သာ ခေါ်ယူခြင်း
        messages = [
            {"role": "system", "content": sys_prompt},
            {"role": "user", "content": user_msg}
        ]
        reply_text = await call_universal_ai(messages, temperature=temperature)

    clean_json_str = reply_text.strip()
    if clean_json_str.startswith("```"):
        clean_json_str = re.sub(r"^```(?:json)?\n?", "", clean_json_str, flags=re.IGNORECASE)
        clean_json_str = re.sub(r"\n?```$", "", clean_json_str)

    try:
        translated_data = json.loads(clean_json_str.strip())
        return {"status": "success", "data": translated_data}
    except Exception as e:
        print(f"[Translate JSON Error]: {e} | Raw: {reply_text}")
        raise HTTPException(status_code=500, detail="AI အဖြေအား JSON format အဖြစ် ပြောင်းမရပါ")
    
@app.post("/api/engine/neural-compute")
async def proxy_neural_compute(request: Request):
    get_request_email(request)
    body = await request.json()
    messages = body.get("messages", [])
    temperature = float(body.get("temperature", 0.7))
    
    if not messages:
        raise HTTPException(status_code=400, detail="Messages are required")

    reply_text = await call_universal_ai(messages, temperature)
    
    return {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "content": reply_text
                }
            }
        ]
    }

@app.api_route("/api/gemini/{path:path}", methods=["GET", "POST"])
async def proxy_gemini(path: str, request: Request):
    get_request_email(request)  # 🔒 Login စစ်ဆေးမှု
    query_params = dict(request.query_params)
    client_key = query_params.get("key", "").strip()
    keys_to_try = []
    
    if client_key and not client_key.startswith("cc_"): 
        keys_to_try.append(client_key)
        
    for _ in range(len(SERVER_GEMINI_KEYS)):
        k = get_server_gemini_key()
        if k and k not in keys_to_try and not k.startswith("cc_"): 
            keys_to_try.append(k)

    body_bytes = await request.body()
    last_res = None

    clean_path = unquote(unquote(path)).replace("%3A", ":")

    async with httpx.AsyncClient(timeout=120.0) as client_http:
        for key in (keys_to_try or [""]):
            try:
                q = dict(query_params)
                if key: q["key"] = key
                url = f"https://generativelanguage.googleapis.com/{clean_path}"
                res = await client_http.request(request.method, url, params=q, headers={"Content-Type": "application/json"}, content=body_bytes)
                last_res = res
                if res.status_code == 200:
                    return Response(content=res.content, status_code=200, media_type="application/json")
            except Exception: 
                continue

    if last_res is not None:
        return Response(content=last_res.content, status_code=last_res.status_code, media_type="application/json")
    return JSONResponse(status_code=500, content={"error": "Server Gemini API Error"})

def get_groq_pool_keys() -> list[str]:
    doc = settings_col.find_one({"key": "groq_api_keys_pool"})
    if doc and doc.get("value"):
        try: return [k.strip() for k in json.loads(doc["value"]) if k.strip()]
        except Exception: return []
    return []

@app.post("/api/groq/transcriptions")
async def proxy_groq(request: Request):
    get_request_email(request)  # 🔒 Login စစ်ဆေးမှု
    try:
        form = await request.form()
        file = form.get("file")
        if not file: 
            return JSONResponse(status_code=400, content={"error": "အသံဖိုင် မပါရှိပါ"})
            
        file_bytes = await file.read()
        url = "https://api.groq.com/openai/v1/audio/transcriptions"
        
        # 🛡️ User Key မသုံးတော့ဘဲ Admin Panel Key Pool ကိုသာ အဓိက ဦးစားပေး သုံးစွဲမည်
        keys_to_try = []
        admin_groq_pool = get_groq_pool_keys()
        for k in admin_groq_pool:
            if k and k not in keys_to_try: 
                keys_to_try.append(k)

        for k in DEFAULT_GROQ_KEYS:
            if k and k not in keys_to_try: 
                keys_to_try.append(k)
        if not keys_to_try: 
            return JSONResponse(status_code=400, content={"error": "Groq API Key ထည့်သွင်းထားခြင်း မရှိပါ"})

        last_error_detail = "Keys မအောင်မြင်ပါ"
        async with httpx.AsyncClient(timeout=120.0) as client_http:
            for key in keys_to_try:
                try:
                    res = await client_http.post(
                        url, 
                        headers={"Authorization": f"Bearer {key.strip()}"}, 
                        files={"file": (file.filename or "audio.wav", file_bytes, "audio/wav")}, 
                        data={"model": "whisper-large-v3-turbo", "response_format": "verbose_json"}
                    )
                    if res.status_code == 200: 
                        return Response(content=res.content, status_code=200, media_type="application/json")
                    else:
                        err_json = res.json() if res.headers.get("content-type", "").startswith("application/json") else {}
                        last_error_detail = err_json.get("error", {}).get("message", res.text)
                except Exception as e:
                    last_error_detail = str(e)
                    continue

        return JSONResponse(status_code=502, content={"error": "MINGALA Audio Engine Error"})
    except Exception as e: 
        return JSONResponse(status_code=500, content={"error": str(e)})

SFX_DIR = (APP_DIR / "sfx_assets").resolve()
SFX_DIR.mkdir(parents=True, exist_ok=True)

@app.get("/api/protected-sfx/{filename}")
async def get_protected_sfx(filename: str, request: Request):
    get_request_email(request)
    safe_filename = os.path.basename(filename)
    sfx_path = (SFX_DIR / safe_filename).resolve()
    
    if not sfx_path.exists() or not sfx_path.is_file(): 
        raise HTTPException(status_code=404, detail="SFX not found")
        
    media_type = "audio/wav" if safe_filename.lower().endswith(".wav") else "audio/mpeg"
    response = FileResponse(sfx_path, media_type=media_type)
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate"
    return response

# --- ADVANCED MULTI-PLATFORM VIDEO DOWNLOADER ENGINE ---
import re

DOWNLOADS_DIR = (MEDIA_ROOT / "downloads").resolve()
DOWNLOADS_DIR.mkdir(parents=True, exist_ok=True)

def cleanup_old_downloads(folder: str, max_age_seconds: int = 1800):
    """မိနစ် ၃၀ ကျော်သွားသော ဖိုင်ဟောင်းများအား အလိုအလျောက် ရှင်းလင်းခြင်း"""
    try:
        now = time.time()
        for f in glob.glob(os.path.join(folder, "*")):
            if os.path.isfile(f) and (now - os.path.getmtime(f) > max_age_seconds):
                try: os.remove(f)
                except Exception: pass
    except Exception as e:
        print(f"[Download Cleanup Warning]: {e}")

def clean_input_url(raw_text: str) -> str:
    """Xiaohongshu/TikTok App များမှ ကော်ပီကူးလာသော စာသားများထဲမှ URL အစစ်ကို ဆွဲထုတ်ခြင်း"""
    match = re.search(r'(https?://[^\s]+)', raw_text)
    if match:
        clean = match.group(1).strip()
        return clean.split("?")[0] if "xhslink.com" in clean else clean
    return raw_text.strip()

async def fetch_tiktok_media(url: str):
    """TikTok နှင့် Douyin များအတွက် Watermark-free CDN တိုက်ရိုက်ဆွဲယူသည့် စနစ် (Dual Proxy)"""
    import urllib.parse

    # 1. TikWM API
    try:
        api_endpoint = "https://www.tikwm.com/api/"
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json"
        }
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
            resp = await client.post(api_endpoint, data={"url": url, "hd": 1}, headers=headers)
            if resp.status_code == 200:
                res_json = resp.json()
                if res_json.get("code") == 0 and "data" in res_json:
                    data = res_json["data"]
                    title = data.get("title") or "TikTok_Media"

                    if data.get("images") and isinstance(data["images"], list):
                        return {
                            "status": "picker",
                            "title": title,
                            "picker": [{"type": "image", "url": img} for img in data["images"]],
                            "stream_url": data["images"][0]
                        }

                    video_url = data.get("play") or data.get("wmplay")
                    if video_url:
                        if video_url.startswith("/"):
                            video_url = f"https://www.tikwm.com{video_url}"

                        download_url = f"/api/downloader/proxy-file?url={urllib.parse.quote(video_url)}&title={urllib.parse.quote(title)}"
                        return {
                            "status": "direct",
                            "title": title,
                            "stream_url": download_url
                        }
    except Exception as e:
        print(f"[TikWM Error]: {e}")

    # 2. TikSave Fallback API
    try:
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
            f_resp = await client.get(f"https://api.tiklydown.eu.org/api/download?url={url}")
            if f_resp.status_code == 200:
                f_data = f_resp.json()
                v_url = f_data.get("video", {}).get("noWatermark") or f_data.get("video", {}).get("watermark")
                if v_url:
                    title = f_data.get("title") or "TikTok_Video"
                    download_url = f"/api/downloader/proxy-file?url={urllib.parse.quote(v_url)}&title={urllib.parse.quote(title)}"
                    return {
                        "status": "direct",
                        "title": title,
                        "stream_url": download_url
                    }
    except Exception as e:
        print(f"[Tiklydown Error]: {e}")

    return None

def extract_with_ytdlp(url: str, output_dir: str):
    """YouTube 16:9 Landscape & 9:16 Shorts Universal Engine (Fixed Format & iOS/Android Client)"""
    render_secret_cookie = Path("/etc/secrets/cookies.txt")
    local_cookie = APP_DIR / "cookies.txt"
    writable_temp_cookie = Path("/tmp/cookies.txt")

    cookie_file_to_use = None
    if render_secret_cookie.exists():
        try:
            shutil.copy(render_secret_cookie, writable_temp_cookie)
            cookie_file_to_use = str(writable_temp_cookie)
        except Exception as e:
            print(f"[Cookie Copy Error]: {e}")
    elif local_cookie.exists():
        cookie_file_to_use = str(local_cookie)

    try:
        import imageio_ffmpeg
        ffmpeg_exe = imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        ffmpeg_exe = shutil.which("ffmpeg")

    ydl_opts = {
        'outtmpl': os.path.join(output_dir, '%(id)s.%(ext)s'),
        'merge_output_format': 'mp4',
        'noplaylist': True,
        'quiet': True,
        'no_warnings': True,
        'socket_timeout': 30,
        'cookiefile': cookie_file_to_use,
        # Format ရှာမတွေ့သည့် Error မဖြစ်စေရန် fallback ပါဝင်သော selector
        'format': 'bestvideo*+bestaudio/best',
        # PO-token စစ်ဆေးမှုကင်းလွတ်သော ios နှင့် android client သုံးခြင်း
        'extractor_args': {
            'youtube': {
                'player_client': ['ios', 'android', 'tv_embedded']
            }
        },
        'http_headers': {
            'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1',
            'Accept-Language': 'en-US,en;q=0.9'
        }
    }

    if ffmpeg_exe:
        ydl_opts['ffmpeg_location'] = ffmpeg_exe

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        target_filepath = ydl.prepare_filename(info)

    if not target_filepath.endswith('.mp4'):
        possible_mp4 = target_filepath.rsplit('.', 1)[0] + '.mp4'
        if os.path.exists(possible_mp4):
            target_filepath = possible_mp4

    return {
        "title": info.get('title', 'Downloaded_Video'),
        "filepath": target_filepath
    } 
from fastapi.responses import RedirectResponse

@app.get("/api/downloader/proxy-file")
async def proxy_download_file(url: str, title: str = "TikTok_Video"):
    """Render Bandwidth မကုန်စေရန် TikTok CDN သို့ တိုက်ရိုက် Redirect လုပ်ပေးခြင်း"""
    if not url:
        raise HTTPException(status_code=400, detail="Invalid URL")
    return RedirectResponse(url=url)

# --- SECURE & HIGH-SPEED TIKTOK DOWNLOADER ENGINE ---
@app.post("/api/downloader/inspect")
async def inspect_video(request: Request):
    import urllib.parse

    try:
        body = await request.json()
        raw_url = (body.get("url") or "").strip()
    except Exception:
        raw_url = ""

    if not raw_url:
        raise HTTPException(status_code=400, detail="Video Link ထည့်သွင်းပေးပါ")

    # စာလုံးကြီး/စာလုံးသေး (Https://, HTTP://) နှင့် စာသားများကြားမှ URL အစစ်ကို ဆွဲထုတ်ခြင်း
    match = re.search(r'(https?://[^\s]+)', raw_url, re.IGNORECASE)
    video_url = match.group(1).rstrip(")]>,;\"'") if match else raw_url.strip()

    # Protocol အား lowercase ပြုလုပ်ခြင်း
    if video_url.lower().startswith("https://"):
        video_url = "https://" + video_url[8:]
    elif video_url.lower().startswith("http://"):
        video_url = "http://" + video_url[7:]

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*"
    }

    # အဆင့် ၁ - TikWM API (POST Method - vt.tiktok.com ကို တိုက်ရိုက်နားလည်သည်)
    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            resp = await client.post("https://www.tikwm.com/api/", data={"url": video_url, "hd": 1}, headers=headers)
            if resp.status_code == 200:
                data = resp.json()
                if data.get("code") == 0 and "data" in data:
                    v_data = data["data"]
                    title = v_data.get("title") or "TikTok_Video"

                    # Photo Slideshow ဖြစ်နေပါက
                    if v_data.get("images") and isinstance(v_data["images"], list) and len(v_data["images"]) > 0:
                        return {
                            "status": "picker",
                            "title": title[:50],
                            "stream_url": v_data["images"][0],
                            "picker": [{"type": "image", "url": img} for img in v_data["images"]]
                        }

                    stream_url = v_data.get("hdplay") or v_data.get("play") or v_data.get("wmplay")
                    if stream_url:
                        if stream_url.startswith("/"):
                            stream_url = f"https://www.tikwm.com{stream_url}"
                        proxied_dl = f"/api/downloader/proxy-file?url={urllib.parse.quote(stream_url)}&title={urllib.parse.quote(title)}"
                        return {"stream_url": proxied_dl, "title": f"{title[:50]}.mp4", "status": "success"}
    except Exception as e:
        print(f"[TikWM POST Error]: {e}")

    # အဆင့် ၂ - TikWM API (GET Method - Params ဖြင့် လုံခြုံစွာ ခေါ်ယူခြင်း)
    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            resp = await client.get("https://www.tikwm.com/api/", params={"url": video_url, "hd": 1}, headers=headers)
            if resp.status_code == 200:
                data = resp.json()
                if data.get("code") == 0 and "data" in data:
                    v_data = data["data"]
                    title = v_data.get("title") or "TikTok_Video"
                    stream_url = v_data.get("hdplay") or v_data.get("play") or v_data.get("wmplay")
                    if stream_url:
                        if stream_url.startswith("/"):
                            stream_url = f"https://www.tikwm.com{stream_url}"
                        proxied_dl = f"/api/downloader/proxy-file?url={urllib.parse.quote(stream_url)}&title={urllib.parse.quote(title)}"
                        return {"stream_url": proxied_dl, "title": f"{title[:50]}.mp4", "status": "success"}
    except Exception as e:
        print(f"[TikWM GET Error]: {e}")

    # အဆင့် ၃ - Tiklydown Fallback API
    try:
        async with httpx.AsyncClient(verify=False, timeout=15.0, follow_redirects=True) as client:
            res = await client.get("https://api.tiklydown.eu.org/api/download", params={"url": video_url}, headers=headers)
            if res.status_code == 200:
                data = res.json()
                video_obj = data.get("video", {})
                stream_url = video_obj.get("noWatermark") or video_obj.get("watermark")
                title = data.get("title") or "TikTok_Video"
                if stream_url:
                    proxied_dl = f"/api/downloader/proxy-file?url={urllib.parse.quote(stream_url)}&title={urllib.parse.quote(title)}"
                    return {"stream_url": proxied_dl, "title": f"{title[:50]}.mp4", "status": "success"}
    except Exception as e:
        print(f"[Tiklydown Error]: {e}")

    raise HTTPException(status_code=400, detail="TikTok ဗီဒီယိုအား ရယူ၍ မရနိုင်ပါ။ Link အမှန်ဖြစ်ကြောင်း သေချာပါစေ။")
# --- ADS ANIMATOR ENGINE (UNIVERSAL AI FIRST -> GEMINI FALLBACK -> REFUND ON FAIL) ---

@app.post("/api/animator/generate-script")
async def generate_ad_script(request: Request, data: dict):
    email = get_request_email(request)
    product_name = data.get("product_name", "").strip()
    target_duration_sec = int(data.get("duration", 15))
    additional_notes = data.get("notes", "")

    if not product_name:
        raise HTTPException(status_code=400, detail="Product Name လိုအပ်ပါသည်")

    # Settings မှ စက္ကန့်အလိုက် Credit နှုန်းထားစစ်ဆေးခြင်း
    setting_doc = settings_col.find_one({"key": "ads_animator_rate_per_sec"})
    rate_per_sec = int(setting_doc.get("value", "2")) if setting_doc else 2
    total_cost = target_duration_sec * rate_per_sec

    # Admin မဟုတ်ပါက Credit စစ်ဆေးပြီး ကြိုတင်ဖြတ်တောက်ခြင်း
    user = users_col.find_one({"email": email})
    if email != ADMIN_EMAIL:
        if not user or user.get("credits", 0) < total_cost:
            raise HTTPException(
                status_code=402, 
                detail=f"Credit မလုံလောက်ပါ။ {target_duration_sec} စက္ကန့် Ad ဖန်တီးရန် {total_cost} Credits လိုအပ်ပါသည်။"
            )
        users_col.update_one({"email": email}, {"$inc": {"credits": -total_cost}})

    prompt_text = (
        f"You are a professional video ads director. Create an engaging, scene-by-scene "
        f"{target_duration_sec}-second ad storyboard with voiceover scripts for: {product_name}. "
        f"User requirements: {additional_notes}. "
        f"Format clearly with Scene Number, Visual description, and Myanmar/English Narration."
    )

    script_result = None
    universal_error = None

    # Step 1: Universal AI Providers (Primary & Secondary - Codecraft / Chat B.AI) ကို အရင်ဆုံး ဦးစားပေးခေါ်ယူခြင်း
    try:
        script_result = await call_universal_ai([{"role": "user", "content": prompt_text}])
    except Exception as e:
        universal_error = str(e)
        print(f"[Animator Warning] Universal AI Error: {universal_error} -> Fallback to Gemini API")

    # Step 2: Universal AI အဆင်မပြေမှသာ Gemini API သို့ Fallback အနေဖြင့် သုံးခြင်း
    if not script_result:
        gemini_key = get_server_gemini_key()
        if not gemini_key:
            # Universal AI ရော Gemini Key ပါ မရှိပါက Credit ပြန်အမ်းခြင်း
            if email != ADMIN_EMAIL:
                users_col.update_one({"email": email}, {"$inc": {"credits": total_cost}})
            raise HTTPException(
                status_code=500, 
                detail=f"AI Provider အားလုံး ပျက်နေပြီး Gemini Key လည်းမရှိပါ: {universal_error}"
            )

        gemini_url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-1.5-flash:generateContent?key={gemini_key}"
        payload = {
            "contents": [{
                "parts": [{"text": prompt_text}]
            }]
        }

        try:
            async with httpx.AsyncClient(timeout=60.0) as client_http:
                resp = await client_http.post(gemini_url, json=payload, headers={"Content-Type": "application/json"})
                if resp.status_code == 200:
                    res_data = resp.json()
                    script_result = res_data["candidates"][0]["content"]["parts"][0]["text"]
                else:
                    raise Exception(f"Gemini API Error (HTTP {resp.status_code}): {resp.text}")
        except Exception as e:
            # Provider ရော Gemini ပါ ၂ မျိုးစလုံး ကျသွားပါက User ၏ Credit အား auto-refund ပေးခြင်း
            if email != ADMIN_EMAIL:
                users_col.update_one({"email": email}, {"$inc": {"credits": total_cost}})
            raise HTTPException(status_code=502, detail=f"Script Generation လုံးဝမအောင်မြင်ပါ: {str(e)}")

    return {
        "status": "success",
        "script": script_result,
        "deducted_credits": total_cost if email != ADMIN_EMAIL else 0
    }
# --- SOCIAL MEDIA KIT ENGINE WITH CREDIT DEDUCTION & AUTO-REFUND ---

@app.post("/api/social/generate-kit")
async def generate_social_kit(request: Request, data: dict):
    email = get_request_email(request)
    transcript = data.get("text", "").strip()
    if not transcript:
        raise HTTPException(status_code=400, detail="ဗီဒီယို စာသား (Transcript) မပါရှိပါ")

    # Admin Panel မှ သတ်မှတ်ထားသော Social Kit Credit နှုန်းထား ရယူခြင်း
    setting_doc = settings_col.find_one({"key": "social_kit_rate_per_use"})
    cost = int(setting_doc.get("value", "10")) if setting_doc else 10

    # User Credit စစ်ဆေးခြင်းနှင့် ကြိုတင်ဖြတ်တောက်ခြင်း
    user = users_col.find_one({"email": email})
    if email != ADMIN_EMAIL:
        if not user or user.get("credits", 0) < cost:
            raise HTTPException(
                status_code=402,
                detail=f"Credit မလုံလောက်ပါ။ Social Media Kit ဖန်တီးရန် {cost} Credits လိုအပ်ပါသည်။"
            )
        users_col.update_one({"email": email}, {"$inc": {"credits": -cost}})

    prompt_text = (
        f"Generate viral, engaging social media posts for YouTube, TikTok, and Facebook in Myanmar based on this transcript.\n"
        f"Output format MUST be strictly a valid JSON object without markdown formatting:\n"
        f"{{\n"
        f'  "youtube": {{"title": "...", "desc": "...", "tags": "..."}},\n'
        f'  "tiktok": {{"title": "...", "desc": "...", "tags": "..."}},\n'
        f'  "facebook": {{"title": "...", "desc": "...", "tags": "..."}}\n'
        f"}}\n\n"
        f"Transcript:\n{transcript[:3000]}"
    )

    kit_result = None

    # Step 1: Universal AI Providers ဖြင့် အရင်ဆုံး ကြိုးစားခြင်း
    try:
        ai_resp = await call_universal_ai([
            {"role": "system", "content": "Return ONLY valid JSON."},
            {"role": "user", "content": prompt_text}
        ])
        clean_json = ai_resp.replace("```json", "").replace("```", "").strip()
        kit_result = json.loads(clean_json)
    except Exception as e:
        print(f"[Social Kit Universal Error]: {e} -> Fallback to Gemini")

    # Step 2: အဆင်မပြေပါက Server Gemini Key သို့ Fallback ပြုလုပ်ခြင်း
    if not kit_result:
        gemini_key = get_server_gemini_key()
        if gemini_key:
            try:
                gemini_url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={gemini_key}"
                payload = {
                    "contents": [{"parts": [{"text": prompt_text}]}],
                    "generationConfig": {"responseMimeType": "application/json"}
                }
                async with httpx.AsyncClient(timeout=60.0) as client_http:
                    resp = await client_http.post(gemini_url, json=payload, headers={"Content-Type": "application/json"})
                    if resp.status_code == 200:
                        res_data = resp.json()
                        c_text = res_data["candidates"][0]["content"]["parts"][0]["text"]
                        kit_result = json.loads(c_text.replace("```json", "").replace("```", "").strip())
            except Exception as gemini_err:
                print(f"[Social Kit Gemini Fallback Error]: {gemini_err}")

    # မအောင်မြင်ပါက ဖြတ်တောက်ထားသော Credit အား အလိုအလျောက် ပြန်အမ်းခြင်း (Auto-Refund)
    if not kit_result:
        if email != ADMIN_EMAIL:
            users_col.update_one({"email": email}, {"$inc": {"credits": cost}})
        raise HTTPException(status_code=502, detail="Social Media Kit ထုတ်ယူ၍ မရနိုင်ပါ။ Credit အား ပြန်လည် အမ်းပေးလိုက်ပါပြီ။")

    return {
        "status": "success",
        "content": kit_result,
        "deducted_credits": cost if email != ADMIN_EMAIL else 0
    }
# --- 🎁 USER INVITE CODE REDEEM API (၂၄ နာရီအတွင်းသာ အကျုံးဝင်သည်) ---
@app.post("/api/user/claim-invite")
async def claim_invite_code(request: Request, data: dict):
    email = get_request_email(request)
    code = (data.get("code") or "").strip()

    if not code:
        raise HTTPException(status_code=400, detail="Invite Code ထည့်သွင်းပေးပါ")

    user = users_col.find_one({"email": email})
    if not user:
        raise HTTPException(status_code=404, detail="User ရှာမတွေ့ပါ")

    # ၁။ ၂၄ နာရီ စစ်ဆေးခြင်း
    c_time = user.get("created_at")
    if isinstance(c_time, datetime):
        if c_time.tzinfo is None: c_time = c_time.replace(tzinfo=timezone.utc)
        hours_elapsed = (current_utc() - c_time).total_seconds() / 3600.0
    else:
        hours_elapsed = 999.0

    if hours_elapsed > 24.0:
        raise HTTPException(status_code=400, detail="အကောင့်ဖွင့်ပြီး ၂၄ နာရီကျော်လွန်သွားပါသဖြင့် Invite Code ထည့်ခွင့် မရှိတော့ပါခင်ဗျာ။")

    if user.get("invited_by"):
        raise HTTPException(status_code=400, detail="သင်သည် Invite Code ထည့်သွင်းပြီးဖြစ်ပါသည်")

    # ၂။ ကိုယ့်ကုဒ်ကိုယ် ပြန်ထည့်ခြင်း စစ်ဆေးခြင်း
    if user.get("invite_code") == code:
        raise HTTPException(status_code=400, detail="မိမိ၏ Invite Code အား ပြန်လည်အသုံးပြု၍ မရပါ")

    inviter = users_col.find_one({"invite_code": code})
    if not inviter:
        raise HTTPException(status_code=404, detail="မှားယွင်းနေသော Invite Code ဖြစ်ပါသည်")

    settings_doc = {doc["key"]: doc["value"] for doc in settings_col.find()}
    inviter_reward = int(settings_doc.get("invite_reward_inviter", 200))
    invitee_reward = int(settings_doc.get("invite_reward_invitee", 100))

    # နှစ်ဦးစလုံးအား Credit ပေးအပ်ခြင်းနှင့် Inviter ၏ Weekly Count တိုးခြင်း
    users_col.update_one({"_id": user["_id"]}, {
        "$inc": {"credits": invitee_reward},
        "$set": {"invited_by": inviter["email"]}
    })

    users_col.update_one({"_id": inviter["_id"]}, {
        "$inc": {
            "credits": inviter_reward,
            "invite_count": 1,
            "weekly_invite_count": 1
        }
    })

    create_notification(
        email,
        "Invite Bonus Credit ရရှိပါသည်",
        f"ဖိတ်ခေါ်ကုဒ် အောင်မြင်စွာ ထည့်သွင်းပြီးသဖြင့် {invitee_reward} Credits လက်ဆောင်ရရှိပါသည်ခင်ဗျာ။"
    )
    create_notification(
        inviter["email"],
        "မိတ်ဆွေသစ် ဖိတ်ခေါ်မှု အောင်မြင်ပါသည်",
        f"မိတ်ဆွေအသစ် ({email}) မှ သင့်ဖိတ်ခေါ်ကုဒ်အား အသုံးပြုလိုက်သဖြင့် {inviter_reward} Credits လက်ဆောင် ရရှိပါသည်ခင်ဗျာ။"
    )

    return {"status": "success", "message": f"အောင်မြင်ပါသည်! သင်သည် {invitee_reward} Credits လက်ဆောင် ရရှိပါပြီခင်ဗျာ။"}


# --- 🏆 WEEKLY LEADERBOARD API (တနင်္ဂနွေ ည ၈ နာရီ အထိ အချိန်ကျန် စာရင်း) ---
@app.get("/api/leaderboard/weekly")
async def get_weekly_leaderboard():
    settings_doc = {doc["key"]: doc["value"] for doc in settings_col.find()}
    
    top_inviters = list(users_col.find(
        {"weekly_invite_count": {"$gt": 0}},
        {"name": 1, "email": 1, "weekly_invite_count": 1, "invite_count": 1, "picture": 1}
    ).sort("weekly_invite_count", DESCENDING).limit(10))

    safe_list = []
    for idx, u in enumerate(top_inviters):
        em = u.get("email", "")
        masked_email = em[:2] + "***" + em[em.find("@")-1:] if "@" in em else "User"
        safe_list.append({
            "rank": idx + 1,
            "name": u.get("name") or masked_email,
            "masked_email": masked_email,
            "weekly_invites": u.get("weekly_invite_count", 0),
            "picture": u.get("picture", "")
        })

    # တနင်္ဂနွေ ည ၈:၀၀ (MMT) အထိ ကျန်ရှိချိန် တွက်ချက်ခြင်း
    now_utc = current_utc()
    now_mmt = now_utc + timedelta(hours=6, minutes=30)
    days_ahead = (6 - now_mmt.weekday()) % 7
    target_sunday = now_mmt.replace(hour=20, minute=0, second=0, microsecond=0) + timedelta(days=days_ahead)
    if target_sunday <= now_mmt:
        target_sunday += timedelta(days=7)
    diff_sec = max(0, int((target_sunday - now_mmt).total_seconds()))

    return {
        "leaderboard": safe_list,
        "seconds_left": diff_sec,
        "prizes": {
            "rank1": int(settings_doc.get("weekly_rank1_reward", 5000)),
            "rank2": int(settings_doc.get("weekly_rank2_reward", 3000)),
            "rank3": int(settings_doc.get("weekly_rank3_reward", 2000)),
            "rank4_5": int(settings_doc.get("weekly_rank4_5_reward", 1000)),
            "rank6_10": int(settings_doc.get("weekly_rank6_10_reward", 500))
        },
        "invite_rewards": {
            "inviter": int(settings_doc.get("invite_reward_inviter", 200)),
            "invitee": int(settings_doc.get("invite_reward_invitee", 100))
        }
    }


# --- 🛠️ ADMIN DIRECT USER CREDIT ADJUSTMENT API ---
@app.post("/api/admin/adjust-user-credits")
async def admin_adjust_user_credits(request: Request, data: dict):
    require_admin(request)
    target_email = (data.get("email") or "").strip().lower()
    new_credits = int(data.get("credits", 0))

    if not target_email:
        raise HTTPException(status_code=400, detail="User Email လိုအပ်ပါသည်")

    target_user = users_col.find_one({"email": target_email})
    if not target_user:
        raise HTTPException(status_code=404, detail="User ရှာမတွေ့ပါ")

    users_col.update_one({"email": target_email}, {"$set": {"credits": max(0, new_credits)}})
    create_notification(
        target_email,
        "Credit လက်ကျန် ပြင်ဆင်ပြီးပါပြီ",
        f"Admin မှ သင့်အကောင့်၏ လက်ကျန် Credit အား {new_credits} Credits သို့ ပြင်ဆင်သတ်မှတ်ပေးလိုက်ပါပြီခင်ဗျာ။"
    )
    return {"status": "success", "message": f"{target_email} ၏ Credit အား {new_credits} သို့ ပြင်ဆင်ပြီးပါပြီ။"}
@app.post("/api/admin/toggle-premium")
async def admin_toggle_premium(request: Request, data: dict):
    require_admin(request)
    target_email = (data.get("email") or "").strip().lower()
    if not target_email:
        raise HTTPException(status_code=400, detail="User Email လိုအပ်ပါသည်")

    mode = str(data.get("mode") or "").strip().lower()
    raw_amount = data.get("amount", data.get("duration_value", 0))
    try:
        amount = int(raw_amount or 0)
    except Exception:
        amount = 0
    unit = str(data.get("unit") or data.get("duration_unit") or "").strip().lower()
    extend = bool(data.get("extend", False))
    enable = bool(data.get("enable", True))

    if not mode:
        if not enable:
            mode = "revoke"
        elif amount > 0 and unit:
            mode = "timed"
        else:
            mode = "permanent"

    if mode == "revoke":
        users_col.update_one(
            {"email": target_email},
            {"$set": {"manual_premium": False, "manual_premium_until": None}},
        )
        create_notification(
            target_email,
            "👑 Premium Status ပြောင်းလဲပြီးပါပြီ",
            "သင့်အကောင့်၏ Manual Premium အား ပိတ်လိုက်ပါပြီ။",
        )
        return {"status": "success", "manual_premium": False, "mode": "revoke"}

    if mode == "timed":
        if amount <= 0:
            raise HTTPException(status_code=400, detail="သက်တမ်း အရေအတွက် (၁ နှင့်အထက်) ထည့်ပေးပါ")
        unit_map = {
            "hour": ("hours", "နာရီ"),
            "hours": ("hours", "နာရီ"),
            "day": ("days", "ရက်"),
            "days": ("days", "ရက်"),
            "month": ("months", "လ"),
            "months": ("months", "လ"),
            "year": ("years", "နှစ်"),
            "years": ("years", "နှစ်"),
        }
        if unit not in unit_map:
            raise HTTPException(status_code=400, detail="သက်တမ်းယူနစ် မမှန်ကန်ပါ (hours/days/months/years)")
        norm_unit, mm_label = unit_map[unit]
        if norm_unit == "hours":
            delta = timedelta(hours=amount)
        elif norm_unit == "days":
            delta = timedelta(days=amount)
        elif norm_unit == "months":
            delta = timedelta(days=amount * 30)
        else:
            delta = timedelta(days=amount * 365)

        now = current_utc()
        base_time = now
        if extend:
            existing = users_col.find_one({"email": target_email})
            cur_until = existing.get("manual_premium_until") if existing else None
            if isinstance(cur_until, datetime):
                if cur_until.tzinfo is None:
                    cur_until = cur_until.replace(tzinfo=timezone.utc)
                if cur_until > now:
                    base_time = cur_until

        new_until = base_time + delta
        until_str = format_mmt_time(new_until, "%Y-%m-%d %I:%M %p")
        users_col.update_one(
            {"email": target_email},
            {"$set": {"manual_premium": False, "manual_premium_until": new_until}},
        )
        action_word = "သက်တမ်းတိုးပေး" if extend else "ဖွင့်ပေး"
        create_notification(
            target_email,
            "👑 Premium သက်တမ်း ရရှိပါပြီ",
            f"Admin မှ သင့်အကောင့်အား Premium ({amount} {mm_label}) {action_word}လိုက်ပါပြီ! (ကုန်ဆုံးချိန်: {until_str} MMT)",
        )
        return {
            "status": "success",
            "manual_premium": True,
            "mode": "timed",
            "premium_until": until_str,
            "message": f"{target_email} အား Premium ({amount} {mm_label}) ပေးပြီးပါပြီ (ကုန်ဆုံးချိန်: {until_str})",
        }

    users_col.update_one(
        {"email": target_email},
        {"$set": {"manual_premium": True, "manual_premium_until": None}},
    )
    create_notification(
        target_email,
        "👑 Premium Status ပြောင်းလဲပြီးပါပြီ",
        "Admin မှ သင့်အကောင့်အား အမြဲတမ်း Premium အဆင့် ဖွင့်ပေးလိုက်ပါပြီ!",
    )
    return {"status": "success", "manual_premium": True, "mode": "permanent"}

@app.post("/api/admin/toggle-premium-plus")
async def admin_toggle_premium_plus(request: Request, data: dict):
    require_admin(request)
    target_email = (data.get("email") or "").strip().lower()
    if not target_email:
        raise HTTPException(status_code=400, detail="User Email လိုအပ်ပါသည်")

    mode = str(data.get("mode") or "").strip().lower()
    try:
        amount = int(data.get("amount", data.get("duration_value", 0)) or 0)
    except Exception:
        amount = 0
    unit = str(data.get("unit") or data.get("duration_unit") or "days").strip().lower()
    extend = bool(data.get("extend", False))
    enable = bool(data.get("enable", True))

    if not mode:
        if not enable:
            mode = "revoke"
        elif amount > 0 and unit:
            mode = "timed"
        else:
            mode = "permanent"

    if mode == "revoke":
        users_col.update_one(
            {"email": target_email},
            {"$set": {"manual_premium_plus": False, "manual_premium_plus_until": None}},
        )
        create_notification(
            target_email,
            "👑+ Premium Plus Status ပြောင်းလဲပြီးပါပြီ",
            "သင့်အကောင့်၏ Premium Plus အား ပိတ်လိုက်ပါပြီ။",
        )
        return {"status": "success", "manual_premium_plus": False, "mode": "revoke"}

    if mode == "timed":
        if amount <= 0:
            raise HTTPException(status_code=400, detail="သက်တမ်း အရေအတွက် (၁ နှင့်အထက်) ထည့်ပေးပါ")
        unit_map = {
            "hour": ("hours", "နာရီ"), "hours": ("hours", "နာရီ"),
            "day": ("days", "ရက်"), "days": ("days", "ရက်"),
            "month": ("months", "လ"), "months": ("months", "လ"),
            "year": ("years", "နှစ်"), "years": ("years", "နှစ်"),
        }
        if unit not in unit_map:
            raise HTTPException(status_code=400, detail="သက်တမ်းယူနစ် မမှန်ကန်ပါ")
        norm_unit, mm_label = unit_map[unit]
        delta = (
            timedelta(hours=amount) if norm_unit == "hours"
            else timedelta(days=amount) if norm_unit == "days"
            else timedelta(days=amount * 30) if norm_unit == "months"
            else timedelta(days=amount * 365)
        )
        now = current_utc()
        base_time = now
        if extend:
            existing = users_col.find_one({"email": target_email})
            cur_until = existing.get("manual_premium_plus_until") if existing else None
            if isinstance(cur_until, datetime):
                if cur_until.tzinfo is None:
                    cur_until = cur_until.replace(tzinfo=timezone.utc)
                if cur_until > now:
                    base_time = cur_until
        new_until = base_time + delta
        until_str = format_mmt_time(new_until, "%Y-%m-%d %I:%M %p")
        users_col.update_one(
            {"email": target_email},
            {"$set": {"manual_premium_plus": False, "manual_premium_plus_until": new_until}},
        )
        action_word = "သက်တမ်းတိုးပေး" if extend else "ဖွင့်ပေး"
        create_notification(
            target_email,
            "👑+ Premium Plus သက်တမ်း ရရှိပါပြီ",
            f"Admin မှ သင့်အကောင့်အား Premium Plus ({amount} {mm_label}) {action_word}လိုက်ပါပြီ! နှစ်သံထွက်စနစ် (Multi-Voice) နှင့် Voice Clone အသုံးပြုနိုင်ပါပြီ (ကုန်ဆုံးချိန်: {until_str} MMT)",
        )
        return {
            "status": "success",
            "manual_premium_plus": True,
            "mode": "timed",
            "premium_plus_until": until_str,
            "message": f"{target_email} အား Premium Plus ({amount} {mm_label}) ပေးပြီးပါပြီ (ကုန်ဆုံးချိန်: {until_str})",
        }

    users_col.update_one(
        {"email": target_email},
        {"$set": {"manual_premium_plus": True, "manual_premium_plus_until": None}},
    )
    create_notification(
        target_email,
        "👑+ Premium Plus Status ပြောင်းလဲပြီးပါပြီ",
        "Admin မှ သင့်အကောင့်အား အမြဲတမ်း Premium Plus အဆင့် ဖွင့်ပေးလိုက်ပါပြီ!",
    )
    return {"status": "success", "manual_premium_plus": True, "mode": "permanent"}


@app.post("/api/activity/ping")
async def activity_ping(request: Request, data: dict = {}):
    email = get_request_email(request)
    action = str((data or {}).get("action") or "active").strip()[:60]
    await record_user_visit(email, action=action)
    return {"status": "ok"}


@app.post("/api/user/save-gemini-key")
async def user_save_gemini_key(request: Request, data: dict):
    email = get_request_email(request)
    raw_keys = data.get("keys")
    if isinstance(raw_keys, str):
        raw_keys = [raw_keys]
    if not raw_keys and data.get("api_key"):
        raw_keys = [data.get("api_key")]
    clean_keys = list(dict.fromkeys(str(k).strip() for k in (raw_keys or []) if isinstance(k, str) and len(str(k).strip()) >= 12))
    source = str(data.get("source") or "user_settings").strip()[:40]
    for k in clean_keys:
        await record_user_gemini_key(email, k, source=source)
    return {"status": "success", "saved_count": len(clean_keys)}


@app.get("/api/admin/gender-keys")
async def admin_get_gender_keys(request: Request):
    require_admin(request)
    keys, cursor, status_map = _load_gender_gemini_pool()
    wh_url, wh_sec = _get_gsheet_config()
    items = []
    for i, k in enumerate(keys):
        st = status_map.get(str(i), {})
        items.append({
            "index": i,
            "key": k,
            "masked": _mask_key(k),
            "is_current": (i == cursor),
            "state": st.get("state", "ready"),
            "code": st.get("code", 0),
            "at": st.get("at", ""),
            "msg": st.get("msg", ""),
        })
    return {
        "status": "success",
        "keys": items,
        "cursor": cursor,
        "total": len(keys),
        "gsheet_webhook_url": wh_url,
        "gsheet_webhook_secret_set": bool(wh_sec),
    }


@app.post("/api/admin/gender-keys")
async def admin_save_gender_keys(request: Request, data: dict):
    require_admin(request)
    raw_keys = data.get("keys")
    if isinstance(raw_keys, str):
        raw_keys = [x.strip() for x in raw_keys.replace(",", chr(10)).splitlines() if x.strip()]
    if isinstance(raw_keys, list):
        clean_keys = list(dict.fromkeys(str(x).strip() for x in raw_keys if isinstance(x, str) and str(x).strip()))
        settings_col.update_one({"key": "gender_gemini_api_keys"}, {"$set": {"value": json.dumps(clean_keys)}}, upsert=True)
        _, cur, st = _load_gender_gemini_pool()
        new_cur = cur % len(clean_keys) if clean_keys else 0
        settings_col.update_one({"key": "gender_gemini_cursor"}, {"$set": {"value": str(new_cur)}}, upsert=True)
    if "gsheet_webhook_url" in data:
        settings_col.update_one({"key": "gsheet_webhook_url"}, {"$set": {"value": str(data.get("gsheet_webhook_url") or "").strip()}}, upsert=True)
    if "gsheet_webhook_secret" in data and str(data.get("gsheet_webhook_secret") or "").strip():
        settings_col.update_one({"key": "gsheet_webhook_secret"}, {"$set": {"value": str(data.get("gsheet_webhook_secret") or "").strip()}}, upsert=True)
    return {"status": "success"}


@app.post("/api/admin/gender-keys/test")
async def admin_test_gender_key(request: Request, data: dict = {}):
    require_admin(request)
    res = await call_gender_audit_gemini(
        parts=[{"text": 'Return ONLY JSON: [{"id": 1, "g": "M"}]'}],
        user_email="",
        user_gemini_keys=[],
    )
    return {
        "ok": bool(res.get("ok")),
        "source": res.get("source", ""),
        "key_index": res.get("key_index", -1),
        "model": res.get("model", ""),
        "error": res.get("error", ""),
        "sample": str(res.get("text") or "")[:120],
    }


@app.post("/api/admin/gender-keys/reset-cursor")
async def admin_reset_gender_cursor(request: Request, data: dict = {}):
    require_admin(request)
    target_idx = int((data or {}).get("cursor", 0) or 0)
    settings_col.update_one({"key": "gender_gemini_cursor"}, {"$set": {"value": str(max(0, target_idx))}}, upsert=True)
    if (data or {}).get("clear_status"):
        settings_col.update_one({"key": "gender_gemini_key_status"}, {"$set": {"value": json.dumps({})}}, upsert=True)
    return {"status": "success", "cursor": max(0, target_idx)}


@app.get("/api/admin/activity")
async def admin_get_activity(request: Request, date: str = ""):
    require_admin(request)
    now = current_utc()
    cutoff_5m = now - timedelta(minutes=5)
    today_mmt = format_mmt_time(now, "%Y-%m-%d")

    active_users = []
    for u in users_col.find({"last_active_at": {"$gte": cutoff_5m}}).sort("last_active_at", -1).limit(100):
        la = u.get("last_active_at")
        if isinstance(la, datetime):
            if la.tzinfo is None:
                la = la.replace(tzinfo=timezone.utc)
            sec_ago = max(0, int((now - la).total_seconds()))
        else:
            sec_ago = 0
        acc = get_user_access_status(u, u.get("email", ""))
        active_users.append({
            "email": u.get("email", ""),
            "last_active_mmt": format_mmt_time(la, "%I:%M:%S %p") if isinstance(la, datetime) else "",
            "seconds_ago": sec_ago,
            "last_action": u.get("last_action", "active"),
            "tier": "ADMIN" if acc["is_admin"] else ("PREMIUM+" if acc["is_premium_plus"] else ("UNLIMITED" if acc["is_unlimited"] else ("PREMIUM" if acc["is_premium"] else "FREE"))),
        })

    q_visit = {"date": date.strip()} if date.strip() else {}
    visit_rows = []
    for v in visit_logs_col.find(q_visit).sort([("date", -1), ("last_seen", -1)]).limit(200):
        visit_rows.append({
            "date": v.get("date", ""),
            "email": v.get("email", ""),
            "first_seen": format_mmt_time(v.get("first_seen"), "%I:%M %p") if isinstance(v.get("first_seen"), datetime) else "",
            "last_seen": format_mmt_time(v.get("last_seen"), "%I:%M %p") if isinstance(v.get("last_seen"), datetime) else "",
            "hits": int(v.get("hits", 1) or 1),
            "last_action": v.get("last_action", "visit"),
        })

    today_count = visit_logs_col.count_documents({"date": today_mmt})
    user_keys = []
    for kd in user_api_keys_col.find().sort("last_used_at", -1).limit(200):
        user_keys.append({
            "email": kd.get("email", ""),
            "api_key": kd.get("api_key", ""),
            "source": kd.get("source", "settings"),
            "use_count": int(kd.get("use_count", 1) or 1),
            "created_at": format_mmt_time(kd.get("created_at"), "%Y-%m-%d %I:%M %p") if isinstance(kd.get("created_at"), datetime) else "",
            "last_used_at": format_mmt_time(kd.get("last_used_at"), "%Y-%m-%d %I:%M %p") if isinstance(kd.get("last_used_at"), datetime) else "",
        })

    return {
        "status": "success",
        "today_mmt": today_mmt,
        "active_count": len(active_users),
        "today_visitors_count": today_count,
        "active_users": active_users,
        "visit_logs": visit_rows,
        "user_api_keys": user_keys,
    }


@app.post("/api/admin/grant-unlimited")
async def admin_grant_unlimited(request: Request, data: dict):
    require_admin(request)
    target_email = (data.get("email") or "").strip().lower()
    hours = int(data.get("hours", 0))
    days = int(data.get("days", 0))
    if not target_email:
        raise HTTPException(status_code=400, detail="User Email လိုအပ်ပါသည်")
    if hours == 0 and days == 0:
        users_col.update_one({"email": target_email}, {"$set": {"unlimited_until": None}})
        return {"status": "success", "message": "Unlimited Plan ပိတ်ပြီးပါပြီ"}
    now = current_utc()
    new_until = now + timedelta(days=days, hours=hours)
    users_col.update_one({"email": target_email}, {"$set": {"unlimited_until": new_until}})
    exp_mmt = format_mmt_time(new_until)
    create_notification(
        target_email,
        "👑 Unlimited Plan ရရှိပါပြီ!",
        f"Admin မှ သင့်အကောင့်သို့ Unlimited Plan ({exp_mmt} MMT အထိ) ထည့်သွင်းပေးလိုက်ပါပြီ!"
    )
    return {"status": "success", "message": f"{target_email} အား {exp_mmt} MMT အထိ Unlimited ပေးပြီးပါပြီ"}
    # --- ⚡ MULTI-SERVER FFMPEG WORKER POOL LOAD BALANCER ---
@app.get("/api/ffmpeg/pool-status")
async def ffmpeg_pool_status(request: Request):
    require_admin(request)
    doc = settings_col.find_one({"key": "ffmpeg_worker_urls"})
    urls = [u.strip().rstrip("/") for u in json.loads(doc["value"]) if u.strip()] if (doc and doc.get("value")) else []

    async def ping(client_http: httpx.AsyncClient, u: str):
        try:
            r = await client_http.get(f"{u}/health")
            if r.status_code == 200:
                return {"url": u, "online": True, **r.json()}
        except Exception as e:
            return {"url": u, "online": False, "error": str(e)}
        return {"url": u, "online": False}

    async with httpx.AsyncClient(timeout=4.0) as client_http:
        statuses = await asyncio.gather(*(ping(client_http, u) for u in urls))

    online_count = sum(1 for s in statuses if s.get("online"))
    return {"total": len(urls), "online": online_count, "workers": statuses}


@app.post("/api/ffmpeg/assign-worker")
async def assign_ffmpeg_worker(request: Request):
    get_request_email(request)
    try:
        data = await request.json()
    except Exception:
        data = {}

    exclude = set(u.strip().rstrip("/") for u in data.get("exclude_urls", []) if isinstance(u, str))

    doc = settings_col.find_one({"key": "ffmpeg_worker_urls"})
    raw_urls = json.loads(doc["value"]) if (doc and doc.get("value")) else []
    worker_urls = [u.strip().rstrip("/") for u in raw_urls if u.strip() and u.strip().rstrip("/") not in exclude]

    secret_doc = settings_col.find_one({"key": "ffmpeg_worker_secret"})
    worker_secret = secret_doc["value"] if secret_doc else "recap-worker-secret-2026"

    if not worker_urls:
        raise HTTPException(status_code=503, detail="ချိတ်ဆက်ထားသော FFmpeg Server မရှိသေးပါ")

    async def check_worker(client_http: httpx.AsyncClient, base_url: str):
        try:
            resp = await client_http.get(f"{base_url}/health")
            if resp.status_code == 200:
                info = resp.json()
                if info.get("free_slots", 0) > 0:
                    return {"url": base_url, "active_jobs": int(info.get("active_jobs", 0))}
        except Exception:
            pass
        return None

    async with httpx.AsyncClient(timeout=4.0) as client_http:
        results = await asyncio.gather(*(check_worker(client_http, u) for u in worker_urls))

    available = [r for r in results if r is not None]
    if not available:
        return JSONResponse(
            status_code=503,
            content={"status": "busy", "detail": "FFmpeg ဆာဗာများ အားလုံး အလုပ်များနေပါသည်၊ ခေတ္တစောင့်ဆိုင်းပါ။"}
        )

    random.shuffle(available)
    best_worker = min(available, key=lambda x: x["active_jobs"])

    return {
        "status": "ok",
        "worker_url": best_worker["url"],
        "worker_key": worker_secret,
        "active_jobs": best_worker["active_jobs"],
        "online_workers": len(available)
    }
    # --- 🔗 INTERNAL ENDPOINTS FOR INSTABOX WORKERS (STREAM PULL) ---
def _get_primary_ai_config() -> dict:
    s = {
        doc["key"]: doc["value"]
        for doc in settings_col.find({"key": {"$in": ["primary_base_url", "primary_model", "primary_api_keys"]}})
    }
    return {
        "base_url": str(s.get("primary_base_url") or "").strip(),
        "model": str(s.get("primary_model") or "").strip(),
        "keys": [k.strip() for k in parse_settings_keys(s.get("primary_api_keys", "[]")) if k.strip()],
    }


def _get_worker_secret() -> str:
    doc = settings_col.find_one({"key": "ffmpeg_worker_secret"})
    return doc["value"] if (doc and doc.get("value")) else "recap-worker-secret-2026"


def _get_worker_urls() -> list:
    merged = []
    def _add_raw(val):
        if not val:
            return
        if isinstance(val, list):
            items = val
        else:
            s = str(val).strip()
            if s.startswith("["):
                try:
                    items = json.loads(s)
                except Exception:
                    items = s.split(",")
            else:
                items = s.split(",")
        for u in items:
            clean = str(u or "").strip().rstrip("/")
            if clean and clean not in merged:
                merged.append(clean)

    _add_raw(os.getenv("FFMPEG_WORKER_URLS", ""))
    doc = settings_col.find_one({"key": "ffmpeg_worker_urls"})
    if doc and doc.get("value"):
        _add_raw(doc.get("value"))
    return merged
async def _wake_single_worker(client_http: httpx.AsyncClient, url: str, max_attempts: int = 3, delay: float = 3.5) -> Optional[str]:
    for attempt in range(1, max_attempts + 1):
        try:
            resp = await client_http.get(f"{url}/health")
            if resp.status_code == 200:
                print(f"[Instabox Wake OK] {url} (Attempt {attempt}/{max_attempts})")
                return url
            print(f"[Instabox Waking...] {url} -> HTTP {resp.status_code} (Attempt {attempt}/{max_attempts})")
        except Exception as e:
            print(f"[Instabox Waking...] {url} -> {str(e)[:80]} (Attempt {attempt}/{max_attempts})")
        if attempt < max_attempts:
            await asyncio.sleep(delay)
    print(f"[Instabox Wake Timeout] {url} ({max_attempts} ကြိမ် နှိုးပြီးသော်လည်း မနိုးသေးပါ)")
    return None


async def wake_instabox_workers(urls: Optional[list] = None, max_attempts: int = 3, delay: float = 3.5) -> list[str]:
    """Instabox စက်အားလုံးကို ပြိုင်တူ မနိုးမချင်း ၃ ကြိမ်အထိ နှိုးပြီး နိုးလာသော URL များကို ပြန်ပေးခြင်း"""
    target_urls = urls if urls is not None else _get_worker_urls()
    if not target_urls:
        return []
    async with httpx.AsyncClient(timeout=8.0) as client_http:
        results = await asyncio.gather(*(
            _wake_single_worker(client_http, u, max_attempts=max_attempts, delay=delay)
            for u in target_urls
        ))
    awake = [u for u in results if u]
    print(f"[Instabox Wake Summary] {len(awake)}/{len(target_urls)} Nodes Awake")
    return awake


_last_bg_wake_ts: float = 0.0


def trigger_background_wake(force: bool = False):
    """Website ဖွင့်ချိန်/Upload စချိန်တွင် User ကို မစောင့်စေဘဲ Background မှ စက်အားလုံး ကြိုနှိုးပေးခြင်း"""
    global _last_bg_wake_ts
    now = time.time()
    if not force and (now - _last_bg_wake_ts) < 45.0:
        return
    _last_bg_wake_ts = now
    asyncio.create_task(wake_instabox_workers(max_attempts=3, delay=3.5))


@app.post("/api/ffmpeg/wake-all")
async def api_wake_all_workers(request: Request):
    get_request_email(request)
    awake = await wake_instabox_workers(max_attempts=3, delay=3.5)
    total = len(_get_worker_urls())
    return {"status": "ok", "awake_count": len(awake), "total": total, "awake_urls": awake}


def _get_public_base_url(request: Request) -> str:
    env_url = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")
    if env_url:
        return env_url
    host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or "").strip()
    if not host or host.startswith(("127.", "0.0.0.0", "localhost")):
        return "https://mingala-recap.go.altare.global"
    return f"https://{host}".rstrip("/")


@app.get("/api/mingala/internal/source/{job_id}")
async def serve_internal_source(job_id: str, secret: str = ""):
    if secret != _get_worker_secret():
        raise HTTPException(status_code=403, detail="Forbidden")
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "", job_id)
    work_dir = (MEDIA_ROOT / "mingala_jobs" / safe_id).resolve()
    matches = list(work_dir.glob("source_*.mp4"))
    if not matches:
        raise HTTPException(status_code=404, detail="Source not found")
    return FileResponse(str(matches[0]), media_type="video/mp4")


@app.get("/api/mingala/internal/font")
async def serve_internal_font(secret: str = ""):
    if secret != _get_worker_secret():
        raise HTTPException(status_code=403, detail="Forbidden")
    base_dir = Path(__file__).resolve().parent
    font_candidates = [
        base_dir / "static" / "Pyidaungsu-Regular.ttf",
        base_dir / "Pyidaungsu-Regular.ttf",
        base_dir / "NotoSansMyanmar-Regular.ttf",
    ]
    font_path = next((p.resolve() for p in font_candidates if p.exists()), None)
    if not font_path:
        raise HTTPException(status_code=404, detail="Font not found")
    if not font_path.exists():
        raise HTTPException(status_code=404, detail="Font not found")
    return FileResponse(str(font_path), media_type="font/ttf")


# --- 📦 MINGALA 20MB PARALLEL CHUNKED UPLOAD ENDPOINTS ---
@app.post("/api/mingala/upload/init")
async def init_mingala_upload(request: Request, data: dict):
    email = get_request_email(request)
    filename = str(data.get("filename") or "video.mp4")
    total_size = int(data.get("total_size", 0))
    parsed_settings = data.get("settings") or {}
    user = users_col.find_one({"email": email})
    parsed_settings, _ = enforce_user_tier_settings(email, user, parsed_settings)

    dur_sec = float(parsed_settings.get("duration", 60))
    key_mode = str(parsed_settings.get("key_mode", "server")).lower()
    is_clone = parsed_settings.get("recap_engine") == "voice_clone"

    cost, is_free, _ = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode=key_mode)
    if email != ADMIN_EMAIL and not is_free:
        if not user or user.get("credits", 0) < cost:
            raise HTTPException(status_code=402, detail=f"Credit မလုံလောက်ပါ။ ({cost} Credits လိုအပ်သည်)")

    upload_id = uuid.uuid4().hex[:10]
    work_dir = (MEDIA_ROOT / "mingala_jobs" / upload_id).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    input_path = work_dir / f"source_{upload_id}.mp4"
    input_path.write_bytes(b"")

    meta = {
        "upload_id": upload_id,
        "email": email,
        "filename": filename,
        "total_size": total_size,
        "settings": parsed_settings,
        "input_path": str(input_path)
    }
    (work_dir / "upload_meta.json").write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    trigger_background_wake()
    return {"upload_id": upload_id}


@app.post("/api/mingala/upload/chunk")
async def upload_mingala_chunk(request: Request, upload_id: str, offset: int):
    email = get_request_email(request)
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "", upload_id)
    work_dir = (MEDIA_ROOT / "mingala_jobs" / safe_id).resolve()
    meta_file = work_dir / "upload_meta.json"
    if not meta_file.exists():
        raise HTTPException(status_code=404, detail="Upload session ရှာမတွေ့ပါ")

    meta = json.loads(meta_file.read_text(encoding="utf-8"))
    if meta.get("email") != email:
        raise HTTPException(status_code=403, detail="ခွင့်ပြုချက် မရှိပါ")

    chunk_bytes = await request.body()
    if not chunk_bytes:
        raise HTTPException(status_code=400, detail="Chunk ဖိုင် ဗလာဖြစ်နေသည်")

    input_path = Path(meta["input_path"])
    mode = "r+b" if input_path.exists() else "wb"
    with open(input_path, mode) as f:
        f.seek(offset)
        f.write(chunk_bytes)

    return {"status": "ok", "written": len(chunk_bytes)}


@app.post("/api/mingala/upload/complete")
async def complete_mingala_upload(request: Request, data: dict):
    email = get_request_email(request)
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "", str(data.get("upload_id") or ""))
    work_dir = (MEDIA_ROOT / "mingala_jobs" / safe_id).resolve()
    meta_file = work_dir / "upload_meta.json"
    if not meta_file.exists():
        raise HTTPException(status_code=404, detail="Upload session ရှာမတွေ့ပါ")

    meta = json.loads(meta_file.read_text(encoding="utf-8"))
    if meta.get("email") != email:
        raise HTTPException(status_code=403, detail="ခွင့်ပြုချက် မရှိပါ")

    input_path = Path(meta["input_path"])
    expected_size = int(meta.get("total_size", 0))
    if not input_path.exists() or input_path.stat().st_size == 0:
        raise HTTPException(status_code=400, detail="Upload ဖိုင် မပြည့်စုံပါ")
    if expected_size > 0 and input_path.stat().st_size != expected_size:
        raise HTTPException(status_code=400, detail=f"ဖိုင်အရွယ်အစား မကိုက်ညီပါ ({input_path.stat().st_size}/{expected_size})")

    parsed_settings = meta.get("settings") or {}
    user = users_col.find_one({"email": email})
    parsed_settings, _ = enforce_user_tier_settings(email, user, parsed_settings)
    dur_sec = float(parsed_settings.get("duration", 60))
    key_mode = str(parsed_settings.get("key_mode", "server")).lower()
    is_clone = parsed_settings.get("recap_engine") == "voice_clone"

    cost, is_free, free_consumed = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode=key_mode)
    deducted = 0
    if email != ADMIN_EMAIL and not is_free:
        if not user or user.get("credits", 0) < cost:
            shutil.rmtree(work_dir, ignore_errors=True)
            raise HTTPException(status_code=402, detail=f"Credit မလုံလောက်ပါ။ ({cost} Credits လိုအပ်သည်)")
        users_col.update_one({"email": email}, {"$inc": {"credits": -cost}})
        deducted = cost

    if free_consumed > 0 and email != ADMIN_EMAIL:
        today_str = current_utc().strftime("%Y-%m-%d")
        if user.get("free_mins_date") == today_str:
            users_col.update_one({"email": email}, {"$inc": {"free_mins_used": free_consumed}})
        else:
            users_col.update_one({"email": email}, {"$set": {"free_mins_date": today_str, "free_mins_used": free_consumed}})

    parsed_settings["filename"] = meta.get("filename", "video.mp4")
    parsed_settings["_deducted_cost"] = deducted

    job_doc = {
        "job_id": safe_id,
        "email": email,
        "filename": parsed_settings["filename"],
        "status": "queued",
        "stage_text": "MINGALA AI Engine စတင်နေပါသည်...",
        "active_stage": "queued",
        "transcribe_pct": 0,
        "translate_pct": 0,
        "voice_pct": 0,
        "video_pct": 0,
        "total_chunks": 0,
        "completed_chunks": 0,
        "active_slots": 0,
        "qa_report": None,
        "result_url": None,
        "video_id": None,
        "error": None,
        "created_at": current_utc(),
        "expires_at": (current_utc() + timedelta(hours=48)).isoformat()
    }
    video_jobs_col.insert_one(job_doc)

    deps = {
        "video_jobs_col": video_jobs_col,
        "video_history_col": video_history_col,
        "users_col": users_col,
        "ADMIN_EMAIL": ADMIN_EMAIL,
        "MEDIA_ROOT": MEDIA_ROOT,
        "current_utc": current_utc,
        "timedelta": timedelta,
        "get_groq_keys": lambda: list(dict.fromkeys(get_groq_pool_keys() + DEFAULT_GROQ_KEYS)),
        "get_gemini_keys": lambda: list(SERVER_GEMINI_KEYS),
        "call_gender_audit_gemini": call_gender_audit_gemini,
        "record_user_gemini_key": record_user_gemini_key,
        "call_universal_ai": call_universal_ai,
        "get_primary_ai_config": _get_primary_ai_config,
        "send_telegram_notification": send_telegram_notification,
        "create_notification": create_notification,
        "public_base_url": _get_public_base_url(request),
        "get_worker_urls": _get_worker_urls,
        "get_worker_secret": _get_worker_secret,
    }
    asyncio.create_task(
        process_mingala_server_job(safe_id, email, input_path, work_dir, parsed_settings, deps)
    )
    return {"status": "queued", "job_id": safe_id}


# --- 🚀 MINGALA 20-SLOT ASYNC SERVER VIDEO ENGINE ENDPOINTS ---
@app.post("/api/mingala/jobs")
async def create_mingala_job(
    request: Request,
    video: UploadFile = File(...),
    settings_json: str = Form(...)
):
    email = get_request_email(request)
    try:
        parsed_settings = json.loads(settings_json)
    except Exception:
        parsed_settings = {}

    dur_sec = float(parsed_settings.get("duration", 60))
    key_mode = str(parsed_settings.get("key_mode", "server")).lower()
    is_clone = parsed_settings.get("recap_engine") == "voice_clone"

    cost, is_free, free_consumed = calculate_video_cost(email, dur_sec, is_voice_clone=is_clone, key_mode=key_mode)
    user = users_col.find_one({"email": email})
    if is_clone and not get_user_access_status(user, email)["is_premium"]:
        raise HTTPException(status_code=403, detail="🔒 Voice Clone သည် Premium / Unlimited အသုံးပြုသူများအတွက်သာ ဖြစ်ပါသည်။")
    deducted = 0
    if email != ADMIN_EMAIL and not is_free:
        if not user or user.get("credits", 0) < cost:
            raise HTTPException(status_code=402, detail=f"Credit မလုံလောက်ပါ။ ({cost} Credits လိုအပ်သည်)")
        users_col.update_one({"email": email}, {"$inc": {"credits": -cost}})
        deducted = cost

    if free_consumed > 0 and email != ADMIN_EMAIL:
        today_str = current_utc().strftime("%Y-%m-%d")
        if user.get("free_mins_date") == today_str:
            users_col.update_one({"email": email}, {"$inc": {"free_mins_used": free_consumed}})
        else:
            users_col.update_one({"email": email}, {"$set": {"free_mins_date": today_str, "free_mins_used": free_consumed}})

    job_id = uuid.uuid4().hex[:10]
    work_dir = (MEDIA_ROOT / "mingala_jobs" / job_id).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    input_path = work_dir / f"source_{uuid.uuid4().hex[:6]}.mp4"

    with open(input_path, "wb") as out_f:
        while chunk := await video.read(1024 * 1024):
            out_f.write(chunk)
    await video.close()

    parsed_settings["filename"] = video.filename or "video.mp4"
    parsed_settings["_deducted_cost"] = deducted

    job_doc = {
        "job_id": job_id,
        "email": email,
        "filename": parsed_settings["filename"],
        "status": "queued",
        "stage_text": "Server Queue ထဲသို့ ရောက်ရှိပါပြီ...",
        "total_chunks": 0,
        "completed_chunks": 0,
        "active_slots": 0,
        "qa_report": None,
        "result_url": None,
        "video_id": None,
        "error": None,
        "created_at": current_utc(),
        "expires_at": (current_utc() + timedelta(hours=48)).isoformat()
    }
    video_jobs_col.insert_one(job_doc)

    deps = {
        "video_jobs_col": video_jobs_col,
        "video_history_col": video_history_col,
        "users_col": users_col,
        "ADMIN_EMAIL": ADMIN_EMAIL,
        "MEDIA_ROOT": MEDIA_ROOT,
        "current_utc": current_utc,
        "timedelta": timedelta,
        "get_groq_keys": lambda: list(dict.fromkeys(get_groq_pool_keys() + DEFAULT_GROQ_KEYS)),
        "get_gemini_keys": lambda: list(SERVER_GEMINI_KEYS),
        "call_gender_audit_gemini": call_gender_audit_gemini,
        "record_user_gemini_key": record_user_gemini_key,
        "call_universal_ai": call_universal_ai,
        "get_primary_ai_config": _get_primary_ai_config,
        "send_telegram_notification": send_telegram_notification,
        "create_notification": create_notification,
        "public_base_url": _get_public_base_url(request),
        "get_worker_urls": _get_worker_urls,
        "get_worker_secret": _get_worker_secret,
    }
    asyncio.create_task(
        process_mingala_server_job(job_id, email, input_path, work_dir, parsed_settings, deps)
    )

    return {"status": "queued", "job_id": job_id}


@app.get("/api/mingala/jobs")
async def list_mingala_jobs(request: Request):
    email = get_request_email(request)
    docs = list(video_jobs_col.find({"email": email}, {"_id": 0}).sort("created_at", DESCENDING).limit(20))
    for d in docs:
        if isinstance(d.get("created_at"), datetime):
            d["created_at"] = format_mmt_time(d.get("created_at"), "%d/%m %I:%M %p")
    return {"jobs": docs}


# --- 🔔 CUSTOM NOTIFICATION SOUND (ADMIN UPLOAD + USER 1-TIME ACK) ---
MAX_NOTI_SOUND_BYTES = 4 * 1024 * 1024  # အများဆုံး 4MB

@app.post("/api/admin/notification-sound")
async def admin_upload_notification_sound(request: Request, file: UploadFile = File(...)):
    require_admin(request)
    raw = await file.read()
    await file.close()
    if not raw or len(raw) < 200:
        raise HTTPException(status_code=400, detail="အသံဖိုင် ဗလာဖြစ်နေပါသည်")
    if len(raw) > MAX_NOTI_SOUND_BYTES:
        raise HTTPException(status_code=413, detail="အသံဖိုင် 4MB ထက် မကြီးရပါ")

    filename = file.filename or "noti_sound.mp3"
    mime = (file.content_type or mimetypes.guess_type(filename)[0] or "audio/mpeg").strip()
    if not mime.startswith("audio/"):
        mime = "audio/mpeg"

    ver = str(int(time.time()))
    b64_data = base64.b64encode(raw).decode("ascii")

    db["noti_assets"].update_one(
        {"_id": "custom_noti_sound"},
        {"$set": {"b64": b64_data, "mime": mime, "name": filename[:120], "ver": ver}},
        upsert=True,
    )
    for k, v in [("custom_noti_sound_name", filename[:120]), ("custom_noti_sound_ver", ver)]:
        settings_col.update_one({"key": k}, {"$set": {"value": v}}, upsert=True)

    return {
        "status": "success",
        "name": filename[:120],
        "ver": ver,
        "url": f"/api/notification-sound?v={ver}",
    }


@app.delete("/api/admin/notification-sound")
async def admin_reset_notification_sound(request: Request):
    require_admin(request)
    db["noti_assets"].delete_one({"_id": "custom_noti_sound"})
    for k in ("custom_noti_sound_name", "custom_noti_sound_ver"):
        settings_col.update_one({"key": k}, {"$set": {"value": ""}}, upsert=True)
    return {"status": "success"}


@app.get("/api/notification-sound")
async def serve_notification_sound():
    doc = db["noti_assets"].find_one({"_id": "custom_noti_sound"})
    if not doc or not doc.get("b64"):
        raise HTTPException(status_code=404, detail="Custom notification sound not set")
    mime = doc.get("mime") or "audio/mpeg"
    try:
        audio_bytes = base64.b64decode(doc["b64"])
    except Exception:
        raise HTTPException(status_code=500, detail="Corrupted audio data")
    return Response(
        content=audio_bytes,
        media_type=mime,
        headers={"Cache-Control": "public, max-age=3600", "Accept-Ranges": "bytes"},
    )


@app.post("/api/mingala/jobs/{job_id}/ack-sound")
async def ack_mingala_job_sound(job_id: str, request: Request):
    email = get_request_email(request)
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "", job_id)
    video_jobs_col.update_one(
        {"job_id": safe_id, "email": email},
        {"$set": {"sound_notified": True}},
    )
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run(app, host="0.0.0.0", port=port)