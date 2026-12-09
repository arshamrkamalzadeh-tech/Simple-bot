# -*- coding: utf-8 -*-
"""
ربات فروش ساده (سروش پلاس)
--------------------------------------------------
- فقط یک نوع کانفیگ: X-Ray
- شارژ کیف پول: ⚡ کارت‌به‌کارت فوری خودکار (mode2 فروشگاه covsl) + 🏦 کارت‌به‌کارت با رسید و تایید ادمین
- دکمه‌های کاربر: تست رایگان | خرید | حساب من | شارژ کیف پول
- پنل ادمین داخل خود ربات (دکمه‌ی «پنل ادمین» فقط برای ادمین نمایش داده می‌شه، یا دستور /admin)
- پشتیبانی: کاربر پیام (تیکت) می‌فرسته، ادمین از داخل ربات پاسخ می‌ده یا تیکت رو می‌بنده
- عضویت اجباری در کانال: قبل از استفاده از ربات، عضویت کاربر با «اکانت شخصی ادمین» (یوزربات، کتابخانه‌ی spluspy) چک می‌شه
  (اکانت باید مالک/ادمین کانال باشه؛ لاگین با /gatelogin یا «پنل ادمین ← عضویت اجباری ← اتصال اکانت»)

متغیرهای محیطی لازم:
  BOT_TOKEN            توکن ربات
  CONFIG_KEY           کلید API پنل ساخت کانفیگ
  TURSO_DATABASE_URL   آدرس دیتابیس Turso
  TURSO_AUTH_TOKEN     توکن دیتابیس Turso
  ADMIN_ID             آیدی عددی ادمین (چند ادمین: با کاما جدا کنید)
اختیاری:
  CONFIG_API           (پیش‌فرض https://su.randomatic.ir/api/v1/configs)
  CHANNEL_LINK         کانال پیش‌فرض عضویت اجباری (فقط وقتی از پنل هنوز کانالی ثبت نشده)
  GATE_SYNC_INTERVAL   هر چند ثانیه لیست اعضای کانال تازه بشه (پیش‌فرض 30)
  GATE_VERIFIED_DAYS   کاربرِ قبلاً‌تاییدشده تا چند روز در زمان قطعی اکانت رد می‌شه (پیش‌فرض 7)
شارژ فوری (اختیاری؛ اگه تنظیم نشه فقط کارت‌به‌کارت با رسید فعاله):
  SHOP_USERNAME + SHOP_PASSWORD   حساب مشتری ربات توی فروشگاه (پیشنهادی؛ توکن خودکار تمدید می‌شه)
  SHOP_TOKEN                      یا به‌جاش توکن آماده (۳۰ روزه، دستی باید عوض بشه)
  SHOP_HOST                       (پیش‌فرض skytunnel.covsl.shop)
  SHOP_PROXY                      (اختیاری) پروکسی برای اتصال به فروشگاه اگه سرور ربات مستقیم بهش وصل نمی‌شه
  SHOP_POLL_INTERVAL              هر چند ثانیه وضعیت پرداخت‌ها چک بشه (پیش‌فرض 20)
نیازمندی اضافه: pip install spluspy

نکته: جدول‌ها و کلیدهای settings همون‌هایی هستن که ربات قبلی استفاده می‌کرد
(users, user_configs, orders, topup_requests, free_trials, settings, wallet_log)،
پس موجودی کیف پول و کانفیگ‌های قبلی کاربرها سر جاشون می‌مونن.
"""
import os
import re
import json
import time
import html
import secrets
import hashlib
import threading
import asyncio
import builtins
import getpass
import glob
import inspect
import queue
from collections import deque, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import requests
import turso_serverless

# ---------------------------------------------------------------------------
# تنظیمات اصلی (همه از Environment؛ هیچ کلیدی داخل کد نیست)
# ---------------------------------------------------------------------------
TOKEN = os.getenv("BOT_TOKEN", "").strip()
CONFIG_API = os.getenv("CONFIG_API", "https://su.randomatic.ir/api/v1/configs").strip()
CONFIG_KEY = os.getenv("CONFIG_KEY", "").strip()
TURSO_DATABASE_URL = os.getenv("TURSO_DATABASE_URL", "").strip()
TURSO_AUTH_TOKEN = os.getenv("TURSO_AUTH_TOKEN", "").strip()
ADMIN_IDS = {int(x) for x in re.findall(r"\d+", os.getenv("ADMIN_ID", "48985781"))}
SHOP_HOST = os.getenv("SHOP_HOST", "skytunnel.covsl.shop").strip()
SHOP_TOKEN = os.getenv("SHOP_TOKEN", "").strip()
SHOP_USERNAME = os.getenv("SHOP_USERNAME", "").strip()
SHOP_PASSWORD = os.getenv("SHOP_PASSWORD", "").strip()
SHOP_PROXY = os.getenv("SHOP_PROXY", "").strip()   # اختیاری، مثلاً http://user:pass@host:port یا socks5h://host:port
SHOP_POLL_INTERVAL = max(5, int(os.getenv("SHOP_POLL_INTERVAL", "20") or 20))

_missing = [n for n, v in (("BOT_TOKEN", TOKEN), ("CONFIG_KEY", CONFIG_KEY),
                           ("TURSO_DATABASE_URL", TURSO_DATABASE_URL),
                           ("TURSO_AUTH_TOKEN", TURSO_AUTH_TOKEN)) if not v]
if _missing:
    raise SystemExit("این متغیرهای محیطی تنظیم نشدن: " + ", ".join(_missing))

BASE_URL = "https://api.splus.ir/bot" + TOKEN
_SECRETS = [TOKEN, CONFIG_KEY, TURSO_AUTH_TOKEN, SHOP_TOKEN, SHOP_PASSWORD, SHOP_PROXY]


def log(*args):
    """print که توکن/کلیدها رو از متن لاگ حذف می‌کنه (متن خطای requests معمولاً کل URL شامل توکن رو داره)."""
    text = " ".join(str(a) for a in args)
    for s in _SECRETS:
        if len(s) >= 8:
            text = text.replace(s, "***")
    print(text, flush=True)


def is_admin(uid):
    return uid in ADMIN_IDS


SESSION = requests.Session()
SHOP_SESSION = requests.Session()               # فقط برای فروشگاه (اگه SHOP_PROXY ست باشه از پروکسی رد می‌شه)
if SHOP_PROXY:
    SHOP_SESSION.proxies = {"http": SHOP_PROXY, "https": SHOP_PROXY}
SESSION.mount("https://", requests.adapters.HTTPAdapter(pool_connections=20, pool_maxsize=20))
BG = ThreadPoolExecutor(max_workers=4)          # کارهای پس‌زمینه (پاسخ callback، یادداشت کانفیگ، پیام همگانی)
WORKERS = ThreadPoolExecutor(max_workers=16)    # پردازش آپدیت‌ها

# ---------------------------------------------------------------------------
# دیتابیس (Turso)؛ هر ترد اتصال مخصوص خودش رو داره
# ---------------------------------------------------------------------------
_local = threading.local()


def get_conn():
    conn = getattr(_local, "conn", None)
    if conn is None:
        conn = turso_serverless.connect(TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN)
        conn.close = lambda: None
        _local.conn = conn
    return conn


def reset_conn():
    _local.conn = None


def retry(func):
    """اگر stream دیتابیس به‌خاطر بی‌کاری منقضی شده بود، اتصال تازه می‌سازه و یک بار دیگه تلاش می‌کنه."""
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            m = str(e).lower()
            if "stream not found" in m or "stream_expired" in m or ("404" in m and "stream" in m):
                reset_conn()
                return func(*args, **kwargs)
            raise
    wrapper.__name__ = func.__name__
    return wrapper


def now_iso():
    return datetime.now().isoformat()


@retry
def q(sql, params=(), fetch=None, write=False):
    """اجرای یک کوئری. fetch: 'one' | 'all' | None. اگر write=True کامیت می‌شه و lastrowid برمی‌گرده."""
    t0 = time.time()
    conn = get_conn()
    c = conn.cursor()
    c.execute(sql, params)
    if time.time() - t0 > 1:
        log(f"🐢 DB: {time.time() - t0:.1f}s {sql[:40]}")
    res = None
    if fetch == "one":
        res = c.fetchone()
    elif fetch == "all":
        res = c.fetchall()
    if write:
        conn.commit()
        return getattr(c, "lastrowid", None)
    return res


@retry
def init_db():
    conn = get_conn()
    c = conn.cursor()
    c.execute("CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY, wallet INTEGER DEFAULT 0)")
    c.execute("""CREATE TABLE IF NOT EXISTS user_configs (
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, sub_url TEXT, config_id TEXT,
        gb REAL, label TEXT, days INTEGER, price INTEGER, type TEXT, status TEXT DEFAULT 'active',
        created_at TEXT, expires_at TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, label TEXT, gb REAL, days INTEGER,
        price INTEGER, type TEXT, config_id TEXT, created_at TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS topup_requests (
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, amount INTEGER,
        status TEXT DEFAULT 'pending', created_at TEXT)""")
    c.execute("CREATE TABLE IF NOT EXISTS free_trials (user_id INTEGER PRIMARY KEY)")
    c.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
    c.execute("""CREATE TABLE IF NOT EXISTS tickets (
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, message TEXT,
        status TEXT DEFAULT 'open', admin_reply TEXT, created_at TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS wallet_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, delta INTEGER,
        balance_after INTEGER, reason TEXT, created_at TEXT)""")
    for stmt in (
        "ALTER TABLE users ADD COLUMN username TEXT",
        "ALTER TABLE users ADD COLUMN first_name TEXT",
        "ALTER TABLE users ADD COLUMN joined_at TEXT",
        "ALTER TABLE users ADD COLUMN last_active TEXT",
        "ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0",
        "ALTER TABLE users ADD COLUMN banned_until REAL DEFAULT 0",
        "ALTER TABLE user_configs ADD COLUMN type TEXT",
        "ALTER TABLE user_configs ADD COLUMN status TEXT DEFAULT 'active'",
        "ALTER TABLE topup_requests ADD COLUMN method TEXT DEFAULT 'card'",
        "ALTER TABLE topup_requests ADD COLUMN receipt_file TEXT",
        "ALTER TABLE topup_requests ADD COLUMN shop_id TEXT",
        "ALTER TABLE free_trials ADD COLUMN trial_count INTEGER DEFAULT 1",
        "ALTER TABLE free_trials ADD COLUMN last_at TEXT",
    ):
        try:
            c.execute(stmt)
        except Exception:
            pass  # ستون از قبل هست
    conn.commit()


# ---------------------------------------------------------------------------
# تنظیمات قابل‌تغییر از پنل ادمین (جدول settings، با کش ۶۰ ثانیه‌ای)
# ---------------------------------------------------------------------------
_settings = {}
_settings_ts = 0.0
_settings_lock = threading.Lock()


def _load_settings():
    global _settings, _settings_ts
    with _settings_lock:
        if time.time() - _settings_ts <= 60:
            return
        try:
            rows = q("SELECT key, value FROM settings", fetch="all") or []
            _settings = {r[0]: r[1] for r in rows}
            _settings_ts = time.time()
        except Exception as e:
            log("⚠️ خواندن تنظیمات ناموفق (با مقادیر قبلی/پیش‌فرض ادامه می‌دم):", e)
            _settings_ts = time.time() - 58  # ۲ ثانیه‌ی دیگه دوباره تلاش می‌کنه


def get_setting(key, default=""):
    if time.time() - _settings_ts > 60:
        _load_settings()
    v = _settings.get(key)
    return default if v is None else v


def set_setting(key, value):
    q("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
      (key, str(value)), write=True)
    _settings[key] = str(value)


def s_int(key, default):
    try:
        return int(float(str(get_setting(key, default)).replace(",", "")))
    except Exception:
        return int(default)


def s_float(key, default):
    try:
        return float(str(get_setting(key, default)).replace(",", ""))
    except Exception:
        return float(default)


# مقدارهای مورد استفاده‌ی ربات (کلیدها همون کلیدهای ربات قبلیه، پس مقدارهای قبلی حفظ می‌شن)
def trial_enabled():
    return get_setting("trial_enabled", "1") == "1"


def trial_gb():
    return max(0.01, s_float("trial_gb", 0.1))


def trial_days():
    return max(1, s_int("trial_days", 1))


def trial_max():
    return max(0, s_int("trial_max_per_user", 1))


def price_per_gb():
    v = s_int("price_config", os.getenv("PRICE_PER_GB_CONFIG", "3500"))
    return v if 1 <= v <= 1000000 else 3500


def buy_days():
    return max(1, s_int("default_days", 30))


def gb_options():
    raw = get_setting("gb_options", "5,10,20,30,50,100")
    out = []
    for part in re.split(r"[,\s،]+", raw):
        try:
            v = float(part)
        except ValueError:
            continue
        if 0 < v <= 10000 and v not in out:
            out.append(v)
    return sorted(out)[:12] or [5.0, 10.0, 20.0, 50.0]


def card_number():
    return re.sub(r"\D", "", get_setting("card_number", os.getenv("CARD_NUMBER", "")))


def card_owner():
    return get_setting("card_owner", os.getenv("CARD_OWNER", ""))


def min_topup():
    return max(1000, s_int("min_topup", os.getenv("MIN_TOPUP", "10000")))


def support_enabled():
    return get_setting("support", "1") == "1"


def ticket_max_open():
    return max(0, s_int("ticket_max_open", 3))


def ticket_max_chars():
    return max(0, s_int("ticket_max_chars", 1500))


def gate_enabled():
    return get_setting("gate_enabled", "1") == "1"


def gate_fail_open():
    return get_setting("gate_fail_open", "1") == "1"


MAX_TOPUP = 100_000_000
DEFAULT_WELCOME = "سلام 👋\nبه ربات فروش خوش آمدید.\nیکی از گزینه‌های زیر را انتخاب کنید:"


def fmt_gb(x):
    return ("%g" % x)


def money(n):
    return f"{int(n):,}"


# ---------------------------------------------------------------------------
# تاریخ شمسی (بدون پکیج جانبی)
# ---------------------------------------------------------------------------
def gregorian_to_jalali(gy, gm, gd):
    g_d_m = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334]
    gy2 = gy + 1 if gm > 2 else gy
    days = (355666 + (365 * gy) + ((gy2 + 3) // 4) - ((gy2 + 99) // 100)
            + ((gy2 + 399) // 400) + gd + g_d_m[gm - 1])
    jy = -1595 + (33 * (days // 12053))
    days %= 12053
    jy += 4 * (days // 1461)
    days %= 1461
    if days > 365:
        jy += (days - 1) // 365
        days = (days - 1) % 365
    if days < 186:
        jm, jd = 1 + days // 31, 1 + (days % 31)
    else:
        jm, jd = 7 + (days - 186) // 30, 1 + ((days - 186) % 30)
    return jy, jm, jd


def jdate(dt):
    jy, jm, jd = gregorian_to_jalali(dt.year, dt.month, dt.day)
    return f"{jy:04d}/{jm:02d}/{jd:02d}"


def now_iran():
    return datetime.utcnow() + timedelta(hours=3, minutes=30)


# ---------------------------------------------------------------------------
# API سروش
# ---------------------------------------------------------------------------
def api(method, payload=None, timeout=15):
    t0 = time.time()
    try:
        r = SESSION.post(f"{BASE_URL}/{method}", json=payload or {}, timeout=timeout)
        j = r.json()
        if time.time() - t0 > 2:
            log(f"🐢 API {method}: {time.time() - t0:.1f}s")
        if not j.get("ok"):
            log("⚠️ API", method, j)
        return j
    except Exception as e:
        log("⚠️ API", method, "استثنا:", e)
        return {"ok": False}


def btn(text, data):
    return {"text": text, "callback_data": data}


def ikb(rows):
    return {"inline_keyboard": rows}


def send(chat_id, text, kb=None, parse_mode="HTML"):
    payload = {"chat_id": chat_id, "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if kb:
        payload["reply_markup"] = json.dumps(kb)
    j = api("sendMessage", payload)
    if not j.get("ok") and parse_mode and "pars" in str(j.get("description", "")).lower():
        payload.pop("parse_mode", None)       # متنی که ادمین نوشته تگ HTML خراب داشته؛ ساده می‌فرستیم
        j = api("sendMessage", payload)
    return j


def edit(chat_id, mid, text, kb=None):
    """True اگر پیام ویرایش شد (یا متنش همون بود)."""
    payload = {"chat_id": chat_id, "message_id": mid, "text": text, "parse_mode": "HTML"}
    if kb:
        payload["reply_markup"] = json.dumps(kb)
    j = api("editMessageText", payload)
    if j.get("ok"):
        return True
    return "not modified" in str(j.get("description", "")).lower()


def send_photo(chat_id, file_id, caption, kb=None):
    payload = {"chat_id": chat_id, "photo": file_id, "caption": caption, "parse_mode": "HTML"}
    if kb:
        payload["reply_markup"] = json.dumps(kb)
    return api("sendPhoto", payload, timeout=20)


def clear_buttons(chat_id, mid):
    api("editMessageReplyMarkup", {"chat_id": chat_id, "message_id": mid,
                                   "reply_markup": json.dumps({"inline_keyboard": []})})


class Ctx:
    """اطلاعات یک آپدیت: اگه از دکمه اومده باشه، show() همون پیام رو ویرایش می‌کنه."""

    def __init__(self, chat_id, uid, mid=None, username=None, first_name=None):
        self.chat_id, self.uid, self.mid = chat_id, uid, mid
        self.username, self.first_name = username, first_name

    def show(self, text, kb=None):
        if self.mid and edit(self.chat_id, self.mid, text, kb):
            return
        send(self.chat_id, text, kb)

    def send(self, text, kb=None):
        send(self.chat_id, text, kb)


# ---------------------------------------------------------------------------
# کاربر / کیف پول
# ---------------------------------------------------------------------------
_known = set()


@retry
def ensure_user(uid, username=None, first_name=None):
    conn = get_conn()
    c = conn.cursor()
    c.execute("INSERT OR IGNORE INTO users (user_id, wallet, joined_at) VALUES (?, 0, ?)", (uid, now_iso()))
    c.execute("UPDATE users SET username=?, first_name=?, last_active=? WHERE user_id=?",
              (username, first_name, now_iso(), uid))
    conn.commit()
    _known.add(uid)


def get_wallet(uid):
    row = q("SELECT wallet FROM users WHERE user_id=?", (uid,), fetch="one")
    return int(row[0] or 0) if row else 0


@retry
def wallet_add(uid, amount, reason=""):
    """افزایش (یا کاهش با عدد منفی) موجودی + ثبت در wallet_log؛ موجودی جدید رو برمی‌گردونه."""
    conn = get_conn()
    c = conn.cursor()
    c.execute("INSERT OR IGNORE INTO users (user_id, wallet, joined_at) VALUES (?, 0, ?)", (uid, now_iso()))
    c.execute("UPDATE users SET wallet = wallet + ? WHERE user_id=?", (int(amount), uid))
    c.execute("SELECT wallet FROM users WHERE user_id=?", (uid,))
    bal = int(c.fetchone()[0])
    c.execute("INSERT INTO wallet_log (user_id, delta, balance_after, reason, created_at) VALUES (?, ?, ?, ?, ?)",
              (uid, int(amount), bal, reason, now_iso()))
    conn.commit()
    return bal


@retry
def wallet_deduct(uid, amount, reason=""):
    """کسر اتمیک (چک موجودی و کم‌کردن در یک دستور). موجودی جدید یا None اگه موجودی کافی نبود."""
    amount = int(amount)
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("UPDATE users SET wallet = wallet - ? WHERE user_id=? AND wallet >= ? RETURNING wallet",
                  (amount, uid, amount))
        row = c.fetchone()
        ok, bal = row is not None, (int(row[0]) if row else None)
    except Exception as e:
        if "returning" not in str(e).lower() and "syntax" not in str(e).lower():
            raise
        c.execute("UPDATE users SET wallet = wallet - ? WHERE user_id=? AND wallet >= ?", (amount, uid, amount))
        ok = (getattr(c, "rowcount", 0) or 0) > 0
        bal = None
        if ok:
            c.execute("SELECT wallet FROM users WHERE user_id=?", (uid,))
            bal = int(c.fetchone()[0])
    if ok:
        c.execute("INSERT INTO wallet_log (user_id, delta, balance_after, reason, created_at) VALUES (?, ?, ?, ?, ?)",
                  (uid, -amount, bal, reason, now_iso()))
    conn.commit()
    return bal if ok else None


_ban_cache = {}


def is_banned(uid):
    if is_admin(uid):
        return False
    hit = _ban_cache.get(uid)
    if hit and time.time() - hit[1] < 30:
        return hit[0]
    banned = False
    try:
        row = q("SELECT banned, banned_until FROM users WHERE user_id=?", (uid,), fetch="one")
        if row and int(row[0] or 0) == 1:
            until = float(row[1] or 0)
            banned = until == 0 or until > time.time()
    except Exception as e:
        log("⚠️ چک بن:", e)
    _ban_cache[uid] = (banned, time.time())
    return banned


def set_banned(uid, banned):
    q("INSERT INTO users (user_id, wallet, joined_at, banned, banned_until) VALUES (?, 0, ?, ?, 0) "
      "ON CONFLICT(user_id) DO UPDATE SET banned=excluded.banned, banned_until=0",
      (uid, now_iso(), 1 if banned else 0), write=True)
    _ban_cache.pop(uid, None)


# ---------------------------------------------------------------------------
# کانفیگ (فقط X-Ray)
# ---------------------------------------------------------------------------
def make_config(gb, label, days):
    try:
        res = SESSION.post(CONFIG_API, headers={"Authorization": "Bearer " + CONFIG_KEY},
                           json={"gb": gb, "label": label, "expiryDays": days, "proto": "xray"},
                           timeout=(4, 20))
        if res.status_code in (200, 201):
            data = res.json()
            return {"success": True, "sub_url": data.get("subUrl"),
                    "config_id": data.get("id") or data.get("uuid") or data.get("username")}
        err = None
        try:
            body = res.json()
            err = body.get("error") or body.get("message") or body.get("code")
        except Exception:
            body = res.text[:300]
        log("⚠️ خطای ساخت کانفیگ، کد", res.status_code, body)
        return {"success": False, "error_code": err}
    except Exception as e:
        log("⚠️ استثنا در ساخت کانفیگ:", e)
        return {"success": False, "error_code": None}


def set_config_note(config_id, note):
    if not config_id:
        return
    try:
        SESSION.put(f"{CONFIG_API}/{config_id}/note",
                    headers={"Authorization": "Bearer " + CONFIG_KEY, "Content-Type": "application/json"},
                    json={"note": note}, timeout=(4, 8))
    except Exception as e:
        log("⚠️ ثبت یادداشت کانفیگ:", e)


def build_note(uid, username, price):
    dt = now_iran()
    who = ("@" + username) if username else "بدون یوزرنیم"
    return f"{jdate(dt)} {dt.strftime('%H:%M:%S')} | آیدی: {uid} | {who} | مبلغ: {money(price)} تومان"


@retry
def save_config(uid, sub_url, config_id, gb, label, days, price):
    conn = get_conn()
    c = conn.cursor()
    created = datetime.now()
    c.execute("""INSERT INTO user_configs (user_id, sub_url, config_id, gb, label, days, price, type, created_at, expires_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'config', ?, ?)""",
              (uid, sub_url, config_id, gb, label, days, price, created.isoformat(),
               (created + timedelta(days=days)).isoformat()))
    if price > 0:
        c.execute("INSERT INTO orders (user_id, label, gb, days, price, type, config_id, created_at) "
                  "VALUES (?, ?, ?, ?, ?, 'config', ?, ?)",
                  (uid, label, gb, days, price, config_id, created.isoformat()))
    conn.commit()


def get_configs(uid, limit=8):
    return q("SELECT sub_url, gb, label, days, price, expires_at FROM user_configs "
             "WHERE user_id=? AND (status IS NULL OR status != 'deleted') ORDER BY id DESC LIMIT ?",
             (uid, limit), fetch="all") or []


def count_configs(uid):
    row = q("SELECT COUNT(*) FROM user_configs WHERE user_id=? AND (status IS NULL OR status != 'deleted')",
            (uid,), fetch="one")
    return int(row[0]) if row else 0


# ---------------------------------------------------------------------------
# تست رایگان
# ---------------------------------------------------------------------------
TRIAL_USED_CODES = ("trial_already_used", "trial_used", "already_used", "already_received", "free_trial_used")
_label_lock = threading.Lock()


def trial_info(uid):
    row = q("SELECT COALESCE(trial_count, 1), last_at FROM free_trials WHERE user_id=?", (uid,), fetch="one")
    return int(row[0] or 0) if row else 0


def trial_add(uid):
    q("INSERT INTO free_trials (user_id, trial_count, last_at) VALUES (?, 1, ?) "
      "ON CONFLICT(user_id) DO UPDATE SET trial_count = COALESCE(trial_count, 1) + 1, last_at = excluded.last_at",
      (uid, now_iso()), write=True)


def trial_mark_exhausted(uid):
    limit = trial_max()
    if limit > 0:
        q("INSERT INTO free_trials (user_id, trial_count, last_at) VALUES (?, ?, ?) "
          "ON CONFLICT(user_id) DO UPDATE SET trial_count = MAX(COALESCE(trial_count, 1), excluded.trial_count)",
          (uid, limit, now_iso()), write=True)


def next_trial_label():
    """اسم ترتیبی و یکتا: FREE-TEST-1، FREE-TEST-2، ..."""
    with _label_lock:
        row = q("SELECT value FROM settings WHERE key='trial_label_counter'", fetch="one")
        n = (int(row[0]) if row and row[0] else 0) + 1
        set_setting("trial_label_counter", n)
        return f"{get_setting('trial_label', 'FREE-TEST') or 'FREE-TEST'}-{n}", n


def release_trial_number(n):
    with _label_lock:
        q("UPDATE settings SET value=? WHERE key='trial_label_counter' AND value=?", (str(n - 1), str(n)), write=True)


def action_trial(ctx):
    uid = ctx.uid
    if not trial_enabled():
        ctx.show("⛔️ تست رایگان در حال حاضر غیرفعاله.", ikb([[btn("🏠 منو", "menu")]]))
        return
    mx = trial_max()
    if mx > 0 and trial_info(uid) >= mx:
        ctx.show("⚠️ شما قبلاً از تست رایگان استفاده کرده‌اید.", ikb([[btn("🛒 خرید", "buy"), btn("🏠 منو", "menu")]]))
        return
    gb, days = trial_gb(), trial_days()
    ctx.show("⏳ در حال ساخت تست رایگان...")
    res, label, number = None, None, None
    for _ in range(5):
        label, number = next_trial_label()
        res = make_config(gb, label, days)
        if res["success"] and res["sub_url"]:
            break
        if "label_duplicate" in str(res.get("error_code") or "").lower():
            continue
        release_trial_number(number)
        break
    if res and res["success"] and res["sub_url"]:
        trial_add(uid)
        try:
            save_config(uid, res["sub_url"], res["config_id"], gb, label, days, 0)
            BG.submit(set_config_note, res["config_id"], build_note(uid, ctx.username, 0))
        except Exception as e:
            log("⚠️ ثبت تست ناموفق (کانفیگ ساخته شده و برای کاربر فرستاده می‌شه):", e)
        ctx.send(f"🎁 <b>تست رایگان شما آماده شد</b>\n\n"
                 f"📦 حجم: {fmt_gb(gb)} گیگ\n⏳ مدت: {days} روز\n\n"
                 f"🔗 لینک اشتراک (روی آن بزنید تا کپی شود):\n<code>{html.escape(str(res['sub_url']))}</code>\n\n"
                 "این لینک را در برنامه‌ی کلاینت (مثل V2Pro، v2rayNG، Streisand) به‌عنوان Subscription وارد کنید.",
                 ikb([[btn("🛒 خرید", "buy"), btn("🏠 منو", "menu")]]))
    else:
        code = str((res or {}).get("error_code") or "").lower()
        if code and any(k in code for k in TRIAL_USED_CODES):
            trial_mark_exhausted(uid)
            ctx.send("⚠️ شما قبلاً از تست رایگان استفاده کرده‌اید.", ikb([[btn("🏠 منو", "menu")]]))
        else:
            ctx.send("❌ ساخت تست ناموفق بود. کمی بعد دوباره تلاش کنید.", ikb([[btn("🏠 منو", "menu")]]))


# ---------------------------------------------------------------------------
# منوی اصلی
# ---------------------------------------------------------------------------
def main_kb(uid):
    rows = [[btn("🎁 تست رایگان", "trial"), btn("🛒 خرید", "buy")],
            [btn("👤 حساب من", "me"), btn("💳 شارژ کیف پول", "topup")]]
    if support_enabled():
        rows.append([btn("🎧 پشتیبانی", "support")])
    if is_admin(uid):
        rows.append([btn("🛠 پنل ادمین", "adm")])
    return ikb(rows)


def show_menu(ctx):
    ctx.show(get_setting("welcome_text", DEFAULT_WELCOME), main_kb(ctx.uid))


# ---------------------------------------------------------------------------
# خرید
# ---------------------------------------------------------------------------
def action_buy(ctx):
    pg, days = price_per_gb(), buy_days()
    rows, row = [], []
    for g in gb_options():
        row.append(btn(f"{fmt_gb(g)} گیگ • {money(g * pg)} ت", f"bg:{fmt_gb(g)}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([btn("🏠 منو", "menu")])
    ctx.show(f"🛒 <b>خرید کانفیگ X-Ray</b>\n\n⏳ مدت اعتبار: {days} روز\n"
             f"💰 قیمت هر گیگ: {money(pg)} تومان\n💼 موجودی شما: {money(get_wallet(ctx.uid))} تومان\n\n"
             "حجم مورد نظر را انتخاب کنید:", ikb(rows))


def parse_gb_option(s):
    try:
        g = float(s)
    except ValueError:
        return None
    return g if g in gb_options() else None


def buy_confirm(ctx, g):
    price = int(g * price_per_gb())
    ctx.show(f"🧾 <b>تایید خرید</b>\n\n📦 حجم: {fmt_gb(g)} گیگ\n⏳ مدت: {buy_days()} روز\n"
             f"💰 مبلغ: {money(price)} تومان\n💼 موجودی شما: {money(get_wallet(ctx.uid))} تومان",
             ikb([[btn("✅ تایید و پرداخت", f"bc:{fmt_gb(g)}:{price}")],
                  [btn("⬅️ بازگشت", "buy"), btn("❌ انصراف", "menu")]]))


def buy_do(ctx, g, expected_price):
    uid = ctx.uid
    price, days = int(g * price_per_gb()), buy_days()
    if price != expected_price:           # قیمت بین نمایش و تایید عوض شده
        buy_confirm(ctx, g)
        return
    bal = get_wallet(uid)
    if bal < price:
        ctx.show(f"❌ موجودی کافی نیست.\n\n💰 مبلغ: {money(price)} تومان\n💼 موجودی: {money(bal)} تومان\n"
                 f"➕ کمبود: {money(price - bal)} تومان",
                 ikb([[btn("💳 شارژ کیف پول", "topup")], [btn("🏠 منو", "menu")]]))
        return
    if wallet_deduct(uid, price, "buy_config") is None:
        ctx.show("❌ موجودی کافی نیست.", ikb([[btn("💳 شارژ کیف پول", "topup"), btn("🏠 منو", "menu")]]))
        return
    ok = False
    try:
        ctx.show("⏳ در حال ساخت کانفیگ...")
        res = None
        for _ in range(4):
            label = f"u{uid}-{secrets.token_hex(2)}"
            res = make_config(g, label, days)
            if res["success"] and res["sub_url"]:
                break
            if "label_duplicate" in str(res.get("error_code") or "").lower():
                continue
            break
        if res and res["success"] and res["sub_url"]:
            ok = True
            try:
                save_config(uid, res["sub_url"], res["config_id"], g, label, days, price)
                BG.submit(set_config_note, res["config_id"], build_note(uid, ctx.username, price))
            except Exception as e:
                log("⚠️ ثبت خرید ناموفق (کانفیگ ساخته شده و فرستاده می‌شه):", uid, e)
            exp = jdate(datetime.now() + timedelta(days=days))
            ctx.send(f"✅ <b>خرید با موفقیت انجام شد</b>\n\n📦 حجم: {fmt_gb(g)} گیگ\n⏳ مدت: {days} روز (تا {exp})\n"
                     f"💰 مبلغ: {money(price)} تومان\n\n🔗 لینک اشتراک (روی آن بزنید تا کپی شود):\n"
                     f"<code>{html.escape(str(res['sub_url']))}</code>\n\n"
                     "این لینک را در برنامه‌ی کلاینت (مثل V2Pro، v2rayNG، Streisand) به‌عنوان Subscription وارد کنید.",
                     ikb([[btn("👤 حساب من", "me"), btn("🏠 منو", "menu")]]))
        else:
            ctx.send("❌ ساخت کانفیگ ناموفق بود؛ مبلغ به کیف پولتان برگشت داده شد. کمی بعد دوباره تلاش کنید.",
                     ikb([[btn("🏠 منو", "menu")]]))
    finally:
        if not ok:
            try:
                wallet_add(uid, price, "refund_buy_failed")
            except Exception as e:
                log("⚠️ برگشت پول ناموفق — دستی بررسی شود:", uid, price, e)
                for a in ADMIN_IDS:
                    send(a, f"⚠️ برگشت پول خرید ناموفق کاربر {uid} به مبلغ {money(price)} تومان انجام نشد؛ دستی جبران کنید.",
                         parse_mode=None)


# ---------------------------------------------------------------------------
# حساب من
# ---------------------------------------------------------------------------
def action_me(ctx):
    uid = ctx.uid
    wallet = get_wallet(uid)
    cfgs = get_configs(uid)
    lines = [f"👤 <b>حساب من</b>\n", f"🆔 آیدی عددی: <code>{uid}</code>", f"💼 موجودی کیف پول: {money(wallet)} تومان"]
    if not cfgs:
        lines.append("\nهنوز کانفیگی ندارید.")
    else:
        lines.append(f"\n📦 <b>کانفیگ‌های شما</b> (آخرین {len(cfgs)} مورد):")
        for sub_url, gb, label, days, price, expires_at in cfgs:
            try:
                exp = datetime.fromisoformat(expires_at)
                left = (exp - datetime.now()).total_seconds() / 86400
                exp_txt = (f"تا {jdate(exp)} ({int(left) + 1} روز مانده)" if left > 0 else f"منقضی شده ({jdate(exp)})")
            except Exception:
                exp_txt = "نامشخص"
            lines.append(f"\n🔹 {html.escape(str(label or ''))} • {fmt_gb(gb or 0)} گیگ • {exp_txt}\n"
                         f"<code>{html.escape(str(sub_url or ''))}</code>")
    ctx.show("\n".join(lines), ikb([[btn("🛒 خرید", "buy"), btn("💳 شارژ", "topup")], [btn("🏠 منو", "menu")]]))


# ---------------------------------------------------------------------------
# شارژ کیف پول (فقط کارت‌به‌کارت + رسید)
# ---------------------------------------------------------------------------
_DIGITS = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")


def parse_int(text):
    t = (text or "").translate(_DIGITS)
    t = re.sub(r"[,\s٬،]", "", t)
    return int(t) if re.fullmatch(r"\d{1,12}", t) else None


def parse_float(text):
    t = (text or "").translate(_DIGITS)
    t = re.sub(r"[\s٬،,]", "", t).replace("٫", ".").replace("/", ".")
    return float(t) if re.fullmatch(r"\d{1,9}(\.\d{1,4})?", t) else None


# ---------------------------------------------------------------------------
# شارژ فوری کارت‌به‌کارت (mode2) از طریق Shop API فروشگاه covsl
# ---------------------------------------------------------------------------
_shop_lock = threading.Lock()
_alert_ts = {}
_BAD_STATUSES = {"rejected": "rejected", "expired": "expired", "cancelled": "cancelled",
                 "canceled": "cancelled", "failed": "rejected"}


def shop_enabled():
    return bool(SHOP_TOKEN or (SHOP_USERNAME and SHOP_PASSWORD))


def _alert_admins(key, text, every=600):
    """پیام هشدار به ادمین‌ها (هر کلید حداکثر هر `every` ثانیه یک بار تا اسپم نشه)."""
    now = time.time()
    if now - _alert_ts.get(key, 0) < every:
        return
    _alert_ts[key] = now
    for a in ADMIN_IDS:
        send(a, text, parse_mode=None)


def _dig(obj, names, depth=0):
    """اولین مقدار غیرخالی یکی از کلیدهای names رو توی JSON تودرتو پیدا می‌کنه."""
    if depth > 3:
        return None
    if isinstance(obj, dict):
        for n in names:
            v = obj.get(n)
            if v is not None and v != "" and v != [] and v != {}:
                return v
        for v in obj.values():
            if isinstance(v, (dict, list)):
                r = _dig(v, names, depth + 1)
                if r is not None:
                    return r
    elif isinstance(obj, list):
        for v in obj[:5]:
            r = _dig(v, names, depth + 1)
            if r is not None:
                return r
    return None


def _to_int(v):
    try:
        return int(float(str(v).translate(_DIGITS).replace(",", "").strip()))
    except Exception:
        return None


def _mins_left(iso):
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        return int((dt - datetime.now(dt.tzinfo)).total_seconds() // 60)
    except Exception:
        return None


def _age_hours(created_iso):
    try:
        return (datetime.now() - datetime.fromisoformat(str(created_iso))).total_seconds() / 3600
    except Exception:
        return 0


def shop_login():
    """با username/password لاگین می‌کنه و توکن رو نگه می‌داره. True اگه موفق بود."""
    global SHOP_TOKEN
    if not (SHOP_USERNAME and SHOP_PASSWORD):
        return False
    t0 = time.time()
    try:
        r = SHOP_SESSION.post(f"https://{SHOP_HOST}/api/shopweb/login",
                         headers={"X-Storefront-Host": SHOP_HOST},
                         json={"username": SHOP_USERNAME, "password": SHOP_PASSWORD}, timeout=(30, 60))
        j = r.json()
    except Exception as e:
        log(f"⚠️ shop login ({time.time() - t0:.1f}s):", type(e).__name__)
        return False
    tok = j.get("token") if isinstance(j, dict) else None
    if not tok:
        log("⚠️ shop login ناموفق:", r.status_code, str(j)[:200])
        return False
    SHOP_TOKEN = tok
    _SECRETS.append(tok)
    log(f"✅ shop login ({time.time() - t0:.1f}s)")
    return True


def shop_call(method, path, body=None, timeout=(30, 60)):
    """درخواست به Shop API. خروجی: (status_code, dict). خطای شبکه → (0, {'error':..., 'message':...})."""
    if not SHOP_TOKEN and not shop_login():
        return 0, {"error": "no_token", "message": "توکن فروشگاه تنظیم نشده یا لاگین ناموفق بود"}
    url = f"https://{SHOP_HOST}/api/shopweb{path}"
    for attempt in (1, 2):
        headers = {"X-Storefront-Host": SHOP_HOST, "Content-Type": "application/json",
                   "Authorization": "Bearer " + SHOP_TOKEN}
        t0 = time.time()
        try:
            r = SHOP_SESSION.request(method, url, headers=headers, json=body, timeout=timeout)
        except Exception as e:
            log(f"⚠️ shop {method} {path} ({time.time() - t0:.1f}s):", type(e).__name__)
            return 0, {"error": type(e).__name__, "message": str(e)[:200]}
        try:
            j = r.json()
        except Exception:
            j = {"raw": (r.text or "")[:300]}
        log(f"🛒 shop {method} {path} → {r.status_code} ({time.time() - t0:.1f}s)")
        if r.status_code == 401 and attempt == 1 and SHOP_USERNAME and SHOP_PASSWORD:
            with _shop_lock:
                shop_login()
            continue
        return r.status_code, (j if isinstance(j, dict) else {"data": j})
    return 0, {"error": "unauthorized"}


@retry
def claim_topup_from(req_id, from_status, new_status):
    """درخواست رو اتمیک از from_status به new_status می‌بره (جلوی شارژ دوباره/همزمان). (user_id, amount) یا None."""
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("UPDATE topup_requests SET status=? WHERE id=? AND status=? RETURNING user_id, amount",
                  (new_status, req_id, from_status))
        row = c.fetchone()
    except Exception as e:
        if "returning" not in str(e).lower() and "syntax" not in str(e).lower():
            raise
        c.execute("UPDATE topup_requests SET status=? WHERE id=? AND status=?", (new_status, req_id, from_status))
        row = None
        if (getattr(c, "rowcount", 0) or 0) > 0:
            c.execute("SELECT user_id, amount FROM topup_requests WHERE id=?", (req_id,))
            row = c.fetchone()
    conn.commit()
    return (int(row[0]), int(row[1])) if row else None


def check_topup2(req_id):
    """وضعیت یک شارژ فوری رو از فروشگاه می‌پرسه و اگه نهایی شده بود اعمال می‌کنه.
    خروجی: 'approved' | 'closed' | 'wait' | 'error'"""
    row = q("SELECT user_id, amount, status, shop_id, created_at FROM topup_requests WHERE id=?", (req_id,), fetch="one")
    if not row or row[2] != "wait2" or not row[3]:
        return "closed"
    uid, amount, sid, created = int(row[0]), int(row[1]), str(row[3]), row[4]
    code, j = shop_call("GET", f"/topup/{sid}", timeout=(20, 40))
    st = _status_of(j) if code == 200 else ""
    if code == 404 or (code != 200 and _age_hours(created) > 24):
        st = "expired"
    if st == "approved":
        if not claim_topup_from(req_id, "wait2", "approved"):
            return "closed"
        try:
            bal = wallet_add(uid, amount, f"topup_mode2#{req_id}")
        except Exception as e:
            log("⚠️ افزایش موجودی شارژ فوری ناموفق:", req_id, e)
            q("UPDATE topup_requests SET status='wait2' WHERE id=?", (req_id,), write=True)
            return "error"
        send(uid, f"✅ پرداخت شما تایید و کیف پول شارژ شد.\n\n➕ مبلغ: {money(amount)} تومان\n"
                  f"💼 موجودی جدید: {money(bal)} تومان", ikb([[btn("🛒 خرید", "buy"), btn("🏠 منو", "menu")]]))
        for a in ADMIN_IDS:
            send(a, f"⚡ شارژ فوری خودکار #{req_id}: {money(amount)} تومان برای {uid}", parse_mode=None)
        return "approved"
    if st in _BAD_STATUSES:
        if not claim_topup_from(req_id, "wait2", _BAD_STATUSES[st]):
            return "closed"
        send(uid, f"⚠️ درخواست شارژ فوری شما به مبلغ {money(amount)} تومان انجام نشد ({st}).\n"
                  "اگه پرداخت کردید با پشتیبانی تماس بگیرید.", ikb([[btn("💳 شارژ مجدد", "topup"), btn("🏠 منو", "menu")]]))
        return "closed"
    return "wait"


def _status_of(j):
    v = _dig(j, ("status", "state"))
    return str(v).strip().lower() if v is not None else ""


def shop_poll_loop():
    """هر SHOP_POLL_INTERVAL ثانیه همه‌ی شارژهای فوریِ در انتظار رو از فروشگاه چک می‌کنه."""
    log("🔁 پایش شارژهای فوری (mode2) شروع شد")
    while True:
        try:
            rows = q("SELECT id FROM topup_requests WHERE status='wait2' ORDER BY id LIMIT 30", fetch="all") or []
            for r in rows:
                check_topup2(int(r[0]))
        except Exception as e:
            log("⚠️ shop_poll_loop:", repr(e))
            reset_conn()
        time.sleep(SHOP_POLL_INTERVAL)


def action_topup(ctx):
    if not shop_enabled():
        return action_topup_card(ctx)
    rows = [[btn("⚡ کارت‌به‌کارت فوری (خودکار)", "tm2")]]
    if card_number():
        rows.append([btn("🏦 کارت‌به‌کارت با رسید", "tm1")])
    rows.append([btn("🏠 منو", "menu")])
    ctx.show("💳 <b>شارژ کیف پول</b>\n\nروش پرداخت را انتخاب کنید:", ikb(rows))


def action_topup_m2(ctx):
    steps[ctx.chat_id] = {"step": "topup2_amount", "ts": time.time()}
    ctx.show(f"⚡ <b>شارژ فوری کارت‌به‌کارت</b>\n\nمبلغ شارژ را به <b>تومان</b> بفرستید.\n"
             f"حداقل: {money(min_topup())} تومان", ikb([[btn("❌ انصراف", "cancel")]]))


def topup2_got_amount(ctx, text):
    cancel_kb = ikb([[btn("❌ انصراف", "cancel")]])
    amount = parse_int(text)
    if amount is None:
        return ctx.send("⚠️ فقط عدد بفرستید (مثلاً 50000).", cancel_kb)
    if amount < min_topup():
        return ctx.send(f"⚠️ حداقل مبلغ شارژ {money(min_topup())} تومان است.", cancel_kb)
    if amount > MAX_TOPUP:
        return ctx.send(f"⚠️ حداکثر مبلغ شارژ {money(MAX_TOPUP)} تومان است.", cancel_kb)
    open_n = q("SELECT COUNT(*) FROM topup_requests WHERE user_id=? AND status='wait2'", (ctx.uid,), fetch="one")
    if open_n and int(open_n[0]) >= 2:
        steps.pop(ctx.chat_id, None)
        return ctx.send("⚠️ شما دو درخواست شارژ فوریِ باز دارید. اول پرداختشون رو کامل کنید یا لغو کنید.",
                        ikb([[btn("🏠 منو", "menu")]]))
    ctx.send("⏳ در حال ساخت درخواست پرداخت... (ممکنه چند ثانیه طول بکشه)")
    code, j = shop_call("POST", "/topup/mode2", {"amountToman": amount})
    steps.pop(ctx.chat_id, None)
    sid = _dig(j, ("topupId", "id", "_id")) if code == 200 and j.get("ok") else None
    card = _dig(j, ("card", "cardNumber", "card_number", "cardNo", "pan")) if sid else None
    if not sid or not card:
        raw = json.dumps(j, ensure_ascii=False)[:600]
        log("⚠️ پاسخ mode2 قابل استفاده نبود:", code, raw)
        _alert_admins("m2err", f"⚠️ ساخت شارژ فوری (mode2) ناموفق بود یا شماره کارت نداشت.\nHTTP {code}\n{raw}")
        msg = j.get("message") if code in (400, 409, 429) and isinstance(j.get("message"), str) else None
        return ctx.send("⚠️ ساخت درخواست شارژ فوری الان ممکن نیست." + (f"\n{html.escape(msg)}" if msg else
                        "\nچند دقیقه دیگه دوباره تلاش کنید یا از روش «کارت‌به‌کارت با رسید» استفاده کنید."),
                        ikb([[btn("💳 شارژ کیف پول", "topup"), btn("🏠 منو", "menu")]]))
    holder = _dig(j, ("holder", "cardHolder", "card_holder", "ownerName", "owner", "name"))
    got = _to_int(_dig(j, ("amount", "amountToman", "exactAmount", "payAmount")))
    pay = got or amount
    credit = min(amount, got) if got else amount
    expires = _dig(j, ("expiresAt", "expireAt", "expires"))
    note = _dig(j, ("instructions", "note", "description"))
    req_id = q("INSERT INTO topup_requests (user_id, amount, status, created_at, method, shop_id) "
               "VALUES (?, ?, 'wait2', ?, 'mode2', ?)", (ctx.uid, credit, now_iso(), str(sid)), write=True)
    lines = ["⚡ <b>شارژ فوری کارت‌به‌کارت</b>", "",
             f"💰 <b>دقیقاً</b> این مبلغ را واریز کنید: <b>{money(pay)}</b> تومان",
             f"💳 شماره کارت:\n<code>{html.escape(str(card))}</code>"]
    if holder:
        lines.append(f"👤 به نام: {html.escape(str(holder))}")
    mins = _mins_left(expires) if expires else None
    if mins is not None and mins > 0:
        lines.append(f"⏳ مهلت پرداخت: حدود {mins} دقیقه" if mins < 120 else f"⏳ مهلت پرداخت: حدود {mins // 60} ساعت")
    if note:
        lines.append(f"\nℹ️ {html.escape(str(note))}")
    lines.append("\nبعد از واریز، پرداخت خودکار بررسی و کیف پول شارژ می‌شه (معمولاً چند دقیقه). "
                 "می‌تونید دکمه‌ی «بررسی پرداخت» رو هم بزنید.")
    ctx.send("\n".join(lines), ikb([[btn("🔄 بررسی پرداخت", f"tp2chk:{req_id}")],
                                     [btn("❌ لغو درخواست", f"tp2can:{req_id}"), btn("🏠 منو", "menu")]]))


def _topup2_owned(ctx, rid):
    row = q("SELECT user_id, status FROM topup_requests WHERE id=?", (rid,), fetch="one") if rid else None
    return bool(row and int(row[0]) == ctx.uid and row[1] == "wait2")


def topup2_check_btn(ctx, rid):
    if not _topup2_owned(ctx, rid):
        return ctx.send("ℹ️ این درخواست دیگه باز نیست.", ikb([[btn("🏠 منو", "menu")]]))
    res = check_topup2(rid)
    if res == "wait":
        ctx.send("⏳ هنوز پرداختی برای این درخواست تایید نشده. چند دقیقه بعد دوباره بزنید.",
                 ikb([[btn("🔄 بررسی پرداخت", f"tp2chk:{rid}")], [btn("🏠 منو", "menu")]]))
    elif res == "error":
        ctx.send("⚠️ بررسی انجام نشد؛ کمی بعد دوباره تلاش کنید.", ikb([[btn("🔄 بررسی پرداخت", f"tp2chk:{rid}")]]))


def topup2_cancel(ctx, rid):
    if not _topup2_owned(ctx, rid):
        return ctx.send("ℹ️ این درخواست دیگه باز نیست.", ikb([[btn("🏠 منو", "menu")]]))
    if check_topup2(rid) != "wait":          # شاید همین الان پرداخت شده؛ اول وضعیت واقعی رو اعمال می‌کنیم
        return
    sid = q("SELECT shop_id FROM topup_requests WHERE id=?", (rid,), fetch="one")
    code, j = shop_call("POST", "/topup/cancel", {"topupId": str(sid[0])}, timeout=(20, 40))
    if code != 200:
        log("⚠️ لغو در فروشگاه ناموفق:", code, json.dumps(j, ensure_ascii=False)[:300])
        return ctx.send("⚠️ لغو انجام نشد. اگه پرداخت نکردید، درخواست خودش منقضی می‌شه.",
                        ikb([[btn("🏠 منو", "menu")]]))
    claim_topup_from(rid, "wait2", "cancelled")
    ctx.send("❌ درخواست شارژ فوری لغو شد.", ikb([[btn("💳 شارژ کیف پول", "topup"), btn("🏠 منو", "menu")]]))


def _net_probe(host, port=443):
    """مرحله‌به‌مرحله می‌سنجه کجا گیر می‌کنه: DNS ← TCP ← TLS ← جواب HTTP (بدون پروکسی)."""
    import socket
    import ssl
    out = []
    t0 = time.time()
    try:
        ip = socket.gethostbyname(host)
        out.append(f"DNS ✓ {ip} ({time.time() - t0:.1f}s)")
    except Exception as e:
        return out + [f"DNS ✗ {type(e).__name__}"]
    t0 = time.time()
    try:
        raw = socket.create_connection((ip, port), timeout=10)
        out.append(f"TCP ✓ ({time.time() - t0:.1f}s)")
    except Exception as e:
        return out + [f"TCP ✗ {type(e).__name__}"]
    try:
        t0 = time.time()
        tls = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
        out.append(f"TLS ✓ ({time.time() - t0:.1f}s)")
        t0 = time.time()
        tls.sendall(f"GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode())
        first = tls.recv(24)
        out.append(f"HTTP ✓ {first[:12]!r} ({time.time() - t0:.1f}s)")
    except Exception as e:
        out.append(f"{'HTTP' if 'TLS ✓' in ' '.join(out) else 'TLS'} ✗ {type(e).__name__}")
    finally:
        try:
            raw.close()
        except Exception:
            pass
    return out


def admin_shoptest(ctx):
    """/shoptest (فقط ادمین): اتصال به فروشگاه رو از همین سرور تست می‌کنه، بدون ساخت درخواست شارژ."""
    if not shop_enabled():
        return ctx.send("⚠️ SHOP_TOKEN یا SHOP_USERNAME/SHOP_PASSWORD تنظیم نشده.")
    try:
        my_ip = SESSION.get("https://api.ipify.org", timeout=8).text.strip()
    except Exception:
        my_ip = "؟"
    ctx.send(f"🔎 IP خروجی این سرور: {my_ip}\n" + "\n".join(_net_probe(SHOP_HOST)))
    t0 = time.time()
    c1, j1 = shop_call("GET", "/storefront", timeout=(30, 40))
    t1 = time.time() - t0
    m2 = ((j1.get("payments") or {}).get("mode2") or {}).get("enabled") if c1 == 200 else None
    t0 = time.time()
    c2, j2 = shop_call("GET", "/me", timeout=(30, 40))
    t2 = time.time() - t0
    bal = (j2.get("me") or {}).get("walletToman") if c2 == 200 else None
    ctx.send(f"🛒 تست اتصال به {SHOP_HOST}\n\n/storefront → HTTP {c1} ({t1:.1f}s) | mode2 فعال: {m2}\n"
             f"/me → HTTP {c2} ({t2:.1f}s) | موجودی حساب فروشگاه: {bal}\n"
             + ("" if c1 == 200 and c2 == 200 else f"\nخطا: {html.escape(json.dumps(j2 if c1 == 200 else j1, ensure_ascii=False)[:300])}"))


def action_topup_card(ctx):
    if not card_number():
        ctx.show("⚠️ شماره کارت هنوز تنظیم نشده. لطفاً بعداً تلاش کنید.", ikb([[btn("🏠 منو", "menu")]]))
        return
    steps[ctx.chat_id] = {"step": "topup_amount", "ts": time.time()}
    ctx.show(f"💳 <b>شارژ کیف پول (کارت‌به‌کارت)</b>\n\nمبلغ شارژ را به <b>تومان</b> بفرستید.\n"
             f"حداقل: {money(min_topup())} تومان",
             ikb([[btn("❌ انصراف", "cancel")]]))


def topup_got_amount(ctx, text):
    amount = parse_int(text)
    if amount is None:
        ctx.send("⚠️ فقط عدد بفرستید (مثلاً 50000).", ikb([[btn("❌ انصراف", "cancel")]]))
        return
    if amount < min_topup():
        ctx.send(f"⚠️ حداقل مبلغ شارژ {money(min_topup())} تومان است.", ikb([[btn("❌ انصراف", "cancel")]]))
        return
    if amount > MAX_TOPUP:
        ctx.send(f"⚠️ حداکثر مبلغ شارژ {money(MAX_TOPUP)} تومان است.", ikb([[btn("❌ انصراف", "cancel")]]))
        return
    steps[ctx.chat_id] = {"step": "topup_receipt", "amount": amount, "ts": time.time()}
    num = card_number()
    ctx.send(f"💳 مبلغ <b>{money(amount)}</b> تومان را به کارت زیر واریز کنید:\n\n"
             f"<code>{num}</code>\n👤 به نام: {html.escape(card_owner())}\n\n"
             "بعد از واریز، <b>عکس رسید</b> را همین‌جا بفرستید تا بعد از تایید ادمین، موجودی شارژ شود.",
             ikb([[btn("❌ انصراف", "cancel")]]))


def topup_got_receipt(ctx, file_id):
    st = steps.get(ctx.chat_id) or {}
    amount = st.get("amount")
    if not amount:
        show_menu(ctx)
        return
    pend = q("SELECT COUNT(*) FROM topup_requests WHERE user_id=? AND status='pending'", (ctx.uid,), fetch="one")
    if pend and int(pend[0]) >= 3:
        steps.pop(ctx.chat_id, None)
        ctx.send("⚠️ چند درخواست شما هنوز در انتظار بررسیه. بعد از تایید/رد آن‌ها دوباره تلاش کنید.",
                 ikb([[btn("🏠 منو", "menu")]]))
        return
    req_id = q("INSERT INTO topup_requests (user_id, amount, status, created_at, method, receipt_file) "
               "VALUES (?, ?, 'pending', ?, 'card', ?)", (ctx.uid, amount, now_iso(), file_id), write=True)
    steps.pop(ctx.chat_id, None)
    uname = ("@" + ctx.username) if ctx.username else "بدون یوزرنیم"
    caption = (f"💳 <b>درخواست شارژ #{req_id}</b>\n\n👤 {html.escape(ctx.first_name or '')} ({html.escape(uname)})\n"
               f"🆔 <code>{ctx.uid}</code>\n💰 مبلغ: {money(amount)} تومان\n💼 موجودی فعلی: {money(get_wallet(ctx.uid))} تومان")
    kb = ikb([[btn("✅ تایید", f"tp_ok:{req_id}"), btn("❌ رد", f"tp_no:{req_id}")]])
    for a in ADMIN_IDS:
        j = send_photo(a, file_id, caption, kb)
        if not j.get("ok"):
            send(a, caption + "\n\n⚠️ عکس رسید نمایش داده نشد.", kb)
    ctx.send("✅ رسید شما دریافت شد و برای ادمین ارسال شد.\nبعد از تایید، موجودی کیف پولتان شارژ می‌شود.",
             ikb([[btn("🏠 منو", "menu")]]))


@retry
def claim_topup(req_id, new_status):
    """درخواست pending رو اتمیک به new_status می‌بره (جلوی تایید دوباره/همزمان رو می‌گیره). (user_id, amount) یا None."""
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("UPDATE topup_requests SET status=? WHERE id=? AND status='pending' RETURNING user_id, amount",
                  (new_status, req_id))
        row = c.fetchone()
    except Exception as e:
        if "returning" not in str(e).lower() and "syntax" not in str(e).lower():
            raise
        c.execute("UPDATE topup_requests SET status=? WHERE id=? AND status='pending'", (new_status, req_id))
        row = None
        if (getattr(c, "rowcount", 0) or 0) > 0:
            c.execute("SELECT user_id, amount FROM topup_requests WHERE id=?", (req_id,))
            row = c.fetchone()
    conn.commit()
    return (int(row[0]), int(row[1])) if row else None


def admin_topup_decision(ctx, req_id, approve):
    if ctx.mid:
        clear_buttons(ctx.chat_id, ctx.mid)
    got = claim_topup(req_id, "approved" if approve else "rejected")
    if not got:
        ctx.send(f"ℹ️ درخواست #{req_id} قبلاً بررسی شده (یا وجود ندارد).")
        return
    user_id, amount = got
    if approve:
        try:
            bal = wallet_add(user_id, amount, f"topup_card#{req_id}")
        except Exception as e:
            log("⚠️ افزایش موجودی بعد از تایید ناموفق بود:", req_id, e)
            q("UPDATE topup_requests SET status='pending' WHERE id=?", (req_id,), write=True)
            ctx.send(f"⚠️ شارژ #{req_id} انجام نشد (خطای دیتابیس). دوباره تایید را بزنید.")
            return
        ctx.send(f"✅ درخواست #{req_id} تایید شد؛ {money(amount)} تومان به کاربر <code>{user_id}</code> اضافه شد.")
        send(user_id, f"✅ شارژ کیف پول شما تایید شد.\n\n➕ مبلغ: {money(amount)} تومان\n💼 موجودی جدید: {money(bal)} تومان",
             ikb([[btn("🛒 خرید", "buy"), btn("🏠 منو", "menu")]]))
    else:
        ctx.send(f"❌ درخواست #{req_id} رد شد.")
        send(user_id, f"❌ درخواست شارژ شما به مبلغ {money(amount)} تومان رد شد.\nدر صورت اشتباه با پشتیبانی تماس بگیرید.",
             ikb([[btn("🏠 منو", "menu")]]))


# ---------------------------------------------------------------------------
# پشتیبانی (تیکت)
# ---------------------------------------------------------------------------
def count_open_tickets(uid):
    row = q("SELECT COUNT(*) FROM tickets WHERE user_id=? AND status='open'", (uid,), fetch="one")
    return int(row[0]) if row else 0


def create_ticket(uid, message):
    return q("INSERT INTO tickets (user_id, message, status, created_at) VALUES (?, ?, 'open', ?)",
             (uid, message, now_iso()), write=True)


def get_ticket(tid):
    return q("SELECT id, user_id, message, status, admin_reply, created_at FROM tickets WHERE id=?",
             (tid,), fetch="one")


def set_ticket(tid, status, reply=None):
    if reply is not None:
        q("UPDATE tickets SET status=?, admin_reply=? WHERE id=?", (status, reply, tid), write=True)
    else:
        q("UPDATE tickets SET status=? WHERE id=?", (status, tid), write=True)


def ticket_admin_kb(tid):
    return ikb([[btn("✍️ پاسخ", f"tk_re:{tid}"), btn("🔒 بستن", f"tk_cl:{tid}")]])


def action_support_start(ctx):
    if not support_enabled():
        ctx.show("⛔️ بخش پشتیبانی در حال حاضر غیرفعال است.", ikb([[btn("🏠 منو", "menu")]]))
        return
    steps[ctx.chat_id] = {"step": "support_message", "ts": time.time()}
    ctx.show("🎧 <b>پشتیبانی</b>\n\nپیام خود را در قالب یک پیام متنی ارسال کنید. "
             "پاسخ پشتیبانی از طریق همین ربات برای شما ارسال می‌شود.",
             ikb([[btn("❌ انصراف", "cancel")]]))


def support_got_message(ctx, text):
    text = (text or "").strip()
    cancel_kb = ikb([[btn("❌ انصراف", "cancel")]])
    if not text:
        ctx.send("⚠️ لطفاً پیام خود را به‌صورت متن ارسال کنید.", cancel_kb)
        return
    mx = ticket_max_chars()
    if mx > 0 and len(text) > mx:
        ctx.send(f"⚠️ پیام شما بیش از حد طولانی است؛ حداکثر {mx} کاراکتر مجاز است. لطفاً کوتاه‌تر بنویسید.", cancel_kb)
        return
    lim = ticket_max_open()
    if lim > 0 and count_open_tickets(ctx.uid) >= lim:
        steps.pop(ctx.chat_id, None)
        ctx.send(f"⚠️ شما هم‌اکنون {lim} تیکت بدون پاسخ دارید. لطفاً تا پاسخ پشتیبانی منتظر بمانید.",
                 ikb([[btn("🏠 منو", "menu")]]))
        return
    tid = create_ticket(ctx.uid, text)
    steps.pop(ctx.chat_id, None)
    ctx.send(f"✅ پیام شما با شناسه‌ی تیکت <b>#{tid}</b> ثبت شد و در اسرع وقت پاسخ داده می‌شود.",
             ikb([[btn("🏠 منو", "menu")]]))
    uname = ("@" + ctx.username) if ctx.username else "بدون یوزرنیم"
    body = (f"🎫 <b>تیکت جدید #{tid}</b>\n\n👤 {html.escape(ctx.first_name or '')} ({html.escape(uname)})\n"
            f"🆔 <code>{ctx.uid}</code>\n\n{html.escape(text)}")
    for a in ADMIN_IDS:
        send(a, body, ticket_admin_kb(tid))


def admin_ticket_reply_ask(ctx, tid):
    t = get_ticket(tid)
    if not t:
        ctx.send("⚠️ تیکت یافت نشد.")
        return
    steps[ctx.chat_id] = {"step": "adm_tk_reply", "tid": tid, "ts": time.time()}
    ctx.send(f"✍️ متن پاسخ تیکت #{tid} را ارسال کنید:", ikb([[btn("❌ انصراف", "adm")]]))


def admin_ticket_reply_send(ctx, tid, text):
    t = get_ticket(tid)
    if not t:
        steps.pop(ctx.chat_id, None)
        ctx.send("⚠️ تیکت یافت نشد.")
        return
    text = (text or "").strip()
    if not text:
        ctx.send("⚠️ فقط متن ارسال کنید.", ikb([[btn("❌ انصراف", "adm")]]))
        return
    steps.pop(ctx.chat_id, None)
    set_ticket(tid, "answered", text)
    j = send(t[1], f"📩 <b>پاسخ پشتیبانی</b> (تیکت #{tid})\n\n{html.escape(text)}",
             ikb([[btn("🎧 پشتیبانی", "support"), btn("🏠 منو", "menu")]]))
    if j.get("ok"):
        ctx.send(f"✅ پاسخ تیکت #{tid} برای کاربر ارسال شد.")
    else:
        ctx.send(f"⚠️ پاسخ ثبت شد ولی ارسال آن به کاربر <code>{t[1]}</code> ناموفق بود (احتمالاً ربات را مسدود کرده است).")


def admin_ticket_close(ctx, tid):
    if not get_ticket(tid):
        ctx.send("⚠️ تیکت یافت نشد.")
        return
    set_ticket(tid, "closed")
    if ctx.mid:
        clear_buttons(ctx.chat_id, ctx.mid)
    ctx.send(f"🔒 تیکت #{tid} بسته شد.")


def adm_support(ctx):
    n = q("SELECT COUNT(*) FROM tickets WHERE status='open'", fetch="one")
    on = support_enabled()
    ctx.show(f"🎧 <b>پشتیبانی</b>\n\nوضعیت: {'✅ روشن' if on else '⛔️ خاموش'}\n"
             f"🎫 تیکت‌های باز: {int(n[0]) if n else 0}\n"
             f"📌 حداکثر تیکت باز هر کاربر: {ticket_max_open() or 'نامحدود'}\n"
             f"✂️ حداکثر طول پیام: {ticket_max_chars() or 'نامحدود'} کاراکتر",
             ikb([[btn("⛔️ خاموش کردن" if on else "✅ روشن کردن", "adm_st")],
                  [btn("📋 تیکت‌های باز", "adm_tickets")],
                  [field_btn("ticket_max_open", "📌 حداکثر تیکت باز"), field_btn("ticket_max_chars", "✂️ حداکثر طول")],
                  [btn("⬅️ بازگشت", "adm")]]))


def adm_support_toggle(ctx):
    set_setting("support", "0" if support_enabled() else "1")
    adm_support(ctx)


def adm_tickets(ctx):
    rows = q("SELECT id, user_id, message, created_at FROM tickets WHERE status='open' ORDER BY id DESC LIMIT 10",
             fetch="all") or []
    if not rows:
        ctx.show("🎫 هیچ تیکت بازی وجود ندارد.", ikb([[btn("⬅️ بازگشت", "adm_support")]]))
        return
    ctx.show(f"🎫 آخرین {len(rows)} تیکت باز در پیام‌های بعد ارسال می‌شود.", ikb([[btn("⬅️ بازگشت", "adm_support")]]))
    for tid, uid, msg, created in reversed(rows):
        ctx.send(f"🎫 <b>تیکت #{tid}</b>\n🆔 <code>{uid}</code>\n\n{html.escape(str(msg or ''))}", ticket_admin_kb(tid))


# ---------------------------------------------------------------------------
# عضویت اجباری در کانال — با اکانت شخصی ادمین (یوزربات سروش پلاس؛ کتابخانه‌ی spluspy)
# ---------------------------------------------------------------------------
# روش کار: ادمین با /gatelogin (یا دکمه‌ی «🔑 اتصال اکانت» در «پنل ادمین ← عضویت اجباری») شماره‌ی اکانتی را
# می‌فرستد که مالک/ادمین کانال است. کد تأیید هم در همان چت از ادمین گرفته می‌شود و اکانت در پس‌زمینه لاگین
# می‌ماند. قبل از جواب‌دادن به هر کاربر، عضویتش در کانال(ها) با همین اکانت چک می‌شود (لیست اعضا هر چند ثانیه
# همگام می‌شود + چک زنده). ربات نیازی ندارد ادمین کانال باشد.
# دستورهای ادمین: /gatelogin (لاگین)، /gatestatus، /gatedisconnect، /cancel
# نیازمندی: pip install spluspy
# نکته: سشن لاگین فقط روی دیسک سرور می‌ماند؛ با ریدیپلوی پاک می‌شود و ربات از ادمین می‌خواهد دوباره لاگین کند.
MEMBER_TTL = 60                 # عضو تاییدشده تا این مدت دوباره چک نمی‌شه (ثانیه)
GATE_VERIFIED_DAYS = max(1, int(os.getenv("GATE_VERIFIED_DAYS", "7") or 7))   # مهلت کاربرِ قبلاً‌تاییدشده وقتی اکانت قطعه
GATE_SESSION_NAME = "gate_session"
GATE_CODE_TIMEOUT = 300         # چند ثانیه منتظر کد/رمز از ادمین بمونه
GATE_LIVE_TIMEOUT = 6           # حداکثر صبر برای چک زنده‌ی یک کاربر
GATE_SYNC_INTERVAL = max(5, int(os.getenv("GATE_SYNC_INTERVAL", "30") or 30))  # هر چند ثانیه لیست اعضا تازه بشه
SLOW_LOG_SECONDS = 2.0

try:
    import spluspy
    G_AVAILABLE = True
except Exception as _gate_imp_err:  # کتابخونه نصب نیست -> گیت خاموش، بقیه‌ی ربات عادی کار می‌کنه
    spluspy = None
    G_AVAILABLE = False
    log("⚠️ کتابخانه‌ی spluspy نصب نیست؛ عضویت اجباری کار نمی‌کند:", _gate_imp_err)

try:
    from spluspy.tl import functions as tl_functions, types as tl_types
except Exception:
    tl_functions, tl_types = None, None

try:
    from spluspy import events as sp_events
except Exception:
    sp_events = None

_G = {"running": False, "starting": False, "waiting": None, "phone": None, "account": None,
      "client": None, "loop": None, "gen": 0, "notify_to": None,
      # همه‌چیز بر اساس «لینک کانال» نگه داشته می‌شه
      "chs": {}, "modes": {}, "refreshed": {}, "members": {}}
_G_ANSWERS = queue.Queue()
_G_TSTATE = {}
_member_ok = {}                 # (uid, لینک کانال) -> زمان آخرین تایید
_gate_err = {"desc": "", "alert": 0.0}


def _gate_opt(env, default="0"):
    return os.getenv(env, default).strip()


def _peruser_unsupported():
    # سروش پلاس معمولاً چک تکیِ عضو را پشتیبانی نمی‌کند؛ پیش‌فرض: فقط لیست اعضا (GATE_PERUSER=1 برای امتحان چک تکی)
    return _G.get("peruser_unsupported", _gate_opt("GATE_PERUSER") != "1")


def _gm(link):
    """مجموعه‌ی آیدی اعضای کش‌شده‌ی یک کانال."""
    return _G["members"].setdefault(link, set())


def g_forget_channel(link):
    """وضعیت درون‌حافظه‌ای یک کانال حذف‌شده را پاک می‌کند."""
    for k in ("chs", "modes", "refreshed", "members"):
        _G[k].pop(link, None)
    for k in [k for k in list(_member_ok) if k[1] == link]:
        _member_ok.pop(k, None)


def g_normalize_phone(s):
    d = re.sub(r"\D", "", str(s))
    if d.startswith("00"):
        d = d[2:]
    if d.startswith("0"):
        d = "98" + d[1:]
    elif len(d) == 10 and d.startswith("9"):
        d = "98" + d
    return "+" + d if len(d) >= 10 else None


def g_notify_admin(text, kb=None):
    """به ادمینی که لاگین را شروع کرده (اگر نبود، به همه‌ی ادمین‌ها) پیام می‌دهد."""
    targets = [_G["notify_to"]] if _G.get("notify_to") else sorted(ADMIN_IDS)
    for a in targets:
        send(a, text, kb, parse_mode=None)


def delete_message(chat_id, message_id):
    """حذف پیام (مثلاً پیامی که ادمین توش کد نوشته)؛ اگر سرور پشتیبانی نکرد بی‌صدا رد می‌شود."""
    try:
        SESSION.post(BASE_URL + "/deleteMessage", json={"chat_id": chat_id, "message_id": message_id}, timeout=8)
    except Exception:
        pass


# ---------------- گرفتن کد/رمز لاگین از ادمین ----------------
def g_ask(kind):
    while not _G_ANSWERS.empty():
        _G_ANSWERS.get_nowait()
    _G["waiting"] = kind
    if kind == "code":
        g_notify_admin("📩 کد تأیید به سروش پلاسِ اکانت شما ارسال شد.\n"
                       "کد را همین‌جا ارسال کنید — ولی با خط‌تیره بین رقم‌ها، مثلاً 1-2-3-4-5\n"
                       "(اگر کد را سرراست در چت بفرستید ممکن است سروش پلاس باطلش کند)")
    else:
        g_notify_admin("🔐 اکانت شما رمز دومرحله‌ای داره. رمز عبور شما را ارسال کنید:")
    try:
        ans = _G_ANSWERS.get(timeout=GATE_CODE_TIMEOUT)
    except queue.Empty:
        _G["waiting"] = None
        raise TimeoutError("از ادمین جوابی نیومد")
    _G["waiting"] = None
    return re.sub(r"\D", "", ans) if kind == "code" else ans


def _g_fake_input(prompt=""):
    p = str(prompt).lower()
    if any(k in p for k in ("phone", "mobile", "number", "شماره")):
        return _G["phone"] or ""
    if any(k in p for k in ("pass", "2fa", "رمز")):
        return g_ask("password")
    return g_ask("code")


if G_AVAILABLE:
    builtins.input = _g_fake_input
    getpass.getpass = lambda prompt="", stream=None: _g_fake_input(prompt)


# ---------------- منطق یوزربات (async) ----------------
async def g_get_channel(client, link):
    ch = _G["chs"].get(link)
    if ch is not None:
        return ch
    getter = getattr(client, "get_entity", None) or getattr(client, "get_chat")
    ch = await getter(parse_channel(link))
    _G["chs"][link] = ch
    return ch


def _g_part_uid(pt):
    """آیدی کاربرِ یک participant (فقط خودِ participant؛ نه users جانبی مثل دعوت‌کننده)."""
    uid_ = getattr(pt, "user_id", None)
    if uid_ is None:
        peer = getattr(pt, "peer", None)
        uid_ = getattr(peer, "user_id", None)
    return uid_


def _g_is_member_participant(part):
    if tl_types is None:
        return True
    return not isinstance(part, (tl_types.ChannelParticipantLeft, tl_types.ChannelParticipantBanned))


async def g_raw_all_users(client, ch):
    """همه‌ی اعضا را با چند فیلتر و صفحه‌بندی از GetParticipantsRequest می‌گیرد (اجتماع نتایج)."""
    ids = set()
    if tl_functions is None or tl_types is None:
        return ids
    try:
        inp = await client.get_input_entity(ch)
    except Exception as e:
        log("[gate] get_input_entity(channel) error:", repr(e))
        return ids
    makers = (("Recent", lambda: tl_types.ChannelParticipantsRecent()),
              ("Search", lambda: tl_types.ChannelParticipantsSearch(q="")),
              ("Admins", lambda: tl_types.ChannelParticipantsAdmins()))

    async def _one(name, mk):
        got = set()
        offset = 0
        while offset < 20000:
            try:
                res = await client(tl_functions.channels.GetParticipantsRequest(
                    channel=inp, filter=mk(), offset=offset, limit=200, hash=0))
            except Exception as e:
                log(f"[gate] GetParticipants({name}) error:", repr(e))
                break
            parts = getattr(res, "participants", None) or []
            if not parts:
                break
            for pt in parts:
                uid_ = _g_part_uid(pt)
                if uid_ is not None and _g_is_member_participant(pt):
                    got.add(uid_)
            offset += len(parts)
            if len(parts) < 200:
                break
        return got

    for got in await asyncio.gather(*[_one(n, m) for n, m in makers]):
        ids |= got
    return ids


async def g_deep_search(client, ch, have):
    """اگر تعداد واقعی اعضای کانال بیشتر از لیست گرفته‌شده بود، با جست‌وجوی حرف‌به‌حرف دنبال بقیه می‌گردد."""
    extra = set()
    if _gate_opt("GATE_DEEP_SEARCH") != "1":
        return extra  # پیش‌فرض خاموش: ده‌ها درخواست پشت‌سرهم ربات را کند می‌کند
    if tl_functions is None or tl_types is None:
        return extra
    now = time.time()
    if now - _G.get("deep_ts", 0.0) < 600:
        return extra
    try:
        inp = await client.get_input_entity(ch)
        full = await client(tl_functions.channels.GetFullChannelRequest(inp))
        total = getattr(getattr(full, "full_chat", None), "participants_count", None)
    except Exception as e:
        log("[gate] GetFullChannel error:", repr(e))
        return extra
    if not total or total <= have:
        return extra
    _G["deep_ts"] = now
    letters = "abcdefghijklmnopqrstuvwxyz0123456789" + "ابپتثجچحخدذرزسشصضطظعغفقکگلمنوهی"
    for ch_q in letters:
        try:
            res = await client(tl_functions.channels.GetParticipantsRequest(
                channel=inp, filter=tl_types.ChannelParticipantsSearch(q=ch_q),
                offset=0, limit=200, hash=0))
        except Exception as e:
            log("[gate] deep search error:", repr(e))
            break
        for pt in (getattr(res, "participants", None) or []):
            uid_ = _g_part_uid(pt)
            if uid_ is not None and _g_is_member_participant(pt):
                extra.add(uid_)
    return extra


async def g_list_members(client, ch):
    ids = await g_raw_all_users(client, ch)
    if not ids:
        # روش خام جواب نداد؛ متد آماده‌ی کتابخونه رو امتحان کن
        try:
            if hasattr(client, "iter_participants"):
                async for p in client.iter_participants(ch):
                    ids.add(p.id)
            elif hasattr(client, "get_participants"):
                ids = {p.id for p in await client.get_participants(ch)}
        except Exception as e:
            log("[gate] list_members error:", repr(e))
    ids |= await g_deep_search(client, ch, len(ids))
    return ids


async def g_refresh_members(client, link, force=False):
    now = time.time()
    if now - _G["refreshed"].get(link, 0.0) < (2 if force else 10):
        return len(_gm(link))  # همین الان تازه شده؛ دوباره نزن
    _G["refreshed"][link] = now
    ch = await g_get_channel(client, link)
    ids = await g_list_members(client, ch)
    if ids:
        _G["members"][link] = set(ids)
        _G["modes"][link] = "full"
    else:
        _G["modes"][link] = "live"
    return len(ids)


async def g_resolve_user(client, uid):
    for getter in ("get_input_entity", "get_entity"):
        fn = getattr(client, getter, None)
        if not fn:
            continue
        try:
            return await fn(uid)
        except Exception:
            pass
    if tl_types is not None and tl_functions is not None:
        try:
            iu = tl_types.InputUser(user_id=uid, access_hash=0)
            res = await client(tl_functions.users.GetUsersRequest([iu]))
            if res:
                return await client.get_input_entity(res[0])
        except Exception:
            pass
    return None


async def g_resolve_user_fast(client, uid, timeout=3.0):
    """مثل g_resolve_user ولی با سقف زمان (کاربری که اکانت هیچ‌وقت ندیده نباید جواب ربات را عقب بیندازد)."""
    try:
        return await asyncio.wait_for(g_resolve_user(client, uid), timeout)
    except Exception:
        return None


def _g_unresolved_recent(link, uid, ttl=90.0):
    return time.time() - _G.setdefault("unresolved", {}).get((link, uid), 0.0) < ttl


def _g_mark_unresolved(link, uid):
    d = _G.setdefault("unresolved", {})
    if len(d) > 5000:
        d.clear()
    d[(link, uid)] = time.time()


async def _g_timed(gt, key, coro):
    _t = time.time()
    try:
        return await coro
    finally:
        gt[key] = gt.get(key, 0.0) + (time.time() - _t)


async def g_check_one(client, ch, link, uid, force=False):
    """True/False. (زمان هر مرحله‌ی چک عضویت لاگ می‌شود تا کندی‌ها قابل ردیابی باشن.)"""
    gt = {}
    _t0 = time.time()
    res = None
    try:
        res = await _g_check_one_impl(client, ch, link, uid, force, gt)
        return res
    finally:
        _tot = time.time() - _t0
        if _tot > SLOW_LOG_SECONDS:
            parts = " ".join(f"{k}={v:.1f}s" for k, v in gt.items())
            log(f"[gate-slow] uid={uid} force={int(bool(force))} result={res} total={_tot:.1f}s {parts}".rstrip())


async def _g_check_one_impl(client, ch, link, uid, force, gt):
    if force:
        # چک اجباری (دکمه‌ی «عضو شدم»): اول لیست رو تازه کن تا لفت‌دادن‌ها دیده بشن
        try:
            await _g_timed(gt, "refresh", g_refresh_members(client, link, force=True))
        except Exception as e:
            log("[gate] forced refresh failed:", repr(e))
    if uid in _gm(link):
        return True
    if not force:
        try:
            await _g_timed(gt, "refresh", g_refresh_members(client, link, force=False))
        except Exception as e:
            log("[gate] refresh before check failed:", repr(e))
        if uid in _gm(link):
            return True
    if _peruser_unsupported():
        return False  # چک تکی پشتیبانی نمی‌شه و لیست تازه‌ست؛ الکی منتظر نمون
    if not force and _g_unresolved_recent(link, uid):
        return False
    user = await _g_timed(gt, "resolve", g_resolve_user_fast(client, uid))
    if user is None:
        if not force:
            _g_mark_unresolved(link, uid)
            return False
        await _g_timed(gt, "refresh", g_refresh_members(client, link, force=True))
        if uid in _gm(link):
            return True
        user = await _g_timed(gt, "resolve", g_resolve_user_fast(client, uid))
        if user is None:
            _g_mark_unresolved(link, uid)
            return False

    if tl_functions is not None:
        try:
            res = await _g_timed(gt, "participant", client(tl_functions.channels.GetParticipantRequest(ch, user)))
            return _g_is_member_participant(res.participant)
        except Exception as e:
            if "NotParticipant" in type(e).__name__:
                return False
            if "NOT_SUPPORTED" in repr(e):
                _G["peruser_unsupported"] = True  # سروش پلاس چک تکی رو پشتیبانی نمی‌کنه
            log("[gate] GetParticipant error:", repr(e))

    if hasattr(client, "get_chat_member"):
        try:
            m = await client.get_chat_member(ch, user)
            status = str(getattr(m, "status", "")).lower()
            if status:
                return not any(s in status for s in ("left", "banned", "kicked"))
        except Exception as e:
            log("[gate] get_chat_member error:", repr(e))

    if hasattr(client, "get_permissions"):
        try:
            if (await client.get_permissions(ch, user)) is not None:
                return True
        except Exception as e:
            if "NotParticipant" in type(e).__name__:
                return False
            log("[gate] get_permissions error:", repr(e))

    return uid in _gm(link)


async def g_check_live(client, uid, link, force=False):
    ch = await g_get_channel(client, link)
    return await g_check_one(client, ch, link, uid, force=force)


async def g_validate_channel(client, link):
    """کانال را با اکانت یوزربات باز می‌کند و لیست اعضاش را می‌گیرد → (عنوان, تعداد اعضا).
    اگر لیست اعضا برنگرده (یعنی اکانت ادمین کانال نیست) خطا می‌ده؛ چون با چنین کانالی همه‌ی کاربرها گیر می‌کردند."""
    _G["chs"].pop(link, None)
    ch = await g_get_channel(client, link)
    ids = await g_list_members(client, ch)
    if not ids:
        _G["chs"].pop(link, None)
        raise RuntimeError("لیست اعضای کانال خالی برگشت؛ اکانت باید مالک/ادمین کانال باشد")
    _G["members"][link] = set(ids)
    _G["modes"][link] = "full"
    _G["refreshed"][link] = time.time()
    title = getattr(ch, "title", None) or getattr(ch, "username", None) or link
    return str(title), len(ids)


def _g_event_links(event):
    """لینک کانال(های) مربوط به یک رویداد عضویت؛ اگر تشخیص داده نشود None."""
    try:
        cid = getattr(event, "chat_id", None)
        if cid is None:
            return None
        cid_s = str(abs(int(cid)))
        hits = []
        for lk, ch in list(_G["chs"].items()):
            chid = getattr(ch, "id", None)
            if chid is None:
                continue
            chid_s = str(abs(int(chid)))
            if cid_s == chid_s or cid_s.endswith(chid_s):
                hits.append(lk)
        return hits or None
    except Exception:
        return None


def g_register_join_handler(client):
    if sp_events is None or not hasattr(client, "add_event_handler"):
        log("[gate] events پشتیبانی نمی‌شه؛ فقط چک زنده فعاله")
        return
    try:
        async def _on_action(event, *_extra):
            try:
                uids = list(getattr(event, "user_ids", None) or [])
                single = getattr(event, "user_id", None)
                if single is not None:
                    uids.append(single)
                if not uids:
                    return
                links = _g_event_links(event)
                if getattr(event, "user_left", False) or getattr(event, "user_kicked", False):
                    for lk in (links if links is not None else list(_G["members"].keys())):
                        for x in uids:
                            _gm(lk).discard(x)
                elif links:
                    for lk in links:
                        for x in uids:
                            _gm(lk).add(x)
            except Exception as e:
                log("[gate] event handler error:", repr(e))

        client.add_event_handler(_on_action, sp_events.ChatAction())
    except Exception as e:
        log("[gate] register handler error:", repr(e))


async def g_sync_loop(client, gen):
    notified = {}
    while _G["gen"] == gen:
        for link in gate_channels():
            if _G["gen"] != gen:
                return
            try:
                n = await g_refresh_members(client, link, force=True)
                mode = _G["modes"].get(link)
                key = (link, mode)
                if notified.get(link) != key:
                    notified[link] = key
                    if mode == "full":
                        g_notify_admin(f"✅ کانال {link} همگام شد ({n} عضو). عضویت‌ها از اکنون چک می‌شوند.")
                    else:
                        g_notify_admin(f"✅ به کانال {link} وصل شدم. لیست کامل اعضا برنگشت، پس عضویت هر کاربر "
                                       "موقع درخواست زنده چک می‌شود.")
            except Exception as e:
                log("[gate] sync error:", link, repr(e))
                if "flood" in repr(e).lower() or "too_many" in repr(e).lower() or "429" in repr(e):
                    _G["flood"] = True
                _G["chs"].pop(link, None)
                if notified.get(link) != ("err", link):
                    notified[link] = ("err", link)
                    g_notify_admin(f"⚠️ نتوانستم به کانال {link} وصل بشم. مطمئن شو لینک درسته و اکانت "
                                   f"({_G['account'] or '؟'}) مالک/ادمین کانال هست.\nخطا: {e!r}")
        wait = GATE_SYNC_INTERVAL
        if _G.pop("flood", False):
            wait = max(wait, 60)  # محدودیت سرعت سروش پلاس؛ یه مدت آروم‌تر
        for _ in range(int(wait)):
            if _G["gen"] != gen:
                return
            await asyncio.sleep(1)


async def g_userbot_main(phone, gen):
    _G["loop"] = asyncio.get_running_loop()

    client = spluspy.Client(GATE_SESSION_NAME)
    kwargs = {"phone": phone}
    try:
        if "code_callback" in inspect.signature(client.start).parameters:
            kwargs["code_callback"] = lambda: g_ask("code")
    except (TypeError, ValueError):
        pass

    res = client.start(**kwargs)
    if inspect.isawaitable(res):
        await res

    set_setting("gate_phone", phone)

    try:
        me = client.get_me()
        if inspect.isawaitable(me):
            me = await me
        uname = getattr(me, "username", None)
        _G["account"] = ("@" + uname) if uname else str(getattr(me, "id", ""))
    except Exception as e:
        log("[gate] get_me error:", repr(e))

    if _G["gen"] != gen:
        return
    g_register_join_handler(client)
    _G["running"], _G["starting"], _G["client"] = True, False, client
    g_notify_admin("✅ لاگین انجام شد. در حال همگام‌سازی کانال‌ها ...")

    await g_sync_loop(client, gen)


def g_userbot_thread(phone, gen):
    try:
        asyncio.run(g_userbot_main(phone, gen))
    except Exception as e:
        log("[gate] userbot error:", repr(e))
        if _G["gen"] == gen:
            _G["running"], _G["starting"], _G["waiting"] = False, False, None
            g_notify_admin(f"❌ خطا در اتصال اکانت:\n{e!r}\n\nدوباره /gatelogin بزنید.")


def g_start_userbot(phone):
    _G["gen"] += 1
    gen = _G["gen"]
    _G.update({"phone": phone, "starting": True, "running": False, "client": None, "chs": {}})
    threading.Thread(target=g_userbot_thread, args=(phone, gen), daemon=True).start()


def _g_session_files():
    return [f for f in glob.glob(GATE_SESSION_NAME + "*")
            if not f.endswith(("-journal", "-wal", "-shm")) and os.path.isfile(f)]


def g_boot_restore():
    """موقع بالا آمدن ربات: اگر سشن روی دیسک هست وصل می‌شود، وگرنه (مثلاً بعد از ریدیپلوی) از ادمین لاگین می‌خواهد."""
    if not G_AVAILABLE or not gate_enabled() or not gate_channels():
        return
    phone = get_setting("gate_phone", "")
    if phone and _g_session_files():
        g_start_userbot(phone)
        return
    try:
        g_notify_admin("🔐 اکانت عضویت اجباری وصل نیست (احتمالاً ربات ریدیپلوی شده).\n"
                       "برای وصل‌شدن دوباره، /gatelogin بزنید و شماره/کد را ارسال کنید.")
    except Exception as e:
        log("[gate] پیام درخواست لاگین به ادمین نرفت:", repr(e))


async def _g_safe_disconnect(client):
    res = client.disconnect()
    if inspect.isawaitable(res):
        await res


def g_disconnect():
    _G["gen"] += 1  # حلقه‌ی همگام‌سازی قبلی خودش تموم می‌شه
    client, loop = _G["client"], _G["loop"]
    if client is not None and loop is not None:
        try:
            asyncio.run_coroutine_threadsafe(_g_safe_disconnect(client), loop).result(timeout=10)
        except Exception:
            pass
    try:
        set_setting("gate_phone", "")
    except Exception:
        pass
    for f in glob.glob(GATE_SESSION_NAME + "*"):
        try:
            os.remove(f)
        except Exception:
            pass
    _G.update({"running": False, "starting": False, "waiting": None, "phone": None, "account": None,
               "client": None, "loop": None, "chs": {}, "modes": {}, "refreshed": {}, "members": {}})
    _member_ok.clear()


def gate_reconnect_watcher():
    """اگر اکانت قطع شد (و سشنش روی دیسک هست و ادمین دستی قطعش نکرده)، خودکار با backoff دوباره وصلش می‌کند."""
    time.sleep(60)
    fails = 0
    while True:
        try:
            if G_AVAILABLE and gate_enabled() and not (_G["running"] or _G["starting"] or _G["waiting"]):
                phone = get_setting("gate_phone", "")
                if phone and _g_session_files():
                    log("[gate] اکانت قطع بود؛ تلاش برای وصل شدن دوباره ...")
                    g_start_userbot(phone)
                    fails += 1
                else:
                    fails = 0
            else:
                fails = 0
        except Exception as e:
            log("[gate] reconnect watcher error:", repr(e))
        time.sleep(min(60 * (2 ** min(fails, 5)), 1800))


# ---------------- کاربرهایی که قبلاً عضویتشون تأیید شده (برای وقتی اکانت موقتاً قطعه) ----------------
_verified_mem = {}              # uid -> زمان آخرین تایید
_VERIFIED_WRITE_EVERY = 3600
_verified_table_ready = False


@retry
def _verified_write(uid):
    global _verified_table_ready
    if not _verified_table_ready:
        q("CREATE TABLE IF NOT EXISTS gate_verified (user_id INTEGER PRIMARY KEY, verified_at REAL)", write=True)
        _verified_table_ready = True
    q("INSERT INTO gate_verified (user_id, verified_at) VALUES (?, ?) "
      "ON CONFLICT(user_id) DO UPDATE SET verified_at=excluded.verified_at", (uid, time.time()), write=True)


def gate_mark_verified(uid):
    now = time.time()
    if now - _verified_mem.get(uid, 0) < _VERIFIED_WRITE_EVERY:
        return
    if len(_verified_mem) > 100000:
        _verified_mem.clear()
    _verified_mem[uid] = now
    BG.submit(_verified_write, uid)


def gate_recently_verified(uid):
    """True اگر این کاربر در GATE_VERIFIED_DAYS روز اخیر عضو بودنش تأیید شده."""
    limit = GATE_VERIFIED_DAYS * 86400
    if time.time() - _verified_mem.get(uid, 0) < limit and uid in _verified_mem:
        return True
    try:
        q("CREATE TABLE IF NOT EXISTS gate_verified (user_id INTEGER PRIMARY KEY, verified_at REAL)", write=True)
        row = q("SELECT verified_at FROM gate_verified WHERE user_id=?", (uid,), fetch="one")
    except Exception as e:
        log("⚠️ خواندن gate_verified ناموفق:", e)
        return False
    ts = float(row[0]) if row and row[0] else 0.0
    if ts and time.time() - ts < limit:
        _verified_mem[uid] = ts
        return True
    return False


# ---------------- لاگین / مدیریت اکانت از چت ادمین ----------------
G_CONTACT_KB = {"keyboard": [[{"text": "📱 ارسال شماره من", "request_contact": True}]],
                "resize_keyboard": True, "one_time_keyboard": True}
G_REMOVE_KB = {"remove_keyboard": True}


def g_begin_login(chat_id):
    """شروع لاگین: از ادمین شماره می‌خواهد."""
    if not G_AVAILABLE:
        send(chat_id, "⚠️ عضویت اجباری کار نمی‌کند چون کتابخانه‌ی spluspy روی سرور نصب نیست.\n"
                      "spluspy را به requirements اضافه کنید و دوباره دیپلوی کنید.", parse_mode=None)
        return
    if _G["running"] or _G["starting"] or _G["waiting"]:
        send(chat_id, "ℹ️ اکانت همین الان وصل است/در حال وصل‌شدن است. برای لاگین دوباره، اول /gatedisconnect بزنید.",
             parse_mode=None)
        return
    _G["notify_to"] = chat_id
    _G_TSTATE["phone"] = chat_id
    send(chat_id, "📱 شماره‌ی اکانتی را ارسال کنید که مالک/ادمین کانال است (با دکمه‌ی زیر یا دستی تایپ کنید).\n"
                  "برای انصراف /cancel بزنید.", G_CONTACT_KB, parse_mode=None)


def g_status_text():
    st = "🟢 وصل" if _G["running"] else ("🟡 در حال وصل‌شدن" if _G["starting"] else "🔴 وصل نیست (/gatelogin)")
    lines = []
    for lk in gate_channels():
        md = {"full": "لیست کامل", "live": "چک زنده"}.get(_G["modes"].get(lk), "—")
        lines.append(f"• {lk} — {md} — {len(_gm(lk))} عضو")
    return f"وضعیت اکانت: {st}\nاکانت: {_G['account'] or '—'}\nکانال‌ها:\n" + ("\n".join(lines) or "—")


def admin_gate_handler(msg, chat_id, uid, text):
    """پیام‌های ادمین مربوط به لاگین/مدیریت اکانت را مدیریت می‌کند. True یعنی مصرف شد."""
    if not is_admin(uid):
        return False
    cmd = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""

    # جواب کد تأیید / رمز دومرحله‌ی (پیام بعد از دریافت پاک می‌شود)
    if _G["waiting"] and text and not cmd:
        _G_ANSWERS.put(text)
        if msg.get("message_id") is not None:
            delete_message(chat_id, msg["message_id"])
        return True

    if cmd == "/gatestatus":
        send(chat_id, g_status_text(), parse_mode=None)
        return True

    if cmd == "/gatedisconnect":
        g_disconnect()
        send(chat_id, "🗑 اکانت قطع شد و سشن پاک شد. برای وصل‌شدن دوباره /gatelogin بزنید.", parse_mode=None)
        return True

    if cmd == "/gatelogin":
        g_begin_login(chat_id)
        return True

    if _G_TSTATE.get("phone") == chat_id:
        if cmd == "/cancel":
            _G_TSTATE.pop("phone", None)
            send(chat_id, "باشه، لغو شد.", G_REMOVE_KB, parse_mode=None)
            return True
        contact = msg.get("contact")
        if contact or (text and not cmd):
            phone = g_normalize_phone((contact or {}).get("phone_number") or text)
            if not phone:
                send(chat_id, "این را نتوانستم به‌عنوان شماره بخوانم. دوباره ارسال کنید.", G_CONTACT_KB, parse_mode=None)
                return True
            _G_TSTATE.pop("phone", None)
            send(chat_id, f"📲 در حال ورود با شماره {phone} ...", G_REMOVE_KB, parse_mode=None)
            g_start_userbot(phone)
            return True
    return False


# ---------------- چک عضویت (برای بقیه‌ی کد ربات) ----------------
def check_member(uid, link, fresh=False):
    """True (عضوه) / False (عضو نیست) / None (اکانت وصل نیست یا چک جواب نداد) برای یک کانال مشخص."""
    client, loop = _G["client"], _G["loop"]
    if not _G["running"] or client is None or loop is None:
        _gate_err["desc"] = "اکانت یوزربات وصل نیست"
        return None
    now = time.time()
    ck = (uid, link)
    if not fresh:
        if uid in _gm(link):
            return True
        if now - _member_ok.get(ck, 0) < MEMBER_TTL:
            return True
        if _G["modes"].get(link) == "full" and now - _G["refreshed"].get(link, 0.0) < 30 and _peruser_unsupported():
            return False  # لیست همین چند ثانیه پیش تازه شده؛ نیازی به رفت‌وبرگشت به لوپ یوزربات نیست
    try:
        fut = asyncio.run_coroutine_threadsafe(g_check_live(client, uid, link, force=fresh), loop)
        member = bool(fut.result(timeout=GATE_LIVE_TIMEOUT))
    except Exception as e:
        log("⚠️ خطا در چک عضویت:", repr(e))
        _gate_err["desc"] = repr(e)[:200]
        return None
    if member:
        _member_ok[ck] = now
    else:
        _member_ok.pop(ck, None)
        _gm(link).discard(uid)
    return member


def parse_channel(raw):
    """لینک/@یوزرنیم/آیدی عددی → یوزرنیم (str) یا آیدی (int) یا None (لینک دعوت خصوصی پشتیبانی نمی‌شه)."""
    s = str(raw or "").strip()
    if not s:
        return None
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    s = s.split("?")[0].rstrip("/")
    if "joinchat" in s.lower() or s.split("/")[-1].startswith("+"):
        return None
    return s.split("/")[-1].lstrip("@") or None


def normalize_channel(raw):
    """→ (لینک نرمال‌شده, یوزرنیم) یا None اگر معتبر نبود."""
    s = str(raw or "").strip()
    if not s or len(s) > 200:
        return None
    name = parse_channel(s)
    if name is None or isinstance(name, int) or not re.fullmatch(r"[\w.\-]{3,64}", str(name)):
        return None
    if s.lower().startswith(("http://", "https://")):
        link = s.split("?")[0].rstrip("/")
    elif "/" in s:
        link = "https://" + s.split("?")[0].rstrip("/")
    else:
        link = "https://splus.ir/" + str(name)
    return link, str(name)


def gate_channels():
    raw = get_setting("gate_channels", None)
    links = None
    if raw:
        try:
            data = json.loads(raw)
            if isinstance(data, list):
                links = [str(x).strip() for x in data if str(x).strip()]
        except Exception:
            links = None
    if links is None:                       # هنوز از پنل ثبت نشده → کانال پیش‌فرض از Environment
        env = os.getenv("CHANNEL_LINK", "").strip()
        links = [env] if env else []
    return links


def set_gate_channels(links):
    set_setting("gate_channels", json.dumps(list(links), ensure_ascii=False))


def channels_status(uid, fresh=False):
    """(وضعیت, کانال‌های ناقص): True = عضو همه، False = حداقل در یکی عضو نیست، None = چک جواب نداد."""
    links = gate_channels()
    if not links:
        return True, []
    missing, unknown = [], False
    for link in links:
        st = check_member(uid, link, fresh)
        if st is False:
            missing.append(link)
        elif st is None:
            unknown = True
    if missing:
        return False, missing
    return (None, []) if unknown else (True, [])


def join_kb(links):
    rows = []
    for i, lk in enumerate(links, 1):
        nm = parse_channel(lk)
        label = "📢 عضویت در کانال"
        if len(links) > 1:
            label += f" @{nm}" if isinstance(nm, str) else f" {i}"
        rows.append([{"text": label, "url": lk}])
    rows.append([btn("✅ عضو شدم", "check_join")])
    return ikb(rows)


def gate_alert_admin():
    """چک عضویت جواب نمی‌ده؛ حداکثر هر ۳۰ دقیقه یک‌بار به ادمین‌ها خبر می‌ده."""
    if time.time() - _gate_err["alert"] < 1800:
        return
    _gate_err["alert"] = time.time()
    for a in ADMIN_IDS:
        send(a, "⚠️ بررسی عضویت اجباری پاسخ نمی‌دهد (اکانت یوزربات وصل نیست یا خطا دارد).\n"
                + (f"خطا: {_gate_err['desc']}\n" if _gate_err["desc"] else "")
                + ("کاربران فعلاً بدون بررسی عبور داده می‌شوند." if gate_fail_open()
                   else "کاربران تاییدشده‌ی قبلی رد می‌شوند ولی کاربر جدید تا وصل شدن اکانت نمی‌تواند از ربات استفاده کند.")
                + "\nوضعیت: /gatestatus — لاگین دوباره: /gatelogin",
             parse_mode=None)


def gate_pass(chat_id, uid, data, cb_id, username, first_name):
    """True یعنی کاربر اجازه‌ی ادامه دارد؛ False یعنی همین‌جا پاسخ داده شد (عضو نیست / دکمه‌ی «عضو شدم»)."""
    if is_admin(uid) or not gate_enabled() or not gate_channels():
        return True
    is_check = (data == "check_join")
    if is_check and cb_id:
        BG.submit(api, "answerCallbackQuery", {"callback_query_id": cb_id}, 5)
    status, missing = channels_status(uid, fresh=is_check)
    if status is False and is_check:
        time.sleep(2)                       # عضو تازه ممکنه چند ثانیه طول بکشه تا ثبت بشه
        status, missing = channels_status(uid, fresh=True)
    if status is True:
        gate_mark_verified(uid)
        if is_check:
            if uid not in _known:
                ensure_user(uid, username, first_name)
            send(chat_id, "✅ عضویت شما تأیید شد. خوش آمدید!")
            show_menu(Ctx(chat_id, uid, None, username, first_name))
            return False
        return True
    if status is None:
        gate_alert_admin()
        if gate_fail_open() or gate_recently_verified(uid):
            if not is_check:
                return True
            if uid not in _known:
                ensure_user(uid, username, first_name)
            show_menu(Ctx(chat_id, uid, None, username, first_name))
            return False
        if cb_id and not is_check:
            BG.submit(api, "answerCallbackQuery", {"callback_query_id": cb_id}, 5)
        send(chat_id, "⚠️ در حال حاضر امکان بررسی عضویت شما وجود ندارد. لطفاً چند لحظه‌ی دیگر دوباره تلاش کنید.",
             join_kb(gate_channels()))
        return False
    if cb_id and not is_check:
        BG.submit(api, "answerCallbackQuery", {"callback_query_id": cb_id}, 5)
    if is_check:
        send(chat_id, "⚠️ هنوز در همه‌ی کانال‌ها عضو نشده‌اید. لطفاً در کانال‌های زیر عضو شوید و سپس دکمه‌ی «✅ عضو شدم» را بزنید.",
             join_kb(missing))
    else:
        send(chat_id, "📢 <b>عضویت در کانال</b>\n\nبرای استفاده از ربات، ابتدا باید در کانال(های) زیر عضو شوید. "
                      "پس از عضویت، دکمه‌ی «✅ عضو شدم» را بزنید.", join_kb(missing))
    return False


def _ch_hash(link):
    return hashlib.md5(str(link).lower().encode("utf-8")).hexdigest()[:8]


def adm_gate(ctx, note=None):
    steps.pop(ctx.chat_id, None)
    links = gate_channels()
    on = gate_enabled()
    lines = [f"📢 <b>عضویت اجباری در کانال</b>\n",
             f"وضعیت: {'✅ روشن' if on else '⛔️ خاموش'}",
             f"در صورت پاسخ‌ندادن بررسی: {'عبور کاربران' if gate_fail_open() else 'مسدود ماندن کاربران جدید'}",
             "اکانت یوزربات: " + ("🟢 وصل" + (f" ({html.escape(str(_G['account']))})" if _G["account"] else "") if _G["running"]
                                  else ("🟡 در حال وصل‌شدن" if _G["starting"] else "🔴 وصل نیست")),
             "\n<b>کانال‌ها:</b>" if links else "\nهیچ کانالی ثبت نشده؛ عضویت اجباری اعمال نمی‌شود."]
    rows = []
    for lk in links:
        nm = parse_channel(lk)
        lines.append(f"• {html.escape(str(lk))}")
        rows.append([btn(f"🗑 حذف {('@' + nm) if isinstance(nm, str) else lk}", "ag_del:" + _ch_hash(lk))])
    if note:
        lines.append("\n" + note)
    rows = [[btn("⛔️ خاموش کردن" if on else "✅ روشن کردن", "ag_tg")],
            [btn("♻️ در خطا: مسدود" if gate_fail_open() else "♻️ در خطا: عبور", "ag_fo")],
            [btn("🔌 قطع اکانت", "ag_disc") if (_G["running"] or _G["starting"]) else btn("🔑 اتصال اکانت", "ag_login")],
            [btn("➕ افزودن کانال", "ag_add")]] + rows + [[btn("⬅️ بازگشت", "adm")]]
    ctx.show("\n".join(lines), ikb(rows))


def adm_gate_add_ask(ctx):
    steps[ctx.chat_id] = {"step": "adm_gate_add", "ts": time.time()}
    ctx.show("➕ <b>افزودن کانال</b>\n\nلینک یا یوزرنیم کانال را بفرستید (مثلاً <code>https://splus.ir/mychannel</code> یا "
             "<code>@mychannel</code>).\n\n⚠️ اکانت یوزربات باید مالک/ادمین کانال باشد. لینک دعوت خصوصی پشتیبانی نمی‌شود.",
             ikb([[btn("❌ انصراف", "adm_gate")]]))


def adm_gate_add_submit(ctx, text):
    norm = normalize_channel(text)
    if not norm:
        ctx.send("⚠️ لینک یا یوزرنیم معتبر نیست. دوباره ارسال کنید.", ikb([[btn("❌ انصراف", "adm_gate")]]))
        return
    link, name = norm
    if any(_ch_hash(x) == _ch_hash(link) or str(parse_channel(x)).lower() == name.lower() for x in gate_channels()):
        return adm_gate(ctx, "ℹ️ این کانال از قبل در لیست هست.")
    # اعتبارسنجی: اگر اکانت نتونه لیست اعضا رو بگیره، افزودنش همه‌ی کاربرها رو قفل می‌کرد
    client, loop = _G["client"], _G["loop"]
    if not (_G["running"] and client is not None and loop is not None):
        ctx.send("⚠️ اکانت یوزربات وصل نیست؛ اول با «🔑 اتصال اکانت» (یا /gatelogin) لاگین کنید.",
                 ikb([[btn("❌ انصراف", "adm_gate")]]))
        return
    ctx.send("⏳ در حال بررسی کانال ...")
    try:
        title, count = asyncio.run_coroutine_threadsafe(g_validate_channel(client, link), loop).result(timeout=40)
    except Exception as e:
        log("[gate] validate channel error:", link, repr(e))
        ctx.send("❌ نتوانستم کانال را اضافه کنم. مطمئن شوید لینک درست است و اکانت "
                 f"({html.escape(str(_G['account'] or '؟'))}) مالک/ادمین کانال است.\n"
                 f"خطا: {html.escape(str(e) or repr(e))}",
                 ikb([[btn("❌ انصراف", "adm_gate")]]))
        return
    set_gate_channels(gate_channels() + [link])
    adm_gate(ctx, f"✅ کانال «{html.escape(title)}» اضافه شد ({count} عضو). از این پس کاربران باید در آن عضو باشند.")


def adm_gate_delete(ctx, h):
    links = gate_channels()
    target = next((lk for lk in links if _ch_hash(lk) == h), None)
    if not target:
        return adm_gate(ctx, "⚠️ این کانال دیگر در لیست نیست.")
    set_gate_channels([lk for lk in links if lk != target])
    g_forget_channel(target)
    adm_gate(ctx, f"🗑 کانال {html.escape(str(target))} حذف شد.")


# ---------------------------------------------------------------------------
# پنل ادمین (داخل ربات)
# ---------------------------------------------------------------------------
# کلید: (عنوان, نوع, حداقل, حداکثر)
FIELDS = {
    "trial_gb": ("حجم تست رایگان (گیگ)", "float", 0.01, 100),
    "trial_days": ("مدت تست رایگان (روز)", "int", 1, 365),
    "trial_max_per_user": ("حداکثر تست برای هر کاربر (۰ = نامحدود)", "int", 0, 1000),
    "price_config": ("قیمت هر گیگ (تومان)", "int", 1, 1000000),
    "default_days": ("مدت اعتبار کانفیگ خریداری‌شده (روز)", "int", 1, 3650),
    "gb_options": ("حجم‌های قابل خرید (با کاما جدا کنید، مثلاً 5,10,20,50)", "gblist", 0, 0),
    "card_number": ("شماره کارت (۱۶ رقم)", "card", 0, 0),
    "card_owner": ("نام صاحب کارت", "text", 0, 60),
    "min_topup": ("حداقل مبلغ شارژ (تومان)", "int", 1000, 100000000),
    "welcome_text": ("متن خوشامد (پیام /start)", "text", 0, 1500),
    "ticket_max_open": ("حداکثر تیکت باز برای هر کاربر (۰ = نامحدود)", "int", 0, 100),
    "ticket_max_chars": ("حداکثر طول پیام پشتیبانی (۰ = نامحدود)", "int", 0, 4000),
}


def field_value(key):
    if key == "gb_options":
        return ", ".join(fmt_gb(x) for x in gb_options())
    defaults = {"trial_gb": "0.1", "trial_days": "1", "trial_max_per_user": "1", "price_config": "3500",
                "default_days": "30", "min_topup": "10000", "ticket_max_open": "3", "ticket_max_chars": "1500",
                "card_owner": "", "card_number": "", "welcome_text": DEFAULT_WELCOME}
    return str(get_setting(key, defaults.get(key, "")))


def field_btn(key, label=None):
    return btn(label or FIELDS[key][0].split(" (")[0], "af:" + key)


def adm_home(ctx):
    steps.pop(ctx.chat_id, None)
    ctx.show("🛠 <b>پنل ادمین</b>", ikb([
        [btn("🎁 تست رایگان", "adm_trial"), btn("💰 قیمت و حجم‌ها", "adm_price")],
        [btn("💳 کارت و شارژ", "adm_card"), field_btn("welcome_text", "📝 متن خوشامد")],
        [btn("👥 مدیریت کاربر", "adm_user"), btn("📊 آمار", "adm_stats")],
        [btn("🎧 پشتیبانی", "adm_support"), btn("📢 عضویت اجباری", "adm_gate")],
        [btn("📣 پیام همگانی", "adm_bc")],
        [btn("🏠 منو", "menu")]]))


def adm_trial(ctx):
    on = trial_enabled()
    ctx.show(f"🎁 <b>تنظیمات تست رایگان</b>\n\n"
             f"وضعیت: {'✅ روشن' if on else '⛔️ خاموش'}\n📦 حجم: {fmt_gb(trial_gb())} گیگ\n"
             f"⏳ مدت: {trial_days()} روز\n👤 حداکثر برای هر کاربر: {trial_max() or 'نامحدود'}",
             ikb([[btn("⛔️ خاموش کردن" if on else "✅ روشن کردن", "adm_tt")],
                  [field_btn("trial_gb", "📦 حجم"), field_btn("trial_days", "⏳ مدت")],
                  [field_btn("trial_max_per_user", "👤 حداکثر برای هر کاربر")],
                  [btn("⬅️ بازگشت", "adm")]]))


def adm_price(ctx):
    ctx.show(f"💰 <b>قیمت و حجم‌ها</b>\n\n💵 قیمت هر گیگ: {money(price_per_gb())} تومان\n"
             f"⏳ مدت اعتبار هر کانفیگ: {buy_days()} روز\n📦 حجم‌های قابل خرید: {field_value('gb_options')} گیگ",
             ikb([[field_btn("price_config", "💵 قیمت هر گیگ")],
                  [field_btn("default_days", "⏳ مدت اعتبار")],
                  [field_btn("gb_options", "📦 حجم‌های قابل خرید")],
                  [btn("⬅️ بازگشت", "adm")]]))


def adm_card(ctx):
    pend = q("SELECT COUNT(*) FROM topup_requests WHERE status='pending'", fetch="one")
    ctx.show(f"💳 <b>کارت و شارژ</b>\n\n💳 شماره کارت: <code>{card_number() or '—'}</code>\n"
             f"👤 صاحب کارت: {html.escape(card_owner() or '—')}\n💵 حداقل شارژ: {money(min_topup())} تومان\n"
             f"⏳ درخواست‌های در انتظار: {int(pend[0]) if pend else 0}",
             ikb([[field_btn("card_number", "💳 شماره کارت")],
                  [field_btn("card_owner", "👤 نام صاحب کارت")],
                  [field_btn("min_topup", "💵 حداقل شارژ")],
                  [btn("⬅️ بازگشت", "adm")]]))


BACK_FOR = {"trial_gb": "adm_trial", "trial_days": "adm_trial", "trial_max_per_user": "adm_trial",
            "price_config": "adm_price", "default_days": "adm_price", "gb_options": "adm_price",
            "card_number": "adm_card", "card_owner": "adm_card", "min_topup": "adm_card", "welcome_text": "adm",
            "ticket_max_open": "adm_support", "ticket_max_chars": "adm_support"}


def adm_field_ask(ctx, key):
    if key not in FIELDS:
        return
    steps[ctx.chat_id] = {"step": "adm_set", "key": key, "ts": time.time()}
    cur = html.escape(field_value(key)) or "—"
    ctx.show(f"✏️ <b>{FIELDS[key][0]}</b>\n\nمقدار فعلی: <code>{cur}</code>\n\nمقدار جدید را بفرستید:",
             ikb([[btn("❌ انصراف", BACK_FOR.get(key, "adm"))]]))


def adm_field_set(ctx, key, text):
    title, kind, lo, hi = FIELDS[key]
    back = BACK_FOR.get(key, "adm")
    text = (text or "").strip()
    err, val = None, None
    if kind == "int":
        n = parse_int(text)
        if n is None or not (lo <= n <= hi):
            err = f"یک عدد صحیح بین {lo} و {hi} بفرستید."
        else:
            val = str(n)
    elif kind == "float":
        n = parse_float(text)
        if n is None or not (lo <= n <= hi):
            err = f"یک عدد بین {lo} و {hi} بفرستید (مثلاً 0.5)."
        else:
            val = ("%g" % n)
    elif kind == "gblist":
        vals = []
        for part in re.split(r"[,\s،]+", text.translate(_DIGITS)):
            try:
                v = float(part.replace("٫", "."))
            except ValueError:
                continue
            if 0 < v <= 10000 and v not in vals:
                vals.append(v)
        if not vals:
            err = "حداقل یک عدد بفرستید، مثلاً: 5,10,20,50"
        else:
            val = ",".join(fmt_gb(v) for v in sorted(vals)[:12])
    elif kind == "card":
        digits = re.sub(r"\D", "", text.translate(_DIGITS))
        if len(digits) != 16:
            err = "شماره کارت باید ۱۶ رقم باشد."
        else:
            val = digits
    else:  # text
        if not text or len(text) > hi:
            err = f"متن خالی نباشد و از {hi} کاراکتر بیشتر نباشد."
        else:
            val = text
    if err:
        ctx.send("⚠️ " + err, ikb([[btn("❌ انصراف", back)]]))
        return
    set_setting(key, val)
    steps.pop(ctx.chat_id, None)
    ctx.send(f"✅ «{title}» ذخیره شد.")
    {"adm_trial": adm_trial, "adm_price": adm_price, "adm_card": adm_card, "adm_support": adm_support,
     "adm": adm_home}[back](ctx)


def adm_trial_toggle(ctx):
    set_setting("trial_enabled", "0" if trial_enabled() else "1")
    adm_trial(ctx)


def adm_stats(ctx):
    def one(sql):
        r = q(sql, fetch="one")
        return r if r else (0, 0)
    users = one("SELECT COUNT(*), COALESCE(SUM(wallet),0) FROM users")
    cfgs = one("SELECT COUNT(*), 0 FROM user_configs")
    trials = one("SELECT COUNT(*), 0 FROM free_trials")
    orders = one("SELECT COUNT(*), COALESCE(SUM(price),0) FROM orders")
    topups = one("SELECT COUNT(*), COALESCE(SUM(amount),0) FROM topup_requests WHERE status='approved'")
    pend = one("SELECT COUNT(*), 0 FROM topup_requests WHERE status='pending'")
    tks = one("SELECT COUNT(*), 0 FROM tickets WHERE status='open'")
    ctx.show(f"📊 <b>آمار</b>\n\n👥 کاربران: {users[0]}\n💼 مجموع موجودی کیف پول‌ها: {money(users[1])} تومان\n"
             f"📦 کانفیگ‌ها: {cfgs[0]}\n🎁 کاربران تست‌گرفته: {trials[0]}\n"
             f"🛒 فروش: {orders[0]} سفارش، {money(orders[1])} تومان\n"
             f"💳 شارژهای تاییدشده: {topups[0]} مورد، {money(topups[1])} تومان\n⏳ شارژ در انتظار: {pend[0]}\n🎫 تیکت باز: {tks[0]}",
             ikb([[btn("🔄 بروزرسانی", "adm_stats"), btn("⬅️ بازگشت", "adm")]]))


def adm_user_ask(ctx):
    steps[ctx.chat_id] = {"step": "adm_user", "ts": time.time()}
    ctx.show("👥 <b>مدیریت کاربر</b>\n\nآیدی عددی کاربر را بفرستید:", ikb([[btn("❌ انصراف", "adm")]]))


def adm_user_card(ctx, target):
    row = q("SELECT username, first_name, wallet, banned, banned_until FROM users WHERE user_id=?", (target,), fetch="one")
    if not row:
        ctx.send("⚠️ کاربری با این آیدی پیدا نشد (هنوز ربات را استارت نکرده).", ikb([[btn("⬅️ بازگشت", "adm")]]))
        return
    uname, fname, wallet, banned, until = row
    is_ban = int(banned or 0) == 1 and (float(until or 0) == 0 or float(until or 0) > time.time())
    ctx.send(f"👤 <b>کاربر</b> <code>{target}</code>\n\nنام: {html.escape(fname or '—')}\n"
             f"یوزرنیم: {('@' + html.escape(uname)) if uname else '—'}\n💼 موجودی: {money(wallet or 0)} تومان\n"
             f"📦 کانفیگ‌ها: {count_configs(target)}\n🎁 تست‌های گرفته‌شده: {trial_info(target)}\n"
             f"وضعیت: {'🚫 مسدود' if is_ban else '✅ عادی'}",
             ikb([[btn("➕ افزایش موجودی", f"au_add:{target}"), btn("➖ کاهش موجودی", f"au_sub:{target}")],
                  [btn("🔄 ریست تست رایگان", f"au_rt:{target}"),
                   btn("✅ آزاد کردن" if is_ban else "🚫 مسدود کردن", f"au_ban:{target}")],
                  [btn("⬅️ بازگشت", "adm")]]))


def adm_wallet_ask(ctx, op, target):
    steps[ctx.chat_id] = {"step": "adm_wallet", "op": op, "target": target, "ts": time.time()}
    ctx.show(f"{'➕ افزایش' if op == 'add' else '➖ کاهش'} موجودی کاربر <code>{target}</code>\n\nمبلغ (تومان) را بفرستید:",
             ikb([[btn("❌ انصراف", "adm")]]))


def adm_wallet_apply(ctx, op, target, text):
    amount = parse_int(text)
    if not amount or amount > MAX_TOPUP * 10:
        ctx.send("⚠️ یک عدد معتبر بفرستید.", ikb([[btn("❌ انصراف", "adm")]]))
        return
    steps.pop(ctx.chat_id, None)
    if op == "add":
        bal = wallet_add(target, amount, f"admin_add:{ctx.uid}")
        send(target, f"💼 مبلغ {money(amount)} تومان توسط مدیریت به کیف پول شما اضافه شد.\nموجودی جدید: {money(bal)} تومان")
    else:
        bal = wallet_deduct(target, amount, f"admin_sub:{ctx.uid}")
        if bal is None:
            ctx.send("⚠️ موجودی کاربر از این مبلغ کمتره.", ikb([[btn("⬅️ بازگشت", "adm")]]))
            return
    ctx.send(f"✅ انجام شد. موجودی جدید کاربر: {money(bal)} تومان")
    adm_user_card(ctx, target)


def adm_bc_ask(ctx):
    steps[ctx.chat_id] = {"step": "adm_bc", "ts": time.time()}
    ctx.show("📢 <b>پیام همگانی</b>\n\nمتن پیام را بفرستید (به همه‌ی کاربران ارسال می‌شود):", ikb([[btn("❌ انصراف", "adm")]]))


def adm_bc_confirm(ctx, text):
    n = q("SELECT COUNT(*) FROM users", fetch="one")
    steps[ctx.chat_id] = {"step": "adm_bc_go", "text": text, "ts": time.time()}
    ctx.send(f"📢 پیش‌نمایش:\n\n{text}\n\n— — —\nارسال برای {int(n[0]) if n else 0} کاربر؟",
             ikb([[btn("✅ ارسال", "adm_bc_go"), btn("❌ لغو", "adm")]]))


def adm_bc_run(admin_chat, text):
    rows = q("SELECT user_id FROM users WHERE COALESCE(banned,0)=0", fetch="all") or []
    ok = fail = 0
    for (uid,) in rows:
        j = send(uid, text)
        if j.get("ok"):
            ok += 1
        else:
            fail += 1
        time.sleep(0.06)
    send(admin_chat, f"📢 پیام همگانی تمام شد.\n✅ موفق: {ok}\n❌ ناموفق: {fail}")


# ---------------------------------------------------------------------------
# مسیریابی آپدیت‌ها
# ---------------------------------------------------------------------------
steps = {}                       # chat_id -> وضعیت مرحله‌ای (مثلاً منتظر مبلغ/رسید)
STEP_TTL = 3600
_locks = defaultdict(threading.Lock)
_hits = defaultdict(lambda: deque(maxlen=12))


def rate_limited(uid):
    if is_admin(uid):
        return False
    now = time.time()
    dq = _hits[uid]
    dq.append(now)
    return len(dq) >= 10 and now - dq[0] < 6


def handle_callback(cb):
    data = cb.get("data") or ""
    msg = cb.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    frm = cb.get("from") or {}
    uid = frm.get("id", chat_id)
    BG.submit(api, "answerCallbackQuery", {"callback_query_id": cb.get("id")}, 5)
    if chat_id is None:
        return
    ctx = Ctx(chat_id, uid, msg.get("message_id"), frm.get("username"), frm.get("first_name"))
    if uid not in _known:
        ensure_user(uid, ctx.username, ctx.first_name)

    # ---- فقط ادمین ----
    if data == "adm" or data.startswith(("adm_", "af:", "au_", "tp_", "tk_", "ag_")):
        if not is_admin(uid):
            return
        if data == "adm":
            return adm_home(ctx)
        if data == "adm_trial":
            steps.pop(chat_id, None)
            return adm_trial(ctx)
        if data == "adm_price":
            steps.pop(chat_id, None)
            return adm_price(ctx)
        if data == "adm_card":
            steps.pop(chat_id, None)
            return adm_card(ctx)
        if data == "adm_tt":
            return adm_trial_toggle(ctx)
        if data == "adm_support":
            steps.pop(chat_id, None)
            return adm_support(ctx)
        if data == "adm_st":
            return adm_support_toggle(ctx)
        if data == "adm_tickets":
            return adm_tickets(ctx)
        if data == "adm_gate":
            return adm_gate(ctx)
        if data == "ag_tg":
            set_setting("gate_enabled", "0" if gate_enabled() else "1")
            return adm_gate(ctx)
        if data == "ag_fo":
            set_setting("gate_fail_open", "0" if gate_fail_open() else "1")
            return adm_gate(ctx)
        if data == "ag_login":
            return g_begin_login(ctx.chat_id)
        if data == "ag_disc":
            g_disconnect()
            return adm_gate(ctx, "🗑 اکانت قطع شد و سشن پاک شد.")
        if data == "ag_add":
            return adm_gate_add_ask(ctx)
        if data.startswith("ag_del:"):
            return adm_gate_delete(ctx, data[7:])
        if data.startswith(("tk_re:", "tk_cl:")):
            tid = parse_int(data.split(":", 1)[1])
            if tid:
                if data.startswith("tk_re:"):
                    admin_ticket_reply_ask(ctx, tid)
                else:
                    admin_ticket_close(ctx, tid)
            return
        if data == "adm_stats":
            return adm_stats(ctx)
        if data == "adm_user":
            return adm_user_ask(ctx)
        if data == "adm_bc":
            return adm_bc_ask(ctx)
        if data == "adm_bc_go":
            st = steps.pop(chat_id, None) or {}
            if st.get("step") != "adm_bc_go":
                return
            ctx.show("⏳ ارسال شروع شد؛ بعد از پایان گزارش می‌دم.")
            BG.submit(adm_bc_run, chat_id, st["text"])
            return
        if data.startswith("af:"):
            return adm_field_ask(ctx, data[3:])
        if data.startswith(("tp_ok:", "tp_no:")):
            rid = parse_int(data.split(":", 1)[1])
            if rid:
                admin_topup_decision(ctx, rid, data.startswith("tp_ok:"))
            return
        if data.startswith("au_"):
            action, _, t = data.partition(":")
            target = parse_int(t)
            if not target:
                return
            if action == "au_add":
                return adm_wallet_ask(ctx, "add", target)
            if action == "au_sub":
                return adm_wallet_ask(ctx, "sub", target)
            if action == "au_rt":
                q("DELETE FROM free_trials WHERE user_id=?", (target,), write=True)
                ctx.send(f"✅ تست رایگان کاربر {target} ریست شد.")
                return adm_user_card(ctx, target)
            if action == "au_ban":
                row = q("SELECT banned, banned_until FROM users WHERE user_id=?", (target,), fetch="one")
                cur = bool(row and int(row[0] or 0) == 1 and (float(row[1] or 0) == 0 or float(row[1] or 0) > time.time()))
                set_banned(target, not cur)
                ctx.send(f"✅ کاربر {target} {'آزاد شد' if cur else 'مسدود شد'}.")
                return adm_user_card(ctx, target)
        return

    # ---- کاربر عادی ----
    if data in ("topup", "tm1", "tm2") or data.startswith("tp2"):
        log(f"🔘 دکمه {data} از کاربر {uid} | شارژ فوری فعال: {shop_enabled()}")
    if data == "menu" or data == "cancel":
        steps.pop(chat_id, None)
        return show_menu(ctx)
    steps.pop(chat_id, None)           # هر دکمه‌ی دیگه، مرحله‌ی نیمه‌کاره رو پاک می‌کنه
    if data == "trial":
        return action_trial(ctx)
    if data == "buy":
        return action_buy(ctx)
    if data == "me":
        return action_me(ctx)
    if data == "support":
        return action_support_start(ctx)
    if data == "topup":
        return action_topup(ctx)
    if data == "tm1":
        return action_topup_card(ctx)
    if data == "tm2":
        return action_topup_m2(ctx) if shop_enabled() else action_topup_card(ctx)
    if data.startswith("tp2chk:"):
        return topup2_check_btn(ctx, parse_int(data.split(":", 1)[1]))
    if data.startswith("tp2can:"):
        return topup2_cancel(ctx, parse_int(data.split(":", 1)[1]))
    if data.startswith("bg:"):
        g = parse_gb_option(data[3:])
        return buy_confirm(ctx, g) if g else action_buy(ctx)
    if data.startswith("bc:"):
        parts = data.split(":")
        g = parse_gb_option(parts[1]) if len(parts) == 3 else None
        price = parse_int(parts[2]) if len(parts) == 3 else None
        if not g or price is None:
            return action_buy(ctx)
        return buy_do(ctx, g, price)
    show_menu(ctx)


def handle_message(msg):
    chat_id = (msg.get("chat") or {}).get("id")
    frm = msg.get("from") or {}
    uid = frm.get("id", chat_id)
    if chat_id is None:
        return
    ctx = Ctx(chat_id, uid, None, frm.get("username"), frm.get("first_name"))
    text = (msg.get("text") or "").strip()
    photos = msg.get("photo")

    if is_admin(uid) and admin_gate_handler(msg, chat_id, uid, text):   # لاگین/مدیریت اکانت عضویت اجباری
        return
    if uid not in _known:
        ensure_user(uid, ctx.username, ctx.first_name)
    elif text.startswith("/start"):
        BG.submit(ensure_user, uid, ctx.username, ctx.first_name)
    if text.startswith("/start") or text.startswith("/cancel"):
        steps.pop(chat_id, None)
        return show_menu(ctx)
    if text.startswith("/admin") and is_admin(uid):
        return adm_home(ctx)
    if text.startswith("/shoptest") and is_admin(uid):
        return admin_shoptest(ctx)
    if text.startswith("/support"):
        steps.pop(chat_id, None)
        return action_support_start(ctx)

    st = steps.get(chat_id)
    if st and time.time() - st.get("ts", 0) > STEP_TTL:
        steps.pop(chat_id, None)
        st = None
    step = (st or {}).get("step")

    if step and step.startswith("adm_") and is_admin(uid):
        if step == "adm_set":
            return adm_field_set(ctx, st["key"], text)
        if step == "adm_user":
            target = parse_int(text)
            if not target:
                return ctx.send("⚠️ آیدی عددی معتبر بفرستید.", ikb([[btn("❌ انصراف", "adm")]]))
            steps.pop(chat_id, None)
            return adm_user_card(ctx, target)
        if step == "adm_wallet":
            return adm_wallet_apply(ctx, st["op"], st["target"], text)
        if step == "adm_tk_reply":
            return admin_ticket_reply_send(ctx, st["tid"], text)
        if step == "adm_gate_add":
            return adm_gate_add_submit(ctx, text)
        if step == "adm_bc":
            if not text:
                return ctx.send("⚠️ فقط متن بفرستید.", ikb([[btn("❌ انصراف", "adm")]]))
            return adm_bc_confirm(ctx, text)
    if step == "support_message":
        return support_got_message(ctx, text)
    if step == "topup_amount":
        return topup_got_amount(ctx, text)
    if step == "topup2_amount":
        return topup2_got_amount(ctx, text)
    if step == "topup_receipt":
        if photos:
            return topup_got_receipt(ctx, photos[-1]["file_id"])
        return ctx.send("📷 لطفاً <b>عکس رسید</b> را بفرستید.", ikb([[btn("❌ انصراف", "cancel")]]))
    show_menu(ctx)


def process_update(update):
    t0 = time.time()
    sent = (update.get("message") or {}).get("date")
    try:
        if "callback_query" in update:
            chat = ((update["callback_query"].get("message") or {}).get("chat") or {})
            uid = (update["callback_query"].get("from") or {}).get("id", chat.get("id"))
            handler, payload = handle_callback, update["callback_query"]
        elif "message" in update:
            chat = update["message"].get("chat") or {}
            uid = (update["message"].get("from") or {}).get("id", chat.get("id"))
            handler, payload = handle_message, update["message"]
        else:
            return
        chat_id = chat.get("id")
        # فقط چت خصوصی
        if str(chat.get("type") or "").lower() in ("group", "supergroup", "channel") or (isinstance(chat_id, int) and chat_id < 0):
            return
        if chat_id is None or rate_limited(uid) or is_banned(uid):
            return
        with _locks[chat_id]:            # آپدیت‌های یک کاربر پشت‌سرهم، کاربرهای مختلف موازی
            if handler is handle_callback:
                data, cb_id, frm = payload.get("data"), payload.get("id"), payload.get("from") or {}
            else:
                data, cb_id, frm = None, None, payload.get("from") or {}
            if not gate_pass(chat_id, uid, data, cb_id, frm.get("username"), frm.get("first_name")):
                return
            handler(payload)
    except Exception as e:
        log("⚠️ خطا در پردازش آپدیت:", repr(e))
        reset_conn()
    finally:
        lag = f"{t0 - sent:.1f}s" if sent else "-"
        log(f"⏱ تأخیر دریافت: {lag} | پردازش: {time.time() - t0:.1f}s")


POLL_TIMEOUT = int(os.getenv("POLL_TIMEOUT", "1"))


def get_updates(offset):
    params = {"timeout": POLL_TIMEOUT}
    if offset:
        params["offset"] = offset
    try:
        return SESSION.get(BASE_URL + "/getUpdates", params=params, timeout=35).json()
    except Exception as e:
        log("⚠️ getUpdates:", e)
        return {"ok": False, "result": []}


def main():
    init_db()
    log("✅ ربات روشن شد. ادمین‌ها:", sorted(ADMIN_IDS))
    try:
        g_boot_restore()
    except Exception as e:
        log("⚠️ g_boot_restore:", repr(e))
    threading.Thread(target=gate_reconnect_watcher, daemon=True).start()
    if shop_enabled():
        threading.Thread(target=shop_poll_loop, daemon=True).start()
    else:
        log("ℹ️ SHOP_* تنظیم نشده؛ شارژ فوری (mode2) غیرفعاله")
    last_id = 0
    while True:
        try:
            t0 = time.time()
            data = get_updates(last_id + 1 if last_id else None)
            if data.get("ok") and data.get("result"):
                for upd in data["result"]:
                    last_id = upd["update_id"]
                    WORKERS.submit(process_update, upd)
            elif time.time() - t0 < 3:
                time.sleep(1 if not data.get("ok") else 0.2)
        except Exception as e:
            log("⚠️ خطای حلقه‌ی اصلی:", repr(e))
            reset_conn()
            time.sleep(2)


if __name__ == "__main__":
    main()
