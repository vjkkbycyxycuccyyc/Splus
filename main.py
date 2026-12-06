# -*- coding: utf-8 -*-
"""
تبچی سروش‌پلاس  ✦  Tabchi PRO  (نسخه‌ی فارسی)

نصب:   pip install -U spluspy      (اختیاری برای /منابع در ترموکس: pkg install python-psutil)
اجرا:  python tabchi.py

همه‌ی دستورها فارسی‌اند؛ برای شروع در پیوی اکانت بفرست:  /راهنما

بخش‌های راهنما:
  /راهنما ارسال      ارسال و فوروارد همگانی، توقف فوری
  /راهنما استوری     استوری تبلیغاتی (دستی و خودکار)
  /راهنما خودکار     ارسال، فوروارد و چت خودکار
  /راهنما منشی       پاسخ‌گوی خودکار پیوی
  /راهنما گروه       عضویت، ادد، خروج، لینکدونی
  /راهنما پاکسازی    مخاطبین و پاکسازی اکانت
  /راهنما پروفایل    نام، بیو، آیدی، عکس
  /راهنما مدیریت     ادمین‌ها و پشتیبان‌گیری
  /راهنما وضعیت      پنل، آمار، منابع سیستم
  /راهنما همه        همه‌ی دستورها یک‌جا

نکته: تنظیمات داخل tabchi_config.json کنار همین فایل ذخیره می‌شود.
"""
import asyncio
import getpass
import inspect
import json
import os
import random
import re
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

try:
    import psutil
except ImportError:
    # اختیاری: فقط برای /منابع لازم است. ترموکس:  pkg install python-psutil
    psutil = None

try:
    from spluspy import Client
    from spluspy.tl.functions.messages import ImportChatInviteRequest, AddChatUserRequest
    from spluspy.tl.functions.channels import JoinChannelRequest, InviteToChannelRequest
    from spluspy.tl.functions.contacts import AddContactRequest
    from spluspy.tl.functions.photos import DeletePhotosRequest
    from spluspy.tl.types import InputPhoto, UserStatusEmpty
except ImportError as _imp_err:
    print(f"❌ ابتدا کتابخانه را نصب کنید: pip install spluspy  ({_imp_err})")
    sys.exit(1)

try:
    from spluspy.tl.functions.messages import CheckChatInviteRequest
except ImportError:
    CheckChatInviteRequest = None

try:
    from spluspy.tl.types import MessageEntityTextUrl
except ImportError:
    MessageEntityTextUrl = None

# |========> سازگاری استوری با نسخه‌های مختلف کتابخانه <========|

# --- بخش استوری (اختیاری؛ اگر نسخه‌ی کتابخانه نداشته باشد برنامه بدون استوری کار می‌کند) ---
try:
    from spluspy.tl.types import (
        InputMediaUploadedPhoto,
        InputMediaUploadedDocument,
        DocumentAttributeVideo,
        InputPrivacyValueAllowAll,
    )
    STORY_TYPES_OK = True
except ImportError:
    STORY_TYPES_OK = False

try:
    from spluspy.tl.functions.stories import SendStoryRequest
except ImportError:
    SendStoryRequest = None

# spluspy 2.2.x تابع stories.sendStory را ندارد؛ اینجا با همان الگوی کلاس‌های کتابخانه
# (مثل EditStoryRequest) خودمان می‌سازیم. شناسه‌ی سازنده برای لایه‌ی 182 است.
if SendStoryRequest is None:
    try:
        import struct
        from spluspy.tl.functions.stories import TLRequest as _TLRequest, TLObject as _TLObject

        class SendStoryRequest(_TLRequest):  # noqa: F811
            CONSTRUCTOR_ID = 0xe4e6694b
            SUBCLASS_OF_ID = 0x8af52aac

            def __init__(self, peer, media, privacy_rules, random_id=None, pinned=None,
                         noforwards=None, media_areas=None, caption=None, entities=None, period=None):
                self.peer = peer
                self.media = media
                self.privacy_rules = privacy_rules
                self.random_id = random_id if random_id is not None else int.from_bytes(
                    os.urandom(8), "big", signed=True)
                self.pinned = pinned
                self.noforwards = noforwards
                self.media_areas = media_areas
                self.caption = caption
                self.entities = entities
                self.period = period

            async def resolve(self, client, utils):
                self.peer = utils.get_input_peer(await client.get_input_entity(self.peer))
                if self.media:
                    self.media = utils.get_input_media(self.media)

            def to_dict(self):
                return {
                    "_": "SendStoryRequest",
                    "peer": self.peer.to_dict() if isinstance(self.peer, _TLObject) else self.peer,
                    "media": self.media.to_dict() if isinstance(self.media, _TLObject) else self.media,
                    "privacy_rules": [x.to_dict() if isinstance(x, _TLObject) else x for x in (self.privacy_rules or [])],
                    "random_id": self.random_id,
                    "caption": self.caption,
                    "period": self.period,
                }

            def _bytes(self):
                has_caption = bool(self.caption)
                has_entities = bool(self.entities)
                flags = (
                    (1 if has_caption else 0)
                    | (2 if has_entities else 0)
                    | (4 if self.pinned else 0)
                    | (8 if self.period is not None else 0)
                    | (16 if self.noforwards else 0)
                    | (32 if self.media_areas else 0)
                )
                vec = b"\x15\xc4\xb5\x1c"
                return b"".join((
                    struct.pack("<I", self.CONSTRUCTOR_ID),
                    struct.pack("<I", flags),
                    self.peer._bytes(),
                    self.media._bytes(),
                    b"" if not self.media_areas else b"".join(
                        (vec, struct.pack("<i", len(self.media_areas)),
                         b"".join(x._bytes() for x in self.media_areas))),
                    self.serialize_bytes(self.caption) if has_caption else b"",
                    b"" if not has_entities else b"".join(
                        (vec, struct.pack("<i", len(self.entities)),
                         b"".join(x._bytes() for x in self.entities))),
                    vec, struct.pack("<i", len(self.privacy_rules)),
                    b"".join(x._bytes() for x in self.privacy_rules),
                    struct.pack("<q", self.random_id),
                    b"" if self.period is None else struct.pack("<i", int(self.period)),
                ))
    except Exception as _story_err:
        SendStoryRequest = None

try:
    from spluspy.tl.functions.stories import DeleteStoriesRequest
except ImportError:
    DeleteStoriesRequest = None

try:
    from spluspy.tl.functions.users import GetFullUserRequest
except ImportError:
    GetFullUserRequest = None

try:
    from spluspy.tl.functions.stories import GetPeerStoriesRequest
except ImportError:
    GetPeerStoriesRequest = None


# --- ریکشن (اختیاری) ---
try:
    from spluspy.tl.functions.messages import SendReactionRequest
    from spluspy.tl.types import ReactionEmoji
except ImportError:
    SendReactionRequest = None
    ReactionEmoji = None


# |========> تنظیمات اصلی <========|

VERSION = "3.1"

# متنی که ته پیام‌های تبچی می‌آید؛ اگر نمی‌خواهی، خالی بگذار: CREDIT = ""
CREDIT = "@m3dpy"

# شماره‌ی اکانت (اگر خالی بماند موقع اجرا پرسیده می‌شود)
PHONE_NUMBER = "+989967921454"

# آیدی عددی ادمین اصلی؛ اگر 0 بگذاری، خودِ اکانت تبچی ادمین اصلی می‌شود
MAIN_ADMIN_ID = 66009832

# لاگ‌ها به‌جای کنسول به یک ربات سروش‌پلاس (Bot API) فرستاده می‌شوند.
# قبلش باید در پیوی همان ربات «استارت» زده باشی.
LOG_BOT_TOKEN = "71447561:qvj5Vg3TxsYa7Wj-9IrhP5_ZpRKBNXxeE74"
LOG_CHAT_ID = 0              # آیدی عددیِ گیرنده‌ی لاگ؛ اگر 0 باشد ادمین اصلی (MAIN_ADMIN_ID) است
LOG_ALSO_CONSOLE = False     # True = علاوه بر ربات، توی کنسول هم چاپ شود
LOG_FLUSH_EVERY = 2.0        # لاگ‌ها هر چند ثانیه یک‌جا و در یک پیام فرستاده شوند
LOG_CHUNK = 800              # حداکثر طول هر پیام لاگ (بلندتر از این خطای 414 می‌دهد: متن فارسی در آدرس چند برابر می‌شود)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SESSION_NAME = os.path.join(BASE_DIR, "tabchi_session")
CONFIG_FILE = os.path.join(BASE_DIR, "tabchi_config.json")
STORY_MEDIA_BASE = os.path.join(BASE_DIR, "story_media")

START_TIME = time.time()

# لیست لینکدونی‌ها (آیدی یا لینک splus.ir) را اینجا قرار بده
LINKDONI_LIST = [
    "@Linkv",
    "@Linkv29",
    "@Pishtaz_linkDoini",
    "@numb_lin",
]

# متن‌های پیش‌فرض حالت خجالتیِ چت رندوم (با /افزودن متن خجالتی و /حذف متن خجالتی مدیریت می‌شود)
DEFAULT_SHY_TEXTS = [
    "🚶‍♀🚶‍♀",
]

# متن‌های پیش‌فرض چت خودکار (با /افزودن متن و /حذف متن هم می‌توانی مدیریت کنی)
DEFAULT_CHAT_TEXTS = [
    "بچها نفر چنتا استیکر بفرستین پیوی مه از ریپورتی در بیام ممنون:|",
    "من رل هیچ پسری نیستم(پروفایل 90 درصد دخترا چند سال پیش)😂🐈",
    "منم اصلا به زندگیم رل نزدم و نمیزنم هیچ موقع😒🥹",
    "ادمین گروه تو دزد داره همش لینک میفرستن پیوی🐈",
    "احسان جو هستی بیا پی کارت دارم",
    "بچها برای ترم اخر کدوم بخش خوبه؟؟😐",
    "خوشگلم و هزارتا خاطر خا دارم🐈‍⬛️🦋",
    "کاش بشه دوباره برم هرات جو خو🥲👩‍🦯",
    "رل گدا پی🐈‍⬛️",
    "ابجی یه دیقه میایی پیوی کارت دارم🥹",
    "مخو از هراتم شماها از کجایم بچه ها🫤",
    "خستههه شدمممممم",
    "رل چیش ساوز پی👀",
    "طرف اماده پیوی سین نمیزنم میگه تو‌ رباتی😔😂🦶🏻",
    "بچها یک فیلتر خوبی بفرستین برام یا پروکسی🥲🥲",
    "چقد هوا سرده کسیو نداریم بغلش گرم بشیم😏😂",
    "بچها شماره خو ایشته مخفی کنم کسی بلده بگه بهم🥹",
    "پشماام قابلیت جدید رو دیدین؟؟",
    "همی خره ریمو کن هعی پیوی فحش میده😕😕",
    "امشاو میگن شب جمعس🙈😂❤️",
    "فیلم جدید هنانه رو دیدی؟ 🥹💦",
    "کانال عاشقانه دارین بفرستین بهم🥲❣",
    "کی میره خودی مه بریم کلاس زبان؟😐🦋",
    "🐈میو میو",
    "سلامم خار دشت؟😏🐈",
]

# زمان‌ها و محدودیت‌ها
SEEN_DELAY = (3, 10)         # سین پیوی بعد از یک تاخیر تصادفی در این بازه (ثانیه)
CONVO_DELAY = 5              # فاصله‌ی پیش‌فرض بین پیام‌های مکالمه (ثانیه)
CONVO_MIN_DELAY = 2          # کمترین فاصله‌ی مجاز (ثانیه)
# زمان شروع این اجرا؛ پیام‌های قدیمیِ‌تر (انباشته‌شده وقتی ربات خاموش بود) اجرا نمی‌شوند.
# بعد از ری‌استارت درونی، زمان همان لحظه‌ی ری‌استارت است.
START_TS = float(os.environ.get("TABCHI_START_TS") or time.time())
STARTUP_DELAY = 120          # ارسال گروهی خودکار و عضویت، این‌قدر (ثانیه) بعد از روشن شدن شروع می‌شوند
_BOOT_AT = time.time()       # لحظه‌ی شروع این پروسه
PV_BACKLOG_GRACE = 600       # پیام کاربرانِ عادیِ پیوی تا این‌قدر (ثانیه) قبل از شروع هنوز پاسخ می‌گیرند
SEND_DELAY = 5               # فاصله‌ی پایه‌ی بین ارسال به هر گپ (ثانیه)؛ خودکار کم و زیاد می‌شود
SEND_DELAY_MAX = 40          # سقفِ فاصله‌ی ارسال وقتی سرور/فلود فشار می‌آورد
GROUP_REST_EVERY = 25        # بعد از هر چند ارسال به گروه، یک استراحت کوتاه
GROUP_REST_RANGE = (10, 25)  # بازه‌ی استراحت (ثانیه)
PV_PARALLEL = 30             # حداکثر چند پیوی هم‌زمان مکالمه بگیرند
PV_QUIET = 2.0               # ارسال گروه تا این‌قدر بعد از آخرین فعالیت پیوی صبر می‌کند (اولویت پیوی)
PV_YIELD_MAX = 10            # حداکثر صبر ارسال گروه برای اولویت پیوی
PV_RETRY_MAX = 6             # اگر پاسخ به یک پیوی خطا خورد (فلود/خطای سرور)، حداکثر این‌قدر دوباره به صف برمی‌گردد
PV_RETRY_BASE = 15           # فاصله‌ی اولین تلاش دوباره (ثانیه)؛ هر بار دو برابر می‌شود (سقف ۵ دقیقه)
PV_ITEM_TIMEOUT = 900        # اگر پاسخ به یک پیوی بیشتر از این‌قدر (ثانیه) گیر کرد، رها و دوباره به صف برمی‌گردد
PING_EVERY = 30              # هر چند ثانیه ربات لاگ یک پیام آزمایشی به پیوی تبچی بفرستد
PING_TIMEOUT = 15            # پیام آزمایشی باید در این مدت (ثانیه) برسد
PING_FAILS = 2               # بعد از این‌همه پیام آزمایشیِ پشت‌سرهم که نرسید → ری‌استارت کامل
PING_PREFIX = "🔄 tabchi-ping-"
DEAF_PV_GRACE = 3600         # بعد از ری‌استارتِ «کر شدن»، پیوی‌های تا این‌قدر (ثانیه) قبل از شروع هم جواب می‌گیرند
JOIN_GAP = 8                 # حداقل فاصله‌ی دو عضویت (ثانیه)
MAX_GROUPS = 65              # عضویت خودکار فقط وقتی تعداد گروه‌ها کمتر از این باشد (کانال هیچ‌وقت)
GROUP_COUNT_TTL = 300        # تعداد گروه‌ها هر چند ثانیه دوباره از لیست گفتگوها شمرده شود
LINK_SCAN_POSTS = 50         # از هر کانال لینکدونی چند پست آخر خوانده شود
LINK_SCAN_EVERY = 600        # حداقل فاصله‌ی دو بار خواندن پست‌های قبلی کانال‌ها (ثانیه)
LINK_SCAN_MEMORY = 5000      # لینک‌های خوانده‌شده به خاطر می‌مانند تا دوباره وارد صف نشوند
JOIN_QUEUE_MAX = 10          # بیش از این‌همه عضویت در انتظار → لینک‌های جدید به صف ذخیره می‌روند
SECRETARY_DELAY = 100        # تاخیر پیش‌فرض پاسخ منشی (ثانیه)
MAX_TEXT = 4000              # حداکثر طول هر پیام
AUTOCLEAR_INTERVAL = 900     # چرخه‌ی پاکسازی خودکار (ثانیه)
SAVELINK_INTERVAL = 150      # چرخه‌ی عضویت در لینک‌های ذخیره‌شده (ثانیه)
FLOOD_MAX_SLEEP = 120        # سقف انتظار روی فلود‌ویت (ثانیه)
STORY_CAPTION_MAX = 2048     # حداکثر طول کپشن استوری
STORY_CHECK_EVERY = 300      # هر چند ثانیه بررسی شود استوری هنوز فعال است یا منقضی شده
STORY_RETRY_AFTER = 1800     # اگر انتشار استوری خطا خورد، حداقل این‌قدر (ثانیه) بعد دوباره امتحان شود
STORY_KEEP_IDS = 30          # تعداد آیدی استوری که برای حذف نگه داشته می‌شود
PROBE_TEXT = "🚶‍♀"  # پیام آزمایشی پاکسازی برای تشخیص گروه‌های بسته
REACT_COUNT = 5              # روی چند پیام آخر گروه بسته ریکشن بزند
REACT_DELAY = 1              # فاصله‌ی بین دو ریکشن (ثانیه)
REACT_EMOJIS = ["👍", "❤️", "🔥"]   # ایموجی‌هایی که سروش‌پلاس می‌پذیرد


# |========> ابزارهای کوچک <========|

_LOG_BUF: deque = deque(maxlen=500)
_log_state = {"on": True, "started": False, "bot": None, "fails": 0, "broken_until": 0.0, "dropped": 0}


def _console(text: str) -> None:
    try:
        print(text, flush=True)
    except Exception:
        pass


def log(*args) -> None:
    """لاگ امن: به ربات لاگ فرستاده می‌شود (به‌جای کنسول). تا قبل از راه‌افتادن ربات لاگ،
    یا وقتی ربات در دسترس نیست، یا بیرون از حلقه‌ی asyncio، در کنسول چاپ می‌شود."""
    try:
        text = " ".join(str(a) for a in args)
    except Exception:
        return
    to_bot = bool(LOG_BOT_TOKEN) and _log_state["on"] and time.time() >= _log_state["broken_until"]
    in_loop = True
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        in_loop = False
    if to_bot and _log_state["started"] and in_loop:
        if len(_LOG_BUF) == _LOG_BUF.maxlen:
            _log_state["dropped"] += 1
        _LOG_BUF.append(f"[{time.strftime('%H:%M:%S')}] {text}")
        if LOG_ALSO_CONSOLE:
            _console(text)
    else:
        _console(text)


def _log_chat() -> int:
    try:
        return int(LOG_CHAT_ID or cfg["main_admin_id"] or ME_ID)
    except Exception:
        return 0


def _drain_chunk() -> str:
    lines, size = [], 0
    while _LOG_BUF:
        line = _LOG_BUF[0]
        if len(line) > LOG_CHUNK:
            line = line[:LOG_CHUNK - 3] + "..."
        if lines and size + len(line) + 1 > LOG_CHUNK:
            break
        _LOG_BUF.popleft()
        lines.append(line)
        size += len(line) + 1
    if _log_state["dropped"]:
        lines.insert(0, f"⚠️ {_log_state['dropped']} خط لاگ به‌خاطر شلوغی حذف شد.")
        _log_state["dropped"] = 0
    return "\n".join(lines)


async def _send_log_text(text: str) -> bool:
    """یک پیام به ربات لاگ؛ در صورت خطا همان متن در کنسول چاپ می‌شود تا لاگ گم نشود."""
    chat = _log_chat()
    if not chat:
        _console(text)
        return False
    try:
        bot = _log_state["bot"]
        if bot is None:
            from spluspy import Robot
            bot = _log_state["bot"] = Robot(LOG_BOT_TOKEN, db_path=os.path.join(BASE_DIR, "tabchi_logbot.sqlite"))
        await asyncio.wait_for(bot.sendMessage(chat, text), 20)
        _log_state["fails"] = 0
        return True
    except Exception as e:
        _log_state["fails"] += 1
        _console(f"⚠️ ارسال لاگ به ربات ناموفق ({type(e).__name__}: {str(e)[:150]}) — در کنسول:\n{text}")
        if _log_state["fails"] >= 5:
            _log_state["fails"] = 0
            _log_state["broken_until"] = time.time() + 300      # ۵ دقیقه کنسول، بعد دوباره امتحان
            _console("⚠️ ربات لاگ ۵ بار پشت‌سرهم جواب نداد؛ ۵ دقیقه لاگ‌ها در کنسول می‌آیند. "
                     "مطمئن شو در پیوی ربات لاگ «استارت» زده‌ای.")
        fw = flood_seconds(e)
        if fw:
            await asyncio.sleep(min(fw, 60))
        return False


async def _log_worker() -> None:
    while True:
        await asyncio.sleep(LOG_FLUSH_EVERY)
        if not _LOG_BUF:
            continue
        if time.time() < _log_state["broken_until"] or not _log_state["on"]:
            while _LOG_BUF:
                _console(_LOG_BUF.popleft())
            continue
        for _ in range(5):                       # چند تکه‌ی پشت‌سرهم تا صف لاگ عقب نماند
            if not _LOG_BUF:
                break
            if not await _send_log_text(_drain_chunk()):
                break


async def flush_logs(timeout: float = 8.0) -> None:
    """لاگ‌های باقی‌مانده را همین الان می‌فرستد (قبل از ری‌استارت)."""
    t0 = time.time()
    while _LOG_BUF and time.time() - t0 < timeout:
        if not await _send_log_text(_drain_chunk()):
            break


def start_log_bot() -> None:
    _log_state["on"] = bool(cfg["log_to_bot"])
    if _log_state["started"] or not LOG_BOT_TOKEN:
        return
    _log_state["started"] = True
    spawn(_log_worker())


def flood_seconds(e: Exception) -> int:
    """اگر خطا فلود‌ویت بود تعداد ثانیه را برمی‌گرداند، وگرنه 0."""
    sec = getattr(e, "seconds", None)
    if isinstance(sec, int) and sec > 0:
        return sec
    name = type(e).__name__
    text = str(e)
    if "FloodWait" in name or "FloodError" in name or "wait of" in text:
        m = re.search(r"(\d+)", text)
        return int(m.group(1)) if m else 60
    return 0


def split_text(text: str, limit: int = MAX_TEXT) -> List[str]:
    """متن بلند را خط‌به‌خط به تکه‌های کوچک‌تر از limit می‌شکند."""
    if len(text) <= limit:
        return [text]
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit and cur:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    if cur.strip():
        chunks.append(cur)
    return chunks


async def say(event, text: str) -> None:
    """پاسخ (ریپلای) به پیام دستور."""
    try:
        for chunk in split_text(text):
            await event.reply(chunk)
    except Exception as e:
        log(f"⚠️ خطا در ارسال پاسخ: {e!r}")


# |========> ظاهر پیام‌ها <========|

HR = "┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈┈"


def header(title: str, subtitle: str = "") -> str:
    """کادر عنوان بالای پیام‌ها."""
    out = f"╭──────────────────╮\n   ✦ {title} ✦\n"
    if subtitle:
        out += f"   {subtitle}\n"
    return out + "╰──────────────────╯\n"


def footer() -> str:
    credit = f" • {CREDIT}" if CREDIT else ""
    return f"\n{HR}\n  ⌯ تبچی پرو v{VERSION}{credit}"


def row(label: str, value) -> str:
    return f"◈ {label}: {value}"


def onoff(v) -> str:
    return "🟢" if v else "⚪️"


def bar(pct, width: int = 10) -> str:
    """نوار پیشرفت ▰▰▰▱▱"""
    try:
        pct = max(0.0, min(100.0, float(pct)))
    except (TypeError, ValueError):
        pct = 0.0
    filled = int(round(pct / 100 * width))
    return "▰" * filled + "▱" * (width - filled)


def fmt_duration(sec: float) -> str:
    sec = int(max(0, sec))
    d, rem = divmod(sec, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = [f"{v} {unit}" for v, unit in ((d, "روز"), (h, "ساعت"), (m, "دقیقه")) if v]
    if s or not parts:
        parts.append(f"{s} ثانیه")
    return " و ".join(parts)


# |========> ذخیره‌ی تنظیمات (JSON) <========|

DEFAULT_CONFIG = {
    "main_admin_id": MAIN_ADMIN_ID,
    "admin_list": [],
    "ignore_pvs": [],
    "saved_links": [],
    "secretary_text": "",
    "secretary_ref": None,      # {"chat_id": ..., "msg_id": ...} بنر منشی (عکس/متن فرمت‌دار)
    "safe_mode": 0,             # حالت ایمن فعال است؟
    "safe_backup": None,        # نام، بیو و عکس‌های پروفایل قبل از حالت ایمن (برای برگشت)
    "safe_prev": None,          # وضعیت استوری خودکار قبل از حالت ایمن
    "secretary_delay": SECRETARY_DELAY,
    "secretary_on": 1,          # منشی فعال است؟ (خاموش = مکث، بنر ذخیره می‌ماند)
    "auto_chat": {"status": 1, "time": 550},
    "dead_groups": [],          # گروه‌های مرده (چند بار پشت‌سرهم ارسال ناممکن بوده)؛ از ارسال‌ها کنار گذاشته می‌شوند
    "dead_strikes": {},         # شمارنده‌ی خطای پشت‌سرهم هر گروه
    "chat_mode": "shy",         # حالت چت رندوم: shy (خجالتی، پیش‌فرض) یا flatter (چاپلوس)
    "shy_texts": [],            # اگر خالی باشد از DEFAULT_SHY_TEXTS استفاده می‌شود
    "chat_texts": [],           # اگر خالی باشد از DEFAULT_CHAT_TEXTS استفاده می‌شود
    "convo": {},                # پیام‌های مکالمه: {"شماره": {"chat_id", "msg_id", "text"}}
    "convo_delay": CONVO_DELAY,
    "convo_on": 1,              # مکالمه‌ی پیوی فعال است؟ (خاموش = مکث، پیام‌ها ذخیره می‌مانند)
    "auto_seen": 1,             # سین خودکار پیوی (همیشه روشن)
    "seen_delay": list(SEEN_DELAY),
    "convo_done": [],           # کاربرانی که مکالمه برایشان ارسال شده
    "auto_join": 0,             # پیش‌فرض خاموش؛ با /عضویت خودکار روشن
    "log_to_bot": 1,            # لاگ‌ها به ربات لاگ فرستاده شوند؟ (با /لاگ خاموش | روشن)
    "auto_clear": 1,
    "react_closed": 1,          # ریکشن روی پیام‌های گروه بسته
    "save_links": 1,
    "auto_forward": None,       # {"chat_id": ..., "msg_id": ...}
    "auto_send": None,          # {"chat_id", "msg_id", "text"} یا متن ساده
    "send_on": 1,               # ارسال خودکار فعال است؟ (خاموش = مکث، پیام ذخیره می‌ماند)
    "forward_on": 1,            # فوروارد خودکار فعال است؟
    "send_interval": 900,       # ثانیه
    "forward_interval": 900,    # ثانیه
    "sent_total": 0,
    # استوری
    "story_period": 24,         # مدت ماندگاری استوری (ساعت)
    "scanned_links": [],        # لینک‌هایی که قبلاً از پست‌های کانال‌ها برداشته شده‌اند
    "story_expires": 0,         # زمان انقضای استوریِ منتشرشده (ثانیه‌ی یونیکس)
    "story_ids": [],            # آیدی استوری‌هایی که تبچی منتشر کرده
    "auto_story": None,         # {"file", "kind", "meta", "caption"}
    "story_auto": {"status": 0, "hours": 6},
}


class Config:
    """تنظیمات پایدار؛ هر مقداردهی بلافاصله روی دیسک ذخیره می‌شود."""

    def __init__(self, path: str):
        self.path = path
        self.data = json.loads(json.dumps(DEFAULT_CONFIG))
        self.load()

    def load(self) -> None:
        try:
            with open(self.path, "r", encoding="utf8") as f:
                saved = json.load(f)
            for k, v in saved.items():
                self.data[k] = v
        except FileNotFoundError:
            pass
        except Exception as e:
            log(f"⚠️ خواندن تنظیمات ناموفق بود، از پیش‌فرض استفاده می‌شود: {e!r}")
        if not isinstance(self.data.get("auto_chat"), dict):
            self.data["auto_chat"] = dict(DEFAULT_CONFIG["auto_chat"])
        if not isinstance(self.data.get("story_auto"), dict):
            self.data["story_auto"] = dict(DEFAULT_CONFIG["story_auto"])

    def save(self) -> None:
        tmp = self.path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf8") as f:
                json.dump(self.data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.path)
        except Exception as e:
            log(f"⚠️ ذخیره‌ی تنظیمات ناموفق بود: {e!r}")

    def __getitem__(self, k):
        return self.data[k]

    def __setitem__(self, k, v):
        self.data[k] = v
        self.save()


cfg = Config(CONFIG_FILE)
ME_ID = 0


# |========> کلاینت <========|

try:
    client = Client(SESSION_NAME, auto_reconnect=True, connection_retries=None, retry_delay=1)
except TypeError:
    client = Client(SESSION_NAME)


# |========> زمان‌بندی کارها <========|

class Jobs:
    """زمان‌بند ساده‌ی مبتنی بر asyncio (جایگزین APScheduler)."""

    def __init__(self):
        self.tasks: Dict[str, asyncio.Future] = {}

    def has(self, job_id: str) -> bool:
        t = self.tasks.get(job_id)
        return t is not None and not t.done()

    def remove(self, job_id: str) -> None:
        t = self.tasks.pop(job_id, None)
        if t is not None:
            t.cancel()

    def add(self, job_id: str, fn, seconds: float, first_delay: Optional[float] = None) -> None:
        """first_delay: صبر قبل از اولین اجرا (پیش‌فرض: همان seconds)."""
        self.remove(job_id)
        self.tasks[job_id] = asyncio.ensure_future(self._loop(job_id, fn, seconds, first_delay))

    async def _loop(self, job_id, fn, seconds, first_delay=None):
        await asyncio.sleep(first_delay if first_delay is not None else seconds)
        while True:
            try:
                await fn()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log(f"⚠️ خطا در کار «{job_id}»: {e!r}")
            await asyncio.sleep(seconds)


jobs = Jobs()
_BG: set = set()


def spawn(coro):
    """اجرای کوروتین در پس‌زمینه با ثبت خطا."""
    task = asyncio.ensure_future(coro)
    _BG.add(task)

    def _done(t):
        _BG.discard(t)
        if not t.cancelled() and t.exception() is not None:
            log(f"⚠️ خطا در وظیفه‌ی پس‌زمینه: {t.exception()!r}")

    task.add_done_callback(_done)
    return task


# |========> مسیرهای هم‌زمان: پیوی ⟷ گروه <========|
# پیوی و گروه هر کدام مسیر جدا دارند و هم‌زمان کار می‌کنند.
# ارسال گروه با «ضربان‌ساز» تطبیقی انجام می‌شود تا به سرور فشار نیاید.

_pv_last = 0.0          # زمان آخرین فعالیت پیوی (برای اولویت پیوی)
_join_lock = asyncio.Lock()
_join_last = 0.0
_join_penalty = 0.0     # جریمه‌ی موقت بعد از خطای سرور
_join_waiting = 0       # تعداد عضویت‌های در صف


async def tmo(coro, seconds: float = 30):
    """اجرای یک درخواست با سقف زمان؛ اتصال گیرکرده کل مسیر پیوی را قفل نکند."""
    return await asyncio.wait_for(coro, seconds)


def _pv_touch() -> None:
    """ثبت فعالیت پیوی؛ ارسال گروه چند ثانیه عقب می‌نشیند تا پیوی اول جواب بگیرد."""
    global _pv_last
    _pv_last = time.time()


_send_hold_until = 0.0   # تا این زمان، هیچ مسیری (گروه/پیوی) نباید ارسال کند (فلود فعال)


def hold_sends(seconds: float) -> None:
    """فلود سمت سرور روی کل اکانت اثر دارد؛ همه‌ی مسیرها باید هم‌زمان عقب بنشینند."""
    global _send_hold_until
    _send_hold_until = max(_send_hold_until, time.time() + min(float(seconds), FLOOD_MAX_SLEEP))


async def wait_hold(gen=None) -> None:
    while True:
        left = _send_hold_until - time.time()
        if left <= 0 or (gen is not None and gen != stopper.generation):
            return
        await asyncio.sleep(min(1.0, left))


_TRANSIENT_MARKERS = ("servererror", "internal_server_error", "internal server", "rpcerror 500",
                      "session is closed", "not connected", "connection closed", "websocket",
                      "timed out", "timeout", "connection reset", "broken pipe")


def is_transient(e: Exception) -> bool:
    """خطای موقتِ سرور/شبکه (۵۰۰، قطع اتصال، تایم‌اوت)؛ نه فلود و نه خطای دائمی."""
    if flood_seconds(e):
        return False
    if isinstance(e, (asyncio.TimeoutError, ConnectionError, OSError)):
        return True
    blob = (type(e).__name__ + " " + str(e)).lower()
    return any(m in blob for m in _TRANSIENT_MARKERS)


def is_already_joined(e: Exception) -> bool:
    """«از قبل عضو است» (نام خطا در سروش‌پلاس: USER_ALREADY_JOINED / ALREADY_PARTICIPANT)."""
    blob = (type(e).__name__ + " " + str(e)).lower().replace("_", "").replace(" ", "")
    return "alreadyjoined" in blob or "alreadyparticipant" in blob


async def wait_link(timeout: float = 90) -> bool:
    """تا وصل بودن کلاینت صبر می‌کند (حداکثر timeout ثانیه)."""
    t0 = time.time()
    while True:
        try:
            if client.is_connected():
                return True
        except Exception:
            pass
        if time.time() - t0 > timeout:
            return False
        await asyncio.sleep(2)


async def nap(seconds: float, gen=None) -> None:
    """خواب قطع‌پذیر: با /توقف (تغییر generation) فوراً بیدار می‌شود."""
    end = time.time() + max(0.0, seconds)
    while True:
        left = end - time.time()
        if left <= 0 or (gen is not None and gen != stopper.generation):
            return
        await asyncio.sleep(min(1.0, left))


class Pacer:
    """ضربان‌ساز تطبیقی: روی فلود/خطای سرور کند می‌شود، با موفقیت‌های پشت‌سرهم آرام‌آرام تند."""

    def __init__(self, base: float, cap: float, yield_pv: bool = False,
                 rest_every: int = 0, rest_range=(10, 25)):
        self.base, self.cap = float(base), float(cap)
        self.delay = float(base)
        self.yield_pv = yield_pv
        self.rest_every, self.rest_range = rest_every, rest_range
        self.streak = 0
        self.count = 0

    async def before(self, gen=None) -> None:
        if not await wait_link(30):
            log("⚠️ اتصال برقرار نیست؛ ارسال با تاخیر ادامه می‌یابد.")
        await wait_hold(gen)                    # فلودِ فعال (از هر مسیری) → همه صبر می‌کنند
        if self.yield_pv:                       # اولویت با پیوی
            t0 = time.time()
            while (time.time() - _pv_last < PV_QUIET and time.time() - t0 < PV_YIELD_MAX
                   and (gen is None or gen == stopper.generation)):
                await asyncio.sleep(0.5)

    def slow(self, factor: float = 1.5) -> None:
        self.delay = min(self.cap, self.delay * factor)
        self.streak = 0

    def ok(self) -> None:
        self.streak += 1
        if self.streak >= 4 and self.delay > self.base:
            self.delay = max(self.base, self.delay * 0.8)
            self.streak = 0

    async def pause(self, gen=None, override: Optional[float] = None) -> None:
        d = override if override is not None else self.delay
        await nap(max(0.5, d * random.uniform(0.8, 1.25)), gen)
        self.count += 1
        if self.rest_every and self.count % self.rest_every == 0:
            await nap(random.uniform(*self.rest_range), gen)

    async def cooldown(self, gen=None, secs: Optional[float] = None) -> None:
        await nap(secs if secs is not None else random.uniform(8, 15), gen)
        await wait_link()


_group_pacer = Pacer(SEND_DELAY, SEND_DELAY_MAX, yield_pv=False,
                     rest_every=GROUP_REST_EVERY, rest_range=GROUP_REST_RANGE)
_pv_pacer = Pacer(SEND_DELAY, 30)
_group_lane = asyncio.Lock()    # مسیر گروه: ارسال‌های گروهی نوبتی‌اند
_pv_lane = asyncio.Lock()       # مسیر پیوی (جدا از گروه)
_wire = asyncio.Lock()          # نوبتِ ارسال: هر لحظه فقط یک ارسال در راه است؛ پیوی و گروه نوبتی (FIFO) می‌فرستند


# |========> لینک‌ها و عضویت <========|

LINK_RE = re.compile(r'(?<![\w.\-/])(?:https?://)?splus\.ir/[^\s<>"\')\]]+', re.IGNORECASE)
_TRAIL = ".,;:!?،؛)»"


def clean_link(link: str) -> str:
    link = link.rstrip(_TRAIL)
    if not link.lower().startswith("http"):
        link = "https://" + link
    return link


def extract_links(text: str) -> List[str]:
    if not text:
        return []
    return [clean_link(m.group(0)) for m in LINK_RE.finditer(text)]


def message_links(msg) -> List[str]:
    """لینک‌های داخل متن + لینک‌های مخفی پشت متن (entity)، بدون تکرار."""
    links = extract_links(getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "")
    if MessageEntityTextUrl is not None:
        for ent in getattr(msg, "entities", None) or []:
            if isinstance(ent, MessageEntityTextUrl) and getattr(ent, "url", None):
                links.extend(extract_links(ent.url))
    seen, out = set(), []
    for link in links:
        if link not in seen:
            seen.add(link)
            out.append(link)
    return out


def parse_target(target: str):
    """('invite', hash) | ('user', username) | None"""
    t = (target or "").strip()
    m = re.match(r"(?i)^(?:https?://)?splus\.ir/(.+)$", t)
    path = m.group(1) if m else t
    path = path.split("?")[0].strip("/")
    if not path:
        return None
    low = path.lower()
    for pre in ("joingroup/", "joinchat/"):
        if low.startswith(pre):
            return ("invite", path[len(pre):].split("/")[0])
    if path.startswith("+"):
        return ("invite", path[1:].split("/")[0])
    first = path.split("/")[0]
    if first.lower() == "meet":
        return None
    return ("user", first.lstrip("@"))


async def _join_any_raw(target: str):
    """عضویت با لینک دعوت یا آیدی. موجودیت چت را برمی‌گرداند (اگر پیدا شود).
    اگر از قبل عضو باشد خطا نمی‌دهد. بقیه‌ی خطاها (از جمله فلود) بالا می‌روند."""
    parsed = parse_target(target)
    if parsed is None:
        raise ValueError("invalid target")
    kind, value = parsed
    try:
        if kind == "invite":
            res = await client(ImportChatInviteRequest(value))
            chats = getattr(res, "chats", None) or []
            return chats[0] if chats else None
        try:
            entity = await client.get_entity(value)
            await client(JoinChannelRequest(await client.get_input_entity(entity)))
            return entity
        except Exception as e:
            if flood_seconds(e) or is_already_joined(e):
                raise
            await client.join_chat(value)
            return await client.get_entity(value)
    except Exception as e:
        if is_already_joined(e):
            if kind == "user":
                try:
                    return await client.get_entity(value)
                except Exception:
                    return None
            return None
        raise


class GroupLimitReached(Exception):
    """تعداد گروه‌ها به سقف MAX_GROUPS رسیده است."""


class NotAGroup(Exception):
    """لینک مربوط به گروه نیست (کانال، کاربر یا ربات)."""


_group_count = {"t": 0.0, "n": 0}


async def group_count() -> int:
    """تعداد گروه‌های عضوشده (با کش، تا برای هر لینک همه‌ی گفتگوها اسکن نشود)."""
    if not _group_count["t"] or time.time() - _group_count["t"] > GROUP_COUNT_TTL:
        n = len((await all_chat())["group_id_list"])
        _group_count["n"], _group_count["t"] = n, time.time()
    return _group_count["n"]


def is_group_entity(chat) -> bool:
    """گروه معمولی یا سوپرگروه؟ (کانال، کاربر و ربات False)"""
    name = type(chat).__name__
    if name == "Chat":
        return True
    if name == "Channel":
        return bool(getattr(chat, "megagroup", False) or getattr(chat, "gigagroup", False))
    return False


async def _join_group_raw(target: str):
    """فقط اگر لینک مربوط به گروه باشد عضو می‌شود. اگر از قبل عضو باشد کاری نمی‌کند."""
    parsed = parse_target(target)
    if parsed is None:
        raise ValueError("invalid target")
    kind, value = parsed
    if kind == "user":
        entity = await client.get_entity(value)
        if not is_group_entity(entity):
            raise NotAGroup(target)
        if not getattr(entity, "left", True):      # از قبل عضو است
            return entity
    elif CheckChatInviteRequest is not None:
        info = await client(CheckChatInviteRequest(value))
        chat = getattr(info, "chat", None)
        if type(info).__name__ == "ChatInviteAlready":
            return chat
        if chat is not None:                       # پیش‌نمایش چت (ChatInvitePeek)
            if not is_group_entity(chat):
                raise NotAGroup(target)
        elif getattr(info, "broadcast", False) and not getattr(info, "megagroup", False):
            raise NotAGroup(target)
    res = await _join_any_raw(target)
    # اگر نوع چت قبل از عضویت معلوم نشده بود و کانال از آب درآمد، همان لحظه خارج می‌شویم
    if res is not None and not is_group_entity(res):
        try:
            await leave(res)
        except Exception as e:
            log(f"⚠️ خروج از کانال {target} ناموفق: {str(e)[:120]}")
        raise NotAGroup(target)
    _group_count["n"] += 1
    return res


async def join_any(target: str, groups_only: bool = False):
    """عضویت نوبتی با فاصله‌ی ایمن؛ بعد از خطای سرور خودکار کندتر می‌شود.
    با groups_only=True فقط وقتی تعداد گروه‌ها کمتر از MAX_GROUPS است و فقط در گروه عضو می‌شود."""
    global _join_last, _join_penalty, _join_waiting
    _join_waiting += 1
    try:
        async with _join_lock:
            # بررسی داخل قفل است تا عضویت‌های هم‌زمان از سقف رد نشوند
            if groups_only and await group_count() >= MAX_GROUPS:
                raise GroupLimitReached(target)
            wait = _join_last + JOIN_GAP + _join_penalty - time.time()
            if wait > 0:
                await asyncio.sleep(wait + random.uniform(0, 2))
            await wait_link()
            try:
                res = await (_join_group_raw if groups_only else _join_any_raw)(target)
                _join_penalty *= 0.6
                return res
            except Exception as e:
                if is_transient(e):
                    _join_penalty = min(60.0, _join_penalty * 2 if _join_penalty else 10.0)
                    await asyncio.sleep(min(_join_penalty, 20))
                raise
            finally:
                _join_last = time.time()
    finally:
        _join_waiting -= 1


def queue_link(link, force: bool = False) -> None:
    """لینک را (بدون بازنویسی کورکورانه‌ی لیست) به صف ذخیره‌شده‌ها اضافه می‌کند."""
    if not (force or cfg["save_links"]):
        return
    cur = list(cfg["saved_links"])
    if link not in cur:
        cur.append(link)
        cfg["saved_links"] = cur


async def resolve_chat(target: str):
    """وارد چت می‌شود و موجودیتش را برمی‌گرداند؛ اگر نشد از روی آیدی پیدا می‌کند."""
    chat = None
    try:
        chat = await join_any(target)
    except Exception:
        pass
    if chat is None:
        try:
            parsed = parse_target(target)
            if parsed and parsed[0] == "user":
                chat = await client.get_entity(parsed[1])
        except Exception:
            chat = None
    return chat


async def add_user_to_chat(chat, user_id) -> None:
    inp_user = await client.get_input_entity(user_id)
    if type(chat).__name__ == "Channel":
        await client(InviteToChannelRequest(await client.get_input_entity(chat), [inp_user]))
    else:
        await client(AddChatUserRequest(chat.id, inp_user, 0))


# |========> گفتگوها <========|

def dialog_kind(d) -> Optional[str]:
    try:
        if d.is_user:
            return "bot" if getattr(d.entity, "bot", False) else "private"
        if d.is_group:
            return "group"
        if d.is_channel:
            return "channel"
    except Exception:
        pass
    return None


_chat_cache = {"t": 0.0, "v": None}


async def _scan_dialogs():
    private_ids, group_ids, channel_ids = [], [], []
    async for d in client.iter_dialogs():
        kind = dialog_kind(d)
        if kind == "private":
            private_ids.append(d.id)
        elif kind == "group":
            group_ids.append(d.id)
        elif kind == "channel":
            channel_ids.append(d.id)
    return private_ids, group_ids, channel_ids


async def all_chat(max_age: float = 0) -> Dict[str, List[int]]:
    """لیست گپ‌ها. با max_age>0 (کارهای خودکار) از کش چند دقیقه‌ای استفاده می‌شود."""
    now = time.time()
    if max_age and _chat_cache["v"] is not None and now - _chat_cache["t"] < max_age:
        private_ids, group_ids, channel_ids = (list(x) for x in _chat_cache["v"])
    else:
        private_ids, group_ids, channel_ids = await _scan_dialogs()
        _chat_cache["v"], _chat_cache["t"] = (private_ids, group_ids, channel_ids), now
        private_ids, group_ids, channel_ids = list(private_ids), list(group_ids), list(channel_ids)
    ignore = set(cfg["ignore_pvs"])
    private_ids = [x for x in private_ids if x not in ignore]
    dead = set(cfg["dead_groups"])
    return {
        "private_id_list": private_ids,
        "group_id_list": group_ids,
        "live_group_id_list": [g for g in group_ids if g not in dead],   # بدون گروه‌های مرده
        "channel_id_list": channel_ids,
    }


async def get_contact_users() -> list:
    res = await client.get_contacts()
    users = getattr(res, "users", None)
    if users is None:
        users = list(res) if res else []
    return users


async def leave(chat_id) -> None:
    try:
        await client.delete_dialog(chat_id)
    except Exception:
        await client.leave_chat(chat_id)


# |========> ارسال همگانی (با گزارش و توقف) <========|

DEAD_STRIKES = 3     # بعد از این‌همه خطای دائمیِ پشت‌سرهم، گروه «مرده» حساب می‌شود
_DEAD_MARKERS = ("chatwriteforbidden", "userbannedinchannel", "channelprivate", "chatforbidden",
                 "peeridinvalid", "youcantwrite", "cannotwrite", "kickedfrom", "wasbanned", "notamember")


# بن / سکوت / بسته‌بودن گپ: همین یک خطا کافی است؛ ذخیره می‌شود، دیگر تلاشی نمی‌شود و ربات از گپ خارج می‌شود
_INSTANT_DEAD_MARKERS = ("chatwriteforbidden", "userbannedinchannel", "chatforbidden", "channelprivate",
                         "youcantwrite", "cannotwrite", "kickedfrom", "wasbanned")


def is_instant_dead(e: Exception) -> bool:
    if flood_seconds(e):
        return False
    blob = (type(e).__name__ + " " + str(e)).lower().replace("_", "").replace(" ", "").replace("'", "")
    return any(m in blob for m in _INSTANT_DEAD_MARKERS)


def is_closed_error(e: Exception) -> bool:
    """گپ بسته (نوشتن ممنوع)؛ فقط در این حالت قبل از خروج ریکشن امتحان می‌شود."""
    blob = (type(e).__name__ + " " + str(e)).lower().replace("_", "").replace(" ", "").replace("'", "")
    return any(m in blob for m in ("chatwriteforbidden", "youcantwrite", "cannotwrite"))


def is_dead_error(e: Exception) -> bool:
    """خطاهای دائمی (اخراج، بن، بسته‌شدن گروه)؛ نه فلود و خطاهای موقت."""
    if flood_seconds(e):
        return False
    blob = (type(e).__name__ + " " + str(e)).lower().replace("_", "").replace(" ", "").replace("'", "")
    return any(m in blob for m in _DEAD_MARKERS)


def note_group(gid, error: Optional[Exception] = None) -> None:
    """نتیجه‌ی ارسال به یک گروه را ثبت می‌کند؛ بعد از چند خطای دائمیِ پشت‌سرهم گروه را رها می‌کند."""
    key = str(gid)
    strikes = dict(cfg["dead_strikes"])
    if error is None:
        if key in strikes:
            del strikes[key]
            cfg["dead_strikes"] = strikes
        return
    if not is_dead_error(error):
        return
    instant = is_instant_dead(error)
    n = strikes.get(key, 0) + 1
    if instant or n >= DEAD_STRIKES:
        strikes.pop(key, None)
        if gid not in cfg["dead_groups"]:
            cfg["dead_groups"] = list(cfg["dead_groups"]) + [gid]
            log(f"💀 گروه {gid} مرده حساب شد و از ارسال‌ها کنار رفت ({type(error).__name__}).")
            if instant:
                queue_leave(gid, react=is_closed_error(error))
    else:
        strikes[key] = n
    cfg["dead_strikes"] = strikes


_leave_queue: Optional[asyncio.Queue] = None


def queue_leave(gid, react: bool = False) -> None:
    """خروج از گپِ بن/ساکت/بسته؛ پشت‌سرهم و با فاصله تا فلود نشود. تلاش دوباره‌ای ندارد."""
    global _leave_queue
    if _leave_queue is None:
        _leave_queue = asyncio.Queue()
        spawn(_leave_worker())
    _leave_queue.put_nowait((gid, react))


async def _leave_worker() -> None:
    while True:
        gid, react = await _leave_queue.get()
        try:
            if react:
                await react_to_last(gid)         # گپ بسته: ریکشن باز بود می‌زند؛ بسته یا ارور → بدون تلاش دوباره، لفت
            await leave(gid)
            log(f"🚪 از گپ {gid} خارج شدم (بن / سکوت / بسته).")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            wait = flood_seconds(e)
            if wait:
                await asyncio.sleep(min(wait, FLOOD_MAX_SLEEP))
            log(f"⚠️ خروج از {gid} ناموفق بود (دوباره تلاش نمی‌شود؛ با /خروج مرده می‌توان زد): {e!r}")
        await asyncio.sleep(random.uniform(3, 6))


class StopSignal:
    """هر بار که generation زیاد شود، ارسال‌های در حال اجرا متوقف می‌شوند."""
    generation = 0


stopper = StopSignal()


@dataclass
class BroadcastResult:
    ok: int = 0
    fail: int = 0
    stopped: bool = False
    elapsed: float = 0.0


async def broadcast(targets, fn, delay: Optional[float] = None, track_dead: bool = False) -> BroadcastResult:
    """به همه‌ی targets می‌فرستد؛ با /توقف قطع می‌شود.
    گروه‌ها و پیوی‌ها مسیر جدا دارند؛ فاصله‌ی ارسال تطبیقی است (فلود/خطای سرور → کندتر)،
    خطای موقتِ سرور صبر و تکرار می‌شود و اگر اتصال خراب بماند ارسال با گزارش قطع می‌شود."""
    gen = stopper.generation
    res = BroadcastResult()
    t0 = time.time()
    pacer = _group_pacer if track_dead else _pv_pacer
    lane = _group_lane if track_dead else _pv_lane
    bad = 0                      # خطاهای موقتِ پشت‌سرهم
    if lane.locked():
        log("⏳ ارسال قبلی هنوز در جریان است؛ این ارسال در صف نوبت می‌ماند.")
    async with lane:
        for t in targets:
            if gen != stopper.generation:
                res.stopped = True
                break
            await pacer.before(gen)
            done = False
            last_err = None
            for attempt in (1, 2, 3):
                if gen != stopper.generation:
                    break
                try:
                    async with _wire:
                        await asyncio.wait_for(fn(t), 90)
                    res.ok += 1
                    done = True
                    bad = 0
                    pacer.ok()
                    break
                except Exception as e:
                    last_err = e
                    wait = flood_seconds(e)
                    if wait and attempt < 3:
                        pacer.slow(1.5)
                        hold_sends(wait)
                        await nap(min(wait, FLOOD_MAX_SLEEP), gen)
                        continue
                    if is_transient(e):
                        bad += 1
                        pacer.slow(2)
                        if attempt < 3:
                            await pacer.cooldown(gen)
                            continue
                    break
            if track_dead:
                note_group(t, None if done else last_err)
            if not done:
                res.fail += 1
                if res.fail <= 5:
                    log(f"⚠️ ارسال به {t} ناموفق: {type(last_err).__name__}: {str(last_err)[:150]}")
            if bad >= 12:                      # اتصال/سرور خراب است؛ بیشتر فشار نیار
                log("⛔️ خطای سرور پشت‌سرهم؛ ارسال متوقف شد.")
                res.stopped = True
                break
            if bad >= 6:
                await pacer.cooldown(gen, 60)
            await pacer.pause(gen, delay)
    res.elapsed = time.time() - t0
    if res.ok:
        cfg["sent_total"] = int(cfg["sent_total"]) + res.ok
    try:
        log(f"📤 {'گروه' if track_dead else 'پیوی'}: {res.ok} موفق، {res.fail} ناموفق از {len(targets)} "
            f"| فاصله‌ی فعلی {pacer.delay:.0f}s | {res.elapsed:.0f}s")
    except Exception:
        pass
    return res


def fmt_report(title: str, r: BroadcastResult, planned: int) -> str:
    state = "⛔️ متوقف شد" if r.stopped else "✅ تمام شد"
    return (
        header("گزارش", title)
        + f"\n{state}\n\n"
        + row("ارسال‌شده", r.ok) + "\n"
        + row("ناموفق", r.fail) + "\n"
        + row("هدف", planned) + "\n"
        + row("زمان", fmt_duration(r.elapsed))
        + footer()
    )


async def send_payload(target, payload, reply_to=None):
    """payload می‌تواند متن یا یک Message (با عکس/ویدیو/فرمت) باشد."""
    kw = {"reply_to": reply_to} if reply_to else {}
    try:
        return await client.send_message(target, payload, **kw)
    except (TypeError, ValueError, AttributeError):
        txt = payload if isinstance(payload, str) else getattr(payload, "text", None)
        if not txt:
            raise
        return await client.send_message(target, txt, **kw)


async def ref_payload(ref, fallback_text=None):
    """پیام ذخیره‌شده (chat_id, msg_id) را می‌گیرد؛ اگر نشد متن پشتیبان را برمی‌گرداند."""
    if isinstance(ref, str):
        return ref or None
    if isinstance(ref, dict):
        try:
            m = await tmo(client.get_messages(ref["chat_id"], ids=ref["msg_id"]), 30)
            if m:
                return m
        except Exception as e:
            log(f"⚠️ خواندن پیام ذخیره‌شده ناموفق بود: {e!r}")
        return ref.get("text") or fallback_text or None
    return fallback_text or None


# |========> دسترسی و ثبت دستورها <========|

def is_admin(uid) -> bool:
    return uid is not None and (uid == ME_ID or uid in cfg["admin_list"])


def is_owner(uid) -> bool:
    return uid is not None and (uid == ME_ID or uid == cfg["main_admin_id"])


# یکسان‌سازی املای فارسی: ي→ی ، ك→ک ، نیم‌فاصله/خط‌تیره/آندرلاین → فاصله
_CMD_TRANS = str.maketrans({"ي": "ی", "ك": "ک", "ـ": None, "\u200c": " ", "-": " ", "_": " "})


def normalize_command(name: str) -> str:
    return " ".join(name.translate(_CMD_TRANS).lower().split())


def _match_command(text: str):
    """(نام دستور, تعداد توکن‌های مصرف‌شده در متن اصلی) یا (None, 0).
    تعداد توکن از خود متن شمرده می‌شود، نه از نام یکسان‌شده؛ وگرنه «/ذخیره_استوری متن»
    (که یک توکن است) دو توکن حساب می‌شد و اولین کلمه‌ی کپشن می‌افتاد."""
    if not text:
        return None, 0, []
    if text.startswith("/"):        # اسلش اختیاری است: «/پنل» و «پنل» هر دو کار می‌کنند
        text = text[1:]
    tokens = text.split()
    if not tokens:
        return None, 0, []
    tokens[0] = tokens[0].split("@")[0]
    for n in range(min(len(tokens), 4), 0, -1):
        name = normalize_command(" ".join(tokens[:n]))
        if name in COMMANDS:
            return name, n, tokens
    return normalize_command(tokens[0]), 1, tokens


def parse_command(text: str):
    """'/ارسال پیوی' → ('ارسال پیوی', []) ؛ نام دستور می‌تواند چند کلمه باشد (طولانی‌ترین تطبیق)."""
    name, n, tokens = _match_command(text)
    if name is None:
        return None, []
    return name, tokens[n:]


def arg_text(text: str) -> str:
    """همه‌ی متن بعد از نام دستور (با حفظ خط‌های جدید)."""
    text = (text or "").strip()
    name, n, _ = _match_command(text)
    if name is None:
        return ""
    parts = text.split(None, n)
    return parts[n].strip() if len(parts) > n else ""


def parse_int_arg(args) -> Optional[int]:
    if len(args) != 1:
        return None
    try:
        return int(args[0])
    except ValueError:
        return None


ON_WORD, OFF_WORD, ALL_WORD = "روشن", "خاموش", "همه"


def parse_switch(word: str) -> Optional[bool]:
    """«روشن» → True ، «خاموش» → False ، غیر از این None"""
    word = normalize_command(word)
    if word == ON_WORD:
        return True
    if word == OFF_WORD:
        return False
    return None


@dataclass(frozen=True)
class Command:
    name: str
    fn: Callable
    section: Optional[str]
    args: str
    desc: str
    owner: bool
    need_reply: bool


COMMANDS: Dict[str, Command] = {}


def command(name: str, *, section: Optional[str] = None, args: str = "", desc: str = "",
            owner: bool = False, need_reply: bool = False):
    """ثبت دستور؛ راهنما به‌صورت خودکار از روی همین اطلاعات ساخته می‌شود."""
    key = normalize_command(name)

    def deco(fn):
        if key in COMMANDS:
            raise RuntimeError(f"دستور تکراری: {name}")
        COMMANDS[key] = Command(key, fn, section, args, desc, owner, need_reply)
        return fn

    return deco


# |========> راهنمای دسته‌بندی‌شده <========|

# (کلید, ایموجی, عنوان)
SECTIONS = [
    ("ارسال", "📡", "ارسال همگانی"),
    ("استوری", "📸", "استوری تبلیغاتی"),
    ("خودکار", "⏱", "ارسال و چت خودکار"),
    ("منشی", "🛎", "منشی"),
    ("گروه", "👥", "گروه‌ها و لینک‌ها"),
    ("پاکسازی", "🧹", "مخاطبین و پاکسازی"),
    ("پروفایل", "👤", "پروفایل"),
    ("مدیریت", "🛡", "ادمین و تنظیمات"),
    ("وضعیت", "📊", "وضعیت و اطلاعات"),
]


def commands_in(section_key: str) -> List[Command]:
    return [c for c in COMMANDS.values() if c.section == section_key]


def render_section(section) -> str:
    key, emoji, title = section
    out = f"╭─ {emoji} {title}\n│\n"
    for c in commands_in(key):
        hint = f"  ‹{c.args}›" if c.args else ""
        out += f"├ `/{c.name}`{hint}\n│    ↳ {c.desc}\n"
    return out + "╰──────────────\n"


def render_menu() -> str:
    out = header("تبچی پرو", "راهنمای جامع") + "\n"
    for key, emoji, title in SECTIONS:
        out += f"{emoji} `/راهنما {key}`  ▸  {title}  ({len(commands_in(key))})\n"
    out += (
        f"\n{HR}\n"
        "📚 `/راهنما همه`  ▸  همه‌ی دستورها یک‌جا\n"
        "🔢 یا با شماره‌ی بخش: `/راهنما 2`\n"
        "📸 استوری تبلیغاتی: `/راهنما استوری`"
    )
    return out + footer()


@command("راهنما")
async def cmd_help(event, args, reply):
    if not args:
        return await say(event, render_menu())
    key = normalize_command(args[0])
    if key == ALL_WORD:
        body = "\n".join(render_section(s) for s in SECTIONS)
        return await say(event, header("تبچی پرو", "همه‌ی دستورها") + "\n" + body + footer())
    chosen = None
    if key.isdigit() and 1 <= int(key) <= len(SECTIONS):
        chosen = SECTIONS[int(key) - 1]
    else:
        chosen = next((s for s in SECTIONS if normalize_command(s[0]) == key), None)
    if chosen is None:
        return await say(event, "❈ بخش پیدا نشد. `/راهنما` را بزن تا لیست بخش‌ها را ببینی.")
    await say(event, render_section(chosen) + footer())


# |========> ابزار مشترک دستورها <========|

async def switch_command(event, args, *, name: str, label: str, key: str,
                         job_id: Optional[str] = None, job_fn=None, interval: int = 0):
    """منطق مشترک دستورهای «روشن / خاموش»."""
    state = parse_switch(args[0]) if len(args) == 1 else None
    if state is None:
        return await say(event, f"❈ فرمت: `/{name} {ON_WORD}` یا `/{name} {OFF_WORD}`")
    running = jobs.has(job_id) if job_id else bool(cfg[key])
    if state and running:
        txt = f"❈ {label} از قبل روشن بود."
    elif not state and not running:
        txt = f"❈ {label} از قبل خاموش بود."
    else:
        cfg[key] = int(state)
        if job_id:
            if state:
                jobs.add(job_id, job_fn, interval)
            else:
                jobs.remove(job_id)
        txt = f"✅ {label} {ON_WORD if state else OFF_WORD} شد."
    await say(event, txt)


# |========> 📡 ارسال و فوروارد همگانی <========|

async def _forward_to(target, chat_id, msg_id) -> None:
    await client.forward_messages(target, msg_id, from_peer=chat_id)


def _has_content(msg) -> bool:
    return bool(msg.text or getattr(msg, "media", None))


async def _run_broadcast(event, targets, verb: str, noun: str, title: str, fn, track_dead: bool = False) -> None:
    await say(event, f"📤 در حال {verb} به {len(targets)} {noun} ... (توقف: /توقف)")
    result = await broadcast(targets, fn, track_dead=track_dead)
    await say(event, fmt_report(title, result, len(targets)))


@command("ارسال پیوی", section="ارسال", args="ریپلای",
         desc="ارسال پیام (متن، عکس، ویدیو...) به همه‌ی پیوی‌ها", need_reply=True)
async def cmd_send_pvs(event, args, reply):
    if not _has_content(reply):
        return await say(event, "❈ پیام ریپلای‌شده خالی است.")
    pvs = (await all_chat())["private_id_list"]
    await _run_broadcast(event, pvs, "ارسال", "پیوی", "ارسال به پیوی‌ها", lambda p: send_payload(p, reply))


@command("ارسال گروه", section="ارسال", args="ریپلای",
         desc="ارسال پیام به همه‌ی سوپرگروه‌ها", need_reply=True)
async def cmd_send_groups(event, args, reply):
    if not _has_content(reply):
        return await say(event, "❈ پیام ریپلای‌شده خالی است.")
    groups = (await all_chat())["live_group_id_list"]
    await _run_broadcast(event, groups, "ارسال", "گروه", "ارسال به گروه‌ها", lambda g: send_payload(g, reply),
                         track_dead=True)


@command("فوروارد پیوی", section="ارسال", args="ریپلای",
         desc="فوروارد پیام به همه‌ی پیوی‌ها", need_reply=True)
async def cmd_forward_pvs(event, args, reply):
    pvs = (await all_chat())["private_id_list"]
    await _run_broadcast(event, pvs, "فوروارد", "پیوی", "فوروارد به پیوی‌ها",
                         lambda p: _forward_to(p, reply.chat_id, reply.id))


@command("فوروارد گروه", section="ارسال", args="ریپلای",
         desc="فوروارد پیام به همه‌ی سوپرگروه‌ها", need_reply=True)
async def cmd_forward_groups(event, args, reply):
    groups = (await all_chat())["live_group_id_list"]
    await _run_broadcast(event, groups, "فوروارد", "گروه", "فوروارد به گروه‌ها",
                         lambda g: _forward_to(g, reply.chat_id, reply.id), track_dead=True)


@command("توقف", section="ارسال", desc="توقف فوری ارسال‌های در حال اجرا")
async def cmd_stop(event, args, reply):
    stopper.generation += 1
    await say(event, "⛔️ همه‌ی ارسال‌های در حال اجرا متوقف شدند.")


# |========> ⏱ ارسال، فوروارد و چت خودکار <========|

def sending_active() -> bool:
    """ارسال یا فوروارد خودکار روشن است؟"""
    return bool((cfg["auto_send"] and cfg["send_on"]) or (cfg["auto_forward"] and cfg["forward_on"]))


_scan_lock = asyncio.Lock()
_scan_last = 0.0


async def collect_channel_links() -> None:
    """لینک‌های LINK_SCAN_POSTS پست آخرِ همه‌ی کانال‌هایی که عضوشان هستیم را به صف اضافه می‌کند."""
    global _scan_last
    if not cfg["auto_join"] or _scan_lock.locked() or time.time() - _scan_last < LINK_SCAN_EVERY:
        return
    async with _scan_lock:
        _scan_last = time.time()
        gen = stopper.generation
        channels = (await all_chat(max_age=300))["channel_id_list"]
        seen = set(cfg["scanned_links"]) | set(cfg["saved_links"])
        found, read = [], 0
        for cid in channels:
            if gen != stopper.generation:
                break
            links = []
            try:
                async for post in client.iter_messages(cid, limit=LINK_SCAN_POSTS):
                    links.extend(message_links(post))
                read += 1
            except Exception as e:
                log(f"⚠️ خواندن پست‌های کانال {cid} ناموفق: {type(e).__name__}: {str(e)[:80]}")
                if flood_seconds(e):
                    break
            for link in links:                   # از جدید به قدیم
                if link not in seen:
                    seen.add(link)
                    found.append(link)
            await asyncio.sleep(2)
        if found:
            found.reverse()                      # صف از آخر برداشته می‌شود؛ جدیدترها آخر باشند
            queue = list(cfg["saved_links"])
            cfg["saved_links"] = queue + [x for x in found if x not in queue]
            cfg["scanned_links"] = (list(cfg["scanned_links"]) + found)[-LINK_SCAN_MEMORY:]
        log(f"🔗 {LINK_SCAN_POSTS} پست آخرِ {read} کانال خوانده شد؛ {len(found)} لینک جدید به صف رفت.")


_refill_lock = asyncio.Lock()


async def refill_groups() -> None:
    """بعد از پایان ارسال خودکار: گروه‌ها را تازه می‌شمارد و از صف لینک تا سقف MAX_GROUPS عضو می‌شود."""
    if _refill_lock.locked() or not (cfg["auto_join"] or cfg["save_links"]):
        return
    async with _refill_lock:
        gen = stopper.generation                 # با /توقف و /شکار خاموش متوقف می‌شود
        _group_count["t"] = 0.0                  # شمارش تازه، نه از کش
        count = await group_count()
        if count < MAX_GROUPS:
            await collect_channel_links()
        log(f"📊 تعداد گروه‌ها: {count} از {MAX_GROUPS} | لینک در صف: {len(cfg['saved_links'])}")
        joined = 0
        while (gen == stopper.generation and (cfg["auto_join"] or cfg["save_links"])
               and cfg["saved_links"] and await group_count() < MAX_GROUPS):
            links = list(cfg["saved_links"])
            link = links.pop()                   # جدیدترین لینک
            cfg["saved_links"] = links
            try:
                await join_any(link, groups_only=True)
                joined += 1
                log(f"✅ عضویت انجام شد (یا از قبل عضو بود): {link}")
            except NotAGroup:
                log(f"⏭ {link} گروه نیست؛ عضو نشدم.")
            except GroupLimitReached:
                queue_link(link, force=True)
                break
            except Exception as e:
                if flood_seconds(e) or is_transient(e):   # بماند برای دور بعدی ارسال
                    queue_link(link, force=True)
                    log(f"⏳ عضویت متوقف شد ({type(e).__name__})؛ دور بعد ادامه می‌دهم.")
                    break
                log(f"⚠️ عضویت {link} ناموفق: {str(e)[:120]}")
        if joined:
            log(f"📊 پایان دور عضویت: {await group_count()} از {MAX_GROUPS} گروه")


async def auto_forward_job() -> None:
    af = cfg["auto_forward"]
    if not af:
        return
    groups = (await all_chat(max_age=300))["live_group_id_list"]
    log(f"⏰ فوروارد خودکار: شروع به {len(groups)} گروه")
    res = await broadcast(groups, lambda g: _forward_to(g, af["chat_id"], af["msg_id"]), track_dead=True)
    if not res.stopped:                          # بعد از تمام شدن ارسال: شمارش و پر کردن تا سقف
        spawn(refill_groups())


async def auto_send_job() -> None:
    ref = cfg["auto_send"]
    if not ref:
        return
    payload = await ref_payload(ref)
    if payload is None:
        log("⚠️ ارسال خودکار: پیام ذخیره‌شده خوانده نشد؛ دوباره /تنظیم ارسال را روی پیام ریپلای کنید.")
        return
    groups = (await all_chat(max_age=300))["live_group_id_list"]
    log(f"⏰ ارسال خودکار: شروع به {len(groups)} گروه")
    res = await broadcast(groups, lambda g: send_payload(g, payload), track_dead=True)
    if not res.stopped:                          # بعد از تمام شدن ارسال: شمارش و پر کردن تا سقف
        spawn(refill_groups())


def _minutes_arg(args, cmd_name: str, default_min: int = 15):
    """(دقیقه, خطا) — اگر آرگومانی نبود مقدار پیش‌فرض."""
    if not args:
        return default_min, None
    try:
        minutes = int(args[0])
    except ValueError:
        return None, f"❈ عدد دقیقه نامعتبر است. مثال: `/{cmd_name} 30`"
    if minutes < 1:
        return None, "❈ دقیقه باید حداقل ۱ باشد."
    return minutes, None


@command("تنظیم ارسال", section="خودکار", args="ریپلای  دقیقه",
         desc="ارسال خودکار پیام به گروه‌ها (پیش‌فرض ۱۵ دقیقه)", need_reply=True)
async def cmd_set_auto_send(event, args, reply):
    if not _has_content(reply):
        return await say(event, "❈ پیام ریپلای‌شده خالی است.")
    minutes, err = _minutes_arg(args, "تنظیم ارسال")
    if err:
        return await say(event, err)
    cfg["auto_send"] = {"chat_id": reply.chat_id, "msg_id": reply.id, "text": reply.text or ""}
    cfg["send_interval"] = minutes * 60
    cfg["send_on"] = 1
    jobs.add("auto_send", auto_send_job, minutes * 60)
    await say(event, f"✅ پیام ریپلای‌شده هر {minutes} دقیقه در همه‌ی گروه‌ها ارسال می‌شود.")


@command("حذف ارسال", section="خودکار", desc="خاموش کردن ارسال خودکار")
async def cmd_del_auto_send(event, args, reply):
    if jobs.has("auto_send") or cfg["auto_send"]:
        cfg["auto_send"] = None
        jobs.remove("auto_send")
        txt = "✅ ارسال خودکار خاموش شد."
    else:
        txt = "❈ ارسال خودکار از قبل خاموش بود."
    await say(event, txt)


@command("تنظیم فوروارد", section="خودکار", args="ریپلای  دقیقه",
         desc="فوروارد خودکار پیام به گروه‌ها (پیش‌فرض ۱۵ دقیقه)", need_reply=True)
async def cmd_set_auto_forward(event, args, reply):
    minutes, err = _minutes_arg(args, "تنظیم فوروارد")
    if err:
        return await say(event, err)
    cfg["auto_forward"] = {"chat_id": reply.chat_id, "msg_id": reply.id}
    cfg["forward_interval"] = minutes * 60
    cfg["forward_on"] = 1
    jobs.add("auto_forward", auto_forward_job, minutes * 60)
    await say(event, f"✅ پیام ریپلای‌شده هر {minutes} دقیقه در همه‌ی گروه‌ها فوروارد می‌شود.")


@command("حذف فوروارد", section="خودکار", desc="خاموش کردن فوروارد خودکار")
async def cmd_del_auto_forward(event, args, reply):
    if jobs.has("auto_forward") or cfg["auto_forward"]:
        cfg["auto_forward"] = None
        jobs.remove("auto_forward")
        txt = "✅ فوروارد خودکار خاموش شد."
    else:
        txt = "❈ فوروارد خودکار از قبل خاموش بود."
    await say(event, txt)


def chat_texts() -> list:
    return list(cfg["chat_texts"]) or list(DEFAULT_CHAT_TEXTS)


def active_chat_texts() -> list:
    """متن‌های چت رندوم بر اساس حالت: خجالتی (پیش‌فرض) یا چاپلوس."""
    return shy_texts() if chat_mode() == "shy" else chat_texts()


async def auto_chat_job() -> None:
    """چت خودکار (خجالتی/چاپلوس): از همان مسیر ارسال گروهیِ هوشمند می‌رود
    (فاصله‌ی تطبیقی، تکرار روی خطای سرور، لاگ دلیل خطا) — نه پشت‌سرهم و بی‌صدا."""
    groups = (await all_chat(max_age=300))["live_group_id_list"]
    txt = random.choice(active_chat_texts())
    log(f"⏰ چت خودکار ({chat_mode_name()}): شروع به {len(groups)} گروه")

    async def _send(gid):
        try:
            return await client.send_message(gid, txt, parse_mode=None)
        except TypeError:                      # نسخه‌ای از کتابخانه که parse_mode نمی‌پذیرد
            return await client.send_message(gid, txt)

    await broadcast(groups, _send, track_dead=True)


@command("چت خودکار", section="خودکار", args="روشن ثانیه | خاموش", desc="چت خودکار در گروه‌ها")
async def cmd_auto_chat(event, args, reply):
    usage = f"❈ فرمت: `/چت خودکار {ON_WORD} 550` یا `/چت خودکار {OFF_WORD}`"
    state = parse_switch(args[0]) if args else None
    if state is True and len(args) == 2:
        try:
            seconds = int(args[1])
        except ValueError:
            return await say(event, usage)
        if seconds <= 0:
            return await say(event, "❈ زمان باید بزرگ‌تر از صفر باشد.")
        cfg["auto_chat"] = {"status": 1, "time": seconds}
        jobs.add("autochat", auto_chat_job, seconds)
        txt = f"✅ چت خودکار هر {seconds} ثانیه روشن شد!"
    elif state is False and len(args) == 1:
        if not jobs.has("autochat"):
            txt = "❈ چت خودکار از قبل خاموش بود!"
        else:
            cfg["auto_chat"] = {"status": 0, "time": 0}
            jobs.remove("autochat")
            txt = "✅ چت خودکار خاموش شد!"
    else:
        return await say(event, usage)
    await say(event, txt)


@command("لیست متن", section="خودکار", desc="لیست متن‌های چت خودکار")
async def cmd_texts(event, args, reply):
    items = chat_texts()
    txt = header("چت خودکار", f"{len(items)} متن") + "\n"
    for i, t in enumerate(items, 1):
        txt += f"`{i}`  {t}\n"
    await say(event, txt + footer())


@command("افزودن متن", section="خودکار", args="متن", desc="افزودن متن به چت خودکار")
async def cmd_add_text(event, args, reply):
    value = arg_text(event.raw_text)
    if not value:
        return await say(event, "❈ فرمت: `/افزودن متن متن`")
    lst = chat_texts()
    lst.append(value)
    cfg["chat_texts"] = lst
    await say(event, f"✅ اضافه شد. (جمع: {len(lst)} متن)")


@command("حذف متن", section="خودکار", args="شماره", desc="حذف متن از چت خودکار (شماره از /لیست متن)")
async def cmd_del_text(event, args, reply):
    n = parse_int_arg(args)
    lst = chat_texts()
    if n is None or not (1 <= n <= len(lst)):
        return await say(event, "❈ فرمت: `/حذف متن 3` (شماره از /لیست متن)")
    if len(lst) == 1:
        return await say(event, "❈ حداقل یک متن باید بماند.")
    removed = lst.pop(n - 1)
    cfg["chat_texts"] = lst
    await say(event, f"✅ حذف شد: {removed}")


# |========> 🚶‍♀ حالت‌های چت رندوم (خجالتی / چاپلوس) <========|

def shy_texts() -> list:
    return list(cfg["shy_texts"]) or list(DEFAULT_SHY_TEXTS)


CHAT_MODES = {"خجالتی": "shy", "چاپلوس": "flatter"}


def chat_mode() -> str:
    return cfg["chat_mode"] if cfg["chat_mode"] in CHAT_MODES.values() else "shy"


def chat_mode_name() -> str:
    return "خجالتی" if chat_mode() == "shy" else "چاپلوس"


@command("حالت چت", section="خودکار", args="خجالتی | چاپلوس",
         desc="نوع متن چت رندوم: خجالتی (پیش‌فرض) یا چاپلوس (لیست عادی)")
async def cmd_chat_mode(event, args, reply):
    if len(args) != 1 or normalize_command(args[0]) not in CHAT_MODES:
        return await say(event, f"❈ حالت فعلی: **{chat_mode_name()}**\nفرمت: `/حالت چت خجالتی` یا `/حالت چت چاپلوس`")
    cfg["chat_mode"] = CHAT_MODES[normalize_command(args[0])]
    await say(event, f"✅ چت رندوم روی حالت {chat_mode_name()} تنظیم شد.")


@command("لیست متن خجالتی", section="خودکار", desc="لیست متن‌های چت خجالتی")
async def cmd_shy_texts(event, args, reply):
    items = shy_texts()
    txt = header("چت خجالتی", f"{len(items)} متن") + "\n"
    for i, t in enumerate(items, 1):
        txt += f"`{i}`  {t}\n"
    await say(event, txt + footer())


@command("افزودن متن خجالتی", section="خودکار", args="متن", desc="افزودن متن به چت خجالتی")
async def cmd_add_shy_text(event, args, reply):
    value = arg_text(event.raw_text)
    if not value:
        return await say(event, "❈ فرمت: `/افزودن متن خجالتی متن`")
    lst = shy_texts()
    lst.append(value)
    cfg["shy_texts"] = lst
    await say(event, f"✅ اضافه شد. (جمع: {len(lst)} متن)")


@command("حذف متن خجالتی", section="خودکار", args="شماره",
         desc="حذف متن از چت خجالتی (شماره از /لیست متن خجالتی)")
async def cmd_del_shy_text(event, args, reply):
    n = parse_int_arg(args)
    lst = shy_texts()
    if n is None or not (1 <= n <= len(lst)):
        return await say(event, "❈ فرمت: `/حذف متن خجالتی 1` (شماره از /لیست متن خجالتی)")
    if len(lst) == 1:
        return await say(event, "❈ حداقل یک متن باید بماند.")
    removed = lst.pop(n - 1)
    cfg["shy_texts"] = lst
    await say(event, f"✅ حذف شد: {removed}")


# |========> 💀 گروه‌های مرده <========|

@command("لیست مرده", section="گروه", desc="گروه‌هایی که ربات رهایشان کرده (چند بار پشت‌سرهم ارسال ناممکن بود)")
async def cmd_dead_list(event, args, reply):
    dead = list(cfg["dead_groups"])
    if not dead:
        return await say(event, "❈ گروه مرده‌ای ثبت نشده.")
    txt = header("گروه‌های مرده", f"{len(dead)} گروه") + "\n"
    for gid in dead[:50]:
        txt += f"`{gid}`\n"
    if len(dead) > 50:
        txt += f"... و {len(dead) - 50} مورد دیگر\n"
    await say(event, txt + footer())


@command("بازنشانی مرده", section="گروه", desc="گروه‌های مرده را دوباره به ارسال‌ها برمی‌گرداند")
async def cmd_dead_reset(event, args, reply):
    n = len(cfg["dead_groups"])
    cfg["dead_groups"] = []
    cfg["dead_strikes"] = {}
    await say(event, f"✅ {n} گروه از لیست مرده‌ها خارج شد و دوباره امتحان می‌شود.")


@command("خروج مرده", section="گروه", desc="خروج از گروه‌های مرده")
async def cmd_dead_leave(event, args, reply):
    dead = list(cfg["dead_groups"])
    if not dead:
        return await say(event, "❈ گروه مرده‌ای ثبت نشده.")
    await say(event, "⏳ کمی صبر کنید ..")
    left = 0
    for gid in dead:
        try:
            await leave(gid)
            left += 1
        except Exception as e:
            log(f"⚠️ خروج از گروه مرده {gid} ناموفق بود: {e!r}")
        await asyncio.sleep(SEND_DELAY)
    cfg["dead_groups"] = []
    cfg["dead_strikes"] = {}
    await say(event, f"✅ از {left} گروه مرده خارج شدم.")


# |========> 🛎 منشی <========|

@command("منشی", section="منشی", args="ریپلای",
         desc="تنظیم بنر منشی (متن یا عکس) برای پیوی‌های جدید", need_reply=True)
async def cmd_secretary(event, args, reply):
    if not _has_content(reply):
        return await say(event, "❈ پیام ریپلای‌شده خالی است.")
    cfg["secretary_text"] = reply.text or ""
    cfg["secretary_ref"] = {"chat_id": reply.chat_id, "msg_id": reply.id, "text": reply.text or ""}
    cfg["secretary_on"] = 1
    await say(event, "✅ منشی خودکار با موفقیت تنظیم شد.")


@command("سین پیوی", section="منشی", args="روشن | خاموش", desc="سین خودکار پیام پیوی‌ها")
async def cmd_auto_seen(event, args, reply):
    await switch_command(event, args, name="سین پیوی", label="سین خودکار پیوی", key="auto_seen")


@command("زمان سین", section="منشی", args="از  تا", desc="بازه‌ی تاخیر تصادفی سین (ثانیه)")
async def cmd_seen_delay(event, args, reply):
    try:
        low, high = (int(a) for a in args)
        if not 0 <= low <= high:
            raise ValueError
    except ValueError:
        return await say(event, "❈ فرمت: `/زمان سین 3 10` (ثانیه)")
    cfg["seen_delay"] = [low, high]
    await say(event, f"✅ سین بین {low} تا {high} ثانیه بعد از پیام زده می‌شود.")


@command("زمان منشی", section="منشی", args="ثانیه", desc="تاخیر پاسخ منشی")
async def cmd_secretary_time(event, args, reply):
    n = parse_int_arg(args)
    if n is None or n < 0:
        return await say(event, "❈ فرمت: `/زمان منشی 100` (ثانیه)")
    cfg["secretary_delay"] = n
    await say(event, f"✅ تاخیر پاسخ منشی روی {n} ثانیه تنظیم شد.")


@command("حذف منشی", section="منشی", desc="حذف و غیرفعال‌سازی منشی")
async def cmd_del_secretary(event, args, reply):
    cfg["secretary_text"] = ""
    cfg["secretary_ref"] = None
    await say(event, "✅ منشی با موفقیت حذف شد.")


# |========> 💬 مکالمه‌ی خودکار پیوی <========|

def convo_items() -> list:
    """[(شماره، پیام)] به ترتیب شماره."""
    data = cfg["convo"]
    if isinstance(data, list):      # تنظیمات نسخه‌ی قبلی
        data = {str(i): ref for i, ref in enumerate(data, 1)}
    return sorted(((int(k), v) for k, v in data.items()), key=lambda x: x[0])


def store_convo(items: dict) -> None:
    cfg["convo"] = {str(k): v for k, v in items.items()}


@command("تنظیم مکالمه", section="منشی", args="عدد (ریپلای)",
         desc="متن، ویس یا فایل برای پاسخ خودکار پیوی؛ به ترتیب عدد ارسال می‌شود", need_reply=True)
async def cmd_set_convo(event, args, reply):
    n = parse_int_arg(args)
    if n is None or n < 1:
        return await say(event, "❈ فرمت: `/تنظیم مکالمه 1` (روی پیام ریپلای کن)")
    if not _has_content(reply):
        return await say(event, "❈ پیام ریپلای‌شده خالی است.")
    items = dict(convo_items())
    items[n] = {"chat_id": reply.chat_id, "msg_id": reply.id, "text": reply.text or ""}
    store_convo(items)
    await say(event, f"✅ مکالمه‌ی {n} ذخیره شد. (پیام اصلی را پاک نکن)")


@command("فاصله مکالمه", section="منشی", args="ثانیه", desc="فاصله‌ی بین پیام‌های مکالمه")
async def cmd_convo_delay(event, args, reply):
    n = parse_int_arg(args)
    if n is None or n < CONVO_MIN_DELAY:
        return await say(event, f"❈ فرمت: `/فاصله مکالمه 5` (حداقل {CONVO_MIN_DELAY} ثانیه)")
    cfg["convo_delay"] = n
    await say(event, f"✅ فاصله‌ی مکالمه روی {n} ثانیه تنظیم شد.")


@command("لیست مکالمه", section="منشی", desc="نمایش پیام‌های مکالمه")
async def cmd_convo_list(event, args, reply):
    items = convo_items()
    if not items:
        return await say(event, "❈ مکالمه‌ای تنظیم نشده.")
    txt = header("مکالمه‌ی پیوی", f"فاصله {cfg['convo_delay']} ثانیه") + "\n"
    for i, ref in items:
        txt += f"`{i}`  {ref.get('text', '')[:40] or '📎 ویس / فایل'}\n"
    await say(event, txt + footer())


@command("حذف مکالمه", section="منشی", args="عدد | همه", desc="حذف پیام‌های مکالمه")
async def cmd_del_convo(event, args, reply):
    items = dict(convo_items())
    n = parse_int_arg(args)
    if len(args) == 1 and normalize_command(args[0]) == ALL_WORD:
        items = {}
    elif n in items:
        del items[n]
    else:
        return await say(event, "❈ فرمت: `/حذف مکالمه 2` یا `/حذف مکالمه همه`")
    store_convo(items)
    await say(event, f"✅ حذف شد. (باقی‌مانده: {len(items)})")


def convo_action_for(payload):
    """(نوع اکشن چت، مدت نمایش به ثانیه) بر اساس فرمت پیام؛ مثلا ogg/ویس → «در حال ضبط ویس»."""
    if isinstance(payload, str):
        return "typing", min(6.0, max(1.5, len(payload) * 0.06))
    m = payload
    f = getattr(m, "file", None)
    mime = (getattr(f, "mime_type", None) or "").lower()
    ext = (getattr(f, "ext", None) or "").lower()
    dur = getattr(f, "duration", None) or 0
    if getattr(m, "voice", None) or ext in (".ogg", ".oga", ".opus") or "ogg" in mime or "opus" in mime:
        return "record-voice", min(10.0, max(2.0, float(dur) if dur else 3.0))
    if getattr(m, "video_note", None):
        return "record-round", min(8.0, max(2.0, float(dur) if dur else 3.0))
    if getattr(m, "sticker", None):
        return "sticker", 1.5
    if getattr(m, "photo", None):
        return "photo", 2.5
    if getattr(m, "audio", None) or mime.startswith("audio/"):
        return "audio", 3.0
    if getattr(m, "video", None) or getattr(m, "gif", None) or mime.startswith("video/"):
        return "video", 3.0
    if getattr(m, "document", None) or getattr(m, "media", None):
        return "document", 2.5
    return "typing", min(6.0, max(1.5, len(getattr(m, "text", "") or "") * 0.06))


class _SafeAction:
    """نمایش «در حال ضبط ویس / ارسال عکس / تایپ ...» در چت؛ اگر نشد بی‌صدا رد می‌شود."""

    def __init__(self, chat_id, kind: str):
        self.chat_id, self.kind, self.cm = chat_id, kind, None

    async def __aenter__(self):
        try:
            self.cm = client.action(self.chat_id, self.kind)
            await asyncio.wait_for(self.cm.__aenter__(), 15)
        except Exception as e:
            log(f"ℹ️ نمایش وضعیت «{self.kind}» ممکن نشد: {e!r}")
            self.cm = None
        return self

    async def __aexit__(self, *exc):
        if self.cm is not None:
            try:
                await asyncio.wait_for(self.cm.__aexit__(*exc), 15)
            except Exception:
                pass
        return False


_convo_active: set = set()    # پیوی‌هایی که مکالمه‌شان در حال ارسال است
_convo_lock = asyncio.Semaphore(PV_PARALLEL)
_testers: set = set()         # ادمین‌هایی که در حالت تست‌اند و مثل کاربر عادی حساب می‌شوند   # ارسال‌ها نوبتی‌اند تا چند پیوی هم‌زمان فلود ندهد


_convo_progress: dict = {}    # chat_id → {"i": شماره‌ی پیامِ بعدی, "sent": تعداد ارسال‌شده}؛ برای ادامه بعد از خطا


async def convo_action(event) -> str:
    """پیام‌های مکالمه را به ترتیب و با فاصله برای کاربر می‌فرستد.
    برمی‌گرداند:  "done" تمام شد | "retry" وسط کار خطای موقت خورد (صف دوباره تلاش می‌کند
    و از همان پیامِ ناتمام ادامه می‌دهد) | "skip" کاری نباید کرد."""
    chat_id = event.chat_id
    if chat_id in cfg["convo_done"] or getattr(event, "action", None):
        return "skip"
    try:
        sender = await tmo(event.get_sender(), 15)
        if getattr(sender, "bot", False):
            return "skip"
    except Exception:
        pass
    if chat_id in cfg["convo_done"] or chat_id in _convo_active:
        return "skip"
    _convo_active.add(chat_id)
    testing = chat_id in _testers
    prog = _convo_progress.setdefault(chat_id, {"i": 0, "sent": 0})
    status = "retry"
    try:
        items = convo_items()
        async with _convo_lock:
            while True:
                if prog["i"] >= len(items):
                    status = "done"
                    break
                if not cfg["convo"] or not cfg["convo_on"] or (testing and chat_id not in _testers):
                    status = "skip"             # مکالمه خاموش شد یا تست تمام شد
                    break
                _, ref = items[prog["i"]]
                wait = max(CONVO_MIN_DELAY, natural(int(cfg["convo_delay"])))
                try:
                    payload = await ref_payload(ref)
                except Exception as e:
                    log(f"⚠️ خواندن پیام مکالمه ناموفق بود: {e!r}")
                    prog["i"] += 1
                    continue
                if payload is None:
                    log(f"⚠️ مکالمه: پیام ذخیره‌شده خوانده نشد (حذف شده؟)؛ برای {chat_id} رد شد.")
                    prog["i"] += 1
                    continue
                kind, hold = convo_action_for(payload)
                await asyncio.sleep(max(0.0, wait - hold))     # بخش اول فاصله: بی‌صدا
                if testing and chat_id not in _testers:
                    status = "skip"             # تست وسط کار خاموش شد
                    break
                await wait_hold()               # اگر فلود فعال است اول صبر کن
                ok, permanent = False, False
                for attempt in (1, 2, 3):
                    try:
                        async with _SafeAction(chat_id, kind):  # بخش آخر: «در حال ضبط ویس / ارسال عکس ...»
                            await asyncio.sleep(min(hold, wait) if attempt == 1 else 0)
                            _pv_touch()
                            async with _wire:
                                await tmo(send_payload(chat_id, payload), 90)
                        ok = True
                        break
                    except Exception as e:
                        fw = flood_seconds(e)
                        if fw:
                            hold_sends(fw)
                        if attempt < 3 and (fw or is_transient(e)):
                            log(f"⏳ مکالمه: ارسال به {chat_id} ناموفق ({type(e).__name__}); تلاش {attempt + 1}/3")
                            await asyncio.sleep(min(fw, FLOOD_MAX_SLEEP) if fw else 4 * attempt)
                            continue
                        permanent = is_dead_error(e)
                        log(f"⚠️ ارسال مکالمه به {chat_id} ناموفق بود: {e!r}")
                        break
                if not ok:
                    status = "skip" if permanent else "retry"
                    break
                prog["sent"] += 1
                prog["i"] += 1
    finally:
        _convo_active.discard(chat_id)
    if status == "done" and not prog["sent"]:
        log(f"⚠️ مکالمه: برای {chat_id} هیچ پیامی ارسال نشد؛ با پیام بعدی کاربر دوباره تلاش می‌شود.")
        status = "skip"
    if status == "done":
        # آخرین پیام رفت؛ از این به بعد با این پیوی کاری نداریم
        cfg["convo_done"] = list(cfg["convo_done"]) + [chat_id]
        _convo_progress.pop(chat_id, None)
        pending = _seen_tasks.pop(chat_id, None)
        if pending:
            pending.cancel()
    elif status == "skip":
        _convo_progress.pop(chat_id, None)
    return status


# |========> صف پاسخ به پیوی‌ها <========|
# هر پیوی اول وارد صف می‌شود و بعد کارگرها نوبتی جواب می‌دهند. اگر ارسال خطا بخورد
# (فلود، خطای سرور، قطعیِ کوتاه؛ مثلاً وقتی چت خودکار گروه‌ها را پر کرده)، پیوی فراموش نمی‌شود:
# با فاصله‌ی افزایشی دوباره به صف برمی‌گردد و مکالمه از همان پیامی که ناتمام ماند ادامه می‌یابد.

_pv_queue: Optional[asyncio.Queue] = None
_pv_pending: set = set()        # پیوی‌هایی که در صف، در حال پاسخ یا منتظر تلاش دوباره‌اند


def _ensure_pv_workers() -> None:
    global _pv_queue
    if _pv_queue is None:
        _pv_queue = asyncio.Queue()
        for n in range(PV_PARALLEL):
            spawn(_pv_worker(n))


def pv_enqueue(event, kind: str) -> None:
    """kind: "convo" (مکالمه) یا "secretary" (منشی)."""
    _ensure_pv_workers()
    chat_id = event.chat_id
    if chat_id in _pv_pending:
        if kind == "convo":
            schedule_seen(chat_id)
        log(f"ℹ️ پیوی {chat_id}: جوابش از قبل در صف است؛ پیام تازه فقط سین می‌شود.")
        return
    item = {"event": event, "kind": kind, "chat_id": chat_id, "tries": 0,
            "seen": schedule_seen(chat_id) if kind == "convo" else None}
    _pv_pending.add(chat_id)
    _pv_queue.put_nowait(item)
    log(f"📥 پیوی {chat_id} به صف پاسخ اضافه شد (منتظر نوبت: {_pv_queue.qsize()} | کل در جریان: {len(_pv_pending)})")


async def _pv_requeue(item: dict, delay: float) -> None:
    await asyncio.sleep(delay)
    await _pv_queue.put(item)


async def _pv_process(item: dict) -> str:
    event, chat_id = item["event"], item["chat_id"]
    _pv_touch()
    if item["kind"] == "secretary":
        return await secretary_action(event, skip_delay=item["tries"] > 0)
    if not cfg["convo"] or not cfg["convo_on"] or chat_id in cfg["convo_done"]:
        return "skip"
    seen = item.get("seen")
    if seen:
        await asyncio.wait({seen}, timeout=40)   # سینِ گیرکرده/لغوشده جلوی جواب را نگیرد
    return await convo_action(event)


async def _pv_worker(n: int) -> None:
    while True:
        item = await _pv_queue.get()
        chat_id = item["chat_id"]
        status = "retry"
        try:
            status = await asyncio.wait_for(_pv_process(item), PV_ITEM_TIMEOUT)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            status = "skip" if is_dead_error(e) else "retry"
            log(f"⚠️ پاسخ به پیوی {chat_id} خطا خورد ({type(e).__name__}: {str(e)[:120]})")
        requeued = False
        if status == "retry":
            item["tries"] += 1
            if item["tries"] <= PV_RETRY_MAX:
                delay = min(300, PV_RETRY_BASE * 2 ** (item["tries"] - 1))
                log(f"🔁 پیوی {chat_id}: جواب کامل نشد؛ تلاش {item['tries']}/{PV_RETRY_MAX} بعد از {delay:.0f} ثانیه.")
                spawn(_pv_requeue(item, delay))
                requeued = True
            else:
                log(f"⛔️ پیوی {chat_id}: بعد از {PV_RETRY_MAX} تلاش جواب کامل نشد؛ با پیام بعدی کاربر ادامه می‌یابد.")
        if not requeued:
            _pv_pending.discard(chat_id)
        _pv_queue.task_done()


def forget_pv(uid) -> None:
    """سابقه‌ی مکالمه و سینِ در انتظار یک پیوی را پاک می‌کند."""
    cfg["convo_done"] = [u for u in cfg["convo_done"] if u != uid]
    _convo_progress.pop(uid, None)
    pending = _seen_tasks.pop(uid, None)
    if pending:
        pending.cancel()


@command("تست", section="منشی", args="روشن | خاموش",
         desc="تو را کاربر عادی حساب می‌کند تا مکالمه را در پیوی تست کنی")
async def cmd_test(event, args, reply):
    state = True if not args else parse_switch(args[0]) if len(args) == 1 else None
    if state is None:
        return await say(event, "❈ فرمت: `/تست` یا `/تست خاموش`")
    uid = event.sender_id
    if uid == ME_ID:
        return await say(event, "❈ تست را از یک اکانت ادمین دیگر بفرست، نه خود اکانت تبچی.")
    if state and not cfg["convo"]:
        return await say(event, "❈ اول با `/تنظیم مکالمه 1` یک مکالمه تنظیم کن.")
    if state:
        forget_pv(uid)          # هر بار تست از اول شروع می‌شود
        _testers.add(uid)
        return await say(event, "🧪 حالت تست روشن شد. در پیوی یک پیام معمولی بفرست.\nخروج: `/تست خاموش`")
    if uid not in _testers:
        return await say(event, "❈ حالت تست خاموش است.")
    _testers.discard(uid)
    forget_pv(uid)
    await say(event, "✅ از حالت تست خارج شدی.")


_CYCLE_KEYS = ("auto_join", "save_links", "auto_clear", "send_on", "forward_on",
               "convo_on", "auto_seen", "secretary_on")


def pause_all() -> None:
    """همه‌ی کارهای خودکار را مکث می‌کند؛ تنظیمات و پیام‌ها می‌مانند."""
    stopper.generation += 1         # ارسال‌های در حال اجرا هم قطع شوند
    chat = cfg["auto_chat"]
    cfg["auto_chat"] = {"status": 0, "time": chat.get("time", 0)}   # فاصله ذخیره می‌ماند
    for key in _CYCLE_KEYS:
        cfg[key] = 0
    for job_id in ("autochat", "savelink", "autoclear", "auto_send", "auto_forward"):
        jobs.remove(job_id)


def resume_all() -> None:
    """همه‌ی کارهای خودکار را با تنظیمات ذخیره‌شده برمی‌گرداند."""
    chat = cfg["auto_chat"]
    cfg["auto_chat"] = {"status": 1, "time": chat.get("time") or 550}
    for key in _CYCLE_KEYS:
        cfg[key] = 1
    start_jobs()


@command("شکار خاموش", section="خودکار",
         desc="مکث یک‌جای عضویت، چت، ارسال، فوروارد، پاکسازی، مکالمه، سین و منشی (تنظیمات می‌مانند)")
async def cmd_cycle_off(event, args, reply):
    pause_all()
    await say(event, "✅ شکار خاموش شد: عضویت خودکار، صف لینک، چت، ارسال، فوروارد، پاکسازی، مکالمه‌ی پیوی، سین و منشی.\n"
                     "با `/شکار روشن` همه با همان تنظیمات قبلی برمی‌گردند.")


@command("شکار روشن", section="خودکار",
         desc="روشن کردن یک‌جای عضویت، چت، ارسال، فوروارد، پاکسازی، مکالمه، سین و منشی")
async def cmd_cycle_on(event, args, reply):
    resume_all()
    parts = ["عضویت خودکار", "صف لینک", f"چت (هر {cfg['auto_chat']['time']} ثانیه)", "پاکسازی", "سین پیوی"]
    if cfg["convo"]:
        parts.append("مکالمه‌ی پیوی")
    if cfg["secretary_text"] or cfg["secretary_ref"]:
        parts.append("منشی")
    if cfg["auto_send"]:
        parts.append(f"ارسال (هر {int(cfg['send_interval']) // 60} دقیقه)")
    if cfg["auto_forward"]:
        parts.append(f"فوروارد (هر {int(cfg['forward_interval']) // 60} دقیقه)")
    txt = "✅ شکار روشن شد: " + "، ".join(parts) + "."
    if not cfg["auto_send"] and not cfg["auto_forward"]:
        txt += "\n❈ پیامی برای ارسال/فوروارد خودکار تنظیم نشده (`/تنظیم ارسال` یا `/تنظیم فوروارد`)."
    await say(event, txt)


# |========> 🛡 حالت ایمن <========|

SAFE_NAME = "moon"
SAFE_DIR = os.path.join(BASE_DIR, "safe_backup")


async def _all_my_story_ids() -> list:
    """آیدی استوری‌های فعال اکانت (علاوه بر آن‌هایی که تبچی ثبت کرده)."""
    ids = set(cfg["story_ids"])
    if GetPeerStoriesRequest is not None:
        try:
            me = await client.get_input_entity("me")
            res = await client(GetPeerStoriesRequest(peer=me))
            box = getattr(getattr(res, "stories", None), "stories", None) or []
            for st in box:
                sid = getattr(st, "id", None)
                if sid:
                    ids.add(sid)
        except Exception as e:
            log(f"ℹ️ خواندن استوری‌های اکانت ممکن نشد: {e!r}")
    return sorted(ids)


async def _backup_profile() -> dict:
    """نام، فامیلی، بیو و عکس‌های پروفایل را برای برگشت ذخیره می‌کند."""
    me = await client.get_me()
    backup = {"first_name": me.first_name or "", "last_name": getattr(me, "last_name", None) or "",
              "about": None, "photos": []}      # about=None یعنی بیو دست نخورد
    if GetFullUserRequest is not None:
        try:
            full = await client(GetFullUserRequest("me"))
            backup["about"] = getattr(getattr(full, "full_user", full), "about", None)
        except Exception as e:
            log(f"ℹ️ خواندن بیو ممکن نشد: {e!r}")
    os.makedirs(SAFE_DIR, exist_ok=True)
    try:
        photos = await client.get_profile_photos("me", limit=100)
    except Exception as e:
        log(f"⚠️ خواندن عکس‌های پروفایل ناموفق بود: {e!r}")
        photos = []
    for i, ph in enumerate(photos):         # جدیدترین اول
        path = os.path.join(SAFE_DIR, f"photo_{i}.jpg")
        try:
            saved = await client.download_media(ph, file=path)
            if saved:
                backup["photos"].append(saved)
        except Exception as e:
            log(f"⚠️ پشتیبان‌گیری عکس {i} ناموفق بود: {e!r}")
    return backup


async def _delete_all_photos() -> int:
    try:
        photos = await client.get_profile_photos("me", limit=100)
    except Exception as e:
        log(f"⚠️ خواندن عکس‌های پروفایل ناموفق بود: {e!r}")
        return 0
    if not photos:
        return 0
    inputs = [InputPhoto(id=p.id, access_hash=p.access_hash, file_reference=p.file_reference) for p in photos]
    await client(DeletePhotosRequest(inputs))
    return len(inputs)


@command("حالت ایمن روشن", section="مدیریت",
         desc="حذف عکس پروفایل و استوری‌ها، تغییر نام به moon و خاموش شدن همه‌ی کارهای ربات", owner=True)
async def cmd_safe_on(event, args, reply):
    if cfg["safe_mode"]:
        return await say(event, "❈ حالت ایمن از قبل روشن است. برگشت: `/حالت ایمن خاموش`")
    await say(event, "⏳ حالت ایمن در حال فعال شدن ...")
    report = []

    # ۱) خاموش کردن همه‌ی کارها (اول، تا وسط کار چیزی نفرستد)
    story = cfg["story_auto"]
    cfg["safe_prev"] = {"story_auto": dict(story)}
    pause_all()
    cfg["story_auto"] = {"status": 0, "hours": story.get("hours", 6)}
    jobs.remove("autostory")
    report.append("کارهای خودکار خاموش شد")

    # ۲) پشتیبان از پروفایل برای برگشت
    try:
        cfg["safe_backup"] = await _backup_profile()
    except Exception as e:
        log(f"⚠️ پشتیبان‌گیری پروفایل ناموفق بود: {e!r}")
        cfg["safe_backup"] = None

    # ۳) حذف عکس‌های پروفایل
    try:
        n = await _delete_all_photos()
        report.append(f"{n} عکس پروفایل حذف شد")
    except Exception as e:
        log(f"⚠️ حذف عکس‌ها ناموفق بود: {e!r}")
        report.append("❌ حذف عکس پروفایل ناموفق بود")

    # ۴) حذف استوری‌ها
    try:
        ids = await _all_my_story_ids()
        if ids and DeleteStoriesRequest is not None:
            await delete_stories(ids)
            report.append(f"{len(ids)} استوری حذف شد")
        elif not ids:
            report.append("استوری‌ای نبود")
        else:
            report.append("❌ کتابخانه حذف استوری ندارد")
        cfg["story_ids"] = []
    except Exception as e:
        log(f"⚠️ حذف استوری ناموفق بود: {e!r}")
        report.append("❌ حذف استوری ناموفق بود")

    # ۵) تغییر نام
    try:
        await client.update_profile(first_name=SAFE_NAME, last_name="")
        report.append(f"نام شد {SAFE_NAME}")
    except Exception as e:
        log(f"⚠️ تغییر نام ناموفق بود: {e!r}")
        report.append("❌ تغییر نام ناموفق بود")

    cfg["safe_mode"] = 1
    await say(event, "🛡 حالت ایمن روشن شد:\n" + "\n".join(f"• {r}" for r in report)
              + "\n\nبرگشت (نام، عکس‌ها و کارهای خودکار): `/حالت ایمن خاموش`")


@command("حالت ایمن خاموش", section="مدیریت",
         desc="برگشت نام و عکس‌های پروفایل و روشن شدن دوباره‌ی کارهای ربات", owner=True)
async def cmd_safe_off(event, args, reply):
    if not cfg["safe_mode"]:
        return await say(event, "❈ حالت ایمن از قبل خاموش بود.")
    await say(event, "⏳ در حال برگشت از حالت ایمن ...")
    report = []
    backup = cfg["safe_backup"] or {}

    # نام و بیو
    if backup:
        try:
            await client.update_profile(first_name=backup.get("first_name") or SAFE_NAME,
                                        last_name=backup.get("last_name", ""),
                                        about=backup.get("about"))
            report.append("نام و بیو برگشت")
        except Exception as e:
            log(f"⚠️ برگشت نام ناموفق بود: {e!r}")
            report.append("❌ برگشت نام ناموفق بود")
        # عکس‌ها: قدیمی‌ترین اول، تا جدیدترین بالای همه بماند
        done = 0
        for path in reversed(backup.get("photos") or []):
            try:
                if os.path.exists(path):
                    await client.update_profile_photo(path)
                    done += 1
                    await asyncio.sleep(1)
            except Exception as e:
                log(f"⚠️ برگشت عکس ناموفق بود: {e!r}")
        if backup.get("photos"):
            report.append(f"{done} عکس پروفایل برگشت")
        for path in backup.get("photos") or []:
            try:
                os.remove(path)
            except OSError:
                pass
    else:
        report.append("پشتیبانی از پروفایل نبود؛ نام و عکس را خودت تنظیم کن")

    # کارهای خودکار
    resume_all()
    prev = (cfg["safe_prev"] or {}).get("story_auto") or {}
    if prev.get("status") and cfg["auto_story"]:
        cfg["story_auto"] = dict(prev)
        jobs.add("autostory", auto_story_job, STORY_CHECK_EVERY)
        spawn(auto_story_job())     # استوری ذخیره‌شده همین الان دوباره منتشر می‌شود
        report.append("استوری خودکار دوباره منتشر شد")
    report.append("کارهای خودکار روشن شد")

    cfg["safe_mode"] = 0
    cfg["safe_backup"] = None
    cfg["safe_prev"] = None
    await say(event, "✅ حالت ایمن خاموش شد:\n" + "\n".join(f"• {r}" for r in report)
              + "\n❈ استوری‌های دستی حذف‌شده برنمی‌گردند؛ فقط استوری خودکار دوباره منتشر می‌شود.")


# |========> 👥 گروه‌ها و لینک‌ها <========|

@command("عضویت", section="گروه", args="آیدی | لینک", desc="عضویت در گروه یا کانال")
async def cmd_join(event, args, reply):
    if len(args) != 1:
        return await say(event, "❈ فرمت: `/عضویت آیدی-یا-لینک`")
    try:
        await join_any(args[0])
        await say(event, "✅ عضو شدم.")
    except Exception as e:
        if flood_seconds(e):
            await say(event, "⚠️ اکانت در حال حاضر محدود شده است!")
        else:
            await say(event, "❌ نتوانستم عضو شوم!")


@command("ادد پیوی", section="گروه", args="لینک | آیدی", desc="ادد کردن همه‌ی پیوی‌ها به یک گروه")
async def cmd_add_pvs(event, args, reply):
    if len(args) != 1:
        return await say(event, "❈ فرمت: `/ادد پیوی لینک-یا-آیدی-گروه`")
    await say(event, "❈ در حال ادد زدن.")
    chat = await resolve_chat(args[0])
    if chat is None:
        return await say(event, "❌ گروه پیدا نشد!")

    gen = stopper.generation
    counter = 0
    for pv_id in (await all_chat())["private_id_list"]:
        if gen != stopper.generation:
            break
        try:
            await add_user_to_chat(chat, pv_id)
            counter += 1
        except Exception as e:
            wait = flood_seconds(e)
            if wait:
                await asyncio.sleep(min(wait, FLOOD_MAX_SLEEP))
        await asyncio.sleep(SEND_DELAY)
    await say(event, f"✅ {counter} عضو اضافه شد!")


@command("خروج گروه", section="گروه", args="عدد | همه", desc="خروج از گروه‌ها")
async def cmd_leave_groups(event, args, reply):
    usage = f"❈ فرمت: `/خروج گروه 10` یا `/خروج گروه {ALL_WORD}`"
    if len(args) != 1:
        return await say(event, usage)
    leave_all = normalize_command(args[0]) == ALL_WORD
    limit = 0
    if not leave_all:
        try:
            limit = int(args[0])
        except ValueError:
            return await say(event, usage)
    await say(event, "⏳ کمی صبر کنید ..")
    left = 0
    for gid in (await all_chat())["group_id_list"]:
        if not leave_all and left >= limit:
            break
        try:
            await leave(gid)
            left += 1
        except Exception:
            pass
    await say(event, f"✅ از {left} گروه خارج شدم.")


@command("خروج کانال", section="گروه", desc="خروج از همه‌ی کانال‌ها")
async def cmd_leave_channels(event, args, reply):
    await say(event, "⏳ کمی صبر کنید ..")
    n = 0
    for cid in (await all_chat())["channel_id_list"]:
        try:
            await leave(cid)
            n += 1
        except Exception:
            pass
    await say(event, f"✅ از {n} کانال خارج شدم.")


@command("لینکدونی", section="گروه", desc="عضویت در لینکدونی‌های لیست LINKDONI_LIST")
async def cmd_linkdoni(event, args, reply):
    await say(event, "⏳ لطفا کمی صبر کنید ..")
    for link in LINKDONI_LIST:
        try:
            await join_any(link)
        except Exception as e:
            if flood_seconds(e) or is_transient(e):
                queue_link(link)
    await say(event, "✅ عضویت در لینکدونی‌ها انجام شد.")


@command("ذخیره لینک", section="گروه", args="آیدی", desc=f"ذخیره‌ی لینک‌های {LINK_SCAN_POSTS} پست آخر یک لینکدونی")
async def cmd_save_links(event, args, reply):
    if len(args) != 1:
        return await say(event, "❈ فرمت: `/ذخیره لینک آیدی-لینکدونی`")
    await say(event, "⏳ در حال بررسی لینکدونی.")
    channel = await resolve_chat(args[0])
    if channel is None:
        return await say(event, "❌ کانال پیدا نشد!")

    saved = list(cfg["saved_links"])
    known = set(saved)
    new_links = []
    async for post in client.iter_messages(channel, limit=LINK_SCAN_POSTS):
        for link in message_links(post):
            if link not in known:
                known.add(link)
                new_links.append(link)
    # از قدیمی به جدید؛ چون join_saved_job از آخر لیست برمی‌دارد، جدیدترین زودتر عضو می‌شود
    saved.extend(reversed(new_links))
    cfg["saved_links"] = saved
    await say(event, f"✅ {len(new_links)} لینک جدید از لینکدونی ذخیره شد.")


@command("حذف لینک", section="گروه", desc="خالی کردن صف لینک‌های ذخیره‌شده")
async def cmd_del_links(event, args, reply):
    cfg["saved_links"] = []
    await say(event, "✅ لینک‌های ذخیره‌شده خالی شد.")


async def join_saved_job() -> None:
    if sending_active():                         # با ارسال خودکار، عضویت بعد از ارسال انجام می‌شود
        return
    if not cfg["saved_links"] and await group_count() < MAX_GROUPS:
        await collect_channel_links()
    if not cfg["saved_links"]:
        return
    if await group_count() >= MAX_GROUPS:        # ظرفیت پر است؛ لینک‌ها در صف می‌مانند
        return
    links = list(cfg["saved_links"])
    if not links:
        return
    link = links.pop()
    cfg["saved_links"] = links
    try:
        await join_any(link, groups_only=True)
    except NotAGroup:
        log(f"⏭ {link} گروه نیست؛ عضو نشدم.")
    except GroupLimitReached:
        queue_link(link, force=True)
    except Exception as e:
        if flood_seconds(e) or is_transient(e):
            queue_link(link, force=True)


@command("صف لینک", section="گروه", args="روشن | خاموش", desc="عضویت در لینک‌های ذخیره‌شده بعد از فلود")
async def cmd_link_queue(event, args, reply):
    await switch_command(event, args, name="صف لینک", label="ذخیره‌ی لینک و عضویت بعد از فلود",
                         key="save_links", job_id="savelink", job_fn=join_saved_job,
                         interval=SAVELINK_INTERVAL)


@command("عضویت خودکار", section="گروه", args="روشن | خاموش", desc=f"عضویت خودکار فقط در گروه (تا {MAX_GROUPS} گروه) از لینک‌های پست کانال‌ها")
async def cmd_auto_join(event, args, reply):
    await switch_command(event, args, name="عضویت خودکار", label="عضویت خودکار", key="auto_join")


# |========> 🧹 مخاطبین و پاکسازی <========|

@command("پیوی به مخاطب", section="پاکسازی", desc="افزودن همه‌ی پیوی‌ها به مخاطبین")
async def cmd_pvs_to_contacts(event, args, reply):
    await say(event, "❈ در حال اضافه کردن.")
    pvs = (await all_chat())["private_id_list"]
    contact_ids = {u.id for u in await get_contact_users()}
    added = 0
    for pv_id in [p for p in pvs if p not in contact_ids]:
        try:
            inp = await client.get_input_entity(pv_id)
            await client(AddContactRequest(id=inp, first_name="User", last_name="", phone=""))
            added += 1
            await asyncio.sleep(0.1)
        except Exception as e:
            wait = flood_seconds(e)
            if wait:
                await asyncio.sleep(min(wait, FLOOD_MAX_SLEEP))
    await say(event, f"✅ {added} نفر به مخاطبین اضافه شدند.")


@command("حذف مخاطبین", section="پاکسازی", desc="خالی کردن لیست مخاطبین")
async def cmd_clear_contacts(event, args, reply):
    await say(event, "❈ در حال حذف کردن.")
    ids = [u.id for u in await get_contact_users()]
    for i in range(0, len(ids), 100):
        try:
            await client.delete_contacts(ids[i:i + 100])
        except Exception as e:
            log(f"⚠️ خطا در حذف مخاطبین: {e!r}")
    await say(event, f"❌ {len(ids)} مخاطب حذف شد.")


async def react_to_last(gid) -> int:
    """روی چند پیام آخر دیگران یکی از REACT_EMOJIS را می‌زند و تعداد موفق را برمی‌گرداند."""
    if SendReactionRequest is None:
        log("⚠️ این نسخه‌ی spluspy تابع ریکشن ندارد.")
        return 0
    done = 0
    try:
        targets = []
        async for m in client.iter_messages(gid, limit=30):
            if getattr(m, "out", False) or getattr(m, "action", None):
                continue
            targets.append(m.id)
            if len(targets) >= REACT_COUNT:
                break
        peer = await client.get_input_entity(gid)
        for msg_id in targets:
            if done:
                await asyncio.sleep(REACT_DELAY)
            await tmo(client(SendReactionRequest(
                peer=peer, msg_id=msg_id,
                reaction=[ReactionEmoji(emoticon=random.choice(REACT_EMOJIS))])), 30)
            done += 1
    except Exception as e:                       # ریکشن بسته یا خطا → همان‌جا تمام، بدون تلاش دوباره
        wait = flood_seconds(e)
        if wait:
            await asyncio.sleep(min(wait, FLOOD_MAX_SLEEP))
        else:
            log(f"⚠️ ریکشن در گروه {gid} ناموفق بود: {type(e).__name__}: {str(e)[:150]}")
    if done:
        log(f"👍 روی {done} پیام در گروه {gid} ریکشن زده شد.")
    return done


async def clear_action() -> None:
    chats = await all_chat()
    pvs, groups = chats["private_id_list"], chats["group_id_list"]

    ignore = set(cfg["ignore_pvs"])
    ignore.add(ME_ID)
    ignore.update(cfg["admin_list"])

    # کاربرانی که مدت‌هاست آنلاین نبوده‌اند را از لیست ارسال کنار بگذار
    for i in range(0, len(pvs), 100):
        batch = pvs[i:i + 100]
        try:
            users = await client.get_users(batch)
        except Exception as e:
            log(f"⚠️ خطا در دریافت کاربران: {e!r}")
            continue
        if not isinstance(users, (list, tuple)):
            users = [users]
        for u in users:
            if isinstance(getattr(u, "status", None), UserStatusEmpty):
                ignore.add(u.id)
    cfg["ignore_pvs"] = sorted(ignore)

    # خروج از گروه‌هایی که نمی‌شود در آن‌ها پیام داد یا پیام بلافاصله پاک می‌شود
    for gid in groups:
        sent = None
        gone = False
        try:
            sent = await client.send_message(gid, PROBE_TEXT, parse_mode=None)
            await asyncio.sleep(2)
            got = await client.get_messages(gid, ids=sent.id)
            if got is None:
                gone = True
            else:
                await client.delete_messages(gid, [sent.id])
        except Exception as e:
            wait = flood_seconds(e)
            if wait and sent is None:
                # فلود یعنی گروه لزوماً بسته نیست؛ خارج نشو
                await asyncio.sleep(min(wait, FLOOD_MAX_SLEEP))
                continue
        if sent is None or gone:
            if cfg["react_closed"]:
                await react_to_last(gid)
            try:
                await leave(gid)
            except Exception:
                pass


@command("پاکسازی", section="پاکسازی", desc="خروج از گروه‌های ساکت‌شده + حذف کاربران غیرفعال از لیست")
async def cmd_clear(event, args, reply):
    await say(event, "🧹 در حال پاکسازی اکانت ..")
    await clear_action()
    await say(event, "✅ اکانت با موفقیت پاکسازی شد.")


@command("ریکشن بسته", section="پاکسازی", args="روشن | خاموش",
         desc="ریکشن رندوم روی ۵ پیام آخر گروه بسته، قبل از خروج")
async def cmd_react_closed(event, args, reply):
    await switch_command(event, args, name="ریکشن بسته", label="ریکشن گروه بسته", key="react_closed")


@command("پاکسازی خودکار", section="پاکسازی", args="روشن | خاموش", desc="پاکسازی خودکار هر ۱۵ دقیقه")
async def cmd_auto_clear(event, args, reply):
    await switch_command(event, args, name="پاکسازی خودکار", label="پاکسازی خودکار اکانت",
                         key="auto_clear", job_id="autoclear", job_fn=clear_action,
                         interval=AUTOCLEAR_INTERVAL)


# |========> 👤 پروفایل <========|

@command("نام", section="پروفایل", args="متن", desc="تنظیم نام")
async def cmd_first_name(event, args, reply):
    value = arg_text(event.raw_text)
    if not value:
        return await say(event, "❈ فرمت: `/نام متن`")
    try:
        await client.update_profile(first_name=value)
        await say(event, "✅ نام با موفقیت تغییر کرد.")
    except Exception:
        await say(event, "❌ تغییر نکرد!")


@command("فامیلی", section="پروفایل", args="متن", desc="تنظیم فامیلی")
async def cmd_last_name(event, args, reply):
    value = arg_text(event.raw_text)
    if not value:
        return await say(event, "❈ فرمت: `/فامیلی متن`")
    try:
        await client.update_profile(last_name=value)
        await say(event, "✅ فامیلی با موفقیت تغییر کرد.")
    except Exception:
        await say(event, "❌ تغییر نکرد!")


@command("بیو", section="پروفایل", args="متن", desc="تنظیم بیو")
async def cmd_bio(event, args, reply):
    value = arg_text(event.raw_text)
    if not value:
        return await say(event, "❈ فرمت: `/بیو متن`")
    try:
        await client.update_profile(about=value)
        await say(event, "✅ بیو با موفقیت تغییر کرد.")
    except Exception:
        await say(event, "❌ تغییر نکرد!")


@command("آیدی", section="پروفایل", args="آیدی", desc="تنظیم نام کاربری")
async def cmd_username(event, args, reply):
    if len(args) != 1:
        return await say(event, "❈ فرمت: `/آیدی نام-کاربری`")
    try:
        await client.update_username(args[0].lstrip("@"))
        await say(event, "✅ آیدی با موفقیت تغییر کرد.")
    except Exception:
        await say(event, "❌ تغییر نکرد!")


@command("عکس پروفایل", section="پروفایل", args="ریپلای",
         desc="آپلود عکس پروفایل با ریپلای روی یک عکس", need_reply=True)
async def cmd_set_photo(event, args, reply):
    if getattr(reply, "photo", None) is None:
        return await say(event, "❈ روی یک عکس ریپلای کن.")
    path = os.path.join(BASE_DIR, "_tmp_profile_photo.jpg")
    try:
        await say(event, "⏳ کمی صبر کنید ..")
        saved = await client.download_media(reply, file=path)
        await client.update_profile_photo(saved or path)
        await say(event, "✅ عکس پروفایل با موفقیت اضافه شد.")
    except Exception as e:
        log(f"⚠️ خطا در تنظیم عکس پروفایل: {e!r}")
        await say(event, "❌ تغییر نکرد!")
    finally:
        try:
            os.remove(path)
        except OSError:
            pass


@command("حذف عکس", section="پروفایل", desc="حذف آخرین عکس پروفایل")
async def cmd_del_photo(event, args, reply):
    try:
        await say(event, "⏳ کمی صبر کنید ..")
        photos = await client.get_profile_photos("me", limit=1)
        if not photos:
            return await say(event, "❈ عکسی برای حذف نیست.")
        p = photos[0]
        await client(DeletePhotosRequest([InputPhoto(
            id=p.id, access_hash=p.access_hash, file_reference=p.file_reference)]))
        await say(event, "✅ عکس پروفایل با موفقیت حذف شد.")
    except Exception as e:
        log(f"⚠️ خطا در حذف عکس پروفایل: {e!r}")
        await say(event, "❌ تغییر نکرد!")


# |========> 🛡 ادمین و تنظیمات <========|

@command("افزودن ادمین", section="مدیریت", args="آیدی عددی", desc="افزودن ادمین", owner=True)
async def cmd_add_admin(event, args, reply):
    uid = parse_int_arg(args)
    if uid is None:
        return await say(event, "❈ فرمت: `/افزودن ادمین 123456789`")
    if uid in cfg["admin_list"]:
        txt = "❈ کاربر مورد نظر در حال حاضر ادمین است."
    else:
        cfg["admin_list"] = list(cfg["admin_list"]) + [uid]
        txt = "✅ کاربر مورد نظر به لیست ادمین‌ها اضافه شد."
    await say(event, txt)


@command("حذف ادمین", section="مدیریت", args="آیدی عددی", desc="حذف ادمین", owner=True)
async def cmd_del_admin(event, args, reply):
    uid = parse_int_arg(args)
    if uid is None:
        return await say(event, "❈ فرمت: `/حذف ادمین 123456789`")
    if uid not in cfg["admin_list"]:
        txt = "❈ کاربر مورد نظر در حال حاضر ادمین نیست."
    else:
        cfg["admin_list"] = [a for a in cfg["admin_list"] if a != uid]
        txt = "✅ کاربر مورد نظر از لیست ادمین‌ها حذف شد."
    await say(event, txt)


@command("لیست ادمین", section="مدیریت", desc="لیست ادمین‌ها", owner=True)
async def cmd_admin_list(event, args, reply):
    txt = header("ادمین‌ها", "لیست ادمین‌ها") + "\n"
    for admin in cfg["admin_list"]:
        crown = " 👑" if admin == cfg["main_admin_id"] else ""
        txt += f"◈ `{admin}`{crown}\n"
    await say(event, txt + footer())


@command("پشتیبان", section="مدیریت", desc="ارسال فایل تنظیمات (بک‌آپ)", owner=True)
async def cmd_backup(event, args, reply):
    try:
        await client.send_file(event.chat_id, CONFIG_FILE, caption="💾 tabchi_config.json")
    except Exception as e:
        log(f"⚠️ خطا در پشتیبان‌گیری: {e!r}")
        await say(event, "❌ ارسال پشتیبان ناموفق بود.")


# |========> 📊 وضعیت و اطلاعات <========|

@command("پنل", section="وضعیت", desc="داشبورد وضعیت همه‌ی قابلیت‌ها")
async def cmd_panel(event, args, reply):
    chat, story = cfg["auto_chat"], cfg["story_auto"]
    chat_state = f"{onoff(1)} هر {chat['time']} ثانیه ({chat_mode_name()})" if chat.get("status") else onoff(0)
    send_state = f"{onoff(1)} هر {int(cfg['send_interval']) // 60} دقیقه" if cfg["auto_send"] and cfg["send_on"] else onoff(0)
    fwd_state = f"{onoff(1)} هر {int(cfg['forward_interval']) // 60} دقیقه" if cfg["auto_forward"] and cfg["forward_on"] else onoff(0)
    story_state = f"{onoff(1)} بعد از انقضا" if story.get("status") else onoff(0)
    story_ok = SendStoryRequest is not None and STORY_TYPES_OK
    txt = (
        header("داشبورد", "وضعیت قابلیت‌ها")
        + "\n" + row("چت خودکار", chat_state)
        + "\n" + row("ارسال خودکار", send_state)
        + "\n" + row("فوروارد خودکار", fwd_state)
        + "\n" + row("عضویت خودکار", onoff(cfg["auto_join"]))
        + "\n" + row("پاکسازی خودکار", onoff(cfg["auto_clear"]))
        + "\n" + row("صف لینک", onoff(cfg["save_links"]))
        + "\n" + row("ریکشن گروه بسته", onoff(cfg["react_closed"]))
        + "\n" + row("سین پیوی", onoff(cfg["auto_seen"]))
        + "\n" + row("منشی", onoff(cfg["secretary_on"] and (cfg["secretary_text"] or cfg["secretary_ref"])))
        + "\n" + row("گروه‌های مرده", f"{len(cfg['dead_groups'])} گروه")
        + "\n" + row("حالت ایمن", onoff(cfg["safe_mode"]))
        + "\n" + row("مکالمه‌ی پیوی", f"{onoff(1)} {len(cfg['convo'])} پیام" if cfg["convo"] and cfg["convo_on"] else onoff(0))
        + f"\n{HR}"
        + "\n" + row("استوری ذخیره‌شده", onoff(cfg["auto_story"]))
        + "\n" + row("استوری خودکار", story_state)
        + "\n" + row("ماندگاری استوری", f"{cfg['story_period']} ساعت")
        + "\n" + row("پشتیبانی استوری", onoff(story_ok))
        + footer()
    )
    await say(event, txt)


@command("آمار", section="وضعیت", desc="آمار اکانت")
async def cmd_stats(event, args, reply):
    await say(event, "⌛️")
    dialogs = await all_chat()
    contacts = await get_contact_users()
    g = len(dialogs["group_id_list"])
    c = len(dialogs["channel_id_list"])
    p = len(dialogs["private_id_list"])
    txt = (
        header("آمار", "آمار اکانت")
        + "\n" + row("همه‌ی گپ‌ها", g + c + p)
        + "\n" + row("گروه‌ها", g)
        + "\n" + row("کانال‌ها", c)
        + "\n" + row("پیوی‌ها", p)
        + "\n" + row("مخاطبین", len(contacts))
        + f"\n{HR}"
        + "\n" + row("ادمین‌ها", len(cfg["admin_list"]))
        + "\n" + row("لینک‌های ذخیره‌شده", len(cfg["saved_links"]))
        + "\n" + row("کل ارسال‌ها", cfg["sent_total"])
        + "\n" + row("مدت روشن بودن", fmt_duration(time.time() - START_TIME))
        + footer()
    )
    await say(event, txt)


@command("منابع", section="وضعیت", desc="مصرف منابع سیستم (رم، پردازنده، فضا)")
async def cmd_usage(event, args, reply):
    if psutil is None:
        return await say(event, "❈ برای /منابع ماژول psutil لازم است.\nترموکس: `pkg install python-psutil`")
    await say(event, "⏳ در حال بررسی...")
    vm = psutil.virtual_memory()
    cpu = await asyncio.get_running_loop().run_in_executor(None, psutil.cpu_percent, 3)
    lines = [
        header("سیستم", "مصرف منابع"),
        f"🧠 رم: {bar(vm.percent)}  {vm.percent}%",
        f"      {vm.used // (1024 ** 2):,d} / {vm.total // (1024 ** 2):,d} مگابایت",
        "",
        f"⚙️ پردازنده: {bar(cpu)}  {cpu}%",
    ]
    try:
        du = psutil.disk_usage(BASE_DIR)
        lines += [
            "",
            f"💾 فضا: {bar(du.percent)}  {du.percent}%",
            f"      {du.used // (1024 ** 3):,d} / {du.total // (1024 ** 3):,d} گیگابایت",
        ]
    except Exception:
        pass
    await say(event, "\n".join(lines) + footer())


@command("پینگ", section="وضعیت", desc="سرعت پاسخ‌دهی")
async def cmd_ping(event, args, reply):
    t1 = time.perf_counter()
    await client.get_me()
    t2 = time.perf_counter()
    await say(event, f"🏓 پینگ: {round((t2 - t1) * 1000, 1)} میلی‌ثانیه")


@command("ربات", section="وضعیت", desc="آنلاین بودن ربات")
async def cmd_alive(event, args, reply):
    await say(event, "🟢 ربات آنلاین است.")


@command("حساب", section="وضعیت", desc="اطلاعات اکانت")
async def cmd_account(event, args, reply):
    me = await client.get_me()
    phone = "+" + str(getattr(me, "phone", None) or "").lstrip("+")
    txt = (
        header("حساب", "اطلاعات اکانت")
        + "\n" + row("نام", f"`{me.first_name}`")
        + "\n" + row("آیدی عددی", f"`{me.id}`")
        + "\n" + row("شماره", f"`{phone}`")
        + "\n" + row("پوشه", f"`{os.getcwd()}`")
        + footer()
    )
    await say(event, txt)


@command("آپتایم", section="وضعیت", desc="مدت روشن بودن ربات")
async def cmd_uptime(event, args, reply):
    await say(event, f"⏳ مدت روشن بودن: {fmt_duration(time.time() - START_TIME)}")


@command("راه اندازی", section="وضعیت", desc="راه‌اندازی مجدد زمان‌بندها")
async def cmd_init(event, args, reply):
    start_jobs()
    await say(event, "✅ تنظیمات اولیه انجام شد.")


# |========> 📸 استوری تبلیغاتی <========|

class StoryUnsupported(Exception):
    pass


def story_no_media_text(cmd_name: str) -> str:
    return (
        "❌ عکس یا ویدیویی پیدا نشد.\n\n"
        "📸 روش کار:\n"
        "۱) عکس/ویدیو را همراه با کپشن (متن زیرش) به پیوی تبچی بفرست\n"
        f"۲) روی همان پیام ریپلای کن و بنویس: `/{cmd_name}`\n"
        "کپشن همان پیام، کپشن استوری می‌شود."
    )


STORY_UNSUPPORTED = (
    "❌ این نسخه از spluspy تابع ارسال استوری (`stories.SendStory`) ندارد.\n"
    "کتابخانه را آپدیت کن: `pip install -U spluspy`\n"
    "اگر بعد از آپدیت هم این پیام آمد، یعنی کتابخانه‌ی نصب‌شده فقط خواندن/حذف استوری را پشتیبانی می‌کند."
)


def story_supported() -> bool:
    return SendStoryRequest is not None and STORY_TYPES_OK


def media_kind(msg) -> Optional[str]:
    if msg is None:
        return None
    if getattr(msg, "photo", None):
        return "photo"
    if getattr(msg, "video", None):
        return "video"
    return None


def video_meta(msg) -> dict:
    doc = getattr(msg, "video", None) or getattr(msg, "document", None)
    meta = {"mime": getattr(doc, "mime_type", None) or "video/mp4", "dur": 0, "w": 720, "h": 1280}
    for a in getattr(doc, "attributes", None) or []:
        if type(a).__name__ == "DocumentAttributeVideo":
            meta["dur"] = float(getattr(a, "duration", 0) or 0)
            meta["w"] = int(getattr(a, "w", 720) or 720)
            meta["h"] = int(getattr(a, "h", 1280) or 1280)
    return meta


async def pick_story_source(event):
    """ریپلای (اولویت) یا خودِ پیام دستور را برای رسانه بررسی می‌کند."""
    reply = None
    try:
        reply = await event.get_reply_message()
    except Exception:
        reply = None
    for m in (reply, getattr(event, "message", None)):
        kind = media_kind(m)
        if kind:
            return m, kind, reply
    return None, None, reply


def story_caption(event, reply, src) -> str:
    cap = arg_text(event.raw_text)
    if not cap and reply is not None and src is reply:
        cap = (getattr(reply, "raw_text", None) or getattr(reply, "text", None) or "").strip()
    return cap


def story_period_seconds() -> int:
    return int(cfg["story_period"]) * 3600


def _short_err(e: Exception) -> str:
    return f"{type(e).__name__}: {str(e)[:150]}".replace("`", "'")


def _story_ids_from(res) -> list:
    ids = []
    for u in getattr(res, "updates", None) or []:
        s = getattr(u, "story", None)
        sid = getattr(s, "id", None) if s is not None else None
        if sid is None and type(u).__name__ == "UpdateStoryID":
            sid = getattr(u, "id", None)
        if isinstance(sid, int) and sid not in ids:
            ids.append(sid)
    return ids


def remember_story_ids(ids) -> None:
    if not ids:
        return
    cur = list(cfg["story_ids"]) + [i for i in ids if i not in cfg["story_ids"]]
    cfg["story_ids"] = cur[-STORY_KEEP_IDS:]


async def post_story(path: str, kind: str, meta: dict, caption: str, period: int = 86400) -> list:
    """استوری را روی اکانت خودِ تبچی منتشر می‌کند و آیدی‌های استوری را برمی‌گرداند."""
    if not story_supported():
        raise StoryUnsupported()
    uploaded = await client.upload_file(path)
    if kind == "photo":
        media = InputMediaUploadedPhoto(file=uploaded)
    else:
        attrs = [DocumentAttributeVideo(
            duration=float(meta.get("dur", 0)), w=int(meta.get("w", 720)), h=int(meta.get("h", 1280)),
            supports_streaming=True)]
        media = InputMediaUploadedDocument(
            file=uploaded, mime_type=meta.get("mime", "video/mp4"), attributes=attrs)
    me = await client.get_input_entity("me")
    wanted = {
        "peer": me,
        "media": media,
        "privacy_rules": [InputPrivacyValueAllowAll()],
        "random_id": random.getrandbits(62),
        "period": period,
    }
    if caption:
        wanted["caption"] = caption[:STORY_CAPTION_MAX]
    params = inspect.signature(SendStoryRequest.__init__).parameters
    kwargs = {k: v for k, v in wanted.items() if k in params}
    res = await client(SendStoryRequest(**kwargs))
    cfg["story_expires"] = int(time.time() + period)     # تا این زمان دوباره منتشر نمی‌شود
    return _story_ids_from(res)


@command("استوری", section="استوری",
         desc="روی عکس/ویدیوی کپشن‌دار ریپلای کن؛ با همان کپشن استوری می‌شود")
async def cmd_story(event, args, reply_unused):
    src, kind, reply = await pick_story_source(event)
    if src is None:
        return await say(event, story_no_media_text("استوری"))
    if not story_supported():
        return await say(event, STORY_UNSUPPORTED)
    caption = story_caption(event, reply, src)
    await say(event, "⏳ در حال آماده‌سازی استوری ...")
    tmp = os.path.join(BASE_DIR, "_tmp_story")
    saved = None
    try:
        saved = await client.download_media(src, file=tmp)
        if not saved:
            return await say(event, "❌ دانلود رسانه ناموفق بود.")
        meta = video_meta(src) if kind == "video" else {}
        ids = await post_story(saved, kind, meta, caption, story_period_seconds())
        remember_story_ids(ids)
        sid = f"  •  آیدی: `{ids[0]}`" if ids else ""
        await say(event, f"✅ استوری منتشر شد ({cfg['story_period']} ساعت){sid}")
    except StoryUnsupported:
        await say(event, STORY_UNSUPPORTED)
    except Exception as e:
        wait = flood_seconds(e)
        if wait:
            await say(event, f"⚠️ محدودیت فلود؛ {wait} ثانیه بعد دوباره تلاش کن.")
        else:
            log(f"⚠️ خطا در انتشار استوری: {e!r}")
            await say(event, f"❌ سرور استوری را نپذیرفت:\n`{_short_err(e)}`")
    finally:
        if saved:
            try:
                os.remove(saved)
            except OSError:
                pass


@command("ذخیره استوری", section="استوری", args="کپشن",
         desc="ذخیره‌ی عکس/ویدیو + کپشن به‌عنوان استوری تبلیغاتی ثابت")
async def cmd_set_story(event, args, reply_unused):
    src, kind, reply = await pick_story_source(event)
    if src is None:
        return await say(event, story_no_media_text("ذخیره استوری"))
    caption = story_caption(event, reply, src)
    try:
        old = cfg["auto_story"]
        if old and old.get("file"):
            try:
                os.remove(old["file"])
            except OSError:
                pass
        saved = await client.download_media(src, file=STORY_MEDIA_BASE)
        if not saved:
            return await say(event, "❌ دانلود رسانه ناموفق بود.")
        meta = video_meta(src) if kind == "video" else {}
        cfg["auto_story"] = {"file": saved, "kind": kind, "meta": meta, "caption": caption}
    except Exception as e:
        log(f"⚠️ خطا در ذخیره‌ی استوری: {e!r}")
        return await say(event, f"❌ ذخیره نشد:\n`{_short_err(e)}`")
    await say(
        event,
        "✅ استوری تبلیغاتی ذخیره شد.\n"
        f"فعال‌سازی تکرار خودکار: `/استوری خودکار {ON_WORD}` (بعد از هر انقضا)\n"
        "انتشار فوری: `/استوری` روی همان عکس، یا منتظر چرخه‌ی خودکار بمان."
    )


async def delete_stories(ids: list) -> None:
    """استوری‌هایی که تبچی منتشر کرده را با آیدی حذف می‌کند."""
    if not ids or DeleteStoriesRequest is None:
        return
    me = await client.get_input_entity("me")
    await client(DeleteStoriesRequest(peer=me, id=ids))
    cfg["story_expires"] = 0


async def _replace_story() -> None:
    """چون در سروش فقط یک استوری ممکن است: اول استوری قبلی پاک می‌شود، بعد جدید منتشر می‌شود."""
    a = cfg["auto_story"]
    if not a or not os.path.exists(a.get("file", "")):
        return
    old_ids = list(cfg["story_ids"])
    try:
        await delete_stories(old_ids)
        old_ids = []
    except Exception as e:
        log(f"⚠️ حذف استوری قبلی ناموفق بود: {e!r}")
    cfg["story_ids"] = old_ids
    cfg["story_expires"] = 0
    try:
        new_ids = await post_story(a["file"], a["kind"], a.get("meta", {}), a.get("caption", ""),
                                   story_period_seconds())
    except StoryUnsupported:
        log("⚠️ استوری خودکار: کتابخانه ارسال استوری ندارد.")
        return
    except Exception as e:
        log(f"⚠️ خطا در استوری خودکار: {e!r}")
        return
    cfg["story_ids"] = (old_ids + new_ids)[-STORY_KEEP_IDS:]


async def server_story_expiry() -> float:
    """دیرترین زمان انقضای استوری‌های فعال اکانت از روی سرور؛ 0 یعنی چیزی دیده نشد."""
    if GetPeerStoriesRequest is None:
        return 0
    try:
        me = await client.get_input_entity("me")
        res = await tmo(client(GetPeerStoriesRequest(peer=me)), 30)
    except Exception as e:
        log(f"ℹ️ خواندن استوری‌های اکانت ممکن نشد: {type(e).__name__}: {str(e)[:80]}")
        return 0
    latest = 0.0
    for st in getattr(getattr(res, "stories", None), "stories", None) or []:
        exp = getattr(st, "expire_date", None)
        if exp is None:
            continue
        exp = exp.timestamp() if hasattr(exp, "timestamp") else float(exp)
        exp -= _clock_offset()                   # به ساعت همین دستگاه
        if exp > time.time():
            latest = max(latest, exp)
    return latest


async def story_expiry() -> float:
    """اگر استوری فعال است زمان انقضایش، وگرنه 0 (هم سرور و هم رکورد ذخیره‌شده بررسی می‌شود)."""
    server = await server_story_expiry()
    if server:
        if abs(server - cfg["story_expires"]) > 60:
            cfg["story_expires"] = int(server)
        return server
    saved = float(cfg["story_expires"] or 0)
    return saved if saved > time.time() else 0


_story_lock = asyncio.Lock()
_story_failed_at = 0.0


async def auto_story_job() -> None:
    """اگر استوری هنوز فعال است کاری نمی‌کند؛ فقط وقتی منقضی شده (یا نیست) دوباره منتشر می‌کند."""
    global _story_failed_at
    if _story_lock.locked() or time.time() - _story_failed_at < STORY_RETRY_AFTER:
        return
    async with _story_lock:
        a = cfg["auto_story"]
        if not a or not os.path.exists(a.get("file", "")):
            return
        if await story_expiry():
            return
        await _replace_story()
        if cfg["story_expires"] > time.time():
            log(f"✅ استوری منتشر شد؛ بعد از انقضا ({cfg['story_period']} ساعت) دوباره منتشر می‌شود.")
        else:
            _story_failed_at = time.time()


@command("استوری خودکار", section="استوری", args="روشن ساعت | خاموش",
         desc="نگه داشتن استوری ذخیره‌شده؛ بعد از انقضا دوباره منتشر می‌شود")
async def cmd_auto_story(event, args, reply):
    usage = f"❈ فرمت: `/استوری خودکار {ON_WORD} 6` یا `/استوری خودکار {OFF_WORD}`"
    state = parse_switch(args[0]) if args else None
    if state is False:
        cfg["story_auto"] = {"status": 0, "hours": cfg["story_auto"].get("hours", 6)}
        jobs.remove("autostory")
        return await say(event, "✅ استوری خودکار خاموش شد.")
    if state is True:
        if not cfg["auto_story"]:
            return await say(event, "❈ اول با `/ذخیره استوری` یک عکس/ویدیو ذخیره کن.")
        hours = 6
        if len(args) > 1:
            try:
                hours = int(args[1])
            except ValueError:
                return await say(event, usage)
        if hours < 1:
            return await say(event, "❈ ساعت باید حداقل ۱ باشد.")
        cfg["story_auto"] = {"status": 1, "hours": hours}
        jobs.add("autostory", auto_story_job, STORY_CHECK_EVERY)
        spawn(auto_story_job())
        return await say(event, "✅ استوری خودکار روشن شد؛ اگر استوری فعالی نباشد منتشر می‌شود و بعد از هر انقضا دوباره.")
    await say(event, usage)


@command("مدت استوری", section="استوری", args="6 | 12 | 24 | 48", desc="مدت ماندگاری استوری (ساعت)")
async def cmd_story_time(event, args, reply):
    n = parse_int_arg(args)
    if n not in (6, 12, 24, 48):
        return await say(event, "❈ فرمت: `/مدت استوری 24` (فقط 6، 12، 24 یا 48)")
    cfg["story_period"] = n
    await say(event, f"✅ مدت ماندگاری استوری روی {n} ساعت تنظیم شد.")


@command("حذف استوری", section="استوری", desc="حذف استوری‌هایی که تبچی منتشر کرده")
async def cmd_del_story(event, args, reply):
    ids = list(cfg["story_ids"])
    if not ids:
        return await say(event, "❈ استوری‌ای برای حذف ثبت نشده است.")
    if DeleteStoriesRequest is None:
        return await say(event, "❌ کتابخانه تابع حذف استوری ندارد.")
    try:
        await delete_stories(ids)
        cfg["story_ids"] = []
        await say(event, f"✅ {len(ids)} استوری حذف شد.")
    except Exception as e:
        log(f"⚠️ خطا در حذف استوری: {e!r}")
        await say(event, f"❌ حذف نشد:\n`{_short_err(e)}`")


# ---------- 🧪 گزارش عیب‌یابی استوری ----------

STORY_DEBUG_FILE = os.path.join(BASE_DIR, "story_debug.txt")
_STORY_SRC_RE = re.compile(r"send_?story|stories\.send|storiessend|SendStory", re.IGNORECASE)


def collect_story_debug() -> str:
    """هر چیزی که در spluspy به ارسال استوری مربوط است را پیدا و گزارش می‌کند."""
    out = []
    add = out.append
    try:
        import spluspy as _sp
    except Exception as e:
        return f"import spluspy failed: {e!r}"

    add("=== INFO ===")
    add(f"python: {sys.version.split()[0]}")
    add(f"spluspy version: {getattr(_sp, '__version__', '?')}")
    add(f"spluspy path: {getattr(_sp, '__file__', '?')}")
    add(f"STORY_TYPES_OK: {STORY_TYPES_OK}")
    add(f"SendStoryRequest imported: {SendStoryRequest is not None}")
    add(f"DeleteStoriesRequest imported: {DeleteStoriesRequest is not None}")
    if SendStoryRequest is not None:
        try:
            add(f"SendStoryRequest signature: {inspect.signature(SendStoryRequest.__init__)}")
        except Exception as e:
            add(f"SendStoryRequest signature error: {e!r}")

    add("")
    add("=== CLIENT METHODS containing 'stor' ===")
    try:
        names = sorted(n for n in dir(Client) if "stor" in n.lower())
        add(", ".join(names) if names else "(none)")
    except Exception as e:
        add(f"error: {e!r}")

    add("")
    add("=== MODULE spluspy.tl.functions.stories ===")
    try:
        import importlib
        mod = importlib.import_module("spluspy.tl.functions.stories")
        for n in sorted(dir(mod)):
            if n.startswith("_"):
                continue
            obj = getattr(mod, n)
            if inspect.isclass(obj):
                try:
                    sig = str(inspect.signature(obj.__init__))
                except Exception:
                    sig = "(?)"
                add(f"{n}{sig}")
    except Exception as e:
        add(f"error: {e!r}")

    add("")
    add("=== TL OBJECTS containing 'stor' (alltlobjects) ===")
    try:
        from spluspy.tl import alltlobjects as _a
        add(f"LAYER: {getattr(_a, 'LAYER', '?')}")
        found = []
        for cid, obj in (getattr(_a, "tlobjects", None) or {}).items():
            full = f"{getattr(obj, '__module__', '')}.{getattr(obj, '__name__', '')}"
            if "stor" in full.lower():
                found.append((full, cid))
        for full, cid in sorted(found):
            try:
                cid_txt = f"0x{int(cid):08x}"
            except Exception:
                cid_txt = str(cid)
            add(f"{full}  id={cid_txt}")
        if not found:
            add("(none)")
        sends = [f for f, _c in found if "send" in f.lower() and "stor" in f.lower()]
        add(f"send-story candidates: {sends if sends else '(none)'}")
    except Exception as e:
        add(f"error: {e!r}")

    add("")
    add("=== SOURCE GREP (send story) ===")
    try:
        root = os.path.dirname(getattr(_sp, "__file__", "") or "")
        hits = 0
        for dp, _dn, fns in os.walk(root):
            for fn in fns:
                if not fn.endswith(".py"):
                    continue
                path = os.path.join(dp, fn)
                try:
                    with open(path, "r", encoding="utf8", errors="ignore") as f:
                        for no, line in enumerate(f, 1):
                            if _STORY_SRC_RE.search(line):
                                rel = os.path.relpath(path, root)
                                add(f"{rel}:{no}: {line.strip()[:200]}")
                                hits += 1
                                if hits >= 80:
                                    raise StopIteration
                except StopIteration:
                    raise
                except Exception:
                    continue
        if not hits:
            add("(no matches)")
    except StopIteration:
        add("... (cut at 80 matches)")
    except Exception as e:
        add(f"error: {e!r}")

    add("")
    add("=== SOURCES (template for building SendStoryRequest) ===")
    try:
        import importlib
        smod = importlib.import_module("spluspy.tl.functions.stories")
        mmod = importlib.import_module("spluspy.tl.functions.messages")
        targets = [
            ("EditStoryRequest", getattr(smod, "EditStoryRequest", None)),
            ("DeleteStoriesRequest", getattr(smod, "DeleteStoriesRequest", None)),
            ("SendMessageRequest", getattr(mmod, "SendMessageRequest", None)),
            ("TLRequest", getattr(smod, "TLRequest", None)),
            ("TLObject", getattr(smod, "TLObject", None)),
        ]
        for name, obj in targets:
            add(f"--- {name} ---")
            if obj is None:
                add("(not found)")
                continue
            try:
                add(f"file: {inspect.getsourcefile(obj)}")
                add(f"mro: {[c.__name__ for c in obj.__mro__]}")
                add(f"CONSTRUCTOR_ID: {getattr(obj, 'CONSTRUCTOR_ID', None)}  SUBCLASS_OF_ID: {getattr(obj, 'SUBCLASS_OF_ID', None)}")
            except Exception as e:
                add(f"info error: {e!r}")
            try:
                src = inspect.getsource(obj)
                add(src[:7000] + ("\n... (cut)" if len(src) > 7000 else ""))
            except Exception as e:
                add(f"getsource error: {e!r}")
        try:
            fpath = inspect.getsourcefile(smod)
            add(f"--- head of {fpath} ---")
            with open(fpath, "r", encoding="utf8", errors="ignore") as f:
                add("".join(f.readlines()[:60]))
        except Exception as e:
            add(f"head error: {e!r}")
    except Exception as e:
        add(f"error: {e!r}")

    return "\n".join(out)


def write_story_debug() -> str:
    txt = collect_story_debug()
    try:
        with open(STORY_DEBUG_FILE, "w", encoding="utf8") as f:
            f.write(txt)
    except Exception as e:
        log(f"⚠️ نوشتن story_debug ناموفق بود: {e!r}")
    return txt


@command("گزارش استوری", section="استوری", desc="گزارش متدهای استوری کتابخانه (برای عیب‌یابی)")
async def cmd_story_debug(event, args, reply):
    await say(event, "⏳ در حال استخراج متدهای استوری ...")
    txt = await asyncio.get_running_loop().run_in_executor(None, write_story_debug)
    try:
        await client.send_file(event.chat_id, STORY_DEBUG_FILE, caption="🧪 story_debug.txt")
    except Exception as e:
        log(f"⚠️ خطا در ارسال گزارش استوری: {e!r}")
        await say(event, txt[:3500])


# |========> راه‌اندازی زمان‌بندها <========|

def start_jobs() -> None:
    chat = cfg["auto_chat"]
    if chat.get("status") and chat.get("time", 0) > 0:
        jobs.add("autochat", auto_chat_job, chat["time"], first_delay=STARTUP_DELAY)
    if cfg["save_links"]:
        jobs.add("savelink", join_saved_job, SAVELINK_INTERVAL, first_delay=STARTUP_DELAY)
    if cfg["auto_clear"]:
        jobs.add("autoclear", clear_action, AUTOCLEAR_INTERVAL)
    if cfg["auto_forward"] and cfg["forward_on"]:
        jobs.add("auto_forward", auto_forward_job, max(60, int(cfg["forward_interval"])),
                 first_delay=STARTUP_DELAY)
    if cfg["auto_send"] and cfg["send_on"]:
        jobs.add("auto_send", auto_send_job, max(60, int(cfg["send_interval"])),
                 first_delay=STARTUP_DELAY)
    story = cfg["story_auto"]
    if story.get("status") and cfg["auto_story"]:
        jobs.add("autostory", auto_story_job, STORY_CHECK_EVERY)


# |========> منشی و عضویت خودکار <========|

_secretary_pending: set = set()
_seen_tasks: dict = {}          # chat_id → سینِ در انتظار


def natural(seconds: float) -> float:
    """تاخیر را کمی (±۲۰٪) تصادفی می‌کند تا طبیعی باشد."""
    return max(0.0, seconds * random.uniform(0.8, 1.2))


async def _mark_seen(chat_id) -> None:
    low, high = cfg["seen_delay"]
    await asyncio.sleep(random.uniform(low, high))
    _seen_tasks.pop(chat_id, None)   # پیام‌های بعدی سین تازه می‌گیرند
    try:
        await tmo(client.send_read_acknowledge(chat_id), 20)
    except Exception as e:
        log(f"⚠️ سین پیوی {chat_id} ناموفق بود: {e!r}")


def schedule_seen(chat_id):
    """برای هر پیوی فقط یک سینِ در انتظار می‌سازد."""
    if not cfg["auto_seen"]:
        return None
    task = _seen_tasks.get(chat_id)
    if task is None or task.done():
        task = _seen_tasks[chat_id] = spawn(_mark_seen(chat_id))
    return task


BURST_WINDOW = 600     # پیام‌های پشت‌سرهمِ یک کاربر تا این‌قدر (ثانیه) هنوز «اولین پیام» حساب می‌شوند


def _chat_has_history(msgs, event) -> bool:
    """True یعنی این چت از قبل سابقه دارد (قبلاً جواب داده‌ایم یا پیام قدیمی‌تر هست).
    چند پیامِ پشت‌سرهمِ همان کاربر سابقه حساب نمی‌شود؛ قبلاً هر دو پیام «چت قدیمی» تشخیص داده می‌شد
    و هیچ‌کدام جواب نمی‌گرفت."""
    now_ts = event_ts(event) or time.time()
    eid = getattr(event, "id", None)
    for m in msgs:
        if eid is not None and getattr(m, "id", None) == eid:
            continue
        if getattr(m, "out", False):
            return True
        ts = event_ts(m)
        if ts is not None and ts < now_ts - BURST_WINDOW:
            return True
    return False


async def secretary_action(event, skip_delay: bool = False) -> str:
    """به اولین پیام پیوی‌های جدید (بعد از تاخیر) با بنر منشی پاسخ می‌دهد.
    برمی‌گرداند: "done" | "skip" | "retry" (خطای موقت؛ صف دوباره تلاش می‌کند)."""
    if not cfg["secretary_on"] or not (cfg["secretary_text"] or cfg["secretary_ref"]):
        log(f"ℹ️ پیوی {event.chat_id}: منشی و مکالمه هر دو خاموش‌اند (یا منشی متنی ندارد)؛ پاسخی داده نمی‌شود.")
        return "skip"
    chat_id = event.chat_id
    if chat_id in _secretary_pending:
        return "skip"
    try:
        sender = await tmo(event.get_sender(), 15)
        if getattr(sender, "bot", False):
            return "skip"
    except Exception:
        pass
    try:
        msgs = await tmo(client.get_messages(chat_id, limit=20), 25)
    except Exception as e:
        log(f"⚠️ پیوی {chat_id}: خواندن تاریخچه ناموفق ({e!r}); چت جدید فرض شد.")
        msgs = None
    if msgs and _chat_has_history(msgs, event):
        log(f"ℹ️ پیوی {chat_id}: منشی فقط به اولین پیامِ یک چت جدید جواب می‌دهد؛ این چت از قبل سابقه داشته.")
        return "skip"
    _secretary_pending.add(chat_id)
    try:
        if not skip_delay:                       # در تلاش دوباره، تاخیر منشی تکرار نمی‌شود
            await asyncio.sleep(natural(int(cfg["secretary_delay"])))
        payload = await ref_payload(cfg["secretary_ref"], cfg["secretary_text"])
        if payload is None:
            log(f"⚠️ منشی: پیام منشی خوانده نشد؛ برای {chat_id} جوابی فرستاده نشد.")
            return "skip"
        for attempt in (1, 2, 3):
            try:
                await wait_hold()
                _pv_touch()
                async with _wire:
                    await tmo(send_payload(chat_id, payload, reply_to=event.id), 90)
                return "done"
            except Exception as e:
                wait = flood_seconds(e)
                if wait:
                    hold_sends(wait)
                if attempt < 3 and (wait or is_transient(e)):
                    log(f"⏳ منشی: ارسال به {chat_id} ناموفق ({type(e).__name__}); تلاش {attempt + 1}/3")
                    await asyncio.sleep(min(wait, FLOOD_MAX_SLEEP) if wait else 5 * attempt)
                    continue
                if wait or is_transient(e):
                    return "retry"
                raise
        return "skip"
    finally:
        _secretary_pending.discard(chat_id)


async def join_action(event) -> None:
    """وارد لینک‌های داخل پست کانال‌ها می‌شود؛ روی فلود لینک را ذخیره می‌کند."""
    if not cfg["auto_join"]:
        return
    links = message_links(event.message if getattr(event, "message", None) is not None else event)
    if not links:
        return
    if sending_active():                         # فقط در صف بماند تا ارسال خودکار بعدی تمام شود
        for link in links:
            queue_link(link, force=True)
        return
    left = _BOOT_AT + STARTUP_DELAY - time.time()
    if left > 0:                                 # هم‌زمان با شروع ارسال گروهی، نه زودتر
        await asyncio.sleep(left)
    for link in links:
        if _join_waiting >= JOIN_QUEUE_MAX:      # صف شلوغ است؛ بعداً توسط صف لینک گرفته می‌شود
            queue_link(link)
            continue
        try:
            await join_any(link, groups_only=True)
            log(f"✅ عضویت خودکار انجام شد (یا از قبل عضو بود): {link}")
        except NotAGroup:
            log(f"⏭ {link} گروه نیست؛ عضو نشدم.")
        except GroupLimitReached:
            queue_link(link)                     # برای وقتی که تعداد گروه‌ها کم شد
        except Exception as e:
            if flood_seconds(e) or is_transient(e):
                queue_link(link)
                log(f"⏳ عضویت {link} به صف رفت ({type(e).__name__})")
            else:
                log(f"⚠️ عضویت {link} ناموفق: {str(e)[:120]}")


# |========> مسیریابی پیام‌ها <========|

_seen = deque(maxlen=2000)
_seen_set: set = set()
_skip_env = os.environ.get("TABCHI_SKIP", "")
if ":" in _skip_env:
    try:
        _c, _m = _skip_env.split(":", 1)
        _seen_set.add((int(_c), int(_m)))
    except ValueError:
        pass
_backlog_skipped = 0


def event_ts(event) -> Optional[float]:
    """زمان ارسال پیام (ثانیه‌ی یونیکس) یا None."""
    d = getattr(event, "date", None)
    if d is None:
        d = getattr(getattr(event, "message", None), "date", None)
    if d is None:
        return None
    try:
        if isinstance(d, (int, float)):
            return float(d)
        if d.tzinfo is None:
            from datetime import timezone
            d = d.replace(tzinfo=timezone.utc)
        return d.timestamp()
    except Exception:
        return None


def _first_time(event) -> bool:
    """جلوگیری از پردازش دوباره‌ی یک پیام (اگر هر دو هندلر on_message و on_channel فعال باشند)."""
    mid = getattr(event, "id", None)
    if mid is None and getattr(event, "message", None) is not None:
        mid = getattr(event.message, "id", None)
    if mid is None:
        return True
    key = (getattr(event, "chat_id", None), mid)
    if key in _seen_set:
        return False
    if len(_seen) == _seen.maxlen:
        _seen_set.discard(_seen[0])
    _seen.append(key)
    _seen_set.add(key)
    return True


CMD_BACKLOG_GRACE = 120      # دستورِ ادمین تا این‌قدر (ثانیه) قبل از شروع هم هنوز اجرا می‌شود


def _clock_offset() -> float:
    """اختلاف ساعت سرور و ساعت این دستگاه (ثانیه)؛ اگر کتابخانه ندهد 0."""
    try:
        return float(client._sender.state.time_offset)
    except Exception:
        return 0.0


async def dispatch(event) -> None:
    if not _first_time(event):
        return
    text = (getattr(event, "raw_text", None) or "").strip()
    sender_id = getattr(event, "sender_id", None)
    cmd_name, args = parse_command(text)

    cmd = COMMANDS.get(cmd_name) if cmd_name else None
    in_private = bool(getattr(event, "is_private", False))

    # پیام‌های قدیمی (انباشته‌شده وقتی ربات خاموش بود) اجرا نمی‌شوند: نه دستور، نه پست کانال برای عضویت
    ts = event_ts(event)
    if ts is not None and ts < START_TS:
        is_cmd_msg = cmd is not None and is_admin(sender_id)
        regular_pv = in_private and not is_cmd_msg and not getattr(event, "out", False)
        start_srv = START_TS + _clock_offset()          # زمان شروع بر حسب ساعت سرور
        pv_grace = max(PV_BACKLOG_GRACE, float(os.environ.get("TABCHI_PV_GRACE") or 0))
        if ts < start_srv - (pv_grace if regular_pv else CMD_BACKLOG_GRACE):
            global _backlog_skipped
            _backlog_skipped += 1
            if _backlog_skipped <= 3 or _backlog_skipped % 50 == 0:
                kind = "دستور" if is_cmd_msg else ("پیوی" if in_private else "پست کانال")
                log(f"⏭ پیام قدیمیِ قبل از روشن شدن نادیده گرفته شد ({kind})؛ جمع: {_backlog_skipped} "
                    f"| پیام {ts - start_srv:+.0f}s نسبت به شروع (اگر همیشه منفیِ بزرگ است ساعت دستگاه غلط است)")
            return
    # دستورها فقط در پیوی اجرا می‌شوند؛ در گروه و کانال هیچ پاسخی داده نمی‌شود
    if cmd is not None and in_private and not is_admin(sender_id) and not getattr(event, "out", False):
        log(f"🚫 دستور /{cmd.name} از {sender_id} نادیده گرفته شد: ادمین نیست (ادمین‌ها: ME={ME_ID}, اصلی={cfg['main_admin_id']})")
    if cmd is not None and is_admin(sender_id) and in_private:
        if cmd.owner and not is_owner(sender_id):
            log(f"🚫 دستور /{cmd.name} فقط برای ادمین اصلی است؛ فرستنده {sender_id}")
            return
        reply = None
        if cmd.need_reply:
            try:
                reply = await event.get_reply_message()
            except Exception:
                reply = None
            if reply is None:
                return await say(event, "❈ این دستور را روی یک پیام ریپلای کن.")
        _pv_touch()
        log(f"▶️ دستور /{cmd.name} از {sender_id}")
        try:
            await cmd.fn(event, args, reply)
        except Exception as e:
            log(f"⚠️ خطا در دستور /{cmd.name}: {e!r}")
        return

    if bool(getattr(event, "is_private", False)):
        if not getattr(event, "out", False) and (not is_admin(sender_id) or sender_id in _testers):
            _pv_touch()
            if not cfg["convo"] or not cfg["convo_on"]:    # بدون مکالمه (یا با مکالمه‌ی خاموش) فقط منشی
                pv_enqueue(event, "secretary")
                return
            if event.chat_id in cfg["convo_done"]:
                log(f"ℹ️ پیوی {event.chat_id}: مکالمه قبلاً برای این کاربر انجام شده؛ پاسخ جدیدی داده نمی‌شود.")
                return              # مکالمه تمام شده؛ کلاً کاری نداریم
            pv_enqueue(event, "convo")   # وارد صف پاسخ می‌شود؛ کارگرها نوبتی جواب می‌دهند
        return

    is_broadcast = bool(getattr(event, "is_channel", False)) and not bool(getattr(event, "is_group", False))
    if is_broadcast:
        await join_action(event)


def _wanted(event) -> bool:
    """فقط پیوی (و پست کانال وقتی عضویت خودکار روشن است) پردازش می‌شود؛
    پیام گروه‌ها هیچ کاری ندارند و نباید حتی یک وظیفه بسازند."""
    if getattr(event, "is_private", False):
        return True
    if getattr(event, "is_group", False):
        return False
    return bool(getattr(event, "is_channel", False)) and bool(cfg["auto_join"])


_last_update = time.time()      # آخرین باری که هر پیام/آپدیتی از سرور رسید (برای تشخیص «کر شدن»)


def _note_update() -> None:
    global _last_update
    _last_update = time.time()


_ping_waiters: Dict[str, asyncio.Future] = {}   # متن پیام آزمایشی → منتظرِ رسیدنش
_last_pv_in = 0.0       # آخرین باری که پیوی واقعی از دیگران رسید


def _ping_hit(event) -> bool:
    """اگر پیام، پیام آزمایشیِ ربات لاگ باشد True (و نباید مثل پیوی عادی پردازش شود)."""
    text = (getattr(event, "raw_text", None) or "").strip()
    if not text.startswith(PING_PREFIX) or not getattr(event, "is_private", False):
        return False
    if not getattr(event, "out", False):
        waiter = _ping_waiters.get(text)
        if waiter is not None and not waiter.done():
            waiter.set_result(event)
        else:                                    # پیام آزمایشیِ دیررسیده؛ فقط پاک شود
            spawn(_delete_ping(event))
    return True


async def _delete_ping(event) -> None:
    try:
        await asyncio.wait_for(client.delete_messages(event.chat_id, [event.id]), 20)
    except Exception:
        pass


@client.on_message()
async def on_message(_client, event):
    global _last_pv_in
    _note_update()
    if _ping_hit(event):
        return
    if getattr(event, "is_private", False):
        if not getattr(event, "out", False):
            _last_pv_in = time.time()
        _t = (getattr(event, "raw_text", None) or "").replace("\n", " ")[:40]
        log(f"📩 پیوی {'(خودم) ' if getattr(event, 'out', False) else ''}از {getattr(event, 'sender_id', '?')}: {_t}")
    if _wanted(event):
        spawn(dispatch(event))


try:
    @client.on_channel()
    async def on_channel_post(_client, event):
        _note_update()
        if _wanted(event):
            spawn(dispatch(event))
except Exception as _e:
    log(f"ℹ️ هندلر کانال فعال نشد (مشکلی نیست): {_e!r}")


# |========> ورود و اجرا <========|

async def login() -> None:
    phone = PHONE_NUMBER or input("شماره (مثلا +98912...): ").strip()
    log("📱 در حال ارسال کد ...")
    res = await client.send_code_request(phone)
    code = input("کد تایید: ").strip()
    hash_val = getattr(res, "phone_code_hash", None) or (
        res.get("phone_code_hash") if isinstance(res, dict) else None)
    try:
        if hash_val:
            await client.sign_in(phone, code, phone_code_hash=hash_val)
        else:
            await client.sign_in(phone, code)
    except Exception as e:
        if "password" in type(e).__name__.lower() or "password" in str(e).lower():
            await client.sign_in(password=getpass.getpass("رمز دومرحله‌ای: "))
        else:
            raise


def ensure_admins() -> None:
    """ادمین اصلی و خودِ اکانت را در لیست ادمین‌ها و لیست نادیده‌گرفته‌ها نگه می‌دارد."""
    if not cfg["main_admin_id"]:
        cfg["main_admin_id"] = ME_ID
    changed = False
    admins = list(cfg["admin_list"])
    ignores = list(cfg["ignore_pvs"])
    for uid in (cfg["main_admin_id"], ME_ID):
        if uid not in admins:
            admins.append(uid)
            changed = True
        if uid not in ignores:
            ignores.append(uid)
            changed = True
    if changed:
        cfg["admin_list"] = admins
        cfg["ignore_pvs"] = ignores


def restart_self(reason: str = "") -> None:
    """ری‌استارت کامل: همین برنامه را از نو اجرا می‌کند (اتصال، سشن و صف‌ها از صفر).
    کار می‌کند حتی اگر پنل بعد از خروج خودش دوباره روشن نکند."""
    n = int(os.environ.get("TABCHI_RESTARTS", "0") or 0) + 1
    os.environ["TABCHI_RESTARTS"] = str(n)
    log(f"♻️ ری‌استارت کامل ({reason}) — بار {n}")
    if n > 1:
        time.sleep(min(60, 5 * n))        # اگر مشکل ادامه داشت، پشت‌سرهم و تند ری‌استارت نکن
    os.environ["TABCHI_START_TS"] = str(time.time())   # هرچه قبل از این آمده «قدیمی» است
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    except Exception:
        pass
    try:
        os.execv(sys.executable, [sys.executable] + sys.argv)
    except Exception as e:
        log(f"⚠️ ری‌استارت درونی ممکن نشد ({e!r}); خروج.")
        os._exit(1)


async def restart_now(reason: str = "") -> None:
    """مثل restart_self ولی اول لاگ‌های باقی‌مانده را می‌فرستد."""
    log(f"♻️ ری‌استارت درخواست شد ({reason})")
    await flush_logs(8)
    restart_self(reason)


@command("لاگ", section="مدیریت", args="روشن | خاموش | تست",
         desc="ارسال لاگ‌ها به ربات لاگ به‌جای کنسول", owner=True)
async def cmd_log(event, args, reply):
    word = normalize_command(args[0]) if args else ""
    if word == "تست":
        _log_state["broken_until"] = 0.0
        _log_state["fails"] = 0
        ok = await _send_log_text("🧪 تست لاگ: اگر این پیام را در ربات لاگ می‌بینی، لاگ‌ها اینجا می‌آیند.")
        return await say(event, "✅ پیام تست به ربات لاگ فرستاده شد." if ok
                         else "❌ ارسال به ربات لاگ ناموفق بود (جزئیات در کنسول). در پیوی ربات لاگ «استارت» زده‌ای؟")
    state = parse_switch(args[0]) if len(args) == 1 else None
    if state is None:
        return await say(event, f"❈ فرمت: `/لاگ {ON_WORD}` ، `/لاگ {OFF_WORD}` یا `/لاگ تست`")
    cfg["log_to_bot"] = int(state)
    _log_state["on"] = bool(state)
    await say(event, f"✅ لاگ‌ها {'به ربات لاگ فرستاده می‌شوند' if state else 'در کنسول چاپ می‌شوند'}.")


@command("ریستارت", section="مدیریت", desc="ری‌استارت کامل ربات (اتصال و سشن از نو)", owner=True)
async def cmd_restart(event, args, reply):
    await say(event, "♻️ ربات دوباره راه‌اندازی می‌شود ... چند ثانیه صبر کنید.")
    os.environ["TABCHI_SKIP"] = f"{event.chat_id}:{event.id}"   # خودِ این دستور دوباره اجرا نشود
    await asyncio.sleep(1.5)
    await restart_now("دستور ادمین")


_reconnect_lock = asyncio.Lock()


async def reconnect(max_attempts: int = 10) -> bool:
    async with _reconnect_lock:          # هم‌زمان فقط یک تلاش اتصال
        return await _reconnect_raw(max_attempts)


async def send_ping() -> Optional[bool]:
    """ربات لاگ یک پیام به پیوی تبچی می‌فرستد.
    True = رسید | False = فرستاده شد ولی نرسید | None = فرستادن ممکن نشد (قضاوت نمی‌کنیم)."""
    text = f"{PING_PREFIX}{int(time.time())}-{random.randint(1000, 9999)}"
    waiter = asyncio.get_running_loop().create_future()
    _ping_waiters[text] = waiter
    try:
        try:
            bot = _log_state["bot"]
            if bot is None:
                from spluspy import Robot
                bot = _log_state["bot"] = Robot(LOG_BOT_TOKEN, db_path=os.path.join(BASE_DIR, "tabchi_logbot.sqlite"))
            await asyncio.wait_for(bot.sendMessage(ME_ID, text), 20)
        except Exception as e:
            log(f"ℹ️ ربات لاگ نتوانست پیام آزمایشی بفرستد ({type(e).__name__}: {str(e)[:80]})")
            return None
        try:
            event = await asyncio.wait_for(waiter, PING_TIMEOUT)
        except asyncio.TimeoutError:
            return False
        await _delete_ping(event)
        return True
    finally:
        _ping_waiters.pop(text, None)


_ping_fails = 0


async def ping_once() -> None:
    """یک دور بررسی؛ اگر چند بار پشت‌سرهم پیوی نرسید ری‌استارت کامل."""
    global _ping_fails
    if time.time() - _last_pv_in < PING_EVERY:       # همین الان پیوی رسیده؛ نیازی به آزمایش نیست
        _ping_fails = 0
        return
    ok = await send_ping()
    if ok is None:
        return
    if ok:
        _ping_fails = 0
        if os.environ.get("TABCHI_PING_OK") != "1":
            os.environ["TABCHI_PING_OK"] = "1"
            log("✅ بررسی دریافت پیوی فعال شد (پیام آزمایشی ربات لاگ رسید).")
        return
    if os.environ.get("TABCHI_PING_OK") != "1":      # هنوز هیچ‌وقت نرسیده؛ احتمالاً تنظیم اشتباه است
        log("⚠️ پیام آزمایشی نرسید و تا حالا هم نرسیده؛ با اکانت تبچی در پیوی ربات لاگ «استارت» بزن.")
        return
    _ping_fails += 1
    log(f"🙉 پیام آزمایشی به پیوی نرسید ({_ping_fails} از {PING_FAILS})")
    if _ping_fails >= PING_FAILS:
        os.environ["TABCHI_PV_GRACE"] = str(DEAF_PV_GRACE)
        await restart_now("پیوی دریافت نمی‌شود")


async def catch_up_pvs() -> None:
    """یک بار بعد از بالا آمدن: پیوی‌های بی‌جوابِ یک ساعت اخیر را از لیست گفتگوها پیدا و پردازش می‌کند."""
    await asyncio.sleep(10)                      # اول پیام‌هایی که خود سرور دوباره می‌فرستد برسند
    cutoff = START_TS + _clock_offset() - DEAF_PV_GRACE
    missed = []
    async for d in client.iter_dialogs(limit=200):
        msg = getattr(d, "message", None)
        if dialog_kind(d) != "private" or msg is None or getattr(msg, "date", None) is None:
            continue
        if getattr(msg, "out", False) or getattr(msg, "action", None) is not None:
            continue                             # آخرین پیام از خودمان است؛ یعنی جواب گرفته
        if d.id == ME_ID or is_admin(d.id) or msg.date.timestamp() < cutoff:
            continue                             # دستورهای قدیمی ادمین دوباره اجرا نمی‌شوند
        if (getattr(msg, "chat_id", None), msg.id) not in _seen_set:
            missed.append(msg)
    log(f"🔎 بررسی پیوی‌های یک ساعت اخیر: {len(missed)} پیوی بی‌جواب")
    if not missed:
        return
    os.environ["TABCHI_PV_GRACE"] = str(DEAF_PV_GRACE)   # تا به‌عنوان پیام قدیمی رد نشوند
    for msg in reversed(missed):                 # قدیمی‌ترها اول
        spawn(dispatch(msg))


async def ping_checker() -> None:
    if not LOG_BOT_TOKEN:
        log("ℹ️ توکن ربات لاگ خالی است؛ بررسی دریافت پیوی غیرفعال است.")
        return
    while True:
        await asyncio.sleep(PING_EVERY)
        try:
            await ping_once()
        except Exception as e:
            log(f"ℹ️ بررسی دریافت پیوی ناموفق: {type(e).__name__}: {str(e)[:100]}")


async def watchdog() -> None:
    """هر ۴۵ ثانیه سلامت اتصال را می‌سنجد. اگر اتصال بی‌صدا مرده باشد (ربات کر شده)،
    اول وصل دوباره، و اگر نشد خروج تا پنل دوباره روشن کند."""
    fails = 0
    healthy = 0
    while True:
        await asyncio.sleep(45)
        try:
            await asyncio.wait_for(client.get_me(), timeout=30)
            fails = 0
            healthy += 1
            if healthy >= 10:                       # ~۷ دقیقه سالم: شمارنده‌ی ری‌استارت صفر شود
                os.environ["TABCHI_RESTARTS"] = "0"
                os.environ.pop("TABCHI_PV_GRACE", None)     # مهلت بلندِ بعد از ری‌استارت کر شدن تمام شد
                healthy = 0
        except Exception as e:
            healthy = 0
            fails += 1
            log(f"⚠️ بررسی سلامت اتصال ناموفق ({fails}/3): {e!r}")
            if fails == 2:
                log("🔌 تلاش برای اتصال دوباره ...")
                if await reconnect(3):
                    fails = 0
                    continue
            if fails >= 3:
                log("❌ اتصال/سشن قفل شده است.")
                await restart_now("اتصال مرده")


async def _reconnect_raw(max_attempts: int = 10) -> bool:
    for attempt in range(1, max_attempts + 1):
        try:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=10)   # سشن بسته/نیمه‌باز را پاک کن
            except Exception:
                pass
            await asyncio.wait_for(client.connect(), timeout=20)
            if client.is_connected():
                await asyncio.wait_for(client.get_me(), timeout=15)
                return True
        except Exception as e:
            log(f"⚠️ خطا در اتصال دوباره (تلاش {attempt}/{max_attempts}): {e!r}")
        await asyncio.sleep(3)
    return False


def _loop_exception(loop, ctx) -> None:
    exc = ctx.get("exception")
    log(f"⚠️ خطای مدیریت‌نشده (ربات ادامه می‌دهد): {exc!r}" if exc else f"⚠️ {ctx.get('message')}")


async def main() -> None:
    global ME_ID
    _loop = asyncio.get_running_loop()
    _loop.set_exception_handler(_loop_exception)
    _loop.set_default_executor(ThreadPoolExecutor(max_workers=64))   # ترد بزرگ برای کارهای مسدودکننده
    log("🔌 در حال اتصال ...")
    await client.connect()

    if not await client.is_user_authorized():
        await login()

    me = await client.get_me()
    ME_ID = me.id
    start_log_bot()
    log(f"✅ وارد شدید: {me.first_name} ({me.id})")

    ensure_admins()
    _ensure_pv_workers()
    start_jobs()
    if cfg["story_auto"].get("status") and cfg["auto_story"]:
        spawn(auto_story_job())  # فقط اگر استوری فعالی نباشد منتشر می‌کند
    if not story_supported():
        log("ℹ️ این نسخه‌ی spluspy ارسال استوری ندارد؛ بقیه‌ی قابلیت‌ها عادی کار می‌کنند.")
    log("🤖 تبچی پرو روشن است. دستور /راهنما را بفرستید.")
    log(f"⏳ ارسال گروهی خودکار و عضویت {STARTUP_DELAY} ثانیه‌ی دیگر شروع می‌شوند (مسیرهای جدا، هم‌زمان).")
    spawn(watchdog())
    spawn(ping_checker())
    spawn(catch_up_pvs())

    while True:
        try:
            await client.run_until_disconnected()
        except Exception as e:
            log(f"⚠️ خطا در اجرا: {e!r}")

        log("🔌 اتصال قطع شد؛ تلاش برای اتصال دوباره ...")
        if not await reconnect():
            log("❌ اتصال دوباره ممکن نشد.")
            await restart_now("اتصال دوباره ممکن نشد")
        log("✅ اتصال دوباره برقرار شد.")


if __name__ == "__main__":
    if "--storydebug" in sys.argv:
        # بدون لاگین:  python tabchi.py --storydebug
        print(write_story_debug())
        log(f"\n📄 ذخیره شد: {STORY_DEBUG_FILE}")
        sys.exit(0)
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, asyncio.CancelledError):
        log("\n🛑 متوقف شد.")
    finally:
        for _job_id in list(jobs.tasks):
            jobs.remove(_job_id)
