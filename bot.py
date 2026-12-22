import requests
import sqlite3
import time
import re
import os
import threading
import urllib.parse
from queue import Queue, Empty
from concurrent.futures import ThreadPoolExecutor

# =====================================
# EMBI HIDDEN - TURBO + AI + SAFE DB
# =====================================

TOKEN = "DDBHFI0CPCECVLGSAKWAXPRZPIQVTNIGOKLVZNSYNDSZSVVPCFCILLYNJPWAOVIA"
BOT_USERNAME = "giHiddenBot"
BASE = f"https://botapi.rubika.ir/v3/{TOKEN}/"

WORKER_THREADS = 24
SEND_THREADS = 24
UPDATE_BATCH_LIMIT = 100
POLL_INTERVAL = 0.0

DB_FILE = "embi_hidden.db"
BACKUP_DIR = "embi_backups"

# =====================================
# HTTP SESSION
# =====================================

session = requests.Session()
adapter = requests.adapters.HTTPAdapter(
    pool_connections=256,
    pool_maxsize=512,
    max_retries=1
)
session.mount("https://", adapter)
session.mount("http://", adapter)

def api_raw(method, data=None):
    try:
        r = session.post(BASE + method, json=data or {}, timeout=5)
        return r.json()
    except Exception:
        return {"status": "ERROR", "error": "connection_failed"}

def api(method, data=None):
    res = api_raw(method, data)
    if res.get("status") != "OK":
        return {}
    return res.get("data", {})

# =====================================
# DATABASE
# =====================================

db = sqlite3.connect(DB_FILE, check_same_thread=False)
db.execute("PRAGMA journal_mode=WAL;")
db.execute("PRAGMA synchronous=NORMAL;")
db.execute("PRAGMA cache_size=-256000;")
db.execute("PRAGMA busy_timeout=2000;")
db.execute("PRAGMA temp_store=MEMORY;")

db.execute("""
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL,
    sender TEXT NOT NULL,
    sender_name TEXT,
    content TEXT,
    is_reply INTEGER DEFAULT 0,
    seen INTEGER DEFAULT 0,
    created_at INTEGER DEFAULT (strftime('%s','now'))
)
""")

db.execute("""
CREATE TABLE IF NOT EXISTS targets (
    user_id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    target_name TEXT
)
""")

db.execute("""
CREATE TABLE IF NOT EXISTS states (
    user_id TEXT PRIMARY KEY,
    mode TEXT,
    message_id INTEGER
)
""")

db.execute("""
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT
)
""")

db.execute("""
CREATE TABLE IF NOT EXISTS chat_cache (
    chat_id TEXT PRIMARY KEY,
    name TEXT,
    cached_at INTEGER
)
""")

db.execute("""
CREATE TABLE IF NOT EXISTS ai_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL,
    role TEXT NOT NULL,
    content TEXT,
    created_at INTEGER DEFAULT (strftime('%s','now'))
)
""")

for alter in [
    "ALTER TABLE messages ADD COLUMN created_at INTEGER DEFAULT 0",
    "ALTER TABLE messages ADD COLUMN sender_name TEXT",
    "ALTER TABLE messages ADD COLUMN is_reply INTEGER DEFAULT 0"
]:
    try:
        db.execute(alter)
        db.commit()
    except Exception:
        pass

db.execute("CREATE INDEX IF NOT EXISTS idx_msg_owner_seen ON messages(owner, seen)")
db.execute("CREATE INDEX IF NOT EXISTS idx_msg_created ON messages(created_at)")
db.execute("CREATE INDEX IF NOT EXISTS idx_ai_user ON ai_history(user_id, id)")
db.commit()

db_lock = threading.Lock()

def db_exec(q, p=()):
    with db_lock:
        cur = db.execute(q, p)
        db.commit()
        return cur

def db_one(q, p=()):
    with db_lock:
        return db.execute(q, p).fetchone()

def db_all(q, p=()):
    with db_lock:
        return db.execute(q, p).fetchall()

def get_setting(k, d=None):
    r = db_one("SELECT value FROM settings WHERE key=?", (str(k),))
    return r[0] if r else d

def set_setting(k, v):
    db_exec("INSERT OR REPLACE INTO settings VALUES (?,?)", (str(k), str(v)))

def save_message(owner, sender, sender_name, content, is_reply=0):
    cur = db_exec(
        "INSERT INTO messages (owner, sender, sender_name, content, is_reply) VALUES (?,?,?,?,?)",
        (str(owner), str(sender), str(sender_name), str(content), int(is_reply))
    )
    return cur.lastrowid

def get_message(mid):
    return db_one(
        "SELECT owner, sender, sender_name, content, is_reply, seen FROM messages WHERE id=?",
        (mid,)
    )

def get_unread(user):
    return db_one(
        "SELECT id, sender, sender_name, content, is_reply FROM messages "
        "WHERE owner=? AND seen=0 ORDER BY id ASC LIMIT 1",
        (str(user),)
    )

def set_state(user, mode, mid=None):
    db_exec("INSERT OR REPLACE INTO states VALUES (?,?,?)", (str(user), mode, mid))

def get_state(user):
    return db_one("SELECT mode, message_id FROM states WHERE user_id=?", (str(user),))

def clear_state(user):
    db_exec("DELETE FROM states WHERE user_id=?", (str(user),))

def set_target(user, target, name):
    db_exec("INSERT OR REPLACE INTO targets VALUES (?,?,?)", (str(user), str(target), str(name)))

def get_target(user):
    r = db_one("SELECT target_id, target_name FROM targets WHERE user_id=?", (str(user),))
    return r if r else None

def clear_target(user):
    db_exec("DELETE FROM targets WHERE user_id=?", (str(user),))

# =====================================
# BACKUP
# =====================================

def create_backup(reason="auto"):
    try:
        if not os.path.exists(BACKUP_DIR):
            os.makedirs(BACKUP_DIR)
        stamp = time.strftime("%Y%m%d_%H%M%S")
        dst = os.path.join(BACKUP_DIR, f"embi_backup_{reason}_{stamp}.db")
        with db_lock:
            bak = sqlite3.connect(dst)
            db.backup(bak)
            bak.close()
        return dst
    except Exception as e:
        print("BACKUP ERROR:", e)
        return None

def cleanup_old_backups(keep=7):
    try:
        if not os.path.exists(BACKUP_DIR):
            return
        files = sorted(
            [os.path.join(BACKUP_DIR, f) for f in os.listdir(BACKUP_DIR) if f.endswith(".db")],
            key=os.path.getmtime
        )
        while len(files) > keep:
            old = files.pop(0)
            try:
                os.remove(old)
            except Exception:
                pass
    except Exception as e:
        print("BACKUP CLEANUP ERROR:", e)

# =====================================
# CACHE
# =====================================

_name_cache = {}
NAME_TTL = 86400

def get_chat_info(chat_id):
    cid = str(chat_id)
    now = time.time()
    if cid in _name_cache:
        n, ts = _name_cache[cid]
        if now - ts < NAME_TTL:
            return n
    r = db_one("SELECT name, cached_at FROM chat_cache WHERE chat_id=?", (cid,))
    if r and now - int(r[1]) < NAME_TTL:
        _name_cache[cid] = (r[0], now)
        return r[0]
    data = api("getChat", {"chat_id": cid})
    name = cid
    if data:
        chat = data.get("chat") if isinstance(data.get("chat"), dict) else data
        name = chat.get("first_name") or chat.get("title") or chat.get("username") or cid
    _name_cache[cid] = (name, now)
    db_exec("INSERT OR REPLACE INTO chat_cache VALUES (?,?,?)", (cid, name, int(now)))
    return name

# =====================================
# KEYBOARD
# =====================================

def make_button(bid, title, color="#2B5278"):
    return {"id": bid, "type": "Simple", "button_text": title, "background_color": color}

def menu_keypad():
    return {
        "rows": [
            {"buttons": [make_button("view", "👁 مشاهده پیام", "#2B5278")]},
            {"buttons": [make_button("reply", "↩️ پاسخ دادن", "#2E7D32")]},
            {"buttons": [make_button("ai", "🤖 چت با هوش مصنوعی", "#6A1B9A")]},
            {"buttons": [
                make_button("link", "🔗 لینک من", "#1F1F1F"),
                make_button("cancel", "❌ لغو", "#C62828")
            ]}
        ],
        "resize_keyboard": True
    }

def ai_keypad():
    return {
        "rows": [
            {"buttons": [make_button("ai_clear", "🧹 پاک کردن چت", "#C62828")]},
            {"buttons": [make_button("back", "🔙 برگشت به منو", "#1F1F1F")]}
        ],
        "resize_keyboard": True
    }

# =====================================
# SEND QUEUE
# =====================================

send_queue = Queue()

def _send_worker():
    while True:
        try:
            payload = send_queue.get(timeout=1)
            api("sendMessage", payload)
            send_queue.task_done()
        except Empty:
            continue
        except Exception as e:
            print("SEND WORKER:", e)

def send(chat_id, text, keypad=None):
    payload = {"chat_id": str(chat_id), "text": str(text)}
    if keypad:
        payload["chat_keypad_type"] = "New"
        payload["chat_keypad"] = keypad
    send_queue.put(payload)

def send_menu(chat_id, text):
    send(chat_id, text, menu_keypad())

# =====================================
# AI
# =====================================

SYSTEM_PROMPT = (
    "تو یک دستیار هوش مصنوعی فارسی‌زبان، خفن، باهوش، صمیمی و کمی شوخ هستی. "
    "پاسخ‌هات کوتاه، مفید و دقیق باشن. به زبان فارسی جواب بده."
)

try:
    import llmf
    LLMF_AVAILABLE = True
except Exception as e:
    LLMF_AVAILABLE = False
    print("⚠️ llmf not loaded:", e)

def ai_save_message(user_id, role, content):
    db_exec(
        "INSERT INTO ai_history (user_id, role, content) VALUES (?,?,?)",
        (str(user_id), role, str(content))
    )

def ai_get_history(user_id, limit=8):
    rows = db_all(
        "SELECT role, content FROM ai_history WHERE user_id=? ORDER BY id DESC LIMIT ?",
        (str(user_id), int(limit))
    )
    rows = list(reversed(rows))
    return [{"role": r, "content": c} for r, c in rows]

def ai_clear_history(user_id):
    db_exec("DELETE FROM ai_history WHERE user_id=?", (str(user_id),))

def _extract_text(resp):
    if resp is None:
        return None
    if isinstance(resp, str):
        return resp.strip()
    if isinstance(resp, dict):
        for k in ("content", "text", "response", "answer", "message", "reply"):
            v = resp.get(k)
            if v:
                return str(v).strip()
        try:
            ch = resp.get("choices")
            if ch and isinstance(ch, list):
                return str(ch[0]["message"]["content"]).strip()
        except Exception:
            pass
    return str(resp).strip()

def _call_llmf(prompt):
    if not LLMF_AVAILABLE:
        return None
    for attr in ("chat", "ask", "generate", "complete", "run"):
        if hasattr(llmf, attr):
            try:
                res = getattr(llmf, attr)(prompt)
                text = _extract_text(res)
                if text:
                    return text
            except Exception as e:
                print(f"LLMF.{attr} ERR:", e)
    return None

def _call_pollinations_get(prompt):
    try:
        url = "https://text.pollinations.ai/" + urllib.parse.quote(prompt)
        r = session.get(url, timeout=15)
        if r.status_code == 200 and r.text:
            return r.text.strip()
    except Exception:
        pass
    return None

def _call_pollinations_post(messages):
    try:
        r = session.post(
            "https://text.pollinations.ai/openai",
            json={"model": "openai", "messages": messages, "private": True},
            timeout=15
        )
        if r.status_code == 200:
            data = r.json()
            return data["choices"][0]["message"]["content"]
    except Exception:
        pass
    return None

def ai_ask(user_id, prompt):
    ai_save_message(user_id, "user", prompt)
    history = ai_get_history(user_id, limit=8)

    lines = [SYSTEM_PROMPT]
    for m in history:
        if m["role"] == "user":
            lines.append(f"User: {m['content']}")
        else:
            lines.append(f"Assistant: {m['content']}")
    lines.append("Assistant:")
    full_prompt = "\n".join(lines)

    ans = _call_llmf(full_prompt)
    if ans:
        ai_save_message(user_id, "assistant", ans)
        return ans

    ans = _call_pollinations_get(full_prompt)
    if ans:
        ai_save_message(user_id, "assistant", ans)
        return ans

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    for m in history:
        messages.append({"role": m["role"], "content": m["content"]})
    ans = _call_pollinations_post(messages)
    if ans:
        ai_save_message(user_id, "assistant", ans)
        return ans

    return "⚠️ هوش مصنوعی الان در دسترس نیست. دوباره امتحان کن."

# =====================================
# LOGIC
# =====================================

def main_menu(user):
    link = f"https://rubika.ir/{BOT_USERNAME}?start={user}"
    send_menu(
        user,
        "🖤 به embi Hidden خوش اومدی!\n\n"
        "هرکسی می‌تونه به صورت ناشناس برات پیام بفرسته.\n\n"
        "🔗 لینک اختصاصی تو:\n\n" + link + "\n\n"
        "لینکت رو برای دوستات بفرست."
    )

def open_ai_chat(user):
    set_state(user, "ai", None)
    send(
        user,
        "🤖 به چت هوش مصنوعی خوش اومدی!\n\n"
        "هر سوالی داری بپرس، من جواب می‌دم.\n"
        "برای شروع مکالمه جدید دکمه «🧹 پاک کردن چت» رو بزن.",
        ai_keypad()
    )

def receive_anonymous(user, text):
    info = get_target(user)
    if not info:
        send(user, "❌ ابتدا از لینک اختصاصی یک نفر وارد شو.")
        return
    target, target_name = info
    if str(target) == str(user):
        send(user, "نمی‌تونی برای خودت پیام بفرستی!")
        clear_target(user)
        return
    if not text.strip():
        send(user, "پیامت خالیه!")
        return

    sender_name = get_chat_info(user)
    save_message(target, user, sender_name, text, is_reply=0)
    send_menu(
        target,
        "📩 یک پیام ناشناس جدید داری!\n\nبرای دیدن متن پیام، دکمه «👁 مشاهده پیام» رو بزن."
    )
    send(user, f"✅ پیامت با موفقیت برای «{target_name}» ارسال شد!\n\nهر وقت طرف مقابل پیامت رو ببینه، بهت اطلاع می‌دیم. 🖤")
    clear_target(user)

def view_message(user):
    msg = get_unread(user)
    if not msg:
        send(user, "📭 پیام جدیدی نداری.")
        return
    mid, sender, sender_name, content, is_reply = msg
    db_exec("UPDATE messages SET seen=1 WHERE id=?", (mid,))
    set_state(user, "reply", mid)

    if is_reply:
        send(sender, "👁 پاسخت دیده شد!")
    else:
        send(sender, "👁 پیام ناشناسی که فرستادی دیده شد!")

    header = "💌 پاسخ ناشناس:" if is_reply else "💌 پیام ناشناس:"
    send_menu(user, f"{header}\n\n{content}\n\nبرای پاسخ دادن، دکمه «↩️ پاسخ دادن» رو بزن.")

def reply_message(user, text):
    st = get_state(user)
    if not st or st[0] != "reply":
        send(user, "پیامی برای پاسخ دادن انتخاب نشده.")
        return
    mid = st[1]
    msg = get_message(mid)
    if not msg:
        clear_state(user)
        send(user, "پیام پیدا نشد.")
        return
    owner, sender, sender_name, old, is_reply, seen = msg
    if str(owner) != str(user):
        clear_state(user)
        return
    if not text.strip():
        send(user, "پاسخ خالی قابل ارسال نیست.")
        return

    replier_name = get_chat_info(user)
    save_message(sender, user, replier_name, text, is_reply=1)
    send_menu(
        sender,
        "💌 یک پاسخ ناشناس جدید دریافت کردی!\n\nبرای دیدن متن پاسخ، دکمه «👁 مشاهده پیام» رو بزن."
    )
    send(user, "✅ پاسخت ارسال شد!\nهر وقت طرف مقابل پاسخ رو دید، بهت اطلاع می‌دیم. 🖤")
    clear_state(user)

def handle_text(user, text, start_id=None, button_id=None):
    text = (text or "").strip()

    if not start_id and "?start=" in text:
        m = re.search(r"\?start=([^\s&]+)", text)
        if m:
            start_id = m.group(1)

    if start_id:
        start_id = str(start_id).strip()
        if start_id == str(user):
            send(user, "این لینک متعلق به خودته!")
            return
        target_name = get_chat_info(start_id)
        set_target(user, start_id, target_name)
        send(user, f"🖤 داری به «{target_name}» پیام ناشناس می‌دی!\n\nحالا پیام خودت رو بفرست.")
        return

    if text == "/start":
        main_menu(user)
        return
    if text == "/link" or button_id == "link":
        main_menu(user)
        return
    if text == "/cancel" or text == "❌ لغو" or button_id == "cancel":
        clear_state(user)
        clear_target(user)
        send(user, "عملیات لغو شد.")
        return

    if text == "/backup":
        path = create_backup("manual")
        if path:
            send(user, f"💾 بکاپ ساخته شد:\n{os.path.abspath(path)}")
        else:
            send(user, "⚠️ خطا در ساخت بکاپ.")
        return

    if text == "🤖 چت با هوش مصنوعی" or button_id == "ai":
        open_ai_chat(user)
        return
    if button_id == "ai_clear" or text == "🧹 پاک کردن چت":
        ai_clear_history(user)
        send(user, "🧹 تاریخچه چت پاک شد. هر سوالی داری بپرس!", ai_keypad())
        return
    if button_id == "back" or text == "🔙 برگشت به منو":
        clear_state(user)
        main_menu(user)
        return

    if text.startswith("/ai ") or text.startswith("/ask "):
        prompt = text.split(" ", 1)[1].strip()
        send(user, "🤖 در حال فکر کردن...")
        answer = ai_ask(user, prompt)
        send(user, f"🤖 {answer}", ai_keypad())
        return

    if text == "👁 مشاهده پیام" or button_id == "view":
        view_message(user)
        return
    if text == "↩️ پاسخ دادن" or button_id == "reply":
        st = get_state(user)
        if not st or st[0] != "reply":
            send(user, "اول باید یک پیام رو با دکمه «👁 مشاهده پیام» ببینی.")
            return
        send(user, "✍️ حالا پاسخ خودت رو بفرست.")
        return

    st = get_state(user)
    if st and st[0] == "reply":
        reply_message(user, text)
        return

    if st and st[0] == "ai":
        send(user, "🤖 در حال فکر کردن...")
        answer = ai_ask(user, text)
        send(user, f"🤖 {answer}", ai_keypad())
        return

    receive_anonymous(user, text)

# =====================================
# UPDATE PROCESSOR
# =====================================

def process_update(item):
    if not isinstance(item, dict):
        return
    up = item.get("update") or item
    if not isinstance(up, dict):
        return
    t = up.get("type")

    if t == "NewInlineMessage":
        inl = up.get("inline_message") or {}
        u = up.get("chat_id") or inl.get("chat_id")
        aux = inl.get("aux_data") or {}
        bid = aux.get("button_id")
        if u and bid:
            handle_text(str(u), "", None, str(bid))
        return

    if t != "NewMessage":
        return

    msg = up.get("new_message") or {}
    u = up.get("chat_id") or msg.get("chat_id") or msg.get("sender_id")
    if not u:
        return
    u = str(u)
    text = msg.get("text") or ""
    aux = msg.get("aux_data") or {}
    sid = aux.get("start_id") or aux.get("start_param") or msg.get("start_id")
    if not sid and "?start=" in text:
        m = re.search(r"\?start=([^\s&]+)", text)
        if m:
            sid = m.group(1)
    bid = aux.get("button_id")
    if bid:
        bid = str(bid)
    handle_text(u, text, sid, bid)

# =====================================
# POOLS
# =====================================

executor = ThreadPoolExecutor(max_workers=WORKER_THREADS)

def _process_worker(item):
    try:
        process_update(item)
    except Exception as e:
        print("UPDATE ERROR:", e)

# =====================================
# SKIP OLD UPDATES
# =====================================

def get_fresh_offset():
    print("⏳ Syncing offset with server...")
    last = None
    for _ in range(5):
        res = api("getUpdates", {"limit": 100})
        ups = res.get("updates", [])
        nxt = res.get("next_offset_id")
        if nxt:
            last = str(nxt)
        if not ups:
            break
    if last:
        set_setting("offset", last)
        print(f"✅ Fresh offset: {last}")
    else:
        print("✅ No old updates. Ready.")
    return last

# =====================================
# MAINTENANCE
# =====================================

def maintenance_loop():
    last_backup = time.time()
    while True:
        try:
            time.sleep(600)
            cutoff = int(time.time()) - 30 * 86400
            db_exec("DELETE FROM messages WHERE created_at < ? AND seen=1", (
