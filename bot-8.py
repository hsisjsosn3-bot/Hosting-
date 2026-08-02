#!/usr/bin/env python3
"""
╭━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╮
☁️  CLOUD BOT HOSTING PLATFORM
Production-ready Telegram Bot Hosting Panel
╰━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╯
"""

# ============================================================
# SECTION 1: IMPORTS
# ============================================================
import os
import sys
import re
import ast
import time
import math
import json
import shutil
import signal
import asyncio
import logging
import tempfile
import hashlib
import platform
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Dict, List, Tuple, Any

import aiosqlite
import aiofiles
import psutil
from dotenv import load_dotenv

from telegram import (
    Update, InlineKeyboardButton, InlineKeyboardMarkup,
    ReplyKeyboardMarkup, ReplyKeyboardRemove, BotCommand, Document
)
from telegram.ext import (
    Application, CommandHandler, MessageHandler, CallbackQueryHandler,
    ConversationHandler, ContextTypes, filters
)
from telegram.constants import ParseMode
from telegram.error import TelegramError

load_dotenv()

# ============================================================
# SECTION 2: CONFIGURATION
# ============================================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_IDS_RAW = os.getenv("ADMIN_IDS", "")
ADMIN_IDS: List[int] = [
    int(x.strip()) for x in ADMIN_IDS_RAW.split(",") if x.strip().isdigit()
]
DATABASE_URL = os.getenv("DATABASE_URL", "hosting_panel.db")
MAX_BOTS_PER_USER = int(os.getenv("MAX_BOTS_PER_USER", "3"))
MAX_FILE_SIZE = int(os.getenv("MAX_FILE_SIZE", "10485760"))   # 10 MB
DEPLOYMENTS_DIR = Path(os.getenv("DEPLOYMENTS_DIR", "deployments"))
LOGS_DIR = Path(os.getenv("LOGS_DIR", "logs"))
MAX_LOG_LINES = int(os.getenv("MAX_LOG_LINES", "500"))
MAX_RESTART_ATTEMPTS = int(os.getenv("MAX_RESTART_ATTEMPTS", "3"))
MONITOR_INTERVAL = int(os.getenv("MONITOR_INTERVAL", "30"))
STATS_CACHE_TTL = int(os.getenv("STATS_CACHE_TTL", "10"))

DEPLOYMENTS_DIR.mkdir(parents=True, exist_ok=True)
LOGS_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("panel.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("CloudPanel")

# ============================================================
# SECTION 3: CONVERSATION STATES
# ============================================================
(
    DEPLOY_WAIT_BOTPY,
    DEPLOY_WAIT_REQS,
    DEPLOY_WAIT_ENV_KEY,
    DEPLOY_WAIT_ENV_VAL,
    DEPLOY_CONFIRM,
    UPDATE_WAIT_BOTPY,
    UPDATE_WAIT_REQS,
    SUPPORT_WAIT_MSG,
    ADMIN_BROADCAST_MSG,
    ADMIN_REPLY_MSG,
    ADD_ENV_KEY,
    ADD_ENV_VAL,
    EDIT_ENV_VAL,
) = range(13)

# ============================================================
# SECTION 4: DATABASE LAYER
# ============================================================
class Database:
    def __init__(self, path: str):
        self.path = path
        self._conn: Optional[aiosqlite.Connection] = None

    async def connect(self):
        self._conn = await aiosqlite.connect(self.path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._init_schema()

    async def close(self):
        if self._conn:
            await self._conn.close()

    async def _init_schema(self):
        await self._conn.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            telegram_id INTEGER UNIQUE NOT NULL,
            username TEXT,
            first_name TEXT,
            registered_at TEXT NOT NULL,
            last_activity TEXT NOT NULL,
            plan TEXT DEFAULT 'free',
            status TEXT DEFAULT 'active',
            max_bots INTEGER DEFAULT 3,
            storage_limit INTEGER DEFAULT 104857600
        );
        CREATE INDEX IF NOT EXISTS idx_users_telegram_id ON users(telegram_id);

        CREATE TABLE IF NOT EXISTS deployments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            deploy_id TEXT UNIQUE NOT NULL,
            user_telegram_id INTEGER NOT NULL,
            bot_name TEXT NOT NULL,
            status TEXT DEFAULT 'stopped',
            pid INTEGER,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            last_restart TEXT,
            version INTEGER DEFAULT 1,
            restart_count INTEGER DEFAULT 0,
            auto_restart INTEGER DEFAULT 1,
            cpu_usage REAL DEFAULT 0,
            ram_usage REAL DEFAULT 0,
            storage_bytes INTEGER DEFAULT 0,
            FOREIGN KEY(user_telegram_id) REFERENCES users(telegram_id)
        );
        CREATE INDEX IF NOT EXISTS idx_deployments_user ON deployments(user_telegram_id);
        CREATE INDEX IF NOT EXISTS idx_deployments_deploy_id ON deployments(deploy_id);

        CREATE TABLE IF NOT EXISTS env_vars (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            deploy_id TEXT NOT NULL,
            key TEXT NOT NULL,
            value TEXT NOT NULL,
            UNIQUE(deploy_id, key),
            FOREIGN KEY(deploy_id) REFERENCES deployments(deploy_id)
        );

        CREATE TABLE IF NOT EXISTS activity_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            telegram_id INTEGER,
            deploy_id TEXT,
            action TEXT NOT NULL,
            detail TEXT,
            timestamp TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_activity_ts ON activity_log(timestamp);

        CREATE TABLE IF NOT EXISTS support_tickets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticket_id TEXT UNIQUE NOT NULL,
            user_telegram_id INTEGER NOT NULL,
            message TEXT NOT NULL,
            status TEXT DEFAULT 'open',
            created_at TEXT NOT NULL,
            admin_reply TEXT,
            replied_at TEXT
        );

        CREATE TABLE IF NOT EXISTS admin_actions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            admin_id INTEGER NOT NULL,
            action TEXT NOT NULL,
            target_id TEXT,
            detail TEXT,
            timestamp TEXT NOT NULL
        );
        """)
        await self._conn.commit()

    async def fetchone(self, sql: str, params: tuple = ()) -> Optional[aiosqlite.Row]:
        async with self._conn.execute(sql, params) as cursor:
            return await cursor.fetchone()

    async def fetchall(self, sql: str, params: tuple = ()) -> List[aiosqlite.Row]:
        async with self._conn.execute(sql, params) as cursor:
            return await cursor.fetchall()

    async def execute(self, sql: str, params: tuple = ()) -> int:
        async with self._conn.execute(sql, params) as cursor:
            await self._conn.commit()
            return cursor.lastrowid

    async def executemany(self, sql: str, params_list: list):
        await self._conn.executemany(sql, params_list)
        await self._conn.commit()

db = Database(DATABASE_URL)

# ============================================================
# SECTION 5: SECURITY UTILITIES
# ============================================================
class Security:
    SAFE_FILENAME_RE = re.compile(r'^[\w\-. ]+$')
    DANGEROUS_PATTERNS = [
        re.compile(p) for p in [
            r'\.\.',
            r'^/',
            r'^\\',
            r'[<>:"|?*]',
        ]
    ]

    @staticmethod
    def sanitize_filename(name: str) -> str:
        name = os.path.basename(name)
        name = re.sub(r'[^\w\-. ]', '_', name)
        name = name[:64]
        return name or "unnamed"

    @staticmethod
    def validate_path(base: Path, target: Path) -> bool:
        try:
            target.resolve().relative_to(base.resolve())
            return True
        except ValueError:
            return False

    @staticmethod
    def sanitize_bot_name(name: str) -> str:
        name = re.sub(r'[^\w\- ]', '', name)[:32].strip()
        return name or "MyBot"

    @staticmethod
    def mask_token(token: str) -> str:
        if not token or len(token) < 10:
            return "****"
        colon = token.find(':')
        if colon > 0:
            return token[:colon+1] + "****" + token[-4:]
        return token[:4] + "****" + token[-4:]

    @staticmethod
    def mask_value(value: str) -> str:
        if len(value) <= 4:
            return "****"
        return value[:2] + "*" * (len(value) - 4) + value[-2:]

    @staticmethod
    def validate_python_syntax(code: str) -> Tuple[bool, Optional[str]]:
        try:
            ast.parse(code)
            return True, None
        except SyntaxError as e:
            return False, f"Line {e.lineno}: {e.msg}"

    @staticmethod
    def generate_deploy_id() -> str:
        raw = f"{time.time()}{os.urandom(8).hex()}"
        return "BOT-" + hashlib.sha256(raw.encode()).hexdigest()[:8].upper()

    @staticmethod
    def generate_ticket_id() -> str:
        raw = f"{time.time()}{os.urandom(4).hex()}"
        return "TKT-" + hashlib.sha256(raw.encode()).hexdigest()[:6].upper()

# ============================================================
# SECTION 6: FILE MANAGER
# ============================================================
class FileManager:
    def __init__(self, base_dir: Path):
        self.base_dir = base_dir

    def deployment_path(self, deploy_id: str) -> Path:
        safe = re.sub(r'[^\w\-]', '', deploy_id)
        return self.base_dir / safe

    def log_path(self, deploy_id: str) -> Path:
        safe = re.sub(r'[^\w\-]', '', deploy_id)
        return LOGS_DIR / f"{safe}.log"

    def ensure_deployment_dir(self, deploy_id: str) -> Path:
        path = self.deployment_path(deploy_id)
        path.mkdir(parents=True, exist_ok=True)
        return path

    async def save_file(self, deploy_id: str, filename: str, content: bytes) -> Path:
        filename = Security.sanitize_filename(filename)
        deploy_dir = self.ensure_deployment_dir(deploy_id)
        file_path = deploy_dir / filename
        if not Security.validate_path(deploy_dir, file_path):
            raise ValueError("Invalid file path")
        async with aiofiles.open(file_path, 'wb') as f:
            await f.write(content)
        return file_path

    async def read_log(self, deploy_id: str, lines: int = 50) -> str:
        log_path = self.log_path(deploy_id)
        if not log_path.exists():
            return "(No logs yet)"
        async with aiofiles.open(log_path, 'r', encoding='utf-8', errors='replace') as f:
            all_lines = await f.readlines()
        return "".join(all_lines[-lines:]) or "(Log is empty)"

    async def append_log(self, deploy_id: str, text: str):
        log_path = self.log_path(deploy_id)
        async with aiofiles.open(log_path, 'a', encoding='utf-8') as f:
            await f.write(text)
        await self._trim_log(log_path)

    async def _trim_log(self, log_path: Path):
        try:
            async with aiofiles.open(log_path, 'r', encoding='utf-8', errors='replace') as f:
                lines = await f.readlines()
            if len(lines) > MAX_LOG_LINES:
                async with aiofiles.open(log_path, 'w', encoding='utf-8') as f:
                    await f.writelines(lines[-MAX_LOG_LINES:])
        except Exception:
            pass

    async def clear_log(self, deploy_id: str):
        log_path = self.log_path(deploy_id)
        async with aiofiles.open(log_path, 'w') as f:
            await f.write("")

    def get_dir_size(self, deploy_id: str) -> int:
        path = self.deployment_path(deploy_id)
        if not path.exists():
            return 0
        total = 0
        for f in path.rglob('*'):
            if f.is_file():
                try:
                    total += f.stat().st_size
                except OSError:
                    pass
        return total

    def delete_deployment_files(self, deploy_id: str):
        path = self.deployment_path(deploy_id)
        if path.exists():
            shutil.rmtree(path, ignore_errors=True)
        log = self.log_path(deploy_id)
        if log.exists():
            log.unlink(missing_ok=True)

    def backup_deployment(self, deploy_id: str) -> Optional[Path]:
        src = self.deployment_path(deploy_id)
        if not src.exists():
            return None
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        bak = src.parent / f"{src.name}_bak_{ts}"
        try:
            shutil.copytree(src, bak)
            return bak
        except Exception:
            return None

fm = FileManager(DEPLOYMENTS_DIR)

# ============================================================
# SECTION 7: PROCESS MANAGER
# ============================================================
# Tracks running processes: deploy_id -> asyncio.subprocess.Process
_processes: Dict[str, Any] = {}
_process_lock = asyncio.Lock()
_log_tasks: Dict[str, asyncio.Task] = {}

class ProcessManager:

    @staticmethod
    async def _stream_reader(deploy_id: str, stream, prefix: str = ""):
        try:
            async for line in stream:
                ts = datetime.now().strftime("%H:%M:%S")
                text = line.decode('utf-8', errors='replace').rstrip()
                formatted = f"[{ts}] {prefix}{text}\n"
                await fm.append_log(deploy_id, formatted)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.warning(f"Log stream error for {deploy_id}: {e}")

    @staticmethod
    async def start(deploy_id: str, env_vars: Dict[str, str]) -> Tuple[bool, str]:
        async with _process_lock:
            if deploy_id in _processes:
                proc = _processes[deploy_id]
                if proc.returncode is None:
                    return False, "Process already running"

            deploy_dir = fm.deployment_path(deploy_id)
            bot_py = deploy_dir / "bot.py"
            if not bot_py.exists():
                return False, "bot.py not found"

            venv_python = deploy_dir / "venv" / "bin" / "python"
            if not venv_python.exists():
                venv_python = deploy_dir / "venv" / "Scripts" / "python.exe"
            if not venv_python.exists():
                venv_python = Path(sys.executable)

            env = os.environ.copy()
            env.update(env_vars)
            env["PYTHONUNBUFFERED"] = "1"

            try:
                proc = await asyncio.create_subprocess_exec(
                    str(venv_python), str(bot_py),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    cwd=str(deploy_dir),
                    env=env,
                )
                _processes[deploy_id] = proc

                task = asyncio.create_task(
                    ProcessManager._stream_reader(deploy_id, proc.stdout)
                )
                _log_tasks[deploy_id] = task

                await db.execute(
                    "UPDATE deployments SET status='running', pid=?, updated_at=? WHERE deploy_id=?",
                    (proc.pid, _now(), deploy_id)
                )
                asyncio.create_task(ProcessManager._watch(deploy_id, proc))
                return True, f"Started with PID {proc.pid}"
            except Exception as e:
                return False, str(e)

    @staticmethod
    async def _watch(deploy_id: str, proc):
        """Watch a process and update DB when it exits."""
        try:
            await proc.wait()
        except asyncio.CancelledError:
            return
        rc = proc.returncode

        row = await db.fetchone(
            "SELECT auto_restart, restart_count, bot_name FROM deployments WHERE deploy_id=?",
            (deploy_id,)
        )
        if not row:
            return

        status = "stopped" if rc == 0 else "crashed"
        await db.execute(
            "UPDATE deployments SET status=?, pid=NULL, updated_at=? WHERE deploy_id=?",
            (status, _now(), deploy_id)
        )
        await _log_activity(None, deploy_id, f"Process {status}", f"exit_code={rc}")

        # Auto restart
        if status == "crashed" and row["auto_restart"] and row["restart_count"] < MAX_RESTART_ATTEMPTS:
            await asyncio.sleep(5)
            new_count = row["restart_count"] + 1
            await db.execute(
                "UPDATE deployments SET restart_count=?, status='restarting' WHERE deploy_id=?",
                (new_count, deploy_id)
            )
            env_rows = await db.fetchall(
                "SELECT key, value FROM env_vars WHERE deploy_id=?", (deploy_id,)
            )
            env_vars = {r["key"]: r["value"] for r in env_rows}
            ok, msg = await ProcessManager.start(deploy_id, env_vars)
            if ok:
                await db.execute(
                    "UPDATE deployments SET last_restart=? WHERE deploy_id=?",
                    (_now(), deploy_id)
                )

    @staticmethod
    async def stop(deploy_id: str) -> Tuple[bool, str]:
        async with _process_lock:
            proc = _processes.get(deploy_id)
            if not proc or proc.returncode is not None:
                await db.execute(
                    "UPDATE deployments SET status='stopped', pid=NULL, updated_at=? WHERE deploy_id=?",
                    (_now(), deploy_id)
                )
                return True, "Already stopped"
            try:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=10.0)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
                task = _log_tasks.pop(deploy_id, None)
                if task:
                    task.cancel()
                _processes.pop(deploy_id, None)
                await db.execute(
                    "UPDATE deployments SET status='stopped', pid=NULL, updated_at=? WHERE deploy_id=?",
                    (_now(), deploy_id)
                )
                return True, "Stopped"
            except Exception as e:
                return False, str(e)

    @staticmethod
    async def restart(deploy_id: str) -> Tuple[bool, str]:
        stopped, _ = await ProcessManager.stop(deploy_id)
        await asyncio.sleep(1)
        env_rows = await db.fetchall(
            "SELECT key, value FROM env_vars WHERE deploy_id=?", (deploy_id,)
        )
        env_vars = {r["key"]: r["value"] for r in env_rows}
        await db.execute(
            "UPDATE deployments SET restart_count=0 WHERE deploy_id=?", (deploy_id,)
        )
        ok, msg = await ProcessManager.start(deploy_id, env_vars)
        if ok:
            await db.execute(
                "UPDATE deployments SET last_restart=? WHERE deploy_id=?",
                (_now(), deploy_id)
            )
        return ok, msg

    @staticmethod
    def get_pid(deploy_id: str) -> Optional[int]:
        proc = _processes.get(deploy_id)
        if proc and proc.returncode is None:
            return proc.pid
        return None

    @staticmethod
    def is_running(deploy_id: str) -> bool:
        proc = _processes.get(deploy_id)
        return proc is not None and proc.returncode is None

pm = ProcessManager()

# ============================================================
# SECTION 8: MONITORING
# ============================================================
_stats_cache: Dict[str, Any] = {}
_stats_cache_ts: float = 0.0

def get_server_stats() -> Dict[str, Any]:
    global _stats_cache, _stats_cache_ts
    now = time.time()
    if now - _stats_cache_ts < STATS_CACHE_TTL and _stats_cache:
        return _stats_cache

    cpu = psutil.cpu_percent(interval=0.1)
    mem = psutil.virtual_memory()
    disk = psutil.disk_usage('/')
    boot_time = psutil.boot_time()
    uptime_secs = int(now - boot_time)
    h, rem = divmod(uptime_secs, 3600)
    m, s = divmod(rem, 60)

    _stats_cache = {
        "cpu": cpu,
        "ram_used": mem.used,
        "ram_total": mem.total,
        "ram_pct": mem.percent,
        "disk_used": disk.used,
        "disk_total": disk.total,
        "disk_pct": disk.percent,
        "uptime": f"{h}h {m}m {s}s",
        "python": platform.python_version(),
        "os": platform.system(),
    }
    _stats_cache_ts = now
    return _stats_cache

def get_process_stats(pid: int) -> Dict[str, Any]:
    try:
        p = psutil.Process(pid)
        with p.oneshot():
            cpu = p.cpu_percent(interval=0.1)
            mem = p.memory_info().rss
            create_time = p.create_time()
        uptime_secs = int(time.time() - create_time)
        h, rem = divmod(uptime_secs, 3600)
        m, _ = divmod(rem, 60)
        return {
            "cpu": cpu,
            "ram": mem,
            "uptime": f"{h}h {m}m",
            "status": "running",
        }
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return {"cpu": 0, "ram": 0, "uptime": "N/A", "status": "unknown"}

# ============================================================
# SECTION 9: DEPENDENCY INSTALLER
# ============================================================
async def install_requirements(deploy_id: str, user_tid: int) -> Tuple[bool, str]:
    deploy_dir = fm.deployment_path(deploy_id)
    req_file = deploy_dir / "requirements.txt"
    venv_dir = deploy_dir / "venv"

    output_lines = []

    async def run_cmd(cmd: List[str]) -> Tuple[int, str]:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            cwd=str(deploy_dir),
        )
        out_bytes, _ = await asyncio.wait_for(proc.communicate(), timeout=300)
        return proc.returncode, out_bytes.decode('utf-8', errors='replace')

    # Create venv
    rc, out = await run_cmd([sys.executable, "-m", "venv", str(venv_dir)])
    if rc != 0:
        return False, f"Venv creation failed:\n{out[:500]}"

    pip = venv_dir / "bin" / "pip"
    if not pip.exists():
        pip = venv_dir / "Scripts" / "pip.exe"
    if not pip.exists():
        pip = Path("pip")

    if req_file.exists():
        rc, out = await run_cmd([str(pip), "install", "-r", str(req_file), "--no-cache-dir"])
        if rc != 0:
            await fm.append_log(deploy_id, f"[INSTALL ERROR]\n{out}\n")
            return False, f"pip install failed:\n{out[:800]}"
        await fm.append_log(deploy_id, f"[INSTALL OK]\n{out}\n")

    return True, "Dependencies installed successfully"

# ============================================================
# SECTION 10: HELPER UTILITIES
# ============================================================
def _now() -> str:
    return datetime.now(timezone.utc).isoformat()

def _fmt_bytes(b: int) -> str:
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if b < 1024:
            return f"{b:.1f} {unit}"
        b /= 1024
    return f"{b:.1f} PB"

def _fmt_dt(iso: str) -> str:
    try:
        dt = datetime.fromisoformat(iso)
        return dt.strftime("%Y-%m-%d %H:%M")
    except Exception:
        return iso

def _status_emoji(status: str) -> str:
    return {
        "running": "🟢",
        "stopped": "🔴",
        "crashed": "⚠️",
        "deploying": "🔵",
        "restarting": "🔄",
        "starting": "🟡",
    }.get(status, "⚫")

async def _log_activity(tid: Optional[int], deploy_id: Optional[str], action: str, detail: str = ""):
    try:
        await db.execute(
            "INSERT INTO activity_log(telegram_id, deploy_id, action, detail, timestamp) VALUES(?,?,?,?,?)",
            (tid, deploy_id, action, detail, _now())
        )
    except Exception:
        pass

async def _ensure_user(update: Update):
    u = update.effective_user
    existing = await db.fetchone("SELECT id FROM users WHERE telegram_id=?", (u.id,))
    if not existing:
        await db.execute(
            "INSERT OR IGNORE INTO users(telegram_id, username, first_name, registered_at, last_activity, max_bots) VALUES(?,?,?,?,?,?)",
            (u.id, u.username, u.first_name, _now(), _now(), MAX_BOTS_PER_USER)
        )
    else:
        await db.execute(
            "UPDATE users SET last_activity=?, username=?, first_name=? WHERE telegram_id=?",
            (_now(), u.username, u.first_name, u.id)
        )

def is_admin(uid: int) -> bool:
    return uid in ADMIN_IDS

# ============================================================
# SECTION 11: UI KEYBOARDS & FORMATTERS
# ============================================================
def main_menu_keyboard(uid: int) -> InlineKeyboardMarkup:
    buttons = [
        [
            InlineKeyboardButton("🤖 My Bots", callback_data="mybots"),
            InlineKeyboardButton("➕ Deploy Bot", callback_data="deploy_start"),
        ],
        [
            InlineKeyboardButton("📊 Server Stats", callback_data="stats"),
            InlineKeyboardButton("👤 Account", callback_data="account"),
        ],
        [
            InlineKeyboardButton("📖 Docs", callback_data="docs"),
            InlineKeyboardButton("🆘 Support", callback_data="support"),
        ],
    ]
    if is_admin(uid):
        buttons.append([InlineKeyboardButton("👑 Admin Panel", callback_data="admin")])
    return InlineKeyboardMarkup(buttons)

def bot_detail_keyboard(deploy_id: str, status: str) -> InlineKeyboardMarkup:
    start_btn = InlineKeyboardButton("▶️ Start", callback_data=f"bot_start|{deploy_id}")
    stop_btn = InlineKeyboardButton("⏹ Stop", callback_data=f"bot_stop|{deploy_id}")
    restart_btn = InlineKeyboardButton("🔄 Restart", callback_data=f"bot_restart|{deploy_id}")
    logs_btn = InlineKeyboardButton("📜 Logs", callback_data=f"bot_logs|{deploy_id}|20")
    env_btn = InlineKeyboardButton("🔐 Env Vars", callback_data=f"bot_env|{deploy_id}")
    update_btn = InlineKeyboardButton("🔄 Update", callback_data=f"bot_update|{deploy_id}")
    stats_btn = InlineKeyboardButton("📊 Stats", callback_data=f"bot_stats|{deploy_id}")
    delete_btn = InlineKeyboardButton("🗑 Delete", callback_data=f"bot_delete_confirm|{deploy_id}")
    back_btn = InlineKeyboardButton("🏠 Dashboard", callback_data="home")

    row1 = []
    if status in ("stopped", "crashed"):
        row1.append(start_btn)
    else:
        row1.append(stop_btn)
    row1.append(restart_btn)

    return InlineKeyboardMarkup([
        row1,
        [logs_btn, env_btn],
        [update_btn, stats_btn],
        [delete_btn],
        [back_btn],
    ])

def logs_keyboard(deploy_id: str, lines: int) -> InlineKeyboardMarkup:
    options = [20, 50, 100]
    row = [
        InlineKeyboardButton(
            f"{'✅ ' if lines == n else ''}{n} lines",
            callback_data=f"bot_logs|{deploy_id}|{n}"
        )
        for n in options
    ]
    return InlineKeyboardMarkup([
        row,
        [
            InlineKeyboardButton("🔄 Refresh", callback_data=f"bot_logs|{deploy_id}|{lines}"),
            InlineKeyboardButton("🗑 Clear", callback_data=f"bot_logs_clear|{deploy_id}"),
        ],
        [InlineKeyboardButton("◀️ Back", callback_data=f"bot_detail|{deploy_id}")],
    ])

def env_keyboard(deploy_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("➕ Add", callback_data=f"env_add|{deploy_id}"),
            InlineKeyboardButton("✏️ Edit", callback_data=f"env_edit_list|{deploy_id}"),
        ],
        [
            InlineKeyboardButton("🗑 Delete", callback_data=f"env_del_list|{deploy_id}"),
            InlineKeyboardButton("👁 Toggle Mask", callback_data=f"env_toggle|{deploy_id}"),
        ],
        [InlineKeyboardButton("◀️ Back", callback_data=f"bot_detail|{deploy_id}")],
    ])

def admin_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("👥 Users", callback_data="admin_users"),
            InlineKeyboardButton("🤖 Deployments", callback_data="admin_deployments"),
        ],
        [
            InlineKeyboardButton("📢 Broadcast", callback_data="admin_broadcast"),
            InlineKeyboardButton("📊 Server", callback_data="admin_server"),
        ],
        [
            InlineKeyboardButton("📋 Activity", callback_data="admin_activity"),
            InlineKeyboardButton("🎫 Tickets", callback_data="admin_tickets"),
        ],
        [InlineKeyboardButton("🏠 Home", callback_data="home")],
    ])

def back_home() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Dashboard", callback_data="home")]])

def cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="home")]])

async def _dashboard_text(uid: int) -> str:
    user = await db.fetchone("SELECT * FROM users WHERE telegram_id=?", (uid,))
    if not user:
        return "User not found."
    rows = await db.fetchall("SELECT status FROM deployments WHERE user_telegram_id=?", (uid,))
    total = len(rows)
    running = sum(1 for r in rows if r["status"] == "running")
    stopped = total - running

    stats = get_server_stats()
    storage = sum(fm.get_dir_size(r["deploy_id"]) for r in await db.fetchall(
        "SELECT deploy_id FROM deployments WHERE user_telegram_id=?", (uid,)))

    name = user["first_name"] or "User"
    return (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   ☁️  <b>CLOUD BOT HOSTING</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"👋 Welcome, <b>{name}</b>\n\n"
        f"🤖 Your Bots: <b>{total}</b>\n"
        f"🟢 Running: <b>{running}</b>\n"
        f"🔴 Stopped: <b>{stopped}</b>\n\n"
        f"💾 Storage: <b>{_fmt_bytes(storage)}</b>\n"
        f"⚡ CPU: <b>{stats['cpu']}%</b>\n"
        f"🧠 RAM: <b>{_fmt_bytes(stats['ram_used'])}</b>\n\n"
        "Choose an option:"
    )

# ============================================================
# SECTION 12: COMMAND HANDLERS
# ============================================================
async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    uid = update.effective_user.id
    text = await _dashboard_text(uid)
    kb = main_menu_keyboard(uid)
    if update.message:
        await update.message.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    else:
        await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   📖 <b>HELP & COMMANDS</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "/start — Open main dashboard\n"
        "/panel — Open main dashboard\n"
        "/mybots — List your deployments\n"
        "/deploy — Deploy a new bot\n"
        "/account — View your account\n"
        "/stats — View server stats\n"
        "/help — Show this help\n\n"
        "💡 Use the buttons to navigate the panel."
    )
    await update.message.reply_text(text, reply_markup=back_home(), parse_mode=ParseMode.HTML)

async def cmd_panel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    uid = update.effective_user.id
    text = await _dashboard_text(uid)
    await update.message.reply_text(text, reply_markup=main_menu_keyboard(uid), parse_mode=ParseMode.HTML)

async def cmd_mybots(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    uid = update.effective_user.id
    await show_mybots(update, ctx, uid, edit=False)

async def cmd_account(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    uid = update.effective_user.id
    await show_account(update, ctx, uid, edit=False)

async def cmd_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    await show_server_stats(update, ctx, edit=False)

# ============================================================
# SECTION 13: SHOW PAGES
# ============================================================
async def show_mybots(update: Update, ctx: ContextTypes.DEFAULT_TYPE, uid: int, edit=True, page=0):
    rows = await db.fetchall(
        "SELECT * FROM deployments WHERE user_telegram_id=? ORDER BY created_at DESC",
        (uid,)
    )
    if not rows:
        text = (
            "🤖 <b>My Bots</b>\n\n"
            "You have no deployments yet.\n\n"
            "Press ➕ Deploy Bot to get started."
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ Deploy Bot", callback_data="deploy_start")],
            [InlineKeyboardButton("🏠 Dashboard", callback_data="home")],
        ])
    else:
        per_page = 5
        pages = math.ceil(len(rows) / per_page)
        page = max(0, min(page, pages - 1))
        slice_ = rows[page*per_page:(page+1)*per_page]

        lines = ["🤖 <b>My Bots</b>\n"]
        buttons = []
        for r in slice_:
            em = _status_emoji(r["status"])
            lines.append(f"{em} <b>{r['bot_name']}</b>  <code>#{r['deploy_id']}</code>")
            buttons.append([InlineKeyboardButton(
                f"{em} {r['bot_name']}", callback_data=f"bot_detail|{r['deploy_id']}"
            )])

        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("◀️", callback_data=f"mybots_page|{page-1}"))
        if page < pages - 1:
            nav.append(InlineKeyboardButton("▶️", callback_data=f"mybots_page|{page+1}"))
        if nav:
            buttons.append(nav)

        buttons.append([
            InlineKeyboardButton("➕ Deploy Bot", callback_data="deploy_start"),
            InlineKeyboardButton("🏠 Home", callback_data="home"),
        ])
        text = "\n".join(lines)
        kb = InlineKeyboardMarkup(buttons)

    if edit and update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    else:
        await (update.message or update.callback_query.message).reply_text(
            text, reply_markup=kb, parse_mode=ParseMode.HTML
        )

async def show_bot_detail(update: Update, ctx: ContextTypes.DEFAULT_TYPE, deploy_id: str):
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?",
        (deploy_id, uid)
    )
    if not row:
        if is_admin(uid):
            row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))
    if not row:
        await update.callback_query.answer("Deployment not found", show_alert=True)
        return

    # Sync running status
    if pm.is_running(deploy_id) and row["status"] != "running":
        await db.execute("UPDATE deployments SET status='running' WHERE deploy_id=?", (deploy_id,))
        row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))
    elif not pm.is_running(deploy_id) and row["status"] == "running":
        await db.execute("UPDATE deployments SET status='stopped' WHERE deploy_id=?", (deploy_id,))
        row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))

    pid = row["pid"]
    proc_stats = {}
    if pid and row["status"] == "running":
        proc_stats = get_process_stats(pid)

    storage = fm.get_dir_size(deploy_id)
    em = _status_emoji(row["status"])
    text = (
        f"╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        f"  🤖 <b>{row['bot_name']}</b>\n"
        f"╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"🆔 ID: <code>{row['deploy_id']}</code>\n"
        f"📌 Status: {em} <b>{row['status'].upper()}</b>\n"
        f"🔢 Version: <b>v{row['version']}</b>\n"
        f"📅 Created: <b>{_fmt_dt(row['created_at'])}</b>\n"
        f"♻️ Restarts: <b>{row['restart_count']}</b>\n"
    )
    if pid:
        text += f"🔧 PID: <code>{pid}</code>\n"
    if proc_stats:
        text += (
            f"\n📊 <b>Resource Usage</b>\n"
            f"⚡ CPU: <b>{proc_stats.get('cpu', 0):.1f}%</b>\n"
            f"🧠 RAM: <b>{_fmt_bytes(proc_stats.get('ram', 0))}</b>\n"
            f"⏱ Uptime: <b>{proc_stats.get('uptime', 'N/A')}</b>\n"
        )
    text += f"\n💾 Storage: <b>{_fmt_bytes(storage)}</b>\n"

    kb = bot_detail_keyboard(deploy_id, row["status"])
    await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def show_server_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE, edit=True):
    stats = get_server_stats()
    running_bots = await db.fetchall("SELECT deploy_id FROM deployments WHERE status='running'")
    total_bots = await db.fetchall("SELECT id FROM deployments")

    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   🖥 <b>SERVER STATUS</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"⚡ CPU: <b>{stats['cpu']:.1f}%</b>\n"
        f"🧠 RAM: <b>{stats['ram_pct']:.1f}%</b>  ({_fmt_bytes(stats['ram_used'])} / {_fmt_bytes(stats['ram_total'])})\n"
        f"💾 Disk: <b>{stats['disk_pct']:.1f}%</b>  ({_fmt_bytes(stats['disk_used'])} / {_fmt_bytes(stats['disk_total'])})\n"
        f"🐍 Python: <b>{stats['python']}</b>\n"
        f"🖥 OS: <b>{stats['os']}</b>\n"
        f"⏱ Uptime: <b>{stats['uptime']}</b>\n\n"
        f"🤖 Total Bots: <b>{len(total_bots)}</b>\n"
        f"🟢 Running: <b>{len(running_bots)}</b>\n"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh", callback_data="stats")],
        [InlineKeyboardButton("🏠 Dashboard", callback_data="home")],
    ])
    if edit and update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    else:
        msg = update.message or update.callback_query.message
        await msg.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def show_account(update: Update, ctx: ContextTypes.DEFAULT_TYPE, uid: int, edit=True):
    user = await db.fetchone("SELECT * FROM users WHERE telegram_id=?", (uid,))
    if not user:
        return
    bots = await db.fetchall("SELECT status FROM deployments WHERE user_telegram_id=?", (uid,))
    total = len(bots)
    running = sum(1 for b in bots if b["status"] == "running")
    storage = sum(
        fm.get_dir_size(r["deploy_id"]) for r in await db.fetchall(
            "SELECT deploy_id FROM deployments WHERE user_telegram_id=?", (uid,)
        )
    )
    plan_map = {"free": "🆓 Free", "pro": "⚡ Pro", "premium": "💎 Premium"}
    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   👤 <b>MY ACCOUNT</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"👤 Name: <b>{user['first_name']}</b>\n"
        f"🆔 Telegram ID: <code>{uid}</code>\n"
        f"📅 Registered: <b>{_fmt_dt(user['registered_at'])}</b>\n"
        f"⭐ Plan: <b>{plan_map.get(user['plan'], user['plan'])}</b>\n"
        f"🔒 Status: <b>{user['status'].upper()}</b>\n\n"
        f"🤖 Bots: <b>{total} / {user['max_bots']}</b>\n"
        f"🟢 Running: <b>{running}</b>\n"
        f"💾 Storage: <b>{_fmt_bytes(storage)} / {_fmt_bytes(user['storage_limit'])}</b>\n"
    )
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Dashboard", callback_data="home")]])
    if edit and update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    else:
        msg = update.message or update.callback_query.message
        await msg.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def show_docs(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   📖 <b>DOCUMENTATION</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "<b>🚀 How to Deploy a Bot</b>\n"
        "1. Press ➕ Deploy Bot\n"
        "2. Upload your <code>bot.py</code>\n"
        "3. Upload <code>requirements.txt</code>\n"
        "4. Add environment variables (e.g. BOT_TOKEN)\n"
        "5. Press Deploy — your bot starts automatically!\n\n"
        "<b>📦 requirements.txt Format</b>\n"
        "<code>python-telegram-bot==20.7\n"
        "aiohttp==3.9.3\n"
        "requests</code>\n\n"
        "<b>🔐 Environment Variables</b>\n"
        "Add your secrets (BOT_TOKEN, API keys, etc.) via\n"
        "the 🔐 Env Vars button in your bot's detail panel.\n"
        "They are never shown in logs.\n\n"
        "<b>📜 Logs</b>\n"
        "View real-time stdout/stderr via the 📜 Logs button.\n"
        "Choose 20 / 50 / 100 lines, refresh, or clear.\n\n"
        "<b>🔄 Updating a Bot</b>\n"
        "Go to your bot → 🔄 Update → upload new bot.py.\n"
        "Previous files are backed up automatically.\n\n"
        "<b>⚠️ Common Errors</b>\n"
        "• <code>ModuleNotFoundError</code> — check requirements.txt\n"
        "• <code>SyntaxError</code> — fix your bot.py code\n"
        "• <code>Invalid token</code> — check your BOT_TOKEN env var\n"
    )
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Dashboard", callback_data="home")]])
    await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def show_logs(update: Update, ctx: ContextTypes.DEFAULT_TYPE, deploy_id: str, lines: int):
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row and is_admin(uid):
        row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return

    log_content = await fm.read_log(deploy_id, lines)
    # Truncate for Telegram message limit
    if len(log_content) > 3500:
        log_content = "...(truncated)\n" + log_content[-3400:]

    em = _status_emoji(row["status"])
    text = (
        f"📜 <b>LOGS — {row['bot_name']}</b>\n"
        f"Status: {em} {row['status'].upper()}\n"
        f"Lines: last {lines}\n\n"
        f"<pre>{log_content}</pre>"
    )
    kb = logs_keyboard(deploy_id, lines)
    try:
        await update.callback_query.edit_message_text(
            text, reply_markup=kb, parse_mode=ParseMode.HTML
        )
    except TelegramError:
        # Message unchanged
        pass

async def show_env_vars(update: Update, ctx: ContextTypes.DEFAULT_TYPE, deploy_id: str, show_values=False):
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return

    env_rows = await db.fetchall("SELECT key, value FROM env_vars WHERE deploy_id=?", (deploy_id,))
    lines = [f"🔐 <b>Environment Variables</b>\n<code>{row['bot_name']}</code>\n"]

    if env_rows:
        for r in env_rows:
            val = r["value"] if show_values else Security.mask_value(r["value"])
            lines.append(f"• <code>{r['key']}</code> = <code>{val}</code>")
    else:
        lines.append("(No environment variables set)")

    text = "\n".join(lines)
    ctx.user_data["env_show_values"] = show_values
    ctx.user_data["env_deploy_id"] = deploy_id
    kb = env_keyboard(deploy_id)
    await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

# ============================================================
# SECTION 14: DEPLOYMENT CONVERSATION
# ============================================================
async def deploy_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    uid = update.effective_user.id
    user = await db.fetchone("SELECT * FROM users WHERE telegram_id=?", (uid,))

    if user["status"] != "active":
        await update.callback_query.answer("Your account is banned.", show_alert=True)
        return

    count = await db.fetchone(
        "SELECT COUNT(*) as c FROM deployments WHERE user_telegram_id=?", (uid,)
    )
    if count and count["c"] >= user["max_bots"]:
        await update.callback_query.answer(
            f"You've reached your bot limit ({user['max_bots']}). Upgrade your plan.", show_alert=True
        )
        return

    # Generate deploy_id early
    deploy_id = Security.generate_deploy_id()
    ctx.user_data["deploy_id"] = deploy_id
    ctx.user_data["deploy_uid"] = uid
    ctx.user_data["deploy_env"] = {}

    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   📦 <b>DEPLOYMENT WIZARD</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "📍 Step <b>1 / 4</b>\n\n"
        "Send your <code>bot.py</code> file.\n\n"
        "📌 Requirements:\n"
        "• Must be named <code>bot.py</code>\n"
        f"• Max size: {_fmt_bytes(MAX_FILE_SIZE)}\n"
        "• Must be valid Python"
    )
    await update.callback_query.edit_message_text(
        text, reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_BOTPY

async def deploy_recv_botpy(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    doc: Document = update.message.document
    if not doc:
        await update.message.reply_text("❌ Please send a file.", reply_markup=cancel_keyboard())
        return DEPLOY_WAIT_BOTPY

    if doc.file_size > MAX_FILE_SIZE:
        await update.message.reply_text(
            f"❌ File too large. Max: {_fmt_bytes(MAX_FILE_SIZE)}", reply_markup=cancel_keyboard()
        )
        return DEPLOY_WAIT_BOTPY

    if not doc.file_name.endswith(".py"):
        await update.message.reply_text("❌ Must be a .py file.", reply_markup=cancel_keyboard())
        return DEPLOY_WAIT_BOTPY

    msg = await update.message.reply_text("⏳ Downloading and validating...")
    tg_file = await doc.get_file()
    data = await tg_file.download_as_bytearray()
    code = bytes(data).decode('utf-8', errors='replace')

    valid, err = Security.validate_python_syntax(code)
    if not valid:
        await msg.edit_text(
            f"❌ <b>Python Syntax Error</b>\n\n<code>{err}</code>\n\nFix the code and upload again.",
            reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
        )
        return DEPLOY_WAIT_BOTPY

    ctx.user_data["deploy_botpy"] = bytes(data)
    ctx.user_data["deploy_botpy_name"] = doc.file_name

    await msg.edit_text(
        "✅ <b>bot.py received!</b>\n\n"
        "📍 Step <b>2 / 4</b>\n\n"
        "Now send your <code>requirements.txt</code> file.\n\n"
        "Or press Skip if you have no dependencies.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("⏭ Skip", callback_data="deploy_skip_reqs")],
            [InlineKeyboardButton("❌ Cancel", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_REQS

async def deploy_skip_reqs(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    ctx.user_data["deploy_reqs"] = b""
    await update.callback_query.edit_message_text(
        "📍 Step <b>3 / 4</b>\n\n"
        "🔐 <b>Environment Variables</b>\n\n"
        "Add your environment variables now (e.g. BOT_TOKEN).\n"
        "Or press Skip to configure later.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ Add Variable", callback_data="deploy_add_env")],
            [InlineKeyboardButton("⏭ Skip", callback_data="deploy_review")],
            [InlineKeyboardButton("❌ Cancel", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_ENV_KEY

async def deploy_recv_reqs(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    doc: Document = update.message.document
    if not doc:
        await update.message.reply_text("❌ Please send a file.", reply_markup=cancel_keyboard())
        return DEPLOY_WAIT_REQS

    if doc.file_size > MAX_FILE_SIZE:
        await update.message.reply_text(f"❌ Too large.", reply_markup=cancel_keyboard())
        return DEPLOY_WAIT_REQS

    tg_file = await doc.get_file()
    data = await tg_file.download_as_bytearray()
    ctx.user_data["deploy_reqs"] = bytes(data)

    await update.message.reply_text(
        "✅ <b>requirements.txt received!</b>\n\n"
        "📍 Step <b>3 / 4</b>\n\n"
        "🔐 <b>Environment Variables</b>\n\n"
        "Add your environment variables now (e.g. BOT_TOKEN).\n"
        "Or press Skip.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ Add Variable", callback_data="deploy_add_env")],
            [InlineKeyboardButton("⏭ Skip", callback_data="deploy_review")],
            [InlineKeyboardButton("❌ Cancel", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_ENV_KEY

async def deploy_add_env_prompt(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.callback_query.edit_message_text(
        "🔐 Send the environment variable <b>KEY</b>:\n\nExample: <code>BOT_TOKEN</code>",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_ENV_KEY

async def deploy_recv_env_key(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    key = update.message.text.strip()
    if not re.match(r'^\w+$', key):
        await update.message.reply_text("❌ Invalid key. Use letters, numbers, underscores only.")
        return DEPLOY_WAIT_ENV_KEY
    ctx.user_data["deploy_env_key"] = key
    await update.message.reply_text(
        f"🔐 Now send the <b>value</b> for:\n<code>{key}</code>",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_ENV_VAL

async def deploy_recv_env_val(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    val = update.message.text.strip()
    key = ctx.user_data.get("deploy_env_key", "")
    envs: dict = ctx.user_data.setdefault("deploy_env", {})
    envs[key] = val

    env_list = "\n".join(f"• <code>{k}</code> = <code>{Security.mask_value(v)}</code>" for k, v in envs.items())
    await update.message.reply_text(
        f"✅ <code>{key}</code> added!\n\n"
        f"Current variables:\n{env_list}\n\n"
        "Add more or continue.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ Add Another", callback_data="deploy_add_env")],
            [InlineKeyboardButton("▶️ Continue", callback_data="deploy_review")],
            [InlineKeyboardButton("❌ Cancel", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )
    return DEPLOY_WAIT_ENV_KEY

async def deploy_review(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    envs: dict = ctx.user_data.get("deploy_env", {})
    has_reqs = bool(ctx.user_data.get("deploy_reqs"))
    env_count = len(envs)

    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   🔍 <b>REVIEW DEPLOYMENT</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "📍 Step <b>4 / 4</b>\n\n"
        f"✅ <code>bot.py</code> — uploaded\n"
        f"{'✅' if has_reqs else '⬜'} <code>requirements.txt</code> — {'uploaded' if has_reqs else 'skipped'}\n"
        f"🔐 Env vars: <b>{env_count}</b> configured\n\n"
        "Press <b>🚀 Deploy</b> to launch your bot!"
    )
    if update.callback_query:
        await update.callback_query.edit_message_text(
            text,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🚀 Deploy", callback_data="deploy_execute")],
                [InlineKeyboardButton("❌ Cancel", callback_data="home")],
            ]),
            parse_mode=ParseMode.HTML
        )
    else:
        await update.message.reply_text(
            text,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🚀 Deploy", callback_data="deploy_execute")],
                [InlineKeyboardButton("❌ Cancel", callback_data="home")],
            ]),
            parse_mode=ParseMode.HTML
        )
    return DEPLOY_CONFIRM

async def deploy_execute(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    deploy_id = ctx.user_data.get("deploy_id")
    botpy = ctx.user_data.get("deploy_botpy", b"")
    reqs = ctx.user_data.get("deploy_reqs", b"")
    envs: dict = ctx.user_data.get("deploy_env", {})

    if not deploy_id or not botpy:
        await update.callback_query.answer("Session expired. Start again.", show_alert=True)
        return ConversationHandler.END

    msg = await update.callback_query.edit_message_text(
        "🔵 <b>DEPLOYING...</b>\n\n⏳ Creating deployment directory...",
        parse_mode=ParseMode.HTML
    )

    try:
        # Save files
        await fm.save_file(deploy_id, "bot.py", botpy)
        if reqs:
            await fm.save_file(deploy_id, "requirements.txt", reqs)

        # Determine bot name from file or default
        bot_name = f"Bot_{deploy_id[-6:]}"
        try:
            code = botpy.decode('utf-8', errors='replace')
            m = re.search(r"application\.bot_data\[.name.\]\s*=\s*['\"](.+?)['\"]", code)
            if not m:
                m = re.search(r"#\s*BOT_NAME:\s*(.+)", code)
            if m:
                bot_name = Security.sanitize_bot_name(m.group(1))
        except Exception:
            pass

        # Register in DB
        await db.execute(
            "INSERT INTO deployments(deploy_id, user_telegram_id, bot_name, status, created_at, updated_at) VALUES(?,?,?,?,?,?)",
            (deploy_id, uid, bot_name, "deploying", _now(), _now())
        )

        # Save env vars
        for k, v in envs.items():
            await db.execute(
                "INSERT OR REPLACE INTO env_vars(deploy_id, key, value) VALUES(?,?,?)",
                (deploy_id, k, v)
            )

        await msg.edit_text(
            "🔵 <b>DEPLOYING...</b>\n\n"
            "✅ Files saved\n"
            "⏳ Installing dependencies...",
            parse_mode=ParseMode.HTML
        )

        if reqs:
            ok, install_msg = await install_requirements(deploy_id, uid)
            if not ok:
                await db.execute(
                    "UPDATE deployments SET status='stopped' WHERE deploy_id=?", (deploy_id,)
                )
                await msg.edit_text(
                    f"❌ <b>Dependency Installation Failed</b>\n\n"
                    f"<code>{install_msg[:600]}</code>",
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton("📜 View Logs", callback_data=f"bot_logs|{deploy_id}|50")],
                        [InlineKeyboardButton("🗑 Delete", callback_data=f"bot_delete_confirm|{deploy_id}")],
                        [InlineKeyboardButton("🏠 Home", callback_data="home")],
                    ]),
                    parse_mode=ParseMode.HTML
                )
                return ConversationHandler.END

        await msg.edit_text(
            "🔵 <b>DEPLOYING...</b>\n\n"
            "✅ Files saved\n"
            "✅ Dependencies installed\n"
            "⏳ Starting bot process...",
            parse_mode=ParseMode.HTML
        )

        ok, start_msg = await pm.start(deploy_id, envs)

        if ok:
            await _log_activity(uid, deploy_id, "Bot deployed & started")
            await msg.edit_text(
                f"🟢 <b>DEPLOYED SUCCESSFULLY!</b>\n\n"
                f"🤖 Bot: <b>{bot_name}</b>\n"
                f"🆔 ID: <code>{deploy_id}</code>\n"
                f"📦 Version: v1\n"
                f"✅ {start_msg}",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🤖 Manage Bot", callback_data=f"bot_detail|{deploy_id}")],
                    [InlineKeyboardButton("📜 View Logs", callback_data=f"bot_logs|{deploy_id}|20")],
                    [InlineKeyboardButton("🏠 Dashboard", callback_data="home")],
                ]),
                parse_mode=ParseMode.HTML
            )
        else:
            await db.execute(
                "UPDATE deployments SET status='crashed' WHERE deploy_id=?", (deploy_id,)
            )
            await msg.edit_text(
                f"⚠️ <b>Bot Deployed But Failed to Start</b>\n\n"
                f"Reason: <code>{start_msg}</code>\n\n"
                f"Check logs for details.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("📜 Logs", callback_data=f"bot_logs|{deploy_id}|50")],
                    [InlineKeyboardButton("🤖 Manage", callback_data=f"bot_detail|{deploy_id}")],
                    [InlineKeyboardButton("🏠 Home", callback_data="home")],
                ]),
                parse_mode=ParseMode.HTML
            )

    except Exception as e:
        logger.exception(f"Deploy error: {e}")
        await msg.edit_text(
            f"❌ <b>Deployment Error</b>\n\n<code>{str(e)[:300]}</code>",
            reply_markup=back_home(), parse_mode=ParseMode.HTML
        )

    ctx.user_data.clear()
    return ConversationHandler.END

# ============================================================
# SECTION 15: UPDATE / REDEPLOY CONVERSATION
# ============================================================
async def update_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = update.callback_query.data.split("|", 1)[1]
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return ConversationHandler.END

    ctx.user_data["update_deploy_id"] = deploy_id
    ctx.user_data["update_uid"] = uid

    await update.callback_query.edit_message_text(
        f"🔄 <b>Update Bot: {row['bot_name']}</b>\n\n"
        "Send the new <code>bot.py</code> file.\n"
        "Your current files will be backed up.",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return UPDATE_WAIT_BOTPY

async def update_recv_botpy(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    doc: Document = update.message.document
    if not doc or not doc.file_name.endswith(".py"):
        await update.message.reply_text("❌ Send a .py file.", reply_markup=cancel_keyboard())
        return UPDATE_WAIT_BOTPY

    if doc.file_size > MAX_FILE_SIZE:
        await update.message.reply_text("❌ File too large.", reply_markup=cancel_keyboard())
        return UPDATE_WAIT_BOTPY

    tg_file = await doc.get_file()
    data = await tg_file.download_as_bytearray()
    code = bytes(data).decode('utf-8', errors='replace')
    valid, err = Security.validate_python_syntax(code)
    if not valid:
        await update.message.reply_text(
            f"❌ Syntax Error: <code>{err}</code>",
            reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
        )
        return UPDATE_WAIT_BOTPY

    ctx.user_data["update_botpy"] = bytes(data)
    await update.message.reply_text(
        "✅ New <code>bot.py</code> received.\n\n"
        "Send new <code>requirements.txt</code> or skip.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("⏭ Skip", callback_data="update_skip_reqs")],
            [InlineKeyboardButton("❌ Cancel", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )
    return UPDATE_WAIT_REQS

async def update_skip_reqs(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    ctx.user_data["update_reqs"] = None
    await _do_update(update, ctx)
    return ConversationHandler.END

async def update_recv_reqs(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    doc = update.message.document
    if doc:
        tg_file = await doc.get_file()
        data = await tg_file.download_as_bytearray()
        ctx.user_data["update_reqs"] = bytes(data)
    else:
        ctx.user_data["update_reqs"] = None
    await _do_update(update, ctx)
    return ConversationHandler.END

async def _do_update(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = ctx.user_data.get("update_deploy_id")
    botpy = ctx.user_data.get("update_botpy")
    reqs = ctx.user_data.get("update_reqs")
    uid = update.effective_user.id

    msg_target = update.message or update.callback_query.message
    msg = await msg_target.reply_text("⏳ Backing up current version...")

    # Backup
    fm.backup_deployment(deploy_id)

    # Stop
    await pm.stop(deploy_id)

    # Save new files
    await fm.save_file(deploy_id, "bot.py", botpy)
    if reqs is not None:
        await fm.save_file(deploy_id, "requirements.txt", reqs)

    await msg.edit_text("⏳ Installing dependencies (if changed)...")

    deploy_dir = fm.deployment_path(deploy_id)
    req_file = deploy_dir / "requirements.txt"
    if reqs is not None and req_file.exists():
        ok, install_msg = await install_requirements(deploy_id, uid)
        if not ok:
            await msg.edit_text(
                f"❌ Dependency install failed:\n<code>{install_msg[:600]}</code>",
                reply_markup=back_home(), parse_mode=ParseMode.HTML
            )
            return

    # Increment version
    await db.execute(
        "UPDATE deployments SET version=version+1, updated_at=? WHERE deploy_id=?",
        (_now(), deploy_id)
    )

    # Restart
    env_rows = await db.fetchall("SELECT key, value FROM env_vars WHERE deploy_id=?", (deploy_id,))
    envs = {r["key"]: r["value"] for r in env_rows}
    ok, start_msg = await pm.start(deploy_id, envs)

    row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))
    status = "running" if ok else "stopped"
    await msg.edit_text(
        f"{'🟢' if ok else '⚠️'} <b>Update {'Successful' if ok else 'Partial'}</b>\n\n"
        f"🤖 {row['bot_name']} — v{row['version']}\n"
        f"Status: {start_msg}",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🤖 Manage Bot", callback_data=f"bot_detail|{deploy_id}")],
            [InlineKeyboardButton("🏠 Home", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )
    await _log_activity(uid, deploy_id, "Bot updated")
    ctx.user_data.clear()

# ============================================================
# SECTION 16: ENVIRONMENT VARIABLES MANAGEMENT
# ============================================================
async def env_add_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = update.callback_query.data.split("|", 1)[1]
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return ConversationHandler.END

    ctx.user_data["env_mgmt_deploy_id"] = deploy_id
    await update.callback_query.edit_message_text(
        "🔐 Send the environment variable <b>KEY</b>:\n\nExample: <code>BOT_TOKEN</code>",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return ADD_ENV_KEY

async def env_recv_key(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    key = update.message.text.strip()
    if not re.match(r'^\w+$', key):
        await update.message.reply_text("❌ Invalid key.", reply_markup=cancel_keyboard())
        return ADD_ENV_KEY
    ctx.user_data["env_mgmt_key"] = key
    await update.message.reply_text(
        f"Value for <code>{key}</code>:", reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return ADD_ENV_VAL

async def env_recv_val(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    val = update.message.text.strip()
    key = ctx.user_data.get("env_mgmt_key")
    deploy_id = ctx.user_data.get("env_mgmt_deploy_id")

    await db.execute(
        "INSERT OR REPLACE INTO env_vars(deploy_id, key, value) VALUES(?,?,?)",
        (deploy_id, key, val)
    )
    await update.message.reply_text(
        f"✅ <code>{key}</code> saved!\n\n"
        "⚠️ Restart your bot for changes to take effect.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🔐 Back to Env Vars", callback_data=f"bot_env|{deploy_id}")],
            [InlineKeyboardButton("🔄 Restart Now", callback_data=f"bot_restart|{deploy_id}")],
        ]),
        parse_mode=ParseMode.HTML
    )
    ctx.user_data.clear()
    return ConversationHandler.END

async def env_del_list(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = update.callback_query.data.split("|", 1)[1]
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return

    env_rows = await db.fetchall("SELECT key FROM env_vars WHERE deploy_id=?", (deploy_id,))
    if not env_rows:
        await update.callback_query.answer("No variables to delete.", show_alert=True)
        return

    buttons = [[InlineKeyboardButton(f"🗑 {r['key']}", callback_data=f"env_del_exec|{deploy_id}|{r['key']}")] for r in env_rows]
    buttons.append([InlineKeyboardButton("◀️ Back", callback_data=f"bot_env|{deploy_id}")])
    await update.callback_query.edit_message_text(
        "🗑 Select variable to delete:",
        reply_markup=InlineKeyboardMarkup(buttons), parse_mode=ParseMode.HTML
    )

async def env_del_exec(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    parts = update.callback_query.data.split("|")
    deploy_id, key = parts[1], parts[2]
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT id FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return
    await db.execute("DELETE FROM env_vars WHERE deploy_id=? AND key=?", (deploy_id, key))
    await update.callback_query.answer(f"✅ {key} deleted")
    await show_env_vars(update, ctx, deploy_id)

async def env_edit_list(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = update.callback_query.data.split("|", 1)[1]
    uid = update.effective_user.id
    env_rows = await db.fetchall("SELECT key FROM env_vars WHERE deploy_id=?", (deploy_id,))
    if not env_rows:
        await update.callback_query.answer("No variables to edit.", show_alert=True)
        return
    buttons = [
        [InlineKeyboardButton(f"✏️ {r['key']}", callback_data=f"env_edit_exec|{deploy_id}|{r['key']}")]
        for r in env_rows
    ]
    buttons.append([InlineKeyboardButton("◀️ Back", callback_data=f"bot_env|{deploy_id}")])
    await update.callback_query.edit_message_text(
        "✏️ Select variable to edit:",
        reply_markup=InlineKeyboardMarkup(buttons)
    )

async def env_edit_exec_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    parts = update.callback_query.data.split("|")
    deploy_id, key = parts[1], parts[2]
    ctx.user_data["env_mgmt_deploy_id"] = deploy_id
    ctx.user_data["env_mgmt_key"] = key
    await update.callback_query.edit_message_text(
        f"✏️ Send new value for <code>{key}</code>:",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return EDIT_ENV_VAL

async def env_edit_recv_val(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    val = update.message.text.strip()
    key = ctx.user_data.get("env_mgmt_key")
    deploy_id = ctx.user_data.get("env_mgmt_deploy_id")
    await db.execute(
        "INSERT OR REPLACE INTO env_vars(deploy_id, key, value) VALUES(?,?,?)",
        (deploy_id, key, val)
    )
    await update.message.reply_text(
        f"✅ <code>{key}</code> updated!",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🔐 Back to Env Vars", callback_data=f"bot_env|{deploy_id}")],
        ]),
        parse_mode=ParseMode.HTML
    )
    ctx.user_data.clear()
    return ConversationHandler.END

# ============================================================
# SECTION 17: DELETE DEPLOYMENT
# ============================================================
async def bot_delete_confirm(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = update.callback_query.data.split("|", 1)[1]
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row and is_admin(uid):
        row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))
    if not row:
        await update.callback_query.answer("Not found", show_alert=True)
        return

    await update.callback_query.edit_message_text(
        f"⚠️ <b>Delete Deployment?</b>\n\n"
        f"🤖 Bot: <b>{row['bot_name']}</b>\n"
        f"🆔 ID: <code>{deploy_id}</code>\n\n"
        f"This will permanently remove:\n"
        f"• Source files\n• Virtual environment\n• Logs\n"
        f"• Environment variables\n• Database record\n\n"
        f"<b>This cannot be undone!</b>",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton("❌ Cancel", callback_data=f"bot_detail|{deploy_id}"),
                InlineKeyboardButton("🗑 Delete", callback_data=f"bot_delete_exec|{deploy_id}"),
            ]
        ]),
        parse_mode=ParseMode.HTML
    )

async def bot_delete_exec(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    deploy_id = update.callback_query.data.split("|", 1)[1]
    uid = update.effective_user.id
    row = await db.fetchone(
        "SELECT * FROM deployments WHERE deploy_id=? AND (user_telegram_id=? OR ?)",
        (deploy_id, uid, 1 if is_admin(uid) else 0)
    )
    if not row:
        row = await db.fetchone(
            "SELECT * FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
        )
    if not row:
        await update.callback_query.answer("Not authorized", show_alert=True)
        return

    await pm.stop(deploy_id)
    fm.delete_deployment_files(deploy_id)
    await db.execute("DELETE FROM env_vars WHERE deploy_id=?", (deploy_id,))
    await db.execute("DELETE FROM deployments WHERE deploy_id=?", (deploy_id,))
    await _log_activity(uid, deploy_id, "Bot deleted")

    await update.callback_query.edit_message_text(
        f"🗑 <b>Deployment Deleted</b>\n\n"
        f"🤖 {row['bot_name']} has been permanently removed.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🤖 My Bots", callback_data="mybots")],
            [InlineKeyboardButton("🏠 Dashboard", callback_data="home")],
        ]),
        parse_mode=ParseMode.HTML
    )

# ============================================================
# SECTION 18: SUPPORT SYSTEM
# ============================================================
async def support_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    await update.callback_query.edit_message_text(
        "🆘 <b>Support</b>\n\n"
        "Send your message and we'll get back to you.\n\n"
        "Include as much detail as possible.",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return SUPPORT_WAIT_MSG

async def support_recv_msg(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    msg_text = update.message.text
    ticket_id = Security.generate_ticket_id()

    await db.execute(
        "INSERT INTO support_tickets(ticket_id, user_telegram_id, message, status, created_at) VALUES(?,?,?,?,?)",
        (ticket_id, uid, msg_text, "open", _now())
    )

    # Notify admins
    for admin_id in ADMIN_IDS:
        try:
            user = await db.fetchone("SELECT * FROM users WHERE telegram_id=?", (uid,))
            uname = f"@{user['username']}" if user and user['username'] else f"ID:{uid}"
            await ctx.bot.send_message(
                admin_id,
                f"🎫 <b>New Support Ticket</b>\n\n"
                f"🆔 Ticket: <code>{ticket_id}</code>\n"
                f"👤 From: {uname}\n"
                f"📅 At: {_fmt_dt(_now())}\n\n"
                f"💬 Message:\n{msg_text}\n\n"
                f"Reply: /reply_{ticket_id}",
                parse_mode=ParseMode.HTML
            )
        except Exception:
            pass

    await update.message.reply_text(
        f"✅ <b>Support Ticket Submitted</b>\n\n"
        f"🎫 Ticket ID: <code>{ticket_id}</code>\n\n"
        f"We'll reply to you as soon as possible.",
        reply_markup=back_home(), parse_mode=ParseMode.HTML
    )
    return ConversationHandler.END

# ============================================================
# SECTION 19: ADMIN PANEL
# ============================================================
async def admin_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        await update.callback_query.answer("Unauthorized", show_alert=True)
        return

    users_count = await db.fetchone("SELECT COUNT(*) as c FROM users")
    deps_count = await db.fetchone("SELECT COUNT(*) as c FROM deployments")
    running_count = await db.fetchone("SELECT COUNT(*) as c FROM deployments WHERE status='running'")
    stats = get_server_stats()

    text = (
        "╭━━━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "   👑 <b>ADMIN CONTROL CENTER</b>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"👥 Users: <b>{users_count['c']}</b>\n"
        f"🤖 Deployments: <b>{deps_count['c']}</b>\n"
        f"🟢 Running: <b>{running_count['c']}</b>\n"
        f"🔴 Stopped: <b>{deps_count['c'] - running_count['c']}</b>\n\n"
        f"⚡ CPU: <b>{stats['cpu']:.1f}%</b>\n"
        f"🧠 RAM: <b>{stats['ram_pct']:.1f}%</b>\n"
        f"💾 Disk: <b>{stats['disk_pct']:.1f}%</b>\n"
    )
    if update.callback_query:
        await update.callback_query.edit_message_text(
            text, reply_markup=admin_keyboard(), parse_mode=ParseMode.HTML
        )

async def admin_list_users(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    rows = await db.fetchall("SELECT * FROM users ORDER BY registered_at DESC LIMIT 20")
    if not rows:
        await update.callback_query.answer("No users yet", show_alert=True)
        return
    lines = ["👥 <b>User List</b>\n"]
    buttons = []
    for r in rows:
        name = r["first_name"] or "Unknown"
        status_em = "✅" if r["status"] == "active" else "🚫"
        lines.append(f"{status_em} <b>{name}</b> (<code>{r['telegram_id']}</code>)")
        buttons.append([InlineKeyboardButton(
            f"{status_em} {name}", callback_data=f"admin_user_detail|{r['telegram_id']}"
        )])
    buttons.append([InlineKeyboardButton("◀️ Back", callback_data="admin")])
    await update.callback_query.edit_message_text(
        "\n".join(lines), reply_markup=InlineKeyboardMarkup(buttons), parse_mode=ParseMode.HTML
    )

async def admin_user_detail(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    target_id = int(update.callback_query.data.split("|", 1)[1])
    user = await db.fetchone("SELECT * FROM users WHERE telegram_id=?", (target_id,))
    if not user:
        await update.callback_query.answer("User not found", show_alert=True)
        return
    deps = await db.fetchall("SELECT * FROM deployments WHERE user_telegram_id=?", (target_id,))
    dep_lines = "\n".join(
        f"  {_status_emoji(d['status'])} {d['bot_name']} ({d['status']})" for d in deps
    ) or "  (none)"

    text = (
        f"👤 <b>User Detail</b>\n\n"
        f"Name: <b>{user['first_name']}</b>\n"
        f"ID: <code>{target_id}</code>\n"
        f"Username: @{user['username'] or 'N/A'}\n"
        f"Status: <b>{user['status']}</b>\n"
        f"Plan: <b>{user['plan']}</b>\n"
        f"Registered: <b>{_fmt_dt(user['registered_at'])}</b>\n"
        f"Last seen: <b>{_fmt_dt(user['last_activity'])}</b>\n\n"
        f"🤖 Bots ({len(deps)}):\n{dep_lines}"
    )
    status_btn = "🚫 Ban" if user["status"] == "active" else "✅ Unban"
    status_cb = f"admin_ban|{target_id}" if user["status"] == "active" else f"admin_unban|{target_id}"
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(status_btn, callback_data=status_cb)],
        [InlineKeyboardButton("◀️ Back", callback_data="admin_users")],
    ])
    await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def admin_ban_user(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    target_id = int(update.callback_query.data.split("|", 1)[1])
    await db.execute("UPDATE users SET status='banned' WHERE telegram_id=?", (target_id,))
    await db.execute(
        "INSERT INTO admin_actions(admin_id, action, target_id, timestamp) VALUES(?,?,?,?)",
        (uid, "ban_user", str(target_id), _now())
    )
    await update.callback_query.answer(f"User {target_id} banned", show_alert=True)
    await admin_user_detail(update, ctx)

async def admin_unban_user(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    target_id = int(update.callback_query.data.split("|", 1)[1])
    await db.execute("UPDATE users SET status='active' WHERE telegram_id=?", (target_id,))
    await update.callback_query.answer(f"User {target_id} unbanned", show_alert=True)
    await admin_user_detail(update, ctx)

async def admin_list_deployments(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    rows = await db.fetchall("SELECT * FROM deployments ORDER BY created_at DESC LIMIT 20")
    lines = ["🤖 <b>All Deployments</b>\n"]
    buttons = []
    for r in rows:
        em = _status_emoji(r["status"])
        lines.append(f"{em} <b>{r['bot_name']}</b> — <code>{r['user_telegram_id']}</code>")
        buttons.append([InlineKeyboardButton(
            f"{em} {r['bot_name']}", callback_data=f"bot_detail|{r['deploy_id']}"
        )])
    buttons.append([InlineKeyboardButton("◀️ Back", callback_data="admin")])
    await update.callback_query.edit_message_text(
        "\n".join(lines), reply_markup=InlineKeyboardMarkup(buttons), parse_mode=ParseMode.HTML
    )

async def admin_broadcast_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    await update.callback_query.edit_message_text(
        "📢 <b>Broadcast</b>\n\nSend your message (supports HTML formatting):",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return ADMIN_BROADCAST_MSG

async def admin_broadcast_send(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return ConversationHandler.END
    msg_text = update.message.text
    users = await db.fetchall("SELECT telegram_id FROM users WHERE status='active'")
    msg = await update.message.reply_text(f"📢 Broadcasting to {len(users)} users...")
    sent, failed = 0, 0
    for u in users:
        try:
            await ctx.bot.send_message(u["telegram_id"], msg_text, parse_mode=ParseMode.HTML)
            sent += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)
    await msg.edit_text(
        f"📢 <b>Broadcast Complete</b>\n\n"
        f"✅ Sent: <b>{sent}</b>\n"
        f"❌ Failed: <b>{failed}</b>",
        reply_markup=back_home(), parse_mode=ParseMode.HTML
    )
    return ConversationHandler.END

async def admin_view_activity(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    rows = await db.fetchall(
        "SELECT * FROM activity_log ORDER BY timestamp DESC LIMIT 25"
    )
    lines = ["📋 <b>Recent Activity</b>\n"]
    for r in rows:
        ts = _fmt_dt(r["timestamp"])
        lines.append(f"[{ts}] <code>{r['telegram_id'] or 'sys'}</code> — {r['action']}")
    await update.callback_query.edit_message_text(
        "\n".join(lines) or "No activity.",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="admin")]]),
        parse_mode=ParseMode.HTML
    )

async def admin_view_tickets(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    rows = await db.fetchall(
        "SELECT * FROM support_tickets ORDER BY created_at DESC LIMIT 20"
    )
    lines = ["🎫 <b>Support Tickets</b>\n"]
    buttons = []
    for r in rows:
        status_em = "🟢" if r["status"] == "open" else "✅"
        lines.append(f"{status_em} <code>{r['ticket_id']}</code> — <code>{r['user_telegram_id']}</code>")
        buttons.append([InlineKeyboardButton(
            f"{status_em} {r['ticket_id']}", callback_data=f"admin_ticket_detail|{r['ticket_id']}"
        )])
    buttons.append([InlineKeyboardButton("◀️ Back", callback_data="admin")])
    await update.callback_query.edit_message_text(
        "\n".join(lines) or "No tickets.",
        reply_markup=InlineKeyboardMarkup(buttons), parse_mode=ParseMode.HTML
    )

async def admin_ticket_detail(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return
    ticket_id = update.callback_query.data.split("|", 1)[1]
    row = await db.fetchone("SELECT * FROM support_tickets WHERE ticket_id=?", (ticket_id,))
    if not row:
        await update.callback_query.answer("Ticket not found", show_alert=True)
        return
    text = (
        f"🎫 <b>Ticket {row['ticket_id']}</b>\n\n"
        f"👤 User: <code>{row['user_telegram_id']}</code>\n"
        f"📅 At: {_fmt_dt(row['created_at'])}\n"
        f"🔖 Status: {row['status']}\n\n"
        f"💬 Message:\n{row['message']}\n"
    )
    if row["admin_reply"]:
        text += f"\n📬 Reply: {row['admin_reply']}"

    ctx.user_data["admin_reply_ticket"] = ticket_id
    ctx.user_data["admin_reply_user"] = row["user_telegram_id"]
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📬 Reply", callback_data=f"admin_ticket_reply|{ticket_id}")],
        [InlineKeyboardButton("✅ Close", callback_data=f"admin_ticket_close|{ticket_id}")],
        [InlineKeyboardButton("◀️ Back", callback_data="admin_tickets")],
    ])
    await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)

async def admin_ticket_reply_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    ticket_id = update.callback_query.data.split("|", 1)[1]
    ctx.user_data["admin_reply_ticket"] = ticket_id
    row = await db.fetchone("SELECT user_telegram_id FROM support_tickets WHERE ticket_id=?", (ticket_id,))
    if row:
        ctx.user_data["admin_reply_user"] = row["user_telegram_id"]
    await update.callback_query.edit_message_text(
        f"📬 Reply to ticket <code>{ticket_id}</code>:\n\nSend your reply message:",
        reply_markup=cancel_keyboard(), parse_mode=ParseMode.HTML
    )
    return ADMIN_REPLY_MSG

async def admin_ticket_reply_send(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not is_admin(uid):
        return ConversationHandler.END
    reply_text = update.message.text
    ticket_id = ctx.user_data.get("admin_reply_ticket")
    user_id = ctx.user_data.get("admin_reply_user")

    await db.execute(
        "UPDATE support_tickets SET admin_reply=?, replied_at=?, status='closed' WHERE ticket_id=?",
        (reply_text, _now(), ticket_id)
    )
    try:
        await ctx.bot.send_message(
            user_id,
            f"📬 <b>Support Reply</b>\n\n"
            f"🎫 Ticket: <code>{ticket_id}</code>\n\n"
            f"💬 {reply_text}",
            parse_mode=ParseMode.HTML
        )
    except Exception:
        pass

    await update.message.reply_text(
        f"✅ Reply sent and ticket closed.",
        reply_markup=back_home()
    )
    ctx.user_data.clear()
    return ConversationHandler.END

async def admin_ticket_close(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    ticket_id = update.callback_query.data.split("|", 1)[1]
    await db.execute("UPDATE support_tickets SET status='closed' WHERE ticket_id=?", (ticket_id,))
    await update.callback_query.answer("Ticket closed", show_alert=True)
    await admin_view_tickets(update, ctx)

# ============================================================
# SECTION 20: CALLBACK QUERY ROUTER
# ============================================================
async def callback_router(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await _ensure_user(update)
    q = update.callback_query
    await q.answer()
    data = q.data

    uid = update.effective_user.id

    if data == "home":
        text = await _dashboard_text(uid)
        await q.edit_message_text(text, reply_markup=main_menu_keyboard(uid), parse_mode=ParseMode.HTML)

    elif data == "mybots":
        await show_mybots(update, ctx, uid)

    elif data.startswith("mybots_page|"):
        page = int(data.split("|", 1)[1])
        await show_mybots(update, ctx, uid, page=page)

    elif data == "stats":
        await show_server_stats(update, ctx)

    elif data == "account":
        await show_account(update, ctx, uid)

    elif data == "docs":
        await show_docs(update, ctx)

    elif data == "support":
        return await support_start(update, ctx)

    elif data == "admin":
        await admin_home(update, ctx)

    elif data == "admin_users":
        await admin_list_users(update, ctx)

    elif data.startswith("admin_user_detail|"):
        await admin_user_detail(update, ctx)

    elif data.startswith("admin_ban|"):
        await admin_ban_user(update, ctx)

    elif data.startswith("admin_unban|"):
        await admin_unban_user(update, ctx)

    elif data == "admin_deployments":
        await admin_list_deployments(update, ctx)

    elif data == "admin_broadcast":
        return await admin_broadcast_start(update, ctx)

    elif data == "admin_server":
        await show_server_stats(update, ctx)

    elif data == "admin_activity":
        await admin_view_activity(update, ctx)

    elif data == "admin_tickets":
        await admin_view_tickets(update, ctx)

    elif data.startswith("admin_ticket_detail|"):
        await admin_ticket_detail(update, ctx)

    elif data.startswith("admin_ticket_reply|"):
        return await admin_ticket_reply_start(update, ctx)

    elif data.startswith("admin_ticket_close|"):
        await admin_ticket_close(update, ctx)

    elif data.startswith("bot_detail|"):
        deploy_id = data.split("|", 1)[1]
        await show_bot_detail(update, ctx, deploy_id)

    elif data.startswith("bot_start|"):
        deploy_id = data.split("|", 1)[1]
        await _ensure_owner(update, deploy_id)
        env_rows = await db.fetchall("SELECT key, value FROM env_vars WHERE deploy_id=?", (deploy_id,))
        envs = {r["key"]: r["value"] for r in env_rows}
        await db.execute("UPDATE deployments SET status='starting', restart_count=0 WHERE deploy_id=?", (deploy_id,))
        ok, msg_text = await pm.start(deploy_id, envs)
        if ok:
            await _log_activity(uid, deploy_id, "Bot started")
        await q.answer(msg_text, show_alert=not ok)
        await show_bot_detail(update, ctx, deploy_id)

    elif data.startswith("bot_stop|"):
        deploy_id = data.split("|", 1)[1]
        await _ensure_owner(update, deploy_id)
        ok, msg_text = await pm.stop(deploy_id)
        if ok:
            await _log_activity(uid, deploy_id, "Bot stopped")
        await q.answer(msg_text)
        await show_bot_detail(update, ctx, deploy_id)

    elif data.startswith("bot_restart|"):
        deploy_id = data.split("|", 1)[1]
        await _ensure_owner(update, deploy_id)
        await db.execute("UPDATE deployments SET status='restarting' WHERE deploy_id=?", (deploy_id,))
        ok, msg_text = await pm.restart(deploy_id)
        if ok:
            await _log_activity(uid, deploy_id, "Bot restarted")
        await q.answer(msg_text, show_alert=not ok)
        await show_bot_detail(update, ctx, deploy_id)

    elif data.startswith("bot_logs|"):
        parts = data.split("|")
        deploy_id, lines = parts[1], int(parts[2])
        await show_logs(update, ctx, deploy_id, lines)

    elif data.startswith("bot_logs_clear|"):
        deploy_id = data.split("|", 1)[1]
        await fm.clear_log(deploy_id)
        await q.answer("Logs cleared")
        await show_logs(update, ctx, deploy_id, 20)

    elif data.startswith("bot_env|"):
        deploy_id = data.split("|", 1)[1]
        show_vals = ctx.user_data.get("env_show_values", False)
        await show_env_vars(update, ctx, deploy_id, show_vals)

    elif data.startswith("env_toggle|"):
        deploy_id = data.split("|", 1)[1]
        cur = ctx.user_data.get("env_show_values", False)
        ctx.user_data["env_show_values"] = not cur
        await show_env_vars(update, ctx, deploy_id, not cur)

    elif data.startswith("env_del_list|"):
        await env_del_list(update, ctx)

    elif data.startswith("env_del_exec|"):
        await env_del_exec(update, ctx)

    elif data.startswith("env_edit_list|"):
        await env_edit_list(update, ctx)

    elif data.startswith("env_edit_exec|"):
        return await env_edit_exec_start(update, ctx)

    elif data.startswith("bot_delete_confirm|"):
        await bot_delete_confirm(update, ctx)

    elif data.startswith("bot_delete_exec|"):
        await bot_delete_exec(update, ctx)

    elif data.startswith("bot_stats|"):
        deploy_id = data.split("|", 1)[1]
        row = await db.fetchone("SELECT * FROM deployments WHERE deploy_id=?", (deploy_id,))
        pid = row["pid"] if row else None
        if pid and pm.is_running(deploy_id):
            ps = get_process_stats(pid)
            text = (
                f"📊 <b>Bot Stats — {row['bot_name']}</b>\n\n"
                f"⚡ CPU: <b>{ps['cpu']:.1f}%</b>\n"
                f"🧠 RAM: <b>{_fmt_bytes(ps['ram'])}</b>\n"
                f"⏱ Uptime: <b>{ps['uptime']}</b>\n"
                f"🔧 PID: <code>{pid}</code>\n"
                f"💾 Storage: <b>{_fmt_bytes(fm.get_dir_size(deploy_id))}</b>"
            )
        else:
            text = f"📊 {row['bot_name']} — Not running"
        await q.edit_message_text(
            text,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔄 Refresh", callback_data=data)],
                [InlineKeyboardButton("◀️ Back", callback_data=f"bot_detail|{deploy_id}")],
            ]),
            parse_mode=ParseMode.HTML
        )

async def _ensure_owner(update: Update, deploy_id: str):
    uid = update.effective_user.id
    if is_admin(uid):
        return
    row = await db.fetchone(
        "SELECT id FROM deployments WHERE deploy_id=? AND user_telegram_id=?", (deploy_id, uid)
    )
    if not row:
        raise PermissionError("Not authorized")

# ============================================================
# SECTION 21: BACKGROUND TASKS
# ============================================================
async def monitor_task():
    """Background task: sync process statuses every MONITOR_INTERVAL seconds."""
    while True:
        try:
            rows = await db.fetchall("SELECT deploy_id, pid, status FROM deployments")
            for row in rows:
                deploy_id = row["deploy_id"]
                is_running = pm.is_running(deploy_id)
                db_status = row["status"]

                if is_running and db_status not in ("running",):
                    await db.execute(
                        "UPDATE deployments SET status='running' WHERE deploy_id=?", (deploy_id,)
                    )
                elif not is_running and db_status == "running":
                    await db.execute(
                        "UPDATE deployments SET status='stopped', pid=NULL WHERE deploy_id=?", (deploy_id,)
                    )

                if is_running:
                    pid = pm.get_pid(deploy_id)
                    if pid:
                        ps = get_process_stats(pid)
                        await db.execute(
                            "UPDATE deployments SET cpu_usage=?, ram_usage=?, pid=? WHERE deploy_id=?",
                            (ps["cpu"], ps["ram"], pid, deploy_id)
                        )
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"Monitor error: {e}")
        await asyncio.sleep(MONITOR_INTERVAL)

async def cleanup_task():
    """Background task: clean up temp/backup files periodically."""
    while True:
        await asyncio.sleep(3600)
        try:
            cutoff = time.time() - 86400  # 24h
            for path in DEPLOYMENTS_DIR.iterdir():
                if "_bak_" in path.name:
                    try:
                        if path.stat().st_mtime < cutoff:
                            shutil.rmtree(path, ignore_errors=True)
                    except OSError:
                        pass
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"Cleanup error: {e}")

# ============================================================
# SECTION 22: CONVERSATION HANDLERS REGISTRATION
# ============================================================
def build_deploy_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(deploy_start, pattern="^deploy_start$")],
        states={
            DEPLOY_WAIT_BOTPY: [
                MessageHandler(filters.Document.ALL, deploy_recv_botpy),
            ],
            DEPLOY_WAIT_REQS: [
                MessageHandler(filters.Document.ALL, deploy_recv_reqs),
                CallbackQueryHandler(deploy_skip_reqs, pattern="^deploy_skip_reqs$"),
            ],
            DEPLOY_WAIT_ENV_KEY: [
                CallbackQueryHandler(deploy_add_env_prompt, pattern="^deploy_add_env$"),
                CallbackQueryHandler(deploy_review, pattern="^deploy_review$"),
                MessageHandler(filters.TEXT & ~filters.COMMAND, deploy_recv_env_key),
            ],
            DEPLOY_WAIT_ENV_VAL: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, deploy_recv_env_val),
            ],
            DEPLOY_CONFIRM: [
                CallbackQueryHandler(deploy_execute, pattern="^deploy_execute$"),
            ],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

def build_update_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(update_start, pattern=r"^bot_update\|")],
        states={
            UPDATE_WAIT_BOTPY: [
                MessageHandler(filters.Document.ALL, update_recv_botpy),
            ],
            UPDATE_WAIT_REQS: [
                MessageHandler(filters.Document.ALL, update_recv_reqs),
                CallbackQueryHandler(update_skip_reqs, pattern="^update_skip_reqs$"),
            ],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

def build_env_add_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(env_add_start, pattern=r"^env_add\|")],
        states={
            ADD_ENV_KEY: [MessageHandler(filters.TEXT & ~filters.COMMAND, env_recv_key)],
            ADD_ENV_VAL: [MessageHandler(filters.TEXT & ~filters.COMMAND, env_recv_val)],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

def build_env_edit_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(env_edit_exec_start, pattern=r"^env_edit_exec\|")],
        states={
            EDIT_ENV_VAL: [MessageHandler(filters.TEXT & ~filters.COMMAND, env_edit_recv_val)],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

def build_support_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(support_start, pattern="^support$")],
        states={
            SUPPORT_WAIT_MSG: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, support_recv_msg),
            ],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

def build_broadcast_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(admin_broadcast_start, pattern="^admin_broadcast$")],
        states={
            ADMIN_BROADCAST_MSG: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, admin_broadcast_send),
            ],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

def build_ticket_reply_conv() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CallbackQueryHandler(admin_ticket_reply_start, pattern=r"^admin_ticket_reply\|")],
        states={
            ADMIN_REPLY_MSG: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, admin_ticket_reply_send),
            ],
        },
        fallbacks=[
            CallbackQueryHandler(cmd_start, pattern="^home$"),
            CommandHandler("start", cmd_start),
        ],
        allow_reentry=True,
    )

# ============================================================
# SECTION 23: MAIN ENTRY POINT
# ============================================================
async def post_init(application: Application):
    await db.connect()
    logger.info("Database connected and initialized.")

    # Start background tasks
    application.bot_data["monitor_task"] = asyncio.create_task(monitor_task())
    application.bot_data["cleanup_task"] = asyncio.create_task(cleanup_task())

    # Set commands
    commands = [
        BotCommand("start", "Open main dashboard"),
        BotCommand("panel", "Open main dashboard"),
        BotCommand("mybots", "List your bots"),
        BotCommand("deploy", "Deploy a new bot"),
        BotCommand("account", "View your account"),
        BotCommand("stats", "View server stats"),
        BotCommand("help", "Help and documentation"),
    ]
    await application.bot.set_my_commands(commands)
    logger.info("Bot started successfully.")

async def post_shutdown(application: Application):
    logger.info("Shutting down...")

    # Stop all running deployments cleanly
    rows = await db.fetchall("SELECT deploy_id FROM deployments WHERE status='running'")
    for row in rows:
        await pm.stop(row["deploy_id"])

    # Cancel background tasks
    for key in ("monitor_task", "cleanup_task"):
        task = application.bot_data.get(key)
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    await db.close()
    logger.info("Shutdown complete.")

def main():
    if not BOT_TOKEN:
        print("ERROR: BOT_TOKEN environment variable is not set.")
        print("Set it with: export BOT_TOKEN='your-bot-token-here'")
        sys.exit(1)

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    # Conversation handlers (order matters — more specific patterns first)
    app.add_handler(build_deploy_conv())
    app.add_handler(build_update_conv())
    app.add_handler(build_env_add_conv())
    app.add_handler(build_env_edit_conv())
    app.add_handler(build_support_conv())
    app.add_handler(build_broadcast_conv())
    app.add_handler(build_ticket_reply_conv())

    # Commands
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("panel", cmd_panel))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("mybots", cmd_mybots))
    app.add_handler(CommandHandler("deploy", lambda u, c: deploy_start(u, c) if u.callback_query else u.message.reply_text("Use /panel to deploy.", reply_markup=back_home())))
    app.add_handler(CommandHandler("account", cmd_account))
    app.add_handler(CommandHandler("stats", cmd_stats))

    # General callback router (catches everything not caught by conversations)
    app.add_handler(CallbackQueryHandler(callback_router))

    logger.info("Starting Cloud Bot Hosting Panel...")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
