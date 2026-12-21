import os
import faulthandler

try:
    faulthandler.enable()
except Exception:
    pass
import streamlit as st
import streamlit.components.v1 as components
import pandas as pd
import sqlite3
from datetime import datetime
import re
import html
import json
import math
import random
import string
import requests
import time
import uuid
import hashlib
import threading
from contextlib import contextmanager
# =========================
# CONFIG
# =========================
DB_NAME = "aurora_ml.db"
ADMIN_PASSWORD = "aurora123"  # cambia si quieres
NUM_MESAS = 4

# Respaldo persistente PICKING. Se usa el mismo webhook operativo del WMS FULL,
# pero puede reemplazarse mediante Streamlit Secrets o variable de entorno
# PICKING_SHEETS_WEBHOOK_URL sin modificar el código.
DEFAULT_PICKING_SHEETS_WEBHOOK_URL = "https://script.google.com/macros/s/AKfycbzwfCk7ov8fCdX3WoTon-25Q8W-iLZUfWqUTvRSLjOGrkid6J2fNgGSmnSbB7lqUiw/exec"
PICKING_BACKUP_MAX_ATTEMPTS = 8
PICKING_BACKUP_WORKER_LIMIT = 120
PICKING_SNAPSHOT_MAX_JSON_BYTES = 30000
_PICKING_BACKUP_THREAD_LOCK = threading.Lock()
_PICKING_BACKUP_THREAD_RUNNING = False


# =========================
# TABLAS POR MÓDULO (para respaldo parcial)
# =========================
PICKING_TABLES = [
    "orders",
    "order_items",
    "pickers",
    "picking_ots",
    "picking_tasks",
    "picking_incidences",
    "cortes_tasks",
    "ot_orders",
]
SORTING_TABLES = [
    # Sorting v2 (único)
    "s2_manifests","s2_files","s2_sales","s2_items","s2_page_assign","s2_labels","s2_pack_ship",
]


# Maestro SKU/EAN en la misma carpeta que app.py
MASTER_FILE = "maestro_sku_ean.xlsx"



# Maestro de SKUs para CORTES (rollos / corte manual)
CORTES_FILE = "CORTES.xlsx"

# Links de publicaciones (SKU -> item/link/fotos)
# Debe estar en el repo, en la misma carpeta que app.py
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PUBLICATIONS_FILE = os.path.join(BASE_DIR, "links_con_imagenes.xlsx")
STOCK_KAME_FILE = os.path.join(BASE_DIR, "stock_kame.json")
# =========================
# SFX (Sistema A: CLICK + OK/ERR) — estable para Chrome/Android
# =========================
def _sfx_init_state():
    ss = st.session_state
    if "sfx_enabled" not in ss:
        ss["sfx_enabled"] = True
    if "sfx_volume" not in ss:
        ss["sfx_volume"] = 0.55  # 0..1
    if "sfx_unlocked" not in ss:
        ss["sfx_unlocked"] = False
    if "_sfx_kind" not in ss:
        ss["_sfx_kind"] = ""
    if "_sfx_nonce" not in ss:
        ss["_sfx_nonce"] = 0

def sfx_sidebar():
    _sfx_init_state()
    with st.sidebar.expander("🔊 Sonidos", expanded=True):
        st.session_state["sfx_enabled"] = st.toggle("Sonido", value=st.session_state["sfx_enabled"], key="sfx_enabled_toggle")
        vol_pct = st.slider("Volumen", min_value=0, max_value=100, value=int(st.session_state["sfx_volume"]*100), step=5, key="sfx_volume_slider")
        st.session_state["sfx_volume"] = max(0.0, min(1.0, vol_pct/100.0))

        if st.button("Activar sonido", disabled=bool(st.session_state.get("sfx_unlocked", False)), use_container_width=True):
            st.session_state["sfx_unlocked"] = True
            st.rerun()

        if st.session_state.get("sfx_unlocked", False):
            st.success("Audio habilitado ✅")
        else:
            st.info("En Chrome debes tocar “Activar sonido” una vez.")

def _sfx_unlock_render():
    _sfx_init_state()
    if not st.session_state.get("sfx_enabled", True):
        return
    if not st.session_state.get("sfx_unlocked", False):
        return

    components.html(
        '''
        <script>
        (function(){
          try{
            const root = window.parent || window;
            const AC = root.AudioContext || root.webkitAudioContext;
            if(!root.__auroraAudio && AC){
              root.__auroraAudio = new AC();
            }
            if(root.__auroraAudio && root.__auroraAudio.state === "suspended"){
              root.__auroraAudio.resume();
            }
          }catch(e){}
        })();
        </script>
        ''',
        height=0,
    )

def _sfx_global_click_hook():
    _sfx_init_state()
    enabled = bool(st.session_state.get("sfx_enabled", True))
    unlocked = bool(st.session_state.get("sfx_unlocked", False))
    vol = float(st.session_state.get("sfx_volume", 0.55))

    cfg_js = json.dumps({"enabled": enabled, "unlocked": unlocked, "volume": vol})

    components.html(
        '''
        <script>
        (function(){
          try{
            const root = window.parent || window;
            root.__auroraSfxCfg = __CFG__;
            const doc = root.document;
            if(root.__auroraClickHookInstalled) return;
            root.__auroraClickHookInstalled = true;

            function playClick(){
              try{
                const cfg = root.__auroraSfxCfg || {enabled:false, unlocked:false, volume:0.5};
                if(!cfg.enabled || !cfg.unlocked) return;
                const ctx = root.__auroraAudio;
                if(!ctx) return;
                const now = ctx.currentTime;
                const o = ctx.createOscillator();
                const g = ctx.createGain();
                o.type = "square";
                o.frequency.setValueAtTime(1200, now);
                g.gain.setValueAtTime(0.0001, now);
                g.gain.exponentialRampToValueAtTime(Math.max(0.02, cfg.volume*0.10), now+0.005);
                g.gain.exponentialRampToValueAtTime(0.0001, now+0.03);
                o.connect(g); g.connect(ctx.destination);
                o.start(now); o.stop(now+0.04);
              }catch(e){}
            }

            doc.addEventListener("click", function(ev){
              const t = ev.target;
              if(!t) return;
              const btn = t.closest ? t.closest("button") : null;
              if(!btn) return;
              playClick();
            }, true);
          }catch(e){}
        })();
        </script>
        '''.replace("__CFG__", cfg_js),
        height=0,
    )

def sfx_emit(kind: str):
    _sfx_init_state()
    if not st.session_state.get("sfx_enabled", True):
        return
    if not st.session_state.get("sfx_unlocked", False):
        return
    kind = (kind or "").upper().strip()
    if kind not in ("OK", "ERR"):
        kind = "ERR"
    st.session_state["_sfx_kind"] = kind
    st.session_state["_sfx_nonce"] = int(st.session_state.get("_sfx_nonce", 0)) + 1

def sfx_render_pending():
    _sfx_init_state()
    if not st.session_state.get("sfx_enabled", True):
        return
    if not st.session_state.get("sfx_unlocked", False):
        return
    kind = (st.session_state.get("_sfx_kind") or "").upper().strip()
    if not kind:
        return

    st.session_state["_sfx_kind"] = ""
    nonce = int(st.session_state.get("_sfx_nonce", 0))

    kind_js = json.dumps(kind)

    components.html(
        '''
        <script>
        (function(){
          try{
            const root = window.parent || window;
            const cfg = root.__auroraSfxCfg || {enabled:false, unlocked:false, volume:0.5};
            if(!cfg.enabled || !cfg.unlocked) return;
            const ctx = root.__auroraAudio;
            if(!ctx) return;

            const kind = __KIND__;
            const vol = Math.max(0.0, Math.min(1.0, cfg.volume || 0.5));
            const now = ctx.currentTime;

            function tone(freq, t0, dur, type, gain){
              const o = ctx.createOscillator();
              const g = ctx.createGain();
              o.type = type || "square";
              o.frequency.setValueAtTime(freq, t0);
              g.gain.setValueAtTime(0.0001, t0);
              g.gain.exponentialRampToValueAtTime(Math.max(0.02, vol*(gain||0.12)), t0+0.01);
              g.gain.exponentialRampToValueAtTime(0.0001, t0+dur);
              o.connect(g); g.connect(ctx.destination);
              o.start(t0); o.stop(t0+dur+0.02);
            }

            function ok(){
              tone(988,  now+0.00, 0.06, "square", 0.14);
              tone(1319, now+0.07, 0.06, "square", 0.13);
              tone(1760, now+0.14, 0.06, "square", 0.12);
            }
            function err(){
              tone(220, now+0.00, 0.16, "square", 0.12);
              tone(180, now+0.10, 0.18, "square", 0.10);
            }

            if(kind === "OK") ok();
            else err();
          }catch(e){}
        })();
        </script>
        <!-- nonce:__NONCE__ -->
        '''.replace("__KIND__", kind_js).replace("__NONCE__", str(nonce)),
        height=0,
    )

# =========================
# TIMEZONE CHILE
# =========================
try:
    from zoneinfo import ZoneInfo  # py3.9+
    CL_TZ = ZoneInfo("America/Santiago")
    UTC_TZ = ZoneInfo("UTC")
except Exception:
    CL_TZ = None
    UTC_TZ = None


# PDF manifiestos
try:
    import pdfplumber
    HAS_PDF_LIB = True
except ImportError:
    HAS_PDF_LIB = False


# =========================
# UTILIDADES
# =========================
def now_iso():
    """ISO timestamp in Chile time (America/Santiago) with UTC offset."""
    if CL_TZ is not None:
        return datetime.now(CL_TZ).isoformat(timespec="seconds")
    return datetime.now().isoformat(timespec="seconds")



# =========================
# TEXT HELPERS
# =========================
UBC_RE = re.compile(r"\[\s*UBC\s*:\s*([^\]]+)\]", re.IGNORECASE)


def to_chile_display(iso_str: str) -> str:
    """Muestra timestamps en hora Chile.

    - Si el ISO trae zona/offset, se convierte a America/Santiago.
    - Si es naive (sin zona), se muestra tal cual (asumido ya en hora Chile).
    """
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(str(iso_str))
        if CL_TZ is None:
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        if dt.tzinfo is not None:
            dt = dt.astimezone(CL_TZ)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(iso_str)


_STOCK_KAME_CACHE = {"path": None, "mtime": None, "data": None}


def load_stock_kame(path: str = STOCK_KAME_FILE) -> tuple[dict[str, float], str]:
    """Carga stock_kame.json desde disco con cache por mtime.

    Espera un JSON con:
    - updated_at: fecha/hora última actualización
    - stock: {sku: cantidad}
    """
    if not path or not os.path.exists(path):
        return {}, ""

    try:
        mtime = os.path.getmtime(path)
    except Exception:
        mtime = None

    cached = _STOCK_KAME_CACHE
    if cached.get("path") == path and cached.get("mtime") == mtime and cached.get("data") is not None:
        payload = cached["data"]
    else:
        try:
            with open(path, "r", encoding="utf-8") as f:
                payload = json.load(f)
        except Exception:
            return {}, ""
        cached.update({"path": path, "mtime": mtime, "data": payload})

    stock_raw = payload.get("stock") or {}
    stock_map: dict[str, float] = {}
    for k, v in stock_raw.items():
        sku = normalize_sku(k)
        if not sku:
            continue
        try:
            stock_map[sku] = float(v)
        except Exception:
            continue

    updated_at = str(payload.get("updated_at") or "").strip()
    return stock_map, updated_at


def obtener_stock_kame(sku: str, path: str = STOCK_KAME_FILE):
    stock_map, _ = load_stock_kame(path)
    sku_n = normalize_sku(sku)
    if not sku_n:
        return None
    return stock_map.get(sku_n)


def obtener_fecha_stock_kame(path: str = STOCK_KAME_FILE) -> str:
    _, updated_at = load_stock_kame(path)
    return updated_at


def format_stock_kame(value) -> str:
    if value is None:
        return "N/D"
    try:
        num = float(value)
        if num.is_integer():
            return f"{int(num):,}".replace(",", ".")
        return f"{num:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except Exception:
        return str(value)


def normalize_sku(value) -> str:
    s = str(value).strip()
    if not s or s.lower() == "nan":
        return ""
    if re.fullmatch(r"\d+\.0", s):
        s = s[:-2]
    if re.fullmatch(r"\d+(\.\d+)?[eE][+-]?\d+", s):
        try:
            s = str(int(float(s)))
        except Exception:
            pass
    return s


def only_digits(s: str) -> str:
    return re.sub(r"\D", "", str(s or ""))


def split_barcodes(cell_value) -> list[str]:
    if cell_value is None:
        return []
    s = str(cell_value).strip()
    if not s or s.lower() == "nan":
        return []
    parts = re.split(r"[\s,;]+", s)
    out = []
    for p in parts:
        p = p.strip()
        if not p:
            continue
        d = only_digits(p)
        if d:
            out.append(d)
    seen = set()
    uniq = []
    for x in out:
        if x not in seen:
            seen.add(x)
            uniq.append(x)
    return uniq


def get_conn():
    """Conexión SQLite estable para Streamlit Cloud y uso concurrente."""
    conn = sqlite3.connect(
        DB_NAME,
        timeout=30,
        check_same_thread=False,
    )
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        conn.execute("PRAGMA foreign_keys=ON;")
    except Exception:
        pass
    return conn


# =========================
# DB HELPERS (centralizados)
# =========================
@contextmanager
def db_conn(commit: bool = False):
    """Context manager para SQLite.
    - commit=True: hace commit al salir si no hubo excepción; si hubo, rollback.
    """
    conn = get_conn()
    try:
        yield conn
        if commit:
            conn.commit()
    except Exception:
        if commit:
            try:
                conn.rollback()
            except Exception:
                pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass


def db_fetchone(sql: str, params: tuple = ()):
    with db_conn(commit=False) as conn:
        return conn.execute(sql, params).fetchone()


def db_fetchall(sql: str, params: tuple = ()):
    with db_conn(commit=False) as conn:
        return conn.execute(sql, params).fetchall()


def db_exec(sql: str, params: tuple = (), commit: bool = False):
    with db_conn(commit=commit) as conn:
        cur = conn.execute(sql, params)
        return cur


# ============================================================
# PICKING — RESPALDO PERSISTENTE GOOGLE SHEETS (SQLite-first)
# ============================================================
def _picking_clean(value) -> str:
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except Exception:
        pass
    text = str(value).replace("\u00a0", " ").strip()
    if text.lower() in {"nan", "none", "null", "nat"}:
        return ""
    return re.sub(r"\s+", " ", text)


def get_picking_backup_webhook_url() -> str:
    """Webhook de respaldo. Secret/env puede reemplazar la URL por defecto."""
    env_url = _picking_clean(os.getenv("PICKING_SHEETS_WEBHOOK_URL", ""))
    if env_url:
        return env_url
    try:
        secret_url = _picking_clean(st.secrets.get("PICKING_SHEETS_WEBHOOK_URL", ""))
        if secret_url:
            return secret_url
    except Exception:
        pass
    return _picking_clean(DEFAULT_PICKING_SHEETS_WEBHOOK_URL)


def _picking_meta_get(key: str, default: str = "") -> str:
    try:
        with db_conn(commit=False) as conn:
            row = conn.execute("SELECT value FROM picking_sync_meta WHERE key=?", (str(key),)).fetchone()
        return _picking_clean(row[0]) if row else default
    except Exception:
        return default


def _picking_meta_set(key: str, value: str):
    try:
        with db_conn(commit=True) as conn:
            conn.execute(
                """INSERT INTO picking_sync_meta(key,value,updated_at) VALUES (?,?,?)
                   ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
                (str(key), str(value), now_iso()),
            )
    except Exception:
        pass


def _make_picking_event_uid(event_type: str, queued_at: str) -> str:
    return f"PK_EVT:{_picking_clean(event_type)}:{_picking_clean(queued_at)}:{uuid.uuid4().hex}"


def _attach_picking_event_identity(event_type: str, payload: dict, queued_at: str) -> dict:
    out = dict(payload or {})
    if not _picking_clean(out.get("event_uid")):
        out["event_uid"] = _make_picking_event_uid(event_type, queued_at)
    out["event_source"] = "streamlit_picking_aurora"
    return out


def enqueue_picking_backup_event(event_type: str, payload: dict) -> int | None:
    ids = enqueue_picking_backup_events_batch([(event_type, payload)])
    return ids[0] if ids else None


def enqueue_picking_backup_events_batch(events: list[tuple[str, dict]]) -> list[int]:
    """Encola eventos localmente; nunca espera a Google Sheets en la operación del PDA."""
    if not events:
        return []
    created_at = now_iso()
    rows = []
    for event_type, payload in events:
        safe_payload = _attach_picking_event_identity(event_type, payload or {}, created_at)
        rows.append((event_type, json.dumps(safe_payload, ensure_ascii=False, default=str), created_at))

    ids: list[int] = []
    try:
        with db_conn(commit=True) as conn:
            for event_type, payload_json, ts in rows:
                cur = conn.execute(
                    """INSERT INTO picking_backup_queue
                       (event_type,payload_json,status,attempts,created_at)
                       VALUES (?,?,'pending',0,?)""",
                    (event_type, payload_json, ts),
                )
                ids.append(int(cur.lastrowid))
    except Exception:
        return []

    trigger_picking_backup_sync_async(limit=max(PICKING_BACKUP_WORKER_LIMIT, min(120, len(ids) + 10)))
    return ids


def _is_picking_backup_transient(message: str) -> bool:
    msg = _picking_clean(message).lower()
    transient_tokens = (
        "timeout", "timed out", "lock_busy", "apps script ocupado", "script ocupado",
        "temporarily", "connection reset", "connection aborted", "too many times",
        "429", "502", "503", "504",
    )
    return any(tok in msg for tok in transient_tokens)


def _send_picking_webhook_event(url: str, event: dict, timeout: int = 25) -> tuple[bool, str]:
    try:
        resp = requests.post(url, json=event, timeout=(5, int(timeout)), allow_redirects=True)
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"
    text = resp.text or ""
    if not (200 <= int(resp.status_code) < 300):
        return False, f"HTTP {resp.status_code}: {text[:500]}"
    try:
        data = resp.json()
    except Exception:
        return False, f"Respuesta no JSON: {text[:500]}"
    if data.get("ok") is True:
        return True, text[:500]
    if data.get("transient") is True or data.get("retry") is True:
        return False, f"TRANSIENT_APPS_SCRIPT: {text[:500]}"
    return False, f"Apps Script respondió ok=false: {text[:500]}"


def _claim_picking_backup_lease(owner: str, lease_seconds: int = 60) -> bool:
    """Candado persistente para que 8 sesiones/PDA no creen 8 escritores hacia Sheets."""
    now_epoch = time.time()
    try:
        conn = get_conn()
        c = conn.cursor()
        c.execute("BEGIN IMMEDIATE")
        row_owner = c.execute("SELECT value FROM picking_sync_meta WHERE key='worker_owner'").fetchone()
        row_until = c.execute("SELECT value FROM picking_sync_meta WHERE key='worker_until'").fetchone()
        cur_owner = _picking_clean(row_owner[0]) if row_owner else ""
        try:
            cur_until = float(row_until[0]) if row_until and row_until[0] not in (None, "") else 0.0
        except Exception:
            cur_until = 0.0
        if cur_owner and cur_owner != owner and cur_until > now_epoch:
            conn.rollback()
            conn.close()
            return False
        until = str(now_epoch + max(20, int(lease_seconds)))
        c.execute(
            """INSERT INTO picking_sync_meta(key,value,updated_at) VALUES ('worker_owner',?,?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at""",
            (owner, now_iso()),
        )
        c.execute(
            """INSERT INTO picking_sync_meta(key,value,updated_at) VALUES ('worker_until',?,?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at""",
            (until, now_iso()),
        )
        conn.commit()
        conn.close()
        return True
    except Exception:
        try:
            conn.rollback()
            conn.close()
        except Exception:
            pass
        return False


def _renew_picking_backup_lease(owner: str, lease_seconds: int = 60):
    try:
        with db_conn(commit=True) as conn:
            row = conn.execute("SELECT value FROM picking_sync_meta WHERE key='worker_owner'").fetchone()
            if row and _picking_clean(row[0]) == owner:
                until = str(time.time() + max(20, int(lease_seconds)))
                conn.execute("UPDATE picking_sync_meta SET value=?,updated_at=? WHERE key='worker_until'", (until, now_iso()))
    except Exception:
        pass


def _release_picking_backup_lease(owner: str):
    try:
        with db_conn(commit=True) as conn:
            row = conn.execute("SELECT value FROM picking_sync_meta WHERE key='worker_owner'").fetchone()
            if row and _picking_clean(row[0]) == owner:
                conn.execute("UPDATE picking_sync_meta SET value='',updated_at=? WHERE key='worker_owner'", (now_iso(),))
                conn.execute("UPDATE picking_sync_meta SET value='0',updated_at=? WHERE key='worker_until'", (now_iso(),))
    except Exception:
        pass


def flush_picking_backup_queue(limit: int = 40, include_failed: bool = False) -> int:
    """Drena la cola en orden, con un solo escritor efectivo hacia Apps Script."""
    url = get_picking_backup_webhook_url()
    if not url:
        return 0
    owner = uuid.uuid4().hex
    if not _claim_picking_backup_lease(owner, lease_seconds=180):
        return 0
    processed = 0
    try:
        statuses = ("pending", "failed") if include_failed else ("pending",)
        qmarks = ",".join("?" for _ in statuses)
        while processed < max(1, int(limit)):
            with db_conn(commit=False) as conn:
                row = conn.execute(
                    f"""SELECT id,event_type,payload_json,attempts,created_at,last_error,last_attempt_at
                        FROM picking_backup_queue
                        WHERE status IN ({qmarks})
                        ORDER BY id ASC LIMIT 1""",
                    statuses,
                ).fetchone()
            if not row:
                break
            qid, event_type, payload_json, attempts, created_at, last_error, last_attempt_at = row
            try:
                payload = json.loads(payload_json or "{}")
            except Exception:
                payload = {}
            event = {
                "event_type": event_type,
                "queue_id": int(qid),
                "queued_at": created_at,
                **payload,
            }
            attempt_at = now_iso()
            try:
                with db_conn(commit=True) as conn:
                    conn.execute("UPDATE picking_backup_queue SET last_attempt_at=? WHERE id=?", (attempt_at, int(qid)))
            except Exception:
                pass

            ok, detail = _send_picking_webhook_event(url, event)
            processed += 1
            if ok:
                with db_conn(commit=True) as conn:
                    conn.execute(
                        "UPDATE picking_backup_queue SET status='sent',sent_at=?,last_error=NULL WHERE id=?",
                        (now_iso(), int(qid)),
                    )
                if processed % 5 == 0:
                    _renew_picking_backup_lease(owner, 180)
                continue

            detail = _picking_clean(detail)[:700]
            if _is_picking_backup_transient(detail):
                with db_conn(commit=True) as conn:
                    conn.execute(
                        "UPDATE picking_backup_queue SET status='pending',last_error=? WHERE id=?",
                        (detail, int(qid)),
                    )
                break

            attempts_next = int(attempts or 0) + 1
            new_status = "failed" if attempts_next >= PICKING_BACKUP_MAX_ATTEMPTS else "pending"
            with db_conn(commit=True) as conn:
                conn.execute(
                    "UPDATE picking_backup_queue SET attempts=?,status=?,last_error=? WHERE id=?",
                    (attempts_next, new_status, detail, int(qid)),
                )
            if new_status == "pending":
                break
        return processed
    finally:
        _release_picking_backup_lease(owner)


def _picking_backup_worker(limit: int):
    global _PICKING_BACKUP_THREAD_RUNNING
    try:
        flush_picking_backup_queue(limit=int(limit), include_failed=False)
    except Exception:
        pass
    finally:
        with _PICKING_BACKUP_THREAD_LOCK:
            _PICKING_BACKUP_THREAD_RUNNING = False


def trigger_picking_backup_sync_async(limit: int = 40) -> bool:
    """Best-effort en segundo plano: el PDA nunca espera a Sheets."""
    global _PICKING_BACKUP_THREAD_RUNNING
    if not get_picking_backup_webhook_url():
        return False
    with _PICKING_BACKUP_THREAD_LOCK:
        if _PICKING_BACKUP_THREAD_RUNNING:
            return False
        _PICKING_BACKUP_THREAD_RUNNING = True
    try:
        thread = threading.Thread(target=_picking_backup_worker, args=(int(limit),), daemon=True)
        thread.start()
        return True
    except Exception:
        with _PICKING_BACKUP_THREAD_LOCK:
            _PICKING_BACKUP_THREAD_RUNNING = False
        return False


def get_picking_backup_status() -> dict:
    try:
        with db_conn(commit=False) as conn:
            row = conn.execute(
                """SELECT
                    SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),
                    MAX(sent_at), MAX(last_error)
                   FROM picking_backup_queue"""
            ).fetchone()
        return {
            "pending": int((row[0] if row else 0) or 0),
            "sent": int((row[1] if row else 0) or 0),
            "failed": int((row[2] if row else 0) or 0),
            "last_sent": (row[3] if row else "") or "",
            "last_error": (row[4] if row else "") or "",
        }
    except Exception:
        return {"pending": 0, "sent": 0, "failed": 0, "last_sent": "", "last_error": ""}


def _picking_batch_context(batch_key: str) -> dict:
    batch_key = _picking_clean(batch_key)
    if not batch_key:
        return {}
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            """SELECT po.batch_key,MAX(COALESCE(NULLIF(po.batch_label,''),po.ot_code)) AS batch_label,
                      MIN(po.created_at) AS created_at,MAX(COALESCE(po.model,'SKU')) AS model,
                      COUNT(DISTINCT po.id) AS ot_count,COUNT(DISTINCT pk.name) AS picker_count,
                      GROUP_CONCAT(DISTINCT pk.name) AS picker_names
                 FROM picking_ots po JOIN pickers pk ON pk.id=po.picker_id
                WHERE po.batch_key=? GROUP BY po.batch_key""",
            (batch_key,),
        ).fetchone()
        if not row:
            return {}
        out = dict(row)
        label = _picking_clean(out.get("batch_label")) or batch_key
        out["source_label"] = label.split(" · ", 1)[0] if " · " in label else label
        return out
    finally:
        conn.close()


def _picking_entity_rows_for_batch(batch_key: str) -> list[dict]:
    """Snapshot lógico sin ids SQLite; se restaura por OT/SKU/venta y no recalcula reparto."""
    batch_key = _picking_clean(batch_key)
    if not batch_key:
        return []
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    entities: list[dict] = []
    try:
        ots = conn.execute(
            """SELECT po.ot_code,pk.name AS picker_name,po.status,po.created_at,po.closed_at,
                      COALESCE(po.model,'') AS model,COALESCE(po.batch_key,'') AS batch_key,
                      COALESCE(po.batch_label,'') AS batch_label
                 FROM picking_ots po JOIN pickers pk ON pk.id=po.picker_id
                WHERE po.batch_key=? ORDER BY po.id""",
            (batch_key,),
        ).fetchall()
        ot_codes = [_picking_clean(r["ot_code"]) for r in ots]
        for r in ots:
            entities.append({"entity": "ot", **dict(r)})
        if not ot_codes:
            return entities
        qmarks = ",".join("?" for _ in ot_codes)

        orders = conn.execute(
            f"""SELECT DISTINCT o.ml_order_id,o.buyer,o.created_at
                  FROM ot_orders oo JOIN picking_ots po ON po.id=oo.ot_id JOIN orders o ON o.id=oo.order_id
                 WHERE po.ot_code IN ({qmarks}) ORDER BY o.id""",
            ot_codes,
        ).fetchall()
        for r in orders:
            entities.append({"entity": "order", **dict(r)})

        order_ids = [_picking_clean(r["ml_order_id"]) for r in orders]
        if order_ids:
            oq = ",".join("?" for _ in order_ids)
            rows = conn.execute(
                f"""SELECT o.ml_order_id,oi.sku_ml,oi.title_ml,oi.title_tec,oi.qty
                      FROM order_items oi JOIN orders o ON o.id=oi.order_id
                     WHERE o.ml_order_id IN ({oq}) ORDER BY oi.id""",
                order_ids,
            ).fetchall()
            for r in rows:
                entities.append({"entity": "order_item", **dict(r)})

        rows = conn.execute(
            f"""SELECT po.ot_code,o.ml_order_id
                  FROM ot_orders oo JOIN picking_ots po ON po.id=oo.ot_id JOIN orders o ON o.id=oo.order_id
                 WHERE po.ot_code IN ({qmarks}) ORDER BY oo.id""",
            ot_codes,
        ).fetchall()
        for r in rows:
            entities.append({"entity": "ot_order", **dict(r)})

        rows = conn.execute(
            f"""SELECT po.ot_code,pt.sku_ml,pt.title_ml,pt.title_tec,pt.qty_total,pt.qty_picked,pt.status,
                       pt.decided_at,pt.confirm_mode,COALESCE(pt.defer_rank,0) AS defer_rank,pt.defer_at,
                       COALESCE(pt.family,'') AS family
                  FROM picking_tasks pt JOIN picking_ots po ON po.id=pt.ot_id
                 WHERE po.ot_code IN ({qmarks}) ORDER BY pt.id""",
            ot_codes,
        ).fetchall()
        for r in rows:
            entities.append({"entity": "task", **dict(r)})

        rows = conn.execute(
            f"""SELECT po.ot_code,pi.sku_ml,pi.qty_total,pi.qty_picked,pi.qty_missing,pi.reason,
                       COALESCE(pi.note,'') AS note,pi.created_at
                  FROM picking_incidences pi JOIN picking_ots po ON po.id=pi.ot_id
                 WHERE po.ot_code IN ({qmarks}) ORDER BY pi.id""",
            ot_codes,
        ).fetchall()
        for r in rows:
            entities.append({"entity": "incidence", **dict(r)})

        rows = conn.execute(
            f"""SELECT po.ot_code,ct.sku_ml,ct.title_ml,ct.title_tec,ct.qty_total,ct.created_at
                  FROM cortes_tasks ct JOIN picking_ots po ON po.id=ct.ot_id
                 WHERE po.ot_code IN ({qmarks}) ORDER BY ct.id""",
            ot_codes,
        ).fetchall()
        for r in rows:
            entities.append({"entity": "corte", **dict(r)})
    finally:
        conn.close()
    return entities


def _chunk_picking_entities(entities: list[dict], max_bytes: int = PICKING_SNAPSHOT_MAX_JSON_BYTES) -> list[list[dict]]:
    chunks: list[list[dict]] = []
    current: list[dict] = []
    current_size = 2
    for entity in entities:
        encoded = json.dumps(entity, ensure_ascii=False, default=str, separators=(",", ":")).encode("utf-8")
        item_size = len(encoded) + 1
        if current and current_size + item_size > max(8000, int(max_bytes)):
            chunks.append(current)
            current = []
            current_size = 2
        current.append(entity)
        current_size += item_size
    if current or not chunks:
        chunks.append(current)
    return chunks


def queue_picking_batch_snapshot(batch_key: str, motivo: str = "AUTO", include_lote_created: bool = False) -> list[int]:
    """Guarda estructura y progreso actual del lote en chunks seguros para Sheets."""
    ctx = _picking_batch_context(batch_key)
    if not ctx:
        return []
    entities = _picking_entity_rows_for_batch(batch_key)
    tasks = [x for x in entities if x.get("entity") == "task"]
    cortes = [x for x in entities if x.get("entity") == "corte"]
    total_units = sum(int(x.get("qty_total") or 0) for x in tasks + cortes)
    stable = json.dumps(entities, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))
    snapshot_hash = hashlib.sha256(stable.encode("utf-8")).hexdigest()
    chunks = _chunk_picking_entities(entities)
    ts = now_iso()
    batch_label = _picking_clean(ctx.get("batch_label")) or batch_key
    base = {
        "lote_id": batch_key,
        "lote_nombre": batch_label,
        "backup_lote_key": batch_key,
        "lote_created_at": _picking_clean(ctx.get("created_at")),
        "archivo": _picking_clean(ctx.get("source_label")),
        "hoja": "PICKING",
        "model": _picking_clean(ctx.get("model")),
        "picker_count": int(ctx.get("picker_count") or 0),
        "picker_names": _picking_clean(ctx.get("picker_names")),
        "created_at": ts,
    }
    events: list[tuple[str, dict]] = []
    if include_lote_created:
        status = "CERRADO" if ctx and all(
            _picking_clean(x.get("status")).upper() == "PICKED"
            for x in entities if x.get("entity") == "ot"
        ) else "ACTIVO"
        events.append(("lote_creado", {
            **base,
            "total_lineas": len(tasks),
            "total_unidades": total_units,
            "status": status,
            "snapshot_mode": "PICKING_SQLITE_CHUNKS_V1",
        }))
    for idx, items in enumerate(chunks, start=1):
        events.append(("lote_snapshot_chunk", {
            **base,
            "snapshot_kind": "PICKING_SQLITE_V1",
            "motivo_snapshot": _picking_clean(motivo) or "AUTO",
            "chunk_index": idx,
            "chunk_total": len(chunks),
            "productos_total": len(tasks),
            "unidades_total": total_units,
            "snapshot_hash": snapshot_hash,
            "items": items,
        }))
    events.append(("lote_snapshot_completo", {
        **base,
        "snapshot_kind": "PICKING_SQLITE_V1",
        "motivo_snapshot": _picking_clean(motivo) or "AUTO",
        "chunk_index": len(chunks),
        "chunk_total": len(chunks),
        "productos_total": len(tasks),
        "unidades_total": total_units,
        "snapshot_hash": snapshot_hash,
    }))
    return enqueue_picking_backup_events_batch(events)


def _picking_task_payload(task_id: int) -> dict:
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            """SELECT pt.id,po.batch_key,po.batch_label,po.ot_code,pk.name AS picker_name,
                      pt.sku_ml,pt.title_ml,pt.title_tec,pt.qty_total,pt.qty_picked,pt.status,
                      pt.decided_at,pt.confirm_mode,COALESCE(pt.defer_rank,0) AS defer_rank,
                      pt.defer_at,COALESCE(pt.family,'') AS family,po.created_at AS lote_created_at
                 FROM picking_tasks pt JOIN picking_ots po ON po.id=pt.ot_id
                 JOIN pickers pk ON pk.id=po.picker_id WHERE pt.id=?""",
            (int(task_id),),
        ).fetchone()
        if not row or not _picking_clean(row["batch_key"]):
            return {}
        d = dict(row)
        batch_key = _picking_clean(d.get("batch_key"))
        return {
            **d,
            "lote_id": batch_key,
            "lote_nombre": _picking_clean(d.get("batch_label")) or batch_key,
            "backup_lote_key": batch_key,
            "created_at": now_iso(),
        }
    finally:
        conn.close()


def queue_picking_task_state(task_id: int) -> int | None:
    payload = _picking_task_payload(task_id)
    return enqueue_picking_backup_event("picking_task_state", payload) if payload else None


def _picking_incidence_payload(incidence_id: int) -> dict:
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            """SELECT pi.id,po.batch_key,po.batch_label,po.ot_code,pk.name AS picker_name,
                      pi.sku_ml,pi.qty_total,pi.qty_picked,pi.qty_missing,pi.reason,
                      COALESCE(pi.note,'') AS note,pi.created_at AS incidence_created_at,
                      po.created_at AS lote_created_at
                 FROM picking_incidences pi JOIN picking_ots po ON po.id=pi.ot_id
                 JOIN pickers pk ON pk.id=po.picker_id WHERE pi.id=?""",
            (int(incidence_id),),
        ).fetchone()
        if not row or not _picking_clean(row["batch_key"]):
            return {}
        d = dict(row)
        batch_key = _picking_clean(d.get("batch_key"))
        d.update({
            "lote_id": batch_key,
            "lote_nombre": _picking_clean(d.get("batch_label")) or batch_key,
            "backup_lote_key": batch_key,
            "created_at": now_iso(),
        })
        return d
    finally:
        conn.close()


def queue_picking_incidence_state(incidence_id: int) -> int | None:
    payload = _picking_incidence_payload(incidence_id)
    return enqueue_picking_backup_event("picking_incidence_state", payload) if payload else None


def _picking_ot_payload(ot_id: int) -> dict:
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            """SELECT po.id,po.batch_key,po.batch_label,po.ot_code,pk.name AS picker_name,
                      po.status,po.created_at AS ot_created_at,po.closed_at,COALESCE(po.model,'') AS model
                 FROM picking_ots po JOIN pickers pk ON pk.id=po.picker_id WHERE po.id=?""",
            (int(ot_id),),
        ).fetchone()
        if not row or not _picking_clean(row["batch_key"]):
            return {}
        d = dict(row)
        batch_key = _picking_clean(d.get("batch_key"))
        d.update({
            "lote_id": batch_key,
            "lote_nombre": _picking_clean(d.get("batch_label")) or batch_key,
            "backup_lote_key": batch_key,
            "created_at": now_iso(),
        })
        return d
    finally:
        conn.close()


def queue_picking_ot_state(ot_id: int) -> int | None:
    payload = _picking_ot_payload(ot_id)
    return enqueue_picking_backup_event("picking_ot_state", payload) if payload else None


def queue_picking_batch_closed_if_complete(batch_key: str):
    batch_key = _picking_clean(batch_key)
    if not batch_key:
        return
    ctx = _picking_batch_context(batch_key)
    if not ctx:
        return
    try:
        with db_conn(commit=False) as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM picking_ots WHERE batch_key=? AND status<>'PICKED'",
                (batch_key,),
            ).fetchone()
        if int((row[0] if row else 0) or 0) == 0:
            enqueue_picking_backup_event("lote_cerrado", {
                "lote_id": batch_key,
                "lote_nombre": _picking_clean(ctx.get("batch_label")) or batch_key,
                "backup_lote_key": batch_key,
                "lote_created_at": _picking_clean(ctx.get("created_at")),
                "archivo": _picking_clean(ctx.get("source_label")),
                "hoja": "PICKING",
                "status": "CERRADO",
                "usuario": "SISTEMA",
                "created_at": now_iso(),
            })
    except Exception:
        pass


def _read_picking_sheets_json(params: dict, timeout: int = 40, attempts: int = 3) -> tuple[bool, dict, str]:
    url = get_picking_backup_webhook_url()
    if not url:
        return False, {}, "No hay webhook de respaldo configurado."
    last_error = ""
    for attempt in range(max(1, int(attempts))):
        try:
            resp = requests.get(url, params=params, timeout=(5, int(timeout)), allow_redirects=True)
            text = resp.text or ""
            if not (200 <= int(resp.status_code) < 300):
                raise RuntimeError(f"HTTP {resp.status_code}: {text[:500]}")
            data = resp.json()
            if data.get("ok") is not True:
                return False, data if isinstance(data, dict) else {}, f"Apps Script respondió error: {text[:500]}"
            return True, data, "OK"
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            if attempt + 1 < max(1, int(attempts)):
                time.sleep(0.6 + attempt * 0.8)
    return False, {}, last_error


def get_picking_backup_lotes_from_sheets() -> tuple[bool, list[dict], str]:
    ok, data, msg = _read_picking_sheets_json({"action": "lotes"}, timeout=35, attempts=2)
    if not ok:
        return False, [], msg
    rows = []
    for raw in data.get("lotes") or []:
        r = dict(raw or {})
        key = _picking_clean(r.get("backup_lote_key")) or _picking_clean(r.get("lote_id"))
        if not key.startswith("PK-"):
            continue
        r["backup_lote_key"] = key
        rows.append(r)
    rows.sort(key=lambda r: _picking_clean(r.get("ultimo_evento") or r.get("created_at")), reverse=True)
    return True, rows, f"Lotes Picking disponibles: {len(rows)}"


def get_picking_backup_events_from_sheets(batch_key: str, max_pages: int = 120) -> tuple[bool, list[dict], str]:
    batch_key = _picking_clean(batch_key)
    if not batch_key:
        return False, [], "Lote sin batch_key."
    events: list[dict] = []
    cursor = ""
    seen = set()
    for page in range(max(1, int(max_pages))):
        params = {
            "action": "events",
            "backup_lote_key": batch_key,
            "lote_id": batch_key,
            "page_size": 750,
            "scan_rows": 10000,
        }
        if cursor:
            params["cursor"] = cursor
        ok, data, msg = _read_picking_sheets_json(params, timeout=45, attempts=3)
        if not ok:
            return False, events, msg
        events.extend(data.get("events") or [])
        nxt = _picking_clean(data.get("next_cursor"))
        if not nxt:
            return True, events, f"Eventos leídos: {len(events)}"
        if nxt in seen:
            return False, events, "Apps Script repitió cursor; rescate detenido por seguridad."
        seen.add(nxt)
        cursor = nxt
    return False, events, f"Rescate excedió {max_pages} páginas."


def _normalize_picking_sheet_event(raw: dict) -> dict:
    out = dict(raw or {})
    raw_json = out.get("raw_json")
    if raw_json:
        try:
            parsed = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
            if isinstance(parsed, dict):
                out.update(parsed)
        except Exception:
            pass
    return out


def _picking_event_ts(ev: dict) -> str:
    return _picking_clean(ev.get("created_at")) or _picking_clean(ev.get("queued_at")) or _picking_clean(ev.get("received_at"))


def _dedupe_picking_sheet_events(events: list[dict]) -> list[dict]:
    seen = set()
    out = []
    for raw in events or []:
        ev = _normalize_picking_sheet_event(raw)
        key = _picking_clean(ev.get("event_key"))
        uid = _picking_clean(ev.get("event_uid"))
        ident = f"KEY:{key}" if key else (f"UID:{uid}" if uid else "SEM:" + "|".join([
            _picking_clean(ev.get("event_type")), _picking_event_ts(ev),
            _picking_clean(ev.get("backup_lote_key")), _picking_clean(ev.get("snapshot_hash")),
            _picking_clean(ev.get("chunk_index")), _picking_clean(ev.get("ot_code")),
            _picking_clean(ev.get("sku_ml")), _picking_clean(ev.get("status")),
            _picking_clean(ev.get("incidence_created_at")),
        ]))
        if ident in seen:
            continue
        seen.add(ident)
        out.append(ev)
    out.sort(key=lambda x: (_picking_event_ts(x), _picking_clean(x.get("event_uid"))))
    return out


def _select_latest_picking_snapshot(events: list[dict]) -> tuple[list[dict], str, str, int]:
    groups: dict[str, dict] = {}
    for ev in events:
        if _picking_clean(ev.get("event_type")).lower() != "lote_snapshot_chunk":
            continue
        if _picking_clean(ev.get("snapshot_kind")) != "PICKING_SQLITE_V1":
            continue
        snap_hash = _picking_clean(ev.get("snapshot_hash"))
        if not snap_hash:
            continue
        try:
            idx = int(ev.get("chunk_index") or 0)
            total = int(ev.get("chunk_total") or 0)
        except Exception:
            continue
        if idx <= 0 or total <= 0:
            continue
        g = groups.setdefault(snap_hash, {"chunks": {}, "total": total, "ts": "", "order": 0})
        g["chunks"][idx] = ev
        g["total"] = max(int(g.get("total") or 0), total)
        g["ts"] = max(_picking_clean(g.get("ts")), _picking_event_ts(ev))
        try:
            g["order"] = max(int(g.get("order") or 0), int(ev.get("queue_id") or 0))
        except Exception:
            pass
    candidates = []
    for snap_hash, g in groups.items():
        total = int(g.get("total") or 0)
        if total > 0 and all(i in g["chunks"] for i in range(1, total + 1)):
            candidates.append((_picking_clean(g.get("ts")), int(g.get("order") or 0), snap_hash, g))
    if not candidates:
        return [], "", "", 0
    ts, snap_order, snap_hash, g = max(candidates, key=lambda x: (x[0], x[1], x[2]))
    entities: list[dict] = []
    for idx in range(1, int(g["total"]) + 1):
        items = g["chunks"][idx].get("items") or []
        if isinstance(items, list):
            entities.extend([dict(x) for x in items if isinstance(x, dict)])
    return entities, snap_hash, ts, int(snap_order or 0)


def _delete_local_picking_batch(conn, batch_key: str):
    rows = conn.execute("SELECT id FROM picking_ots WHERE batch_key=?", (batch_key,)).fetchall()
    ot_ids = [int(r[0]) for r in rows]
    if not ot_ids:
        return
    q = ",".join("?" for _ in ot_ids)
    order_rows = conn.execute(f"SELECT DISTINCT order_id FROM ot_orders WHERE ot_id IN ({q})", ot_ids).fetchall()
    order_ids = [int(r[0]) for r in order_rows]
    conn.execute(f"DELETE FROM picking_incidences WHERE ot_id IN ({q})", ot_ids)
    conn.execute(f"DELETE FROM cortes_tasks WHERE ot_id IN ({q})", ot_ids)
    conn.execute(f"DELETE FROM picking_tasks WHERE ot_id IN ({q})", ot_ids)
    conn.execute(f"DELETE FROM ot_orders WHERE ot_id IN ({q})", ot_ids)
    picker_rows = conn.execute(f"SELECT DISTINCT picker_id FROM picking_ots WHERE id IN ({q})", ot_ids).fetchall()
    picker_ids = [int(r[0]) for r in picker_rows]
    conn.execute(f"DELETE FROM picking_ots WHERE id IN ({q})", ot_ids)
    for oid in order_ids:
        ref = conn.execute("SELECT 1 FROM ot_orders WHERE order_id=? LIMIT 1", (oid,)).fetchone()
        if not ref:
            conn.execute("DELETE FROM order_items WHERE order_id=?", (oid,))
            conn.execute("DELETE FROM orders WHERE id=?", (oid,))
    for pid in picker_ids:
        ref = conn.execute("SELECT 1 FROM picking_ots WHERE picker_id=? LIMIT 1", (pid,)).fetchone()
        if not ref:
            conn.execute("DELETE FROM pickers WHERE id=?", (pid,))


def restore_picking_batch_from_sheets(batch_key: str, replace_existing: bool = True) -> tuple[bool, str]:
    ok, raw_events, msg = get_picking_backup_events_from_sheets(batch_key)
    if not ok:
        return False, msg
    events = _dedupe_picking_sheet_events(raw_events)
    entities, snap_hash, snapshot_ts, snapshot_order = _select_latest_picking_snapshot(events)
    if not entities:
        return False, "No existe un snapshot completo PICKING_SQLITE_V1 para este lote."

    ots = [x for x in entities if x.get("entity") == "ot"]
    if not ots:
        return False, "Snapshot inválido: no contiene OTs."
    batch_label = _picking_clean(ots[0].get("batch_label")) or batch_key

    try:
        conn = get_conn()
        c = conn.cursor()
        c.execute("BEGIN IMMEDIATE")
        if replace_existing:
            _delete_local_picking_batch(conn, batch_key)

        picker_id_by_name = {}
        ot_id_by_code = {}
        for e in ots:
            pname = _picking_clean(e.get("picker_name"))
            if not pname:
                continue
            c.execute("INSERT OR IGNORE INTO pickers(name) VALUES (?)", (pname,))
            pid_row = c.execute("SELECT id FROM pickers WHERE name=?", (pname,)).fetchone()
            if not pid_row:
                continue
            pid = int(pid_row[0])
            picker_id_by_name[pname] = pid
            ot_code = _picking_clean(e.get("ot_code"))
            if not ot_code:
                continue
            c.execute(
                """INSERT OR REPLACE INTO picking_ots
                   (id,ot_code,picker_id,status,created_at,closed_at,model,batch_key,batch_label)
                   VALUES ((SELECT id FROM picking_ots WHERE ot_code=?),?,?,?,?,?,?,?,?)""",
                (
                    ot_code, ot_code, pid, _picking_clean(e.get("status")) or "OPEN",
                    _picking_clean(e.get("created_at")) or now_iso(), e.get("closed_at"),
                    _picking_clean(e.get("model")) or "SKU", batch_key,
                    _picking_clean(e.get("batch_label")) or batch_label,
                ),
            )
            row = c.execute("SELECT id FROM picking_ots WHERE ot_code=?", (ot_code,)).fetchone()
            if row:
                ot_id_by_code[ot_code] = int(row[0])

        order_id_by_ml = {}
        for e in [x for x in entities if x.get("entity") == "order"]:
            mlid = _picking_clean(e.get("ml_order_id"))
            if not mlid:
                continue
            c.execute("INSERT OR IGNORE INTO orders(ml_order_id,buyer,created_at) VALUES (?,?,?)", (mlid, e.get("buyer"), e.get("created_at") or now_iso()))
            c.execute("UPDATE orders SET buyer=?,created_at=? WHERE ml_order_id=?", (e.get("buyer"), e.get("created_at") or now_iso(), mlid))
            row = c.execute("SELECT id FROM orders WHERE ml_order_id=?", (mlid,)).fetchone()
            if row:
                order_id_by_ml[mlid] = int(row[0])
        for oid in order_id_by_ml.values():
            c.execute("DELETE FROM order_items WHERE order_id=?", (oid,))
        for e in [x for x in entities if x.get("entity") == "order_item"]:
            mlid = _picking_clean(e.get("ml_order_id"))
            oid = order_id_by_ml.get(mlid)
            if not oid:
                continue
            c.execute(
                "INSERT INTO order_items(order_id,sku_ml,title_ml,title_tec,qty) VALUES (?,?,?,?,?)",
                (oid, e.get("sku_ml"), e.get("title_ml"), e.get("title_tec"), int(e.get("qty") or 0)),
            )
        for e in [x for x in entities if x.get("entity") == "ot_order"]:
            otid = ot_id_by_code.get(_picking_clean(e.get("ot_code")))
            oid = order_id_by_ml.get(_picking_clean(e.get("ml_order_id")))
            if otid and oid:
                c.execute("INSERT INTO ot_orders(ot_id,order_id) VALUES (?,?)", (otid, oid))
        for e in [x for x in entities if x.get("entity") == "task"]:
            otid = ot_id_by_code.get(_picking_clean(e.get("ot_code")))
            if not otid:
                continue
            c.execute(
                """INSERT INTO picking_tasks
                   (ot_id,sku_ml,title_ml,title_tec,qty_total,qty_picked,status,decided_at,confirm_mode,defer_rank,defer_at,family)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    otid, e.get("sku_ml"), e.get("title_ml"), e.get("title_tec"), int(e.get("qty_total") or 0),
                    int(e.get("qty_picked") or 0), _picking_clean(e.get("status")) or "PENDING",
                    e.get("decided_at"), e.get("confirm_mode"), int(e.get("defer_rank") or 0),
                    e.get("defer_at"), e.get("family"),
                ),
            )
        for e in [x for x in entities if x.get("entity") == "incidence"]:
            otid = ot_id_by_code.get(_picking_clean(e.get("ot_code")))
            if not otid:
                continue
            c.execute(
                """INSERT INTO picking_incidences
                   (ot_id,sku_ml,qty_total,qty_picked,qty_missing,reason,note,created_at)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (otid, e.get("sku_ml"), int(e.get("qty_total") or 0), int(e.get("qty_picked") or 0),
                 int(e.get("qty_missing") or 0), e.get("reason"), e.get("note"), e.get("created_at") or now_iso()),
            )
        for e in [x for x in entities if x.get("entity") == "corte"]:
            otid = ot_id_by_code.get(_picking_clean(e.get("ot_code")))
            if not otid:
                continue
            c.execute(
                "INSERT INTO cortes_tasks(ot_id,sku_ml,title_ml,title_tec,qty_total,created_at) VALUES (?,?,?,?,?,?)",
                (otid, e.get("sku_ml"), e.get("title_ml"), e.get("title_tec"), int(e.get("qty_total") or 0), e.get("created_at") or now_iso()),
            )

        # Aplicar sólo eventos posteriores al snapshot elegido.
        for ev in events:
            ev_ts = _picking_event_ts(ev)
            try:
                ev_order = int(ev.get("queue_id") or 0)
            except Exception:
                ev_order = 0
            if snapshot_ts and ev_ts:
                if ev_ts < snapshot_ts:
                    continue
                if ev_ts == snapshot_ts and snapshot_order and ev_order and ev_order <= snapshot_order:
                    continue
            et = _picking_clean(ev.get("event_type")).lower()
            if et == "picking_task_state":
                ot_code = _picking_clean(ev.get("ot_code"))
                sku = _picking_clean(ev.get("sku_ml"))
                otid = ot_id_by_code.get(ot_code)
                if otid and sku:
                    c.execute(
                        """UPDATE picking_tasks SET qty_picked=?,status=?,decided_at=?,confirm_mode=?,defer_rank=?,defer_at=?,family=?
                           WHERE ot_id=? AND sku_ml=?""",
                        (int(ev.get("qty_picked") or 0), _picking_clean(ev.get("status")) or "PENDING",
                         ev.get("decided_at"), ev.get("confirm_mode"), int(ev.get("defer_rank") or 0), ev.get("defer_at"),
                         ev.get("family"), otid, sku),
                    )
            elif et == "picking_incidence_state":
                ot_code = _picking_clean(ev.get("ot_code"))
                otid = ot_id_by_code.get(ot_code)
                if otid:
                    exists = c.execute(
                        """SELECT 1 FROM picking_incidences WHERE ot_id=? AND sku_ml=? AND reason=? AND created_at=? LIMIT 1""",
                        (otid, ev.get("sku_ml"), ev.get("reason"), ev.get("incidence_created_at")),
                    ).fetchone()
                    if not exists:
                        c.execute(
                            """INSERT INTO picking_incidences(ot_id,sku_ml,qty_total,qty_picked,qty_missing,reason,note,created_at)
                               VALUES (?,?,?,?,?,?,?,?)""",
                            (otid, ev.get("sku_ml"), int(ev.get("qty_total") or 0), int(ev.get("qty_picked") or 0),
                             int(ev.get("qty_missing") or 0), ev.get("reason"), ev.get("note"), ev.get("incidence_created_at") or _picking_event_ts(ev) or now_iso()),
                        )
            elif et == "picking_ot_state":
                ot_code = _picking_clean(ev.get("ot_code"))
                otid = ot_id_by_code.get(ot_code)
                if otid:
                    c.execute("UPDATE picking_ots SET status=?,closed_at=? WHERE id=?", (_picking_clean(ev.get("status")) or "OPEN", ev.get("closed_at"), otid))
            elif et == "lote_cerrado":
                c.execute("UPDATE picking_ots SET status='PICKED',closed_at=COALESCE(closed_at,?) WHERE batch_key=?", (_picking_event_ts(ev) or now_iso(), batch_key))

        conn.commit()
        conn.close()
        _picking_meta_set("intentional_reset", "")
        _picking_meta_set("last_recovery_at", now_iso())
        return True, f"{batch_label}: restaurado desde Sheets con snapshot {snap_hash[:12]}."
    except Exception as exc:
        try:
            conn.rollback()
            conn.close()
        except Exception:
            pass
        return False, f"No se pudo restaurar {batch_key}: {type(exc).__name__}: {exc}"


def _picking_local_is_empty() -> bool:
    try:
        with db_conn(commit=False) as conn:
            row = conn.execute("SELECT COUNT(*) FROM picking_ots").fetchone()
        return int((row[0] if row else 0) or 0) == 0
    except Exception:
        return True


def _claim_picking_recovery_lease(owner: str, lease_seconds: int = 300) -> bool:
    now_epoch = time.time()
    try:
        conn = get_conn()
        c = conn.cursor()
        c.execute("BEGIN IMMEDIATE")
        row_owner = c.execute("SELECT value FROM picking_sync_meta WHERE key='recovery_owner'").fetchone()
        row_until = c.execute("SELECT value FROM picking_sync_meta WHERE key='recovery_until'").fetchone()
        cur_owner = _picking_clean(row_owner[0]) if row_owner else ""
        try:
            cur_until = float(row_until[0]) if row_until and row_until[0] not in (None, "") else 0.0
        except Exception:
            cur_until = 0.0
        if cur_owner and cur_owner != owner and cur_until > now_epoch:
            conn.rollback(); conn.close(); return False
        until = str(now_epoch + max(60, int(lease_seconds)))
        c.execute("""INSERT INTO picking_sync_meta(key,value,updated_at) VALUES ('recovery_owner',?,?)
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at""", (owner, now_iso()))
        c.execute("""INSERT INTO picking_sync_meta(key,value,updated_at) VALUES ('recovery_until',?,?)
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at""", (until, now_iso()))
        conn.commit(); conn.close(); return True
    except Exception:
        try:
            conn.rollback(); conn.close()
        except Exception:
            pass
        return False


def _release_picking_recovery_lease(owner: str):
    try:
        with db_conn(commit=True) as conn:
            row = conn.execute("SELECT value FROM picking_sync_meta WHERE key='recovery_owner'").fetchone()
            if row and _picking_clean(row[0]) == owner:
                conn.execute("UPDATE picking_sync_meta SET value='',updated_at=? WHERE key='recovery_owner'", (now_iso(),))
                conn.execute("UPDATE picking_sync_meta SET value='0',updated_at=? WHERE key='recovery_until'", (now_iso(),))
    except Exception:
        pass


def _picking_recovery_is_active() -> bool:
    owner = _picking_meta_get("recovery_owner")
    if not owner:
        return False
    try:
        until = float(_picking_meta_get("recovery_until", "0") or 0)
    except Exception:
        until = 0.0
    return until > time.time()


def auto_restore_picking_if_database_was_lost() -> tuple[bool, str]:
    """Auto-rescate sólo para DB vacío no marcado como reinicio intencional."""
    if not _picking_local_is_empty():
        return False, "local_not_empty"
    if _picking_meta_get("intentional_reset"):
        return False, "intentional_reset"
    owner = uuid.uuid4().hex
    if not _claim_picking_recovery_lease(owner, lease_seconds=300):
        return False, "recovery_in_progress"
    try:
        ok, lotes, msg = get_picking_backup_lotes_from_sheets()
        if not ok:
            return False, msg
        active = [r for r in lotes if _picking_clean(r.get("status") or "ACTIVO").upper() not in {"CERRADO", "CLOSED", "ELIMINADO", "DELETED"}]
        if not active:
            return False, "no_active_lotes"
        restored = 0
        errors = []
        for lote in sorted(active, key=lambda r: _picking_clean(r.get("created_at") or r.get("lote_created_at"))):
            key = _picking_clean(lote.get("backup_lote_key")) or _picking_clean(lote.get("lote_id"))
            rok, rmsg = restore_picking_batch_from_sheets(key, replace_existing=True)
            if rok:
                restored += 1
            else:
                errors.append(rmsg)
        if restored:
            return True, f"Recuperados {restored} lote(s) activos desde Sheets." + ((" " + " | ".join(errors[:2])) if errors else "")
        return False, " | ".join(errors) if errors else "No se pudo restaurar ningún lote."
    finally:
        _release_picking_recovery_lease(owner)


def render_picking_backup_sidebar():
    status = get_picking_backup_status()
    pending = int(status.get("pending") or 0)
    failed = int(status.get("failed") or 0)
    with st.sidebar.expander("☁️ Respaldo Picking", expanded=False):
        if failed:
            st.error(f"{failed} evento(s) con error")
        elif pending:
            st.warning(f"{pending} evento(s) pendientes")
        else:
            st.success("Sincronizado")
        if status.get("last_sent"):
            st.caption(f"Último envío: {to_chile_display(status.get('last_sent'))}")
        if st.button("Sincronizar ahora", key="picking_sync_now_sidebar", use_container_width=True):
            flush_picking_backup_queue(limit=120, include_failed=True)
            st.rerun()


def render_picking_recovery_admin_ui():
    with st.expander("☁️ Respaldo automático / Rescate desde Sheets", expanded=False):
        status = get_picking_backup_status()
        a, b, c = st.columns(3)
        a.metric("Pendientes", int(status.get("pending") or 0))
        b.metric("Enviados", int(status.get("sent") or 0))
        c.metric("Con error", int(status.get("failed") or 0))
        col1, col2 = st.columns(2)
        if col1.button("Sincronizar cola", key="adm_sync_picking_backup"):
            flush_picking_backup_queue(limit=250, include_failed=True)
            st.rerun()
        refresh = col2.button("Buscar lotes en Sheets", key="adm_refresh_picking_lotes")
        if refresh:
            ok, rows, msg = get_picking_backup_lotes_from_sheets()
            st.session_state["_picking_sheet_lotes_admin"] = rows if ok else []
            st.session_state["_picking_sheet_lotes_admin_msg"] = msg
        rows = st.session_state.get("_picking_sheet_lotes_admin", None)
        msg = st.session_state.get("_picking_sheet_lotes_admin_msg", "")
        if msg:
            st.caption(msg)
        if rows is None:
            st.info("Pulsa **Buscar lotes en Sheets** sólo cuando necesites un rescate manual.")
            return
        if not rows:
            st.info("No hay lotes Picking recuperables en Sheets.")
            return
        options = []
        by_label = {}
        for r in rows:
            key = _picking_clean(r.get("backup_lote_key")) or _picking_clean(r.get("lote_id"))
            label = f"{_picking_clean(r.get('lote_nombre')) or key} · {_picking_clean(r.get('status')) or 'ACTIVO'} · {key}"
            options.append(label)
            by_label[label] = key
        selected = st.selectbox("Lote a recuperar", options, key="adm_picking_restore_select")
        if st.button("Restaurar lote seleccionado", type="primary", key="adm_picking_restore_btn"):
            rok, rmsg = restore_picking_batch_from_sheets(by_label[selected], replace_existing=True)
            if rok:
                st.success(rmsg)
                st.session_state.pop("selected_picker", None)
                st.rerun()
            else:
                st.error(rmsg)


# =========================
# BACKUP/RESTORE POR MÓDULO (SQLite parcial)
# =========================
def _db_table_exists(conn, table: str) -> bool:
    try:
        row = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?;", (table,)).fetchone()
        return bool(row)
    except Exception:
        return False

def _export_tables_to_db_bytes(tables: list[str]) -> bytes:
    """Exporta SOLO las tablas indicadas a un .db (bytes). No toca el DB actual."""
    import tempfile
    conn_src = get_conn()
    csrc = conn_src.cursor()
    # Crear DB temporal
    fd, tmp_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    conn_out = sqlite3.connect(tmp_path, check_same_thread=False)
    cout = conn_out.cursor()
    try:
        for tname in tables:
            if not _db_table_exists(conn_src, tname):
                continue
            row = csrc.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?;", (tname,)).fetchone()
            create_sql = row[0] if row and row[0] else None
            if not create_sql:
                continue
            cout.execute(create_sql)
            rows = csrc.execute(f"SELECT * FROM {tname};").fetchall()
            if rows:
                ncols = len(rows[0])
                ph = ",".join(["?"] * ncols)
                cout.executemany(f"INSERT INTO {tname} VALUES ({ph});", rows)
        conn_out.commit()
        conn_out.close()
        conn_src.close()
        with open(tmp_path, "rb") as f:
            data = f.read()
        return data
    finally:
        try:
            conn_out.close()
        except Exception:
            pass
        try:
            conn_src.close()
        except Exception:
            pass
        try:
            os.remove(tmp_path)
        except Exception:
            pass

def _restore_tables_from_db_bytes(db_bytes: bytes, tables: list[str]) -> tuple[bool, str|None]:
    """Restaura SOLO las tablas indicadas desde un .db (bytes). Mantiene el resto intacto."""
    import tempfile
    # Guardar uploaded db a temp
    fd, up_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    with open(up_path, "wb") as f:
        f.write(db_bytes)

    conn_src = sqlite3.connect(up_path, check_same_thread=False)
    csrc = conn_src.cursor()
    conn_dst = get_conn()
    cdst = conn_dst.cursor()

    try:
        # Validación mínima: que exista al menos 1 de las tablas esperadas
        any_ok = False
        for tname in tables:
            if _db_table_exists(conn_src, tname):
                any_ok = True
                break
        if not any_ok:
            return False, "El respaldo no contiene las tablas esperadas para este módulo."

        # Transacción de reemplazo parcial
        cdst.execute("BEGIN;")
        for tname in tables:
            if not _db_table_exists(conn_src, tname):
                continue

            # Leer schema desde respaldo
            row = csrc.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?;", (tname,)).fetchone()
            create_sql = row[0] if row and row[0] else None
            if not create_sql:
                continue

            # Reemplazar tabla
            cdst.execute(f"DROP TABLE IF EXISTS {tname};")
            cdst.execute(create_sql)

            # Copiar filas
            rows = csrc.execute(f"SELECT * FROM {tname};").fetchall()
            if rows:
                ncols = len(rows[0])
                ph = ",".join(["?"] * ncols)
                cdst.executemany(f"INSERT INTO {tname} VALUES ({ph});", rows)

        conn_dst.commit()
        return True, None
    except Exception as e:
        try:
            conn_dst.rollback()
        except Exception:
            pass
        return False, str(e)
    finally:
        try:
            conn_src.close()
        except Exception:
            pass
        try:
            conn_dst.close()
        except Exception:
            pass
        try:
            os.remove(up_path)
        except Exception:
            pass

def _render_module_backup_ui(scope_key: str, scope_label: str, tables: list[str]):
    """UI para respaldar/restaurar SOLO un módulo (tablas específicas)."""
    with st.expander(f"💾 Respaldo / Restauración — {scope_label}", expanded=False):
        st.caption(
            "Este respaldo es SOLO de este módulo (tablas específicas). "
            "No toca datos de otros módulos. "
            "Nota: el mapa común de códigos (sku_barcodes) no se incluye aquí."
        )
        # Password gate sólo para acciones críticas
        pwd2 = st.text_input("Contraseña admin", type="password", key=f"pwd_{scope_key}")
        if pwd2 != ADMIN_PASSWORD:
            st.info("Ingresa la contraseña para habilitar respaldo/restauración.")
            return

        # Backup
        try:
            data = _export_tables_to_db_bytes(tables)
            st.download_button(
                f"⬇️ Descargar respaldo ({scope_key}.db)",
                data=data,
                file_name=f"aurora_{scope_key}.db",
                mime="application/octet-stream",
                use_container_width=True,
                key=f"dl_{scope_key}",
            )
        except Exception as e:
            st.warning(f"No se pudo preparar el respaldo: {e}")

        st.divider()

        up = st.file_uploader(
            f"⬆️ Restaurar respaldo de {scope_label} (.db)",
            type=["db"],
            key=f"up_{scope_key}",
        )
        col1, col2 = st.columns([2, 1])
        with col1:
            confirm = st.text_input("Escribe RESTAURAR para confirmar", value="", key=f"cf_{scope_key}")
        with col2:
            do = st.button(
                "♻️ Restaurar",
                type="primary",
                disabled=not (up and confirm.strip().upper() == "RESTAURAR"),
                key=f"do_{scope_key}",
            )
        if do and up is not None:
            ok, err = _restore_tables_from_db_bytes(up.getvalue(), tables)
            if ok:
                st.success("✅ Restaurado. Recargando…")
                st.rerun()
            else:
                st.error(f"No se pudo restaurar: {err}")





def force_tel_keyboard(label: str):
    """Fuerza teclado numérico tipo 'teléfono' para el input con aria-label=label."""
    safe = label.replace("\\", "\\\\").replace('"', '\\"')
    components.html(
        f"""
        <script>
        (function() {{
          const label = "{safe}";
          let tries = 0;
          function apply() {{
            const inputs = window.parent.document.querySelectorAll('input[aria-label="' + label + '"]');
            if (!inputs || inputs.length === 0) {{
              tries++;
              if (tries < 30) setTimeout(apply, 200);
              return;
            }}
            inputs.forEach((el) => {{
              try {{
                el.setAttribute('type', 'tel');
                el.setAttribute('inputmode', 'numeric');
                el.setAttribute('pattern', '[0-9]*');
                el.setAttribute('autocomplete', 'off');
              }} catch (e) {{}}
            }});
          }}
          apply();
          setTimeout(apply, 500);
          setTimeout(apply, 1200);
        }})();
        </script>
        """,
        height=0,
    )


def autofocus_input(label: str):
    """Pone foco inmediato en un input por aria-label."""
    safe = label.replace("\\", "\\\\").replace('"', '\\"')
    components.html(
        f"""
        <script>
        (function() {{
          const label = "{safe}";
          let tries = 0;
          function focusIt() {{
            const el = window.parent.document.querySelector('input[aria-label="' + label + '"]');
            if (!el) {{
              tries++;
              if (tries < 40) setTimeout(focusIt, 120);
              return;
            }}
            try {{
              el.focus();
              el.select();
            }} catch (e) {{}}
          }}
          focusIt();
          setTimeout(focusIt, 300);
          setTimeout(focusIt, 900);
        }})();
        </script>
        """,
        height=0,
    )


# =========================
# DB INIT
# =========================
def init_db():
    conn = get_conn()
    c = conn.cursor()

    # --- FLEX/COLECTA ---
    c.execute("""
    CREATE TABLE IF NOT EXISTS orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ml_order_id TEXT UNIQUE,
        buyer TEXT,
        created_at TEXT
    );
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS order_items (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id INTEGER,
        sku_ml TEXT,
        title_ml TEXT,
        title_tec TEXT,
        qty INTEGER
    );
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS pickers (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE
    );
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS picking_ots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_code TEXT UNIQUE,
        picker_id INTEGER,
        status TEXT,
        created_at TEXT,
        closed_at TEXT
    );
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS picking_tasks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id INTEGER,
        sku_ml TEXT,
        title_ml TEXT,
        title_tec TEXT,
        qty_total INTEGER,
        qty_picked INTEGER DEFAULT 0,
        status TEXT DEFAULT 'PENDING',
        decided_at TEXT,
        confirm_mode TEXT,
        defer_rank INTEGER DEFAULT 0,
        defer_at TEXT
    );
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS picking_incidences (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id INTEGER,
        sku_ml TEXT,
        qty_total INTEGER,
        qty_picked INTEGER,
        qty_missing INTEGER,
        reason TEXT,
        note TEXT,
        created_at TEXT
    );
    """)

    # --- CORTES (rollos / corte manual) ---
    c.execute("""
    CREATE TABLE IF NOT EXISTS cortes_tasks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id INTEGER,
        sku_ml TEXT,
        title_ml TEXT,
        title_tec TEXT,
        qty_total INTEGER,
        created_at TEXT
    );
    """)


    c.execute("""
    CREATE TABLE IF NOT EXISTS ot_orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id INTEGER,
        order_id INTEGER
    );
    """)
    # Maestro EAN/SKU (común)
    # Maestro EAN/SKU (común)
    c.execute("""
    CREATE TABLE IF NOT EXISTS sku_barcodes (
        barcode TEXT PRIMARY KEY,
        sku_ml TEXT
    );
    """)

    # --- Reparación robusta de schema para sku_barcodes (BD antiguas en Streamlit Cloud) ---
    # Esta tabla se puede reconstruir desde el maestro, así que es seguro "normalizarla".
    try:
        cols = [r[1] for r in c.execute("PRAGMA table_info(sku_barcodes);").fetchall()]
        cols_set = set(cols or [])
        if "barcode" not in cols_set:
            # Algunos DB viejos tenían 'ean' u otro nombre: recrear
            c.execute("ALTER TABLE sku_barcodes RENAME TO sku_barcodes_old;")
            c.execute("CREATE TABLE IF NOT EXISTS sku_barcodes (barcode TEXT PRIMARY KEY, sku_ml TEXT);")
        else:
            # Asegurar sku_ml
            if "sku_ml" not in cols_set and "sku" in cols_set:
                try:
                    c.execute("ALTER TABLE sku_barcodes ADD COLUMN sku_ml TEXT;")
                    c.execute("UPDATE sku_barcodes SET sku_ml=sku WHERE (sku_ml IS NULL OR sku_ml='');")
                except Exception:
                    pass
            cols_now = [r[1] for r in c.execute("PRAGMA table_info(sku_barcodes);").fetchall()]
            if "sku_ml" not in set(cols_now):
                # no se pudo agregar -> recrear limpia
                c.execute("ALTER TABLE sku_barcodes RENAME TO sku_barcodes_old;")
                c.execute("CREATE TABLE IF NOT EXISTS sku_barcodes (barcode TEXT PRIMARY KEY, sku_ml TEXT);")
        # Si quedó una tabla old, intentar copiar lo que se pueda
        if _db_table_exists(conn, "sku_barcodes_old"):
            old_cols = [r[1] for r in c.execute("PRAGMA table_info(sku_barcodes_old);").fetchall()]
            if "barcode" in old_cols:
                src_sku = "sku_ml" if "sku_ml" in old_cols else ("sku" if "sku" in old_cols else None)
                if src_sku:
                    try:
                        c.execute(f"INSERT OR IGNORE INTO sku_barcodes(barcode, sku_ml) SELECT barcode, {src_sku} FROM sku_barcodes_old;")
                    except Exception:
                        pass
            # no borramos old automáticamente; si quieres limpiar, se puede en un mantenimiento futuro
    except Exception:
        # Si algo falla aquí, no botamos la app; solo dejamos la tabla como esté.
        pass


    # Links / publicaciones (para ver fotos)
    c.execute("""
    CREATE TABLE IF NOT EXISTS sku_publications (
        sku_ml TEXT PRIMARY KEY,
        ml_item_id TEXT,
        title TEXT,
        link TEXT,
        image_url TEXT,
        updated_at TEXT
    );
    """)

    # Módulos activos: Picking y Sorting.

    # --- MIGRACIONES SUAVES (para BD antiguas) ---
    def _cols(table: str) -> set:
        try:
            c.execute(f"PRAGMA table_info({table});")
            return {r[1] for r in c.fetchall()}
        except Exception:
            return set()

    def _ensure_col(table: str, col: str, ddl: str):
        cols = _cols(table)
        if col in cols:
            return
        try:
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl};")
        except Exception:
            # Si falla (por locks o tablas raras), no botar la app.
            pass

        # picking_tasks (nuevas columnas para reordenar por "Surtido en venta")
    _ensure_col("picking_tasks", "defer_rank", "INTEGER DEFAULT 0")
    _ensure_col("picking_tasks", "defer_at", "TEXT")
    _ensure_col("picking_tasks", "family", "TEXT")
    _ensure_col("picking_ots", "model", "TEXT")
    _ensure_col("picking_ots", "batch_key", "TEXT")
    _ensure_col("picking_ots", "batch_label", "TEXT")
    _ensure_col("picking_incidences", "note", "TEXT")


    # sku_publications
    _ensure_col("sku_publications", "sku_ml", "TEXT")
    _ensure_col("sku_publications", "ml_item_id", "TEXT")
    _ensure_col("sku_publications", "title", "TEXT")
    _ensure_col("sku_publications", "link", "TEXT")
    _ensure_col("sku_publications", "image_url", "TEXT")
    _ensure_col("sku_publications", "updated_at", "TEXT")

    # --- Respaldo persistente PICKING (aislado del resto de módulos) ---
    c.execute("""
    CREATE TABLE IF NOT EXISTS picking_backup_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        created_at TEXT NOT NULL,
        last_attempt_at TEXT,
        sent_at TEXT
    );
    """)
    c.execute("""
    CREATE TABLE IF NOT EXISTS picking_sync_meta (
        key TEXT PRIMARY KEY,
        value TEXT,
        updated_at TEXT
    );
    """)
    try:
        c.execute("CREATE INDEX IF NOT EXISTS idx_picking_backup_queue_status_id ON picking_backup_queue(status,id)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_picking_ots_batch_key ON picking_ots(batch_key)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_picking_tasks_ot_status ON picking_tasks(ot_id,status)")
    except Exception:
        pass

    conn.commit()
    conn.close()

# =========================
# MAESTRO SKU/EAN (AUTO)
# =========================
def load_master_from_path(path: str) -> tuple[dict, dict, dict, list]:
    inv_map_sku: dict[str, str] = {}
    familia_map_sku: dict[str, str] = {}
    barcode_to_sku: dict[str, str] = {}
    conflicts: list = []

    if not path or not os.path.exists(path):
        return inv_map_sku, familia_map_sku, barcode_to_sku, conflicts

    df = pd.read_excel(path, dtype=str)
    cols = df.columns.tolist()
    lower = [str(c).strip().lower() for c in cols]

    sku_col = None
    if "sku" in lower:
        sku_col = cols[lower.index("sku")]

    tech_col = None
    for cand in ["artículo", "articulo", "descripcion", "descripción", "nombre", "producto", "detalle"]:
        if cand in lower:
            tech_col = cols[lower.index(cand)]
            break

    fam_col = None
    # columna nueva: "Familia"
    for cand in ["familia", "family"]:
        if cand in lower:
            fam_col = cols[lower.index(cand)]
            break

    barcode_col = None
    for cand in ["codigos de barras", "códigos de barras", "codigo de barras", "código de barras", "barcode", "ean", "eans"]:
        if cand in lower:
            barcode_col = cols[lower.index(cand)]
            break

    # Fallback por si el archivo no trae headers claros
    if sku_col is None or tech_col is None:
        df0 = pd.read_excel(path, header=None, dtype=str)
        if df0.shape[1] >= 2:
            a, b = df0.columns[0], df0.columns[1]
            sample = df0.head(200)

            def score(series):
                s = 0
                for v in series:
                    if re.fullmatch(r"\d{4,}", normalize_sku(v)):
                        s += 1
                return s

            sa, sb = score(sample[a]), score(sample[b])
            if sb >= sa:
                sku_col, tech_col = b, a
            else:
                sku_col, tech_col = a, b
            df = df0
            barcode_col = None
            fam_col = None

    for _, r in df.iterrows():
        sku = normalize_sku(r.get(sku_col, ""))
        if not sku:
            continue

        tech = str(r.get(tech_col, "")).strip() if tech_col is not None else ""
        if tech and tech.lower() != "nan":
            inv_map_sku[sku] = tech

        if fam_col is not None:
            fam = str(r.get(fam_col, "")).strip()
            if fam and fam.lower() != "nan":
                familia_map_sku[sku] = fam

        if barcode_col is not None:
            codes = split_barcodes(r.get(barcode_col, ""))
            for code in codes:
                if code in barcode_to_sku and barcode_to_sku[code] != sku:
                    conflicts.append((code, barcode_to_sku[code], sku))
                    continue
                barcode_to_sku[code] = sku

    return inv_map_sku, familia_map_sku, barcode_to_sku, conflicts



# Cache extra: lookup directo del título "tal cual" en el maestro (sin limpiar)
_MASTER_DF_CACHE = {"path": None, "mtime": None, "df": None}

def _load_master_df_cached(path: str):
    """Carga el Excel del maestro una sola vez (por mtime) para poder buscar el texto crudo."""
    if not path or not os.path.exists(path):
        return None
    try:
        mtime = os.path.getmtime(path)
    except Exception:
        mtime = None

    if (_MASTER_DF_CACHE.get("path") == path and _MASTER_DF_CACHE.get("mtime") == mtime
            and _MASTER_DF_CACHE.get("df") is not None):
        return _MASTER_DF_CACHE["df"]

    try:
        dfm = pd.read_excel(path, dtype=str)
    except Exception:
        return None

    _MASTER_DF_CACHE.update({"path": path, "mtime": mtime, "df": dfm})
    return dfm

def master_raw_title_lookup(path: str, sku: str) -> str:
    """Devuelve el texto EXACTO del maestro para ese SKU (tal cual viene en la celda)."""
    dfm = _load_master_df_cached(path)
    if dfm is None or dfm.empty:
        return ""
    cols = list(dfm.columns)
    lower = [str(c).strip().lower() for c in cols]

    # columna SKU
    sku_col = None
    if "sku" in lower:
        sku_col = cols[lower.index("sku")]
    if sku_col is None:
        return ""

    # preferir columnas típicas de descripción/título
    pref = [
        "descripción", "descripcion", "artículo", "articulo",
        "detalle", "producto", "nombre", "descripción pack", "nombre pack"
    ]
    title_col = None
    for cand in pref:
        if cand in lower:
            title_col = cols[lower.index(cand)]
            break
    # si no hay, tomar la primera no-SKU
    if title_col is None:
        for c in cols:
            if c != sku_col:
                title_col = c
                break
    if title_col is None:
        return ""

    target = normalize_sku(sku)
    if not target:
        return ""

    try:
        ser = dfm[sku_col].astype(str).map(normalize_sku)
        hits = dfm.loc[ser == target]
    except Exception:
        return ""

    if hits.empty:
        return ""

    val = hits.iloc[0][title_col]
    if val is None:
        return ""
    sval = str(val)
    if sval.lower() == "nan":
        return ""
    return sval


def upsert_barcodes_to_db(barcode_to_sku: dict):
    """Guarda el mapa EAN->SKU en SQLite.

    Importante: en Streamlit Cloud la DB puede quedar con esquemas antiguos. Esta función es defensiva:
    - verifica que exista la tabla y columnas esperadas (barcode, sku_ml)
    - si no calza, intenta recrearla (es seguro: se reconstruye desde el maestro)
    """
    if not barcode_to_sku:
        return

    # TODO QUIRÚRGICO: mantener toda la lógica original, pero asegurando que el cursor
    # se use dentro de la conexión (antes se cerraba el conn al salir del context manager).
    with db_conn(commit=True) as conn:
        c = conn.cursor()
        try:
            # asegurar tabla/columnas
            c.execute("""CREATE TABLE IF NOT EXISTS sku_barcodes (
                barcode TEXT PRIMARY KEY,
                sku_ml TEXT
            );""")
            cols = [r[1] for r in c.execute("PRAGMA table_info(sku_barcodes);").fetchall()]
            if "barcode" not in cols or ("sku_ml" not in cols):
                try:
                    c.execute("ALTER TABLE sku_barcodes RENAME TO sku_barcodes_old;")
                except Exception:
                    pass
                c.execute("DROP TABLE IF EXISTS sku_barcodes;")
                c.execute("""CREATE TABLE IF NOT EXISTS sku_barcodes (
                    barcode TEXT PRIMARY KEY,
                    sku_ml TEXT
                );""")
        except Exception:
            # si no podemos asegurar schema, no bloqueamos la app
            return

        try:
            c.execute("BEGIN;")
            for bc, sku in (barcode_to_sku or {}).items():
                bc = only_digits(bc)
                if not bc:
                    continue
                c.execute(
                    "INSERT OR REPLACE INTO sku_barcodes (barcode, sku_ml) VALUES (?, ?)",
                    (bc, str(sku).strip()),
                )
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass


def resolve_scan_to_sku(scan: str, barcode_to_sku: dict) -> str:
    raw = str(scan).strip()
    digits = only_digits(raw)

    # 1) Prefer in-memory map loaded from maestro
    if digits and digits in (barcode_to_sku or {}):
        return barcode_to_sku[digits]

    # 2) Fallback to DB map (persists across reruns)
    if digits:
        try:
            row = db_fetchone("SELECT sku_ml FROM sku_barcodes WHERE barcode=?", (digits,))
            if row and row[0]:
                return str(row[0]).strip()
        except Exception:
            pass

    # 3) As last resort: treat scan as SKU text
    return normalize_sku(raw)


def extract_location_suffix(text: str) -> str:
    """Extracts location/UBC suffix like '[UBC: 1234]' from a title."""
    t = str(text or "").strip()
    if not t:
        return ""
    # Common pattern in Aurora: '[UBC: 2260]' or '[ubc: 2260]'
    m = re.search(r"(\[\s*UBC\s*:\s*[^\]]+\])\s*$", t, flags=re.IGNORECASE)
    if m:
        return m.group(1).strip()
    # Sometimes without brackets: 'UBC: 2260' at end
    m = re.search(r"(UBC\s*:\s*\d+)\s*$", t, flags=re.IGNORECASE)
    if m:
        return f"[{m.group(1).strip()}]"
    return ""






@st.cache_data(show_spinner=False)
def get_master_cached(master_path: str) -> tuple[dict, dict, dict, list]:
    return load_master_from_path(master_path)


def master_bootstrap(master_path: str):
    inv_map_sku, familia_map_sku, barcode_to_sku, conflicts = get_master_cached(master_path)
    upsert_barcodes_to_db(barcode_to_sku)
    return inv_map_sku, familia_map_sku, barcode_to_sku, conflicts



# =========================
# PUBLICACIONES (Links + Fotos por SKU)
# =========================
ML_ITEM_RE = re.compile(r"\b(ML[A-Z]{1,3}[-]?(\d+))\b", re.IGNORECASE)

def extract_ml_item_id(value: str) -> str:
    """Extrae un ID tipo MLC123 o MLC-123 desde un link o celda."""
    s = str(value or "").strip()
    if not s:
        return ""
    m = ML_ITEM_RE.search(s)
    if not m:
        return ""
    prefix = m.group(1).upper().replace("-", "")
    # Normalizar: MLC123456789 (sin guión)
    return prefix

def import_publication_links_excel(file) -> pd.DataFrame:
    """Lee Excel de publicaciones/imágenes.

    Soporta formatos:
      - Antiguo: SKU, Id, Título, Link
      - Nuevo: SKU, Link, Imagen (y opcional ImgStatus / Título / Id)

    Devuelve columnas: sku_ml, ml_item_id, title, link, image_url
    """
    df = pd.read_excel(file, dtype=str)
    cols = {str(c).strip().lower(): c for c in df.columns}

    sku_c = cols.get("sku") or cols.get("codigo") or cols.get("código") or cols.get("sku_ml")
    id_c = cols.get("id") or cols.get("item") or cols.get("item_id") or cols.get("ml_item_id")
    title_c = cols.get("título") or cols.get("titulo") or cols.get("title")
    link_c = cols.get("link") or cols.get("url") or cols.get("enlace")
    image_c = cols.get("imagen") or cols.get("image_url") or cols.get("image") or cols.get("foto")

    if not sku_c:
        raise ValueError("No encuentro columna SKU en el Excel.")
    if not link_c and not id_c:
        raise ValueError("El Excel debe traer Link (url) o Id (item).")

    out = pd.DataFrame()
    out["sku_ml"] = df[sku_c].astype(str).map(normalize_sku)
    out["title"] = df[title_c].astype(str).fillna("").map(lambda x: str(x).strip()) if title_c else ""
    out["link"] = df[link_c].astype(str).fillna("").map(lambda x: str(x).strip()) if link_c else ""

    out["image_url"] = df[image_c].astype(str).fillna("").map(lambda x: str(x).strip()) if image_c else ""

    if id_c:
        out["ml_item_id"] = df[id_c].astype(str).fillna("").map(extract_ml_item_id)
    else:
        out["ml_item_id"] = ""
    need = out["ml_item_id"].eq("")
    if need.any():
        out.loc[need, "ml_item_id"] = out.loc[need, "link"].map(extract_ml_item_id)

    out = out[out["sku_ml"].ne("")].copy()
    out = out.drop_duplicates(subset=["sku_ml"], keep="last")
    return out[["sku_ml", "ml_item_id", "title", "link", "image_url"]]

def upsert_publications_to_db(df_pub: pd.DataFrame) -> tuple[int, int]:
    """Inserta/actualiza tabla sku_publications desde el Excel.

    Retorna (ok_count, missing_id_count).
    """
    if df_pub is None or df_pub.empty:
        return 0, 0

    ok = 0
    noid = 0

    with db_conn(commit=True) as conn:
        c = conn.cursor()

        for _, r in df_pub.iterrows():
            sku = normalize_sku(r.get("sku_ml", ""))
            if not sku:
                continue

            item_id = str(r.get("ml_item_id", "") or "").strip().upper().replace("-", "")
            title = str(r.get("title", "") or "").strip()
            link = str(r.get("link", "") or "").strip()
            image_url = str(r.get("image_url", "") or "").strip()

            if not item_id:
                noid += 1

            c.execute(
                """INSERT INTO sku_publications (sku_ml, ml_item_id, title, link, image_url, updated_at)
                   VALUES (?,?,?,?,?,?)
                   ON CONFLICT(sku_ml) DO UPDATE SET
                     ml_item_id=excluded.ml_item_id,
                     title=excluded.title,
                     link=excluded.link,
                     image_url=excluded.image_url,
                     updated_at=excluded.updated_at
                """,
                (sku, item_id, title, link, image_url, now_iso())
            )
            ok += 1

    return ok, noid

def get_publication_row(sku: str) -> dict:
    sku = normalize_sku(sku)
    if not sku:
        return {}
    row = db_fetchone("SELECT sku_ml, ml_item_id, title, link, image_url, updated_at FROM sku_publications WHERE sku_ml=?", (sku,))
    if not row:
        return {}
    return {"sku_ml": row[0], "ml_item_id": row[1], "title": row[2], "link": row[3], "image_url": row[4], "updated_at": row[5]}

OG_IMAGE_RE_1 = re.compile(
    r'<meta[^>]+(?:property|name)=["\']og:image(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']',
    re.IGNORECASE
)
OG_IMAGE_RE_2 = re.compile(
    r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\']og:image(?::secure_url)?["\']',
    re.IGNORECASE
)
TWITTER_IMAGE_RE_1 = re.compile(
    r'<meta[^>]+(?:property|name)=["\']twitter:image(?::src)?["\'][^>]+content=["\']([^"\']+)["\']',
    re.IGNORECASE
)
TWITTER_IMAGE_RE_2 = re.compile(
    r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\']twitter:image(?::src)?["\']',
    re.IGNORECASE
)

def _extract_main_image_from_html(html_text: str) -> str:
    """Extrae una URL de imagen principal desde HTML sin depender de un único formato.

    Prioridad: og:image (incluye secure_url) -> twitter:image.
    """
    if not html_text:
        return ""
    for rx in (OG_IMAGE_RE_1, OG_IMAGE_RE_2, TWITTER_IMAGE_RE_1, TWITTER_IMAGE_RE_2):
        m = rx.search(html_text)
        if m:
            return (m.group(1) or "").strip()
    return ""


@st.cache_data(show_spinner=False, ttl=24*3600)
def publication_main_image_from_html(link: str) -> str:
    """Devuelve 1 URL de imagen principal leyendo metatags desde el HTML.

    Sin API: usa el link público de la publicación (puede fallar si ML bloquea el request).
    """
    url = (link or "").strip()
    if not url:
        return ""
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "es-CL,es;q=0.9,en;q=0.8",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            # Referer ayuda a evitar ciertos bloqueos básicos
            "Referer": "https://www.google.com/",
        }
        r = requests.get(url, headers=headers, timeout=12, allow_redirects=True)
        if r.status_code != 200:
            return ""
        html_text = r.text or ""
        return _extract_main_image_from_html(html_text)
    except Exception:
        return ""



def get_picture_urls_for_sku(sku: str) -> tuple[list[str], str]:
    """Retorna (urls, link_publicacion).

    Nuevo modo estable:
      - Usa image_url desde la tabla sku_publications (cargada desde links_con_imagenes.xlsx).
      - No hace scraping HTML ni requests a Mercado Libre.
    """
    row = get_publication_row(sku)
    if not row:
        return [], ""
    link = (row.get("link") or "").strip()
    image_url = (row.get("image_url") or "").strip()
    if image_url:
        return [image_url], link
    return [], link

def load_cortes_set(path: str = CORTES_FILE) -> set:
    """Carga listado de SKUs que requieren corte manual desde Excel (defensivo)."""
    # Cache en session_state para evitar leer el Excel en cada rerun
    try:
        ss = st.session_state
        if ss.get("_cortes_cache_path") == path and ss.get("_cortes_cache_skus") is not None:
            return set(ss.get("_cortes_cache_skus") or [])
    except Exception:
        pass

    try:
        if not path or not os.path.exists(path):
            return set()
        df = pd.read_excel(path, dtype=str)
    except Exception:
        return set()

    try:
        cols = {str(c).strip().upper(): c for c in df.columns}
        col_sku = cols.get("SKU") or cols.get("SKUS") or cols.get("CODIGO") or cols.get("CÓDIGO")
        if not col_sku:
            col_sku = df.columns[0]

        skus = set()
        for v in df[col_sku].fillna("").tolist():
            s = normalize_sku(v)
            if s:
                skus.add(s)

        try:
            st.session_state["_cortes_cache_path"] = path
            st.session_state["_cortes_cache_skus"] = list(skus)
        except Exception:
            pass

        return skus
    except Exception:
        return set()
# =========================
# PARSER PDF MANIFIESTO
# =========================

def parse_manifest_pdf(uploaded_file) -> pd.DataFrame:
    """Convierte un Control/Manifiesto de ML en las mismas filas que el Excel de Picking.

    Soporta documentos históricos con Venta: (Order ID) y documentos nuevos
    con Envio:/Envío: (Shipment ID). Para no confundir identificadores,
    almacena el segundo como referencia operativa SHIPMENT:<número> dentro
    de ml_order_id (columna histórica del WMS), sin fingir que es Order ID.
    Soporta múltiples SKU y envíos por página; no usa código de Sorting.

    SEGURIDAD OPERATIVA: un PDF escaneado, sin detalle de productos o con
    cantidades/SKU sin identificar se rechaza COMPLETO; nunca genera OTs parciales.
    """
    import io

    if not HAS_PDF_LIB:
        raise ValueError("La lectura PDF requiere 'pdfplumber' (requirements.txt).")

    if isinstance(uploaded_file, (bytes, bytearray)):
        content = bytes(uploaded_file)
    elif hasattr(uploaded_file, "getvalue"):
        content = uploaded_file.getvalue()
    else:
        content = uploaded_file.read()

    if not content or not content.lstrip().startswith(b"%PDF-"):
        raise ValueError("El archivo no es un PDF válido.")

    # Solo IDs identificados mediante un rótulo explícito. Ni Pack ID,
    # ni el código de barras, ni el sender_id sirven como identificador.
    # SHIPMENT: es un espacio de nombres distinto del Order ID histórico.
    sale_re = re.compile(
        r"\b(?:Venta|N[°ºo.]?\s*de\s*venta|N[uú]mero\s+de\s+venta|"
        r"ID\s+de\s+venta|Pedido|N[uú]mero\s+de\s+pedido)\s*[:#=-]?\s*#?\s*(\d{8,20})\b",
        re.IGNORECASE,
    )
    shipment_re = re.compile(
        r"\b(?:Env[ií]o|N[uú]mero\s+de\s+env[ií]o|Shipment\s*(?:ID)?)"
        r"\s*[:#=-]\s*#?\s*(\d{8,20})\b",
        re.IGNORECASE,
    )
    sku_re = re.compile(
        r"\b(?:SKU(?:\s+(?:del\s+)?vendedor|\s+ML)?|C[oó]digo\s+SKU)\s*[:#=]\s*"
        r"([A-Za-z0-9][A-Za-z0-9._/-]{0,49})",
        re.IGNORECASE,
    )
    qty_re = re.compile(
        r"\b(?:Cantidad|Cant\.?|Unidades?|Unid\.?)\s*[:#=]?\s*(\d{1,6})\b",
        re.IGNORECASE,
    )
    buyer_re = re.compile(r"\b(?:Comprador|Cliente|Destinatario)\s*:\s*(.+)$", re.IGNORECASE)
    pack_re = re.compile(r"\bPack\s*ID\s*[:#=]\s*(\d{8,20})\b", re.IGNORECASE)

    columns = ["ml_order_id", "buyer", "sku_ml", "title_ml", "qty"]
    records = []
    seen_refs = set()
    seen_types = set()
    buyer_by_order = {}
    issues = []
    empty_pages = []

    try:
        pdf_obj = pdfplumber.open(io.BytesIO(content))
    except Exception as exc:
        raise ValueError("No se pudo abrir el PDF. Verifica que no esté dañado o protegido.") from exc

    with pdf_obj as pdf:
        if not pdf.pages:
            raise ValueError("El PDF no contiene páginas.")

        for page_no, page in enumerate(pdf.pages, start=1):
            try:
                page_text = (page.extract_text() or "").replace("\xa0", " ").replace("\r", "\n")
            except Exception as exc:
                raise ValueError(f"No se pudo leer la página {page_no} del PDF.") from exc

            if not page_text.strip():
                empty_pages.append(page_no)
                continue

            # Se restablece contexto por página para no trasladar por error
            # SKU de una etiqueta/venta a otra página distinta.
            current_order = None
            current_buyer = ""
            current_pack = None
            waiting_skus = []
            waiting_qty = []
            items_before_sale = []
            lines = [line.strip() for line in page_text.splitlines() if line.strip()]
            for line in lines:
                # Extraer todas las entidades con su posición real: ML puede
                # ubicar 'SKU: ...' ANTES de 'Venta: ... Cantidad: ...'.
                events = []
                for pattern, kind in ((sale_re, "SALE"), (shipment_re, "SHIPMENT"),
                                      (sku_re, "SKU"), (qty_re, "QTY"),
                                      (pack_re, "PACK")):
                    for match in pattern.finditer(line):
                        events.append((match.start(), kind, match.group(1)))
                events.sort(key=lambda e: e[0])

                customer_match = buyer_re.search(line)
                if customer_match and current_order:
                    current_buyer = customer_match.group(1).strip()[:120]
                    buyer_by_order[current_order] = current_buyer

                for _pos, kind, value in events:
                    if kind == "PACK":
                        # El PACK es contextual. No sustituyen al número Venta.
                        if current_pack and value != current_pack:
                            # Nuevo paquete antes de su 'Venta:'; el próximo SKU
                            # no debe heredar la venta del paquete anterior.
                            current_order = None
                            current_buyer = ""
                        current_pack = value

                    elif kind in ("SALE", "SHIPMENT"):
                        # Los envíos pueden agrupar varias órdenes. La referencia
                        # de la tarea es el Shipment ID, no un Order ID inventado.
                        ref = value if kind == "SALE" else f"SHIPMENT:{value}"
                        if current_order != ref:
                            current_order = ref
                            current_buyer = buyer_by_order.get(ref, "")
                        seen_refs.add(ref)
                        seen_types.add(kind)
                        # SKU+Cantidad que preceden al primer marcador ID.
                        if items_before_sale:
                            for sku, qty in items_before_sale:
                                records.append({"ml_order_id": current_order, "buyer": current_buyer,
                                                "sku_ml": sku, "title_ml": "", "qty": qty})
                            items_before_sale.clear()

                    elif kind == "SKU":
                        sku = normalize_sku(value)
                        if not sku:
                            issues.append(f"página {page_no}: SKU vacío")
                            continue
                        if waiting_qty:
                            qty = waiting_qty.pop(0)
                            item = (sku, qty)
                            if current_order:
                                records.append({"ml_order_id": current_order, "buyer": current_buyer,
                                                "sku_ml": sku, "title_ml": "", "qty": qty})
                            else:
                                items_before_sale.append(item)
                        else:
                            waiting_skus.append(sku)

                    elif kind == "QTY":
                        qty = int(value)
                        if qty <= 0:
                            issues.append(f"página {page_no}: cantidad no positiva")
                            continue
                        if waiting_skus:
                            sku = waiting_skus.pop(0)
                            if current_order:
                                records.append({"ml_order_id": current_order, "buyer": current_buyer,
                                                "sku_ml": sku, "title_ml": "", "qty": qty})
                            else:
                                items_before_sale.append((sku, qty))
                        else:
                            waiting_qty.append(qty)

                # En algunos PDF el comprador aparece después del marcador Venta
                # en el MISMO renglón: se lee tras los eventos.
                if customer_match and current_order:
                    current_buyer = customer_match.group(1).strip()[:120]
                    buyer_by_order[current_order] = current_buyer

            # El Control de Mercado Libre presenta el comprador sin etiqueta
            # (texto ubicado debajo de Venta, en la columna izquierda).
            # Aprovechamos esa estructura solo para enriquecer el dato opcional:
            # nunca dependemos de ella para interpretar SKU, cantidades o ventas.
            if re.search(r"\bProductos?\b", page_text, re.IGNORECASE) and re.search(r"identifi", page_text, re.IGNORECASE):
                try:
                    left_text = page.crop(
                        (0, 0, page.width * 0.38, page.height)
                    ).extract_text() or ""
                    left_lines = [part.strip() for part in left_text.splitlines() if part.strip()]
                    for index, left_line in enumerate(left_lines[:-1]):
                        match_sale = sale_re.search(left_line)
                        match_ship = shipment_re.search(left_line)
                        if not match_sale and not match_ship:
                            continue
                        candidate = left_lines[index + 1].strip()
                        # No interpretar como comprador códigos de envío ni campos
                        # de un formato diferente al Control de dos columnas.
                        if (candidate and len(candidate) <= 120
                                and re.search(r"[A-Za-zÁÉÍÓÚÜÑáéíóúüñ]", candidate)
                                and not re.match(r"^[A-Z0-9]{10,}$", candidate)
                                and not re.match(
                                    r"^(?:Venta|Env[ií]o|Pack\s*ID|SKU|Cantidad|Identifi|Productos)\b",
                                    candidate, re.IGNORECASE,
                                )):
                            ref = match_sale.group(1) if match_sale else f"SHIPMENT:{match_ship.group(1)}"
                            buyer_by_order[ref] = candidate
                except Exception:
                    # Si la extracción geométrica falla, Picking sigue operativo
                    # con Venta/SKU/Cantidad y comprador vacío.
                    pass

            # Un archivo parcialmente interpretado NO debe generar trabajo de picking.
            if waiting_skus:
                issues.append(f"página {page_no}: {len(waiting_skus)} SKU sin cantidad")
            if waiting_qty:
                issues.append(f"página {page_no}: {len(waiting_qty)} cantidades sin SKU")
            if items_before_sale:
                issues.append(f"página {page_no}: productos sin referencia Venta/Envio")

    if empty_pages:
        prefix = ", ".join(map(str, empty_pages[:8]))
        raise ValueError(
            f"No se puede importar: páginas sin texto reconocible ({prefix}). "
            "Puede tratarse de un PDF escaneado; exporta el Control PDF original con texto."
        )

    if not seen_refs:
        raise ValueError(
            "No se encontraron números 'Venta:' ni identificadores 'Envio:' en el PDF. "
            "Se necesita el Control con referencia, SKU y Cantidad por producto; "
            "un archivo de etiquetas sin detalle no permite generar Picking."
        )
    if len(seen_types) > 1:
        raise ValueError(
            "El PDF mezcla referencias Venta (Order ID) y Envio (Shipment ID). "
            "No se puede deduplicar con seguridad sin una relación explícita "
            "Shipment-Order. Importa un Control homogéneo."
        )

    completed_orders = {r["ml_order_id"] for r in records}
    missing_orders = sorted(seen_refs - completed_orders)
    if missing_orders:
        issues.append(
            f"{len(missing_orders)} {'ventas' if seen_types == {'SALE'} else 'envíos'} sin productos y cantidades identificables "
            f"(por ejemplo: {', '.join(missing_orders[:3])})"
        )
    if issues:
        raise ValueError(
            "No se creó ninguna OT: faltan datos o el formato del PDF no se reconoce "
            "por completo. " + "; ".join(issues[:8]) +
            ". Usa el Excel de ventas o comparte un ejemplo del PDF para adaptar su formato."
        )

    if not records:
        raise ValueError("No se identificaron productos con SKU y Cantidad en el PDF.")

    result = pd.DataFrame(records, columns=columns)
    result["buyer"] = result.apply(
        lambda r: buyer_by_order.get(r["ml_order_id"], r["buyer"]), axis=1
    )
    result["qty"] = result["qty"].astype(int)
    # Cada pareja venta-SKU mantiene el total real. Si un SKU se repite dentro
    # de la misma venta, sus cantidades se SUMAN, nunca se sobrescriben.
    result = (result.groupby(["ml_order_id", "sku_ml"], sort=False, as_index=False)
                    .agg({"buyer": "first", "title_ml": "first", "qty": "sum"}))
    result = result[columns]
    return result


@st.cache_data(show_spinner=False)
def _cached_parse_manifest_pdf(pdf_content: bytes) -> pd.DataFrame:
    """Evita releer un manifiesto grande en cada rerun de Streamlit."""
    return parse_manifest_pdf(pdf_content)


# =========================
# AUTO-CARGA PUBLICACIONES (desde repo)
# =========================
def publications_bootstrap(path: str = PUBLICATIONS_FILE):
    """Carga/actualiza automáticamente los links de publicaciones desde el repo.
    - Evita recargar en cada rerun usando mtime.
    - No requiere upload manual desde el panel administrador.
    """
    ss = st.session_state
    cache_key = "_pub_links_mtime"

    if not path or not os.path.exists(path):
        ss["_pub_links_status"] = ("missing", str(path or ""))
        return 0, 0, False

    try:
        mtime = os.path.getmtime(path)
    except Exception:
        mtime = None

    if ss.get(cache_key) == mtime and ss.get("_pub_links_loaded", False):
        return int(ss.get("_pub_links_ok", 0) or 0), int(ss.get("_pub_links_noid", 0) or 0), False

    try:
        dfp = import_publication_links_excel(path)
        ok_n, noid_n = upsert_publications_to_db(dfp)
        ss[cache_key] = mtime
        ss["_pub_links_loaded"] = True
        ss["_pub_links_ok"] = int(ok_n or 0)
        ss["_pub_links_noid"] = int(noid_n or 0)
        ss["_pub_links_status"] = ("ok", str(path))
        return int(ok_n or 0), int(noid_n or 0), True
    except Exception as e:
        ss["_pub_links_status"] = ("err", str(e))
        return 0, 0, False



# =========================
# IMPORTAR VENTAS (FLEX)
# =========================
def import_sales_excel(file) -> pd.DataFrame:
    """Importa reporte de ventas ML.

    Importante: en los reportes de ML, los envíos con varios productos vienen con una fila
    de cabecera 'Paquete de X productos' (sin SKU / sin unidades) y luego X filas con los ítems.
    Para que el KPI 'Ventas' refleje lo que tú ves por colores (paquetes/envíos), agrupamos esos
    ítems bajo el ID de la fila cabecera.
    """
    df = pd.read_excel(file, header=[4, 5])
    df.columns = [" | ".join([str(x) for x in col if str(x) != "nan"]) for col in df.columns]

    COLUMN_ORDER_ID = "Ventas | # de venta"
    COLUMN_STATUS = "Ventas | Estado"
    COLUMN_QTY = "Ventas | Unidades"
    COLUMN_SKU = "Publicaciones | SKU"
    COLUMN_TITLE = "Publicaciones | Título de la publicación"
    COLUMN_BUYER = "Compradores | Comprador"

    required = [COLUMN_ORDER_ID, COLUMN_STATUS, COLUMN_QTY, COLUMN_SKU, COLUMN_TITLE, COLUMN_BUYER]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas: {missing}")

    # Normalizamos a texto para trabajar seguro
    work = df[required].copy()
    work.columns = ["ml_order_id", "status", "qty", "sku_ml", "title_ml", "buyer"]

    # Helpers
    def _clean_str(x) -> str:
        if pd.isna(x):
            return ""
        return str(x).strip()

    records = []
    current_pkg_id = None
    current_pkg_buyer = ""
    remaining_items = 0

    pkg_re = re.compile(r"^Paquete\s+de\s+(\d+)\s+productos?$", re.IGNORECASE)

    for _, r in work.iterrows():
        status = _clean_str(r.get("status"))
        ml_id = _clean_str(r.get("ml_order_id"))
        buyer = _clean_str(r.get("buyer"))
        sku = _clean_str(r.get("sku_ml"))
        title = _clean_str(r.get("title_ml"))
        qty = pd.to_numeric(r.get("qty"), errors="coerce")

        # Detecta fila cabecera del paquete (no trae SKU/qty)
        m = pkg_re.match(status)
        if m:
            try:
                remaining_items = int(m.group(1))
            except Exception:
                remaining_items = 0
            current_pkg_id = ml_id if ml_id else None
            current_pkg_buyer = buyer
            continue

        # Filas sin SKU/qty -> se ignoran
        if not sku or pd.isna(qty):
            continue

        qty_int = int(qty) if not pd.isna(qty) else 0
        if qty_int <= 0:
            continue

        sku_norm = normalize_sku(sku)

        # Si estamos dentro de un paquete, agrupamos bajo el ID del paquete
        if current_pkg_id and remaining_items > 0:
            records.append(
                {
                    "ml_order_id": current_pkg_id,
                    "buyer": current_pkg_buyer or buyer,
                    "sku_ml": sku_norm,
                    "title_ml": title,
                    "qty": qty_int,
                }
            )
            remaining_items -= 1
            if remaining_items <= 0:
                current_pkg_id = None
                current_pkg_buyer = ""
            continue

        # Venta normal (1 producto)
        records.append(
            {
                "ml_order_id": ml_id,
                "buyer": buyer,
                "sku_ml": sku_norm,
                "title_ml": title,
                "qty": qty_int,
            }
        )

    out = pd.DataFrame(records, columns=["ml_order_id", "buyer", "sku_ml", "title_ml", "qty"])
    return out
def _next_picker_numbers(existing_names: list[str], qty: int) -> list[int]:
    nums = []
    for pname in existing_names or []:
        m = re.fullmatch(r"P(\d+)", str(pname or "").strip().upper())
        if m:
            nums.append(int(m.group(1)))
    start_n = (max(nums) + 1) if nums else 1
    return list(range(start_n, start_n + int(qty)))


def _get_current_picker_names() -> list[str]:
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("SELECT name FROM pickers ORDER BY id")
        rows = [str(r[0]) for r in c.fetchall()]
    except Exception:
        rows = []
    conn.close()
    return rows


def _build_picking_batch_label(source_label: str | None, model: str, picker_names: list[str]) -> str:
    src = str(source_label or "Manifiesto").strip() or "Manifiesto"
    picks = ", ".join(picker_names) if picker_names else "Sin pickeadores"
    model_txt = "Por ventas" if str(model or "VENTAS").upper().strip() == "VENTAS" else "Por SKU"
    return f"{src} · {model_txt} · {picks}"


def _picking_reference_detail(sales_df: pd.DataFrame) -> pd.DataFrame:
    """One row per identifier in the input; an identifier is NOT always an order.

    SKU lines and physical units are deliberately different metrics. Shipment
    controls do not expose original Order IDs, so true sale count is unknown.
    """
    columns = ["ml_order_id", "buyer", "lineas_sku", "sku_distintos", "unidades"]
    if sales_df is None or sales_df.empty:
        return pd.DataFrame(columns=columns)
    work = sales_df.copy()
    work["ml_order_id"] = work["ml_order_id"].astype(str).str.strip()
    work["sku_ml"] = work["sku_ml"].astype(str).str.strip()
    work["qty"] = pd.to_numeric(work["qty"], errors="raise").astype(int)
    if "buyer" not in work.columns:
        work["buyer"] = ""
    return (work.groupby("ml_order_id", sort=False, as_index=False)
                .agg(buyer=("buyer", "first"),
                     lineas_sku=("sku_ml", "size"),
                     sku_distintos=("sku_ml", "nunique"),
                     unidades=("qty", "sum")))[columns]


def _picking_batch_reference_counts(conn, batch_key: str) -> dict:
    """Distinct references + item lines without fan-out from joined picking tasks.

    Uses the existing order and order_items tables without altering schema.
    Does not treat SHIPMENT:<id> as an original Mercado Libre Order ID.
    """
    row = conn.execute("""
        SELECT COUNT(DISTINCT refs.order_id),
               COUNT(DISTINCT CASE WHEN refs.ml_order_id LIKE 'SHIPMENT:%' THEN refs.order_id END),
               COUNT(DISTINCT CASE WHEN refs.ml_order_id NOT LIKE 'SHIPMENT:%' THEN refs.order_id END),
               COUNT(oi.id), COALESCE(SUM(oi.qty), 0)
        FROM (
            SELECT DISTINCT o.id AS order_id, o.ml_order_id
            FROM picking_ots po
            JOIN ot_orders oo ON oo.ot_id = po.id
            JOIN orders o ON o.id = oo.order_id
            WHERE COALESCE(po.batch_key, po.ot_code, 'SIN_LOTE') = ?
        ) refs
        LEFT JOIN order_items oi ON oi.order_id = refs.order_id
    """, (str(batch_key),)).fetchone() or (0, 0, 0, 0, 0)
    total, shipments, sales, lines, units = (int(x or 0) for x in row)
    return {
        "orders_count": total,
        "shipment_count": shipments,
        "sale_count": sales,
        "line_count": lines,
        "unit_count": units,
    }


def _get_picking_batches_summary() -> list[dict]:
    conn = get_conn()
    c = conn.cursor()
    rows = []
    try:
        c.execute("""
            SELECT
                COALESCE(po.batch_key, po.ot_code, 'SIN_LOTE') AS batch_key,
                COALESCE(MAX(NULLIF(po.batch_label,'')), MAX(po.ot_code), 'Lote') AS batch_label,
                MIN(po.created_at) AS created_at,
                GROUP_CONCAT(DISTINCT pk.name) AS pickers,
                COUNT(DISTINCT po.id) AS ots,
                COUNT(DISTINCT oo.order_id) AS orders_count,
                SUM(CASE WHEN pt.status='PENDING' THEN 1 ELSE 0 END) AS pending_tasks,
                SUM(CASE WHEN pt.status IN ('DONE','INCIDENCE') THEN 1 ELSE 0 END) AS done_tasks,
                COUNT(DISTINCT CASE WHEN po.status='OPEN' THEN po.id END) AS open_ots
            FROM picking_ots po
            JOIN pickers pk ON pk.id = po.picker_id
            LEFT JOIN ot_orders oo ON oo.ot_id = po.id
            LEFT JOIN picking_tasks pt ON pt.ot_id = po.id
            GROUP BY COALESCE(po.batch_key, po.ot_code, 'SIN_LOTE')
            ORDER BY MIN(po.created_at) DESC, batch_key DESC
        """)
        for batch_key, batch_label, created_at, pickers, ots, orders_count, pending_tasks, done_tasks, open_ots in c.fetchall():
            pending_tasks = int(pending_tasks or 0)
            done_tasks = int(done_tasks or 0)
            total_tasks = pending_tasks + done_tasks
            pct = 0.0 if total_tasks == 0 else round((done_tasks * 100.0) / total_tasks, 1)
            reference_counts = _picking_batch_reference_counts(conn, batch_key)
            rows.append({
                "batch_key": str(batch_key),
                "batch_label": str(batch_label or "Lote"),
                "created_at": created_at,
                "pickers": str(pickers or ""),
                "ots": int(ots or 0),
                **reference_counts,
                "pending_tasks": pending_tasks,
                "done_tasks": done_tasks,
                "total_tasks": total_tasks,
                "open_ots": int(open_ots or 0),
                "progress_pct": pct,
            })
    except Exception:
        rows = []
    conn.close()
    return rows



# =========================
# REPARTO DINÁMICO PICKING POR SKU + FAMILIA
# =========================
SKU_BALANCE_WEIGHT = 0.70
UNIT_BALANCE_WEIGHT = 0.30
FAMILY_SPLIT_TOLERANCE = 1.20  # 20% sobre la carga objetivo antes de dividir una familia


def _prepare_sku_family_workload(sales_df: pd.DataFrame, familia_map_sku: dict | None = None):
    """Normaliza ventas y devuelve totales únicos por Familia + SKU.

    La familia directa del maestro tiene prioridad. Para packs/SKU sin familia directa
    se conserva el fallback histórico por los primeros 6 dígitos del SKU.
    """
    familia_map_sku = familia_map_sku or {}
    dfw = sales_df.copy()
    if dfw.empty:
        return pd.DataFrame(columns=["family", "sku_ml", "qty"]), {}

    dfw["sku_ml"] = dfw["sku_ml"].map(normalize_sku)
    dfw = dfw[dfw["sku_ml"].ne("")].copy()
    if dfw.empty:
        return pd.DataFrame(columns=["family", "sku_ml", "qty"]), {}

    dfw["qty"] = pd.to_numeric(dfw["qty"], errors="coerce").fillna(0).astype(int)
    dfw = dfw[dfw["qty"] > 0].copy()

    title_ml_by_sku = {}
    if "title_ml" in dfw.columns:
        for sku, g in dfw.groupby("sku_ml"):
            title = ""
            for value in g["title_ml"].tolist():
                value = str(value or "").strip()
                if value and value.lower() != "nan":
                    title = value
                    break
            title_ml_by_sku[str(sku)] = title

    fam_counts = {}
    try:
        for key, value in familia_map_sku.items():
            base_sku = normalize_sku(key)
            fam = str(value or "").strip()
            if not base_sku or len(base_sku) < 6 or not fam or fam.lower() == "nan":
                continue
            pref6 = base_sku[:6]
            fam_counts.setdefault(pref6, {})
            fam_counts[pref6][fam] = fam_counts[pref6].get(fam, 0) + 1
    except Exception:
        fam_counts = {}

    fam_prefix6 = {}
    for pref6, fam_map in fam_counts.items():
        fam_prefix6[pref6] = sorted(fam_map.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    def _fam_for_sku(sku: str) -> str:
        direct = str(familia_map_sku.get(sku, "") or "").strip()
        if direct and direct.lower() != "nan":
            return direct
        sku_norm = normalize_sku(sku)
        if not sku_norm:
            return "Sin Familia"
        inferred = fam_prefix6.get(sku_norm[:6], "")
        return inferred if inferred else "Sin Familia"

    dfw["family"] = dfw["sku_ml"].map(_fam_for_sku)
    grp = dfw.groupby(["family", "sku_ml"], as_index=False)["qty"].sum()
    grp["qty"] = grp["qty"].astype(int)
    return grp, title_ml_by_sku


def _normalized_picker_load(sku_count: int, units: int, target_skus: float, target_units: float) -> float:
    sku_ratio = (float(sku_count) / float(target_skus)) if target_skus > 0 else 0.0
    unit_ratio = (float(units) / float(target_units)) if target_units > 0 else 0.0
    return (SKU_BALANCE_WEIGHT * sku_ratio) + (UNIT_BALANCE_WEIGHT * unit_ratio)


def _plan_sku_family_distribution(
    sales_df: pd.DataFrame,
    num_pickers: int,
    familia_map_sku: dict | None = None,
    cortes_set: set | None = None,
    picker_names: list[str] | None = None,
) -> dict:
    """Planifica el reparto SKU/Familia sin escribir en BD.

    Reglas:
      1. Un SKU completo siempre queda en un solo picker.
      2. La familia se mantiene junta mientras no rompa el equilibrio.
      3. Una familia se divide en el mínimo número razonable de pickers; sólo puede abrirse
         un picker adicional si el ajuste fino demuestra que mejora el equilibrio.
      4. El balance pondera 70% SKU distintos y 30% unidades.
      5. La cantidad de pickers es totalmente dinámica.
    """
    n = max(1, int(num_pickers or 1))
    cortes_set = {normalize_sku(x) for x in (cortes_set or set()) if normalize_sku(x)}
    grp, title_ml_by_sku = _prepare_sku_family_workload(sales_df, familia_map_sku)

    names = [str(x).strip() for x in (picker_names or []) if str(x).strip()]
    if len(names) < n:
        names.extend([f"P{i+1}" for i in range(len(names), n)])
    names = names[:n]

    if grp.empty:
        summary = pd.DataFrame([
            {"Picker": names[i], "SKU": 0, "Unidades": 0, "Familias": 0, "Detalle familias": "-", "Carga estimada": "0%"}
            for i in range(n)
        ])
        return {
            "assignments": [[] for _ in range(n)],
            "title_ml_by_sku": title_ml_by_sku,
            "summary": summary,
            "metrics": {
                "total_skus": 0, "total_units": 0, "total_families": 0,
                "split_families": 0, "split_family_names": [],
                "avg_skus": 0.0, "avg_units": 0.0,
                "min_skus": 0, "max_skus": 0, "min_units": 0, "max_units": 0,
                "sku_imbalance_pct": 0.0, "unit_imbalance_pct": 0.0,
                "max_weighted_deviation_pct": 0.0, "quality": "Sin carga",
            },
        }

    grp = grp.copy()
    grp["is_corte"] = grp["sku_ml"].map(lambda x: normalize_sku(x) in cortes_set)
    work_grp = grp[~grp["is_corte"]].copy()

    total_skus = int(len(work_grp))
    total_units = int(work_grp["qty"].sum()) if not work_grp.empty else 0
    target_skus = (float(total_skus) / n) if total_skus > 0 else 1.0
    target_units = (float(total_units) / n) if total_units > 0 else 1.0

    family_infos = []
    for fam, fam_all in grp.groupby("family", sort=False):
        fam_all = fam_all.copy()
        fam_work = fam_all[~fam_all["is_corte"]].copy()
        fam_cortes = fam_all[fam_all["is_corte"]].copy()
        fam_skus = int(len(fam_work))
        fam_units = int(fam_work["qty"].sum()) if not fam_work.empty else 0
        fam_score = _normalized_picker_load(fam_skus, fam_units, target_skus, target_units)

        if fam_skus <= 0:
            chunk_count = 1
        else:
            # SKU es la señal principal: ningún bloque de familia debería superar
            # por sí solo el objetivo de SKU + 20% si puede evitarse. La carga
            # ponderada (SKU + unidades) actúa como segunda señal.
            sku_upper = max(1.0, target_skus * FAMILY_SPLIT_TOLERANCE)
            chunks_by_sku = max(1, int(math.ceil(float(fam_skus) / sku_upper)))
            chunks_by_weight = max(1, int(math.ceil(fam_score / FAMILY_SPLIT_TOLERANCE)))
            chunk_count = max(chunks_by_sku, chunks_by_weight)
            chunk_count = min(chunk_count, n, fam_skus)

        chunks = [{"rows": [], "sku_count": 0, "units": 0} for _ in range(chunk_count)]

        if not fam_work.empty:
            ranked_rows = []
            for _, row in fam_work.iterrows():
                qty = int(row["qty"] or 0)
                indiv_score = _normalized_picker_load(1, qty, target_skus, target_units)
                ranked_rows.append((indiv_score, qty, str(row["sku_ml"]), row.to_dict()))
            ranked_rows.sort(key=lambda x: (-x[0], -x[1], x[2]))

            for _, qty, _, row_dict in ranked_rows:
                best_idx = min(
                    range(chunk_count),
                    key=lambda ci: (
                        _normalized_picker_load(
                            chunks[ci]["sku_count"] + 1,
                            chunks[ci]["units"] + qty,
                            target_skus,
                            target_units,
                        ),
                        chunks[ci]["sku_count"],
                        chunks[ci]["units"],
                        ci,
                    ),
                )
                chunks[best_idx]["rows"].append(row_dict)
                chunks[best_idx]["sku_count"] += 1
                chunks[best_idx]["units"] += qty

        # CORTES no consumen carga de picking PDA. Se mantienen junto a la primera
        # porción de su familia sólo para conservar trazabilidad de la OT.
        if not fam_cortes.empty:
            for _, row in fam_cortes.iterrows():
                chunks[0]["rows"].append(row.to_dict())

        family_infos.append({
            "family": str(fam),
            "score": fam_score,
            "sku_count": fam_skus,
            "units": fam_units,
            "chunks": chunks,
        })

    # Familias más pesadas primero para evitar que una grande quede sin capacidad al final.
    family_infos.sort(key=lambda x: (-x["score"], -x["sku_count"], -x["units"], x["family"]))
    # El ajuste fino puede abrir como máximo un picker adicional por familia sobre
    # la división mínima calculada. Evita que una familia termine dispersa por toda la bodega.
    family_picker_cap = {
        info["family"]: min(n, max(1, len(info["chunks"])) + 1)
        for info in family_infos
    }

    picker_state = [
        {"name": names[i], "rows": [], "sku_count": 0, "units": 0, "families": set()}
        for i in range(n)
    ]

    # Asignar los bloques globalmente, del más pesado al más liviano. La cantidad
    # de bloques de cada familia ya fue limitada arriba, por lo que este paso mejora
    # el balance sin fragmentar familias adicionales.
    all_chunks = []
    for fam_info in family_infos:
        family = fam_info["family"]
        for chunk in fam_info["chunks"]:
            all_chunks.append({"family": family, "chunk": chunk})

    all_chunks.sort(
        key=lambda item: (
            -_normalized_picker_load(
                item["chunk"]["sku_count"],
                item["chunk"]["units"],
                target_skus,
                target_units,
            ),
            -item["chunk"]["sku_count"],
            -item["chunk"]["units"],
            item["family"],
        )
    )

    family_used_pickers = {}
    for item in all_chunks:
        family = item["family"]
        chunk = item["chunk"]
        used_for_family = family_used_pickers.setdefault(family, set())
        available = [i for i in range(n) if i not in used_for_family]
        if not available:
            available = list(range(n))

        target_idx = min(
            available,
            key=lambda pi: (
                _normalized_picker_load(
                    picker_state[pi]["sku_count"] + int(chunk["sku_count"]),
                    picker_state[pi]["units"] + int(chunk["units"]),
                    target_skus,
                    target_units,
                ),
                picker_state[pi]["sku_count"],
                picker_state[pi]["units"],
                pi,
            ),
        )

        picker_state[target_idx]["rows"].extend(chunk["rows"])
        picker_state[target_idx]["sku_count"] += int(chunk["sku_count"])
        picker_state[target_idx]["units"] += int(chunk["units"])
        if chunk["rows"]:
            picker_state[target_idx]["families"].add(family)
        used_for_family.add(target_idx)

    # Ajuste fino: si el reparto por bloques aún queda fuera de la banda deseada,
    # mover SKU de una misma familia desde pickers sobrecargados hacia los más livianos.
    # Sólo se hace cuando mejora objetivamente el balance y se penaliza abrir una familia
    # en un picker adicional, para conservar la zonificación como prioridad.
    def _state_deviation(sku_count: int, units: int) -> float:
        sku_dev = abs(float(sku_count) - target_skus) / target_skus if target_skus > 0 else 0.0
        unit_dev = abs(float(units) - target_units) / target_units if target_units > 0 else 0.0
        return (SKU_BALANCE_WEIGHT * sku_dev) + (UNIT_BALANCE_WEIGHT * unit_dev)

    def _state_load_score(state: dict) -> float:
        return _normalized_picker_load(state["sku_count"], state["units"], target_skus, target_units)

    max_rebalance_steps = min(100, max(10, total_skus * 2))
    for _ in range(max_rebalance_steps):
        current_devs = [_state_deviation(x["sku_count"], x["units"]) for x in picker_state]
        current_max_dev = max(current_devs) if current_devs else 0.0
        if current_max_dev <= 0.20:
            break

        ranked_high = sorted(range(n), key=lambda i: (-_state_load_score(picker_state[i]), i))[:3]
        ranked_low = sorted(range(n), key=lambda i: (_state_load_score(picker_state[i]), i))[:3]
        best_move = None

        # Mapa actual de presencia de familia para calcular cuánto se fragmentaría.
        fam_presence = {}
        for pi, state in enumerate(picker_state):
            for row in state["rows"]:
                if bool(row.get("is_corte", False)):
                    continue
                fam = str(row.get("family") or "Sin Familia")
                fam_presence.setdefault(fam, set()).add(pi)

        for src in ranked_high:
            src_state = picker_state[src]
            if src_state["sku_count"] <= 1:
                continue

            src_families = {}
            for row in src_state["rows"]:
                if bool(row.get("is_corte", False)):
                    continue
                fam = str(row.get("family") or "Sin Familia")
                src_families.setdefault(fam, []).append(row)

            for dst in ranked_low:
                if dst == src:
                    continue
                dst_state = picker_state[dst]
                if _state_load_score(src_state) <= _state_load_score(dst_state):
                    continue

                other_devs = [current_devs[i] for i in range(n) if i not in (src, dst)]
                other_max = max(other_devs) if other_devs else 0.0

                for fam, fam_rows in src_families.items():
                    if not fam_rows:
                        continue

                    # Evaluamos prefijos por cantidad alta y baja. Como cada SKU pesa 70%,
                    # probar todos los tamaños permite acercarse al objetivo sin dividir SKU.
                    candidate_orders = [
                        sorted(fam_rows, key=lambda r: (-int(r.get("qty") or 0), str(r.get("sku_ml") or ""))),
                        sorted(fam_rows, key=lambda r: (int(r.get("qty") or 0), str(r.get("sku_ml") or ""))),
                    ]
                    seen_candidates = set()
                    for ordered in candidate_orders:
                        qty_acc = 0
                        for k in range(1, len(ordered) + 1):
                            qty_acc += int(ordered[k - 1].get("qty") or 0)
                            move_skus = tuple(sorted(str(r.get("sku_ml") or "") for r in ordered[:k]))
                            if move_skus in seen_candidates:
                                continue
                            seen_candidates.add(move_skus)

                            src_skus_new = src_state["sku_count"] - k
                            src_units_new = src_state["units"] - qty_acc
                            dst_skus_new = dst_state["sku_count"] + k
                            dst_units_new = dst_state["units"] + qty_acc
                            if src_skus_new < 0 or src_units_new < 0:
                                continue

                            src_dev_new = _state_deviation(src_skus_new, src_units_new)
                            dst_dev_new = _state_deviation(dst_skus_new, dst_units_new)
                            new_max_dev = max(other_max, src_dev_new, dst_dev_new)
                            if new_max_dev >= current_max_dev - 1e-9:
                                continue

                            before_presence = set(fam_presence.get(fam, set()))
                            after_presence = set(before_presence)
                            # Si salen todos los SKU de picking de esta familia desde src, deja de estar allí.
                            if k >= len(fam_rows):
                                after_presence.discard(src)
                            after_presence.add(dst)
                            spread_delta = max(0, len(after_presence) - len(before_presence))
                            if len(after_presence) > int(family_picker_cap.get(fam, n)):
                                continue

                            # Primero agotamos movimientos que NO aumentan la dispersión de familias.
                            # Sólo si ya no existen, se permite abrir un picker adicional para esa familia.
                            candidate = (
                                spread_delta,
                                new_max_dev,
                                k,
                                qty_acc,
                                src,
                                dst,
                                fam,
                                move_skus,
                            )
                            if best_move is None or candidate < best_move:
                                best_move = candidate

        if best_move is None:
            break

        _, new_max_dev, _, _, src, dst, fam, move_skus = best_move
        move_set = set(move_skus)
        moved_rows = []
        kept_rows = []
        for row in picker_state[src]["rows"]:
            is_match = (
                not bool(row.get("is_corte", False))
                and str(row.get("family") or "Sin Familia") == fam
                and str(row.get("sku_ml") or "") in move_set
            )
            if is_match:
                moved_rows.append(row)
            else:
                kept_rows.append(row)

        if not moved_rows:
            break
        moved_units = sum(int(r.get("qty") or 0) for r in moved_rows)
        picker_state[src]["rows"] = kept_rows
        picker_state[src]["sku_count"] -= len(moved_rows)
        picker_state[src]["units"] -= moved_units
        picker_state[dst]["rows"].extend(moved_rows)
        picker_state[dst]["sku_count"] += len(moved_rows)
        picker_state[dst]["units"] += moved_units

    # Métricas y control de familias realmente divididas en carga de PDA (excluye CORTES).
    family_picker_map = {}
    for pi, state in enumerate(picker_state):
        for row in state["rows"]:
            if bool(row.get("is_corte", False)):
                continue
            fam = str(row.get("family") or "Sin Familia")
            family_picker_map.setdefault(fam, set()).add(pi)

    split_family_names = sorted([fam for fam, pis in family_picker_map.items() if len(pis) > 1])
    total_families = len(family_picker_map)

    sku_counts = [int(x["sku_count"]) for x in picker_state]
    unit_counts = [int(x["units"]) for x in picker_state]
    avg_skus = (sum(sku_counts) / n) if n else 0.0
    avg_units = (sum(unit_counts) / n) if n else 0.0
    # Desviación máxima respecto del objetivo/promedio. Así un rango 18–27 con
    # objetivo 22,5 se informa como 20% (no como 40% entre extremos).
    sku_imbalance = (max(abs(x - avg_skus) for x in sku_counts) / avg_skus * 100.0) if avg_skus > 0 else 0.0
    unit_imbalance = (max(abs(x - avg_units) for x in unit_counts) / avg_units * 100.0) if avg_units > 0 else 0.0

    weighted_deviations = []
    for state in picker_state:
        sku_dev = abs(state["sku_count"] - target_skus) / target_skus if target_skus > 0 else 0.0
        unit_dev = abs(state["units"] - target_units) / target_units if target_units > 0 else 0.0
        weighted_deviations.append((SKU_BALANCE_WEIGHT * sku_dev) + (UNIT_BALANCE_WEIGHT * unit_dev))
    max_weighted_dev = max(weighted_deviations) if weighted_deviations else 0.0

    if total_skus == 0:
        quality = "Sin carga de picking"
    elif max_weighted_dev <= 0.20:
        quality = "Buena"
    elif max_weighted_dev <= 0.35:
        quality = "Aceptable"
    else:
        quality = "Revisar"

    summary_rows = []
    for state in picker_state:
        fams = sorted({
            str(row.get("family") or "Sin Familia")
            for row in state["rows"]
            if not bool(row.get("is_corte", False))
        })
        load_pct = _normalized_picker_load(state["sku_count"], state["units"], target_skus, target_units) * 100.0
        summary_rows.append({
            "Picker": state["name"],
            "SKU": int(state["sku_count"]),
            "Unidades": int(state["units"]),
            "Familias": len(fams),
            "Detalle familias": ", ".join(fams) if fams else "-",
            "Carga estimada": f"{load_pct:.0f}%",
        })

    return {
        "assignments": [state["rows"] for state in picker_state],
        "title_ml_by_sku": title_ml_by_sku,
        "summary": pd.DataFrame(summary_rows),
        "metrics": {
            "total_skus": total_skus,
            "total_units": total_units,
            "total_families": total_families,
            "split_families": len(split_family_names),
            "split_family_names": split_family_names,
            "avg_skus": avg_skus,
            "avg_units": avg_units,
            "min_skus": min(sku_counts) if sku_counts else 0,
            "max_skus": max(sku_counts) if sku_counts else 0,
            "min_units": min(unit_counts) if unit_counts else 0,
            "max_units": max(unit_counts) if unit_counts else 0,
            "sku_imbalance_pct": sku_imbalance,
            "unit_imbalance_pct": unit_imbalance,
            "max_weighted_deviation_pct": max_weighted_dev * 100.0,
            "quality": quality,
        },
    }


def _render_sku_distribution_preview(plan: dict):
    """Panel visual de validación previo a crear las OTs."""
    metrics = plan.get("metrics") or {}
    summary = plan.get("summary")

    st.subheader("Distribución propuesta por familia")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("SKU de picking", int(metrics.get("total_skus", 0) or 0))
    c2.metric("Unidades", int(metrics.get("total_units", 0) or 0))
    c3.metric("Familias", int(metrics.get("total_families", 0) or 0))
    c4.metric("Familias divididas", int(metrics.get("split_families", 0) or 0))

    if isinstance(summary, pd.DataFrame) and not summary.empty:
        st.dataframe(summary, use_container_width=True, hide_index=True)

    st.caption(
        f"Objetivo dinámico: {float(metrics.get('avg_skus', 0.0)):.1f} SKU y "
        f"{float(metrics.get('avg_units', 0.0)):.1f} unidades por picker. "
        f"Rango SKU: {int(metrics.get('min_skus', 0))}–{int(metrics.get('max_skus', 0))}. "
        f"Desviación máx. SKU: {float(metrics.get('sku_imbalance_pct', 0.0)):.1f}% · "
        f"Desviación máx. unidades: {float(metrics.get('unit_imbalance_pct', 0.0)):.1f}%."
    )

    quality = str(metrics.get("quality") or "").strip()
    if quality == "Buena":
        st.success("Calidad del reparto: BUENA. Se priorizaron las familias manteniendo una carga equilibrada.")
    elif quality == "Aceptable":
        st.info("Calidad del reparto: ACEPTABLE. La estructura de familias limita un balance más exacto sin fragmentarlas de más.")
    elif quality == "Revisar":
        st.warning("Calidad del reparto: REVISAR. Hay SKU o familias cuya carga individual dificulta igualar más a los pickers.")
    elif quality:
        st.info(f"Calidad del reparto: {quality}.")

    split_names = metrics.get("split_family_names") or []
    if split_names:
        st.caption("Familias divididas sólo por balance: " + ", ".join(map(str, split_names)))
    else:
        st.caption("No fue necesario dividir ninguna familia para esta carga.")


def _filter_sales_not_loaded_for_preview(sales_df: pd.DataFrame) -> pd.DataFrame:
    """Replica para la vista previa el filtro de ventas ya cargadas usado al anexar tandas."""
    if sales_df is None or sales_df.empty or "ml_order_id" not in sales_df.columns:
        return sales_df.copy() if isinstance(sales_df, pd.DataFrame) else pd.DataFrame()

    work = sales_df.copy()
    work["ml_order_id"] = work["ml_order_id"].astype(str).str.strip()
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("""
            SELECT DISTINCT TRIM(o.ml_order_id)
            FROM ot_orders oo
            JOIN orders o ON o.id = oo.order_id
        """)
        existing = {str(r[0]).strip() for r in c.fetchall() if str(r[0]).strip()}
    except Exception:
        existing = set()
    conn.close()
    return work[~work["ml_order_id"].isin(existing)].copy()

def save_orders_and_build_ots(
    sales_df: pd.DataFrame,
    inv_map_sku: dict,
    num_pickers: int,
    model: str = "VENTAS",
    familia_map_sku: dict | None = None,
    source_label: str | None = None,
):
    """
    Genera la tanda de picking.

    model:
      - "VENTAS" (actual): reparte ventas por OT y crea tareas por SKU dentro de esas ventas.
      - "SKU" (nuevo): agrupa SKUs por Familia (desde maestro) y asigna familias a OTs (batch picking).
        Nota: para evitar conflictos con pantallas antiguas, igual se mantiene la asignación de ventas->OT
        en ot_orders (registro de ventas por OT), pero las tareas de picking se construyen por familia/SKU.
    """
    model = (model or "VENTAS").upper().strip()
    if model not in ("VENTAS", "SKU"):
        model = "VENTAS"

    familia_map_sku = familia_map_sku or {}
    picker_names = [f"P{i+1}" for i in range(max(1, int(num_pickers or 1)))]
    batch_key = f"PK-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-{''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(4))}"
    batch_label = _build_picking_batch_label(source_label, model, picker_names)

    conn = get_conn()
    c = conn.cursor()

    # SKUs que se van a CORTES (no aparecen en picking)
    cortes_set = load_cortes_set()

    # Reset corrida (no borra histórico; eso lo hace admin reset total)
    c.execute("DELETE FROM picking_tasks;")
    c.execute("DELETE FROM picking_incidences;")
    c.execute("DELETE FROM cortes_tasks;")
    c.execute("DELETE FROM ot_orders;")
    c.execute("DELETE FROM picking_ots;")
    c.execute("DELETE FROM pickers;")

    order_id_by_ml = {}
    for ml_order_id, g in sales_df.groupby("ml_order_id"):
        ml_order_id = str(ml_order_id).strip()
        buyer = str(g["buyer"].iloc[0]) if "buyer" in g.columns else ""
        created = now_iso()

        c.execute("SELECT id FROM orders WHERE ml_order_id = ?", (ml_order_id,))
        row = c.fetchone()
        if row:
            order_id = row[0]
            c.execute("UPDATE orders SET buyer=?, created_at=? WHERE id=?", (buyer, created, order_id))
            c.execute("DELETE FROM order_items WHERE order_id=?", (order_id,))
        else:
            c.execute("INSERT INTO orders (ml_order_id, buyer, created_at) VALUES (?,?,?)", (ml_order_id, buyer, created))
            order_id = c.lastrowid

        order_id_by_ml[ml_order_id] = order_id

        for _, r in g.iterrows():
            sku = normalize_sku(r["sku_ml"])
            qty = int(r["qty"])
            title_ml = str(r.get("title_ml", "") or "").strip()
            title_tec = inv_map_sku.get(sku, "")
            title_eff = title_tec if title_tec else title_ml

            c.execute(
                "INSERT INTO order_items (order_id, sku_ml, title_ml, title_tec, qty) VALUES (?,?,?,?,?)",
                (order_id, sku, title_eff, title_tec, qty)
            )

    # pickers
    picker_ids = []
    for name in picker_names:
        c.execute("INSERT INTO pickers (name) VALUES (?)", (name,))
        picker_ids.append(c.lastrowid)

    # ots
    ot_ids = []
    for pid in picker_ids:
        c.execute(
            "INSERT INTO picking_ots (ot_code, picker_id, status, created_at, closed_at, model, batch_key, batch_label) VALUES (?,?,?,?,?,?,?,?)",
            ("", pid, "OPEN", now_iso(), None, model, batch_key, batch_label)
        )
        ot_id = c.lastrowid
        ot_code = f"OT{ot_id:06d}"
        c.execute("UPDATE picking_ots SET ot_code=? WHERE id=?", (ot_code, ot_id))
        ot_ids.append(ot_id)

    # Mantener asignación de ventas -> OT (para compatibilidad con módulos existentes)
    unique_orders = sales_df[["ml_order_id"]].drop_duplicates().reset_index(drop=True)
    assignments = {}
    for idx, row in unique_orders.iterrows():
        ot_id = ot_ids[idx % len(ot_ids)]
        assignments[str(row["ml_order_id"]).strip()] = ot_id

    for idx, (ml_order_id, ot_id) in enumerate(assignments.items()):
        order_id = order_id_by_ml[ml_order_id]
        mesa = (idx % NUM_MESAS) + 1
        c.execute("INSERT INTO ot_orders (ot_id, order_id) VALUES (?,?)", (ot_id, order_id))

    if model == "VENTAS":
        # === Modelo actual (sin cambios) ===
        for ot_id in ot_ids:
            c.execute("""
                SELECT oi.sku_ml,
                       COALESCE(NULLIF(oi.title_tec,''), oi.title_ml) AS title,
                       MAX(COALESCE(oi.title_tec,'')) AS title_tec_any,
                       SUM(oi.qty) as total
                FROM ot_orders oo
                JOIN order_items oi ON oi.order_id = oo.order_id
                WHERE oo.ot_id = ?
                GROUP BY oi.sku_ml, title
                ORDER BY CAST(oi.sku_ml AS INTEGER), oi.sku_ml
            """, (ot_id,))
            rows = c.fetchall()
            for sku, title, title_tec_any, total in rows:
                if sku in cortes_set:
                    c.execute(
                        "INSERT INTO cortes_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, created_at) VALUES (?,?,?,?,?,?)",
                        (ot_id, sku, title, title_tec_any, int(total), now_iso())
                    )
                else:
                    c.execute("""
                    INSERT INTO picking_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, qty_picked, status, decided_at, confirm_mode, family)
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                    """, (ot_id, sku, title, title_tec_any, int(total), 0, "PENDING", None, None, None))

        conn.commit()
        conn.close()
        _picking_meta_set("intentional_reset", "")
        queue_picking_batch_snapshot(batch_key, motivo="LOTE_CREADO", include_lote_created=True)
        return {"created": True, "reason": "ok", "new_orders": int(sales_df["ml_order_id"].nunique()), "picker_names": picker_names, "batch_key": batch_key, "batch_label": batch_label}

    # === Modelo por SKU + Familia: prioridad familia + balance dinámico ===
    # El planificador trabaja con N pickers, conserva cada SKU completo y sólo divide
    # una familia cuando mantenerla íntegra rompe el balance objetivo.
    plan = _plan_sku_family_distribution(
        sales_df,
        len(ot_ids),
        familia_map_sku=familia_map_sku,
        cortes_set=cortes_set,
        picker_names=picker_names,
    )
    title_ml_by_sku = plan.get("title_ml_by_sku") or {}
    assigned_rows = plan.get("assignments") or []

    # Insertar exactamente los SKU asignados a cada OT. Un SKU nunca se duplica entre OTs.
    for ot_pos, ot_id in enumerate(ot_ids):
        rows = assigned_rows[ot_pos] if ot_pos < len(assigned_rows) else []
        rows = sorted(
            rows,
            key=lambda r: (
                str(r.get("family") or ""),
                int(str(r.get("sku_ml"))) if str(r.get("sku_ml", "")).isdigit() else 10**18,
                str(r.get("sku_ml") or ""),
            ),
        )

        for r in rows:
            fam = str(r.get("family") or "Sin Familia")
            sku = normalize_sku(r.get("sku_ml"))
            total = int(r.get("qty") or 0)
            if not sku or total <= 0:
                continue
            title_tec = inv_map_sku.get(sku, "") or ""
            title_ml = title_ml_by_sku.get(sku, "") or ""
            title_eff = title_tec.strip() if title_tec.strip() else title_ml.strip()

            if sku in cortes_set:
                c.execute(
                    "INSERT INTO cortes_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, created_at) VALUES (?,?,?,?,?,?)",
                    (ot_id, sku, title_eff, title_tec, total, now_iso())
                )
            else:
                c.execute("""
                    INSERT INTO picking_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, qty_picked, status, decided_at, confirm_mode, family)
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                """, (ot_id, sku, title_eff, title_tec, total, 0, "PENDING", None, None, fam))

    conn.commit()
    conn.close()
    _picking_meta_set("intentional_reset", "")
    queue_picking_batch_snapshot(batch_key, motivo="LOTE_CREADO", include_lote_created=True)
    return {"created": True, "reason": "ok", "new_orders": int(sales_df["ml_order_id"].nunique()), "picker_names": picker_names, "batch_key": batch_key, "batch_label": batch_label}


def append_orders_and_build_ots(
    sales_df: pd.DataFrame,
    inv_map_sku: dict,
    num_pickers: int,
    model: str = "VENTAS",
    familia_map_sku: dict | None = None,
    source_label: str | None = None,
):
    """Agrega una nueva carga de picking sin borrar la tanda actual."""
    model = (model or "VENTAS").upper().strip()
    if model not in ("VENTAS", "SKU"):
        model = "VENTAS"

    familia_map_sku = familia_map_sku or {}
    sales_df = sales_df.copy()
    if sales_df.empty:
        return {"created": False, "reason": "empty", "new_orders": 0, "picker_names": []}

    sales_df["ml_order_id"] = sales_df["ml_order_id"].astype(str).str.strip()

    conn = get_conn()
    c = conn.cursor()

    try:
        c.execute("""
            SELECT DISTINCT TRIM(o.ml_order_id)
            FROM ot_orders oo
            JOIN orders o ON o.id = oo.order_id
        """)
        existing_loaded = {str(r[0]).strip() for r in c.fetchall() if str(r[0]).strip()}
    except Exception:
        existing_loaded = set()

    new_order_ids = [oid for oid in sales_df["ml_order_id"].drop_duplicates().tolist() if str(oid).strip() and str(oid).strip() not in existing_loaded]
    if not new_order_ids:
        conn.close()
        return {"created": False, "reason": "duplicate", "new_orders": 0, "picker_names": []}

    sales_df = sales_df[sales_df["ml_order_id"].isin(new_order_ids)].copy()

    existing_picker_names = _get_current_picker_names()
    picker_numbers = _next_picker_numbers(existing_picker_names, int(num_pickers))
    picker_names = [f"P{n}" for n in picker_numbers]
    batch_key = f"PK-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-{''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(4))}"
    batch_label = _build_picking_batch_label(source_label, model, picker_names)

    cortes_set = load_cortes_set()
    order_id_by_ml = {}
    for ml_order_id, g in sales_df.groupby("ml_order_id"):
        ml_order_id = str(ml_order_id).strip()
        buyer = str(g["buyer"].iloc[0]) if "buyer" in g.columns else ""
        created = now_iso()

        c.execute("SELECT id FROM orders WHERE ml_order_id = ?", (ml_order_id,))
        row = c.fetchone()
        if row:
            order_id = row[0]
            c.execute("UPDATE orders SET buyer=?, created_at=? WHERE id=?", (buyer, created, order_id))
            c.execute("DELETE FROM order_items WHERE order_id=?", (order_id,))
        else:
            c.execute("INSERT INTO orders (ml_order_id, buyer, created_at) VALUES (?,?,?)", (ml_order_id, buyer, created))
            order_id = c.lastrowid

        order_id_by_ml[ml_order_id] = order_id

        for _, r in g.iterrows():
            sku = normalize_sku(r["sku_ml"])
            qty = int(r["qty"])
            title_ml = str(r.get("title_ml", "") or "").strip()
            title_tec = inv_map_sku.get(sku, "")
            title_eff = title_tec if title_tec else title_ml
            c.execute(
                "INSERT INTO order_items (order_id, sku_ml, title_ml, title_tec, qty) VALUES (?,?,?,?,?)",
                (order_id, sku, title_eff, title_tec, qty)
            )

    picker_ids = []
    for name in picker_names:
        c.execute("INSERT OR IGNORE INTO pickers (name) VALUES (?)", (name,))
        c.execute("SELECT id FROM pickers WHERE name=?", (name,))
        row = c.fetchone()
        if row:
            picker_ids.append(int(row[0]))

    ot_ids = []
    for pid in picker_ids:
        c.execute(
            "INSERT INTO picking_ots (ot_code, picker_id, status, created_at, closed_at, model, batch_key, batch_label) VALUES (?,?,?,?,?,?,?,?)",
            ("", pid, "OPEN", now_iso(), None, model, batch_key, batch_label)
        )
        ot_id = c.lastrowid
        ot_code = f"OT{ot_id:06d}"
        c.execute("UPDATE picking_ots SET ot_code=? WHERE id=?", (ot_code, ot_id))
        ot_ids.append(ot_id)

    unique_orders = sales_df[["ml_order_id"]].drop_duplicates().reset_index(drop=True)
    assignments = {}
    for idx, row in unique_orders.iterrows():
        ot_id = ot_ids[idx % len(ot_ids)]
        assignments[str(row["ml_order_id"]).strip()] = ot_id

    for ml_order_id, ot_id in assignments.items():
        order_id = order_id_by_ml[ml_order_id]
        c.execute("INSERT INTO ot_orders (ot_id, order_id) VALUES (?,?)", (ot_id, order_id))

    if model == "VENTAS":
        for ot_id in ot_ids:
            c.execute("""
                SELECT oi.sku_ml,
                       COALESCE(NULLIF(oi.title_tec,''), oi.title_ml) AS title,
                       MAX(COALESCE(oi.title_tec,'')) AS title_tec_any,
                       SUM(oi.qty) as total
                FROM ot_orders oo
                JOIN order_items oi ON oi.order_id = oo.order_id
                WHERE oo.ot_id = ?
                GROUP BY oi.sku_ml, title
                ORDER BY CAST(oi.sku_ml AS INTEGER), oi.sku_ml
            """, (ot_id,))
            rows = c.fetchall()
            for sku, title, title_tec_any, total in rows:
                if sku in cortes_set:
                    c.execute(
                        "INSERT INTO cortes_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, created_at) VALUES (?,?,?,?,?,?)",
                        (ot_id, sku, title, title_tec_any, int(total), now_iso())
                    )
                else:
                    c.execute("""
                    INSERT INTO picking_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, qty_picked, status, decided_at, confirm_mode, family)
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                    """, (ot_id, sku, title, title_tec_any, int(total), 0, "PENDING", None, None, None))

        conn.commit()
        conn.close()
        _picking_meta_set("intentional_reset", "")
        queue_picking_batch_snapshot(batch_key, motivo="LOTE_CREADO", include_lote_created=True)
        return {"created": True, "reason": "ok", "new_orders": len(new_order_ids), "picker_names": picker_names, "batch_key": batch_key, "batch_label": batch_label}

    # Modelo SKU/Familia con el mismo planificador usado por la vista previa.
    plan = _plan_sku_family_distribution(
        sales_df,
        len(ot_ids),
        familia_map_sku=familia_map_sku,
        cortes_set=cortes_set,
        picker_names=picker_names,
    )
    title_ml_by_sku = plan.get("title_ml_by_sku") or {}
    assigned_rows = plan.get("assignments") or []

    for ot_pos, ot_id in enumerate(ot_ids):
        rows = assigned_rows[ot_pos] if ot_pos < len(assigned_rows) else []
        rows = sorted(
            rows,
            key=lambda r: (
                str(r.get("family") or ""),
                int(str(r.get("sku_ml"))) if str(r.get("sku_ml", "")).isdigit() else 10**18,
                str(r.get("sku_ml") or ""),
            ),
        )
        for r in rows:
            fam = str(r.get("family") or "Sin Familia")
            sku = normalize_sku(r.get("sku_ml"))
            total = int(r.get("qty") or 0)
            if not sku or total <= 0:
                continue
            title_tec = inv_map_sku.get(sku, "") or ""
            title_ml = title_ml_by_sku.get(sku, "") or ""
            title_eff = title_tec.strip() if title_tec.strip() else title_ml.strip()
            if sku in cortes_set:
                c.execute(
                    "INSERT INTO cortes_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, created_at) VALUES (?,?,?,?,?,?)",
                    (ot_id, sku, title_eff, title_tec, total, now_iso())
                )
            else:
                c.execute("""
                    INSERT INTO picking_tasks (ot_id, sku_ml, title_ml, title_tec, qty_total, qty_picked, status, decided_at, confirm_mode, family)
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                """, (ot_id, sku, title_eff, title_tec, total, 0, "PENDING", None, None, fam))

    conn.commit()
    conn.close()
    _picking_meta_set("intentional_reset", "")
    queue_picking_batch_snapshot(batch_key, motivo="LOTE_CREADO", include_lote_created=True)
    return {"created": True, "reason": "ok", "new_orders": len(new_order_ids), "picker_names": picker_names, "batch_key": batch_key, "batch_label": batch_label}



# =========================
# UI: LOBBY APP (MODO)
# =========================
def page_app_lobby():
    st.markdown("## Ferretería Aurora – WMS")
    st.caption("Selecciona el flujo de trabajo")

    st.markdown(
        """
        <style>
        .lobbybtn button {
            width: 100% !important;
            padding: 22px 14px !important;
            font-size: 22px !important;
            font-weight: 900 !important;
            border-radius: 18px !important;
        }
        .lobbywrap { max-width: 900px; margin: 0 auto; }
        </style>
        """,
        unsafe_allow_html=True
    )

    st.markdown('<div class="lobbywrap">', unsafe_allow_html=True)
    colA, colB = st.columns(2)

    with colA:
        st.markdown('<div class="lobbybtn">', unsafe_allow_html=True)
        if st.button("📦 Picking pedidos Flex y Colecta", key="mode_flex_pick"):
            st.session_state.app_mode = "FLEX_PICK"
            st.session_state.pop("selected_picker", None)
            st.rerun()
        st.markdown("</div>", unsafe_allow_html=True)
        st.caption("Picking por OT, incidencias, admin, cortes, etc.")

    with colB:
        st.markdown('<div class="lobbybtn">', unsafe_allow_html=True)
        if st.button("🧾 Sorting pedidos Flex y Colecta", key="mode_sorting"):
            st.session_state.app_mode = "SORTING"
            st.rerun()
        st.markdown("</div>", unsafe_allow_html=True)
        st.caption("Camarero por mesa/página (1 página = 1 mesa).")

    st.markdown("</div>", unsafe_allow_html=True)


def page_import(inv_map_sku: dict, familia_map_sku: dict):
    st.header("Importar ventas")

    flash = st.session_state.get("picking_import_flash")
    if flash:
        if isinstance(flash, dict):
            level = str(flash.get("level") or "success").lower().strip()
            msg = str(flash.get("message") or "").strip()
        else:
            level = "success"
            msg = str(flash).strip()
        if msg:
            if level == "warning":
                st.warning(msg)
            elif level == "error":
                st.error(msg)
            else:
                st.success(msg)
        st.session_state.pop("picking_import_flash", None)

    batches = _get_picking_batches_summary()
    if batches:
        st.subheader("Tandas de picking activas")
        cols = st.columns(min(3, len(batches)))
        for i, batch in enumerate(batches):
            with cols[i % len(cols)]:
                with st.container(border=True):
                    st.markdown(f"**{batch['batch_label']}**")
                    st.caption(f"Creada: {to_chile_display(batch['created_at'])}")
                    total = int(batch.get('total_tasks', 0) or 0)
                    done = int(batch.get('done_tasks', 0) or 0)
                    pct = float(batch.get('progress_pct', 0.0) or 0.0)
                    st.progress(min(max(pct / 100.0, 0.0), 1.0))
                    st.caption(f"{done}/{total} tareas resueltas · {pct:.1f}%")
                    st.write(f"**Pickeadores:** {batch.get('pickers') or '-'}")
                    a, b, c = st.columns(3)
                    ship_count = int(batch.get('shipment_count', 0) or 0)
                    sale_count = int(batch.get('sale_count', 0) or 0)
                    ref_caption = "Envíos" if ship_count and not sale_count else (
                        "Ventas / paquetes" if sale_count and not ship_count else "Referencias"
                    )
                    a.metric(ref_caption, int(batch.get('orders_count', 0) or 0))
                    b.metric("Líneas SKU", int(batch.get('line_count', 0) or 0))
                    c.metric("Unidades", int(batch.get('unit_count', 0) or 0))
                    st.caption(f"OTs abiertas: {int(batch.get('open_ots', 0) or 0)}")
        st.divider()

    origen = st.radio("Origen", ["Excel Mercado Libre", "Control/Manifiesto PDF"], horizontal=True)
    num_pickers = st.number_input("Cantidad de pickeadores nuevos para esta carga", min_value=1, max_value=20, value=3 if batches else 5, step=1)
    model_pick = st.radio("Elegir modelo", ["Por ventas", "Por sku"], horizontal=True)

    next_names = [f"P{n}" for n in _next_picker_numbers(_get_current_picker_names(), int(num_pickers))]
    st.info(f"Esta carga creará: **{', '.join(next_names)}**")

    source_label = ""
    if origen == "Excel Mercado Libre":
        file = st.file_uploader("Ventas ML (xlsx)", type=["xlsx"], key="ml_excel")
        if not file:
            st.info("Sube el Excel de ventas.")
            return
        source_label = getattr(file, "name", "Excel ML")
        sales_df = import_sales_excel(file)
    else:
        pdf_files = st.file_uploader(
            "Control/Manifiesto Mercado Libre (PDF)",
            type=["pdf"], accept_multiple_files=True, key="ml_pdf",
            help="Puedes cargar varios Control PDF antiguos (Venta:) o nuevos (Envio:), con SKU y Cantidad."
        )
        if not pdf_files:
            st.info("Sube los Control PDF con Venta: o Envio:, además de SKU y Cantidad por producto.")
            return
        try:
            with st.spinner("Leyendo y validando el contenido de los PDF..."):
                pdf_dfs = [_cached_parse_manifest_pdf(pdf_file.getvalue()) for pdf_file in pdf_files]
                # No mezclar dos archivos que repitan una misma venta: podría
                # duplicar sus cantidades al sumar SKU.
                ids_seen = set()
                for pdf_file, pdf_df in zip(pdf_files, pdf_dfs):
                    ids_in_file = set(pdf_df["ml_order_id"].astype(str))
                    repeated = ids_seen.intersection(ids_in_file)
                    if repeated:
                        raise ValueError(
                            f"La venta {sorted(repeated)[0]} aparece en más de un PDF. "
                            "Quita los documentos repetidos para evitar duplicar unidades."
                        )
                    ids_seen.update(ids_in_file)
                # No mezclar referencias de distinto tipo: el mismo paquete
                # podría estar duplicado en formato viejo y nuevo.
                ref_types = {
                    "SHIPMENT" if str(ref).startswith("SHIPMENT:") else "SALE"
                    for pdf_df in pdf_dfs for ref in pdf_df["ml_order_id"].astype(str)
                }
                if len(ref_types) > 1:
                    raise ValueError(
                        "La carga contiene PDFs con Venta: y otros con Envio:. "
                        "No es seguro deduplicar órdenes contra envíos sin equivalencias. "
                        "Cárgalos por separado y evita incluir ventas repetidas."
                    )
                sales_df = pd.concat(pdf_dfs, ignore_index=True)
        except Exception as exc:
            st.error(f"No se pudieron validar los PDF: {exc}")
            st.info("No se modificó ninguna tanda ni OT. El Excel de ventas sigue disponible.")
            return

        source_label = ", ".join(file.name for file in pdf_files)
        # El manifiesto suele traer solo SKU; se completa el título desde Kame.
        sales_df["title_ml"] = sales_df["sku_ml"].map(inv_map_sku).fillna("")
        is_shipment_pdf = sales_df["ml_order_id"].astype(str).str.startswith("SHIPMENT:").all()
        reference_name = "envíos (Shipment ID)" if is_shipment_pdf else "ventas (Order ID)"
        refs_detail = _picking_reference_detail(sales_df)
        ref_count = len(refs_detail)
        line_count = len(sales_df)
        unit_count = int(sales_df["qty"].sum())
        st.success("Los documentos PDF se leyeron correctamente.")
        a, b, c = st.columns(3)
        a.metric("Envíos (Shipment ID)" if is_shipment_pdf else "Ventas (Order ID)", ref_count)
        b.metric("Líneas de SKU", line_count)
        c.metric("Unidades", unit_count)
        st.caption(
            "Cada línea es un producto SKU dentro de una referencia y puede tener más de una unidad. "
            "Una referencia puede contener varias líneas de producto."
        )
        if is_shipment_pdf:
            st.caption("En el reparto 'Por ventas', cada Shipment ID se asigna como una referencia de envío completa.")
            if ref_count == line_count:
                st.info(
                    "En estos PDF se detectó una línea SKU por cada Shipment ID. "
                    "Que ambas cifras sean iguales no demuestra un error ni indica la cantidad real de ventas. "
                    "Para contar ventas originales hace falta la correspondencia Order ID / Shipment ID."
                )
            else:
                st.info(
                    "Algunos envíos contienen varias líneas SKU. "
                    "Estos documentos permiten contar envíos, pero no ventas originales "
                    "sin una relación entre Order ID y Shipment ID."
                )
        with st.expander("Ver desglose por envío / venta", expanded=False):
            st.dataframe(refs_detail, use_container_width=True, hide_index=True)
        if is_shipment_pdf:
            st.info(
                "Este Control identifica ENVIOS, no números originales de venta. "
                "El WMS guardará referencias SHIPMENT:<ID> para evitar confundirlas "
                "con Order ID/Pack ID. No mezcles estas mismas ventas con un Excel "
                "u otro manifiesto antiguo: sin equivalencias no se pueden "
                "detectar duplicados entre identificadores diferentes."
            )
        unknown_skus = sorted(set(sales_df["sku_ml"]) - set(inv_map_sku))
        if unknown_skus:
            st.warning(
                f"{len(unknown_skus)} SKU no aparecen en el maestro Kame: "
                + ", ".join(unknown_skus[:12])
                + ("..." if len(unknown_skus) > 12 else "")
                + ". Revisa estos códigos antes de crear OTs."
            )

    # Guardarraíl: un Shipment ID no equivale a Order ID/Pack ID.
    # Sin un cruce oficial, no podemos detectar que ambas fuentes representen
    # la misma venta, por lo que nunca se combinan en una tanda activa.
    if batches:
        incoming_types = {
            "SHIPMENT" if str(ref).startswith("SHIPMENT:") else "SALE"
            for ref in sales_df["ml_order_id"].astype(str)
        }
        conn_refs = get_conn()
        try:
            active_refs = [str(r[0] or "") for r in conn_refs.execute(
                "SELECT DISTINCT o.ml_order_id FROM ot_orders oo "
                "JOIN orders o ON o.id=oo.order_id"
            ).fetchall()]
        finally:
            conn_refs.close()
        active_types = {
            "SHIPMENT" if ref.startswith("SHIPMENT:") else "SALE"
            for ref in active_refs if ref
        }
        if active_types and incoming_types != active_types:
            st.error(
                "La tanda activa usa identificadores de otro tipo "
                "(Order ID/Pack ID frente a Shipment ID). "
                "Sin un cruce oficial entre ellos no se puede garantizar que "
                "las ventas sean distintas. No se creó ninguna OT. "
                "Finaliza la tanda actual o utiliza documentos con el mismo tipo de referencia."
            )
            return

    st.subheader("Vista previa")
    st.dataframe(sales_df.head(30))

    # Vista previa operativa sólo para el modelo Por SKU. Usa exactamente el mismo
    # planificador que luego escribe las tareas, por lo que el reparto mostrado es el real.
    if model_pick.startswith("Por sku"):
        preview_sales_df = _filter_sales_not_loaded_for_preview(sales_df) if batches else sales_df.copy()
        if preview_sales_df.empty:
            st.warning("No hay ventas nuevas para repartir en esta carga.")
        else:
            preview_plan = _plan_sku_family_distribution(
                preview_sales_df,
                int(num_pickers),
                familia_map_sku=familia_map_sku,
                cortes_set=load_cortes_set(),
                picker_names=next_names,
            )
            _render_sku_distribution_preview(preview_plan)

    action_label = "Agregar carga y generar nuevas OTs" if batches else "Cargar y generar OTs"
    if st.button(action_label):
        model = "VENTAS" if model_pick.startswith("Por ventas") else "SKU"
        if batches:
            result = append_orders_and_build_ots(
                sales_df,
                inv_map_sku,
                int(num_pickers),
                model=model,
                familia_map_sku=familia_map_sku,
                source_label=source_label,
            )
            if not result.get("created"):
                if result.get("reason") == "duplicate":
                    st.session_state["picking_import_flash"] = {
                        "level": "warning",
                        "message": "No se agregó una nueva tanda porque todas las ventas de este archivo ya estaban cargadas en la corrida actual.",
                    }
                    st.rerun()
                else:
                    st.session_state["picking_import_flash"] = {
                        "level": "warning",
                        "message": "No se pudo crear una nueva tanda con este archivo.",
                    }
                    st.rerun()
            else:
                picker_names = [str(x).strip() for x in (result.get('picker_names') or []) if str(x).strip()]
                ots_created = int(result.get('ots_created') or len(picker_names) or 0)
                pickers_txt = ", ".join(picker_names) if picker_names else f"{ots_created} OT{'s' if ots_created != 1 else ''}"
                st.session_state["picking_import_flash"] = {
                    "level": "success",
                    "message": f"Nueva carga creada correctamente: {pickers_txt}. Ya puedes ir a Picking.",
                }
                st.rerun()
        else:
            save_orders_and_build_ots(
                sales_df, inv_map_sku, int(num_pickers), model=model,
                familia_map_sku=familia_map_sku, source_label=source_label
            )
            st.session_state["picking_import_flash"] = {
                "level": "success",
                "message": "OTs creadas. Anda a Picking y selecciona P1, P2, ...",
            }
            st.rerun()


# =========================
# UI: CORTES (PDF de la tanda)
# =========================
def page_cortes_pdf_batch():
    st.header("Cortes de la tanda (PDF)")
    st.caption("Lista de productos que requieren corte manual (rollos). No aparecen en el picking PDA.")

    conn = get_conn()
    c = conn.cursor()
    c.execute("""
        SELECT po.ot_code,
               ct.sku_ml,
               COALESCE(NULLIF(ct.title_tec,''), ct.title_ml) AS title,
               ct.qty_total
        FROM cortes_tasks ct
        JOIN picking_ots po ON po.id = ct.ot_id
        ORDER BY po.ot_code, CAST(ct.sku_ml AS INTEGER), ct.sku_ml
    """)
    rows = c.fetchall()
    conn.close()

    if not rows:
        st.info("No hay SKUs de corte en la tanda actual.")
        return

    df_raw = pd.DataFrame(rows, columns=["OT", "SKU", "Producto", "Cantidad"])

    # Consolidar por SKU (mismo producto) sumando cantidades
    df = (
        df_raw.groupby(["SKU", "Producto"], as_index=False)
        .agg(Cantidad=("Cantidad", "sum"), OTs=("OT", lambda s: sorted(set(map(str, s)))))
    )
    df["OTs"] = df["OTs"].apply(lambda xs: ", ".join(xs))
    # Orden por SKU numérico si aplica
    try:
        df["_sku_num"] = pd.to_numeric(df["SKU"], errors="coerce")
        df = df.sort_values(["_sku_num", "SKU"]).drop(columns=["_sku_num"])
    except Exception:
        df = df.sort_values(["SKU"])

    st.dataframe(df[["SKU", "Producto", "Cantidad"]], use_container_width=True, hide_index=True)

    from io import BytesIO
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfgen import canvas
    import textwrap

    buffer = BytesIO()
    pdf = canvas.Canvas(buffer, pagesize=A4)
    w, h = A4
    y = h - 40

    pdf.setFont("Helvetica-Bold", 14)
    pdf.drawString(40, y, "Ferretería Aurora - Cortes")
    y -= 18
    pdf.setFont("Helvetica", 10)
    pdf.drawString(40, y, f"Generado: {to_chile_display(now_iso())}")
    y -= 22

    pdf.setFont("Helvetica-Bold", 10)
    pdf.drawString(40, y, "SKU")
    pdf.drawString(140, y, "Producto")
    pdf.drawString(520, y, "Cant.")
    y -= 14

    pdf.setFont("Helvetica", 10)
    for _, r in df.iterrows():
        if y < 60:
            pdf.showPage()
            y = h - 40
            pdf.setFont("Helvetica-Bold", 14)
            pdf.drawString(40, y, "Ferretería Aurora - Cortes")
            y -= 18
            pdf.setFont("Helvetica", 10)
            pdf.drawString(40, y, f"Generado: {to_chile_display(now_iso())}")
            y -= 22
            pdf.setFont("Helvetica-Bold", 10)
            pdf.drawString(40, y, "SKU")
            pdf.drawString(140, y, "Producto")
            pdf.drawString(460, y, "OTs")
            pdf.drawString(540, y, "Cant.")
            y -= 14
            pdf.setFont("Helvetica", 10)

        sku = str(r["SKU"])
        title_full = str(r["Producto"])
        qty = str(int(r["Cantidad"]))

        # Envolver título en 2 líneas máximo para que no se corte ni se mezcle con la cantidad
        wrap_width = 62  # aprox. caracteres para la columna de Producto en A4
        lines = textwrap.wrap(title_full, width=wrap_width)[:2]
        if not lines:
            lines = [""]

        # Línea 1: SKU + Producto + Cantidad
        pdf.drawString(40, y, sku)
        pdf.drawString(140, y, lines[0])
        pdf.drawRightString(565, y, qty)
        y -= 12

        # Línea 2 (si aplica): continuación del producto (sin tocar cantidad)
        if len(lines) > 1:
            pdf.drawString(140, y, lines[1])
            y -= 12

    pdf.save()
    pdf_bytes = buffer.getvalue()
    buffer.close()

    st.download_button(
        "⬇️ Descargar PDF de Cortes (tanda)",
        data=pdf_bytes,
        file_name=f"cortes_tanda_{now_iso().replace(':','-')}.pdf",
        mime="application/pdf",
        use_container_width=True,
    )


# =========================
# UI: PICKING (FLEX)
# =========================
def picking_lobby():
    st.markdown("### Picking")
    st.caption("Selecciona tu pickeador")

    conn = get_conn()
    c = conn.cursor()
    c.execute("SELECT name FROM pickers ORDER BY name")
    rows = c.fetchall()
    conn.close()

    if not rows:
        st.info("Aún no hay pickeadores. Primero importa ventas y genera OTs.")
        return False

    pickers = [r[0] for r in rows]

    st.markdown(
        """
        <style>
        .bigbtn button {
            width: 100% !important;
            padding: 18px 10px !important;
            font-size: 22px !important;
            font-weight: 900 !important;
            border-radius: 16px !important;
        }
        </style>
        """,
        unsafe_allow_html=True
    )

    cols = st.columns(3)
    chosen = None
    for i, p in enumerate(pickers):
        with cols[i % 3]:
            st.markdown('<div class="bigbtn">', unsafe_allow_html=True)
            if st.button(p, key=f"pick_{p}"):
                chosen = p
            st.markdown('</div>', unsafe_allow_html=True)

    if chosen:
        st.session_state.selected_picker = chosen
        st.rerun()

    return "selected_picker" in st.session_state


def page_picking():
    if "selected_picker" not in st.session_state:
        ok = picking_lobby()
        if not ok:
            return

    picker_name = st.session_state.get("selected_picker", "")
    if not picker_name:
        st.session_state.pop("selected_picker", None)
        st.rerun()

    topA, topB = st.columns([2, 1])
    with topA:
        st.markdown(f"### Picking (PDA) — {picker_name}")
    with topB:
        if st.button("Cambiar pickeador"):
            st.session_state.pop("selected_picker", None)
            st.rerun()

    st.markdown(
        """
        <style>
        div.block-container { padding-top: 0.6rem; padding-bottom: 1rem; }
        .hero { padding: 10px 12px; border-radius: 12px; background: rgba(0,0,0,0.04); margin: 6px 0 8px 0; }
        .hero .sku { font-size: 26px; font-weight: 900; margin: 0; }
        .hero .prod { font-size: 22px; font-weight: 800; margin: 6px 0 0 0; line-height: 1.15; }
        .hero .qty { font-size: 26px; font-weight: 900; margin: 8px 0 0 0; }
.hero .loc { font-size: 18px; font-weight: 900; margin: 6px 0 0 0; opacity: 0.9; }
        .smallcap { font-size: 12px; opacity: 0.75; margin: 0 0 4px 0; }
        .scanok { display:inline-block; padding: 6px 10px; border-radius: 10px; font-weight: 900; }
        .ok { background: rgba(0, 200, 0, 0.15); }
        .bad { background: rgba(255, 0, 0, 0.12); }
        </style>
        """,
        unsafe_allow_html=True
    )

    conn = get_conn()
    c = conn.cursor()

    c.execute("SELECT barcode, sku_ml FROM sku_barcodes")
    barcode_to_sku = {r[0]: r[1] for r in c.fetchall()}

    c.execute("""
        SELECT po.id, po.ot_code, po.status
        FROM picking_ots po
        JOIN pickers pk ON pk.id = po.picker_id
        WHERE pk.name = ?
        ORDER BY po.ot_code
    """, (picker_name,))
    ots = c.fetchall()
    if not ots:
        st.error(f"No existe OT para {picker_name}. Importa ventas y genera OTs.")
        conn.close()
        return

    ot_row = None
    for r in ots:
        if r[2] != "PICKED":
            ot_row = r
            break
    if ot_row is None:
        ot_row = ots[0]

    ot_id, ot_code, ot_status = ot_row

    if ot_status == "PICKED":
        st.success("OT cerrada (PICKED).")
        conn.close()
        return

    c.execute("""
        SELECT id, sku_ml, title_ml, title_tec,
               qty_total, qty_picked, status
        FROM picking_tasks
        WHERE ot_id=?
        ORDER BY COALESCE(defer_rank,0) ASC, CAST(sku_ml AS INTEGER), sku_ml
    """, (ot_id,))
    tasks = c.fetchall()

    total_tasks = len(tasks)
    done_small = sum(1 for t in tasks if t[6] in ("DONE", "INCIDENCE"))
    st.caption(f"Resueltos: {done_small}/{total_tasks}")

    current = next((t for t in tasks if t[6] == "PENDING"), None)
    if current is None:
        st.success("No quedan SKUs pendientes.")
        if st.button("Cerrar OT"):
            c.execute("UPDATE picking_ots SET status='PICKED', closed_at=? WHERE id=?", (now_iso(), ot_id))
            conn.commit()
            ot_payload = _picking_ot_payload(ot_id)
            queue_picking_ot_state(ot_id)
            queue_picking_batch_closed_if_complete(_picking_clean(ot_payload.get("batch_key")))
            st.success("OT cerrada.")
        conn.close()
        return

    task_id, sku_expected, title_ml, title_tec, qty_total, qty_picked, status = current

    # Título: prioridad absoluta al texto crudo del maestro (tal cual). Si no existe, cae a title_tec/title_ml.
    raw_master = master_raw_title_lookup(MASTER_FILE, sku_expected)
    producto_show = raw_master if raw_master else (title_tec if title_tec not in (None, "") else (title_ml or ""))
    if "pick_state" not in st.session_state:
        st.session_state.pick_state = {}
    state = st.session_state.pick_state
    if str(task_id) not in state:
        state[str(task_id)] = {
            "confirmed": False,
            "confirm_mode": None,
            "scan_value": "",
            "qty_input": "",
            "needs_decision": False,
            "missing": 0,
            "show_manual_confirm": False,
            "scan_status": "idle",
            "scan_msg": "",
            "last_sku_expected": None
        }
    s = state[str(task_id)]

    if s.get("last_sku_expected") != sku_expected:
        s["last_sku_expected"] = sku_expected
        s["confirmed"] = False
        s["confirm_mode"] = None
        s["needs_decision"] = False
        s["missing"] = 0
        s["show_manual_confirm"] = False
        s["scan_status"] = "idle"
        s["scan_msg"] = ""
        s["qty_input"] = ""
        s["scan_value"] = ""

    # Tarjeta principal: mostrar el título tal cual (incluye UBC/ubicación aunque venga al inicio/medio/final)
    st.caption(f"OT: {ot_code}")
    st.markdown(f"### SKU: {sku_expected}")

    st.markdown(
        f'<div class="hero"><div class="prod" style="white-space: normal; overflow-wrap: anywhere; word-break: break-word;">{html.escape(str(producto_show))}</div></div>',
        unsafe_allow_html=True,
    )

    # Fotos del producto (si existe match por SKU en publicaciones)
    try:
        pics, pub_link = get_picture_urls_for_sku(sku_expected)
    except Exception:
        pics, pub_link = [], ""
    if pics:
        st.image(pics[0], width=55)
        if len(pics) > 1:
            with st.expander(f"Ver más fotos ({len(pics)})", expanded=False):
                st.image(pics, use_container_width=True)

    st.markdown(f"### Solicitado: {qty_total}")

    try:
        stock_kame = obtener_stock_kame(sku_expected)
        fecha_stock_kame = obtener_fecha_stock_kame()
    except Exception:
        stock_kame = None
        fecha_stock_kame = ""

    fecha_stock_label = to_chile_display(fecha_stock_kame) if fecha_stock_kame else "N/D"
    if stock_kame is None:
        st.info(f"Stock Kame: N/D · Actualizado: {fecha_stock_label}")
    elif float(stock_kame) <= 0:
        st.error(f"Stock Kame: {format_stock_kame(stock_kame)} · Actualizado: {fecha_stock_label}")
    elif float(stock_kame) < float(qty_total):
        st.warning(f"Stock Kame: {format_stock_kame(stock_kame)} · Actualizado: {fecha_stock_label}")
    else:
        st.success(f"Stock Kame: {format_stock_kame(stock_kame)} · Actualizado: {fecha_stock_label}")

    if s["scan_status"] == "ok":
        st.markdown(
            f'<span class="scanok ok">✅ OK</span> {s["scan_msg"]}',
            unsafe_allow_html=True,
        )
    elif s["scan_status"] == "bad":
        st.markdown(
            f'<span class="scanok bad">❌ ERROR</span> {s["scan_msg"]}',
            unsafe_allow_html=True,
        )
        st.markdown(f'<span class="scanok bad">❌ ERROR</span> {s["scan_msg"]}', unsafe_allow_html=True)

    col1, col2, col3, col4 = st.columns([2, 1, 1, 1])

    with col1:
        scan_label = "Escaneo"
        scan = st.text_input(scan_label, value=s["scan_value"], key=f"scan_{task_id}")

        # Autofocus en PDA: después de elegir desde la lista, dejar listo el campo de escaneo
        if st.session_state.get("focus_scan", False):
            components.html(
                "<script>"
                "setTimeout(function(){"
                "const el=document.querySelector('input[type=\"text\"]');"
                "if(el){el.focus(); if(el.select){el.select();}}"
                "}, 50);"
                "</script>",
                height=0,
            )
            st.session_state["focus_scan"] = False
        force_tel_keyboard(scan_label)
        # Autofocus inteligente:
        # - Si ya validó el producto (confirmed), llevar el foco a "Cantidad"
        # - Si no, mantener foco en "Escaneo"
        if s.get("confirmed", False):
            autofocus_input("Cantidad")
        else:
            autofocus_input(scan_label)

    with col2:
        if st.button("Validar"):
            sku_detected = resolve_scan_to_sku(scan, barcode_to_sku)
            if not sku_detected:
                s["scan_status"] = "bad"
                s["scan_msg"] = "No se pudo leer el código."
                s["confirmed"] = False
                s["confirm_mode"] = None
            elif sku_detected != sku_expected:
                s["scan_status"] = "bad"
                s["scan_msg"] = f"Leído: {sku_detected}"
                s["confirmed"] = False
                s["confirm_mode"] = None
            else:
                s["scan_status"] = "ok"
                s["scan_msg"] = "Producto correcto."
                s["confirmed"] = True
                s["confirm_mode"] = "SCAN"
                s["scan_value"] = scan
            if s.get("scan_status") == "ok":
                sfx_emit("OK")
            elif s.get("scan_status") == "bad":
                sfx_emit("ERR")
            st.rerun()

    with col3:
        if st.button("Sin EAN"):
            s["show_manual_confirm"] = True
            st.rerun()

    with col4:
        if st.button("Siguiente"):
            # Siempre manda este SKU al final de la fila (rotación circular).
            # Implementación: defer_rank = (máximo defer_rank en esta OT) + 1
            try:
                c.execute("SELECT COALESCE(MAX(defer_rank), 0) FROM picking_tasks WHERE ot_id=?", (ot_id,))
                max_rank = c.fetchone()[0] or 0
                new_rank = int(max_rank) + 1
                c.execute(
                    "UPDATE picking_tasks SET defer_rank=?, defer_at=? WHERE id=?",
                    (new_rank, now_iso(), task_id)
                )
                conn.commit()
                queue_picking_task_state(task_id)
            except Exception:
                pass
            # Limpiar estado UI de este task y seguir con el siguiente
            state.pop(str(task_id), None)
            st.rerun()

    if s.get("show_manual_confirm", False) and not s["confirmed"]:
        st.info("Confirmación manual")
        st.write(f"✅ {producto_show}")
        if st.button("Confirmar", key=f"confirm_manual_{task_id}"):
            s["confirmed"] = True
            s["confirm_mode"] = "MANUAL_NO_EAN"
            s["show_manual_confirm"] = False
            s["scan_status"] = "ok"
            s["scan_msg"] = "Confirmado manual."
            st.rerun()

    qty_label = "Cantidad"
    qty_in = st.text_input(
        qty_label,
        value=s["qty_input"],
        disabled=not s["confirmed"],
        key=f"qty_{task_id}"
    )
    force_tel_keyboard(qty_label)

    if st.button("Confirmar cantidad", disabled=not s["confirmed"]):
        try:
            q = int(str(qty_in).strip())
        except Exception:
            st.error("Ingresa un número válido.")
            sfx_emit("ERR")
            q = None

        if q is not None:
            s["qty_input"] = str(q)

            if q > int(qty_total):
                st.error(f"La cantidad ({q}) supera solicitado ({qty_total}).")
                s["needs_decision"] = False

            elif q == int(qty_total):
                # Si el picker usó "Sin EAN", lo registramos en incidencias para trazabilidad
                manual_incidence_id = None
                if str(s.get("confirm_mode") or "") == "MANUAL_NO_EAN":
                    try:
                        c.execute("""INSERT INTO picking_incidences
                                     (ot_id, sku_ml, qty_total, qty_picked, qty_missing, reason, note, created_at)
                                     VALUES (?,?,?,?,?,?,?,?)""",
                                  (ot_id, sku_expected, int(qty_total), int(q), 0, "SIN_EAN", "", now_iso()))
                        manual_incidence_id = int(c.lastrowid)
                    except Exception:
                        pass

                c.execute("""
                    UPDATE picking_tasks
                    SET qty_picked=?, status='DONE', decided_at=?, confirm_mode=?
                    WHERE id=?
                """, (q, now_iso(), s["confirm_mode"], task_id))
                conn.commit()
                # Respaldo no bloqueante: SQLite ya confirmó la operación.
                backup_events = []
                task_payload = _picking_task_payload(task_id)
                if task_payload:
                    backup_events.append(("picking_task_state", task_payload))
                if manual_incidence_id:
                    inc_payload = _picking_incidence_payload(manual_incidence_id)
                    if inc_payload:
                        backup_events.append(("picking_incidence_state", inc_payload))
                enqueue_picking_backup_events_batch(backup_events)
                state.pop(str(task_id), None)
                st.success("OK. Siguiente…")
                sfx_emit("OK")
                st.rerun()
            else:
                missing = int(qty_total) - q
                s["needs_decision"] = True
                s["missing"] = missing
                st.warning(f"Faltan {missing}. Debes decidir (incidencias o reintentar).")

    if s["needs_decision"]:
        st.error(f"DECISIÓN: faltan {s['missing']} unidades.")
        colA, colB = st.columns(2)

        with colA:
            # Incidencia con nota (igual que Sorting): pedir motivo antes de guardar
            if "pick_inc_pending" not in st.session_state:
                st.session_state["pick_inc_pending"] = None

            pending = st.session_state.get("pick_inc_pending")
            is_pending = bool(pending and pending.get("task_id") == task_id)

            if (not is_pending) and st.button("A incidencias y seguir"):
                st.session_state["pick_inc_pending"] = {"task_id": task_id}
                st.rerun()

            if is_pending:
                st.warning("Incidencia: escribe el motivo antes de guardar.")
                note_val = st.text_area("Motivo / Nota", key=f"pick_inc_note_{task_id}", height=90,
                                        placeholder="Ej: Falta producto, no se encontró en ubicación, etc.")
                c1, c2 = st.columns([1, 1])
                if c1.button("💾 Guardar incidencia", key=f"pick_inc_save_{task_id}"):
                    q = int(s["qty_input"])
                    missing = int(qty_total) - q

                    c.execute("""INSERT INTO picking_incidences
                                 (ot_id, sku_ml, qty_total, qty_picked, qty_missing, reason, note, created_at)
                                 VALUES (?,?,?,?,?,?,?,?)""",
                              (ot_id, sku_expected, int(qty_total), q, missing, "FALTANTE", note_val or "", now_iso()))
                    incidence_id = int(c.lastrowid)

                    c.execute("""UPDATE picking_tasks
                                 SET qty_picked=?, status='INCIDENCE', decided_at=?, confirm_mode=?
                                 WHERE id=?""",
                              (q, now_iso(), s["confirm_mode"], task_id))

                    conn.commit()
                    backup_events = []
                    task_payload = _picking_task_payload(task_id)
                    inc_payload = _picking_incidence_payload(incidence_id)
                    if task_payload:
                        backup_events.append(("picking_task_state", task_payload))
                    if inc_payload:
                        backup_events.append(("picking_incidence_state", inc_payload))
                    enqueue_picking_backup_events_batch(backup_events)
                    st.session_state["pick_inc_pending"] = None
                    state.pop(str(task_id), None)
                    st.success("Enviado a incidencias. Siguiente…")
                    st.rerun()

                if c2.button("Cancelar", key=f"pick_inc_cancel_{task_id}"):
                    st.session_state["pick_inc_pending"] = None
                    st.rerun()


        with colB:
            if st.button("Reintentar"):
                s["needs_decision"] = False
                st.info("Ajusta cantidad y confirma nuevamente.")
    # =========================
    
    # =========================
    # LISTA DE SKUS DE ESTA OT
    # =========================
    st.markdown("---")


    force_close_key = f"pick_force_close_list_{ot_id}"
    if force_close_key not in st.session_state:
        st.session_state[force_close_key] = False

    label_list = "📋 Lista de SKUs de esta OT" + ("\u200b" if st.session_state.get(force_close_key, False) else "")
    with st.expander(label_list, expanded=False):

        # Forzar cierre en la próxima recarga (especial PDA)
        st.session_state[force_close_key] = False

        st.caption("Toca un SKU pendiente para ponerlo como el próximo a escanear. Luego sigues normal.")

        # Pendientes primero
        ordered = sorted(
            tasks,
            key=lambda t: (0 if t[6] == "PENDING" else 1, str(t[1]))
        )

        for t in ordered:
            _tid, _sku, _title_ml, _title_tec, _qty_total, _qty_picked, _status = t

            raw_master_t = master_raw_title_lookup(MASTER_FILE, _sku)
            _title_show = raw_master_t if raw_master_t else (
                _title_tec if _title_tec not in (None, "") else (_title_ml or "")
            )

            disabled = (_status != "PENDING") or (_tid == task_id)
            label = f"{_title_show} [{_sku}]"

            if st.button(label, disabled=disabled, key=f"jump_{ot_id}_{_tid}"):

                try:
                    pending_order = [int(x[0]) for x in ordered if str(x[6]) == "PENDING"]
                    if _tid in pending_order:
                        idx_sel = pending_order.index(_tid)
                        rotated = pending_order[idx_sel:] + pending_order[:idx_sel]
                        base_rank = -len(rotated)
                        for i, tid_rot in enumerate(rotated):
                            c.execute(
                                "UPDATE picking_tasks SET defer_rank=?, defer_at=? WHERE id=?",
                                (base_rank + i, now_iso(), tid_rot)
                            )
                        conn.commit()
                        reorder_events = []
                        for tid_rot in rotated:
                            payload = _picking_task_payload(tid_rot)
                            if payload:
                                reorder_events.append(("picking_task_state", payload))
                        enqueue_picking_backup_events_batch(reorder_events)

                except Exception:
                    pass

                if "pick_state" in st.session_state:
                    st.session_state.pick_state.pop(str(task_id), None)
                    st.session_state.pick_state.pop(str(_tid), None)

                st.session_state[force_close_key] = True
                st.session_state['focus_scan'] = True
                st.rerun()

    conn.close()



# =========================
# UI: ADMIN (FLEX)
# =========================
def page_admin():
    st.header("Administrador")


    # =========================
    # PERSISTENCIA (Streamlit Community Cloud)
    # =========================
    st.subheader("Persistencia / Respaldo — PICKING")
    _render_module_backup_ui("picking", "Picking", PICKING_TABLES)
    render_picking_recovery_admin_ui()

    st.divider()

    conn = get_conn()
    c = conn.cursor()

    st.subheader("Resumen")
    c.execute("SELECT COUNT(*) FROM orders WHERE ml_order_id NOT LIKE 'SHIPMENT:%'")
    n_sales = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM orders WHERE ml_order_id LIKE 'SHIPMENT:%'")
    n_shipments = c.fetchone()[0]
    c.execute("SELECT COUNT(*), COALESCE(SUM(qty), 0) FROM order_items")
    n_items, n_units = c.fetchone()
    c.execute("SELECT COUNT(*) FROM picking_ots")
    n_ots = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM picking_incidences")
    n_inc = c.fetchone()[0]

    col1, col2, col3 = st.columns(3)
    col1.metric("Ventas (IDs anteriores)", n_sales)
    col2.metric("Envíos (Shipment IDs)", n_shipments)
    col3.metric("Líneas SKU", n_items)
    col4, col5, col6 = st.columns(3)
    col4.metric("Unidades", n_units)
    col5.metric("OTs", n_ots)
    col6.metric("Incidencias", n_inc)
    if n_shipments:
        st.caption("Shipment ID identifica un envío: las ventas originales no se pueden contar a partir de este dato.")

    st.subheader("Estado OTs")
    c.execute("""
        SELECT po.ot_code, pk.name, po.status, po.created_at, po.closed_at,
               SUM(CASE WHEN pt.status='PENDING' THEN 1 ELSE 0 END) as pendientes,
               SUM(CASE WHEN pt.status IN ('DONE','INCIDENCE') THEN 1 ELSE 0 END) as resueltas,
               SUM(CASE WHEN pt.confirm_mode='MANUAL_NO_EAN' THEN 1 ELSE 0 END) as manual_no_ean
        FROM picking_ots po
        JOIN pickers pk ON pk.id = po.picker_id
        LEFT JOIN picking_tasks pt ON pt.ot_id = po.id
        GROUP BY po.ot_code, pk.name, po.status, po.created_at, po.closed_at
        ORDER BY po.ot_code
    """)
    df = pd.DataFrame(c.fetchall(), columns=[
        "OT", "Picker", "Estado", "Creada", "Cerrada",
        "Pendientes", "Resueltas", "Sin EAN"
    ])
    df["Creada"] = df["Creada"].apply(to_chile_display)
    df["Cerrada"] = df["Cerrada"].apply(to_chile_display)
    st.dataframe(df, use_container_width=True, hide_index=True)

    st.subheader("Fotos de productos (Publicaciones)")
    st.caption(f"Se carga automáticamente desde **{PUBLICATIONS_FILE}** (incluido en el repo).")
    
    if not os.path.exists(PUBLICATIONS_FILE):
        st.warning(f"No se encontró el archivo: {PUBLICATIONS_FILE}. (No se mostrarán fotos por SKU)")
    else:
        # Estado simple desde DB
        conn2 = get_conn()
        c2 = conn2.cursor()
        try:
            c2.execute("SELECT COUNT(1), MAX(updated_at) FROM sku_publications;")
            n_pubs, last_upd = c2.fetchone()
        except Exception:
            n_pubs, last_upd = 0, None
        conn2.close()
    
        st.info(f"Links cargados: **{int(n_pubs or 0)}** SKUs. Última actualización: **{to_chile_display(last_upd) if last_upd else '-'}**")

    st.divider()

    st.divider()
    st.subheader("Liberar y repartir tareas pendientes (por SKU)")

    # Nota: aquí "OT" se refiere a la tarea/línea (SKU + cantidad). Solo mueve tareas PENDING (sin avance).
    try:
        c.execute("SELECT id, name FROM pickers ORDER BY id")
        pickers_rows = c.fetchall()
    except Exception:
        pickers_rows = []
    if not pickers_rows:
        st.info("No hay pickeadores creados todavía.")
    else:
        picker_id_to_name = {int(pid): pname for pid, pname in pickers_rows}
        picker_names = [pname for _, pname in pickers_rows]
        picker_name_to_id = {pname: int(pid) for pid, pname in pickers_rows}

        colA, colB = st.columns([1, 2])
        with colA:
            src_name = st.selectbox("Picker origen", picker_names, key="adm_reassign_src_picker")
        src_id = picker_name_to_id.get(src_name)

        # Traer tareas PENDING del picker origen (sin avance)
        c.execute("""
            SELECT pt.id,
                   po.ot_code,
                   pt.sku_ml,
                   COALESCE(NULLIF(pt.title_tec,''), NULLIF(pt.title_ml,''), pt.sku_ml) AS producto,
                   pt.qty_total
            FROM picking_tasks pt
            JOIN picking_ots po ON po.id = pt.ot_id
            WHERE po.picker_id = ?
              AND pt.status = 'PENDING'
              AND COALESCE(pt.qty_picked,0) = 0
            ORDER BY pt.id
        """, (src_id,))
        task_rows = c.fetchall()

        if not task_rows:
            st.info(f"No hay tareas pendientes para {src_name}.")
        else:
            df_tasks = pd.DataFrame(task_rows, columns=["task_id","OT_origen","SKU","Producto","Cantidad"])
            # Editor con selección
            df_edit = df_tasks.copy()
            df_edit.insert(0, "Mover", False)

            # Botón: seleccionar todo (solo afecta la columna "Mover")
            col_sel1, _ = st.columns([1, 5])
            with col_sel1:
                if st.button("Seleccionar todo", key="adm_reassign_select_all"):
                    st.session_state["adm_reassign_select_all_flag"] = True

            if st.session_state.get("adm_reassign_select_all_flag"):
                df_edit["Mover"] = True
                st.session_state["adm_reassign_select_all_flag"] = False

            edited = st.data_editor(
                df_edit,
                use_container_width=True,
                hide_index=True,
                key="adm_reassign_editor",
                column_order=["Mover", "OT_origen", "SKU", "Producto", "Cantidad"],
                column_config={
                    "Mover": st.column_config.CheckboxColumn("Mover", help="Marca para mover esta tarea a otro pickeador"),
                    "task_id": st.column_config.NumberColumn("ID", disabled=True),
                    "OT_origen": st.column_config.TextColumn("OT origen", disabled=True),
                    "SKU": st.column_config.TextColumn("SKU", disabled=True),
                    "Producto": st.column_config.TextColumn("Producto", disabled=True),
                    "Cantidad": st.column_config.NumberColumn("Cant.", disabled=True),
                },
                disabled=["task_id","OT_origen","SKU","Producto","Cantidad"]
            )

            selected_ids = [int(r["task_id"]) for _, r in edited.iterrows() if bool(r.get("Mover"))]
            n_sel = len(selected_ids)
            st.write(f"**Seleccionadas:** {n_sel}")

            if n_sel > 0:
                def _next_picker_numbers(existing_names: list[str], qty: int) -> list[int]:
                    nums = []
                    for pname in existing_names:
                        m = re.fullmatch(r"P(\d+)", str(pname or "").strip().upper())
                        if m:
                            nums.append(int(m.group(1)))
                    start_n = (max(nums) + 1) if nums else 2
                    return list(range(start_n, start_n + int(qty)))

                with st.expander("➕ Crear pickeadores destino", expanded=(len(picker_names) <= 1)):
                    qty_new_pickers = st.number_input(
                        "Cuántos crear",
                        min_value=1,
                        max_value=20,
                        value=1,
                        step=1,
                        key="adm_new_picker_qty"
                    )

                    preview_nums = _next_picker_numbers(picker_names, int(qty_new_pickers))
                    preview_names = [f"P{n}" for n in preview_nums]
                    st.caption(f"Se crearán automáticamente: {', '.join(preview_names)}")

                    if st.button("Crear pickeador(es)", key="adm_create_picker_btn"):
                        created_names = []
                        try:
                            for n in _next_picker_numbers(picker_names, int(qty_new_pickers)):
                                pname = f"P{n}"
                                cur = conn.execute("INSERT OR IGNORE INTO pickers (name) VALUES (?)", (pname,))
                                if getattr(cur, "rowcount", 0) > 0:
                                    created_names.append(pname)
                            conn.commit()

                            if created_names:
                                st.success(f"Creados: {', '.join(created_names)}. Ya puedes repartir tareas.")
                                st.rerun()
                            else:
                                st.warning("No se creó ningún pickeador nuevo.")
                        except Exception as e:
                            try:
                                conn.rollback()
                            except Exception:
                                pass
                            st.error(f"No se pudieron crear pickeadores: {e}")

                try:
                    c.execute("SELECT id, name FROM pickers ORDER BY id")
                    pickers_rows_live = c.fetchall()
                except Exception:
                    pickers_rows_live = pickers_rows

                picker_names_live = [pname for _, pname in pickers_rows_live]
                picker_name_to_id_live = {pname: int(pid) for pid, pname in pickers_rows_live}
                other_picker_names = [n for n in picker_names_live if n != src_name]

                if not other_picker_names:
                    st.warning("No hay pickeadores destino disponibles. Crea uno arriba para repartir las tareas.")
                else:
                    dests = st.multiselect("Pickeadores destino", other_picker_names, default=other_picker_names, key="adm_reassign_dests")
                    if not dests:
                        st.info("Elige al menos un pickeador destino.")
                    else:
                        st.caption("Define cuántas tareas mover a cada destino. La suma debe ser igual a las seleccionadas.")
                        dest_counts = {}
                        cols = st.columns(min(4, len(dests)))
                        for i, dname in enumerate(dests):
                            with cols[i % len(cols)]:
                                dest_counts[dname] = st.number_input(f"{dname}", min_value=0, max_value=n_sel, value=0, step=1, key=f"adm_reassign_cnt_{dname}")

                        total_move = int(sum(dest_counts.values()))
                        st.write(f"**Total a mover según reparto:** {total_move} / {n_sel}")

                        def _new_ot_code(prefix: str = "LIB"):
                            ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
                            rnd = ''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(4))
                            return f"{prefix}-{ts}-{rnd}"

                        if st.button("Repartir tareas seleccionadas", type="primary"):
                            if total_move != n_sel:
                                sfx_emit("ERR")
                                st.error("La suma por destino debe ser exactamente igual al número de tareas seleccionadas.")
                            else:
                                # Reparto determinístico: por id ascendente
                                selected_ids_sorted = sorted(selected_ids)
                                cursor = 0
                                moved_total = 0
                                try:
                                    # La OT LIB conserva el lote original. No se recalcula ni mezcla el reparto.
                                    src_meta = c.execute(
                                        """SELECT COALESCE(po.batch_key,''),COALESCE(po.batch_label,''),COALESCE(po.model,'SKU')
                                             FROM picking_tasks pt JOIN picking_ots po ON po.id=pt.ot_id
                                            WHERE pt.id=?""",
                                        (selected_ids_sorted[0],),
                                    ).fetchone()
                                    src_batch_key = str(src_meta[0] or "") if src_meta else ""
                                    src_batch_label = str(src_meta[1] or "") if src_meta else ""
                                    src_model = str(src_meta[2] or "SKU") if src_meta else "SKU"
                                    for dname, cnt in dest_counts.items():
                                        cnt = int(cnt)
                                        if cnt <= 0:
                                            continue
                                        chunk = selected_ids_sorted[cursor:cursor+cnt]
                                        cursor += cnt
                                        if not chunk:
                                            continue
                                        dest_id = picker_name_to_id.get(dname)
                                        # Crear OT nueva para el destino
                                        new_code = _new_ot_code("LIB")
                                        now_iso_ts = now_iso()
                                        c.execute(
                                            """INSERT INTO picking_ots
                                               (ot_code, picker_id, status, created_at, closed_at, model, batch_key, batch_label)
                                               VALUES (?,?,?,?,NULL,?,?,?)""",
                                            (new_code, dest_id, "OPEN", now_iso_ts, src_model, src_batch_key, src_batch_label)
                                        )
                                        new_ot_id = int(c.lastrowid)

                                        qmarks = ",".join(["?"] * len(chunk))
                                        c.execute(f"UPDATE picking_tasks SET ot_id=? WHERE id IN ({qmarks})", [new_ot_id] + chunk)
                                        moved_total += len(chunk)

                                    conn.commit()
                                    if src_batch_key:
                                        queue_picking_batch_snapshot(src_batch_key, motivo="REASIGNACION_ADMIN", include_lote_created=False)
                                    sfx_emit("OK")
                                    st.success(f"Listo: movidas {moved_total} tareas desde {src_name}. Se crearon OTs 'LIB-*' para los destinos.")
                                    st.rerun()
                                except Exception as e:
                                    conn.rollback()
                                    sfx_emit("ERR")
                                    st.error(f"No se pudo repartir: {e}")
            else:
                st.caption("Marca al menos una tarea para habilitar el reparto.")


    st.subheader("Incidencias")
    c.execute("""
        SELECT po.ot_code, pk.name, pi.sku_ml, pi.qty_total, pi.qty_picked, pi.qty_missing, pi.reason, pi.note, pi.created_at
        FROM picking_incidences pi
        JOIN picking_ots po ON po.id = pi.ot_id
        JOIN pickers pk ON pk.id = po.picker_id
        ORDER BY pi.created_at DESC
    """)
    inc_rows = c.fetchall()
    if inc_rows:
        df_inc = pd.DataFrame(inc_rows, columns=["OT","Picker","SKU","Solicitado","Pickeado","Faltante","Motivo","Nota","Hora"])
        # Producto (título técnico): maestro si existe; si no, SKU
        try:
            df_inc["Producto"] = df_inc["SKU"].apply(lambda x: (master_raw_title_lookup(MASTER_FILE, str(x).strip()) or str(x).strip()))
        except Exception:
            df_inc["Producto"] = df_inc["SKU"].astype(str)

        df_inc["Hora"] = df_inc["Hora"].apply(to_chile_display)
        # Orden de columnas más útil
        try:
            df_inc = df_inc[["OT","Picker","SKU","Producto","Solicitado","Pickeado","Faltante","Motivo","Nota","Hora"]]
        except Exception:
            pass
        st.dataframe(df_inc, use_container_width=True, hide_index=True)
    else:
        st.info("Sin incidencias en la corrida actual.")

    st.divider()
    st.subheader("Acciones")

    if "confirm_reset" not in st.session_state:
        st.session_state.confirm_reset = False

    if not st.session_state.confirm_reset:
        if st.button("Reiniciar corrida (BORRA TODO)"):
            st.session_state.confirm_reset = True
            st.warning("⚠️ Esto borrará TODA la información (OTs, tareas, incidencias y ventas). Confirma abajo.")
            st.rerun()
    else:
        st.error("CONFIRMACIÓN: se borrarán TODOS los datos del sistema.")
        colA, colB = st.columns(2)
        with colA:
            if st.button("✅ Sí, borrar todo y reiniciar"):
                # Marcar lotes como eliminados en Sheets para que un reinicio intencional
                # no sea interpretado como pérdida de SQLite y no resurja automáticamente.
                try:
                    batch_rows = c.execute(
                        """SELECT DISTINCT COALESCE(batch_key,''),COALESCE(batch_label,''),MIN(created_at)
                             FROM picking_ots WHERE COALESCE(batch_key,'')<>''
                            GROUP BY batch_key,batch_label"""
                    ).fetchall()
                    delete_events = []
                    for bk, bl, bcreated in batch_rows:
                        delete_events.append(("lote_eliminado", {
                            "lote_id": str(bk), "lote_nombre": str(bl or bk), "backup_lote_key": str(bk),
                            "lote_created_at": bcreated or "", "hoja": "PICKING", "status": "ELIMINADO",
                            "usuario": "ADMIN", "created_at": now_iso(),
                        }))
                    enqueue_picking_backup_events_batch(delete_events)
                except Exception:
                    pass
                _picking_meta_set("intentional_reset", now_iso())
                c.execute("DELETE FROM picking_tasks;")
                c.execute("DELETE FROM picking_incidences;")
                c.execute("DELETE FROM ot_orders;")
                c.execute("DELETE FROM picking_ots;")
                c.execute("DELETE FROM pickers;")
                c.execute("DELETE FROM order_items;")
                c.execute("DELETE FROM orders;")
                conn.commit()
                st.session_state.confirm_reset = False
                st.success("Sistema reiniciado (todo borrado).")
                st.session_state.pop("selected_picker", None)
                st.rerun()
        with colB:
            if st.button("Cancelar"):
                st.session_state.confirm_reset = False
                st.info("Reinicio cancelado.")
                st.rerun()

    conn.close()

def _s2_now_iso():
    # Timestamp en hora Chile con offset
    if CL_TZ is not None:
        return datetime.now(CL_TZ).isoformat(timespec="seconds")
    return datetime.now().isoformat(timespec="seconds")


def _s2_ensure_items_schema_runtime():
    """Normaliza s2_items en tiempo de ejecución.

    Esto evita errores en Streamlit Cloud cuando queda una base antigua con columnas
    distintas a las que usa el Camarero. La función es idempotente y segura:
    crea una tabla nueva con el esquema correcto, copia lo recuperable y reemplaza.
    """
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute("""CREATE TABLE IF NOT EXISTS s2_items (
            manifest_id INTEGER NOT NULL,
            sale_id TEXT NOT NULL,
            sku TEXT NOT NULL,
            description TEXT,
            qty INTEGER NOT NULL DEFAULT 0,
            picked INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'PENDING',
            confirm_mode TEXT,
            updated_at TEXT,
            PRIMARY KEY (manifest_id, sale_id, sku)
        );""")
        conn.commit()

        cols = [r[1] for r in c.execute("PRAGMA table_info(s2_items);").fetchall()]
        required = {"manifest_id", "sale_id", "sku", "description", "qty", "picked", "status"}
        if required.issubset(set(cols)):
            if "confirm_mode" not in cols:
                c.execute("ALTER TABLE s2_items ADD COLUMN confirm_mode TEXT;")
            if "updated_at" not in cols:
                c.execute("ALTER TABLE s2_items ADD COLUMN updated_at TEXT;")
            c.execute("UPDATE s2_items SET picked=0 WHERE picked IS NULL;")
            c.execute("UPDATE s2_items SET status='PENDING' WHERE status IS NULL OR status='';")
            conn.commit()
            return True

        old_cols = list(cols)
        c.execute("DROP TABLE IF EXISTS s2_items_runtime_new;")
        c.execute("""CREATE TABLE s2_items_runtime_new (
            manifest_id INTEGER NOT NULL,
            sale_id TEXT NOT NULL,
            sku TEXT NOT NULL,
            description TEXT,
            qty INTEGER NOT NULL DEFAULT 0,
            picked INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'PENDING',
            confirm_mode TEXT,
            updated_at TEXT,
            PRIMARY KEY (manifest_id, sale_id, sku)
        );""")

        def pick(*names, default="NULL"):
            for name in names:
                if name in old_cols:
                    return name
            return default

        src_manifest = pick("manifest_id", "mid", default="0")
        src_sale = pick("sale_id", "venta_id", "order_id", "ml_order_id", default="''")
        src_sku = pick("sku", "sku_ml", "codigo_sku", default="''")
        src_desc = pick("description", "descripcion", "title_ml", "title", "producto", default="''")
        src_qty = pick("qty", "cantidad", "qty_total", "unidades", default="0")
        src_picked = pick("picked", "qty_picked", "verificado", default="0")
        src_status = pick("status", "estado", default="'PENDING'")
        src_confirm = pick("confirm_mode", default="NULL")
        src_updated = pick("updated_at", default="NULL")

        c.execute(f"""
            INSERT OR IGNORE INTO s2_items_runtime_new(manifest_id, sale_id, sku, description, qty, picked, status, confirm_mode, updated_at)
            SELECT
                COALESCE(CAST({src_manifest} AS INTEGER), 0),
                COALESCE(CAST({src_sale} AS TEXT), ''),
                COALESCE(CAST({src_sku} AS TEXT), ''),
                COALESCE(CAST({src_desc} AS TEXT), ''),
                COALESCE(CAST({src_qty} AS INTEGER), 0),
                COALESCE(CAST({src_picked} AS INTEGER), 0),
                COALESCE(CAST({src_status} AS TEXT), 'PENDING'),
                {src_confirm},
                {src_updated}
            FROM s2_items
            WHERE COALESCE(CAST({src_sku} AS TEXT), '') <> '';
        """)
        c.execute("DROP TABLE IF EXISTS s2_items_old_broken;")
        c.execute("ALTER TABLE s2_items RENAME TO s2_items_old_broken;")
        c.execute("ALTER TABLE s2_items_runtime_new RENAME TO s2_items;")
        c.execute("DROP TABLE IF EXISTS s2_items_old_broken;")
        c.execute("UPDATE s2_items SET picked=0 WHERE picked IS NULL;")
        c.execute("UPDATE s2_items SET status='PENDING' WHERE status IS NULL OR status='';")
        conn.commit()
        return True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return False
    finally:
        try:
            conn.close()
        except Exception:
            pass

def _s2_create_tables():
    conn = get_conn()
    c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS s2_manifests (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        status TEXT NOT NULL DEFAULT 'ACTIVE',
        created_at TEXT NOT NULL
    );""")
    c.execute("""CREATE TABLE IF NOT EXISTS s2_files (
        manifest_id INTEGER PRIMARY KEY,
        control_pdf BLOB,
        labels_txt BLOB,
        control_name TEXT,
        labels_name TEXT,
        updated_at TEXT NOT NULL
    );""")
    c.execute("""CREATE TABLE IF NOT EXISTS s2_page_assign (
        manifest_id INTEGER NOT NULL,
        page_no INTEGER NOT NULL,
        mesa INTEGER NOT NULL,
        PRIMARY KEY (manifest_id, page_no)
    );""")
    c.execute("""CREATE TABLE IF NOT EXISTS s2_mesa_status (
        manifest_id INTEGER NOT NULL,
        mesa INTEGER NOT NULL,
        status TEXT NOT NULL DEFAULT 'OPEN',
        closed_at TEXT,
        PRIMARY KEY (manifest_id, mesa)
    );""")
    c.execute("""CREATE TABLE IF NOT EXISTS s2_sales (
        manifest_id INTEGER NOT NULL,
        sale_id TEXT NOT NULL,
        shipment_id TEXT,
        page_no INTEGER NOT NULL,
        row_no INTEGER NOT NULL DEFAULT 0,
        mesa INTEGER,
        status TEXT NOT NULL DEFAULT 'NEW',
        opened_at TEXT,
        closed_at TEXT,
        PRIMARY KEY (manifest_id, sale_id)
    );""")
    c.execute("""CREATE TABLE IF NOT EXISTS s2_items (
        manifest_id INTEGER NOT NULL,
        sale_id TEXT NOT NULL,
        sku TEXT NOT NULL,
        description TEXT,
        qty INTEGER NOT NULL,
        picked INTEGER NOT NULL DEFAULT 0,
        status TEXT NOT NULL DEFAULT 'PENDING',
        PRIMARY KEY (manifest_id, sale_id, sku)
    );""")
    c.execute("""CREATE TABLE IF NOT EXISTS s2_labels (
        manifest_id INTEGER NOT NULL,
        shipment_id TEXT NOT NULL,
        raw TEXT,
        PRIMARY KEY (manifest_id, shipment_id)
    );""")

    # --- Migraciones suaves (SQLite) ---
    try:
        cols = [r[1] for r in c.execute("PRAGMA table_info(s2_sales);").fetchall()]
        if "row_no" not in cols:
            c.execute("ALTER TABLE s2_sales ADD COLUMN row_no INTEGER NOT NULL DEFAULT 0;")
        if "pack_id" not in cols:
            c.execute("ALTER TABLE s2_sales ADD COLUMN pack_id TEXT;")
        if "customer" not in cols:
            c.execute("ALTER TABLE s2_sales ADD COLUMN customer TEXT;")
        if "destino" not in cols:
            c.execute("ALTER TABLE s2_sales ADD COLUMN destino TEXT;")
        if "comuna" not in cols:
            c.execute("ALTER TABLE s2_sales ADD COLUMN comuna TEXT;")
        if "ciudad_destino" not in cols:
            c.execute("ALTER TABLE s2_sales ADD COLUMN ciudad_destino TEXT;")
    except Exception:
        pass

    # s2_items: migración robusta para BD antiguas de Streamlit Cloud.
    # Algunas corridas anteriores dejaron s2_items con columnas incompletas; si no normalizamos,
    # Camarero falla al consultar sku/description/qty/picked/status.
    try:
        cols_i = [r[1] for r in c.execute("PRAGMA table_info(s2_items);").fetchall()]
        sql_i_row = c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='s2_items';").fetchone()
        sql_i = (sql_i_row[0] if sql_i_row and sql_i_row[0] else "")
        required_i = {"manifest_id", "sale_id", "sku", "description", "qty", "picked", "status"}
        has_required = required_i.issubset(set(cols_i))
        has_pk = "PRIMARY KEY (manifest_id, sale_id, sku)" in sql_i.replace("\n", " ")

        if (not has_required) or (not has_pk):
            old_cols_i = list(cols_i)
            c.execute("ALTER TABLE s2_items RENAME TO s2_items_old_migration;")
            c.execute("""CREATE TABLE IF NOT EXISTS s2_items (
                manifest_id INTEGER NOT NULL,
                sale_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                description TEXT,
                qty INTEGER NOT NULL DEFAULT 0,
                picked INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'PENDING',
                confirm_mode TEXT,
                updated_at TEXT,
                PRIMARY KEY (manifest_id, sale_id, sku)
            );""")

            # Copiar lo recuperable desde nombres antiguos o alternativos.
            src_manifest = "manifest_id" if "manifest_id" in old_cols_i else "NULL"
            src_sale = "sale_id" if "sale_id" in old_cols_i else ("venta_id" if "venta_id" in old_cols_i else "''")
            src_sku = "sku" if "sku" in old_cols_i else ("sku_ml" if "sku_ml" in old_cols_i else "''")
            src_desc = "description" if "description" in old_cols_i else ("title_ml" if "title_ml" in old_cols_i else ("title_tec" if "title_tec" in old_cols_i else "''"))
            src_qty = "qty" if "qty" in old_cols_i else ("qty_total" if "qty_total" in old_cols_i else "0")
            src_picked = "picked" if "picked" in old_cols_i else ("qty_picked" if "qty_picked" in old_cols_i else "0")
            src_status = "status" if "status" in old_cols_i else "'PENDING'"
            src_confirm = "confirm_mode" if "confirm_mode" in old_cols_i else "NULL"
            src_updated = "updated_at" if "updated_at" in old_cols_i else "NULL"

            c.execute(f"""
                INSERT OR IGNORE INTO s2_items(manifest_id, sale_id, sku, description, qty, picked, status, confirm_mode, updated_at)
                SELECT
                    COALESCE({src_manifest}, 0),
                    COALESCE(CAST({src_sale} AS TEXT), ''),
                    COALESCE(CAST({src_sku} AS TEXT), ''),
                    CAST({src_desc} AS TEXT),
                    COALESCE(CAST({src_qty} AS INTEGER), 0),
                    COALESCE(CAST({src_picked} AS INTEGER), 0),
                    COALESCE(CAST({src_status} AS TEXT), 'PENDING'),
                    {src_confirm},
                    {src_updated}
                FROM s2_items_old_migration
                WHERE COALESCE(CAST({src_sku} AS TEXT), '') <> '';
            """)
            c.execute("DROP TABLE IF EXISTS s2_items_old_migration;")
        else:
            if "confirm_mode" not in cols_i:
                c.execute("ALTER TABLE s2_items ADD COLUMN confirm_mode TEXT;")
            if "updated_at" not in cols_i:
                c.execute("ALTER TABLE s2_items ADD COLUMN updated_at TEXT;")
            if "picked" not in cols_i:
                c.execute("ALTER TABLE s2_items ADD COLUMN picked INTEGER NOT NULL DEFAULT 0;")
            if "status" not in cols_i:
                c.execute("ALTER TABLE s2_items ADD COLUMN status TEXT NOT NULL DEFAULT 'PENDING';")
        c.execute("UPDATE s2_items SET picked=0 WHERE picked IS NULL;")
        c.execute("UPDATE s2_items SET status='PENDING' WHERE status IS NULL OR status='';")
    except Exception:
        pass


    # s2_mesa_status: compatibilidad / migración suave
    try:
        cols_ms = [r[1] for r in c.execute("PRAGMA table_info(s2_mesa_status);").fetchall()]
        if "status" not in cols_ms:
            c.execute("ALTER TABLE s2_mesa_status ADD COLUMN status TEXT NOT NULL DEFAULT 'OPEN';")
        if "closed_at" not in cols_ms:
            c.execute("ALTER TABLE s2_mesa_status ADD COLUMN closed_at TEXT;")
    except Exception:
        pass

    # Mapa Pack ID -> Shipment ID (necesario para Colecta)
    c.execute("""CREATE TABLE IF NOT EXISTS s2_pack_ship (
        manifest_id INTEGER NOT NULL,
        pack_id TEXT NOT NULL,
        shipment_id TEXT NOT NULL,
        PRIMARY KEY (manifest_id, pack_id)
    );""")

    conn.commit()
    conn.close()

def _s2_get_active_manifest_id():
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    c.execute("SELECT id FROM s2_manifests WHERE status='ACTIVE' ORDER BY id DESC LIMIT 1;")
    row = c.fetchone()
    if row:
        mid = int(row[0])
        conn.close()
        return mid
    c.execute("INSERT INTO s2_manifests(status, created_at) VALUES('ACTIVE', ?);", (_s2_now_iso(),))
    mid = int(c.lastrowid)
    conn.commit()
    conn.close()
    return mid


def _s2_manifest_files_state(mid: int) -> dict:
    """Return whether the active manifest already has Control and/or Labels loaded."""
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    row = c.execute(
        "SELECT (control_pdf IS NOT NULL AND length(control_pdf)>0) AS has_control, "
        "       (labels_txt  IS NOT NULL AND length(labels_txt)>0)  AS has_labels "
        "FROM s2_files WHERE manifest_id=?;",
        (mid,),
    ).fetchone()
    conn.close()
    if not row:
        return {"has_control": False, "has_labels": False}
    return {"has_control": bool(row[0]), "has_labels": bool(row[1])}

def _s2_close_manifest(mid: int):
    """Marks current manifest as DONE (archived)."""
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    c.execute("UPDATE s2_manifests SET status='DONE' WHERE id=?;", (int(mid),))
    conn.commit()
    conn.close()

def _s2_create_new_manifest(status: str = 'ACTIVE') -> int:
    """Crea un lote/manifiesto nuevo.
    En la operación actual, confirmar carga = entrar directo a producción.
    """
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    c.execute("INSERT INTO s2_manifests(status, created_at) VALUES(?, ?);", (str(status or 'ACTIVE').upper(), _s2_now_iso()))
    mid = int(c.lastrowid)
    conn.commit()
    conn.close()
    return mid


def _s2_manifest_has_content(mid: int) -> bool:
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    sales = int(c.execute("SELECT COUNT(*) FROM s2_sales WHERE manifest_id=?;", (int(mid),)).fetchone()[0] or 0)
    items = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=?;", (int(mid),)).fetchone()[0] or 0)
    labels = int(c.execute("SELECT COUNT(*) FROM s2_labels WHERE manifest_id=?;", (int(mid),)).fetchone()[0] or 0)
    pages = int(c.execute("SELECT COUNT(*) FROM s2_page_assign WHERE manifest_id=?;", (int(mid),)).fetchone()[0] or 0)
    files = c.execute("SELECT control_name, labels_name FROM s2_files WHERE manifest_id=?;", (int(mid),)).fetchone()
    conn.close()
    has_files = bool(files and ((files[0] and str(files[0]).strip()) or (files[1] and str(files[1]).strip())))
    return any([sales, items, labels, pages, has_files])


def _s2_list_work_manifests():
    return _s2_list_open_manifests()


def _s2_list_open_manifests():
    _s2_migrate_staged_to_active()
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    rows = c.execute("SELECT id, status, created_at FROM s2_manifests WHERE status='ACTIVE' ORDER BY created_at, id;").fetchall()
    out = []
    for mid, status, created_at in rows:
        mesas = [int(r[0]) for r in c.execute("SELECT DISTINCT mesa FROM s2_page_assign WHERE manifest_id=? ORDER BY mesa;", (int(mid),)).fetchall() if r[0] is not None]
        sales_total = int(c.execute("SELECT COUNT(*) FROM s2_sales WHERE manifest_id=?;", (int(mid),)).fetchone()[0] or 0)
        sales_pending = int(c.execute("SELECT COUNT(*) FROM s2_sales WHERE manifest_id=? AND status!='DONE';", (int(mid),)).fetchone()[0] or 0)
        items_total = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=?;", (int(mid),)).fetchone()[0] or 0)
        items_pending = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=? AND status='PENDING';", (int(mid),)).fetchone()[0] or 0)
        files = c.execute("SELECT control_name, labels_name FROM s2_files WHERE manifest_id=?;", (int(mid),)).fetchone()
        out.append({
            'id': int(mid),
            'status': str(status),
            'created_at': str(created_at or ''),
            'mesas': mesas,
            'mesas_text': _s2_mesas_text_from_list(mesas),
            'lot_label': '',
            'sales_total': sales_total,
            'sales_pending': sales_pending,
            'items_total': items_total,
            'items_pending': items_pending,
            'control_name': str(files[0] or '') if files else '',
            'labels_name': str(files[1] or '') if files else '',
            'has_content': bool(sales_total or items_total or mesas or (files and ((files[0] and str(files[0]).strip()) or (files[1] and str(files[1]).strip())))),
        })
    conn.close()
    for mf in out:
        mf['lot_label'] = _s2_lot_label(int(mf['id']))
    return out


def _s2_get_locked_mesas(exclude_mid: int | None = None):
    _s2_migrate_staged_to_active()
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    params = []
    where_ex = ""
    if exclude_mid is not None:
        where_ex = " AND p.manifest_id<>?"
        params.append(int(exclude_mid))
    rows = c.execute(f"""SELECT DISTINCT p.mesa
                        FROM s2_page_assign p
                        JOIN s2_manifests m ON m.id = p.manifest_id
                        LEFT JOIN s2_mesa_status ms ON ms.manifest_id = p.manifest_id AND ms.mesa = p.mesa
                        WHERE m.status='ACTIVE'
                          AND COALESCE(ms.status, 'OPEN')='OPEN'{where_ex}
                        ORDER BY p.mesa;""", tuple(params)).fetchall()
    conn.close()
    return [int(r[0]) for r in rows if r[0] is not None]

def _s2_next_global_mesa_block(default_count: int = 3, exclude_mid: int | None = None):
    locked = _s2_get_locked_mesas(exclude_mid=exclude_mid)
    start = int(max(locked) + 1) if locked else 1
    return start, max(1, int(default_count or 1))


def _s2_find_manifest_by_mesa(mesa: int):
    _s2_migrate_staged_to_active()
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    row = c.execute("""SELECT p.manifest_id
                       FROM s2_page_assign p
                       JOIN s2_manifests m ON m.id = p.manifest_id
                       LEFT JOIN s2_mesa_status ms ON ms.manifest_id = p.manifest_id AND ms.mesa = p.mesa
                       WHERE m.status='ACTIVE' AND p.mesa=? AND COALESCE(ms.status, 'OPEN')='OPEN'
                       ORDER BY p.manifest_id DESC
                       LIMIT 1;""", (int(mesa),)).fetchone()
    conn.close()
    return int(row[0]) if row else None

def _s2_delete_manifest(mid: int):
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    mid = int(mid)
    for tbl in ['s2_pack_ship', 's2_labels', 's2_items', 's2_sales', 's2_page_assign', 's2_files']:
        c.execute(f"DELETE FROM {tbl} WHERE manifest_id=?;", (mid,))
    c.execute("DELETE FROM s2_manifests WHERE id=?;", (mid,))
    conn.commit()
    conn.close()


def _s2_migrate_staged_to_active():
    """Compatibilidad: cualquier manifiesto STAGED con contenido pasa a ACTIVE.
    Los STAGED vacíos de versiones anteriores se ignoran.
    """
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    rows = c.execute("SELECT id FROM s2_manifests WHERE status='STAGED';").fetchall()
    changed = False
    for (mid,) in rows:
        mid = int(mid)
        has_content = bool(c.execute("SELECT 1 FROM s2_sales WHERE manifest_id=? LIMIT 1;", (mid,)).fetchone())
        has_content = has_content or bool(c.execute("SELECT 1 FROM s2_items WHERE manifest_id=? LIMIT 1;", (mid,)).fetchone())
        has_content = has_content or bool(c.execute("SELECT 1 FROM s2_page_assign WHERE manifest_id=? LIMIT 1;", (mid,)).fetchone())
        has_content = has_content or bool(c.execute("SELECT 1 FROM s2_labels WHERE manifest_id=? LIMIT 1;", (mid,)).fetchone())
        has_content = has_content or bool(c.execute("SELECT 1 FROM s2_files WHERE manifest_id=? AND ((control_name IS NOT NULL AND TRIM(control_name)!='') OR (labels_name IS NOT NULL AND TRIM(labels_name)!=''));", (mid,)).fetchone())
        if has_content:
            c.execute("UPDATE s2_manifests SET status='ACTIVE' WHERE id=?;", (mid,))
            changed = True
    if changed:
        conn.commit()
    conn.close()


def _s2_find_empty_active_manifest():
    _s2_migrate_staged_to_active()
    conn = get_conn()
    c = conn.cursor()
    rows = c.execute("SELECT id FROM s2_manifests WHERE status='ACTIVE' ORDER BY id DESC;").fetchall()
    out = None
    for (mid,) in rows:
        mid = int(mid)
        if not _s2_manifest_has_content(mid):
            out = mid
            break
    conn.close()
    return out


def _s2_mesas_text_from_list(mesas: list[int]) -> str:
    mesas = sorted({int(m) for m in (mesas or []) if m is not None})
    if not mesas:
        return "Sin mesas"
    if len(mesas) == 1:
        return f"Mesa {mesas[0]}"
    return f"Mesas {mesas[0]} a {mesas[-1]}"


def _s2_lot_label(mid: int) -> str:
    _s2_migrate_staged_to_active()
    conn = get_conn()
    c = conn.cursor()
    rows = c.execute("SELECT id FROM s2_manifests WHERE status='ACTIVE' ORDER BY created_at, id;").fetchall()
    active_ids = [int(r[0]) for r in rows]
    idx = active_ids.index(int(mid)) + 1 if int(mid) in active_ids else None
    mesas = [int(r[0]) for r in c.execute("SELECT DISTINCT mesa FROM s2_page_assign WHERE manifest_id=? ORDER BY mesa;", (int(mid),)).fetchall() if r[0] is not None]
    conn.close()
    block = _s2_mesas_text_from_list(mesas)
    return f"Lote {idx} · {block}" if idx else block



def _s2_zpl_underscore_decode(s: str) -> str:
    """
    ZPL suele venir con secuencias tipo _C3_A9 para representar bytes UTF-8.
    Esto las convierte a texto normal (P_C3_A9rez -> Pérez).
    """
    if not s:
        return ""
    import re
    out = []
    buf = bytearray()
    i = 0
    while i < len(s):
        if s[i] == "_" and i + 2 < len(s):
            m = re.match(r"_([0-9A-Fa-f]{2})", s[i:])
            if m:
                buf.append(int(m.group(1), 16))
                i += 3
                continue
        if buf:
            try:
                out.append(buf.decode("utf-8", errors="ignore"))
            except Exception:
                out.append(buf.decode("latin1", errors="ignore"))
            buf = bytearray()
        out.append(s[i])
        i += 1
    if buf:
        try:
            out.append(buf.decode("utf-8", errors="ignore"))
        except Exception:
            out.append(buf.decode("latin1", errors="ignore"))
    return "".join(out)

def _s2_parse_label_raw_info(raw: str):
    """Extrae info visible de una etiqueta (Flex/Colecta) desde el texto raw/ZPL.

    Campos:
      - destinatario
      - domicilio (alias: direccion)
      - comuna (FLEX)
      - ciudad_destino (COLECTA y a veces FLEX)
    """
    import re
    if not raw:
        return {}
    s = str(raw).replace("\r", "\n")
    s = _s2_zpl_underscore_decode(s)
    info = {}

    # FLEX: "Destinatario: Nombre (user)"
    m = re.search(r"Destinatario\s*:\s*([^\n\^]{3,140})", s, flags=re.IGNORECASE)
    if m:
        info["destinatario"] = m.group(1).strip()

    # COLECTA: línea tipo "NOMBRE (USER)"
    if "destinatario" not in info:
        m = re.search(r"^\s*([A-ZÁÉÍÓÚÑ][A-ZÁÉÍÓÚÑ0-9 .,'-]{3,120})\s*\([^\n]{2,80}\)\s*$", s, flags=re.M)
        if m:
            info["destinatario"] = m.group(1).strip()

    # Heurística extra (FLEX/COLECTA): el destinatario suele ser la línea inmediatamente anterior a Domicilio/Direccion
    if "destinatario" not in info:
        m_dom = re.search(r"(Domicilio|Direccion)\s*:\s*([^\n\^]{3,200})", s, flags=re.IGNORECASE)
        if m_dom:
            before = s[:m_dom.start()].splitlines()

            def _fd_content(line: str) -> str:
                mm = re.search(r"\^FD(.*?)(?:\^FS|$)", line)
                return (mm.group(1) if mm else line).strip()

            prev = ""
            for ln in reversed(before[-12:]):  # mirar hacia atrás pocas líneas
                ln = (ln or "").strip()
                if not ln:
                    continue
                cand = _fd_content(ln)
                cand = re.sub(r"\s*\([^\)]{2,120}\)\s*$", "", cand).strip()  # recortar (USER)
                low = cand.lower()
                if any(k in low for k in ["pack id", "venta", "envio", "envío", "shipment", "codigo", "código", "rut", "telefono", "teléfono", "receiver zone", "domicilio", "direccion"]):
                    continue
                # requiere letras y largo razonable
                if len(cand) < 3 or len(cand) > 140:
                    continue
                if not re.search(r"[A-Za-zÁÉÍÓÚÜÑáéíóúüñ]", cand):
                    continue
                prev = cand
                break

            if prev:
                info["destinatario"] = prev

# Dirección / Domicilio (Flex: Direccion, Colecta: Domicilio)
    m = re.search(r"(Domicilio|Direccion)\s*:\s*([^\n\^]{3,200})", s, flags=re.IGNORECASE)
    if m:
        info["domicilio"] = m.group(2).strip()
        # alias por compatibilidad (hay pantallas que buscan 'direccion')
        info["direccion"] = info["domicilio"]

    # Ciudad de destino (Colecta y a veces Flex)
    m = re.search(r"Ciudad\s+de\s+destino\s*:\s*([^\n\^]{3,160})", s, flags=re.IGNORECASE)
    if m:
        info["ciudad_destino"] = m.group(1).strip()

    # FLEX: comuna (a veces viene implícita en Domicilio "... , Comuna")
    m = re.search(r"\bComuna\b\s*:\s*([^\n\^]{2,80})", s, flags=re.IGNORECASE)
    if m:
        info["comuna"] = m.group(1).strip()
    elif info.get("domicilio"):
        # Heurística: tomar la última sección después de coma
        dom = info.get("domicilio", "")
        if "," in dom:
            comuna = dom.split(",")[-1].strip()
            # evita capturar basura
            if comuna and len(comuna) <= 60 and re.search(r"[A-Za-zÁÉÍÓÚÜÑáéíóúüñ]", comuna):
                info["comuna"] = comuna

    # Limpieza: jamás aceptar el mensaje promocional como destino
    promo_re = re.compile(r"\bDespacha\s+tu[s]?\s+productos\b", re.I)
    for k in list(info.keys()):
        v = (info.get(k) or "").strip()
        if v and promo_re.search(v):
            info.pop(k, None)

    return info
def _s2_get_label_raw(mid:int, shipment_id:str):
    conn=get_conn()
    c=conn.cursor()
    row=c.execute("SELECT raw FROM s2_labels WHERE manifest_id=? AND shipment_id=?;", (mid, str(shipment_id))).fetchone()
    conn.close()
    return row[0] if row else ""

def _s2_extract_shipment_id(scan_raw: str):
    """Lee el identificador desde el escaneo de etiqueta.

    - Flex: a veces viene como JSON con {"id":"..."}
    - Colecta: puede venir como shipment (10-15 dígitos, suele empezar por 46)
      o como Pack ID (más largo, 10-20 dígitos)

    Devuelve el mejor candidato numérico (string) o None.
    """
    import re, json
    if not scan_raw:
        return None
    s = str(scan_raw).strip()

    # 1) JSON (Flex QR)
    if s.startswith("{") and "id" in s:
        try:
            obj = json.loads(s)
            sid = obj.get("id")
            if sid and re.fullmatch(r"\d{8,20}", str(sid)):
                return str(sid)
        except Exception:
            pass

    # 2) Números: extraer todos los grupos (incluye prefijos tipo >: )
    nums = re.findall(r"(\d{6,20})", s)
    if not nums:
        return None

    # Preferir shipment_id típico (10-15, empieza por 46) si existe
    ship_like = [n for n in nums if 10 <= len(n) <= 15]
    if ship_like:
        ship_like = sorted(ship_like, key=lambda x: (0 if x.startswith("46") else 1, -len(x)))
        return ship_like[0]

    # Si no, devolver el más largo (útil si escanean Pack ID)
    nums_sorted = sorted(nums, key=lambda x: -len(x))
    return nums_sorted[0]



def _s2_parse_control_pdf(pdf_bytes: bytes):
    """Parse Control.pdf (Flex/Colecta) into sales with items.

    Importante (Colecta): el Control a veces NO trae shipment_id al inicio de línea.
    Por eso este parser NO exige shipment_id para contar ventas; lo completa luego
    usando Etiquetas (por Pack ID o por shipment_id cuando venga en el Control).

    Returns: list of dicts:
      {page_no:int, shipment_id:str|None, sale_id:str, pack_id:str|None,
       customer:str|None, destino:str|None,
       items:[{sku:str, qty:int}]}
    """
    import io, re, pdfplumber

    def ship_from_line(s: str):
        # Flex suele venir como número al inicio (p.ej. 4636...)
        m = re.match(r"^(46\d{8,13})\b", (s or "").strip())  # evita capturar códigos no-shipment (ej: 30119784...)
        return m.group(1) if m else None

    def sale_from_line(s: str):
        m = re.search(r"\bVenta\s*:\s*(\d{10,20})\b", s or "", flags=re.IGNORECASE)
        return m.group(1) if m else None

    def pack_from_line(s: str):
        m = re.search(r"\bPack\s*ID\s*:\s*(\d{10,20})\b", s or "", flags=re.IGNORECASE)
        return m.group(1) if m else None

    def skus_from_line(s: str):
        # SKU puede venir con guiones/letras en algunos casos internos, pero en Control suele ser numérico
        return re.findall(r"\bSKU\s*:\s*([0-9A-Za-z_-]{6,20})\b", s or "", flags=re.IGNORECASE)

    def qty_from_line(s: str):
        m = re.search(r"\bCantidad\s*:\s*(\d+)\b", s or "", flags=re.IGNORECASE)
        return int(m.group(1)) if m else None

    def looks_like_name(s: str):
        s = (s or "").strip()
        if not s or len(s) > 70:
            return False
        # No debe contener dígitos (evita capturar líneas tipo Venta/SKU/IDs)
        if re.search(r"\d", s):
            return False
        # Evitar líneas de atributos
        if re.search(r"\b(color|acabado|modelo|di[aá]metro|voltaje|dise[nñ]o|tipo)\b\s*:", s, flags=re.I):
            return False
        # Evitar palabras típicas del control
        if re.search(r"\b(venta|sku|cantidad|pack|env[ií]o|shipment)\b", s, flags=re.I):
            return False
        # Debe tener letras
        return bool(re.search(r"[A-Za-zÁÉÍÓÚÜÑáéíóúüñ]", s))

    def customer_from_line(s: str):
        # Preferimos SOLO etiquetas explícitas para evitar confundir con descripción de producto.
        m = re.search(r"\b(Cliente|Comprador|Destinatario)\s*:\s*(.+)$", s or "", flags=re.I)
        if not m:
            return None
        name = (m.group(2) or "").strip()
        name = re.sub(r"\s{2,}", " ", name)
        return name[:70] if name else None

    def destino_from_line(s: str):
        # En el Control suele venir como "Despacha ..." o "Despacha:".
        m = re.match(r"^Despacha\s*:\s*(.+)$", (s or "").strip(), flags=re.I)
        if not m:
            return None
        dest = (m.group(1) or "").strip()
        dest = re.sub(r"\s{2,}", " ", dest)
        return dest[:80] if dest else None

    sales = []
    cur = {"page_no": None, "shipment_id": None, "sale_id": None, "pack_id": None,
           "customer": None, "destino": None, "items": []}
    sku_queue = []

    def flush():
        nonlocal cur, sku_queue
        if cur.get("sale_id") and cur.get("items"):
            # sale_id + items es suficiente para contar venta
            sales.append(cur)
        cur = {"page_no": None, "shipment_id": None, "sale_id": None, "pack_id": None,
               "customer": None, "destino": None, "items": []}
        sku_queue = []

    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        for pidx, page in enumerate(pdf.pages, start=1):
            text = page.extract_text() or ""
            lines = [ln.strip() for ln in text.splitlines() if ln and ln.strip()]
            for ln in lines:
                low = ln.lower()
                # Destino (NO saltar, guardarlo)
                dest = destino_from_line(ln)
                if dest and not cur.get("destino"):
                    cur["destino"] = dest

                # Cliente explícito
                cust = customer_from_line(ln)
                if cust and not cur.get("customer"):
                    cur["customer"] = cust

                # Algunas líneas de cabecera que no aportan
                if low.startswith("identifi"):
                    continue

                # Flex shipment id en línea
                ship = ship_from_line(ln)
                if ship:
                    if cur.get("shipment_id") and ship != cur.get("shipment_id") and cur.get("sale_id"):
                        flush()
                    if not cur.get("shipment_id"):
                        cur["shipment_id"] = ship
                        if not cur.get("page_no"):
                            cur["page_no"] = pidx

                # Pack ID (ojo: en Colecta a veces Pack+SKU viene ANTES de "Venta:",
                # así que si aparece un Pack ID nuevo y ya tenemos una venta completa, hacemos flush aquí)
                pid = pack_from_line(ln)
                if pid:
                    if cur.get("sale_id") and cur.get("items"):
                        if (cur.get("pack_id") and pid != cur.get("pack_id")) or (cur.get("pack_id") is None):
                            flush()
                    cur["pack_id"] = pid
                    if not cur.get("page_no"):
                        cur["page_no"] = pidx


                # Venta (si cambia, flush)
                sid = sale_from_line(ln)
                if sid:
                    if cur.get("sale_id") and sid != cur.get("sale_id") and cur.get("items"):
                        flush()
                    cur["sale_id"] = sid
                    if not cur.get("page_no"):
                        cur["page_no"] = pidx

                # SKU en línea
                skus = skus_from_line(ln)
                if skus:
                    sku_queue.extend(skus)

                # Cantidad: asigna a primer SKU pendiente
                q = qty_from_line(ln)
                if q is not None:
                    if sku_queue:
                        sku = sku_queue.pop(0)
                        cur["items"].append({"sku": sku, "qty": int(q)})
                else:
                    # Cliente en línea sola (solo si aún NO hemos visto SKUs/ítems de esta venta)
                    if (cur.get("sale_id") and not cur.get("customer")
                            and (not sku_queue) and (not cur.get("items"))
                            and ("sku" not in low) and ("cantidad" not in low)
                            and (not low.startswith("despacha"))
                            and looks_like_name(ln)):
                        cur["customer"] = ln[:70]

    flush()
    return sales



def _s2_clean_person_text(s: str, max_len: int):
    """Limpieza defensiva para campos de persona/destino extraídos del PDF."""
    t = (s or "").strip()
    if not t:
        return None
    # Quitar fragmentos típicos que vienen pegados por extracción PDF
    t = re.sub(r"\b(Venta|SKU|Cantidad|Pack\s*ID|Env[ií]o)\s*:\s*\S+", "", t, flags=re.I)
    t = re.sub(r"\s{2,}", " ", t).strip(" -•|,;")
    if not t:
        return None
    return t[:max_len]
def _s2_parse_labels_txt(raw_bytes: bytes):
    """Parsea etiquetas TXT/ZPL de Flex y Colecta.

    Devuelve:
      - pack_to_ship: dict {pack_id(str) -> shipment_id(str)}
      - sale_to_ship: dict {sale_id(str) -> shipment_id(str)}  (fallback cuando no hay Pack ID en Control)
      - shipment_ids: sorted list de shipment_id detectados

    Nota: En Colecta el Pack ID / Venta suelen venir PARTIDOS en dos ^FD:
        ^FDPack ID: 20000^FS  y luego ^FD1128....^FS  -> 200001128....
        ^FDVenta: 20000^FS    y luego ^FD1498....^FS  -> 200001498....
    """
    import re

    try:
        txt = raw_bytes.decode("utf-8", errors="ignore")
    except Exception:
        txt = str(raw_bytes)

    # separar etiquetas por bloque ^XA ... ^XZ
    blocks = re.split(r"\^XA", txt)
    pack_to_ship = {}
    sale_to_ship = {}
    shipment_ids = set()

    def clean_num(s):
        return re.sub(r"\D", "", s or "")

    def rebuild_split_id(kind: str, b: str):
        """
        kind: 'Pack' o 'Venta'
        Busca:
          - Completo:  kind ID: 2000011363....
          - Partido:   kind ID: 20000  + siguiente ^FD 11363....
        """
        kind_re = kind
        full = None

        m_full = re.search(rf"{kind_re}\s*(?:ID)?\s*:\s*(\d{{10,20}})", b, flags=re.I)
        if m_full:
            full = clean_num(m_full.group(1))

        if not full:
            m_part = re.search(rf"{kind_re}\s*(?:ID)?\s*:\s*(\d{{4,10}})\s*\^FS", b, flags=re.I)
            if m_part:
                head = clean_num(m_part.group(1))
                tailm = re.search(r"\^FD\s*([0-9 ]{6,20})\s*\^FS", b[m_part.end():])
                if tailm:
                    tail = clean_num(tailm.group(1))
                    cand = head + tail
                    if 10 <= len(cand) <= 20:
                        full = cand
        return full

    for b in blocks:
        if not b.strip():
            continue

        pack_full = rebuild_split_id("Pack", b)
        sale_full = rebuild_split_id("Venta", b)

        # shipment id: preferir JSON con "id":"4638..."
        ship = None
        jm = re.search(r"\"id\"\s*:\s*\"(\d{8,15})\"", b)
        if jm:
            ship = jm.group(1)

        if not ship:
            # buscar números candidatos, priorizando 10-15 dígitos y que empiecen por 46
            nums = re.findall(r"\b\d{10,15}\b", b)
            if nums:
                nums_sorted = sorted(nums, key=lambda x: (0 if x.startswith("46") else 1, -len(x)))
                ship = nums_sorted[0]

        if ship:
            shipment_ids.add(ship)
            if pack_full:
                pack_to_ship[str(pack_full)] = str(ship)
            if sale_full:
                sale_to_ship[str(sale_full)] = str(ship)

    return pack_to_ship, sale_to_ship, sorted(shipment_ids)

def _s2_upsert_control(mid: int, pdf_name: str, pdf_bytes: bytes):
    pages_sales = _s2_parse_control_pdf(pdf_bytes)
    conn = get_conn()
    c = conn.cursor()
    # store file
    c.execute("""INSERT INTO s2_files(manifest_id, control_pdf, control_name, updated_at)
                 VALUES(?, ?, ?, ?)
                 ON CONFLICT(manifest_id) DO UPDATE SET
                    control_pdf=excluded.control_pdf,
                    control_name=excluded.control_name,
                    updated_at=excluded.updated_at;""", (mid, pdf_bytes, pdf_name, _s2_now_iso()))
    # clear previous parsed sales/items
    c.execute("DELETE FROM s2_items WHERE manifest_id=?;", (mid,))
    c.execute("DELETE FROM s2_sales WHERE manifest_id=?;", (mid,))

    n_sales = 0
    page_counters = {}
    for s in pages_sales:
        sale_id = str(s.get("sale_id") or "")
        if not sale_id:
            continue
        n_sales += 1
        shipment_id = s.get("shipment_id")
        page_no = int(s.get("page_no") or 1)
        pack_id = s.get("pack_id")
        row_no = int(page_counters.get(page_no, 0) + 1)
        page_counters[page_no] = row_no
        customer = _s2_clean_person_text(s.get("customer"), 70)
        destino = _s2_clean_person_text(s.get("destino"), 80)

        c.execute("""INSERT INTO s2_sales(manifest_id, sale_id, shipment_id, page_no, row_no, status, pack_id, customer, destino)
                     VALUES(?,?,?,?,?, 'NEW', ?, ?, ?)
                     ON CONFLICT(manifest_id, sale_id) DO UPDATE SET
                        shipment_id=excluded.shipment_id,
                        page_no=excluded.page_no,
                        status='NEW',
                        mesa=NULL,
                        opened_at=NULL,
                        closed_at=NULL,
                        pack_id=excluded.pack_id,
                        customer=excluded.customer,
                        destino=excluded.destino;""",
                  (mid, sale_id, (str(shipment_id) if shipment_id else None), page_no, row_no,
                   (str(pack_id) if pack_id else None), (str(customer) if customer else None),
                   (str(destino) if destino else None)))

        for it in s.get("items", []):
            try:
                sku = str(it.get("sku"))
                qty = int(it.get("qty") or 0)
            except Exception:
                continue
            if not sku or qty <= 0:
                continue
            c.execute("""INSERT INTO s2_items(manifest_id, sale_id, sku, description, qty, picked, status)
                         VALUES(?,?,?,?,?,0,'PENDING')
                         ON CONFLICT(manifest_id, sale_id, sku) DO UPDATE SET
                            description=excluded.description,
                            qty=excluded.qty,
                            picked=0,
                            status='PENDING';""", (mid, sale_id, sku, it.get("desc",""), qty))

    conn.commit()
    conn.close()
    return n_sales



def _s2_get_max_page(mid: int) -> int:
    conn = get_conn()
    c = conn.cursor()
    c.execute("SELECT MAX(page_no) FROM s2_sales WHERE manifest_id=?;", (mid,))
    v = c.fetchone()[0]
    conn.close()
    try:
        return int(v or 0)
    except Exception:
        return 0


def _s2_append_control(mid: int, pdf_name: str, pdf_bytes: bytes, page_offset: int = 0) -> int:
    """Append a control PDF into an existing manifest, offsetting page numbers to avoid mixing."""
    pages_sales = _s2_parse_control_pdf(pdf_bytes)
    conn = get_conn()
    c = conn.cursor()

    n_sales = 0
    page_counters = {}
    for s in pages_sales:
        sale_id = str(s.get("sale_id") or "")
        if not sale_id:
            continue
        n_sales += 1
        shipment_id = s.get("shipment_id")
        raw_page_no = int(s.get("page_no") or 1)
        page_no = int(raw_page_no + int(page_offset or 0))
        pack_id = s.get("pack_id")
        row_no = int(page_counters.get(page_no, 0) + 1)
        page_counters[page_no] = row_no
        customer = _s2_clean_person_text(s.get("customer"), 70)
        destino = _s2_clean_person_text(s.get("destino"), 80)

        c.execute("""INSERT INTO s2_sales(manifest_id, sale_id, shipment_id, page_no, row_no, status, pack_id, customer, destino)
                     VALUES(?,?,?,?,?, 'NEW', ?, ?, ?)
                     ON CONFLICT(manifest_id, sale_id) DO UPDATE SET
                        shipment_id=excluded.shipment_id,
                        page_no=excluded.page_no,
                        status='NEW',
                        mesa=NULL,
                        opened_at=NULL,
                        closed_at=NULL,
                        pack_id=excluded.pack_id,
                        customer=excluded.customer,
                        destino=excluded.destino;""",
                  (mid, sale_id, (str(shipment_id) if shipment_id else None), page_no, row_no,
                   (str(pack_id) if pack_id else None), (str(customer) if customer else None),
                   (str(destino) if destino else None)))

        for it in s.get("items", []):
            try:
                sku = str(it.get("sku"))
                qty = int(it.get("qty") or 0)
            except Exception:
                continue
            if not sku or qty <= 0:
                continue
            c.execute("""INSERT INTO s2_items(manifest_id, sale_id, sku, description, qty, picked, status)
                         VALUES(?,?,?,?,?,0,'PENDING')
                         ON CONFLICT(manifest_id, sale_id, sku) DO UPDATE SET
                            description=excluded.description,
                            qty=excluded.qty,
                            picked=0,
                            status='PENDING';""", (mid, sale_id, sku, it.get("desc",""), qty))

    conn.commit()
    conn.close()
    return n_sales



def _s2_upsert_labels(mid: int, labels_name: str, labels_bytes: bytes):
    # Detectar ship ids y relaciones pack/venta -> ship
    pack_to_ship, sale_to_ship, shipment_ids = _s2_parse_labels_txt(labels_bytes)

    try:
        txt = labels_bytes.decode("utf-8", errors="ignore")
    except Exception:
        txt = str(labels_bytes)

    conn = get_conn()
    c = conn.cursor()
    c.execute("""INSERT INTO s2_files(manifest_id, labels_txt, labels_name, updated_at)
                 VALUES(?, ?, ?, ?)
                 ON CONFLICT(manifest_id) DO UPDATE SET
                    labels_txt=excluded.labels_txt,
                    labels_name=excluded.labels_name,
                    updated_at=excluded.updated_at;""", (mid, labels_bytes, labels_name, _s2_now_iso()))

    # limpiar y reinsertar shipment ids
    c.execute("DELETE FROM s2_labels WHERE manifest_id=?;", (mid,))
    for sid in shipment_ids:
        c.execute("INSERT OR REPLACE INTO s2_labels(manifest_id, shipment_id, raw) VALUES(?,?,NULL);", (mid, str(sid)))

    # guardar pack->ship para Colecta
    if pack_to_ship:
        for pack_id, ship_id in pack_to_ship.items():
            c.execute("INSERT OR REPLACE INTO s2_pack_ship(manifest_id, pack_id, shipment_id) VALUES(?,?,?);",
                      (mid, str(pack_id), str(ship_id)))

        # completar shipment_id en ventas usando pack_id si falta
        try:
            c.execute("""UPDATE s2_sales
                           SET shipment_id = (
                               SELECT ps.shipment_id FROM s2_pack_ship ps
                               WHERE ps.manifest_id=s2_sales.manifest_id AND ps.pack_id=s2_sales.pack_id
                           )
                           WHERE manifest_id=? AND (shipment_id IS NULL OR shipment_id='') AND pack_id IS NOT NULL AND pack_id!='';""", (mid,))
        except Exception:
            pass

    # fallback: completar shipment_id por sale_id (cuando el Control no trae Pack ID)
    if sale_to_ship:
        try:
            for sale_id, ship_id in sale_to_ship.items():
                c.execute("""UPDATE s2_sales
                             SET shipment_id=?
                             WHERE manifest_id=? AND sale_id=? AND (shipment_id IS NULL OR shipment_id='');""",
                          (str(ship_id), mid, str(sale_id)))
        except Exception:
            pass

    # Guardar RAW por shipment_id y derivar Cliente/Destino desde la etiqueta (Flex/Colecta)
    import re
    blocks = re.split(r"\^XA", txt)
    for b in blocks:
        if not b.strip():
            continue
        raw_block = "^XA" + b

        ship = None
        jm = re.search(r"\"id\"\s*:\s*\"(\d{8,15})\"", raw_block)
        if jm:
            ship = jm.group(1)
        if not ship:
            nums = re.findall(r"\b\d{10,15}\b", raw_block)
            if nums:
                nums_sorted = sorted(nums, key=lambda x: (0 if x.startswith("46") else 1, -len(x)))
                ship = nums_sorted[0]
        if not ship:
            continue

        # guardar raw completo
        c.execute("""UPDATE s2_labels SET raw=? WHERE manifest_id=? AND shipment_id=?;""",
                  (raw_block, mid, str(ship)))

        info = _s2_parse_label_raw_info(raw_block)
        if not info:
            continue

        customer = _s2_clean_person_text(info.get("destinatario"), 70)

        destino_parts = []
        dom = _s2_clean_person_text(info.get("domicilio"), 120)
        city = _s2_clean_person_text(info.get("ciudad_destino"), 80)
        if dom:
            destino_parts.append(dom)
        if city:
            destino_parts.append(city)
        destino = " - ".join([p for p in destino_parts if p]) if destino_parts else None
        destino = _s2_clean_person_text(destino, 160) if destino else None

        # actualizar ventas por shipment_id
        comuna = _s2_clean_person_text(info.get("comuna"), 60)
        ciudad_dest = _s2_clean_person_text(info.get("ciudad_destino"), 80)

        fields = []
        params = []
        if customer:
            fields.append("customer=?")
            params.append(customer)
        if destino:
            fields.append("destino=?")
            params.append(destino)
        if comuna:
            fields.append("comuna=?")
            params.append(comuna)
        if ciudad_dest:
            fields.append("ciudad_destino=?")
            params.append(ciudad_dest)

        if fields:
            params.extend([mid, str(ship)])
            c.execute(f"""UPDATE s2_sales
                             SET {', '.join(fields)}
                             WHERE manifest_id=? AND shipment_id=?;""", tuple(params))
    conn.commit()
    conn.close()
    return len(shipment_ids)

def _s2_get_stats(mid: int):
    """
    Stats del manifiesto (Sorting v2).
    Incluye aliases para UI: ventas/items/etiquetas/... para evitar KeyError.
    Tolerante a cambios de esquema.
    """
    conn = get_conn()
    c = conn.cursor()

    def has_col(table: str, col: str) -> bool:
        try:
            cols = [r[1] for r in c.execute(f"PRAGMA table_info({table});").fetchall()]
            return col in cols
        except Exception:
            return False

    stats = {}

    # Core counts
    sales_total = int(c.execute("SELECT COUNT(*) FROM s2_sales WHERE manifest_id=?;", (mid,)).fetchone()[0] or 0)
    items_total = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=?;", (mid,)).fetchone()[0] or 0)
    labels_total = int(c.execute("SELECT COUNT(*) FROM s2_labels WHERE manifest_id=?;", (mid,)).fetchone()[0] or 0)

    sales_pending = int(c.execute("SELECT COUNT(*) FROM s2_sales WHERE manifest_id=? AND status='PENDING';", (mid,)).fetchone()[0] or 0)
    sales_done    = int(c.execute("SELECT COUNT(*) FROM s2_sales WHERE manifest_id=? AND status='DONE';", (mid,)).fetchone()[0] or 0)

    items_pending = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=? AND status='PENDING';", (mid,)).fetchone()[0] or 0)
    items_done    = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=? AND status='DONE';", (mid,)).fetchone()[0] or 0)
    items_incid   = int(c.execute("SELECT COUNT(*) FROM s2_items WHERE manifest_id=? AND status='INCIDENCE';", (mid,)).fetchone()[0] or 0)

    # Labels with shipment_id
    if has_col("s2_labels", "shipment_id"):
        labels_with_ship = int(c.execute(
            "SELECT COUNT(*) FROM s2_labels WHERE manifest_id=? AND shipment_id IS NOT NULL AND shipment_id!='';",
            (mid,)
        ).fetchone()[0] or 0)
        distinct_ship_labels = int(c.execute(
            "SELECT COUNT(DISTINCT shipment_id) FROM s2_labels WHERE manifest_id=? AND shipment_id IS NOT NULL AND shipment_id!='';",
            (mid,)
        ).fetchone()[0] or 0)
    else:
        labels_with_ship = 0
        distinct_ship_labels = 0

    # Pack ID availability
    # In control, pack_id usually lives in s2_sales.pack_id (not in labels).
    sales_with_pack = 0
    distinct_packs = 0
    if has_col("s2_sales", "pack_id"):
        sales_with_pack = int(c.execute(
            "SELECT COUNT(*) FROM s2_sales WHERE manifest_id=? AND pack_id IS NOT NULL AND pack_id!='';",
            (mid,)
        ).fetchone()[0] or 0)
        distinct_packs = int(c.execute(
            "SELECT COUNT(DISTINCT pack_id) FROM s2_sales WHERE manifest_id=? AND pack_id IS NOT NULL AND pack_id!='';",
            (mid,)
        ).fetchone()[0] or 0)

    labels_with_pack = 0
    if has_col("s2_labels", "pack_id"):
        labels_with_pack = int(c.execute(
            "SELECT COUNT(*) FROM s2_labels WHERE manifest_id=? AND pack_id IS NOT NULL AND pack_id!='';",
            (mid,)
        ).fetchone()[0] or 0)

    labels_with_sale = 0
    if has_col("s2_labels", "sale_id"):
        labels_with_sale = int(c.execute(
            "SELECT COUNT(*) FROM s2_labels WHERE manifest_id=? AND sale_id IS NOT NULL AND sale_id!='';",
            (mid,)
        ).fetchone()[0] or 0)

    # Sales with shipment_id (after matching)
    if has_col("s2_sales", "shipment_id"):
        sales_with_ship = int(c.execute(
            "SELECT COUNT(*) FROM s2_sales WHERE manifest_id=? AND shipment_id IS NOT NULL AND shipment_id!='';",
            (mid,)
        ).fetchone()[0] or 0)
    else:
        sales_with_ship = 0

    missing_ship = sales_total - sales_with_ship

    # Matches by pack (if mapping table exists)
    matched_by_pack = 0
    if "s2_pack_ship" in [r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()]:
        matched_by_pack = int(c.execute(
            "SELECT COUNT(DISTINCT pack_id) FROM s2_pack_ship WHERE manifest_id=? AND pack_id IS NOT NULL AND pack_id!='' AND shipment_id IS NOT NULL AND shipment_id!='';",
            (mid,)
        ).fetchone()[0] or 0)

    # Fill canonical keys
    stats.update({
        "sales_total": sales_total,
        "sales_pending": sales_pending,
        "sales_done": sales_done,
        "items_total": items_total,
        "items_pending": items_pending,
        "items_done": items_done,
        "items_incidence": items_incid,
        "labels_total": labels_total,
        "labels_with_ship": labels_with_ship,
        "labels_unique_ship": distinct_ship_labels,
        "sales_with_pack": sales_with_pack,
        "distinct_packs": distinct_packs,
        "sales_with_ship": sales_with_ship,
        "sales_missing_ship": missing_ship,
        "labels_with_pack": labels_with_pack,
        "labels_with_sale": labels_with_sale,
        "matched_by_pack": matched_by_pack,
    })

    # Aliases expected by UI (legacy naming)
    stats.update({
        "ventas": sales_total,
        "items": items_total,
        "etiquetas": labels_total,
        "distinct_ship_labels": distinct_ship_labels,
        "ventas_with_pack": sales_with_pack,
        "ventas_with_ship": sales_with_ship,
        "missing_ship": missing_ship,
        "matched_by_pack": matched_by_pack,
    })

    conn.close()
    return stats

def _s2_reset_all_sorting():
    """Hard reset of Sorting module only (keeps other modules intact)."""
    conn = get_conn()
    c = conn.cursor()
    # New (s2_*) tables (some deployments may not have all of them yet)
    s2_tables = [
        "s2_page_assign",
        "s2_pack_ship",
        "s2_labels",
        "s2_items",
        "s2_sales",
        "s2_files",
        "s2_manifests",
    ]
    for t in s2_tables:
        try:
            c.execute(f"DELETE FROM {t};")
        except Exception:
            # table may not exist in older DBs
            pass
    conn.commit()
    conn.close()


def _s2_get_pages(mid:int):
    conn=get_conn()
    c=conn.cursor()
    c.execute("SELECT DISTINCT page_no FROM s2_sales WHERE manifest_id=? ORDER BY page_no;", (mid,))
    pages=[int(r[0]) for r in c.fetchall()]
    conn.close()
    return pages

def _s2_auto_assign_pages(mid:int, num_mesas:int=10):
    pages=_s2_get_pages(mid)
    if not pages:
        return 0
    conn=get_conn()
    c=conn.cursor()
    for i,p in enumerate(pages):
        mesa = (i % num_mesas) + 1
        c.execute("""INSERT INTO s2_page_assign(manifest_id, page_no, mesa)
                     VALUES(?,?,?)
                     ON CONFLICT(manifest_id, page_no) DO UPDATE SET mesa=excluded.mesa;""", (mid, p, mesa))
    conn.commit()
    conn.close()
    return len(pages)

def _s2_next_mesa_block(mid: int, default_count: int = 3):
    assigns = _s2_get_assignments(mid)
    if not assigns:
        return 1, int(default_count)
    mesas = sorted({int(m) for _, m in assigns if m is not None})
    mesas_count = int(len(mesas) or default_count)
    next_start = int(max(mesas) + 1) if mesas else 1
    return next_start, mesas_count


def _s2_auto_assign_specific_pages(mid: int, pages: list[int], start_mesa: int = 1, mesas_count: int = 3):
    pages = [int(p) for p in pages or []]
    if not pages:
        return 0
    mesas_count = max(1, int(mesas_count or 1))
    start_mesa = max(1, int(start_mesa or 1))
    conn = get_conn()
    c = conn.cursor()
    for i, p in enumerate(sorted(set(pages))):
        mesa = start_mesa + (i % mesas_count)
        c.execute("""INSERT INTO s2_page_assign(manifest_id, page_no, mesa)
                     VALUES(?,?,?)
                     ON CONFLICT(manifest_id, page_no) DO UPDATE SET mesa=excluded.mesa;""", (mid, p, mesa))
    conn.commit()
    conn.close()
    return len(set(pages))


def _s2_build_assignment_preview(pages: list[int], start_mesa: int = 1, mesas_count: int = 3):
    pages = sorted({int(p) for p in (pages or [])})
    mesas_count = max(1, int(mesas_count or 1))
    start_mesa = max(1, int(start_mesa or 1))
    preview = []
    for i, p in enumerate(pages):
        preview.append({"Página": int(p), "Mesa": int(start_mesa + (i % mesas_count))})
    return preview


def _s2_build_default_page_assignment(pages: list[int], exclude_mid: int | None = None):
    pages = sorted({int(p) for p in (pages or [])})
    locked = set(_s2_get_locked_mesas(exclude_mid=exclude_mid))
    used = set()
    current = 1
    mapping = {}
    for p in pages:
        while current in locked or current in used:
            current += 1
        mapping[int(p)] = int(current)
        used.add(int(current))
        current += 1
    return mapping


def _s2_render_assignment_editor(pages: list[int], widget_prefix: str, exclude_mid: int | None = None):
    pages = sorted({int(p) for p in (pages or [])})
    locked = set(_s2_get_locked_mesas(exclude_mid=exclude_mid))
    defaults = _s2_build_default_page_assignment(pages, exclude_mid=exclude_mid)

    assignments = {}
    warnings = []
    if not pages:
        return assignments, warnings, locked

    st.markdown("**Asignación manual Página → Mesa**")
    st.caption("Define exactamente qué página irá a qué mesa. Las mesas bloqueadas por trabajo activo no se pueden reutilizar.")

    seen_mesas = {}
    for p in pages:
        key = f"{widget_prefix}_page_{int(p)}"
        default_mesa = int(st.session_state.get(key, defaults.get(int(p), 1)))
        mesa = st.number_input(
            f"Página {int(p)} → Mesa",
            min_value=1,
            max_value=200,
            value=default_mesa,
            step=1,
            key=key,
        )
        mesa = int(mesa)
        assignments[int(p)] = mesa

        if mesa in locked:
            warnings.append(f"La mesa {mesa} está bloqueada por un lote activo.")
        if mesa in seen_mesas:
            warnings.append(f"La mesa {mesa} está repetida en las páginas {seen_mesas[mesa]} y {int(p)}.")
        else:
            seen_mesas[mesa] = int(p)

    return assignments, warnings, locked


def _s2_apply_page_assignments(mid: int, page_to_mesa: dict[int, int]):
    page_to_mesa = {int(p): int(m) for p, m in (page_to_mesa or {}).items()}
    if not page_to_mesa:
        return 0
    conn = get_conn()
    c = conn.cursor()
    for p, mesa in sorted(page_to_mesa.items()):
        c.execute("""INSERT INTO s2_page_assign(manifest_id, page_no, mesa)
                     VALUES(?,?,?)
                     ON CONFLICT(manifest_id, page_no) DO UPDATE SET mesa=excluded.mesa;""", (int(mid), int(p), int(mesa)))
    conn.commit()
    conn.close()
    return len(page_to_mesa)


def _s2_preview_batch_pages(pdfs):
    preview_pages = []
    running_offset = 0
    for pdf in (pdfs or []):
        try:
            parsed = _s2_parse_control_pdf(pdf.getvalue())
            pages_local = sorted({int(r.get("page_no") or 1) for r in parsed})
        except Exception:
            pages_local = []
        for p in pages_local:
            preview_pages.append(int(p) + int(running_offset))
        if pages_local:
            running_offset += max(pages_local)
    return sorted({int(p) for p in preview_pages})


def _s2_close_mesa(mid: int, mesa: int):
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    pending = int(c.execute("""SELECT COUNT(*)
                               FROM s2_sales
                               WHERE manifest_id=? AND mesa=? AND status!='DONE';""", (int(mid), int(mesa))).fetchone()[0] or 0)
    if pending > 0:
        conn.close()
        return False, f"La mesa {int(mesa)} todavía tiene {pending} venta(s) pendiente(s)."

    c.execute("""INSERT INTO s2_mesa_status(manifest_id, mesa, status, closed_at)
                 VALUES(?,?, 'CLOSED', ?)
                 ON CONFLICT(manifest_id, mesa) DO UPDATE SET
                    status='CLOSED',
                    closed_at=excluded.closed_at;""", (int(mid), int(mesa), _s2_now_iso()))

    open_rows = c.execute("""SELECT DISTINCT p.mesa
                             FROM s2_page_assign p
                             LEFT JOIN s2_mesa_status ms ON ms.manifest_id = p.manifest_id AND ms.mesa = p.mesa
                             WHERE p.manifest_id=? AND COALESCE(ms.status, 'OPEN')='OPEN';""", (int(mid),)).fetchall()
    if not open_rows:
        c.execute("UPDATE s2_manifests SET status='DONE' WHERE id=?;", (int(mid),))

    conn.commit()
    conn.close()
    return True, None


def _s2_is_mesa_closed(mid: int, mesa: int) -> bool:
    _s2_create_tables()
    conn = get_conn()
    c = conn.cursor()
    row = c.execute("""SELECT status
                       FROM s2_mesa_status
                       WHERE manifest_id=? AND mesa=?;""", (int(mid), int(mesa))).fetchone()
    conn.close()
    return bool(row and str(row[0]).upper() == 'CLOSED')


def _s2_append_labels(mid: int, labels_name: str, labels_bytes: bytes):
    pack_to_ship, sale_to_ship, shipment_ids = _s2_parse_labels_txt(labels_bytes)
    try:
        txt = labels_bytes.decode("utf-8", errors="ignore")
    except Exception:
        txt = str(labels_bytes)

    conn = get_conn()
    c = conn.cursor()

    prev = c.execute("SELECT labels_name FROM s2_files WHERE manifest_id=?;", (mid,)).fetchone()
    prev_name = str(prev[0] or "").strip() if prev else ""
    merged_name = labels_name if not prev_name else f"{prev_name} + {labels_name}"

    c.execute("""INSERT INTO s2_files(manifest_id, labels_txt, labels_name, updated_at)
                 VALUES(?, ?, ?, ?)
                 ON CONFLICT(manifest_id) DO UPDATE SET
                    labels_name=excluded.labels_name,
                    updated_at=excluded.updated_at;""", (mid, labels_bytes, merged_name, _s2_now_iso()))

    for sid in shipment_ids:
        c.execute("INSERT OR IGNORE INTO s2_labels(manifest_id, shipment_id, raw) VALUES(?,?,NULL);", (mid, str(sid)))

    if pack_to_ship:
        for pack_id, ship_id in pack_to_ship.items():
            c.execute("INSERT OR REPLACE INTO s2_pack_ship(manifest_id, pack_id, shipment_id) VALUES(?,?,?);", (mid, str(pack_id), str(ship_id)))
        try:
            c.execute("""UPDATE s2_sales
                           SET shipment_id = (
                               SELECT ps.shipment_id FROM s2_pack_ship ps
                               WHERE ps.manifest_id=s2_sales.manifest_id AND ps.pack_id=s2_sales.pack_id
                           )
                           WHERE manifest_id=? AND (shipment_id IS NULL OR shipment_id='') AND pack_id IS NOT NULL AND pack_id!='';""", (mid,))
        except Exception:
            pass

    if sale_to_ship:
        try:
            for sale_id, ship_id in sale_to_ship.items():
                c.execute("""UPDATE s2_sales
                             SET shipment_id=?
                             WHERE manifest_id=? AND sale_id=? AND (shipment_id IS NULL OR shipment_id='');""",
                          (str(ship_id), mid, str(sale_id)))
        except Exception:
            pass

    import re
    blocks = re.split(r"\^XA", txt)
    for b in blocks:
        if not b.strip():
            continue
        raw_block = "^XA" + b

        ship = None
        jm = re.search(r'"id"\s*:\s*"(\d{8,15})"', raw_block)
        if jm:
            ship = jm.group(1)
        if not ship:
            nums = re.findall(r"\d{10,15}", raw_block)
            if nums:
                nums_sorted = sorted(nums, key=lambda x: (0 if x.startswith("46") else 1, -len(x)))
                ship = nums_sorted[0]
        if not ship:
            continue

        c.execute("""UPDATE s2_labels SET raw=? WHERE manifest_id=? AND shipment_id=?;""", (raw_block, mid, str(ship)))
        info = _s2_parse_label_raw_info(raw_block)
        if not info:
            continue
        customer = _s2_clean_person_text(info.get("destinatario"), 70)
        destino_parts = []
        dom = _s2_clean_person_text(info.get("domicilio"), 120)
        city = _s2_clean_person_text(info.get("ciudad_destino"), 80)
        if dom:
            destino_parts.append(dom)
        if city:
            destino_parts.append(city)
        destino = " - ".join([p for p in destino_parts if p]) if destino_parts else None
        destino = _s2_clean_person_text(destino, 160) if destino else None
        comuna = _s2_clean_person_text(info.get("comuna"), 60)
        ciudad_dest = _s2_clean_person_text(info.get("ciudad_destino"), 80)
        fields, params = [], []
        if customer:
            fields.append("customer=?")
            params.append(customer)
        if destino:
            fields.append("destino=?")
            params.append(destino)
        if comuna:
            fields.append("comuna=?")
            params.append(comuna)
        if ciudad_dest:
            fields.append("ciudad_destino=?")
            params.append(ciudad_dest)
        if fields:
            params.extend([mid, str(ship)])
            c.execute(f"""UPDATE s2_sales
                             SET {', '.join(fields)}
                             WHERE manifest_id=? AND shipment_id=?;""", tuple(params))

    conn.commit()
    conn.close()
    return len(shipment_ids)


def _s2_get_assignments(mid:int):
    conn=get_conn()
    c=conn.cursor()
    c.execute("SELECT page_no, mesa FROM s2_page_assign WHERE manifest_id=? ORDER BY page_no;", (mid,))
    rows=[(int(r[0]), int(r[1])) for r in c.fetchall()]
    conn.close()
    return rows

def _s2_set_assignment(mid:int, page_no:int, mesa:int):
    conn=get_conn()
    c=conn.cursor()
    c.execute("""INSERT INTO s2_page_assign(manifest_id, page_no, mesa)
                 VALUES(?,?,?)
                 ON CONFLICT(manifest_id, page_no) DO UPDATE SET mesa=excluded.mesa;""", (mid, int(page_no), int(mesa)))
    conn.commit()
    conn.close()

def _s2_create_corridas(mid:int):
    # apply mesa from page assignments to sales y liberar a producción
    conn=get_conn()
    c=conn.cursor()
    c.execute("SELECT page_no, mesa FROM s2_page_assign WHERE manifest_id=?;", (mid,))
    page_to_mesa = {int(p): int(m) for p,m in c.fetchall()}

    mesas_assigned = sorted({int(m) for m in page_to_mesa.values() if m is not None})
    for mesa in mesas_assigned:
        c.execute("""INSERT INTO s2_mesa_status(manifest_id, mesa, status, closed_at)
                     VALUES(?,?, 'OPEN', NULL)
                     ON CONFLICT(manifest_id, mesa) DO UPDATE SET
                        status='OPEN',
                        closed_at=NULL;""", (int(mid), int(mesa)))

    # update sales
    c.execute("SELECT sale_id, page_no FROM s2_sales WHERE manifest_id=?;", (mid,))
    sales = c.fetchall()
    updated=0
    for sale_id, page_no in sales:
        mesa = page_to_mesa.get(int(page_no))
        if mesa is None:
            continue
        c.execute("""UPDATE s2_sales
                     SET mesa=?, status='PENDING', opened_at=NULL, closed_at=NULL
                     WHERE manifest_id=? AND sale_id=?;""", (mesa, mid, sale_id))
        updated += 1
    c.execute("UPDATE s2_manifests SET status='ACTIVE' WHERE id=?;", (int(mid),))
    conn.commit()
    conn.close()
    return updated

def _s2_next_pending_sale_in_sequence(mid:int, mesa:int):
    """Devuelve la próxima venta pendiente (secuencia obligatoria) para una mesa,
    ordenada por página y luego por sale_id (orden estable)."""
    conn = get_conn()
    c = conn.cursor()
    c.execute("""SELECT sale_id, shipment_id, pack_id, page_no
                 FROM s2_sales
                 WHERE manifest_id=? AND mesa=? AND status='PENDING'
                 ORDER BY page_no, row_no, sale_id
                 LIMIT 1;""", (mid, int(mesa)))
    row = c.fetchone()
    conn.close()
    return row  # (sale_id, shipment_id, pack_id, page_no) o None



def _s2_table_columns(table: str) -> set:
    conn = get_conn()
    try:
        return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table});").fetchall()}
    except Exception:
        return set()
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _s2_pick_col(cols: set, *names: str, default_sql: str = "NULL") -> str:
    """Devuelve una expresión SQL segura para columnas antiguas/nuevas."""
    for name in names:
        if name in cols:
            return '"' + name.replace('"', '""') + '"'
    return default_sql

def _s2_next_pending_item(mid:int, sale_id:str):
    """Devuelve el próximo producto pendiente de una venta sin asumir esquema fijo.

    Motivo: en Streamlit Cloud puede existir una DB antigua donde s2_items no trae
    exactamente sku/description/qty/picked/status. Esta consulta detecta columnas
    disponibles y usa equivalentes o valores por defecto, evitando OperationalError.
    """
    try:
        _s2_ensure_items_schema_runtime()
    except Exception:
        pass

    conn = get_conn()
    c = conn.cursor()
    try:
        cols = {str(r[1]) for r in c.execute("PRAGMA table_info(s2_items);").fetchall()}
        if not cols:
            return None

        col_mid = _s2_pick_col(cols, "manifest_id", "mid", default_sql="NULL")
        col_sale = _s2_pick_col(cols, "sale_id", "venta_id", "order_id", "ml_order_id", default_sql="NULL")
        col_sku = _s2_pick_col(cols, "sku", "sku_ml", "codigo_sku", default_sql="NULL")
        col_desc = _s2_pick_col(cols, "description", "descripcion", "title_ml", "title_tec", "title", "producto", default_sql="''")
        col_qty = _s2_pick_col(cols, "qty", "cantidad", "qty_total", "unidades", default_sql="0")
        col_picked = _s2_pick_col(cols, "picked", "qty_picked", "verificado", default_sql="0")
        col_status = _s2_pick_col(cols, "status", "estado", default_sql="'PENDING'")

        if col_mid == "NULL" or col_sale == "NULL" or col_sku == "NULL":
            return None

        sql = f"""
            SELECT
                CAST({col_sku} AS TEXT) AS sku,
                CAST({col_desc} AS TEXT) AS description,
                COALESCE(CAST({col_qty} AS INTEGER), 0) AS qty,
                COALESCE(CAST({col_picked} AS INTEGER), 0) AS picked,
                COALESCE(CAST({col_status} AS TEXT), 'PENDING') AS status
            FROM s2_items
            WHERE CAST({col_mid} AS INTEGER)=?
              AND CAST({col_sale} AS TEXT)=?
              AND COALESCE(CAST({col_sku} AS TEXT), '') <> ''
              AND COALESCE(CAST({col_status} AS TEXT), 'PENDING') NOT IN ('DONE','INCIDENCE')
            ORDER BY sku
            LIMIT 1;
        """
        return c.execute(sql, (int(mid), str(sale_id))).fetchone()
    except sqlite3.OperationalError:
        # Último seguro: no botar la app. La mesa queda sin ítem hasta recargar/manifiesto nuevo.
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _s2_sale_items(mid:int, sale_id:str):
    try:
        _s2_ensure_items_schema_runtime()
    except Exception:
        pass
    conn=get_conn()
    c=conn.cursor()
    try:
        cols = {str(r[1]) for r in c.execute("PRAGMA table_info(s2_items);").fetchall()}
        if not cols:
            return []
        col_mid = _s2_pick_col(cols, "manifest_id", "mid", default_sql="NULL")
        col_sale = _s2_pick_col(cols, "sale_id", "venta_id", "order_id", "ml_order_id", default_sql="NULL")
        col_sku = _s2_pick_col(cols, "sku", "sku_ml", "codigo_sku", default_sql="NULL")
        col_desc = _s2_pick_col(cols, "description", "descripcion", "title_ml", "title_tec", "title", "producto", default_sql="''")
        col_qty = _s2_pick_col(cols, "qty", "cantidad", "qty_total", "unidades", default_sql="0")
        col_picked = _s2_pick_col(cols, "picked", "qty_picked", "verificado", default_sql="0")
        col_status = _s2_pick_col(cols, "status", "estado", default_sql="'PENDING'")
        if col_mid == "NULL" or col_sale == "NULL" or col_sku == "NULL":
            return []
        sql = f"""
            SELECT CAST({col_sku} AS TEXT) AS sku,
                   CAST({col_desc} AS TEXT) AS description,
                   COALESCE(CAST({col_qty} AS INTEGER), 0) AS qty,
                   COALESCE(CAST({col_picked} AS INTEGER), 0) AS picked,
                   COALESCE(CAST({col_status} AS TEXT), 'PENDING') AS status
            FROM s2_items
            WHERE CAST({col_mid} AS INTEGER)=? AND CAST({col_sale} AS TEXT)=?
            ORDER BY sku;
        """
        return c.execute(sql, (int(mid), str(sale_id))).fetchall()
    except sqlite3.OperationalError:
        return []
    finally:
        conn.close()

def _s2_apply_pick(mid:int, sale_id:str, sku:str, add_qty:int):
    _s2_ensure_items_schema_runtime()
    conn=get_conn()
    c=conn.cursor()
    c.execute("""SELECT qty, picked FROM s2_items
                 WHERE manifest_id=? AND sale_id=? AND sku=?;""", (mid, sale_id, sku))
    row=c.fetchone()
    if not row:
        conn.close()
        return False, "SKU no pertenece a esta venta"
    qty, picked = int(row[0]), int(row[1])
    new_picked = min(qty, picked + int(add_qty))
    status = "DONE" if new_picked >= qty else "PENDING"
    c.execute("""UPDATE s2_items SET picked=?, status=? WHERE manifest_id=? AND sale_id=? AND sku=?;""", 
              (new_picked, status, mid, sale_id, sku))
    # if all done, allow close
    conn.commit()
    conn.close()
    return True, None


def _s2_mark_incidence(mid:int, sale_id:str, sku:str, note:str=""):
    _s2_ensure_items_schema_runtime()
    conn=get_conn()
    c=conn.cursor()
    c.execute("UPDATE s2_items SET status='INCIDENCE', confirm_mode='INCIDENCE', updated_at=? WHERE manifest_id=? AND sale_id=? AND sku=?;", (_s2_now_iso(), mid, sale_id, sku))
    conn.commit()
    conn.close()


def _s2_mark_shortage(mid:int, sale_id:str, sku:str, missing_qty:int, note:str=""):
    """Marca un producto como terminado con faltante parcial o total.

    Regla operativa Sorting/Camarero:
    - El operador escanea una sola vez para validar producto.
    - Luego cuenta físicamente y selecciona cuántas unidades faltan.
    - Si faltan menos que el total, deja picked = qty - faltante.
    - El estado queda INCIDENCE para cerrar el producto con evidencia de faltante.
    """
    _s2_ensure_items_schema_runtime()
    conn=get_conn()
    c=conn.cursor()
    c.execute("SELECT qty, picked FROM s2_items WHERE manifest_id=? AND sale_id=? AND sku=?;", (mid, sale_id, sku))
    row=c.fetchone()
    if not row:
        conn.close()
        return False, "SKU no pertenece a esta venta"
    qty=int(row[0] or 0)
    missing=max(1, min(int(missing_qty or 1), qty))
    verified=max(0, qty-missing)
    note_txt = (note or f"Faltante declarado por operador: faltan {missing} de {qty}").strip()
    c.execute("""UPDATE s2_items
                 SET picked=?, status='INCIDENCE', confirm_mode='SHORTAGE', updated_at=?
                 WHERE manifest_id=? AND sale_id=? AND sku=?;""",
              (verified, _s2_now_iso(), mid, sale_id, sku))
    # Si existe tabla de incidencias de sorting en futuras versiones, no dependemos de ella aquí.
    conn.commit()
    conn.close()
    return True, None

def _s2_force_done_no_ean(mid:int, sale_id:str, sku:str):
    _s2_ensure_items_schema_runtime()
    conn=get_conn()
    c=conn.cursor()
    c.execute("SELECT qty, picked FROM s2_items WHERE manifest_id=? AND sale_id=? AND sku=?;", (mid, sale_id, sku))
    row=c.fetchone()
    if not row:
        conn.close()
        return False
    qty=int(row[0] or 0)
    c.execute("UPDATE s2_items SET picked=?, status='DONE', confirm_mode='MANUAL_NO_EAN', updated_at=? WHERE manifest_id=? AND sale_id=? AND sku=?;", (qty, _s2_now_iso(), mid, sale_id, sku))
    conn.commit()
    conn.close()
    return True

def _s2_is_sale_done(mid:int, sale_id:str):
    conn=get_conn()
    c=conn.cursor()
    c.execute("""SELECT COUNT(1) FROM s2_items WHERE manifest_id=? AND sale_id=? AND status NOT IN ('DONE','INCIDENCE');""", (mid, sale_id))
    rem=int(c.fetchone()[0] or 0)
    conn.close()
    return rem==0

def _s2_close_sale(mid:int, sale_id:str):
    conn=get_conn()
    c=conn.cursor()
    c.execute("""UPDATE s2_sales SET status='DONE', closed_at=? WHERE manifest_id=? AND sale_id=?;""", (_s2_now_iso(), mid, sale_id))
    conn.commit()
    conn.close()


def page_sorting_upload(inv_map_sku, barcode_to_sku):
    _s2_create_tables()
    _s2_migrate_staged_to_active()
    st.title("Sorting - Carga y Corridas")

    open_manifests = _s2_list_open_manifests()
    locked_mesas_all = _s2_get_locked_mesas()

    if st.session_state.get("s2_upload_flash"):
        st.success(st.session_state.get("s2_upload_flash"))
        st.session_state["s2_upload_flash"] = ""

    if open_manifests:
        resumen = []
        for mf in open_manifests:
            progreso = f"{max(0, mf['sales_total'] - mf['sales_pending'])}/{mf['sales_total']}" if mf['sales_total'] else "0/0"
            resumen.append({
                "Lote": mf["lot_label"],
                "Mesas": mf["mesas_text"],
                "Ventas": mf["sales_total"],
                "Avance ventas": progreso,
                "Control": mf["control_name"] or "-",
                "Etiquetas": mf["labels_name"] or "-",
            })
        with st.expander("Lotes activos", expanded=True):
            st.dataframe(resumen, use_container_width=True, hide_index=True)
    else:
        st.info("No hay lotes activos todavía. Carga el primer Control + Etiquetas para comenzar.")

    if locked_mesas_all:
        st.caption(f"Mesas bloqueadas por lotes activos abiertos: {', '.join(map(str, locked_mesas_all))}")

    mode = st.radio(
        "Modo de carga",
        ["Uno (1 Control + 1 Etiquetas)", "Varios (lote: varios Controles + varias Etiquetas)"],
        horizontal=True,
        key="s2_upload_mode",
    )

    if mode.startswith("Uno"):
        col1, col2 = st.columns(2)
        with col1:
            pdf = st.file_uploader("Control (PDF)", type=["pdf"], key="s2_control_pdf")
        with col2:
            zpl = st.file_uploader("Etiquetas de envío (TXT/ZPL)", type=["txt", "zpl"], key="s2_labels_txt")

        st.caption("Al confirmar, la carga entra directo a producción, pero ahora tú eliges exactamente qué página va a cada mesa.")

        single_preview_pages = []
        single_assignments = {}
        single_warnings = []
        if pdf is not None:
            try:
                parsed_preview = _s2_parse_control_pdf(pdf.getvalue())
                single_preview_pages = sorted({int(r.get("page_no") or 1) for r in parsed_preview})
            except Exception:
                single_preview_pages = []

        if pdf is not None or zpl is not None:
            with st.container(border=True):
                st.markdown("**Resumen de la carga lista para confirmar**")
                st.write(f"**Control:** {getattr(pdf, 'name', '-') if pdf is not None else '-'}")
                st.write(f"**Etiquetas:** {getattr(zpl, 'name', '-') if zpl is not None else '-'}")

                if single_preview_pages:
                    st.write(f"**Páginas detectadas en el Control:** {len(single_preview_pages)}")
                    single_assignments, single_warnings, _ = _s2_render_assignment_editor(
                        single_preview_pages,
                        widget_prefix="s2_single_assign",
                    )
                    st.dataframe(
                        [{"Página": int(p), "Mesa": int(m)} for p, m in sorted(single_assignments.items())],
                        use_container_width=True,
                        hide_index=True,
                    )
                else:
                    st.info("No pude previsualizar las páginas del Control antes de confirmar.")

                if single_warnings:
                    for msg in single_warnings:
                        st.warning(msg)

        process_one = st.button(
            "Confirmar carga de Control + Etiquetas",
            type="primary",
            disabled=(pdf is None and zpl is None),
            key="s2_process_single_upload",
        )

        if process_one:
            if pdf is None:
                st.error("Debes subir el Control (PDF) antes de confirmar la carga.")
            elif zpl is None:
                st.error("Debes subir también las Etiquetas (TXT/ZPL) antes de confirmar la carga.")
            elif not single_preview_pages:
                st.error("No pude detectar páginas del Control para asignarlas manualmente.")
            elif single_warnings:
                st.error("Corrige la asignación Página → Mesa antes de confirmar.")
            else:
                pdf_name = getattr(pdf, "name", "control.pdf")
                pdf_bytes = pdf.getvalue()
                zpl_name = getattr(zpl, "name", "etiquetas.txt")
                zpl_bytes = zpl.getvalue()

                target_mid = _s2_find_empty_active_manifest() or _s2_create_new_manifest('ACTIVE')
                n_sales = _s2_upsert_control(target_mid, pdf_name, pdf_bytes)
                _s2_apply_page_assignments(target_mid, single_assignments)
                n_labels = _s2_upsert_labels(target_mid, zpl_name, zpl_bytes)
                created = _s2_create_corridas(target_mid)

                lot_label = _s2_lot_label(target_mid)
                st.session_state["sorting_manifest_id"] = target_mid
                st.session_state["s2_upload_flash"] = f"{lot_label} cargado correctamente: {n_sales} ventas, {n_labels} etiquetas y {created} corridas activas."

                for k in ("s2_control_pdf", "s2_labels_txt"):
                    if k in st.session_state:
                        del st.session_state[k]
                st.rerun()

    else:
        st.info("📦 Lote: se crea un lote nuevo, se cargan todos los Controles y Etiquetas y tú defines manualmente la página que irá a cada mesa.")
        col1, col2 = st.columns(2)
        with col1:
            pdfs = st.file_uploader(
                "Controles (PDF) — puedes subir varios",
                type=["pdf"],
                accept_multiple_files=True,
                key="s2_control_pdfs",
            )
        with col2:
            zpls = st.file_uploader(
                "Etiquetas (TXT/ZPL) — puedes subir varios",
                type=["txt", "zpl"],
                accept_multiple_files=True,
                key="s2_labels_txts",
            )

        batch_preview_pages = _s2_preview_batch_pages(pdfs)
        batch_assignments = {}
        batch_warnings = []

        if pdfs or zpls:
            with st.container(border=True):
                st.markdown("**Resumen del lote listo para confirmar**")
                st.write(f"**Controles:** {', '.join(getattr(x, 'name', '-') for x in (pdfs or [])) or '-'}")
                st.write(f"**Etiquetas:** {', '.join(getattr(x, 'name', '-') for x in (zpls or [])) or '-'}")
                if batch_preview_pages:
                    st.write(f"**Páginas detectadas en el lote:** {len(batch_preview_pages)}")
                    batch_assignments, batch_warnings, _ = _s2_render_assignment_editor(
                        batch_preview_pages,
                        widget_prefix="s2_batch_assign",
                    )
                    st.dataframe(
                        [{"Página": int(p), "Mesa": int(m)} for p, m in sorted(batch_assignments.items())],
                        use_container_width=True,
                        hide_index=True,
                    )
                else:
                    st.info("Sube los Controles para poder definir la asignación manual de páginas.")
                if batch_warnings:
                    for msg in batch_warnings:
                        st.warning(msg)

        do_batch = st.button(
            "Procesar lote en una sola tanda",
            type="primary",
            disabled=(not pdfs and not zpls),
            key="s2_do_batch",
        )

        if do_batch:
            if not pdfs:
                st.error("Debes subir al menos un Control (PDF).")
            elif not zpls:
                st.error("Debes subir al menos un archivo de Etiquetas (TXT/ZPL).")
            elif not batch_preview_pages:
                st.error("No pude detectar páginas en los Controles del lote.")
            elif batch_warnings:
                st.error("Corrige la asignación Página → Mesa antes de procesar el lote.")
            else:
                target_mid = _s2_find_empty_active_manifest() or _s2_create_new_manifest('ACTIVE')
                total_sales = 0
                offset = 0
                control_names = []
                for i, pdf in enumerate(pdfs):
                    name = getattr(pdf, "name", f"control_{i+1}.pdf")
                    control_names.append(name)
                    if i == 0:
                        total_sales += int(_s2_upsert_control(target_mid, name, pdf.getvalue()) or 0)
                    else:
                        offset = _s2_get_max_page(target_mid)
                        total_sales += int(_s2_append_control(target_mid, name, pdf.getvalue(), page_offset=offset) or 0)

                _s2_apply_page_assignments(target_mid, batch_assignments)

                total_labels = 0
                label_names = []
                for i, z in enumerate(zpls):
                    name = getattr(z, "name", f"etiquetas_{i+1}.txt")
                    label_names.append(name)
                    if i == 0:
                        total_labels += int(_s2_upsert_labels(target_mid, name, z.getvalue()) or 0)
                    else:
                        total_labels += int(_s2_append_labels(target_mid, name, z.getvalue()) or 0)

                try:
                    conn = get_conn()
                    c = conn.cursor()
                    row = c.execute("SELECT control_pdf, labels_txt FROM s2_files WHERE manifest_id=?;", (target_mid,)).fetchone()
                    c.execute(
                        """INSERT INTO s2_files(manifest_id, control_pdf, labels_txt, control_name, labels_name, updated_at)
                             VALUES(?, ?, ?, ?, ?, ?)
                             ON CONFLICT(manifest_id) DO UPDATE SET
                                 control_name=excluded.control_name,
                                 labels_name=excluded.labels_name,
                                 updated_at=excluded.updated_at;""",
                        (target_mid, row[0] if row else None, row[1] if row else None, " + ".join(control_names), " + ".join(label_names), _s2_now_iso())
                    )
                    conn.commit()
                    conn.close()
                except Exception:
                    pass

                created = _s2_create_corridas(target_mid)
                lot_label = _s2_lot_label(target_mid)
                st.session_state["s2_upload_flash"] = f"{lot_label} cargado correctamente: {total_sales} ventas, {total_labels} etiquetas y {created} corridas activas."
                for k in ("s2_control_pdfs", "s2_labels_txts"):
                    if k in st.session_state:
                        del st.session_state[k]
                st.rerun()

    st.subheader("Resumen de conciliación")
    if open_manifests:
        opts = {mf['lot_label']: int(mf['id']) for mf in open_manifests}
        view_label = st.selectbox("Ver conciliación de lote", options=list(opts.keys()), key="s2_summary_lot_view")
        view_mid = opts[view_label]
        stats = _s2_get_stats(view_mid)
        with st.expander("Ver detalle de conciliación", expanded=False):
            st.write(
                {
                    "Lote": view_label,
                    "Ventas con Pack ID": stats["ventas_with_pack"],
                    "Packs distintos (Control)": stats["distinct_packs"],
                    "Ventas con Envío (Control)": stats["ventas_with_ship"],
                    "Etiquetas con Pack ID": stats["labels_with_pack"],
                    "Etiquetas con Venta": stats["labels_with_sale"],
                    "Ventas matcheadas por Pack": stats["matched_by_pack"],
                    "Ventas sin Envío asignado": stats["missing_ship"],
                }
            )

        st.subheader("Asignación Página → Mesa")
        assigns = _s2_get_assignments(view_mid)
        if assigns:
            st.dataframe(
                [{"Página": int(p), "Mesa": int(m)} for p, m in assigns],
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.info("Este lote todavía no tiene páginas asignadas.")


def page_sorting_camarero(inv_map_sku, barcode_to_sku):
    """Camarero compacto: scanner primero, producto actual segundo, detalles abajo.
    BUILD: COMPACTO_227_MINIATURA_SIN_BOTON_LISTAS_RECOGIDAS
    """
    _s2_create_tables()
    _s2_ensure_items_schema_runtime()

    st.markdown("""
    <style>
    /* Compactación específica para Camarero/PDA */
    .block-container {padding-top: 0.6rem !important; padding-bottom: 0.6rem !important;}
    div[data-testid="stVerticalBlock"] > div {gap: 0.35rem;}
    div[data-testid="stHorizontalBlock"] {gap: 0.55rem;}
    .stTextInput input {height: 2.35rem !important; font-size: 0.95rem !important;}
    .stNumberInput input {height: 2.35rem !important;}
    button[kind="secondary"], .stButton button {min-height: 2.15rem !important; padding-top: 0.25rem !important; padding-bottom: 0.25rem !important;}
    h1, h2, h3 {margin-top: 0.2rem !important; margin-bottom: 0.25rem !important;}
    </style>
    """, unsafe_allow_html=True)
    st.markdown("### Camarero")

    # Selector de mesa compacto arriba
    _mesa_spacer, _mesa_col = st.columns([5, 1])
    with _mesa_col:
        mesa = st.number_input("Mesa", min_value=1, max_value=50, value=int(st.session_state.get("s2_mesa", 1)), key="s2_mesa")
    st.session_state["s2_mesa_int"] = int(mesa)

    # Estado independiente por mesa: permite varios camareros/mesas en paralelo
    mesa_key = int(mesa)
    sale_key = f"s2_sale_open_mesa_{mesa_key}"
    manifest_key = f"s2_sale_open_manifest_id_mesa_{mesa_key}"
    pending_sku_key = f"s2_pending_sku_mesa_{mesa_key}"
    pending_qty_key = f"s2_pending_qty_mesa_{mesa_key}"
    pending_title_key = f"s2_pending_title_mesa_{mesa_key}"
    sale_mesa_key = f"s2_sale_open_mesa_state_{mesa_key}"

    st.session_state.setdefault(sale_key, None)
    st.session_state.setdefault(manifest_key, None)
    st.session_state.setdefault(pending_sku_key, None)
    st.session_state.setdefault(pending_qty_key, 0)
    st.session_state.setdefault(pending_title_key, "")

    # Detectar manifiesto activo de la mesa
    if st.session_state.get(sale_key) is not None and st.session_state.get(manifest_key):
        mid = int(st.session_state.get(manifest_key))
    else:
        mid = _s2_find_manifest_by_mesa(int(mesa))
        if not mid:
            st.warning(f"La mesa {int(mesa)} no está asignada a ningún manifiesto abierto.")
            return
    st.session_state["sorting_manifest_id"] = mid

    if _s2_is_mesa_closed(mid, int(mesa)):
        st.success(f"La mesa {int(mesa)} ya fue cerrada en camarero.")
        return

    sale_id = st.session_state.get(sale_key)

    # =========================
    # 1) SCANNER SIEMPRE PRIMERO
    # =========================
    st.markdown("**Escanear etiqueta / producto**")

    if sale_id is None:
        if st.session_state.get("s2_clear_label_scan"):
            st.session_state["s2_label_scan_widget"] = ""
            st.session_state["s2_clear_label_scan"] = False

        scan = st.text_input(
            "Escanea etiqueta del envío",
            key="s2_label_scan_widget",
            placeholder="Escanea QR Flex o barra Colecta",
            label_visibility="collapsed",
        )
        autofocus_input("Escanea etiqueta del envío")

        if scan:
            sid = _s2_extract_shipment_id(scan)
            if not sid:
                st.error("No pude leer el ID de envío desde el escaneo.")
                sfx_emit("ERR")
            else:
                nxt = _s2_next_pending_sale_in_sequence(mid, int(mesa))
                if not nxt:
                    st.success("No hay más ventas pendientes en esta mesa.")
                    close_cols = st.columns([1, 1, 4])
                    if close_cols[0].button("🔒 Cerrar mesa", key=f"s2_close_mesa_btn_{mid}_{int(mesa)}", use_container_width=True):
                        ok_close, err_close = _s2_close_mesa(mid, int(mesa))
                        if ok_close:
                            sfx_emit("OK")
                            st.session_state["s2_clear_label_scan"] = True
                            st.rerun()
                        else:
                            st.error(err_close or "No se pudo cerrar la mesa.")
                            sfx_emit("ERR")
                    if close_cols[1].button("↻ Refrescar", key=f"s2_refresh_mesa_btn_{mid}_{int(mesa)}", use_container_width=True):
                        st.session_state["s2_clear_label_scan"] = True
                        st.rerun()
                else:
                    expected_sale_id, expected_ship, expected_pack, expected_page = nxt
                    sale_to_open = None
                    if sid and expected_ship and str(sid) == str(expected_ship):
                        sale_to_open = expected_sale_id
                    elif sid and expected_pack and str(sid) == str(expected_pack):
                        sale_to_open = expected_sale_id

                    if sale_to_open:
                        st.session_state[sale_key] = sale_to_open
                        st.session_state[manifest_key] = mid
                        st.session_state[sale_mesa_key] = int(mesa)
                        st.session_state["s2_clear_label_scan"] = True
                        sfx_emit("OK")
                        st.rerun()
                    else:
                        # Buscar ubicación real de la etiqueta en cualquier lote abierto o histórico.
                        conn = get_conn()
                        c = conn.cursor()
                        rows = c.execute("""
                            SELECT
                                s.manifest_id,
                                ('Lote ' || s.manifest_id) AS lote,
                                s.mesa,
                                s.page_no,
                                s.sale_id,
                                s.shipment_id,
                                s.pack_id,
                                s.status
                            FROM s2_sales s
                            WHERE s.shipment_id=? OR s.pack_id=?
                            ORDER BY s.manifest_id DESC, s.page_no, s.sale_id
                            LIMIT 10;
                        """, (sid, sid)).fetchall()
                        conn.close()

                        exp_id = str(expected_ship or expected_pack or "")
                        if rows:
                            msg = ["Etiqueta detectada, pero no corresponde a la próxima lectura obligatoria."]
                            for r in rows:
                                _mid, lote, mesa_real, page_real, sale_real, ship_real, pack_real, status_real = r
                                msg.append(
                                    f"- Pertenece a **{lote}**, **Mesa {mesa_real}**, **Página {page_real}**, "
                                    f"Venta `{sale_real}`, Envío `{ship_real or pack_real}`, Estado `{status_real}`."
                                )
                            msg.append(f"\nPróxima etiqueta esperada para Mesa {int(mesa)}: `{exp_id}` · Página {expected_page}.")
                            st.error("\n".join(msg))
                        else:
                            st.error(f"No encontré esta etiqueta en los manifiestos. Próxima esperada para Mesa {int(mesa)}: `{exp_id}` · Página {expected_page}.")
                        sfx_emit("ERR")

    
    else:
        # Limpieza segura del campo de producto
        if st.session_state.get("s2_clear_prod_scan"):
            st.session_state["s2_prod_scan_widget"] = ""
            st.session_state["s2_clear_prod_scan"] = False

        pending_sku = st.session_state.get(pending_sku_key)
        sku_scan = st.text_input(
            "Escanea producto",
            key="s2_prod_scan_widget",
            placeholder="Escanea EAN / SKU del producto",
            disabled=bool(pending_sku),
            label_visibility="collapsed",
        )
        autofocus_input("Escanea producto")

        sku_scan = st.session_state.get("s2_prod_scan_widget", "").strip()
        if sku_scan and not pending_sku:
            sku = resolve_scan_to_sku(sku_scan, barcode_to_sku)

            row = None
            for _sku, _desc, _qty, _picked, _status in _s2_sale_items(mid, sale_id):
                if str(_sku) == str(sku):
                    row = (_qty, _picked, _desc)
                    break

            if not row:
                st.error("SKU/EAN no pertenece a esta venta.")
                sfx_emit("ERR")
            else:
                qty_req, picked_now, desc_ml = int(row[0]), int(row[1]), row[2]
                remaining = max(0, qty_req - picked_now)

                title_show = ""
                if isinstance(inv_map_sku, dict):
                    k = str(sku).strip()
                    title_show = inv_map_sku.get(k) or inv_map_sku.get(normalize_sku(k)) or ""
                title_show = title_show or (desc_ml or "") or str(sku)

                if remaining <= 0:
                    st.info(f"✅ Ya está completo: {title_show}")
                    st.session_state["s2_clear_prod_scan"] = True
                    sfx_emit("ERR")
                    st.rerun()
                else:
                    sfx_emit("OK")
                    st.session_state[pending_sku_key] = str(sku)
                    st.session_state[pending_qty_key] = int(remaining)
                    st.session_state[pending_title_key] = str(title_show)
                    st.session_state["s2_clear_prod_scan"] = True
                    st.rerun()

    # =========================
    # DATOS COMUNES DE VENTA / LISTAS
    # =========================
    if sale_id is None:
        # Sin venta abierta: mostrar mesa abajo, no arriba
        with st.expander(f"🏷️ Etiquetas asignadas a Mesa {int(mesa)}", expanded=False):
            conn = get_conn()
            c = conn.cursor()
            rows = c.execute("""
                SELECT page_no, row_no, sale_id, shipment_id, customer, status
                FROM s2_sales
                WHERE manifest_id=? AND mesa=?
                ORDER BY page_no, row_no, sale_id;
            """, (mid, int(mesa))).fetchall()
            conn.close()
            if rows:
                df = pd.DataFrame(rows, columns=["Página", "Orden", "Venta", "Etiqueta/Envío", "Cliente", "Estado"])
                st.dataframe(df, use_container_width=True, hide_index=True)
            else:
                st.info("No hay etiquetas asignadas a esta mesa.")
        st.caption(f"Lote detectado para esta mesa: {_s2_lot_label(mid)}")
        return

    # Venta abierta
    conn = get_conn()
    c = conn.cursor()
    sale_row = c.execute("""
        SELECT shipment_id, pack_id, customer, destino, comuna, ciudad_destino, page_no, mesa, status
        FROM s2_sales
        WHERE manifest_id=? AND sale_id=?;
    """, (mid, sale_id)).fetchone()
    conn.close()

    shipment_id = sale_row[0] if sale_row else ""
    pack_id = sale_row[1] if sale_row else ""
    customer = sale_row[2] if sale_row else ""
    destino_db = sale_row[3] if sale_row else ""
    comuna_db = sale_row[4] if sale_row else ""
    ciudad_dest_db = sale_row[5] if sale_row else ""
    page_no = sale_row[6] if sale_row else ""
    mesa_db = sale_row[7] if sale_row else ""

    raw_label = _s2_get_label_raw(mid, shipment_id) if shipment_id else ""
    info = _s2_parse_label_raw_info(raw_label)


    items = _s2_sale_items(mid, sale_id)
    total_items = len(items)
    done_items = sum(1 for _sku, _d, _q, _p, stx in items if stx in ("DONE", "INCIDENCE"))

    next_item = _s2_next_pending_item(mid, sale_id)

    # =========================
    # 2) PRODUCTO ACTUAL SEGUNDO
    # =========================
    st.markdown("**Producto actual**")

    pending_sku = st.session_state.get(pending_sku_key)
    if pending_sku:
        pending_qty = int(st.session_state.get(pending_qty_key, 0) or 0)
        pending_title = st.session_state.get(pending_title_key, "") or pending_sku

        # Miniatura visible también durante el conteo validado.
        try:
            pending_pics, _pending_pub_link = get_picture_urls_for_sku(str(pending_sku))
        except Exception:
            pending_pics, _pending_pub_link = [], ""

        validated_card = st.container(border=True)
        with validated_card:
            # En PDA evitamos columnas: primero información y acciones; miniatura pequeña abajo.
            st.markdown(
                f"""
                <div style="border:2px solid #22c55e; background:#ecfdf5; border-radius:12px; padding:8px 10px; margin:0 0 6px 0;">
                  <div style="font-size:11px; font-weight:800; color:#166534; letter-spacing:.04em;">VALIDADO · CONTAR</div>
                  <div style="font-size:17px; font-weight:900; margin-top:2px; color:#111827; line-height:1.12;">{html.escape(str(pending_title))}</div>
                  <div style="display:flex; align-items:flex-end; gap:8px; margin-top:2px;">
                    <div style="font-size:12px; color:#374151; font-weight:800; padding-bottom:5px;">DEBEN HABER</div>
                    <div style="font-size:46px; line-height:.9; font-weight:900; color:#0f172a;">{pending_qty}</div>
                    <div style="font-size:12px; color:#374151; font-weight:800; padding-bottom:6px;">UNIDAD(ES)</div>
                  </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

            cA, cB = st.columns([2, 1])
            with cA:
                if st.button(f"✅ COMPLETO · están las {pending_qty}", key=f"s2_verify_{sale_id}_{pending_sku}", use_container_width=True):
                    ok, msg = _s2_apply_pick(mid, sale_id, str(pending_sku), int(pending_qty))
                    if not ok:
                        st.error(msg or "No se pudo aplicar.")
                        sfx_emit("ERR")
                    else:
                        sfx_emit("OK")
                        st.session_state[pending_sku_key] = None
                        st.session_state[pending_qty_key] = 0
                        st.session_state[pending_title_key] = ""
                        st.session_state.pop("s2_show_shortage_form", None)
                        st.rerun()
            with cB:
                if st.button("⚠️ FALTANTE", key=f"s2_short_open_{sale_id}_{pending_sku}", use_container_width=True):
                    st.session_state["s2_show_shortage_form"] = f"{sale_id}|{pending_sku}"

            if st.session_state.get("s2_show_shortage_form") == f"{sale_id}|{pending_sku}":
                st.warning("Indica cuántas unidades faltan físicamente.")
                miss_val = st.number_input(
                    "Unidades faltantes",
                    min_value=1,
                    max_value=max(1, int(pending_qty)),
                    value=1,
                    step=1,
                    key=f"s2_missing_qty_{sale_id}_{pending_sku}",
                )
                f1, f2 = st.columns([1, 1])
                with f1:
                    if st.button("✅ Registrar faltante", key=f"s2_short_confirm_{sale_id}_{pending_sku}", use_container_width=True):
                        ok, msg = _s2_mark_shortage(mid, sale_id, str(pending_sku), int(miss_val))
                        if not ok:
                            st.error(msg or "No se pudo registrar faltante.")
                            sfx_emit("ERR")
                        else:
                            sfx_emit("ERR")
                            st.session_state[pending_sku_key] = None
                            st.session_state[pending_qty_key] = 0
                            st.session_state[pending_title_key] = ""
                            st.session_state.pop("s2_show_shortage_form", None)
                            st.rerun()
                with f2:
                    if st.button("Cancelar faltante", key=f"s2_short_cancel_{sale_id}_{pending_sku}", use_container_width=True):
                        st.session_state.pop("s2_show_shortage_form", None)
                        st.rerun()

            if pending_pics:
                st.image(pending_pics[0], width=55)
            else:
                st.caption("Sin imagen")

    if (not pending_sku) and next_item:
        sku, desc, qty, picked, status = next_item
        title = ""
        if isinstance(inv_map_sku, dict):
            k = str(sku).strip()
            title = inv_map_sku.get(k) or inv_map_sku.get(normalize_sku(k)) or ""
        title = title or desc or str(sku)
        faltan = max(0, int(qty) - int(picked))

        card = st.container(border=True)
        with card:
            # En PDA las columnas se apilan; por eso el título va primero y la imagen queda pequeña abajo.
            st.markdown(f"### {title}")
            st.caption(f"SKU: {sku}")

            # Acciones arriba para no obligar a bajar con el lector.
            b1, b2 = st.columns(2)
            if b1.button("⚠️ FALTANTE", key=f"s2_short_current_open_{sale_id}_{sku}", use_container_width=True):
                st.session_state["s2_show_shortage_form"] = f"{sale_id}|{sku}"
            if b2.button("📋 Confirmar sin EAN", key=f"s2_noean_current_{sale_id}_{sku}", use_container_width=True):
                _s2_force_done_no_ean(mid, sale_id, str(sku))
                st.session_state.pop("s2_show_shortage_form", None)
                st.rerun()

            if st.session_state.get("s2_show_shortage_form") == f"{sale_id}|{sku}":
                st.warning("Indica cuántas unidades faltan físicamente.")
                miss_val_current = st.number_input(
                    "Unidades faltantes",
                    min_value=1,
                    max_value=max(1, int(faltan or 1)),
                    value=1,
                    step=1,
                    key=f"s2_missing_qty_current_{sale_id}_{sku}",
                )
                f1, f2 = st.columns([1, 1])
                with f1:
                    if st.button("✅ Registrar faltante", key=f"s2_short_current_confirm_{sale_id}_{sku}", use_container_width=True):
                        ok, msg = _s2_mark_shortage(mid, sale_id, str(sku), int(miss_val_current))
                        if not ok:
                            st.error(msg or "No se pudo registrar faltante.")
                            sfx_emit("ERR")
                        else:
                            sfx_emit("ERR")
                            st.session_state.pop("s2_show_shortage_form", None)
                            st.rerun()
                with f2:
                        if st.button("Cancelar faltante", key=f"s2_short_current_cancel_{sale_id}_{sku}", use_container_width=True):
                            st.session_state.pop("s2_show_shortage_form", None)
                            st.rerun()

            st.markdown(
                f"""
                <div style="border:1px solid #e5e7eb; background:#f8fafc; border-radius:10px; padding:7px 9px; margin:6px 0 6px 0;">
                  <div style="font-size:12px; font-weight:900; color:#374151; letter-spacing:.02em;">FALTAN</div>
                  <div style="font-size:38px; line-height:.9; font-weight:950; color:#111827; margin-top:1px;">{faltan}</div>
                  <div style="font-size:12px; font-weight:700; color:#6b7280; margin-top:3px;">{int(picked)} / {int(qty)} verificadas</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

            try:
                pics, _pub_link = get_picture_urls_for_sku(str(sku))
            except Exception:
                pics, _pub_link = [], ""
            if pics:
                st.image(pics[0], width=55)
            else:
                st.caption("Sin imagen")
    else:
        st.success("✅ No quedan productos pendientes en esta venta.")

    st.progress(0 if total_items == 0 else done_items / total_items)
    st.caption(f"Avance venta: {done_items}/{total_items} productos finalizados")

    done = _s2_is_sale_done(mid, sale_id)
    st.markdown("**Cerrar venta**")
    if st.button(
        "✅ Cerrar venta y volver a escanear etiqueta",
        key=f"s2_close_{sale_id}",
        use_container_width=True,
        disabled=not done,
    ):
        _s2_close_sale(mid, sale_id)
        st.session_state[sale_key] = None
        st.session_state[manifest_key] = None
        st.session_state[sale_mesa_key] = None
        st.session_state[pending_sku_key] = None
        st.session_state[pending_qty_key] = 0
        st.session_state[pending_title_key] = ""
        st.session_state["s2_clear_prod_scan"] = True
        st.session_state["s2_clear_label_scan"] = True
        st.rerun()
    if not done:
        st.caption("Se habilita al completar todos los productos.")

    # =========================
    # DETALLES ABAJO, ABIERTOS POR DEFECTO
    # =========================
    with st.expander(f"🏷️ 4. Etiquetas asignadas a Mesa {int(mesa)}", expanded=False):
        conn = get_conn()
        c = conn.cursor()
        rows = c.execute("""
            SELECT page_no, row_no, sale_id, shipment_id, customer, status
            FROM s2_sales
            WHERE manifest_id=? AND mesa=?
            ORDER BY page_no, row_no, sale_id;
        """, (mid, int(mesa))).fetchall()
        conn.close()
        if rows:
            df = pd.DataFrame(rows, columns=["Página", "Orden", "Venta", "Etiqueta/Envío", "Cliente", "Estado"])
            st.dataframe(df, use_container_width=True, hide_index=True)
        else:
            st.info("No hay etiquetas asignadas a esta mesa.")

    with st.expander("5. Información etiqueta / cliente", expanded=False):
        a, b, cx = st.columns(3)
        a.metric("Envío", str(shipment_id) if shipment_id else "-")
        b.metric("Pack ID", str(pack_id) if pack_id else "-")
        cx.metric("Mesa / Página", f"{mesa_db}/{page_no}" if page_no else str(mesa_db))

        name = (info.get("destinatario") or customer or "-").strip() if isinstance(info, dict) else (customer or "-")
        dom = (info.get("domicilio") or info.get("direccion") or destino_db or "-").strip() if isinstance(info, dict) else (destino_db or "-")
        comuna = (info.get("comuna") or comuna_db or "-").strip() if isinstance(info, dict) else (comuna_db or "-")
        ciudad_dest = (info.get("ciudad_destino") or ciudad_dest_db or "-").strip() if isinstance(info, dict) else (ciudad_dest_db or "-")

        st.write(f"**Cliente:** {name}")
        if dom and dom != "-":
            st.write(f"**Domicilio:** {dom}")
        if comuna and comuna != "-":
            st.write(f"**Comuna:** {comuna}")
        if ciudad_dest and ciudad_dest != "-":
            st.write(f"**Ciudad destino:** {ciudad_dest}")

    with st.expander(f"6. Lista completa de productos de la venta ({done_items}/{total_items} finalizados)", expanded=False):
        if items:
            rows = []
            for idx, (sku, desc, qty, picked, status) in enumerate(items, start=1):
                title = ""
                if isinstance(inv_map_sku, dict):
                    k = str(sku).strip()
                    title = inv_map_sku.get(k) or inv_map_sku.get(normalize_sku(k)) or ""
                title = title or desc or str(sku)
                rows.append({
                    "#": idx,
                    "SKU": sku,
                    "Descripción": title,
                    "Solicitado": int(qty),
                    "Verificado": int(picked),
                    "Falta": max(0, int(qty) - int(picked)),
                    "Estado": "PENDIENTE" if status == "PENDING" else status,
                })
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        else:
            st.info("No hay productos para esta venta.")

def page_sorting_admin(inv_map_sku, barcode_to_sku):
    _s2_create_tables()
    _s2_migrate_staged_to_active()
    st.title("Administrador")

    _render_module_backup_ui("sorting", "Sorting", SORTING_TABLES)

    work_manifests = _s2_list_open_manifests()
    if not work_manifests:
        st.info("No hay lotes activos en Sorting.")
        if st.button("🧹 Reiniciar todo Sorting", key="s2_reset_no_lots"):
            _s2_reset_all_sorting()
            st.success("Sorting reiniciado.")
            st.rerun()
        return

    st.subheader("Lotes activos")
    resumen = []
    for mf in work_manifests:
        progreso = f"{max(0, mf['sales_total'] - mf['sales_pending'])}/{mf['sales_total']}" if mf['sales_total'] else "0/0"
        resumen.append({
            "Lote": mf["lot_label"],
            "Mesas": mf["mesas_text"],
            "Ventas": mf["sales_total"],
            "Pendientes": mf["sales_pending"],
            "Avance": progreso,
            "Control": mf["control_name"] or "-",
            "Etiquetas": mf["labels_name"] or "-",
        })
    st.dataframe(resumen, use_container_width=True, hide_index=True)

    options = {mf['lot_label']: int(mf['id']) for mf in work_manifests}
    default_label = st.session_state.get("s2_admin_lot_label")
    label_keys = list(options.keys())
    if default_label not in label_keys:
        default_label = label_keys[0]
    selected_label = st.selectbox("Ver lote", options=label_keys, index=label_keys.index(default_label), key="s2_admin_lot_label")
    mid = int(options[selected_label])

    conn = get_conn()
    c = conn.cursor()
    f = c.execute("SELECT control_name, labels_name, updated_at FROM s2_files WHERE manifest_id=?", (mid,)).fetchone()
    stats = _s2_get_stats(mid)

    st.subheader("Estado del lote")
    colA, colB, colC, colD = st.columns(4)
    colA.metric("Lote", selected_label)
    colB.metric("Ventas (Control)", stats.get("ventas", 0))
    colC.metric("Items", stats.get("items", 0))
    colD.metric("Etiquetas", stats.get("etiquetas", 0))

    if f:
        control_name, labels_name, updated_at = f
        st.caption(f"Mesas: {_s2_mesas_text_from_list(next((mf['mesas'] for mf in work_manifests if int(mf['id']) == mid), []))} · Control: {control_name or '-'} · Etiquetas: {labels_name or '-'} · Actualizado: {updated_at or '-'}")
    else:
        st.caption(f"Mesas: {_s2_mesas_text_from_list(next((mf['mesas'] for mf in work_manifests if int(mf['id']) == mid), []))}")

    st.divider()
    st.subheader("Trazabilidad")
    rows = c.execute(
        "SELECT mesa, COUNT(*) as ventas, SUM(CASE WHEN status='DONE' THEN 1 ELSE 0 END) as done FROM s2_sales WHERE manifest_id=? GROUP BY mesa ORDER BY mesa;",
        (mid,)
    ).fetchall()
    if rows:
        mesa_data = []
        for mesa, ventas, done in rows:
            ventas = int(ventas or 0)
            done = int(done or 0)
            mesa_data.append({
                "Mesa": int(mesa or 0),
                "Ventas": ventas,
                "Cerradas": done,
                "%": 0 if ventas == 0 else round(done * 100 / ventas, 1),
            })
        st.dataframe(mesa_data, use_container_width=True, hide_index=True)
    else:
        st.info("No hay ventas asignadas a mesas todavía.")

    st.divider()
    st.subheader("Incidencias")
    inc_rows = c.execute(
        """SELECT s.sale_id, s.mesa, s.shipment_id,
                  i.sku, i.description, i.qty, i.picked, i.status,
                  COALESCE(i.confirm_mode,'') as confirm_mode,
                  COALESCE(i.updated_at,'') as updated_at
             FROM s2_items i
             JOIN s2_sales s
               ON s.manifest_id=i.manifest_id AND s.sale_id=i.sale_id
            WHERE i.manifest_id=?
              AND (i.status='INCIDENCE' OR i.confirm_mode='MANUAL_NO_EAN')
            ORDER BY s.mesa, s.page_no, s.row_no, s.sale_id, i.sku;""",
        (mid,),
    ).fetchall()

    if inc_rows:
        df_inc = pd.DataFrame(inc_rows, columns=["Venta", "Mesa", "Envío", "SKU", "Descripción Control", "Solicitado", "Verificado", "Estado", "Modo", "Hora"])
        def _title_tec_for_sku(sku_val, fallback_desc=""):
            try:
                if isinstance(inv_map_sku, dict):
                    k = str(sku_val).strip()
                    t = inv_map_sku.get(k) or inv_map_sku.get(normalize_sku(k)) or ""
                    if t:
                        return t
            except Exception:
                pass
            return str(fallback_desc or sku_val or "")
        try:
            df_inc["Producto (técnico)"] = df_inc.apply(lambda r: _title_tec_for_sku(r["SKU"], r["Descripción Control"]), axis=1)
            df_inc = df_inc[["Mesa", "Venta", "Envío", "SKU", "Producto (técnico)", "Solicitado", "Verificado", "Estado", "Modo", "Hora"]]
        except Exception:
            pass
        st.dataframe(df_inc, use_container_width=True, hide_index=True)
    else:
        st.info("Sin incidencias ni productos marcados como Sin EAN en este lote.")

    st.divider()
    st.subheader("Ventas pendientes")
    pend = c.execute(
        "SELECT sale_id, mesa, shipment_id, status FROM s2_sales WHERE manifest_id=? AND status!='DONE' ORDER BY mesa, row_no, sale_id LIMIT 200;",
        (mid,),
    ).fetchall()
    if pend:
        pend_data = []
        for sale_id, mesa, shipment_id, status in pend:
            it = c.execute("SELECT COUNT(*), SUM(CASE WHEN status IN ('DONE','INCIDENCE') THEN 1 ELSE 0 END) FROM s2_items WHERE manifest_id=? AND sale_id=?;", (mid, sale_id)).fetchone()
            total = int(it[0] or 0)
            done = int(it[1] or 0)
            pend_data.append({"Venta": str(sale_id), "Mesa": int(mesa or 0), "Envío": str(shipment_id or ""), "Estado": str(status), "Items": f"{done}/{total}"})
        st.dataframe(pend_data, use_container_width=True, hide_index=True)
    else:
        st.success("No hay ventas pendientes: todo está cerrado.")

    with st.expander("Conciliación ventas ↔ etiquetas", expanded=False):
        st.write({
            "Lote": selected_label,
            "Envíos únicos (labels)": stats.get("distinct_ship_labels"),
            "Ventas con Pack ID": stats.get("ventas_with_pack"),
            "Packs distintos (Control)": stats.get("distinct_packs"),
            "Etiquetas con Pack ID": stats.get("labels_with_pack"),
            "Etiquetas con Venta": stats.get("labels_with_sale"),
            "Ventas matcheadas por Pack": stats.get("matched_by_pack"),
            "Ventas sin Envío asignado": stats.get("missing_ship"),
        })

    st.divider()
    st.subheader("Acciones")
    close_ok = (
        int(stats.get("sales_total", 0) or 0) > 0
        and int(stats.get("sales_pending", 0) or 0) == 0
        and int(stats.get("items_pending", 0) or 0) == 0
    )
    btn_close = st.button("✅ Cerrar lote", disabled=not close_ok)
    if not close_ok and int(stats.get("sales_total", 0) or 0) > 0:
        st.info("Este lote se podrá cerrar cuando todas las ventas estén cerradas y no queden ítems pendientes.")

    if btn_close:
        mesas_liberadas = sorted({int(r[1]) for r in _s2_get_assignments(mid)})
        _s2_close_manifest(mid)
        st.session_state["s2_upload_flash"] = f"{selected_label} cerrado. Mesas liberadas: {', '.join(map(str, mesas_liberadas)) if mesas_liberadas else '-'}"
        for k in ["s2_sale_open", "s2_sale_open_manifest_id", "sorting_manifest_id", "s2_admin_lot_label"]:
            if k in st.session_state:
                del st.session_state[k]
        st.rerun()

    st.divider()
    st.subheader("Eliminar lote")
    st.caption("Esto borra solo el lote seleccionado y libera sus mesas para reutilizarlas.")
    if f"s2_delete_confirm_{mid}" not in st.session_state:
        st.session_state[f"s2_delete_confirm_{mid}"] = False
    arm_delete = st.checkbox("Quiero eliminar este lote", key=f"s2_delete_confirm_{mid}")
    do_delete = st.button("🗑️ Eliminar lote seleccionado", disabled=not arm_delete)
    if do_delete:
        mesas_liberadas = sorted({int(r[1]) for r in _s2_get_assignments(mid)})
        _s2_delete_manifest(mid)
        st.session_state["s2_upload_flash"] = f"{selected_label} eliminado. Mesas liberadas: {', '.join(map(str, mesas_liberadas)) if mesas_liberadas else '-'}"
        for k in ["s2_sale_open", "s2_sale_open_manifest_id", "sorting_manifest_id", "s2_admin_lot_label"]:
            if k in st.session_state:
                del st.session_state[k]
        st.rerun()

    if "s2_reset_armed" not in st.session_state:
        st.session_state["s2_reset_armed"] = False

    arm = st.checkbox("Quiero reiniciar Sorting (entiendo que se borra todo)", value=st.session_state["s2_reset_armed"])
    st.session_state["s2_reset_armed"] = bool(arm)

    confirm_txt = st.text_input("Escribe BORRAR para confirmar", value="", disabled=not arm)
    do_reset = st.button("💥 Reiniciar Sorting completo", type="primary", disabled=not (arm and confirm_txt.strip().upper() == "BORRAR"))
    if do_reset:
        _s2_reset_all_sorting()
        for k in ["s2_sale_open", "s2_sale_open_manifest_id", "sorting_manifest_id", "s2_admin_lot_label", "s2_upload_flash"]:
            if k in st.session_state:
                del st.session_state[k]
        st.success("Sorting reiniciado correctamente.")
        st.rerun()


# =========================
# AUDITORÍA PICKING — SOLO LECTURA DE RESPALDOS
# =========================
# Este módulo no crea tablas, no modifica tareas, no encola eventos y no
# escribe en Google Sheets. Reutiliza la cola local y las consultas GET ya existentes.
_AUDIT_COLUMNS = [
    "Fecha", "Hora (Chile)", "Puesto / rol", "Movimiento", "Tanda", "Nombre tanda",
    "OT", "SKU", "Producto", "Solicitado", "Confirmado", "Faltante",
    "Estado", "Modo", "Motivo", "Nota / detalle", "Origen", "Sincronización",
    "Tipo de evento", "ID evento", "Fecha fuente",
]

def _audit_datetime(value):
    """Normaliza ISO con offset a hora Chile. Una fecha sin offset se trata
    como local, de acuerdo con el formato histórico del WMS."""
    if not value:
        return None
    try:
        t = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        if CL_TZ is not None and t.tzinfo is not None:
            t = t.astimezone(CL_TZ)
        return t
    except (TypeError, ValueError):
        return None


def _audit_batch_key(ev):
    return _picking_clean(ev.get("backup_lote_key") or ev.get("batch_key") or ev.get("lote_id"))


def _audit_is_picking(ev):
    source = _picking_clean(ev.get("event_source"))
    return (not source or source == "streamlit_picking_aurora") and _audit_batch_key(ev).startswith("PK-")


def _audit_when(ev):
    """Fecha de acción cuando está disponible; si no, hora del evento/cola.
    received_at es último recurso y se identifica como tal."""
    typ = _picking_clean(ev.get("event_type"))
    status = _picking_clean(ev.get("status")).upper()
    fields = []
    if typ == "picking_task_state":
        if status in {"DONE", "INCIDENCE"}:
            fields.append("decided_at")
        elif status == "PENDING":
            fields.append("defer_at")
    elif typ == "picking_incidence_state":
        fields.append("incidence_created_at")
    elif typ == "picking_ot_state" and status == "PICKED":
        fields.append("closed_at")
    fields += ["created_at", "queued_at", "received_at"]
    for field in fields:
        ts = _audit_datetime(ev.get(field))
        if ts is not None:
            return ts, field
    return None, ""


def _audit_int(value):
    if value is None or value == "":
        return None
    try:
        x = float(value)
        return int(x) if math.isfinite(x) and x.is_integer() else None
    except (TypeError, ValueError, OverflowError):
        return None


def _audit_event_id(ev):
    uid = _picking_clean(ev.get("event_uid"))
    key = _picking_clean(ev.get("event_key"))
    if uid:
        return uid
    if key:
        return key.removeprefix("UID:")
    return ""


def _audit_local_events(day):
    """Consulta la cola tal como está, incluyendo enviados, pendientes y fallidos.
    El intervalo adyacente permite normalizar cambios de fecha por zona horaria."""
    from datetime import timedelta
    selected = datetime.fromisoformat(str(day)).date()
    lower = (selected - timedelta(days=1)).isoformat()
    upper = (selected + timedelta(days=1)).isoformat()
    from pathlib import Path
    events, invalid = [], 0
    uri = Path(DB_NAME).resolve().as_uri() + "?mode=ro"
    # El módulo no puede escribir, aunque se introdujera otra consulta por error.
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    try:
        conn.execute("PRAGMA query_only=ON")
        rows = conn.execute(
            """SELECT id,event_type,payload_json,status,created_at
                 FROM picking_backup_queue
                WHERE substr(created_at,1,10) BETWEEN ? AND ?
                ORDER BY id""",
            (lower, upper),
        ).fetchall()
    finally:
        conn.close()
    for qid, event_type, payload_json, state, queued_at in rows:
        try:
            v = json.loads(payload_json or "{}")
            if not isinstance(v, dict):
                raise ValueError("payload no es objeto")
        except (TypeError, ValueError):
            invalid += 1
            continue
        ev = {"queue_id": qid, "queued_at": queued_at, **v, "event_type": event_type}
        ev["_audit_local"] = True
        ev["_audit_sync"] = str(state or "")
        if _audit_is_picking(ev):
            # Los items de snapshots no se muestran como movimientos; basta la
            # metadata del evento. No retener grandes copias en session_state.
            ev.pop("items", None)
            ev.pop("raw_json", None)
            events.append(ev)
    return events, invalid


def _audit_merge(local_events, remote_events):
    """Deduplica solo IDs persistentes. No usa SKU/cantidad/hora como identidad
    porque distintas acciones legítimas pueden compartir esos campos."""
    entries, by_id = [], {}
    for raw, remote in [(r, False) for r in local_events] + [(r, True) for r in remote_events]:
        ev = _normalize_picking_sheet_event(raw)
        if not _audit_is_picking(ev):
            continue
        eid = _audit_event_id(ev)
        if eid and eid in by_id:
            current = entries[by_id[eid]]
            if remote:
                current["_audit_remote"] = True
            # Conservamos el estado de sincronización real que aporta SQLite.
            if ev.get("_audit_local"):
                current["_audit_local"] = True
                current["_audit_sync"] = ev.get("_audit_sync")
            continue
        ev["_audit_remote"] = remote
        if eid:
            by_id[eid] = len(entries)
        entries.append(ev)
    return entries


def _audit_record(ev):
    """Transforma estados respaldados en una vista legible sin inventar autoría.
    Las filas técnicas se distinguen de movimientos operativos."""
    ts, time_field = _audit_when(ev)
    if ts is None:
        return None, True
    typ = _picking_clean(ev.get("event_type"))
    status = _picking_clean(ev.get("status"))
    upper = status.upper()
    actor = _picking_clean(ev.get("picker_name") or ev.get("usuario"))
    modo = _picking_clean(ev.get("confirm_mode"))
    reason = _picking_clean(ev.get("reason") or ev.get("motivo_snapshot"))
    # No inferimos una persona física a partir de un puesto ni de un estado.
    actor = actor or "No registrado"
    note = _picking_clean(ev.get("note") or ev.get("comentario"))
    technical = False
    qty_total = _audit_int(ev.get("qty_total"))
    qty_picked = _audit_int(ev.get("qty_picked"))
    qty_missing = _audit_int(ev.get("qty_missing"))
    if typ == "picking_task_state":
        if upper == "DONE" and ev.get("decided_at"):
            movement = "Confirmación de picking"
            if modo == "MANUAL_NO_EAN":
                movement = "Confirmación sin EAN"
        elif upper == "INCIDENCE":
            # Existe otro registro (picking_incidence_state) con motivo y nota.
            movement = "Estado de tarea con incidencia"
            technical = True
        elif upper == "PENDING":
            movement = "Estado pendiente / cambio de orden"
            technical = True
            note = note or "Estado respaldado; una rotación puede generar múltiples filas."
        else:
            movement = "Estado de tarea"
            technical = True
        if upper in {"DONE", "INCIDENCE"} and qty_missing is None and qty_total is not None and qty_picked is not None:
            qty_missing = qty_total - qty_picked
    elif typ == "picking_incidence_state":
        movement = "Incidencia sin EAN" if reason.upper() == "SIN_EAN" else "Incidencia registrada"
    elif typ == "picking_ot_state":
        movement = "Cierre de OT" if upper == "PICKED" else "Estado de OT"
        technical = upper != "PICKED"
    elif typ == "lote_creado":
        movement = "Tanda creada"
        qty_total = _audit_int(ev.get("total_unidades"))
        note = " | ".join(x for x in [
            _picking_clean(ev.get("archivo")),
            "Pickeadores: " + _picking_clean(ev.get("picker_names")) if ev.get("picker_names") else "",
            "Modelo: " + _picking_clean(ev.get("model")) if ev.get("model") else "",
        ] if x)
    elif typ == "lote_cerrado":
        movement = "Tanda cerrada"
    elif typ == "lote_eliminado":
        movement = "Tanda eliminada"
    elif typ == "lote_snapshot_completo":
        if reason.upper() == "REASIGNACION_ADMIN":
            movement = "Respaldo por reasignación"
            note = "El respaldo confirma una reasignación; no identifica por sí solo cada responsable o destino."
        else:
            movement = "Respaldo completo"
        technical = True
        qty_total = _audit_int(ev.get("unidades_total"))
    elif typ == "lote_snapshot_chunk":
        movement = "Fragmento de respaldo"
        technical = True
        note = f"Fragmento {ev.get('chunk_index','')} de {ev.get('chunk_total','')}"
        # No es una nueva operación ni una cantidad incremental.
        qty_total = None
    else:
        movement = typ or "Evento sin tipo"
        technical = True
    local = bool(ev.get("_audit_local"))
    remote = bool(ev.get("_audit_remote"))
    origin = "Local + Sheets" if local and remote else ("Sheets" if remote else "Local")
    sync = {"sent": "Enviado", "pending": "Pendiente", "failed": "Error"}.get(ev.get("_audit_sync"), "")
    if remote:
        sync = "En Sheets"
    row = {
        "Fecha": ts.date().isoformat(), "Hora (Chile)": ts.strftime("%H:%M:%S"),
        "Puesto / rol": actor, "Movimiento": movement,
        "Tanda": _audit_batch_key(ev),
        "Nombre tanda": _picking_clean(ev.get("batch_label") or ev.get("lote_nombre")),
        "OT": _picking_clean(ev.get("ot_code")),
        "SKU": _picking_clean(ev.get("sku_ml") or ev.get("sku")),
        "Producto": _picking_clean(ev.get("title_tec") or ev.get("title_ml") or ev.get("descripcion")),
        "Solicitado": qty_total, "Confirmado": qty_picked, "Faltante": qty_missing,
        "Estado": status, "Modo": modo, "Motivo": reason, "Nota / detalle": note,
        "Origen": origin, "Sincronización": sync,
        "Tipo de evento": typ, "ID evento": _audit_event_id(ev), "Fecha fuente": time_field,
    }
    return row, technical


def _audit_day_rows(local_events, remote_events, day):
    ops, technical, undated = [], [], 0
    for ev in _audit_merge(local_events, remote_events):
        row, is_technical = _audit_record(ev)
        if row is None:
            undated += 1
        elif row["Fecha"] == str(day):
            (technical if is_technical else ops).append(row)
    for rows in (ops, technical):
        rows.sort(key=lambda x: (x["Fecha"], x["Hora (Chile)"], x["ID evento"]), reverse=True)
    return ops, technical, undated


def _audit_lote_candidates(lotes, day, local_events):
    """Sugiere tandas que pudieron tener actividad en el día.
    No excluye registros si no conoce con certeza el cierre."""
    selected = datetime.fromisoformat(str(day)).date()
    local_keys = set()
    for ev in local_events:
        ts, _ = _audit_when(ev)
        if ts and ts.date() == selected:
            local_keys.add(_audit_batch_key(ev))
    label_by_key = {key: key for key in local_keys if key}
    suggested = set(local_keys)
    uncertain = set()
    for raw in lotes:
        key = _audit_batch_key(raw)
        if not key.startswith("PK-"):
            continue
        label_by_key[key] = _picking_clean(raw.get("lote_nombre") or raw.get("batch_label")) or key
        begin = _audit_datetime(raw.get("lote_created_at") or raw.get("created_at"))
        # El UUID PK incluye el instante UTC de creación. El inicio del lote
        # puede obtenerse de la clave aunque el endpoint no devuelva fecha.
        if begin is None:
            match = re.match(r"PK-(\d{14})-", key)
            if match:
                try:
                    begin = _audit_datetime(datetime.strptime(match.group(1), "%Y%m%d%H%M%S").isoformat() + "+00:00")
                except ValueError:
                    begin = None
        if begin is not None and begin.date() > selected and key not in local_keys:
            continue
        status = _picking_clean(raw.get("status")).upper()
        terminal = status in {"CERRADO","CLOSED","ELIMINADO","DELETED"}
        last = _audit_datetime(raw.get("ultimo_evento") or raw.get("closed_at") or raw.get("deleted_at"))
        # Para un lote terminado, el último movimiento debe ser del día o posterior.
        if terminal and last is not None and last.date() < selected and key not in local_keys:
            continue
        if key in local_keys or (begin is not None and begin.date() == selected):
            suggested.add(key)
        elif terminal and last is None:
            uncertain.add(key)
        elif begin is None:
            uncertain.add(key)
        else:
            suggested.add(key)
    return label_by_key, sorted(suggested), sorted(uncertain - suggested)


def _audit_excel(day, ops, technical, scope_lines):
    """XLSX en memoria con las dependencias ya instaladas en el WMS."""
    from io import BytesIO
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    def safe_text(value):
        if not isinstance(value, str):
            return value
        value = ILLEGAL_CHARACTERS_RE.sub(lambda m: f"[0x{ord(m.group()):02X}]", value)
        # Excel admite 32.767 caracteres por celda. El respaldo original no cambia.
        if len(value) > 32767:
            value = value[:32690] + " [TRUNCADO EN EXCEL; VER RESPALDO]"
        return value
    wb = Workbook()
    summary = wb.active
    summary.title = "Resumen"
    summary.append(["Auditoría Picking Aurora", str(day)])
    summary.append(["Movimientos operativos", len(ops)])
    summary.append(["Registros técnicos", len(technical)])
    summary.append(["Total de eventos", len(ops) + len(technical)])
    summary.append(["Alcance de la consulta", "Los registros corresponden a eventos existentes; no prueban identidad personal."])
    for k, v in scope_lines:
        summary.append([safe_text(str(k)), safe_text(str(v))])
    summary.append(["Interpretación", "No sumar cantidades de todos los eventos: una incidencia o un reordenamiento puede producir más de un estado."])
    summary.append(["Fecha", "Chile; se prioriza la fecha de acción, luego evento/cola; recepción solo como último recurso."])
    summary.append(["Eventos no disponibles", "Escaneos fallidos y otras acciones no enviadas al respaldo no se pueden reconstruir."])
    summary.freeze_panes = "A2"
    summary.column_dimensions["A"].width = 32
    summary.column_dimensions["B"].width = 105
    navy = "18365C"
    white = "FFFFFF"
    for cell in summary[1]:
        cell.fill = PatternFill("solid", fgColor=navy)
        cell.font = Font(color=white, bold=True)
    for row in summary.iter_rows(min_row=2):
        row[0].font = Font(bold=True)
        for cell in row:
            if cell.data_type == "f":
                cell.data_type = "s"
            cell.alignment = Alignment(vertical="top", wrap_text=True)
    widths = [14,15,20,34,32,64,30,20,58,15,15,15,16,22,25,72,20,20,30,48,22]
    for name, records in (("Movimientos", ops), ("Registros técnicos", technical)):
        ws = wb.create_sheet(name)
        ws.append(_AUDIT_COLUMNS)
        for row_index, data in enumerate(records, start=2):
            ws.append([safe_text(data.get(k)) for k in _AUDIT_COLUMNS])
            # row_index evita recalcular max_row por cada registro (coste cuadrático).
            # Preservar SKU/IDs y evitar que notas se ejecuten como fórmulas.
            for cell in ws[row_index]:
                if isinstance(cell.value, str):
                    cell.data_type = "s"
        for cell in ws[1]:
            cell.fill = PatternFill("solid", fgColor=navy)
            cell.font = Font(color=white, bold=True)
            cell.alignment = Alignment(vertical="center")
        ws.freeze_panes = "D2"
        ws.auto_filter.ref = ws.dimensions
        for i, width in enumerate(widths, start=1):
            ws.column_dimensions[get_column_letter(i)].width = width
        ws.row_dimensions[1].height = 21
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _render_picking_audit():
    st.header("Auditoría Picking")
    st.caption("Consulta de solo lectura. Identifica puestos y roles tal como aparecen en el respaldo; no identifica a la persona física.")
    today = datetime.fromisoformat(now_iso()).date()
    c1, c2 = st.columns([2, 1])
    day = c1.date_input("Fecha (Chile)", value=today, max_value=today, key="audit_day_ro")
    refresh = c2.button("Actualizar datos locales", key="audit_refresh_ro", use_container_width=True)
    day_str = str(day)
    state_key = "_audit_ro_state_v1"
    state = st.session_state.get(state_key)
    if not state or state.get("day") != day_str:
        state = {"day": day_str, "local": [], "remote": {}, "errors": {}, "lotes": None,
                 "suggested": [], "uncertain": [], "loaded": False, "invalid": 0, "local_error": ""}
        refresh = True
    if refresh or not state["loaded"]:
        try:
            state["local"], state["invalid"] = _audit_local_events(day_str)
            state["local_error"] = ""
        except Exception as exc:
            state["local_error"] = f"No se pudo leer la cola local ({type(exc).__name__})."
        state["loaded"] = True
        state.pop("xlsx", None)
    st.session_state[state_key] = state

    # Consulta remota SOLO por acción expresa: no añade tráfico a las PDA ni
    # ejecuta procedimientos de restauración.
    with st.expander("Completar historial desde Google Sheets", expanded=False):
        st.caption("Úsalo para incluir registros anteriores a un reinicio de SQLite. Se consulta el respaldo existente por tanda, sin escribir en Sheets.")
        if st.button("Buscar tandas del día en Sheets", key="audit_find_lotes_ro"):
            try:
                with st.spinner("Consultando índice de tandas…"):
                    ok, lotes, msg = get_picking_backup_lotes_from_sheets()
            except Exception as exc:
                ok, lotes, msg = False, [], type(exc).__name__
            if ok:
                labels, suggested, uncertain = _audit_lote_candidates(lotes, day_str, state["local"])
                state["lotes"] = labels
                state["suggested"] = suggested
                state["uncertain"] = uncertain
                state["index_error"] = ""
                st.session_state.pop("audit_ro_selected_lotes", None)
            else:
                state["index_error"] = msg
            state.pop("xlsx", None)
        if state.get("index_error"):
            st.warning("No se pudo consultar el índice de tandas. Los datos locales siguen disponibles.")
        if state["lotes"] is not None:
            st.caption(f"Tandas sugeridas: {len(state['suggested'])}. Sin fecha de cierre verificable: {len(state['uncertain'])}. "
                       "Puedes elegir también cualquier tanda del índice.")
            # Protege el servicio existente de consultas masivas accidentales.
            available = list(dict.fromkeys(state["suggested"] + state["uncertain"] + sorted(state["lotes"])))
            default = state["suggested"][:6] if state["suggested"] else []
            selected = st.multiselect(
                "Tandas a consultar (hasta 6 por vez)", options=available, default=default,
                max_selections=6, format_func=lambda k: f"{state['lotes'].get(k,k)} · {k}",
                key="audit_ro_selected_lotes",
            )
            if len(state["suggested"]) > 6:
                st.warning("Hay más de 6 tandas sugeridas. Para revisar todo el día, consulta en grupos; los resultados se acumulan.")
            if st.button("Leer movimientos de las tandas seleccionadas", key="audit_fetch_ro", disabled=not selected):
                progress = st.progress(0, text="Leyendo eventos respaldados…")
                for i, key in enumerate(selected, start=1):
                    try:
                        ok, records, msg = get_picking_backup_events_from_sheets(key, max_pages=16)
                        # No conservar copias de registros ajenos al día en memoria de sesión.
                        relevant = []
                        for raw in records:
                            event = _normalize_picking_sheet_event(raw)
                            ts, _ = _audit_when(event)
                            if _audit_is_picking(event) and (ts is None or ts.date().isoformat() == day_str):
                                # Ya normalizado: no volver a parsear snapshots grandes.
                                event.pop("items", None)
                                event.pop("raw_json", None)
                                relevant.append(event)
                        if ok:
                            state["remote"][key] = relevant
                            state["errors"].pop(key, None)
                        else:
                            # Una respuesta incompleta no debe borrar una consulta completa anterior.
                            if key not in state["remote"] or key in state["errors"]:
                                state["remote"][key] = relevant
                                state["errors"][key] = msg
                    except Exception as exc:
                        state["errors"][key] = f"{type(exc).__name__}"
                    progress.progress(i / len(selected), text=f"Tandas consultadas: {i}/{len(selected)}")
                state.pop("xlsx", None)
                progress.empty()

    remote_events = [ev for rows in state["remote"].values() for ev in rows]
    ops, technical, undated = _audit_day_rows(state["local"], remote_events, day_str)
    loaded = set(state["remote"]) - set(state["errors"])
    suggested = set(state["suggested"])
    uncertain = set(state["uncertain"])
    scope = "Solo cola local; puede ser parcial si SQLite se reinició."
    if state["lotes"] is not None:
        missing = suggested - loaded
        scope = (f"Cola local + {len(loaded)} tanda(s) leída(s) por completo en Sheets. "
                 f"Pendientes sugeridas: {len(missing)}; con fecha incierta sin consultar: {len(uncertain-loaded)}.")
    if state["errors"]:
        st.warning(f"Consultas de Sheets incompletas: {len(state['errors'])}. El informe puede ser parcial; no se reconstruyó ningún dato.")
    if state["local_error"]:
        st.warning(state["local_error"])
    if state["invalid"] or undated:
        st.warning(f"Registros no interpretables: {state['invalid'] + undated}. No se incluyeron como movimientos del día.")
    st.info(scope)
    a, b, c = st.columns(3)
    a.metric("Movimientos operativos", len(ops))
    b.metric("Registros técnicos", len(technical))
    c.metric("Tandas con eventos", len({r["Tanda"] for r in ops + technical}))

    # Exportar todos los eventos disponibles para el día, sin que los filtros
    # visuales reduzcan involuntariamente el informe diario.
    scope_lines = [
        ("Origen y alcance", scope),
        ("Tandas Sheets leídas", ", ".join(sorted(loaded)) or "Ninguna"),
        ("Consultas incompletas", ", ".join(sorted(state["errors"])) or "Ninguna"),
        ("Tandas sugeridas pendientes", ", ".join(sorted(suggested - loaded)) or "Ninguna identificada"),
        ("Tandas inciertas no consultadas", ", ".join(sorted(uncertain - loaded)) or "Ninguna identificada"),
        ("Advertencia local", state["local_error"] or "Sin error de lectura"),
        ("Índice Sheets", "No consultado" if state["lotes"] is None and not state.get("index_error") else
         ("Consulta fallida" if state.get("index_error") else "Consultado")),
        ("Registros no interpretables", str(state["invalid"] + undated)),
        ("Generado", to_chile_display(now_iso())),
    ]
    if "xlsx" not in state:
        try:
            state["xlsx"] = _audit_excel(day_str, ops, technical, scope_lines)
        except Exception as exc:
            st.warning(f"No se pudo preparar el Excel ({type(exc).__name__}). Los registros siguen disponibles en pantalla.")
    if "xlsx" in state:
        st.download_button(
            "⬇️ Descargar Excel del día", data=state["xlsx"],
            file_name=f"Auditoria_Picking_{day_str}.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True, key="audit_dl_ro",
        )
    tabs = st.tabs(["Movimientos", "Registros técnicos"])
    for tab, data, suffix in [(tabs[0], ops, "ops"), (tabs[1], technical, "tech")]:
        with tab:
            if not data:
                st.info("No hay registros disponibles para esta fecha en las fuentes consultadas.")
                continue
            df = pd.DataFrame(data, columns=_AUDIT_COLUMNS)
            x, y, z = st.columns(3)
            actors = x.multiselect("Puesto / rol", sorted(set(df["Puesto / rol"])), key=f"audit_actor_{suffix}")
            types = y.multiselect("Movimiento", sorted(set(df["Movimiento"])), key=f"audit_type_{suffix}")
            search = z.text_input("Buscar SKU, OT, tanda o producto", key=f"audit_search_{suffix}").strip()
            if actors:
                df = df[df["Puesto / rol"].isin(actors)]
            if types:
                df = df[df["Movimiento"].isin(types)]
            if search:
                query = search.casefold()
                matching = pd.Series(False, index=df.index)
                for col in ["SKU","OT","Tanda","Nombre tanda","Producto","Nota / detalle"]:
                    matching |= df[col].astype(str).str.casefold().str.contains(query, regex=False, na=False)
                df = df[matching]
            st.caption(f"{len(df)} registros visibles. El Excel incluye todos los registros del día consultados, incluso los técnicos.")
            st.dataframe(df, column_order=["Hora (Chile)", "Puesto / rol", "Movimiento", "OT", "SKU",
                "Producto", "Solicitado", "Confirmado", "Faltante", "Modo", "Motivo", "Nota / detalle",
                "Nombre tanda", "Sincronización", "Origen", "Tanda", "Tipo de evento", "ID evento", "Fecha fuente", "Fecha"],
                hide_index=True, use_container_width=True)



def page_picking_audit():
    # Si una vista o dato de auditoría falla, aislar el error en este módulo.
    # No se intenta restaurar, reiniciar ni escribir datos como reacción.
    try:
        _render_picking_audit()
    except Exception as exc:
        st.error(f"No se pudo mostrar Auditoría ({type(exc).__name__}). El resto del WMS sigue disponible en el menú.")


def main():

    st.set_page_config(page_title="Aurora ML – WMS", layout="wide")

    # 🔊 Sonidos globales (Sistema A)
    sfx_sidebar()
    _sfx_unlock_render()
    _sfx_global_click_hook()
    sfx_render_pending()
    init_db()

    # Auto-carga maestro desde repo (sirve para ambos modos)
    inv_map_sku, familia_map_sku, barcode_to_sku, conflicts = master_bootstrap(MASTER_FILE)

    # Auto-carga links de publicaciones (fotos por SKU) desde repo
    _ = publications_bootstrap(PUBLICATIONS_FILE)


    # Si no hay modo seleccionado, mostramos lobby y salimos
    if "app_mode" not in st.session_state:
        page_app_lobby()
        return

    # Sidebar común
    st.sidebar.title("Ferretería Aurora – WMS")

    # Botón para volver al lobby
    if st.sidebar.button("⬅️ Cambiar modo"):
        st.session_state.pop("app_mode", None)
        st.session_state.pop("selected_picker", None)
        st.rerun()

    # Estado maestro (lo dejamos en sidebar, bajo el título)
    if os.path.exists(MASTER_FILE):
        st.sidebar.success(f"Maestro OK: {len(inv_map_sku)} SKUs / {len(barcode_to_sku)} EAN")
        if conflicts:
            st.sidebar.warning(f"Conflictos EAN: {len(conflicts)} (se usa el primero)")
    else:
        st.sidebar.warning(f"No se encontró {MASTER_FILE}. (La app funciona, pero sin maestro)")

    mode = st.session_state.get("app_mode", "FLEX_PICK")
    allowed_modes = {"FLEX_PICK", "SORTING"}
    if mode not in allowed_modes:
        st.session_state.pop("app_mode", None)
        st.rerun()

    # ==========
    # MODO PICKING FLEX / COLECTA
    # ==========
    if mode == "FLEX_PICK":
        # Mantener la cola drenando sin bloquear PDA. Si Streamlit recreó SQLite vacío,
        # intentar recuperar automáticamente sólo los lotes Picking que sigan activos.
        trigger_picking_backup_sync_async(limit=PICKING_BACKUP_WORKER_LIMIT)
        render_picking_backup_sidebar()
        if _picking_local_is_empty() and not st.session_state.get("_picking_auto_recovery_checked", False):
            st.session_state["_picking_auto_recovery_checked"] = True
            recovered, recovery_msg = auto_restore_picking_if_database_was_lost()
            if recovered:
                st.session_state["picking_recovery_flash"] = recovery_msg
                st.session_state.pop("selected_picker", None)
                st.rerun()
            elif recovery_msg not in {"local_not_empty", "intentional_reset", "no_active_lotes", "recovery_in_progress"}:
                st.sidebar.warning(f"Rescate Sheets: {recovery_msg}")

        if _picking_recovery_is_active():
            st.warning("☁️ Recuperando Picking desde Sheets. Otro dispositivo inició el rescate; esta pantalla se actualizará automáticamente al terminar.")
            st.caption("No necesitas presionar F5. Verificando nuevamente en 2 segundos…")
            time.sleep(2)
            st.rerun()

        recovery_flash = st.session_state.pop("picking_recovery_flash", None)
        if recovery_flash:
            st.success(f"☁️ {recovery_flash}")

        pages = [
            "1) Picking",
            "2) Importar ventas",
            "3) Cortes de la tanda (PDF)",
            "4) Administrador",
            "5) Auditoría",
        ]
        page = st.sidebar.radio("Menú", pages, index=0)

        if page.startswith("1"):
            page_picking()
        elif page.startswith("2"):
            page_import(inv_map_sku, familia_map_sku)
        elif page.startswith("3"):
            page_cortes_pdf_batch()
        elif page.startswith("4"):
            page_admin()
        else:
            page_picking_audit()

    # ==========
    # MODO SORTING FLEX / COLECTA
    # ==========
    elif mode == "SORTING":
        pages = [
            "1) Camarero",
            "2) Cargar manifiesto y asignar mesas",
            "3) Administrador",
        ]
        page = st.sidebar.radio("Menú", pages, index=0)

        if page.startswith("1"):
            page_sorting_camarero(inv_map_sku, barcode_to_sku)
        elif page.startswith("2"):
            page_sorting_upload(inv_map_sku, barcode_to_sku)
        else:
            page_sorting_admin(inv_map_sku, barcode_to_sku)


if __name__ == "__main__":
    main()

# PATCH_SAFE_S2_ITEMS_DYNAMIC_SCHEMA_2026_05_28
