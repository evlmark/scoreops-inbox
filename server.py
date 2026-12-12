import os
import re
import json
import uuid
import time
import threading
import warnings
from datetime import datetime, timedelta
from typing import Optional, List
import httpx
from fastapi import FastAPI, Request, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv
from sqlalchemy import func, desc, or_
from sqlalchemy.orm.attributes import flag_modified

from db import (
    init_db, SessionLocal,
    Session as DBSession, Message as DBMessage, Call as DBCall,
    Conversation as DBConversation, detect_agent_name,
    Document as DBDocument, CrawlRun as DBCrawlRun, PullRun as DBPullRun,
    DocumentVersion as DBDocumentVersion,
    Topic as DBTopic, TopicSuggestion as DBTopicSuggestion,
    IndividualDialogue as DBIndividual, UserAccess as DBUserAccess,
    Question as DBQuestion, QuestionTheme as DBQuestionTheme,
    CaseAck as DBCaseAck,
)

warnings.filterwarnings("ignore")

load_dotenv()

from knowledge import load_knowledge_base
from evaluator import Evaluator, client as EVALUATOR_CLIENT
from translate import translate_to_english

# Авторизация (лениво, не падаем если импорт сломан)
try:
    from auth import verify_google_token, EXTENSION_API_KEY, ALLOWED_DOMAINS, GOOGLE_CLIENT_ID
    AUTH_AVAILABLE = True
except Exception as _auth_err:
    print(f"[auth] IMPORT FAILED: {_auth_err} — auth middleware will be no-op!")
    AUTH_AVAILABLE = False
    GOOGLE_CLIENT_ID = ""
    ALLOWED_DOMAINS = set()
    EXTENSION_API_KEY = ""
    def verify_google_token(t): raise ValueError("auth module unavailable")

# Инициализируем БД (создаём таблицы если их нет)
init_db()

app = FastAPI(title="ScoreOPS API")

# CORS — разрешаем запросы от Chrome Extension и дашборда
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Auth middleware: Google OAuth (tokeninfo) + extension API key ────────────
PUBLIC_PREFIXES = ("/dashboard",)
PUBLIC_EXACT    = {"/", "/health", "/privacy", "/openapi.json", "/docs", "/redoc", "/auth-config"}

def _is_public(path: str) -> bool:
    if path in PUBLIC_EXACT:
        return True
    for p in PUBLIC_PREFIXES:
        if path.startswith(p):
            return True
    return False

def _is_extension_path(path: str) -> bool:
    if path.startswith("/admin/"):    # админ-эндпоинты тоже принимают X-Extension-Key
        return True
    return False


_access_last = {}   # email -> last write ts (троттлинг записи, чтобы не писать на каждый запрос)


def _record_access(info: dict):
    """Логирует вход пользователя (email) в таблицу user_access, не чаще раза в 2 мин."""
    try:
        email = (info.get("email") or "").lower()
        if not email:
            return
        now = time.time()
        if now - _access_last.get(email, 0) < 120:
            return
        _access_last[email] = now
        db = SessionLocal()
        try:
            u = db.query(DBUserAccess).filter_by(email=email).first()
            if not u:
                u = DBUserAccess(email=email, name=info.get("name"), first_seen=datetime.utcnow(), hits=0)
                db.add(u)
            u.name = info.get("name") or u.name
            u.last_seen = datetime.utcnow()
            u.hits = (u.hits or 0) + 1
            db.commit()
        finally:
            db.close()
    except Exception:
        pass


class AuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        if request.method == "OPTIONS":
            return await call_next(request)

        path = request.url.path

        if _is_public(path):
            return await call_next(request)

        # Если авторизация не настроена (импорт упал) — пропускаем всё, не блокируем сервис
        if not AUTH_AVAILABLE:
            return await call_next(request)

        # Chrome-расширение
        if _is_extension_path(path):
            if request.headers.get("X-Extension-Key") == EXTENSION_API_KEY:
                return await call_next(request)

        # Bearer JWT (Google)
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            try:
                info = verify_google_token(auth_header[7:])
                request.state.user = info
                _record_access(info)
                return await call_next(request)
            except Exception as e:
                return JSONResponse(status_code=401, content={"error": f"Auth failed: {str(e)[:200]}"})

        return JSONResponse(status_code=401, content={"error": "Authentication required"})


app.add_middleware(AuthMiddleware)


@app.get("/auth-config")
def auth_config():
    return {
        "google_client_id": GOOGLE_CLIENT_ID,
        "allowed_domains":  sorted(ALLOWED_DOMAINS),
        "auth_enabled":     AUTH_AVAILABLE,
    }

# Dashboard static files
DASHBOARD_DIR = os.path.join(os.path.dirname(__file__), "dashboard")
if os.path.isdir(DASHBOARD_DIR):
    app.mount("/dashboard", StaticFiles(directory=DASHBOARD_DIR, html=True), name="dashboard")

# ── Загружаем базу знаний один раз при старте ───────────────────────────────
print("Загружаем базу знаний...")
KNOWLEDGE_BASE = load_knowledge_base()
EVALUATOR = Evaluator(KNOWLEDGE_BASE)
print("Готово. Сервер запущен на http://localhost:8000\n")


# ── Мастер-выключатель всех вызовов DeepSeek ────────────────────────────────
# Отключает ВСЕ походы в DeepSeek: перевод, топик+оценка, извлечение вопросов,
# семантическая группировка, детектор топиков. При выключенном флаге воркеры и
# эндпоинты ПРОПУСКАЮТ работу, оставляя записи в status='pending' (НЕ помечают
# пустыми) — после повторного включения бэклог до-обработается штатно.
# Выключено по умолчанию по запросу (ноя 2026). Включить обратно: env DEEPSEEK_ENABLED=1.
def _ds_on() -> bool:
    return os.getenv("DEEPSEEK_ENABLED", "0") == "1"


# ══════════════════════════════════════════════════════════════════════════════
#  ИМПОРТ РЕАЛЬНЫХ ОБРАЩЕНИЙ (CSV → conversations)
# ══════════════════════════════════════════════════════════════════════════════

def _parse_dttm(s: str):
    """Парсит дату-время в разных форматах → datetime. None если не получилось."""
    s = (s or "").strip()
    if not s:
        return None
    for fmt in (
        "%Y-%m-%d %H:%M:%S.%f",   # 2026-05-20 19:48:29.682
        "%Y-%m-%d %H:%M:%S",      # 2026-05-20 1:40:34
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def _parse_chat_text(raw: str):
    """CHAT_TEXT 'client | текст; agent | текст; ...' → [{role, text}].
    role нормализуется: client→customer, agent→agent."""
    turns = []
    if not raw or not raw.strip():
        return turns
    # Разбиваем по '; ' но аккуратно — реплики разделены '; ' с префиксом роли
    import re as _re
    # Находим границы по шаблону "(; )?(client|agent) | "
    parts = _re.split(r";\s*(?=(?:client|agent)\s*\|)", raw)
    for p in parts:
        p = p.strip()
        if "|" not in p:
            continue
        role_raw, _, text = p.partition("|")
        role_raw = role_raw.strip().lower()
        text = text.strip()
        if not text:
            continue
        role = "customer" if role_raw == "client" else "agent"
        turns.append({"role": role, "text": text})
    return turns


def _apply_transcript(conv, turns):
    """Обновляет реплики существующего обращения, сохраняя уже готовые переводы.

    Возвращает True, если что-то изменилось. Если порядок и тексты совпадают, строка
    не трогается — повторный импорт того же окна остаётся безвредным.
    """
    old = conv.transcript or []
    if [(t.get("role"), t.get("text")) for t in old] == [(t.get("role"), t.get("text")) for t in turns]:
        return False
    en = {}
    for t in old:
        if t.get("text_en"):
            en.setdefault((t.get("role"), (t.get("text") or "").strip()), t["text_en"])
    fresh = []
    for t in turns:
        n = {"role": t["role"], "text": t["text"]}
        carried = en.get((t["role"], t["text"].strip()))
        if carried:
            n["text_en"] = carried
        fresh.append(n)
    conv.transcript = fresh
    return True


_BAD_CUSTOMER_IDS = {"", "<nil>", "nil", "null", "none", "n/a", "na", "-"}


def clean_customer_id(v):
    """Плейсхолдеры (<nil>, null, пусто) → None, чтобы не склеивать чаты «без клиента»."""
    v = (v or "").strip()
    return None if v.lower() in _BAD_CUSTOMER_IDS else v


# ── Управляемый словарь топиков (таксономия v1.2) ───────────────────────────
_TOPICS_CACHE = {"data": None}


def load_topics(force: bool = False) -> list:
    """Активные топики из БД (кэш). [{slug, name_en, name_es, category, description}]."""
    if _TOPICS_CACHE["data"] is not None and not force:
        return _TOPICS_CACHE["data"]
    db = SessionLocal()
    try:
        rows = db.query(DBTopic).filter_by(status="active").order_by(DBTopic.sort_order).all()
        data = [{
            "slug": t.slug, "name_en": t.name_en, "name_es": t.name_es,
            "category": t.category, "description": t.description,
        } for t in rows]
    finally:
        db.close()
    _TOPICS_CACHE["data"] = data
    return data


def invalidate_topics_cache():
    _TOPICS_CACHE["data"] = None


def topic_names(slug: str):
    """(name_en, name_es) по slug — для обратной совместимости полей topic/topic_es."""
    for t in load_topics():
        if t["slug"] == slug:
            return t["name_en"], t["name_es"]
    return None, None


def _topic_fewshot(max_per_topic: int = 2, max_total: int = 40) -> str:
    """Подтверждённые человеком примеры (topic_source='human') как few-shot-якоря.
    Берём первую реплику клиента из транскрипта — короткий пример границы топика."""
    db = SessionLocal()
    try:
        rows = (db.query(DBConversation)
                  .filter(DBConversation.topic_source == "human",
                          DBConversation.topic_slug.isnot(None))
                  .order_by(desc(DBConversation.imported_at))
                  .limit(400).all())
    except Exception:
        rows = []
    finally:
        db.close()
    per = {}
    out = []
    for c in rows:
        if len(out) >= max_total:
            break
        if per.get(c.topic_slug, 0) >= max_per_topic:
            continue
        first_cust = next((t.get("text") for t in (c.transcript or [])
                           if t.get("role") == "customer" and t.get("text")), None)
        if not first_cust:
            continue
        per[c.topic_slug] = per.get(c.topic_slug, 0) + 1
        out.append(f'- {c.topic_slug}: "{first_cust[:120]}"')
    return "\n".join(out)


def classify_and_evaluate_conversation(transcript: list) -> dict:
    """Один вызов DeepSeek: топик ИЗ СЛОВАРЯ + атрибуты + оценка по базе знаний.
    transcript — [{role:'customer'/'agent', text}]."""
    if not transcript:
        return {}
    lines = []
    for t in transcript:
        if not t.get("text"):
            continue
        speaker = "Cliente" if t["role"] == "customer" else "Agente de soporte"
        lines.append(f"{speaker}: {t['text']}")
    convo = "\n".join(lines)

    topics = load_topics()
    catalog = "\n".join(f"- {t['slug']} | {t['name_en']} | {t['description']}" for t in topics)
    fewshot = _topic_fewshot()
    fewshot_block = f"\nEJEMPLOS CONFIRMADOS (slug: primera frase del cliente):\n{fewshot}\n" if fewshot else ""

    prompt = f"""Eres un evaluador de calidad de soporte de Banco Plata (cuentas de negocio PFAE y Persona Moral/Empresa).

BASE DE CONOCIMIENTOS OFICIAL:
{KNOWLEDGE_BASE}

CATÁLOGO DE TEMAS (elige EXACTAMENTE UNO por su slug; si nada encaja usa "proc_other"):
{catalog}
{fewshot_block}
CONVERSACIÓN REAL ENTRE CLIENTE Y AGENTE:
{convo}

Tareas:
1. topic_slug: el TEMA principal del contacto del CLIENTE — un slug del catálogo (o "proc_other").
2. product_line: "PFAE", "PM" o "NA" si no se distingue.
3. direction: "outbound" si el contacto lo inició el banco (campaña, "intenté llamarte", reposición, push); si no "inbound".
4. topic_confidence: 0.0-1.0.
5. Evalúa al agente (1-10 cada uno): precision (info correcta según la base), language (español correcto), protocol (flujo correcto), completeness (resolvió), empathy (profesional).

Responde SOLO con JSON válido, sin markdown:
{{"topic_slug": "<slug>", "product_line": "<PFAE|PM|NA>", "direction": "<inbound|outbound>", "topic_confidence": <0-1>, "score": <1-10>, "breakdown": {{"precision": <1-10>, "language": <1-10>, "protocol": <1-10>, "completeness": <1-10>, "empathy": <1-10>}}, "explanation": "<2-3 sentences in English>", "critical_error": <true|false>, "resolved": <true|false>}}

critical_error = true solo si el agente dio información factualmente incorrecta sobre productos PFAE/PyME."""

    try:
        resp = EVALUATOR_CLIENT.chat.completions.create(
            model="deepseek-chat",
            messages=[{"role": "user", "content": prompt}],
            max_tokens=500,
            temperature=0.3,
        )
        content = (resp.choices[0].message.content or "").strip()
        content = re.sub(r"^```json\s*", "", content)
        content = re.sub(r"\s*```$", "", content)
        result = json.loads(content)
        # Валидация slug: неизвестный → proc_other
        valid = {t["slug"] for t in topics}
        if result.get("topic_slug") not in valid:
            result["topic_slug"] = "proc_other"
        return result
    except Exception as e:
        print(f"[classify_eval] error: {e}")
        return {}

# --- Эндпоинты ---

@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/admin/translate-test")
def translate_test(text: str = "Hola, ¿cómo estás?"):
    """Синхронный тест перевода — возвращает результат прямо в ответе."""
    import traceback
    has_key = bool(os.getenv("DEEPSEEK_API_KEY"))
    if not _ds_on():
        return {"disabled": True, "note": "DeepSeek отключён (DEEPSEEK_ENABLED!=1)."}
    try:
        result = translate_to_english(text)
        out = {
            "has_deepseek_key": has_key,
            "input": text,
            "output": result,
            "success": result is not None,
        }
        if result is None and has_key:
            # translate_to_english глотает исключение и возвращает None — повторяем вызов
            # напрямую, чтобы в ответе была настоящая причина (баланс, ключ, лимит).
            from translate import _client, MODEL
            try:
                _client.chat.completions.create(
                    model=MODEL,
                    messages=[{"role": "user", "content": text}],
                    max_tokens=16,
                )
                out["diagnosis"] = "direct call succeeded — проблема не в провайдере"
            except Exception as de:
                out["diagnosis"] = f"{type(de).__name__}: {de}"
                out["status_code"] = getattr(de, "status_code", None)
        return out
    except Exception as e:
        return {
            "has_deepseek_key": has_key,
            "error": f"{type(e).__name__}: {e}",
            "traceback": traceback.format_exc(),
        }


# ══════════════════════════════════════════════════════════════════════════════
#  РЕАЛЬНЫЕ ОБРАЩЕНИЯ — импорт, обработка, выдача
# ══════════════════════════════════════════════════════════════════════════════

@app.get("/admin/customer-stats")
def customer_stats(min_tasks: int = 2):
    """Показывает клиентов с несколькими обращениями (>=min_tasks)."""
    db = SessionLocal()
    try:
        rows = db.query(DBConversation).filter(DBConversation.customer_id.isnot(None)).all()
        from collections import defaultdict
        by_cust = defaultdict(list)
        for r in rows:
            by_cust[r.customer_id].append(r)
        multi = [(cid, convs) for cid, convs in by_cust.items() if len(convs) >= min_tasks]
        multi.sort(key=lambda x: -len(x[1]))

        return {
            "total_customers":         len(by_cust),
            "customers_with_multiple": len(multi),
            "total_repeat_conversations": sum(len(c) for _, c in multi),
            "top": [
                {
                    "customer_id": cid,
                    "task_count":  len(convs),
                    "chats": sum(1 for c in convs if c.type == "chat"),
                    "calls": sum(1 for c in convs if c.type == "call"),
                    "topics": sorted(set(c.topic for c in convs if c.topic))[:10],
                    "first":  min((c.created_at for c in convs if c.created_at), default=None).isoformat() if any(c.created_at for c in convs) else None,
                    "last":   max((c.created_at for c in convs if c.created_at), default=None).isoformat() if any(c.created_at for c in convs) else None,
                    "task_ids": [c.id for c in convs],
                }
                for cid, convs in multi[:30]
            ],
        }
    finally:
        db.close()


@app.get("/admin/crawl-runs")
def crawl_runs(limit: int = 30):
    """История запусков ночного парсера базы знаний."""
    db = SessionLocal()
    try:
        runs = db.query(DBCrawlRun).order_by(desc(DBCrawlRun.started_at)).limit(limit).all()
        active = db.query(DBDocument).filter(DBDocument.removed_at.is_(None)).count()
        removed = db.query(DBDocument).filter(DBDocument.removed_at.isnot(None)).count()
        return {
            "docs_active": active,
            "docs_removed": removed,
            "runs": [
                {
                    "id": r.id,
                    "started_at": r.started_at.isoformat() if r.started_at else None,
                    "finished_at": r.finished_at.isoformat() if r.finished_at else None,
                    "status": r.status,
                    "pages_total": r.pages_total,
                    "chars_total": r.chars_total,
                    "tables_total": r.tables_total,
                    "pages_added": r.pages_added,
                    "pages_updated": r.pages_updated,
                    "pages_removed": r.pages_removed,
                    "error_text": r.error_text,
                    "changes": r.log or [],
                }
                for r in runs
            ],
        }
    finally:
        db.close()


@app.get("/admin/kb-documents")
def kb_documents(with_text: int = 0):
    """Текущий список документов базы знаний. with_text=1 — вместе с текстом (markdown):
    нужен внешнему оценщику, которому оценка идёт по той же базе, что и у сервера."""
    db = SessionLocal()
    try:
        docs = db.query(DBDocument).order_by(DBDocument.slug).all()
        return {
            "total": len(docs),
            "documents": [
                {
                    "slug": d.slug,
                    "title": d.title,
                    "url": d.url,
                    "chars": len(d.markdown or ""),
                    "updated_at": d.updated_at.isoformat() if d.updated_at else None,
                    "last_seen": d.last_seen.isoformat() if d.last_seen else None,
                    "removed_at": d.removed_at.isoformat() if d.removed_at else None,
                    **({"markdown": d.markdown or ""} if with_text else {}),
                }
                for d in docs
            ],
        }
    finally:
        db.close()


class KBDoc(BaseModel):
    url: str
    slug: Optional[str] = None
    title: Optional[str] = None
    markdown: str = ""


class KBUpload(BaseModel):
    documents: List[KBDoc]
    apply_removals: bool = False
    min_pages: int = 33


@app.post("/admin/kb-documents")
def kb_documents_upload(payload: KBUpload):
    """Заливка страниц базы знаний, спарсенных на стороне клиента.

    Нужна потому, что сайт КБ (Google Sites на домене dif.tech) закрыт корпоративной
    авторизацией: серверный краул туда не пускают и собирает 0 страниц, а клиент
    с живой сессией — собирает. Семантика та же, что у ночного краула: upsert по url
    через kb_import.apply_documents, апдейт только при смене content_hash.

    apply_removals=True помечает пропавшие страницы removed — но лишь если пришло
    не меньше min_pages страниц, чтобы неполная выгрузка не обнулила базу.
    """
    from kb_import import apply_documents, filter_records

    records = [d.dict() for d in payload.documents]
    kept = filter_records(records)
    apply_removals = bool(payload.apply_removals) and len(kept) >= int(payload.min_pages)

    db = SessionLocal()
    try:
        started = datetime.utcnow()
        res = apply_documents(db, records, apply_removals=apply_removals)
        # Пишем запуск в crawl_runs, чтобы вкладка Knowledge Base показывала
        # реальную дату обновления, а не последний пустой серверный краул.
        db.add(DBCrawlRun(
            started_at=started,
            finished_at=datetime.utcnow(),
            status="success" if apply_removals or not payload.apply_removals else "partial",
            pages_total=len(kept),
            chars_total=sum(len(r.get("markdown") or "") for r in kept),
            pages_added=res.get("added", 0),
            pages_updated=res.get("updated", 0),
            pages_removed=res.get("removed", 0),
            error_text=None if apply_removals or not payload.apply_removals
                       else f"client upload: {len(kept)} pages < min_pages={payload.min_pages}, removals skipped",
            log=(res.get("changes") or [])[:500],
        ))
        db.commit()
    except Exception as e:
        db.rollback()
        return JSONResponse({"error": f"{type(e).__name__}: {e}"}, status_code=500)
    finally:
        db.close()

    res["received"] = len(records)
    res["kept_after_filter"] = len(kept)
    res["removals_applied"] = apply_removals
    if payload.apply_removals and not apply_removals:
        res["note"] = f"removals skipped: {len(kept)} pages < min_pages={payload.min_pages}"
    res["changes"] = res.get("changes", [])[:200]
    return res


# ---------------- История KB: оценка чата по версии базы на дату чата ----------------

def _parse_at(at: str) -> datetime:
    """'2026-11-05' или ISO-время. Время понимается как конец своей точности: голая дата =
    конец дня, 'HH:MM' = конец минуты, 'HH:MM:SS' = конец секунды. Иначе снимок по метке из
    /admin/kb-versions (минуты) не видел бы правки, записанные позже в ту же минуту."""
    at = (at or "").strip().replace("Z", "").split("+")[0]
    t = datetime.fromisoformat(at)
    if len(at) == 10:
        return t + timedelta(days=1) - timedelta(microseconds=1)
    if len(at) == 16:
        return t + timedelta(minutes=1) - timedelta(microseconds=1)
    if len(at) == 19:
        return t + timedelta(seconds=1) - timedelta(microseconds=1)
    return t


def _kb_key(url: str) -> str:
    """Одна статья = одна линия истории, даже если адрес переписали (03.11: декодирование,
    без ?authuser=0, хвостовой слэш)."""
    from urllib.parse import unquote
    u = unquote(url or "").replace("?authuser=0", "").replace("&authuser=0", "")
    return u.rstrip("/").lower()


@app.get("/admin/kb-versions")
def kb_versions_timeline():
    """Моменты, когда менялась KB (с точностью до минуты), и сколько страниц сменилось.
    Клиент по created_at чата выбирает последний момент не позже чата и берёт его снимок."""
    db = SessionLocal()
    try:
        rows = db.query(DBDocumentVersion.valid_from, DBDocumentVersion.source,
                        DBDocumentVersion.removed).all()
        by = {}
        for vf, src, rm in rows:
            k = vf.strftime("%Y-%m-%dT%H:%M")
            e = by.setdefault(k, {"valid_from": k, "pages": 0, "removed": 0, "sources": {}})
            e["removed" if rm else "pages"] += 1
            e["sources"][src] = e["sources"].get(src, 0) + 1
        return {"total_versions": len(rows), "timeline": [by[k] for k in sorted(by)]}
    finally:
        db.close()


def _kb_state(db, at: datetime):
    """Состояние KB на момент at: {url: version}. exact=False, если at раньше всей истории —
    тогда берём самый ранний известный текст страниц, но только тех, что уже были на сайте
    (documents.first_seen <= at)."""
    from kb_import import SKIP_SLUGS
    vers = (db.query(DBDocumentVersion)
              .filter(DBDocumentVersion.valid_from <= at)
              .order_by(DBDocumentVersion.url, DBDocumentVersion.valid_from, DBDocumentVersion.id).all())
    state = {}
    for v in vers:
        state[_kb_key(v.url)] = v
    exact = bool(state)
    # метка версии считает и удаления: после снятия страницы набор другой, метка тоже
    last_change = max((v.valid_from for v in state.values()), default=None)
    if not exact:
        # по slug, а не по url: 03.11 часть url переписали (декодирование, без ?authuser=0),
        # у новых строк first_seen свежий, у старых — настоящий
        first_seen = {}
        for slug, fs in db.query(DBDocument.slug, DBDocument.first_seen).all():
            if fs and (slug not in first_seen or fs < first_seen[slug]):
                first_seen[slug] = fs
        earliest = (db.query(DBDocumentVersion).filter(DBDocumentVersion.removed == 0)
                      .order_by(DBDocumentVersion.url, desc(DBDocumentVersion.valid_from),
                                desc(DBDocumentVersion.id)).all())
        for v in earliest:                       # по убыванию: в state остаётся самая ранняя версия
            fs = first_seen.get(v.slug)
            if fs is None or fs <= at:
                state[_kb_key(v.url)] = v
    internal = {_kb_key(d.url) for d in db.query(DBDocument.url).filter(DBDocument.internal == 1).all()}
    docs = [v for u, v in state.items()
            if not v.removed and u not in internal and (v.slug or "") not in SKIP_SLUGS]
    return docs, exact, last_change


@app.get("/admin/kb-snapshot")
def kb_snapshot(at: str, with_text: int = 1):
    """KB на момент at (дата = конец дня, или ISO-время). version — метка, которую
    оценщик пишет в evaluation.kb_version; exact=false — чат старше всей истории KB,
    взят самый ранний известный текст страниц, существовавших на ту дату."""
    t = _parse_at(at)
    db = SessionLocal()
    try:
        docs, exact, last_change = _kb_state(db, t)
        if not docs:
            return {"version": None, "exact": False, "documents": []}
        vmax = last_change if exact else max(v.valid_from for v in docs)
        version = "kb@" + vmax.strftime("%Y-%m-%dT%H:%M")
        if not exact:
            version += "~" + t.strftime("%Y-%m-%d")
        return {
            "version": version, "exact": exact, "at": t.isoformat(), "pages": len(docs),
            "documents": [{"url": v.url, "slug": v.slug, "title": v.title,
                           "valid_from": v.valid_from.isoformat(), "source": v.source,
                           **({"markdown": v.markdown or ""} if with_text else {})}
                          for v in sorted(docs, key=lambda x: x.slug or "")],
        }
    finally:
        db.close()


class KBVersionsUpload(BaseModel):
    valid_from: str
    documents: List[KBDoc]
    full: bool = True            # полный снимок сайта: пропавшие на ту дату страницы помечаются removed
    source: str = "backfill"


@app.post("/admin/kb-versions")
def kb_versions_backfill(payload: KBVersionsUpload):
    """Досыпать в историю старый снимок KB (например, сохранённую выгрузку сайта).
    Текущие documents не трогает. Страница пишется, только если её текст отличается от
    версии, действовавшей на valid_from, так что повторная заливка ничего не дублирует."""
    from kb_import import filter_records, _hash
    t = _parse_at(payload.valid_from)
    records = filter_records([d.dict() for d in payload.documents])
    db = SessionLocal()
    try:
        cur = {}
        for v in (db.query(DBDocumentVersion).filter(DBDocumentVersion.valid_from <= t)
                    .order_by(DBDocumentVersion.valid_from, DBDocumentVersion.id).all()):
            cur[_kb_key(v.url)] = v
        added = same = removed = 0
        seen = set()
        for r in records:
            seen.add(_kb_key(r["url"]))
            h = _hash(r.get("markdown", ""))
            v = cur.get(_kb_key(r["url"]))
            if v is not None and not v.removed and v.content_hash == h:
                same += 1
                continue
            db.add(DBDocumentVersion(url=r["url"], slug=r.get("slug"), title=r.get("title"),
                                     markdown=r.get("markdown", ""), content_hash=h, valid_from=t,
                                     removed=0, source=payload.source))
            added += 1
        if payload.full:
            for u, v in cur.items():
                if u not in seen and not v.removed:
                    db.add(DBDocumentVersion(url=u, slug=v.slug, title=v.title, valid_from=t,
                                             removed=1, source=payload.source))
                    removed += 1
        db.commit()
        return {"ok": True, "valid_from": t.isoformat(), "received": len(payload.documents),
                "kept_after_filter": len(records), "added": added, "unchanged": same, "removed": removed}
    except Exception as e:
        db.rollback()
        return JSONResponse({"error": f"{type(e).__name__}: {e}"}, status_code=500)
    finally:
        db.close()


@app.post("/admin/kb-versions/seed")
def kb_versions_seed():
    """Один раз при включении истории: текущий текст каждой страницы становится версией
    с valid_from = documents.updated_at. Пропускаем страницу, только если её действующая версия
    в истории и есть этот текст."""
    db = SessionLocal()
    try:
        latest = {}
        for v in (db.query(DBDocumentVersion)
                    .order_by(DBDocumentVersion.valid_from, DBDocumentVersion.id).all()):
            latest[_kb_key(v.url)] = v
        added = 0
        for d in db.query(DBDocument).filter(DBDocument.removed_at.is_(None)).all():
            v = latest.get(_kb_key(d.url))
            # пропускаем, только если действующая сейчас версия и есть этот текст;
            # совпадение с давней версией (текст вернули) или снятая страница — пишем заново
            if v is not None and not v.removed and v.content_hash == d.content_hash:
                continue
            vf = d.updated_at or datetime.utcnow()
            if v is not None and vf <= v.valid_from:   # иначе более поздняя строка перекроет текущий текст
                vf = v.valid_from + timedelta(microseconds=1)
            db.add(DBDocumentVersion(url=d.url, slug=d.slug, title=d.title, markdown=d.markdown,
                                     content_hash=d.content_hash, valid_from=vf,
                                     removed=0, source="seed"))
            added += 1
        db.commit()
        return {"ok": True, "added": added}
    finally:
        db.close()


@app.get("/admin/scores-export")
def scores_export(from_date: str = "2024-01-01", to_date: Optional[str] = None,
                  queues: Optional[str] = "pyme", limit: int = 200000):
    """Оценённые обращения без текста: id, дата, оценка, кто оценил, по какой версии KB.
    Нужна, чтобы посчитать, какие оценки сделаны не по KB на дату чата."""
    db = SessionLocal()
    try:
        q = (db.query(DBConversation.id, DBConversation.created_at, DBConversation.avg_score,
                      DBConversation.evaluation)
               .filter(DBConversation.avg_score.isnot(None), DBConversation.merged_into.is_(None),
                       DBConversation.created_at >= datetime.fromisoformat(from_date)))
        if to_date:
            q = q.filter(DBConversation.created_at <= _parse_at(to_date))
        q = _apply_queue_filter(q, ",".join(PYME_QUEUES) if queues == "pyme" else queues)
        out = []
        for cid, ca, sc, ev in q.order_by(DBConversation.created_at).limit(limit).all():
            ev = ev or {}
            out.append({"id": cid, "created_at": ca.isoformat() if ca else None, "score": sc,
                        "source": ev.get("source") or "server", "kb_version": ev.get("kb_version"),
                        "critical_error": bool(ev.get("critical_error"))})
        return {"count": len(out), "items": out}
    finally:
        db.close()


@app.post("/admin/conversations-text")
async def conversations_text(request: Request):
    """Диалоги по списку id (для переоценки): {"ids": [...]} -> id, created_at, topic_slug, turns."""
    body = await request.json()
    ids = [str(i) for i in (body.get("ids") or [])][:2000]
    db = SessionLocal()
    try:
        rows = db.query(DBConversation).filter(DBConversation.id.in_(ids)).all()
        return {"items": [{"id": c.id, "type": c.type, "topic_slug": c.topic_slug,
                           "created_at": c.created_at.isoformat() if c.created_at else None,
                           "turns": [{"role": t.get("role"), "text": t.get("text")}
                                     for t in (c.transcript or []) if (t.get("text") or "").strip()]}
                          for c in rows]}
    finally:
        db.close()


class AckIn(BaseModel):
    case_key: str
    acked: bool = True
    acked_by: Optional[str] = None


@app.get("/case-acks")
def case_acks_list():
    """Отметки «разобрано» со страницы Long Cases — общие на команду."""
    db = SessionLocal()
    try:
        rows = db.query(DBCaseAck).all()
        return {"acks": {r.case_key: {"by": r.acked_by,
                                      "at": r.acked_at.isoformat() if r.acked_at else None}
                         for r in rows}}
    finally:
        db.close()


@app.post("/case-acks")
def case_acks_set(payload: AckIn):
    """Поставить или снять отметку. Ключ — идентификатор клиента, он переживает пересборку."""
    db = SessionLocal()
    try:
        row = db.query(DBCaseAck).filter_by(case_key=payload.case_key).first()
        if payload.acked:
            if row:
                row.acked_by = payload.acked_by or row.acked_by
                row.acked_at = datetime.utcnow()
            else:
                db.add(DBCaseAck(case_key=payload.case_key, acked_by=payload.acked_by))
        elif row:
            db.delete(row)
        db.commit()
        return {"ok": True, "case_key": payload.case_key, "acked": payload.acked}
    except Exception as e:
        db.rollback()
        return JSONResponse({"error": f"{type(e).__name__}: {e}"}, status_code=500)
    finally:
        db.close()


@app.post("/admin/kb-documents/purge-removed")
def kb_purge_removed(older_than_days: int = 0, dry_run: int = 1, duplicates_only: int = 1):
    """Физически удаляет документы, помеченные removed.

    Нужна после разовой заливки, где адреса пришли в процентной кодировке: исходные
    записи остались помеченными removed и дублируют активные. Мягкая пометка их не
    прячет из выгрузки, а API удаления у базы знаний не было.
    По умолчанию только считает: удаление требует dry_run=0.
    """
    from datetime import timedelta as _td
    db = SessionLocal()
    try:
        q = db.query(DBDocument).filter(DBDocument.removed_at.isnot(None))
        if older_than_days:
            q = q.filter(DBDocument.removed_at < datetime.utcnow() - _td(days=older_than_days))
        rows = q.all()
        if duplicates_only:
            # Удаляем только тени: ту же страницу, которая уже лежит активной под другим
            # написанием адреса (процентная кодировка). Страницы, реально пропавшие с сайта,
            # остаются помеченными — это история, а не мусор.
            from urllib.parse import unquote
            def key(u):
                return unquote(u or "").rstrip("/").lower()
            active = {key(d.url) for d in db.query(DBDocument).filter(DBDocument.removed_at.is_(None)).all()}
            rows = [r for r in rows if key(r.url) in active]
        sample = [{"url": r.url, "removed_at": r.removed_at.isoformat() if r.removed_at else None}
                  for r in rows[:20]]
        if dry_run:
            return {"dry_run": True, "duplicates_only": bool(duplicates_only),
                    "would_delete": len(rows), "sample": sample}
        for r in rows:
            db.delete(r)
        db.commit()
        return {"dry_run": False, "deleted": len(rows), "sample": sample}
    except Exception as e:
        db.rollback()
        return JSONResponse({"error": f"{type(e).__name__}: {e}"}, status_code=500)
    finally:
        db.close()


@app.post("/admin/reload-knowledge")
def reload_knowledge():
    """Перечитывает базу знаний из БД (зовётся после успешного ночного краула)."""
    global KNOWLEDGE_BASE, EVALUATOR
    KNOWLEDGE_BASE = load_knowledge_base()
    EVALUATOR = Evaluator(KNOWLEDGE_BASE)
    return {"ok": True, "chars": len(KNOWLEDGE_BASE)}


@app.post("/admin/pull-runs")
async def create_pull_run(request: Request):
    """Принимает сводку одной ночной выгрузки чатов (от pull_chats.py) и логирует её."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    db = SessionLocal()
    try:
        run = DBPullRun(
            started_at=_parse_dttm(body.get("started_at")) or datetime.utcnow(),
            finished_at=_parse_dttm(body.get("finished_at")) or datetime.utcnow(),
            status=(body.get("status") or "failed"),
            source=(body.get("source") or "launchd"),
            date_from=body.get("date_from"),
            date_to=body.get("date_to"),
            rows_exported=int(body.get("rows_exported") or 0),
            imported=int(body.get("imported") or 0),
            skipped_duplicates=int(body.get("skipped_duplicates") or 0),
            skipped_empty=int(body.get("skipped_empty") or 0),
            processed=int(body.get("processed") or 0),
            remaining=int(body.get("remaining") or 0),
            error_text=body.get("error_text"),
        )
        db.add(run)
        db.commit()
        return {"ok": True, "id": run.id}
    except Exception as e:
        db.rollback()
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}
    finally:
        db.close()


@app.get("/admin/pull-runs")
def list_pull_runs(limit: int = 30):
    """История ночных выгрузок чатов для дашборда."""
    db = SessionLocal()
    try:
        runs = (db.query(DBPullRun)
                  .order_by(DBPullRun.started_at.desc())
                  .limit(limit).all())
        return {"runs": [{
            "id": r.id,
            "started_at": r.started_at.isoformat() if r.started_at else None,
            "finished_at": r.finished_at.isoformat() if r.finished_at else None,
            "status": r.status,
            "source": r.source,
            "date_from": r.date_from,
            "date_to": r.date_to,
            "rows_exported": r.rows_exported,
            "imported": r.imported,
            "skipped_duplicates": r.skipped_duplicates,
            "skipped_empty": r.skipped_empty,
            "processed": r.processed,
            "remaining": r.remaining,
            "error_text": r.error_text,
        } for r in runs]}
    finally:
        db.close()


@app.post("/admin/import-csv")
async def import_csv(request: Request):
    """Принимает сырой CSV-текст в теле запроса, парсит, создаёт строки conversations
    со status='pending'. AI-обработка — отдельным эндпоинтом.

    `?update=transcript` дополнительно обновляет реплики у уже импортированных обращений.
    Это нужно потому, что выгрузка из хранилища долго сортировала реплики по `event_dttm` —
    времени загрузки строки, а не отправки сообщения, — и диалог приезжал блоками: сначала
    все реплики клиента, потом все реплики оператора. Без этого режима исправленный порядок
    виден только у новых обращений, а всё уже залитое остаётся перемешанным.

    Переводы при обновлении не теряются: `text_en` переносится на реплику с той же ролью и
    тем же текстом. Переупорядочивание тем и ограничивается — набор реплик тот же, меняется
    только их порядок, поэтому перевод находится для каждой. Реплика, которой в старом
    диалоге не было, остаётся без `text_en` и переводится обычным ходом.
    Оценки, топики и прочий разбор не трогаются."""
    import csv
    import io

    raw = (await request.body()).decode("utf-8", errors="replace")
    if not raw.strip():
        return {"error": "Empty body"}

    cohort = (request.query_params.get("cohort") or "").strip() or None
    update_transcript = (request.query_params.get("update") or "").strip().lower() in ("transcript", "1", "true")

    reader = csv.DictReader(io.StringIO(raw))
    db = SessionLocal()
    created, skipped_empty, skipped_dup = 0, 0, 0
    tagged = 0
    retranscribed = 0
    try:
        for row in reader:
            task_id = (row.get("TASK_ID") or "").strip()
            if not task_id:
                continue
            chat_text = row.get("CHAT_TEXT") or ""
            turns = _parse_chat_text(chat_text)
            if not turns:
                skipped_empty += 1
                continue
            existing = db.query(DBConversation).filter_by(id=task_id).first()
            if existing:
                # Дозаполняем даты если их не было (например битый парсинг в прошлый раз)
                if existing.created_at is None:
                    existing.created_at = _parse_dttm(row.get("CREATED_DTTM"))
                if existing.in_progress_at is None:
                    existing.in_progress_at = _parse_dttm(row.get("IN_PROGRESS_DTTM"))
                if existing.closed_at is None:
                    existing.closed_at = _parse_dttm(row.get("CLOSED_DTTM"))
                # Тегируем существующее обращение меткой выборки (если задана и ещё не стоит)
                if cohort and existing.cohort != cohort:
                    existing.cohort = cohort
                    tagged += 1
                if update_transcript and _apply_transcript(existing, turns):
                    retranscribed += 1
                skipped_dup += 1
                continue

            queue = (row.get("QUEUE_NAME") or "").strip()
            conv_type = "call" if "call" in queue.lower() else "chat"

            # Имя оператора — из первой реплики агента
            agent_name = None
            for t in turns:
                if t["role"] == "agent":
                    agent_name = detect_agent_name(t["text"])
                    if agent_name:
                        break

            db.add(DBConversation(
                id=task_id,
                type=conv_type,
                queue_name=queue,
                customer_id=clean_customer_id(row.get("CUSTOMERID")),
                agent_name=agent_name,
                created_at=_parse_dttm(row.get("CREATED_DTTM")),
                in_progress_at=_parse_dttm(row.get("IN_PROGRESS_DTTM")),
                closed_at=_parse_dttm(row.get("CLOSED_DTTM")),
                transcript=turns,
                status="pending",
                cohort=cohort,
            ))
            created += 1
        db.commit()
    except Exception as e:
        db.rollback()
        return {"error": f"{type(e).__name__}: {e}"}
    finally:
        db.close()

    return {
        "imported": created,
        "skipped_empty_text": skipped_empty,
        "skipped_duplicates": skipped_dup,
        "updated_transcripts": retranscribed,
        "tagged_cohort": tagged,
        "cohort": cohort,
        "note": "Run POST /admin/process-conversations to translate + score them.",
    }


def _process_one_conversation(conv_id: str):
    """Переводит turn'ы + классифицирует топик + оценивает одно обращение."""
    from sqlalchemy.orm.attributes import flag_modified
    db = SessionLocal()
    try:
        c = db.query(DBConversation).filter_by(id=conv_id).first()
        if not c or not c.transcript:
            return False

        # Перевод реплик
        transcript = list(c.transcript)
        all_translated = True
        attempted = translated = 0
        for turn in transcript:
            if turn.get("text") and not turn.get("text_en"):
                attempted += 1
                t_en = translate_to_english(turn["text"])
                if t_en:
                    turn["text_en"] = t_en
                    translated += 1
                else:
                    all_translated = False
        if attempted and not translated:
            # сервис перевода не отвечает: ничего не коммитим, диалог остаётся pending,
            # воркер/батч получают False и делают паузу вместо бесконечного перебора
            return False
        c.transcript = transcript
        flag_modified(c, "transcript")

        # Топик + оценка одним вызовом
        result = classify_and_evaluate_conversation(transcript)
        if result:
            slug = result.get("topic_slug")
            # Авторазметка НЕ перетирает ручную метку человека
            if slug and c.topic_source != "human":
                c.topic_slug = slug
                c.topic_source = "llm"
                c.topic_confidence = result.get("topic_confidence")
                c.product_line = result.get("product_line")
                c.direction = result.get("direction")
                name_en, name_es = topic_names(slug)
                c.topic = name_en or c.topic
                c.topic_es = name_es or c.topic_es
            c.avg_score = result.get("score")
            c.summary   = result.get("explanation")
            c.evaluation = result

        # «done» означает «обработано», а не «переведено». Раньше статус зависел только от
        # перевода: если классификатор возвращал пустоту, диалог всё равно помечался done и
        # больше не переобрабатывался — тема, product_line, direction и avg_score оставались
        # пустыми навсегда и молча. Так накопилось 7 876 обращений со статусом done без темы.
        c.status = "done" if (all_translated and result) else "pending"
        if all_translated and not result:
            print(f"[process-conv] {conv_id}: классификация не вернула результат, оставляем pending")
        db.commit()
        return True
    except Exception as e:
        print(f"[process-conv] {conv_id}: {e}")
        db.rollback()
        try:
            c = db.query(DBConversation).filter_by(id=conv_id).first()
            if c:
                c.status = "failed"
                db.commit()
        except Exception:
            pass
        return False
    finally:
        db.close()


@app.post("/admin/process-conversations")
def process_conversations(batch: int = 5):
    """Обрабатывает пачку pending-обращений (перевод + топик + оценка). Дёргать в цикле."""
    if not _ds_on():
        return {"disabled": True, "processed_this_batch": 0,
                "note": "DeepSeek отключён (DEEPSEEK_ENABLED!=1): обработка пропущена, записи остались pending."}
    db = SessionLocal()
    try:
        pending = db.query(DBConversation).filter_by(status="pending").limit(batch).all()
        ids = [c.id for c in pending]
    finally:
        db.close()

    processed = 0
    for cid in ids:
        if _process_one_conversation(cid):
            processed += 1

    db = SessionLocal()
    try:
        remaining = db.query(func.count(DBConversation.id)).filter_by(status="pending").scalar() or 0
    finally:
        db.close()

    return {"processed_this_batch": processed, "remaining_pending": remaining, "done": remaining == 0}


@app.post("/admin/requeue-incomplete-translations")
def requeue_incomplete_translations(dry_run: bool = True, limit: int = 0):
    """Находит done-диалоги, где перевод какой-то реплики так и не прошёл (text есть,
    text_en нет) — последствие старого поведения _process_one_conversation, которое
    закрывало диалог как done даже при ошибке translate_to_english() на части реплик.
    dry_run=True (по умолчанию) — только считает, ничего не меняет.
    dry_run=false — возвращает их в pending (не больше `limit`, 0 = все), чтобы
    /admin/process-conversations доперевёл только недостающие реплики."""
    db = SessionLocal()
    try:
        rows = db.query(DBConversation).filter_by(status="done").all()
        affected = [c for c in rows
                    if any(t.get("text") and not t.get("text_en") for t in (c.transcript or []))]
        requeued = 0
        if not dry_run:
            for c in (affected[:limit] if limit else affected):
                c.status = "pending"
                requeued += 1
            db.commit()
        return {"scanned_done": len(rows), "affected": len(affected),
                "requeued": requeued, "dry_run": dry_run}
    finally:
        db.close()


@app.get("/admin/untranslated-turns")
def untranslated_turns(limit: int = 0, offset: int = 0, status: Optional[str] = None,
                       since: Optional[str] = None):
    """Реплики без перевода (text есть, text_en нет) для внешнего перевода.
    limit=0 — только статистика (сколько диалогов/реплик/символов).
    limit>0 — первые `limit` диалогов начиная с `offset` (порядок по id),
    каждый как {id, status, turns:[{i, role, text}]} — только непереведённые реплики.
    status=done|pending — ограничить статусом (по умолчанию оба).
    since=YYYY-MM-DD — только диалоги с created_at не раньше этой даты."""
    db = SessionLocal()
    try:
        q = db.query(DBConversation).filter(DBConversation.transcript.isnot(None))
        if status:
            q = q.filter(DBConversation.status == status)
        if since:
            try:
                q = q.filter(DBConversation.created_at >= datetime.strptime(since, "%Y-%m-%d"))
            except ValueError:
                pass
        convs = 0; turns = 0; chars = 0; items = []
        skipped = 0
        for c in q.order_by(DBConversation.id).yield_per(500):
            missing = [(i, t) for i, t in enumerate(c.transcript or [])
                       if t.get("text") and not t.get("text_en")]
            if not missing:
                continue
            convs += 1
            turns += len(missing)
            chars += sum(len(t["text"]) for _, t in missing)
            if limit:
                if skipped < offset:
                    skipped += 1
                    continue
                if len(items) < limit:
                    items.append({"id": c.id, "status": c.status,
                                  "created_at": c.created_at.isoformat() if c.created_at else None,
                                  "turns": [{"i": i, "role": t.get("role"), "text": t["text"]}
                                            for i, t in missing]})
        return {"conversations": convs, "turns": turns, "chars": chars, "items": items}
    finally:
        db.close()


class TranslationItem(BaseModel):
    id: str
    turns: dict   # {"<index>": "<english text>"}


@app.post("/admin/translations")
def upload_translations(items: List[TranslationItem]):
    """Заливка готовых переводов: [{id, turns:{"3":"...", "7":"..."}}].
    Пишет text_en только в реплики, где его ещё нет (существующий перевод не трогает).
    Статус не меняет: done остаётся done; pending дальше обработает воркер
    (перевод уже на месте, останется классификация)."""
    db = SessionLocal()
    try:
        updated_convs = 0; updated_turns = 0; missing_ids = []
        for item in items:
            c = db.query(DBConversation).filter_by(id=item.id).first()
            if not c:
                missing_ids.append(item.id)
                continue
            transcript = list(c.transcript or [])
            changed = 0
            for k, en in item.turns.items():
                try:
                    i = int(k)
                except (TypeError, ValueError):
                    continue
                if 0 <= i < len(transcript) and transcript[i].get("text") \
                        and not transcript[i].get("text_en") and isinstance(en, str) and en.strip():
                    transcript[i] = dict(transcript[i], text_en=en.strip())
                    changed += 1
            if changed:
                c.transcript = transcript
                flag_modified(c, "transcript")
                updated_convs += 1
                updated_turns += changed
        db.commit()
        return {"received": len(items), "updated_conversations": updated_convs,
                "updated_turns": updated_turns, "missing_ids": missing_ids}
    finally:
        db.close()


# ══════════════════════════════════════════════════════════════════════════════
#  ТОПИКИ (управляемый словарь)
# ══════════════════════════════════════════════════════════════════════════════

def _editor_email(request: Request):
    u = getattr(request.state, "user", None)
    return u.get("email") if isinstance(u, dict) else None


@app.get("/topics")
def list_topics_endpoint(include_archived: bool = False):
    """Список топиков словаря + счётчики обращений (для дропдауна и банка топиков)."""
    db = SessionLocal()
    try:
        q = db.query(DBTopic)
        if not include_archived:
            q = q.filter(DBTopic.status == "active")
        topics = q.order_by(DBTopic.sort_order, DBTopic.id).all()
        counts = dict(db.query(DBConversation.topic_slug, func.count(DBConversation.id))
                        .filter(DBConversation.topic_slug.isnot(None))
                        .group_by(DBConversation.topic_slug).all())
        return [{
            "id": t.id, "slug": t.slug, "name_en": t.name_en, "name_es": t.name_es,
            "category": t.category, "description": t.description, "status": t.status,
            "sort_order": t.sort_order, "count": counts.get(t.slug, 0),
        } for t in topics]
    finally:
        db.close()


@app.post("/admin/topics")
async def create_or_update_topic(request: Request):
    """Создать/изменить топик. JSON: {id?, slug?, name_en, name_es, category, description, status}.
    Без id — создаёт новый (slug из name_en, если не задан); с id — обновляет."""
    body = await request.json()
    db = SessionLocal()
    try:
        tid = body.get("id")
        if tid:
            t = db.query(DBTopic).filter_by(id=tid).first()
            if not t:
                return {"error": "Topic not found"}
        else:
            slug = (body.get("slug") or "").strip()
            if not slug:
                slug = re.sub(r"[^a-z0-9]+", "_", (body.get("name_en") or "").lower()).strip("_")
            if not slug:
                return {"error": "name_en or slug required"}
            if db.query(DBTopic).filter_by(slug=slug).first():
                return {"error": f"slug '{slug}' already exists"}
            mx = db.query(func.max(DBTopic.sort_order)).scalar() or 0
            t = DBTopic(slug=slug, sort_order=mx + 1, created_by=_editor_email(request) or "manual")
            db.add(t)
        for f in ("name_en", "name_es", "category", "description", "status"):
            if body.get(f) is not None:
                setattr(t, f, body[f])
        db.commit()
        invalidate_topics_cache()
        return {"ok": True, "id": t.id, "slug": t.slug}
    finally:
        db.close()


@app.post("/admin/topics/{topic_id}/merge")
async def merge_topic(topic_id: int, request: Request):
    """Слить топик в другой: переназначить обращения и архивировать исходный. JSON: {into_slug}."""
    body = await request.json()
    into = (body.get("into_slug") or "").strip()
    db = SessionLocal()
    try:
        src = db.query(DBTopic).filter_by(id=topic_id).first()
        dst = db.query(DBTopic).filter_by(slug=into).first()
        if not src or not dst:
            return {"error": "source or target topic not found"}
        moved = db.query(DBConversation).filter_by(topic_slug=src.slug).update(
            {DBConversation.topic_slug: dst.slug, DBConversation.topic: dst.name_en,
             DBConversation.topic_es: dst.name_es}, synchronize_session=False)
        src.status = "archived"
        db.commit()
        invalidate_topics_cache()
        return {"ok": True, "moved": moved, "archived": src.slug, "into": dst.slug}
    finally:
        db.close()


@app.post("/admin/conversation-customers")
async def admin_set_customers(request: Request):
    """Проставить customer_id обращениям, у которых его нет.

    Тело: {"items":[{"id": "<task_id>", "customer_id": "..."}], "only_missing": 1}.
    В карточке задачи CRM идентификатор клиента отсутствует примерно у каждого
    десятого обращения, но он есть в смежных таблицах — в сообщениях чата
    (`client_id`) и в результатах CSAT (`user_id`). Оба проверены на пересечении
    с известными: совпадение 100%. Эта ручка принимает восстановленные пары,
    чтобы обращения перестали выпадать из разреза ПФАЭ/ПМ.

    only_missing=1 (по умолчанию) — не трогать уже заполненные значения.
    """
    body = await request.json()
    items = body.get("items") or []
    only_missing = body.get("only_missing", 1)
    db = SessionLocal()
    try:
        updated = skipped = not_found = 0
        for it in items:
            cid = (it.get("customer_id") or "").strip()
            tid = (it.get("id") or "").strip()
            if not cid or not tid:
                continue
            c = db.query(DBConversation).filter_by(id=tid).first()
            if not c:
                not_found += 1
                continue
            if only_missing and clean_customer_id(c.customer_id):
                skipped += 1
                continue
            c.customer_id = cid
            updated += 1
        db.commit()
        return {"ok": True, "updated": updated, "skipped": skipped,
                "not_found": not_found, "only_missing": bool(only_missing)}
    finally:
        db.close()


@app.get("/admin/topics-export")
def admin_topics_export(from_date: str, to_date: str, limit: int = 50000):
    """Разметка тем по обращениям за период — только чтение, под X-Extension-Key.

    Её забирает ежедневная сборка отчёта Types of Inquiries: темы Марка подставляются
    туда, где собственный классификатор отчёта темы не нашёл. /conversations отдаёт то же,
    но закрыт Google-сессией и тянет расшифровку ради числа реплик, а здесь нужны только
    метки. Выборка та же, что у /conversations?include_merged=1&queues=all: реальные
    обращения без когорт, фрагменты включены.
    """
    try:
        fd = datetime.fromisoformat(from_date); td = datetime.fromisoformat(to_date)
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "from_date/to_date: YYYY-MM-DD"})
    db = SessionLocal()
    try:
        cols = (DBConversation.id, DBConversation.topic_slug, DBConversation.topic_source,
                DBConversation.topic_confidence, DBConversation.type, DBConversation.created_at,
                DBConversation.customer_id, DBConversation.account_type)
        q = (db.query(*cols)
               .filter(DBConversation.cohort.is_(None))
               .filter(DBConversation.created_at >= datetime(fd.year, fd.month, fd.day),
                       DBConversation.created_at < datetime(td.year, td.month, td.day) + timedelta(days=1))
               .order_by(desc(DBConversation.created_at))
               .limit(min(max(limit, 1), 200000)))
        return [{"id": r[0], "topic_slug": r[1], "topic_source": r[2], "topic_confidence": r[3],
                 "type": r[4], "created_at": r[5].isoformat() if r[5] else None,
                 "customer_id": r[6], "account_type": r[7]} for r in q.all()]
    finally:
        db.close()


@app.get("/admin/untagged")
def admin_untagged(limit: int = 20000, include_merged: int = 0, include_text: int = 0):
    """Обращения без темы — вход для пакетной разметки.

    Отдаётся под X-Extension-Key, чтобы разметку можно было гонять скриптом:
    парный /conversations/{id}/topic закрыт Google-сессией и работает по одному,
    а размечать нужно десятки тысяч.

    include_text=1 отдаёт и сам диалог: часть обращений пришла из очередей, которых
    нет в нашей выгрузке, и тянуть их текст из DWH пришлось бы задачами на весь
    PyME-периметр — а здесь он уже лежит.
    """
    db = SessionLocal()
    try:
        q = db.query(DBConversation).filter(DBConversation.topic_slug.is_(None))
        if not include_merged:
            q = q.filter(DBConversation.merged_into.is_(None))
        rows = q.order_by(desc(DBConversation.created_at)).limit(limit).all()
        def one(c):
            d = {"id": c.id, "type": c.type, "customer_id": c.customer_id,
                 "created_at": c.created_at.isoformat() if c.created_at else None,
                 "turns": len(c.transcript or []), "status": c.status}
            if include_text:
                # роли помечаем C:/A: — классификатор обучен на таком же виде
                d["text"] = "\n".join(
                    ("C: " if (t.get("role") == "client") else "A: ") + (t.get("text") or "")
                    for t in (c.transcript or []) if (t.get("text") or "").strip())
            return d
        return {"count": len(rows), "conversations": [one(c) for c in rows]}
    finally:
        db.close()


@app.post("/admin/conversation-topics")
async def admin_set_topics(request: Request):
    """Пакетная установка тем: {"items":[{"id","topic_slug"}], "topic_source":"claude"}.

    Метку человека не трогаем никогда — это единственный источник, который
    авторазметка не имеет права перетирать. only_missing=1 (по умолчанию) ставит
    тему лишь там, где её нет, чтобы backfill не спорил с классификатором Марка.
    """
    body = await request.json()
    items = body.get("items") or []
    source = (body.get("topic_source") or "claude").strip().lower()
    if source not in ("human", "claude"):
        return {"error": f"unknown topic_source '{source}', expected 'human' or 'claude'"}
    only_missing = body.get("only_missing", 1)
    db = SessionLocal()
    try:
        topics = {t.slug: t for t in db.query(DBTopic).all()}
        updated = skipped = unknown_slug = not_found = 0
        for it in items:
            slug = (it.get("topic_slug") or "").strip()
            t = topics.get(slug)
            if not t:
                unknown_slug += 1
                continue
            c = db.query(DBConversation).filter_by(id=(it.get("id") or "").strip()).first()
            if not c:
                not_found += 1
                continue
            if c.topic_source == "human" or (only_missing and c.topic_slug):
                skipped += 1
                continue
            c.topic_slug = slug
            c.topic_source = source
            c.topic = t.name_en
            c.topic_es = t.name_es
            updated += 1
        db.commit()
        return {"ok": True, "updated": updated, "skipped": skipped,
                "unknown_slug": unknown_slug, "not_found": not_found, "only_missing": bool(only_missing)}
    finally:
        db.close()


@app.get("/admin/unscored")
def admin_unscored(limit: int = 2000, offset: int = 0, queues: Optional[str] = "pyme"):
    """Обращения без оценки (avg_score пуст) — вход для внешней оценки, когда LLM сервера
    недоступен. Отдаёт диалог с ролями, по убыванию даты; склеенные фрагменты не отдаём.
    queues: "pyme" (по умолчанию — те же очереди, что и в дашборде), "all" или список через запятую."""
    db = SessionLocal()
    try:
        q = (db.query(DBConversation)
               .filter(DBConversation.avg_score.is_(None),
                       DBConversation.merged_into.is_(None),
                       DBConversation.cohort.is_(None)))
        q = _apply_queue_filter(q, ",".join(PYME_QUEUES) if queues == "pyme" else queues)
        total = q.count()
        rows = q.order_by(desc(DBConversation.created_at)).offset(offset).limit(limit).all()
        items = [{"id": c.id, "type": c.type, "queue_name": c.queue_name, "topic_slug": c.topic_slug,
                  "created_at": c.created_at.isoformat() if c.created_at else None,
                  "turns": [{"role": t.get("role"), "text": t.get("text")}
                            for t in (c.transcript or []) if (t.get("text") or "").strip()]}
                 for c in rows]
        return {"count": total, "items": items}
    finally:
        db.close()


@app.post("/admin/evaluations")
async def admin_set_evaluations(request: Request):
    """Заливка внешних оценок: {"items":[{"id","score","breakdown":{precision,language,protocol,
    completeness,empathy},"explanation","critical_error","resolved"}], "source":"claude"}.

    Ставит оценку только там, где её нет (avg_score пуст): оценки серверного оценщика не перетираем.
    score — среднее breakdown, если не передан. В evaluation сохраняется source, чтобы внешние
    оценки можно было отличить от оценок DeepSeek.

    kb_version / kb_exact у элемента — по какой версии KB сделана оценка (метка из /admin/kb-snapshot).
    "overwrite": true в теле — переоценка: заменяет существующую оценку, прежняя
    (score, source, kb_version) сохраняется в evaluation.previous."""
    body = await request.json()
    items = body.get("items") or []
    source = (body.get("source") or "claude").strip().lower()
    overwrite = bool(body.get("overwrite"))
    keys = ("precision", "language", "protocol", "completeness", "empathy")
    db = SessionLocal()
    try:
        updated = skipped = invalid = not_found = 0
        for it in items:
            br = it.get("breakdown") or {}
            try:
                br = {k: int(br[k]) for k in keys}
            except (KeyError, TypeError, ValueError):
                invalid += 1
                continue
            if any(v < 1 or v > 10 for v in br.values()):
                invalid += 1
                continue
            score = it.get("score")
            if score is None:
                score = round(sum(br.values()) / len(keys))
            c = db.query(DBConversation).filter_by(id=(it.get("id") or "").strip()).first()
            if not c:
                not_found += 1
                continue
            if c.avg_score is not None and not overwrite:
                skipped += 1
                continue
            ev = {"score": score, "breakdown": br,
                  "explanation": (it.get("explanation") or "")[:1000],
                  "critical_error": bool(it.get("critical_error")),
                  "resolved": bool(it.get("resolved")), "source": source}
            if it.get("kb_version"):
                ev["kb_version"] = str(it["kb_version"])[:80]
                ev["kb_exact"] = bool(it.get("kb_exact", True))
            if c.avg_score is not None:
                old = c.evaluation or {}
                ev["previous"] = {"score": c.avg_score, "source": old.get("source") or "server",
                                  "kb_version": old.get("kb_version"),
                                  "critical_error": bool(old.get("critical_error"))}
            c.avg_score = score
            c.summary = ev["explanation"]
            c.evaluation = ev
            updated += 1
        db.commit()
        return {"ok": True, "updated": updated, "skipped": skipped,
                "invalid": invalid, "not_found": not_found}
    finally:
        db.close()


@app.post("/conversations/{conv_id}/topic")
async def set_conversation_topic(conv_id: str, request: Request):
    """Установка топика извне автоклассификатора.

    topic_source показывает, кто поставил метку, и авторазметка такую метку не перетирает:
      human  — человек в дашборде (значение по умолчанию, поведение UI не меняется);
      claude — пакетная разметка, которую приносит наш скрипт.
    Любое другое значение отвергается, чтобы в поле не появился мусор.
    """
    body = await request.json()
    slug = (body.get("topic_slug") or "").strip()
    source = (body.get("topic_source") or "human").strip().lower()
    if source not in ("human", "claude"):
        return {"error": f"unknown topic_source '{source}', expected 'human' or 'claude'"}
    db = SessionLocal()
    try:
        t = db.query(DBTopic).filter_by(slug=slug).first()
        if not t:
            return {"error": f"unknown topic_slug '{slug}'"}
        c = db.query(DBConversation).filter_by(id=conv_id).first()
        if not c:
            return {"error": "Conversation not found"}
        c.topic_slug = slug
        c.topic_source = source
        c.topic = t.name_en
        c.topic_es = t.name_es
        if body.get("product_line"):
            c.product_line = body["product_line"]
        if body.get("direction"):
            c.direction = body["direction"]
        db.commit()
        return {"ok": True, "topic_slug": slug, "topic": t.name_en, "topic_es": t.name_es, "topic_source": source}
    finally:
        db.close()


@app.get("/conversations/topic-stats")
def topic_stats(period: str = "week", cohort: Optional[str] = None, exclude_outbound: int = 0,
                segment: str = "all", from_date: Optional[str] = None, to_date: Optional[str] = None,
                queues: Optional[str] = None, merged: str = "exclude"):
    """Тренды по топикам: текущее окно vs предыдущее равной длины + дельта.
    Пресеты period=day(1д)/week(7д)/month(30д) ИЛИ кастомный диапазон from_date..to_date (вкл.),
    тогда предыдущее окно — такой же длины непосредственно перед текущим.
    По каждому топику отдаём 2 метрики: число чатов и число уникальных пользователей.
    segment: all (все) | none (No Empresa account) | pfae (PFAE External/Golden) | pm (Persona Moral)."""
    now = datetime.utcnow()
    custom = False
    if from_date and to_date:
        try:
            fd = datetime.fromisoformat(from_date)
            td = datetime.fromisoformat(to_date)
            cur_start = datetime(fd.year, fd.month, fd.day)
            cur_end = datetime(td.year, td.month, td.day) + timedelta(days=1)  # to_date включительно
            span = max(1, (cur_end - cur_start).days)
            prev_start = cur_start - timedelta(days=span)
            custom = True
        except ValueError:
            custom = False
    if not custom:
        span = {"day": 1, "week": 7, "month": 30}.get(period, 7)
        cur_end = now
        cur_start = now - timedelta(days=span)
        prev_start = now - timedelta(days=2 * span)
    db = SessionLocal()
    try:
        tmap = {t["slug"]: t for t in load_topics()}
        q = db.query(DBConversation)
        q = _apply_queue_filter(q, queues)
        if cohort:
            q = q.filter(DBConversation.cohort == cohort)
        else:
            q = q.filter(DBConversation.cohort.is_(None))
        q = _apply_merged_filter(q, merged)
        q = q.filter(DBConversation.topic_slug.isnot(None),
                     DBConversation.created_at.isnot(None),
                     DBConversation.created_at >= prev_start,
                     DBConversation.created_at < cur_end)
        if exclude_outbound:
            q = q.filter((DBConversation.direction != "outbound") | (DBConversation.direction.is_(None)))
        if segment == "pfae":
            q = q.filter(DBConversation.account_type.in_(["PFAE External", "PFAE Golden"]))
        elif segment == "pm":
            q = q.filter(DBConversation.account_type == "Persona Moral")
        elif segment == "none":
            q = q.filter(DBConversation.account_type == "No Empresa account")

        def slot(d, s):
            e = d.get(s)
            if not e:
                e = d[s] = {"chats": 0, "users": set()}
            return e

        cur, prev = {}, {}
        for c in q.all():
            e = slot(cur if c.created_at >= cur_start else prev, c.topic_slug)
            e["chats"] += 1
            cid = clean_customer_id(c.customer_id)
            if cid:
                e["users"].add(cid)
        items = []
        for s in (set(cur) | set(prev)):
            ce, pe = cur.get(s), prev.get(s)
            cc = ce["chats"] if ce else 0
            pc = pe["chats"] if pe else 0
            cu = len(ce["users"]) if ce else 0
            pu = len(pe["users"]) if pe else 0
            items.append({
                "slug": s, "topic": (tmap.get(s) or {}).get("name_en") or s,
                "category": (tmap.get(s) or {}).get("category"),
                "current": cc, "previous": pc, "delta": cc - pc,
                "users": cu, "users_prev": pu, "users_delta": cu - pu,
            })
        items.sort(key=lambda x: -x["current"])
        return {
            "period": "custom" if custom else period, "span_days": span,
            "current_from": cur_start.date().isoformat(),
            "current_to": (cur_end - timedelta(days=1)).date().isoformat(),
            "previous_from": prev_start.date().isoformat(),
            "topics": items,
        }
    finally:
        db.close()


@app.get("/admin/topic-suggestions")
def list_topic_suggestions(status: str = "pending"):
    """Предложения новых топиков от детектора."""
    db = SessionLocal()
    try:
        q = db.query(DBTopicSuggestion)
        if status:
            q = q.filter(DBTopicSuggestion.status == status)
        rows = q.order_by(desc(DBTopicSuggestion.count)).all()
        return [{
            "id": s.id, "proposed_name": s.proposed_name, "proposed_category": s.proposed_category,
            "rationale": s.rationale, "count": s.count, "period": s.period,
            "sample_conv_ids": s.sample_conv_ids, "status": s.status,
        } for s in rows]
    finally:
        db.close()


@app.post("/admin/detect-emerging-topics")
def detect_emerging_topics(days: int = 7, min_cluster: int = 3):
    """Кластеризует недавние необработанные обращения (proc_other / низкая уверенность)
    через DeepSeek и предлагает новые топики (TopicSuggestion)."""
    if not _ds_on():
        return {"disabled": True, "suggestions": 0}
    since = datetime.utcnow() - timedelta(days=days)
    db = SessionLocal()
    try:
        rows = (db.query(DBConversation)
                  .filter(DBConversation.created_at >= since,
                          DBConversation.cohort.is_(None))
                  .filter((DBConversation.topic_slug == "proc_other") |
                          (DBConversation.topic_confidence < 0.5))
                  .all())
        items = []
        for c in rows:
            first = next((t.get("text_en") or t.get("text") for t in (c.transcript or [])
                          if t.get("role") == "customer" and (t.get("text_en") or t.get("text"))), None)
            if first:
                items.append((c.id, first[:200]))
    finally:
        db.close()
    period = f"last {days}d"
    if len(items) < min_cluster:
        return {"ok": True, "analyzed": len(items), "suggested": 0, "note": "too few unclassified contacts"}

    catalog = ", ".join(sorted(t["slug"] for t in load_topics()))
    sample = "\n".join(f"{i}. {txt}" for i, (cid, txt) in enumerate(items[:120]))
    prompt = f"""Eres analista de soporte de Banco Plata PyME. Estos contactos NO encajaron bien en el catálogo actual de temas.
Catálogo actual (slugs existentes, NO los repitas): {catalog}

CONTACTOS SIN CLASIFICAR:
{sample}

Agrupa estos contactos en POSIBLES TEMAS NUEVOS que NO estén en el catálogo. Propón un tema solo si tiene al menos {min_cluster} contactos similares.
Responde SOLO JSON: {{"suggestions":[{{"name_en":"<nombre corto del tema>","category":"<una de las 8 categorías>","count":<n>,"rationale":"<por qué, 1 frase>","example_indices":[<i>,...]}}]}}"""
    try:
        resp = EVALUATOR_CLIENT.chat.completions.create(
            model="deepseek-chat", messages=[{"role": "user", "content": prompt}],
            max_tokens=800, temperature=0.2)
        content = (resp.choices[0].message.content or "").strip()
        content = re.sub(r"^```json\s*", "", content)
        content = re.sub(r"\s*```$", "", content)
        suggestions = json.loads(content).get("suggestions", [])
    except Exception as e:
        return {"error": f"DeepSeek: {e}"}

    created = 0
    db = SessionLocal()
    try:
        for s in suggestions:
            name = (s.get("name_en") or "").strip()
            if not name or (s.get("count") or 0) < min_cluster:
                continue
            if db.query(DBTopicSuggestion).filter_by(proposed_name=name, status="pending").first():
                continue
            idxs = s.get("example_indices") or []
            samples = [items[i][0] for i in idxs if isinstance(i, int) and 0 <= i < len(items)][:8]
            db.add(DBTopicSuggestion(
                proposed_name=name, proposed_category=s.get("category"),
                rationale=s.get("rationale"), count=int(s.get("count") or 0),
                period=period, sample_conv_ids=samples, status="pending"))
            created += 1
        db.commit()
    finally:
        db.close()
    return {"ok": True, "analyzed": len(items), "suggested": created}


@app.post("/admin/topic-suggestions/{sug_id}/accept")
def accept_topic_suggestion(sug_id: int):
    """Принять предложение → создать топик из него."""
    db = SessionLocal()
    try:
        s = db.query(DBTopicSuggestion).filter_by(id=sug_id).first()
        if not s:
            return {"error": "not found"}
        slug = re.sub(r"[^a-z0-9]+", "_", (s.proposed_name or "").lower()).strip("_") or f"topic_{sug_id}"
        if not db.query(DBTopic).filter_by(slug=slug).first():
            mx = db.query(func.max(DBTopic.sort_order)).scalar() or 0
            db.add(DBTopic(slug=slug, name_en=s.proposed_name, name_es=s.proposed_name,
                           category=s.proposed_category, description=s.rationale,
                           status="active", sort_order=mx + 1, created_by="suggestion"))
        s.status = "accepted"
        db.commit()
        invalidate_topics_cache()
        return {"ok": True, "slug": slug}
    finally:
        db.close()


@app.post("/admin/topic-suggestions/{sug_id}/reject")
def reject_topic_suggestion(sug_id: int):
    db = SessionLocal()
    try:
        s = db.query(DBTopicSuggestion).filter_by(id=sug_id).first()
        if s:
            s.status = "rejected"
            db.commit()
        return {"ok": True}
    finally:
        db.close()


@app.get("/metrics/weekly")
def weekly_metrics(cohort: Optional[str] = None, week_offset: int = 0,
                   from_date: Optional[str] = None, to_date: Optional[str] = None,
                   queues: Optional[str] = None, merged: str = "exclude"):
    """KPI за период vs предыдущий равной длины: чаты/пользователи (всего и PFAE)
    + среднее число тасок на пользователя.
    По умолчанию — текущая неделя (Пн–Вс). week_offset=N сдвигает окно на N недель назад.
    from_date..to_date (вкл.) — кастомный период, дельта к такому же предыдущему."""
    now = datetime.utcnow()
    custom = False
    if from_date and to_date:
        try:
            fd = datetime.fromisoformat(from_date)
            td = datetime.fromisoformat(to_date)
            week_start = datetime(fd.year, fd.month, fd.day)
            week_end = datetime(td.year, td.month, td.day) + timedelta(days=1)  # to_date включительно
            custom = True
        except ValueError:
            custom = False
    if not custom:
        today = now.date()
        ws_d = today - timedelta(days=today.weekday()) - timedelta(weeks=max(0, week_offset))
        week_start = datetime(ws_d.year, ws_d.month, ws_d.day)
        week_end = week_start + timedelta(days=7)
    span = week_end - week_start
    prev_start = week_start - span
    # Текущая неделя ещё идёт: сравниваем с тем же числом прошедших дней прошлой недели,
    # иначе 2 дня против 7 всегда дают ложное падение.
    partial = (not custom) and week_offset <= 0 and now < week_end
    if partial:
        days_elapsed = (now.date() - week_start.date()).days + 1
        cur_end = week_start + timedelta(days=days_elapsed)
        prev_end = prev_start + timedelta(days=days_elapsed)
    else:
        days_elapsed = span.days
        cur_end = week_end
        prev_end = week_start
    PFAE = ("PFAE External", "PFAE Golden")
    db = SessionLocal()
    try:
        q = db.query(DBConversation).filter(
            DBConversation.created_at.isnot(None),
            DBConversation.created_at >= prev_start,
            DBConversation.created_at < week_end)
        q = _apply_merged_filter(q, merged)
        q = _apply_queue_filter(q, queues)
        if cohort:
            q = q.filter(DBConversation.cohort == cohort)
        else:
            q = q.filter(DBConversation.cohort.is_(None))
        cur = {"chats": 0, "users": set(), "pfae_chats": 0, "pfae_users": set()}
        prev = {"chats": 0, "users": set(), "pfae_chats": 0, "pfae_users": set()}
        for c in q.all():
            if c.created_at >= week_start:
                if c.created_at >= cur_end:
                    continue
                b = cur
            else:
                if c.created_at >= prev_end:
                    continue
                b = prev
            b["chats"] += 1
            cid = clean_customer_id(c.customer_id)
            if cid:
                b["users"].add(cid)
            if c.account_type in PFAE:
                b["pfae_chats"] += 1
                if cid:
                    b["pfae_users"].add(cid)

        def metric(key, is_set=False):
            cv = len(cur[key]) if is_set else cur[key]
            pv = len(prev[key]) if is_set else prev[key]
            return {"value": cv, "prev": pv, "delta": cv - pv}

        def avg_metric():
            cu, pu = len(cur["users"]), len(prev["users"])
            cv = round(cur["chats"] / cu, 1) if cu else 0
            pv = round(prev["chats"] / pu, 1) if pu else 0
            return {"value": cv, "prev": pv, "delta": round(cv - pv, 1)}

        return {
            "week_start": week_start.date().isoformat(),
            "week_end": (week_end - timedelta(days=1)).date().isoformat(),
            "period": "custom" if custom else "week",
            "week_offset": 0 if custom else max(0, week_offset),
            "chats": metric("chats"),
            "users": metric("users", True),
            "pfae_chats": metric("pfae_chats"),
            "pfae_users": metric("pfae_users", True),
            "avg_per_user": avg_metric(),
            "partial": partial,
            "days_compared": days_elapsed,
        }
    finally:
        db.close()


@app.post("/admin/user-accounts")
async def set_user_accounts(request: Request):
    """Bulk-апдейт account_type по customer_id (из ночного funnel-запроса).
    Тело JSON: {"accounts": [...], "only_missing": 0|1}.
    only_missing=1 трогает только обращения с пустым account_type.
    Проставляет conversations.account_type/tariff всем обращениям пользователя."""
    body = await request.json()
    accounts = body.get("accounts") or []
    # only_missing=1 — заполнять лишь пустые значения. Без него запрос перетирает
    # account_type у всех обращений клиента, включая те, что проставил собственный
    # funnel Марка, а его определение PM расходится с нашим и спор не закрыт.
    only_missing = bool(body.get("only_missing"))
    db = SessionLocal()
    updated = users = 0
    try:
        for a in accounts:
            cid = (a.get("customer_id") or "").strip()
            label = a.get("account_type")
            if not cid or not label:
                continue
            q = db.query(DBConversation).filter(DBConversation.customer_id == cid)
            if only_missing:
                q = q.filter(DBConversation.account_type.is_(None))
            n = q.update({DBConversation.account_type: label, DBConversation.tariff: a.get("tariff")},
                         synchronize_session=False)
            updated += n
            users += 1
        db.commit()
        return {"ok": True, "users": users, "rows_updated": updated, "only_missing": only_missing}
    finally:
        db.close()


def _cust_msgs(c):
    """Число содержательных реплик КЛИЕНТА в чате."""
    return sum(1 for t in (c.transcript or [])
               if t.get("role") == "customer" and (t.get("text") or "").strip())


def _link_fragments(db, gap_minutes: int = 10, thin_cust_msgs: int = 2):
    """Склейка коротких чатов-продолжений в основной диалог.
    Когда саппорт долго не отвечает, разговор рвётся на несколько чатов. Логика:
    чаты ОДНОГО клиента за ОДИН день, идущие подряд с разрывом ≤ gap_minutes, образуют
    кластер; «основной» = чат с макс. числом реплик; остальные ТОНКИЕ (≤ thin_cust_msgs
    реплик клиента) помечаются merged_into = id основного. Пересчёт целиком (идемпотентно)."""
    from collections import defaultdict
    rows = (db.query(DBConversation)
              .filter(DBConversation.type == "chat",
                      DBConversation.customer_id.isnot(None),
                      DBConversation.created_at.isnot(None))
              .all())
    by_cust = defaultdict(list)
    for c in rows:
        by_cust[c.customer_id].append(c)
    gap = timedelta(minutes=gap_minutes)
    assign = {}  # fragment_id -> main_id

    def flush(cluster):
        if len(cluster) < 2:
            return
        # основной — с наибольшим числом реплик (при равенстве — более ранний)
        main = sorted(cluster, key=lambda c: (-len(c.transcript or []), c.created_at))[0]
        for c in cluster:
            if c.id != main.id and _cust_msgs(c) <= thin_cust_msgs:
                assign[c.id] = main.id

    for cust, lst in by_cust.items():
        lst.sort(key=lambda c: c.created_at)
        cluster, prev = [], None
        for c in lst:
            if prev is not None and (c.created_at - (prev.closed_at or prev.created_at)) <= gap \
               and c.created_at.date() == prev.created_at.date():
                cluster.append(c)
            else:
                flush(cluster); cluster = [c]
            prev = c
        flush(cluster)

    # полный пересчёт: сбрасываем старые метки, ставим новые
    db.query(DBConversation).filter(DBConversation.merged_into.isnot(None)).update(
        {DBConversation.merged_into: None}, synchronize_session=False)
    for fid, pid in assign.items():
        db.query(DBConversation).filter(DBConversation.id == fid).update(
            {DBConversation.merged_into: pid}, synchronize_session=False)
    db.commit()
    return len(assign)


@app.post("/admin/link-fragments")
def admin_link_fragments(gap_minutes: int = 10, thin_cust_msgs: int = 2):
    """Пересчитать склейку фрагментов-продолжений. Вызывается пуллером после обработки."""
    db = SessionLocal()
    try:
        n = _link_fragments(db, gap_minutes, thin_cust_msgs)
        return {"ok": True, "merged": n}
    finally:
        db.close()


# ─────────── Семантическая группировка диалогов одного клиента ───────────

def cluster_customer_chats(convs: list) -> list:
    """LLM читает все чаты одного клиента за день и группирует их по СМЫСЛУ:
    несколько чатов одного обращения (саппорт не ответил >15 мин / клиент пропал и открыл
    новый чат) → один кластер; разные темы → разные кластеры.
    Возвращает list[list[conv]]. Фолбэк при сбое LLM — группировка по совпадению topic_slug."""
    if len(convs) < 2:
        return [[c] for c in convs]
    lines = []
    for i, c in enumerate(convs):
        cmsgs = [t.get("text", "") for t in (c.transcript or [])
                 if t.get("role") == "customer" and (t.get("text") or "").strip()]
        snippet = " | ".join(cmsgs[:4])[:300] or "(sin mensajes del cliente)"
        tm = c.created_at.strftime("%H:%M") if c.created_at else "--:--"
        lines.append(f"[{i}] {tm} (tema: {c.topic_slug or '-'}): {snippet}")
    body = "\n".join(lines)
    prompt = f"""Eres analista de soporte de Banco Plata. Un mismo cliente abrió VARIOS chats el mismo día.
Con frecuencia es la MISMA conversación partida en varios chats (el agente tardó más de 15 min o el cliente dejó de responder y se abrió un chat nuevo). Pero a veces son asuntos DISTINTOS.

Agrupa los índices de los chats que pertenecen al MISMO asunto/conversación. Chats de asuntos diferentes van en grupos separados. Cada índice debe aparecer EXACTAMENTE una vez.

CHATS DEL CLIENTE (índice, hora, tema actual, primeros mensajes del cliente):
{body}

Responde SOLO con JSON, sin markdown: {{"groups": [[0,2],[1],...]}}"""
    try:
        resp = EVALUATOR_CLIENT.chat.completions.create(
            model="deepseek-chat", messages=[{"role": "user", "content": prompt}],
            max_tokens=300, temperature=0.1)
        content = (resp.choices[0].message.content or "").strip()
        content = re.sub(r"^```json\s*", "", content)
        content = re.sub(r"\s*```$", "", content)
        groups = json.loads(content).get("groups", [])
        seen, out = set(), []
        for g in groups:
            cl = [convs[i] for i in g if isinstance(i, int) and 0 <= i < len(convs) and i not in seen]
            for i in g:
                if isinstance(i, int):
                    seen.add(i)
            if cl:
                out.append(cl)
        for i, c in enumerate(convs):     # пропущенные индексы → standalone
            if i not in seen:
                out.append([c])
        return out or [[c] for c in convs]
    except Exception as e:
        print(f"[cluster] {e} — фолбэк по topic_slug")
        from collections import defaultdict
        byt = defaultdict(list)
        for c in convs:
            byt[c.topic_slug or "_"].append(c)
        return list(byt.values())


def _group_conversations(db, from_date: Optional[str] = None, to_date: Optional[str] = None,
                         min_group: int = 2):
    """Группирует чаты одного клиента за один день по смыслу (LLM), объединённые треды
    помечает merged_into = id «основного» (самого раннего) и ПЕРЕОЦЕНИВАЕТ объединённый
    транскрипт целиком. Пересчёт в пределах окна дат (по умолчанию — вся база)."""
    from collections import defaultdict
    from sqlalchemy.orm.attributes import flag_modified
    q = db.query(DBConversation).filter(
        DBConversation.type == "chat",
        DBConversation.customer_id.isnot(None),
        DBConversation.created_at.isnot(None))
    if from_date and to_date:
        try:
            fd = datetime.fromisoformat(from_date); td = datetime.fromisoformat(to_date)
            lo = datetime(fd.year, fd.month, fd.day)
            hi = datetime(td.year, td.month, td.day) + timedelta(days=1)
            q = q.filter(DBConversation.created_at >= lo, DBConversation.created_at < hi)
        except ValueError:
            pass
    rows = q.all()
    # сброс прежних меток в пределах окна
    for c in rows:
        c.merged_into = None
    by_cd = defaultdict(list)
    for c in rows:
        by_cd[(c.customer_id, c.created_at.date())].append(c)

    merged = groups_formed = reevaluated = 0
    for (cust, day), lst in by_cd.items():
        if len(lst) < 2:
            continue
        lst.sort(key=lambda c: c.created_at)
        for cl in cluster_customer_chats(lst):
            if len(cl) < min_group:
                continue
            cl.sort(key=lambda c: c.created_at)
            primary = cl[0]
            for c in cl[1:]:
                c.merged_into = primary.id
                merged += 1
            groups_formed += 1
            # объединённый транскрипт всех тасок треда → переоценка целиком
            combined = []
            for c in cl:
                for t in (c.transcript or []):
                    if t.get("text"):
                        combined.append({"role": t["role"], "text": t["text"],
                                         "text_en": t.get("text_en")})
            res = classify_and_evaluate_conversation(combined)
            if res:
                slug = res.get("topic_slug")
                if slug and primary.topic_source != "human":
                    primary.topic_slug = slug
                    primary.topic_source = "llm"
                    primary.topic_confidence = res.get("topic_confidence")
                    primary.product_line = res.get("product_line")
                    primary.direction = res.get("direction")
                    ne, ns = topic_names(slug)
                    primary.topic = ne or primary.topic
                    primary.topic_es = ns or primary.topic_es
                primary.avg_score = res.get("score")
                primary.summary = res.get("explanation")
                primary.evaluation = res
                reevaluated += 1
        db.commit()
    db.commit()
    return {"merged": merged, "groups": groups_formed, "reevaluated": reevaluated}


@app.post("/admin/group-conversations")
def admin_group_conversations(from_date: Optional[str] = None, to_date: Optional[str] = None):
    """Семантическая группировка чатов клиента в объединённые диалоги + переоценка.
    Вызывается пуллером после обработки (с окном выгрузки). Без дат — по всей базе."""
    if not _ds_on():
        return {"ok": False, "disabled": True}
    db = SessionLocal()
    try:
        return {"ok": True, **_group_conversations(db, from_date, to_date)}
    finally:
        db.close()


# ─────────── Серверный self-heal: сам добивает pending независимо от пуллера ───────────
# Локальный пуллер иногда обрывается на середине обработки (сеть/сон Mac) и оставляет
# необработанные обращения. Этот фоновой воркер на web дообрабатывает их сам, а после
# полного дренажа запускает семантическую группировку по затронутым дням. Так обработка
# перестаёт зависеть от локальной машины. Отключается env PENDING_WORKER=0.

_worker_started = False


def _pending_worker_loop():
    dirty_days = set()
    while True:
        try:
            if not _ds_on():
                time.sleep(60); continue
            db = SessionLocal()
            ids = [c.id for c in db.query(DBConversation.id.label("id"))
                     .filter(DBConversation.status == "pending")
                     .order_by(DBConversation.created_at).limit(5).all()]
            db.close()
            if not ids:
                # нечего обрабатывать: если что-то доделали — группируем ОКНО последних 4 дней
                # (не только дни, чьи pending дренажили сами) — чтобы дни, обработанные
                # пуллером но пропустившие группировку (напр. при сбое), тоже сгруппировались.
                if dirty_days:
                    gdb = SessionLocal()
                    try:
                        d_to = datetime.fromisoformat(max(dirty_days)).date()
                        d_from = (d_to - timedelta(days=3)).isoformat()
                        r = _group_conversations(gdb, d_from, d_to.isoformat())
                        print(f"[pending-worker] дренаж завершён, группировка окна "
                              f"{d_from}..{d_to}: {r}")
                    except Exception as ge:
                        print(f"[pending-worker] group window: {ge}")
                    finally:
                        gdb.close()
                    dirty_days.clear()
                time.sleep(60)
                continue
            # обработать батч
            gdb = SessionLocal()
            for c in gdb.query(DBConversation).filter(DBConversation.id.in_(ids)).all():
                if c.created_at:
                    dirty_days.add(c.created_at.date().isoformat())
            gdb.close()
            progressed = [_process_one_conversation(cid) for cid in ids]
            if not any(progressed):
                print("[pending-worker] перевод не идёт ни по одному диалогу (API недоступен?) — пауза 5 мин")
                time.sleep(300)
                continue
            time.sleep(1)
        except Exception as e:
            print(f"[pending-worker] {e}")
            time.sleep(60)


def _ind_translate_worker_loop():
    """Серверный воркер перевода диалогов физиков (Individuals): переводит ES→EN
    батчами прямо на Railway. Статус ставит сама _translate_individual (translated,
    когда все реплики переведены; иначе pending — с пофразовым фолбэком провалы редки).
    Спит, когда всё переведено."""
    while True:
        try:
            if not _ds_on():
                time.sleep(120); continue
            db = SessionLocal()
            try:
                q = db.query(DBIndividual).filter(DBIndividual.status != "translated").limit(6)
                try:
                    pend = q.with_for_update(skip_locked=True).all()
                except Exception:
                    pend = q.all()
                if not pend:
                    time.sleep(120)
                    continue
                for d in pend:
                    _translate_individual(d)
                db.commit()
            finally:
                db.close()
            time.sleep(1)
        except Exception as e:
            print(f"[ind-translate-worker] {e}")
            time.sleep(60)


@app.on_event("startup")
def _start_pending_worker():
    global _worker_started
    if _worker_started or os.getenv("PENDING_WORKER", "1") != "1":
        return
    _worker_started = True
    threading.Thread(target=_pending_worker_loop, daemon=True).start()
    print("[pending-worker] запущен (self-heal обработки)")
    n_ind = int(os.getenv("IND_TRANSLATE_WORKERS", "4"))
    for _ in range(max(0, n_ind)):
        threading.Thread(target=_ind_translate_worker_loop, daemon=True).start()
    if n_ind:
        print(f"[ind-translate-worker] запущено потоков: {n_ind} (перевод физиков)")
    if os.getenv("QUESTIONS_WORKER", "1") == "1":   # первый прогон сделан Claude'ом; воркер дообрабатывает новые чаты
        threading.Thread(target=_questions_worker_loop, daemon=True).start()
        print("[questions-worker] запущен (извлечение вопросов)")


def _apply_merged_filter(q, merged):
    """Склейки: 'exclude' — как раньше (фрагменты-продолжения не считаем),
    'include' — считаем все обращения, 'only' — только приклеенные.

    Инбокс склеивает короткое повторное обращение с предыдущим и показывает одну
    карточку. Для разбора кейсов это верно, но для объёма — нет: в CRM это две
    задачи, и на тикетах считается всё остальное (время обработки, CSAT, нагрузка).
    Поэтому режим выбирается, а не зашит.
    """
    if merged == "include":
        return q
    if merged == "only":
        return q.filter(DBConversation.merged_into.isnot(None))
    return q.filter(DBConversation.merged_into.is_(None))


PYME_QUEUES = ("Inbound PyME Chats", "Inbound PyME Calls")


def _queue_list(queues: Optional[str]):
    """'a,b' -> ['a','b']. 'all' / пусто -> None (без фильтра по очереди).

    queue_name заполняется на импорте (см. /admin/import-csv), но до сих пор ни один
    эндпоинт его не использовал: KPI считались по всем очередям сразу, и «обращения
    PyME» на деле означало «обращения клиентов PyME куда угодно» — в PyME-очередь
    из них приходит около шестой части.
    """
    if not queues or queues.strip().lower() == "all":
        return None
    vals = [q.strip() for q in queues.split(",") if q.strip()]
    return vals or None


def _apply_queue_filter(q, queues):
    """Фильтр по очереди для любого запроса к conversations."""
    vals = _queue_list(queues)
    if vals:
        q = q.filter(DBConversation.queue_name.in_(vals))
    return q


@app.get("/queues")
def list_queues(days: Optional[int] = None):
    """Очереди, которые реально встречаются в базе, с числом обращений — из этого
    списка интерфейс строит фильтр, чтобы он не разъезжался с данными."""
    db = SessionLocal()
    try:
        q = db.query(DBConversation.queue_name, func.count()).filter(
            DBConversation.merged_into.is_(None))
        if days:
            q = q.filter(DBConversation.created_at >= datetime.utcnow() - timedelta(days=days))
        rows = q.group_by(DBConversation.queue_name).all()
        out = [{"queue_name": (name or ""), "count": cnt} for name, cnt in rows]
        out.sort(key=lambda r: -r["count"])
        return {"queues": out, "pyme_default": list(PYME_QUEUES)}
    finally:
        db.close()


@app.get("/conversations")
def list_conversations(limit: int = 500, cohort: Optional[str] = None,
                       topic_slug: Optional[str] = None, days: Optional[int] = None,
                       exclude_outbound: int = 0, customer_id: Optional[str] = None,
                       from_date: Optional[str] = None, to_date: Optional[str] = None,
                       include_merged: int = 0, queues: Optional[str] = None,
                       merged: Optional[str] = None):
    """Список реальных обращений (последние первые).
    cohort=<метка> — только эта выборка; без параметра — обычный Real Inbox (без когорт).
    topic_slug/days/from_date/to_date/exclude_outbound/customer_id — фильтры (drill-down)."""
    db = SessionLocal()
    try:
        q = db.query(DBConversation)
        if customer_id:
            # по конкретному пользователю — игнорируем фильтр когорт; фрагменты показываем (помечены в UI)
            q = q.filter(DBConversation.customer_id == customer_id)
        else:
            if cohort:
                q = q.filter(DBConversation.cohort == cohort)
            else:
                q = q.filter(DBConversation.cohort.is_(None))
            # merged=... — общий для всех эндпоинтов вид; include_merged=1 оставлен
            # для прежних вызовов и означает то же, что merged=include
            q = _apply_merged_filter(q, merged or ("include" if include_merged else "exclude"))
        q = _apply_queue_filter(q, queues)
        if topic_slug:
            q = q.filter(DBConversation.topic_slug == topic_slug)
        if from_date and to_date:
            try:
                fd = datetime.fromisoformat(from_date); td = datetime.fromisoformat(to_date)
                q = q.filter(DBConversation.created_at >= datetime(fd.year, fd.month, fd.day),
                             DBConversation.created_at < datetime(td.year, td.month, td.day) + timedelta(days=1))
            except ValueError:
                pass
        elif days:
            q = q.filter(DBConversation.created_at >= datetime.utcnow() - timedelta(days=days))
        if exclude_outbound:
            q = q.filter((DBConversation.direction != "outbound") | (DBConversation.direction.is_(None)))
        rows = q.order_by(desc(DBConversation.created_at)).limit(limit).all()
        ids = [c.id for c in rows]
        child_counts = {}
        if ids:
            for pid, cnt in (db.query(DBConversation.merged_into, func.count())
                               .filter(DBConversation.merged_into.in_(ids))
                               .group_by(DBConversation.merged_into).all()):
                child_counts[pid] = cnt
        return [{
            "id":          c.id,
            "type":        c.type,
            "customer_id": c.customer_id,
            "agent_name":  c.agent_name,
            "topic":       c.topic,
            "topic_es":    c.topic_es,
            "topic_slug":  c.topic_slug,
            "topic_source": c.topic_source,
            "topic_confidence": c.topic_confidence,
            "product_line": c.product_line,
            "direction":   c.direction,
            "account_type": c.account_type,
            "tariff":      c.tariff,
            "avg_score":   c.avg_score,
            "status":      c.status,
            "cohort":      c.cohort,
            "created_at":  c.created_at.isoformat() if c.created_at else None,
            "closed_at":   c.closed_at.isoformat() if c.closed_at else None,
            "turns":       len(c.transcript or []),
            "merged_into": c.merged_into,
            "child_count": child_counts.get(c.id, 0),
        } for c in rows]
    finally:
        db.close()


@app.get("/conversations/stats")
def conversations_stats(cohort: Optional[str] = None, queues: Optional[str] = None,
                        merged: str = "exclude"):
    """Статистика реальных обращений по дням + топ топиков.
    cohort=<метка> — только эта выборка; без параметра — обычный Real Inbox (без когорт)."""
    db = SessionLocal()
    try:
        q = _apply_merged_filter(db.query(DBConversation), merged)
        q = _apply_queue_filter(q, queues)
        if cohort:
            q = q.filter(DBConversation.cohort == cohort)
        else:
            q = q.filter(DBConversation.cohort.is_(None))
        rows = q.all()
        tmap = {t["slug"]: t for t in load_topics()}
        by_day = {}
        slug_counts = {}            # topic_slug -> count
        legacy_topics = {}          # фолбэк по свободному topic (для старых не-размеченных)
        cat_counts = {}
        prod_counts = {}
        dir_counts = {}
        total_chat = total_call = 0
        scores = []
        customers = set()
        done = 0
        for c in rows:
            if c.type == "call": total_call += 1
            else:                total_chat += 1
            cust = clean_customer_id(c.customer_id)
            if cust:
                customers.add(cust)
            if c.status == "done":
                done += 1
            if c.avg_score is not None:
                scores.append(c.avg_score)
            if c.created_at:
                day = c.created_at.date().isoformat()
                d = by_day.setdefault(day, {"date": day, "chat": 0, "call": 0, "total": 0})
                d[c.type] = d.get(c.type, 0) + 1
                d["total"] += 1
            if c.topic_slug:
                slug_counts[c.topic_slug] = slug_counts.get(c.topic_slug, 0) + 1
                cat = (tmap.get(c.topic_slug) or {}).get("category") or "—"
                cat_counts[cat] = cat_counts.get(cat, 0) + 1
            elif c.topic:
                legacy_topics[c.topic] = legacy_topics.get(c.topic, 0) + 1
            if c.product_line:
                prod_counts[c.product_line] = prod_counts.get(c.product_line, 0) + 1
            if c.direction:
                dir_counts[c.direction] = dir_counts.get(c.direction, 0) + 1

        days = sorted(by_day.values(), key=lambda x: x["date"])
        # топ по управляемым топикам (резолвим имена); фолбэк на legacy если slug-ов ещё нет
        if slug_counts:
            top = sorted(slug_counts.items(), key=lambda x: -x[1])[:25]
            top_topics = [{
                "slug": s,
                "topic": (tmap.get(s) or {}).get("name_en") or s,
                "topic_es": (tmap.get(s) or {}).get("name_es") or s,
                "category": (tmap.get(s) or {}).get("category"),
                "count": n,
            } for s, n in top]
        else:
            top = sorted(legacy_topics.items(), key=lambda x: -x[1])[:25]
            top_topics = [{"slug": None, "topic": t, "topic_es": t, "category": None, "count": n} for t, n in top]
        return {
            "total": len(rows),
            "total_chat": total_chat,
            "total_call": total_call,
            "customers": len(customers),
            "processed": done,
            "avg_score": round(sum(scores) / len(scores), 2) if scores else None,
            "scored": len(scores),
            "by_day": days,
            "top_topics": top_topics,
            "top_topics_es": [{"topic": t["topic_es"], "count": t["count"]} for t in top_topics],
            "by_category": sorted([{"category": k, "count": v} for k, v in cat_counts.items()], key=lambda x: -x["count"]),
            "by_product": prod_counts,
            "by_direction": dir_counts,
        }
    finally:
        db.close()


@app.get("/conversations/{conv_id}")
def get_conversation(conv_id: str):
    """Полные данные обращения + история этого же customer_id."""
    db = SessionLocal()
    try:
        c = db.query(DBConversation).filter_by(id=conv_id).first()
        if not c:
            return {"error": "Conversation not found"}

        # История этого клиента: все остальные его обращения (только при реальном customer_id)
        customer_history = []
        cust_id = clean_customer_id(c.customer_id)
        if cust_id:
            others = db.query(DBConversation).filter(
                DBConversation.customer_id == cust_id,
                DBConversation.id != c.id,
            ).order_by(desc(DBConversation.created_at)).all()
            customer_history = [{
                "id":         o.id,
                "type":       o.type,
                "topic":      o.topic,
                "topic_es":   o.topic_es,
                "avg_score":  o.avg_score,
                "agent_name": o.agent_name,
                "created_at": o.created_at.isoformat() if o.created_at else None,
            } for o in others]

        # таски, объединённые в этот диалог (merged_into = c.id)
        child_objs = (db.query(DBConversation).filter(DBConversation.merged_into == c.id)
                        .order_by(DBConversation.created_at).all())
        children = [{
            "id": ch.id, "created_at": ch.created_at.isoformat() if ch.created_at else None,
            "turns": len(ch.transcript or []), "topic": ch.topic,
        } for ch in child_objs]

        # объединённый транскрипт всего треда (основной + приклеенные), по времени;
        # перед каждой таской — маркер-разделитель с её временем
        members = sorted([c] + child_objs, key=lambda m: m.created_at or datetime.min)
        combined_transcript = []
        for idx, m in enumerate(members):
            combined_transcript.append({
                "boundary": True, "task_id": m.id,
                "created_at": m.created_at.isoformat() if m.created_at else None,
                "part": idx + 1,
            })
            for t in (m.transcript or []):
                if t.get("text"):
                    combined_transcript.append({"role": t.get("role"), "text": t.get("text"),
                                                "text_en": t.get("text_en")})
        task_count = len(members)

        return {
            "id":          c.id,
            "type":        c.type,
            "queue_name":  c.queue_name,
            "customer_id": cust_id,
            "agent_name":  c.agent_name,
            "topic":       c.topic,
            "topic_es":    c.topic_es,
            "topic_slug":  c.topic_slug,
            "topic_source": c.topic_source,
            "topic_confidence": c.topic_confidence,
            "product_line": c.product_line,
            "direction":   c.direction,
            "account_type": c.account_type,
            "tariff":      c.tariff,
            "avg_score":   c.avg_score,
            "evaluation":  c.evaluation,
            "summary":     c.summary,
            "status":      c.status,
            "transcript":  c.transcript or [],
            "created_at":  c.created_at.isoformat() if c.created_at else None,
            "in_progress_at": c.in_progress_at.isoformat() if c.in_progress_at else None,
            "closed_at":   c.closed_at.isoformat() if c.closed_at else None,
            "customer_history": customer_history,
            "merged_into": c.merged_into,
            "children":    children,
            "task_count":  task_count,
            "combined_transcript": combined_transcript,
        }
    finally:
        db.close()


@app.get("/customers")
def list_customers(q: Optional[str] = None, limit: int = 300, queues: Optional[str] = None,
                   merged: str = "exclude"):
    """Список пользователей (по customer_id) с агрегатами. q — поиск по подстроке id."""
    db = SessionLocal()
    try:
        query = _apply_merged_filter(
            db.query(DBConversation).filter(DBConversation.customer_id.isnot(None)), merged)
        query = _apply_queue_filter(query, queues)
        if q:
            query = query.filter(DBConversation.customer_id.ilike(f"%{q.strip()}%"))
        rows = query.all()
        agg = {}
        for c in rows:
            cid = clean_customer_id(c.customer_id)
            if not cid:
                continue
            a = agg.setdefault(cid, {"customer_id": cid, "count": 0, "first": None,
                                     "last": None, "topics": {}, "scores": [], "account_type": None, "tariff": None})
            a["count"] += 1
            if c.account_type:
                a["account_type"] = c.account_type
            if c.tariff:
                a["tariff"] = c.tariff
            if c.created_at:
                iso = c.created_at.isoformat()
                if a["first"] is None or iso < a["first"]:
                    a["first"] = iso
                if a["last"] is None or iso > a["last"]:
                    a["last"] = iso
            if c.topic_slug:
                a["topics"][c.topic_slug] = a["topics"].get(c.topic_slug, 0) + 1
            if c.avg_score is not None:
                a["scores"].append(c.avg_score)
        out = []
        for a in agg.values():
            top = max(a["topics"].items(), key=lambda x: x[1])[0] if a["topics"] else None
            out.append({
                "customer_id": a["customer_id"], "count": a["count"],
                "first_at": a["first"], "last_at": a["last"], "top_topic": top,
                "avg_score": round(sum(a["scores"]) / len(a["scores"]), 1) if a["scores"] else None,
                "account_type": a["account_type"], "tariff": a["tariff"],
            })
        out.sort(key=lambda x: (-x["count"], x["last_at"] or ""))
        return {"total": len(out), "customers": out[:limit]}
    finally:
        db.close()


@app.get("/customers/{customer_id}")
def get_customer(customer_id: str):
    """Профиль пользователя: все его обращения (даты-блоки) + сводка."""
    db = SessionLocal()
    try:
        tmap = {t["slug"]: t for t in load_topics()}
        rows = (db.query(DBConversation)
                  .filter(DBConversation.customer_id == customer_id)
                  .order_by(desc(DBConversation.created_at)).all())
        convs = [{
            "id": c.id, "type": c.type, "topic": c.topic, "topic_slug": c.topic_slug,
            "topic_name": (tmap.get(c.topic_slug) or {}).get("name_en") or c.topic,
            "product_line": c.product_line, "direction": c.direction,
            "avg_score": c.avg_score, "agent_name": c.agent_name, "status": c.status,
            "turns": len(c.transcript or []),
            "transcript": c.transcript or [],
            "created_at": c.created_at.isoformat() if c.created_at else None,
            "closed_at": c.closed_at.isoformat() if c.closed_at else None,
            "merged_into": c.merged_into,
        } for c in rows]
        # агрегаты (count/topics/avg) считаем без фрагментов-продолжений; сами фрагменты в треде показываем
        main_rows = [c for c in rows if not c.merged_into]
        scores = [c.avg_score for c in main_rows if c.avg_score is not None]
        topics = {}
        for c in main_rows:
            if c.topic_slug:
                topics[c.topic_slug] = topics.get(c.topic_slug, 0) + 1
        account_type = next((c.account_type for c in rows if c.account_type), None)
        tariff = next((c.tariff for c in rows if c.tariff), None)
        return {
            "customer_id": customer_id, "count": len(main_rows),
            "account_type": account_type, "tariff": tariff,
            "first_at": convs[-1]["created_at"] if convs else None,
            "last_at": convs[0]["created_at"] if convs else None,
            "avg_score": round(sum(scores) / len(scores), 1) if scores else None,
            "topics": [{"slug": s, "name": (tmap.get(s) or {}).get("name_en") or s, "count": n}
                       for s, n in sorted(topics.items(), key=lambda x: -x[1])],
            "conversations": convs,
        }
    finally:
        db.close()


@app.get("/admin/logins")
def admin_logins():
    """Кто заходил в дашборд (Google-логины): email, имя, первый/последний вход, кол-во запросов."""
    db = SessionLocal()
    try:
        rows = db.query(DBUserAccess).order_by(desc(DBUserAccess.last_seen)).all()
        return [{
            "email": u.email, "name": u.name,
            "first_seen": u.first_seen.isoformat() if u.first_seen else None,
            "last_seen": u.last_seen.isoformat() if u.last_seen else None,
            "hits": u.hits,
        } for u in rows]
    finally:
        db.close()


# ═══════════════════ QUESTIONS (банк вопросов пользователей для базы знаний) ═══════════════════

def _qslug(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", (name or "").strip().lower()).strip("_")
    return s[:60] or "other"


def _qtheme_get_or_create(db, name: str) -> str:
    slug = _qslug(name)
    t = db.query(DBQuestionTheme).filter_by(slug=slug).first()
    if not t:
        db.add(DBQuestionTheme(slug=slug, name=(name or "").strip()[:120] or slug))
        db.flush()
    return slug


def _question_theme_catalog(db, limit: int = 60):
    """Имена тем по популярности — идут в промпт, чтобы LLM переиспользовал существующие."""
    rows = (db.query(DBQuestion.theme_slug, func.count().label("c"))
              .group_by(DBQuestion.theme_slug).order_by(desc("c")).limit(limit).all())
    slug2name = {t.slug: (t.name or t.slug) for t in db.query(DBQuestionTheme).all()}
    return [slug2name.get(s, s) for s, _ in rows if s]


def _extract_questions(conv, db) -> int:
    """LLM: извлекает вопросы клиента из чата и относит к теме (каталог тем растёт).
    Вставляет строки Question, помечает conv.questions_extracted=1. Возвращает число вопросов."""
    turns = conv.transcript or []
    lines = [("Cliente" if t.get("role") == "customer" else "Agente") + ": " + t["text"]
             for t in turns if (t.get("text") or "").strip()]
    convo = "\n".join(lines)
    if not convo.strip():
        conv.questions_extracted = 1
        return 0
    catalog = _question_theme_catalog(db)
    cat_txt = "\n".join(f"- {n}" for n in catalog) if catalog else "(vacío — crea temas nuevos)"
    prompt = f"""Analiza este chat de soporte de Banco Plata (cuentas PyME). Extrae TODAS las PREGUNTAS o dudas concretas que planteó EL CLIENTE (lo que necesita saber o resolver). Ignora saludos, agradecimientos y los mensajes del agente.

Para cada pregunta:
- "q": la pregunta tal como la formuló el cliente (en español, breve, sin datos personales).
- "theme": un tema corto en INGLÉS para agrupar la pregunta de cara a reescribir la base de conocimiento. REUTILIZA un tema del catálogo si encaja; crea uno nuevo SOLO si ninguno aplica. Temas generales, a nivel de artículo de KB (p. ej. "Card delivery status", "Account closure", "Plan pricing").

CATÁLOGO DE TEMAS EXISTENTES (reutiliza cuando encaje):
{cat_txt}

CHAT:
{convo}

Responde SOLO con JSON válido: {{"questions":[{{"q":"...","theme":"..."}}]}}. Si el cliente no hizo ninguna pregunta, responde {{"questions":[]}}."""
    resp = EVALUATOR_CLIENT.chat.completions.create(
        model="deepseek-chat", messages=[{"role": "user", "content": prompt}],
        max_tokens=1200, temperature=0.2)
    content = (resp.choices[0].message.content or "").strip()
    content = re.sub(r"^```json\s*", "", content); content = re.sub(r"\s*```$", "", content)
    qs = json.loads(content).get("questions", [])
    n = 0
    for item in qs:
        q = (item.get("q") or "").strip()
        if not q:
            continue
        slug = _qtheme_get_or_create(db, (item.get("theme") or "Other").strip())
        db.add(DBQuestion(conversation_id=conv.id, customer_id=clean_customer_id(conv.customer_id),
                          created_at=conv.created_at, text=q[:1000], theme_slug=slug))
        n += 1
    conv.questions_extracted = 1
    return n


def _questions_worker_loop():
    """Серверный воркер извлечения вопросов (один поток — каталог тем строится консистентно).
    Дренажит PyME-чаты (не фрагменты, не когорты), где вопросы ещё не извлечены."""
    while True:
        try:
            if not _ds_on():
                time.sleep(120); continue
            db = SessionLocal()
            try:
                conv = (db.query(DBConversation)
                          .filter(DBConversation.type == "chat",
                                  DBConversation.cohort.is_(None),
                                  DBConversation.merged_into.is_(None),
                                  or_(DBConversation.questions_extracted == 0,
                                      DBConversation.questions_extracted.is_(None)))
                          .order_by(desc(DBConversation.created_at)).first())
                if not conv:
                    time.sleep(120)
                    continue
                cid = conv.id
                try:
                    _extract_questions(conv, db)
                    db.commit()
                except Exception as e:
                    db.rollback()
                    print(f"[questions-worker] {cid}: {e}")
                    # чтобы не зациклиться на проблемном чате — помечаем ошибкой (-1), а не «обработан» (1):
                    # такие чаты отдаёт /admin/questions-pending, и их можно доизвлечь снаружи
                    c2 = db.query(DBConversation).filter_by(id=cid).first()
                    if c2:
                        c2.questions_extracted = -1
                        db.commit()
            finally:
                db.close()
            time.sleep(0.4)
        except Exception as e:
            print(f"[questions-worker] loop: {e}")
            time.sleep(60)


def _questions_pending_query(db, since: Optional[str]):
    """Чаты, из которых вопросы ещё не извлечены: флаг 0/NULL, ошибка воркера (-1)
    и старые ошибки, когда воркер ставил 1 без единого вопроса (только начиная с `since`)."""
    base = db.query(DBConversation).filter(DBConversation.type == "chat",
                                          DBConversation.cohort.is_(None),
                                          DBConversation.merged_into.is_(None))
    no_questions = ~db.query(DBQuestion.id).filter(
        DBQuestion.conversation_id == DBConversation.id).exists()
    conds = [DBConversation.questions_extracted.is_(None),
             DBConversation.questions_extracted == 0,
             DBConversation.questions_extracted == -1]
    if since:
        try:
            since_dt = datetime.strptime(since, "%Y-%m-%d")
            conds.append((DBConversation.questions_extracted == 1)
                         & (DBConversation.created_at >= since_dt) & no_questions)
        except ValueError:
            pass
    return base.filter(or_(*conds))


@app.get("/admin/questions-pending")
def questions_pending(limit: int = 0, offset: int = 0, since: Optional[str] = None):
    """Чаты для внешнего извлечения вопросов (когда LLM сервера недоступен).
    limit=0 — только счётчик; limit>0 — диалоги {id, created_at, turns:[{role, text}]} по убыванию даты
    плюс текущий каталог тем (его стоит передавать в промпт, чтобы темы переиспользовались).
    since=YYYY-MM-DD — добрать и старые чаты, помеченные воркером как обработанные без вопросов."""
    db = SessionLocal()
    try:
        q = _questions_pending_query(db, since)
        total = q.count()
        items = []
        if limit:
            for c in q.order_by(desc(DBConversation.created_at)).offset(offset).limit(limit).all():
                items.append({"id": c.id,
                              "created_at": c.created_at.isoformat() if c.created_at else None,
                              "turns": [{"role": t.get("role"), "text": t.get("text")}
                                        for t in (c.transcript or []) if (t.get("text") or "").strip()]})
        return {"conversations": total, "items": items,
                "catalog": _question_theme_catalog(db) if limit else []}
    finally:
        db.close()


class QuestionIn(BaseModel):
    q: str
    theme: Optional[str] = None


class QuestionsUpload(BaseModel):
    conversation_id: str
    questions: List[QuestionIn] = []


@app.post("/admin/questions")
def upload_questions(items: List[QuestionsUpload]):
    """Заливка вопросов, извлечённых снаружи: [{conversation_id, questions:[{q, theme}]}].
    Пустой список questions = в чате нет вопросов. Чат помечается обработанным (questions_extracted=2).
    Идемпотентно: если у чата вопросы уже есть, новые не добавляются."""
    db = SessionLocal()
    try:
        done = 0; added = 0; skipped = 0; missing_ids = []
        for item in items:
            c = db.query(DBConversation).filter_by(id=item.conversation_id).first()
            if not c:
                missing_ids.append(item.conversation_id)
                continue
            has = db.query(DBQuestion.id).filter_by(conversation_id=c.id).first()
            if has:
                skipped += 1
            else:
                for qi in item.questions:
                    text = (qi.q or "").strip()
                    if not text:
                        continue
                    slug = _qtheme_get_or_create(db, (qi.theme or "Other").strip())
                    db.add(DBQuestion(conversation_id=c.id, customer_id=clean_customer_id(c.customer_id),
                                      created_at=c.created_at, text=text[:1000], theme_slug=slug))
                    added += 1
            c.questions_extracted = 2
            done += 1
        db.commit()
        return {"received": len(items), "conversations_marked": done, "questions_added": added,
                "skipped_existing": skipped, "missing_ids": missing_ids}
    finally:
        db.close()


@app.get("/questions/themes")
def questions_themes():
    """Темы вопросов со счётчиками (для списка в разделе Questions)."""
    db = SessionLocal()
    try:
        counts = dict(db.query(DBQuestion.theme_slug, func.count())
                        .group_by(DBQuestion.theme_slug).all())
        themes = db.query(DBQuestionTheme).all()
        out = [{"slug": t.slug, "name": t.name or t.slug, "count": counts.get(t.slug, 0)} for t in themes]
        out = [x for x in out if x["count"] > 0]
        out.sort(key=lambda x: -x["count"])
        last = db.query(func.max(DBQuestion.created_at)).scalar()
        # Та же выборка, что у /admin/questions-pending: включает чаты, которые старый
        # воркер пометил 1 при ошибке, — иначе счётчик занижен в разы.
        pending = _questions_pending_query(
            db, last.date().isoformat() if last else None).count()
        return {"themes": out, "total": sum(x["count"] for x in out),
                "last_chat_at": last.isoformat() if last else None,
                "pending_chats": int(pending or 0)}
    finally:
        db.close()


@app.get("/questions")
def questions_list(theme_slug: Optional[str] = None, q: Optional[str] = None, limit: int = 1000):
    """Конкретные вопросы (формулировки клиентов) с ссылкой на исходный чат."""
    db = SessionLocal()
    try:
        query = db.query(DBQuestion)
        if theme_slug:
            query = query.filter(DBQuestion.theme_slug == theme_slug)
        if q:
            query = query.filter(DBQuestion.text.ilike(f"%{q}%"))
        rows = query.order_by(desc(DBQuestion.created_at)).limit(limit).all()
        return [{
            "id": r.id, "text": r.text, "conversation_id": r.conversation_id,
            "customer_id": r.customer_id, "theme_slug": r.theme_slug,
            "created_at": r.created_at.isoformat() if r.created_at else None,
        } for r in rows]
    finally:
        db.close()


# ═══════════════════ INDIVIDUALS (клиенты-физики) — отдельная линия ═══════════════════
# Только отображение: чат ES+EN, ссылка, продуктовые флаги. Без топиков/оценки.

def _ind_translate_chunk(texts: list):
    """Переводит список ES-строк одним вызовом DeepSeek → list[str] той же длины или None."""
    numbered = "\n".join(f"{j}. {t}" for j, t in enumerate(texts))
    prompt = ("Translate each numbered Spanish line to natural English. "
              "Return ONLY a JSON array of strings, exactly the same length and order, no numbering.\n\n" + numbered)
    try:
        resp = EVALUATOR_CLIENT.chat.completions.create(
            model="deepseek-chat", messages=[{"role": "user", "content": prompt}],
            max_tokens=8000, temperature=0.1)
        content = (resp.choices[0].message.content or "").strip()
        content = re.sub(r"^```json\s*", "", content); content = re.sub(r"\s*```$", "", content)
        arr = json.loads(content)
        if isinstance(arr, list) and len(arr) == len(texts):
            return [str(x) for x in arr]
    except Exception as e:
        print(f"[ind-translate chunk] {e}")
    return None


def _translate_individual(dlg, chunk: int = 15) -> bool:
    """Переводит транскрипт диалога физика ES→EN: чанками по `chunk` реплик; если чанк
    не выровнялся — пофразовый фолбэк через translate_to_english (надёжно).
    status=translated только когда ВСЕ реплики переведены, иначе остаётся pending."""
    from sqlalchemy.orm.attributes import flag_modified
    turns = list(dlg.transcript or [])
    idxs = [i for i, t in enumerate(turns) if (t.get("text") or "").strip() and not t.get("text_en")]
    if not idxs:
        dlg.status = "translated"
        return True
    changed = False
    for s in range(0, len(idxs), chunk):
        group = idxs[s:s + chunk]
        arr = _ind_translate_chunk([turns[i]["text"] for i in group])
        if arr:
            for j, i in enumerate(group):
                turns[i]["text_en"] = arr[j]; changed = True
        else:                                   # фолбэк: по одной реплике
            for i in group:
                en = translate_to_english(turns[i]["text"])
                if en:
                    turns[i]["text_en"] = en; changed = True
    if changed:
        dlg.transcript = turns
        flag_modified(dlg, "transcript")
    done = all(turns[i].get("text_en") for i in idxs)
    dlg.status = "translated" if done else "pending"
    return done


@app.post("/admin/individuals/translate")
def admin_individuals_translate(batch: int = 5):
    """Переводит пачку непереведённых диалогов физиков. Гоняется циклом до конца."""
    if not _ds_on():
        return {"disabled": True, "done": 0, "remaining": None}
    db = SessionLocal()
    try:
        # claim distinct rows so несколько параллельных воркеров не берут одни и те же
        q = db.query(DBIndividual).filter(DBIndividual.status != "translated").limit(batch)
        try:
            pend = q.with_for_update(skip_locked=True).all()
        except Exception:
            pend = q.all()   # sqlite / нет поддержки — fallback
        done = 0
        for d in pend:
            if _translate_individual(d):
                done += 1
        db.commit()
        remaining = db.query(func.count(DBIndividual.id)).filter(DBIndividual.status != "translated").scalar() or 0
        return {"translated_this_batch": done, "remaining": remaining, "done": remaining == 0}
    finally:
        db.close()


def _ind_products(p):
    """Список активных продуктовых флагов физика для бейджей."""
    if not p:
        return []
    names = {"cc": "Credit card", "dc": "Debit", "garantizada": "Garantizada",
             "plata_plus": "Plata+", "inv": "Investments", "cl": "Loan", "pyme": "PyME"}
    return [names[k] for k in names if p.get(k) is True]


@app.get("/individuals/conversations")
def individuals_conversations(limit: int = 500, customer_id: Optional[str] = None,
                              days: Optional[int] = None, from_date: Optional[str] = None,
                              to_date: Optional[str] = None):
    """Лента диалогов физиков (последние первые)."""
    db = SessionLocal()
    try:
        q = db.query(DBIndividual)
        if customer_id:
            q = q.filter(DBIndividual.customer_id == customer_id)
        if from_date and to_date:
            try:
                fd = datetime.fromisoformat(from_date); td = datetime.fromisoformat(to_date)
                q = q.filter(DBIndividual.created_at >= datetime(fd.year, fd.month, fd.day),
                             DBIndividual.created_at < datetime(td.year, td.month, td.day) + timedelta(days=1))
            except ValueError:
                pass
        elif days:
            q = q.filter(DBIndividual.created_at >= datetime.utcnow() - timedelta(days=days))
        rows = q.order_by(desc(DBIndividual.created_at)).limit(limit).all()
        return [{
            "id": c.id, "type": c.type, "customer_id": c.customer_id,
            "tags": c.tags, "record_url": c.record_url,
            "products": _ind_products(c.products),
            "turns": len(c.transcript or []),
            "created_at": c.created_at.isoformat() if c.created_at else None,
            "len_sec": c.len_sec,
        } for c in rows]
    finally:
        db.close()


@app.get("/individuals/conversations/{dlg_id}")
def individuals_conversation(dlg_id: str):
    """Полный диалог физика (ES+EN, ссылка, продукты) + история этого клиента.
    Переводит лениво, если ещё не переведён."""
    db = SessionLocal()
    try:
        c = db.query(DBIndividual).filter_by(id=dlg_id).first()
        if not c:
            return {"error": "not found"}
        # перевод НЕ блокирует открытие: EN проставляет фоновый бэкфилл
        # (/admin/individuals/translate). Не переведённые реплики UI покажет как ES.
        history = []
        if c.customer_id:
            others = (db.query(DBIndividual)
                        .filter(DBIndividual.customer_id == c.customer_id, DBIndividual.id != c.id)
                        .order_by(desc(DBIndividual.created_at)).all())
            history = [{"id": o.id, "type": o.type, "tags": o.tags,
                        "created_at": o.created_at.isoformat() if o.created_at else None}
                       for o in others]
        return {
            "id": c.id, "type": c.type, "customer_id": c.customer_id,
            "tags": c.tags, "record_url": c.record_url,
            "products": _ind_products(c.products),
            "transcript": c.transcript or [],
            "len_sec": c.len_sec, "n_tasks": c.n_tasks,
            "created_at": c.created_at.isoformat() if c.created_at else None,
            "customer_history": history,
        }
    finally:
        db.close()


@app.get("/individuals/customers")
def individuals_customers(limit: int = 300):
    """Список клиентов-физиков с агрегатами (по customer_id)."""
    db = SessionLocal()
    try:
        rows = (db.query(DBIndividual).filter(DBIndividual.customer_id.isnot(None)).all())
        from collections import defaultdict
        agg = defaultdict(lambda: {"count": 0, "first": None, "last": None, "products": set(), "tags": defaultdict(int)})
        for c in rows:
            a = agg[c.customer_id]
            a["count"] += 1
            if c.created_at:
                a["first"] = min(a["first"], c.created_at) if a["first"] else c.created_at
                a["last"] = max(a["last"], c.created_at) if a["last"] else c.created_at
            for p in _ind_products(c.products):
                a["products"].add(p)
            for t in (c.tags or "").split("|"):
                t = t.strip()
                if t:
                    a["tags"][t] += 1
        out = []
        for cid, a in agg.items():
            out.append({
                "customer_id": cid, "count": a["count"],
                "first_at": a["first"].isoformat() if a["first"] else None,
                "last_at": a["last"].isoformat() if a["last"] else None,
                "products": sorted(a["products"]),
                "top_tags": [t for t, _ in sorted(a["tags"].items(), key=lambda x: -x[1])[:6]],
            })
        out.sort(key=lambda x: -x["count"])
        return out[:limit]
    finally:
        db.close()


@app.get("/individuals/customers/{customer_id}")
def individuals_customer(customer_id: str):
    """Профиль клиента-физика: все его диалоги с транскриптами (для инлайн-просмотра)."""
    db = SessionLocal()
    try:
        rows = (db.query(DBIndividual).filter(DBIndividual.customer_id == customer_id)
                  .order_by(desc(DBIndividual.created_at)).all())
        # перевод НЕ блокирует открытие профиля — его делает фоновый бэкфилл
        convs = [{
            "id": c.id, "type": c.type, "tags": c.tags, "record_url": c.record_url,
            "products": _ind_products(c.products), "turns": len(c.transcript or []),
            "transcript": c.transcript or [],
            "created_at": c.created_at.isoformat() if c.created_at else None,
        } for c in rows]
        products = sorted({p for c in rows for p in _ind_products(c.products)})
        return {
            "customer_id": customer_id, "count": len(rows),
            "first_at": convs[-1]["created_at"] if convs else None,
            "last_at": convs[0]["created_at"] if convs else None,
            "products": products,
            "conversations": convs,
        }
    finally:
        db.close()


@app.get("/privacy")
def privacy_policy():
    from fastapi.responses import HTMLResponse
    html = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>ScoreOPS Inspector — Privacy Policy</title>
  <style>
    body { font-family: -apple-system, sans-serif; max-width: 720px; margin: 60px auto;
           padding: 0 24px; color: #1e1e2e; line-height: 1.7; }
    h1 { color: #6d28d9; }
    h2 { color: #374151; margin-top: 32px; }
    p, li { color: #4b5563; }
    footer { margin-top: 48px; color: #9ca3af; font-size: 13px; }
  </style>
</head>
<body>
  <h1>ScoreOPS Inspector — Privacy Policy</h1>
  <p><strong>Last updated: May 1, 2026</strong></p>

  <h2>What this extension does</h2>
  <p>ScoreOPS Inspector is an internal quality assurance tool for Plata Bank support teams.
     It automates customer-simulation conversations in the Plata Bank support chat widget
     and evaluates support agent responses.</p>

  <h2>Data collected</h2>
  <ul>
    <li>Text content of support chat messages on <strong>bancoplata.mx</strong></li>
    <li>Agent response times and names (as displayed in the chat widget)</li>
    <li>AI-generated evaluation scores and explanations</li>
  </ul>
  <p>No personal data of real customers is collected. The simulated customer personas
     are entirely synthetic (AI-generated fictional profiles).</p>

  <h2>How data is used</h2>
  <p>Collected data is sent exclusively to the ScoreOPS backend server
     (<code>web-production-48192.up.railway.app</code>) and stored in a private
     PostgreSQL database. Data is used solely for internal QA reporting and
     agent performance improvement within Plata Bank.</p>

  <h2>Data sharing</h2>
  <p>Data is <strong>not sold, shared, or disclosed</strong> to any third party.
     It is accessible only to authorized Plata Bank QA personnel.</p>

  <h2>Data retention</h2>
  <p>Session logs are retained for QA analysis purposes and may be deleted upon request.</p>

  <h2>Contact</h2>
  <p>For questions about this policy, contact the ScoreOPS administrator.</p>

  <footer>ScoreOPS Inspector · Internal QA Tool · Plata Bank PFAE</footer>
</body>
</html>"""
    return HTMLResponse(content=html)


# Pages store: POST /admin/pages/{name} -> GET /dashboard-pages/{name} (see pages.py)
from pages import router as pages_router  # noqa: E402
app.include_router(pages_router)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
