import asyncio
import base64
import json
import logging
import os
import re
import subprocess
import threading
import time
import uuid
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import httpx
import requests
import uvicorn
from fastapi import Cookie, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

from moviebox_api import (
    MovieBoxAuth,
    MovieBoxClient,
    MovieBoxContent,
    MovieBoxStream,
    MovieBoxUser,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("cinova.backend")


_keep_alive_state: Dict[str, Any] = {
    "enabled": False,
    "target_url": None,
    "interval_seconds": 300,
    "ping_count": 0,
    "last_ping_at": None,
    "last_status": None,
    "last_error": None,
}


def _resolve_keep_alive_url() -> str:
    explicit = (os.getenv("KEEP_ALIVE_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").strip()
    if explicit.startswith("http"):
        return explicit
    hostname = (os.getenv("RENDER_EXTERNAL_HOSTNAME") or "").strip()
    if hostname:
        return f"https://{hostname}"
    return ""


async def _keep_alive_loop(target_url: str, interval_seconds: int = 300) -> None:
    health_url = f"{target_url.rstrip('/')}/health"
    await asyncio.sleep(15)
    async with httpx.AsyncClient(timeout=20.0) as client:
        while True:
            try:
                resp = await client.get(health_url, headers={"User-Agent": "CINOVA-KeepAlive/1.0"})
                _keep_alive_state["ping_count"] += 1
                _keep_alive_state["last_ping_at"] = int(time.time())
                _keep_alive_state["last_status"] = resp.status_code
                _keep_alive_state["last_error"] = None
                logger.info("Keep-alive ping %s -> %s", health_url, resp.status_code)
            except Exception as e:
                _keep_alive_state["last_ping_at"] = int(time.time())
                _keep_alive_state["last_error"] = str(e)
                logger.warning("Keep-alive ping failed: %s", e)
            await asyncio.sleep(interval_seconds)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task: Optional[asyncio.Task] = None
    external_url = _resolve_keep_alive_url()
    if external_url.startswith("http"):
        interval = max(60, int(os.getenv("KEEP_ALIVE_INTERVAL_SECONDS", "300")))
        _keep_alive_state["enabled"] = True
        _keep_alive_state["target_url"] = external_url
        _keep_alive_state["interval_seconds"] = interval
        task = asyncio.create_task(_keep_alive_loop(external_url, interval))
        logger.info("Started keep-alive task -> %s every %ds", external_url, interval)
    try:
        yield
    finally:
        if task:
            task.cancel()


app = FastAPI(title="CINOVA MovieBox Backend Service", version="1.0.0", lifespan=lifespan)

# Configurable CORS (no hardcoded wildcard secrets)
_allowed_origins = [
    origin.strip()
    for raw in (os.getenv("CORS_ORIGINS", ""), os.getenv("FRONTEND_URL", ""))
    for origin in raw.split(",")
    if origin.strip()
]
if _allowed_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=sorted(set(_allowed_origins)),
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

# Lightweight sliding-window rate limiter per client IP
RATE_LIMIT_MAX_REQUESTS = int(os.getenv("RATE_LIMIT_MAX", "180"))
RATE_LIMIT_WINDOW_SEC = int(os.getenv("RATE_LIMIT_WINDOW", "60"))
_rate_buckets: Dict[str, deque] = defaultdict(deque)
_rate_lock = threading.Lock()


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    if request.url.path in ("/", "/health"):
        return await call_next(request)
    client_ip = request.client.host if request.client else "unknown"
    now = time.monotonic()
    with _rate_lock:
        bucket = _rate_buckets[client_ip]
        while bucket and now - bucket[0] > RATE_LIMIT_WINDOW_SEC:
            bucket.popleft()
        if len(bucket) >= RATE_LIMIT_MAX_REQUESTS:
            return JSONResponse(
                status_code=429,
                content={"code": 429, "detail": "Rate limit exceeded. Please retry shortly."},
            )
        bucket.append(now)
    return await call_next(request)


sessions: Dict[str, Dict[str, Any]] = {}
_sessions_lock = threading.Lock()
SESSION_TTL_SECONDS = 3600 * 24 * 7

HISTORY_FILE = os.getenv("CINOVA_HISTORY_FILE", "local_history.json")
WATCHLIST_FILE = os.getenv("CINOVA_WATCHLIST_FILE", "local_watchlist.json")


def _load_json_file(path: str, default: Any) -> Any:
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logger.error("Failed to load %s: %s", path, e)
    return default


def _save_json_file(path: str, data: Any) -> None:
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error("Failed to save %s: %s", path, e)


def _resolve_sid(session_id: Optional[str], x_session_id: Optional[str]) -> Optional[str]:
    return x_session_id or session_id


_preferred_upstream: Optional[tuple] = None
_preferred_lock = threading.Lock()


def get_session(session_id: Optional[str] = None) -> Dict[str, Any]:
    now = time.time()
    with _sessions_lock:
        expired = [k for k, v in sessions.items() if now - v.get("last_used", 0) > SESSION_TTL_SECONDS]
        for k in expired:
            sessions.pop(k, None)

        if session_id and session_id in sessions:
            sessions[session_id]["last_used"] = now
            return sessions[session_id]

        sid = str(uuid.uuid4())
        auth = MovieBoxAuth()
        client = MovieBoxClient(auth=auth)
        session_obj = {
            "id": sid,
            "auth": auth,
            "client": client,
            "content": MovieBoxContent(client),
            "stream": MovieBoxStream(client),
            "user": MovieBoxUser(client),
            "last_used": now,
        }
        sessions[sid] = session_obj

    env_host = os.getenv("MOVIEBOX_BASE_URL", "").strip()
    candidate_hosts = ([env_host] if env_host else []) + [
        h for h in MovieBoxClient.FALLBACK_HOSTS if h != env_host
    ]
    region_profiles = [
        ("SG", "Asia/Singapore", "90101"),
        ("US", "America/New_York", "90101"),
        ("IN", "Asia/Kolkata", "404"),
    ]
    combos = [(h, reg, tz, sp) for reg, tz, sp in region_profiles for h in candidate_hosts]
    with _preferred_lock:
        if _preferred_upstream and _preferred_upstream in combos:
            combos.remove(_preferred_upstream)
            combos.insert(0, _preferred_upstream)

    selected = False
    for host, reg, tz, sp in combos[:6]:
        session_obj["auth"].client_info["region"] = reg
        session_obj["auth"].client_info["timezone"] = tz
        session_obj["auth"].client_info["sp_code"] = sp
        try:
            session_obj["client"].BASE_URL = host
            login_res = session_obj["client"].visitor_login()
            if login_res.get("status") == "success":
                probe = session_obj["client"].request(
                    "GET", "/wefeed-mobile-bff/tab-operating", params={"tabId": 1, "page": 1, "pageSize": 5}, timeout=6
                )
                pdata = probe.get("data") or {}
                pitems = pdata.get("list") or pdata.get("items") or pdata.get("subjects") or []
                if pitems:
                    with _preferred_lock:
                        globals()["_preferred_upstream"] = (host, reg, tz, sp)
                    logger.info("Selected upstream host=%s region=%s sp_code=%s (%d items)", host, reg, sp, len(pitems))
                    selected = True
                    break
        except Exception as e:
            logger.warning("Upstream probe failed host=%s region=%s: %s", host, reg, e)

    if not selected:
        session_obj["client"].BASE_URL = candidate_hosts[0]
        try:
            session_obj["client"].visitor_login()
        except Exception as e:
            logger.warning("Fallback visitor-login failed: %s", e)

    return session_obj


def _set_session_cookie(response: Response, sid: str) -> None:
    is_secure = os.getenv("COOKIE_SECURE", "false").lower() == "true"
    response.set_cookie(
        key="session_id",
        value=sid,
        httponly=True,
        samesite="lax",
        secure=is_secure,
        max_age=3600 * 24 * 30,
    )


@app.get("/")
def root_health():
    return {"status": "ok", "service": "cinova-moviebox-backend"}


@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "service": "cinova-moviebox-backend",
        "keep_alive": _keep_alive_state,
    }


@app.get("/debug/upstream")
def debug_upstream():
    egress = {}
    try:
        egress = requests.get("https://ipinfo.io/json", timeout=5).json()
    except Exception as e:
        egress = {"error": str(e)}

    results = []
    for host in MovieBoxClient.FALLBACK_HOSTS:
        for reg, tz, sp in (("SG", "Asia/Singapore", "90101"), ("US", "America/New_York", "90101"), ("IN", "Asia/Kolkata", "404")):
            try:
                c = MovieBoxClient()
                c.BASE_URL = host
                c.auth.client_info["region"] = reg
                c.auth.client_info["timezone"] = tz
                c.auth.client_info["sp_code"] = sp
                v = c.visitor_login()
                r = c.request("GET", "/wefeed-mobile-bff/tab-operating", params={"tabId": 1, "page": 1, "pageSize": 5})
                d = r.get("data") or {}
                items = d.get("list") or d.get("items") or d.get("subjects") or []
                results.append({
                    "host": host,
                    "region": reg,
                    "sp_code": sp,
                    "visitor": v.get("status"),
                    "visitor_msg": v.get("message"),
                    "code": r.get("code"),
                    "msg": r.get("msg") or r.get("message"),
                    "items_count": len(items),
                })
                if items:
                    break
            except Exception as e:
                results.append({"host": host, "region": reg, "error": str(e)})
    return {"egress": {"ip": egress.get("ip"), "country": egress.get("country"), "region": egress.get("region"), "org": egress.get("org")}, "probes": results}


class LoginRequest(BaseModel):
    account: str
    password: str
    authType: int = 1


class RegisterRequest(BaseModel):
    account: str
    password: str
    otp: str
    authType: int = 1


class OtpRequest(BaseModel):
    account: str
    authType: int = 1
    type: int = 1  # 1: Register, 2: Login


class ProgressReport(BaseModel):
    subject_id: str
    progress_ms: int
    total_ms: int
    status: int = 1


@app.post("/request-otp")
def request_otp(
    req: OtpRequest,
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    res = s["client"].request_otp(req.account, req.authType, req.type)
    if res.get("status") == "error":
        raise HTTPException(status_code=400, detail=res.get("message", "OTP request failed"))
    return {**res, "session_id": s["id"]}


@app.post("/login")
def login(
    req: LoginRequest,
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    res = s["client"].login(req.account, req.password, req.authType)
    if res.get("status") == "error":
        raise HTTPException(status_code=400, detail=res.get("message", "Invalid credentials"))
    _set_session_cookie(response, s["id"])
    return {**res, "session_id": s["id"]}


@app.post("/register")
def register(
    req: RegisterRequest,
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    res = s["client"].register(req.account, req.password, req.otp, req.authType)
    if res.get("status") == "error":
        raise HTTPException(status_code=400, detail=res.get("message", "Registration failed"))
    _set_session_cookie(response, s["id"])
    return {**res, "session_id": s["id"]}


@app.post("/logout")
def logout(
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    sid = _resolve_sid(session_id, x_session_id)
    with _sessions_lock:
        if sid and sid in sessions:
            sessions[sid]["client"].logout()
            del sessions[sid]
    response.delete_cookie("session_id")
    return {"status": "success"}


@app.get("/user-info")
def get_user_info(
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])

    if s["auth"].is_guest_mode:
        return {"logged_in": False, "mode": "Guest Access", "session_id": s["id"]}

    profile = s["auth"].user_info or {}
    try:
        prof_res = s["user"].get_profile()
        if isinstance(prof_res, dict) and isinstance(prof_res.get("data"), dict):
            profile = {**profile, **prof_res["data"]}
    except Exception:
        pass

    return {
        "logged_in": True,
        "mode": "Official Account",
        "user": profile,
        "session_id": s["id"],
    }


def map_actor(actor: dict) -> dict:
    avatar = actor.get("avatarUrl") or actor.get("avatar") or actor.get("photo") or actor.get("poster") or ""
    if isinstance(avatar, dict):
        avatar = avatar.get("url") or ""
    if isinstance(avatar, str) and avatar.startswith("//"):
        avatar = "https:" + avatar
    return {
        "name": actor.get("name") or actor.get("actorName") or "Unknown",
        "role": actor.get("character") or actor.get("role") or "Cast",
        "avatar": avatar,
    }


def _extract_image_url(item: dict) -> str:
    for key in ("poster", "cover", "horizontalPoster", "horizontalCover", "banner"):
        val = item.get(key)
        if isinstance(val, dict):
            u = val.get("url") or (val.get("image") or {}).get("url")
            if u:
                return "https:" + u if u.startswith("//") else u
        elif isinstance(val, str) and (val.startswith("http") or val.startswith("//")):
            return "https:" + val if val.startswith("//") else val

    img_terms = ("image", "img", "thumb", "thumbnail", "poster", "cover", "icon", "banner", "pic", "picture")
    for term in img_terms:
        val = item.get(term)
        if isinstance(val, dict) and val.get("url"):
            u = val["url"]
            return "https:" + u if u.startswith("//") else u
        if isinstance(val, str) and (val.startswith("http") or val.startswith("//")):
            return "https:" + val if val.startswith("//") else val
    return ""


def _extract_backdrop_url(item: dict, fallback_poster: str) -> str:
    for key in ("preVideoCover", "horizontalPoster", "horizontalCover", "banner"):
        val = item.get(key)
        if isinstance(val, dict) and val.get("url"):
            u = val["url"]
            return "https:" + u if u.startswith("//") else u
        if isinstance(val, str) and (val.startswith("http") or val.startswith("//")):
            return "https:" + val if val.startswith("//") else val
    stills = item.get("stills")
    if isinstance(stills, list) and stills:
        first = stills[0]
        if isinstance(first, dict) and first.get("url"):
            u = first["url"]
            return "https:" + u if u.startswith("//") else u
    return fallback_poster


def map_item(src: dict, depth: int = 0) -> dict:
    item = src["subject"] if isinstance(src.get("subject"), dict) else src
    sid = str(item.get("subjectId") or item.get("id") or "")

    title = (
        item.get("title")
        or item.get("name")
        or item.get("subjectName")
        or item.get("subject_name")
        or item.get("categoryName")
        or item.get("content")
        or item.get("keyword")
        or item.get("itemName")
        or item.get("showTitle")
        or item.get("titleName")
        or item.get("label")
        or src.get("title")
        or src.get("name")
        or "Unknown"
    )

    dlink = str(item.get("deepLink") or src.get("deepLink") or "")
    action_type = "movie"
    category_id = None
    if dlink:
        if "/home/category" in dlink:
            action_type = "category"
            if "categoryType=" in dlink:
                category_id = dlink.split("categoryType=")[1].split("&")[0]
                if not sid or sid == "0":
                    sid = category_id
        elif "/playlist/detail" in dlink:
            action_type = "playlist"
            if "playlistId=" in dlink and (not sid or sid == "0"):
                sid = dlink.split("playlistId=")[1].split("&")[0]
        elif "/movie/detail" in dlink:
            action_type = "movie"
            if "subjectId=" in dlink and (not sid or sid == "0"):
                sid = dlink.split("subjectId=")[1].split("&")[0]
        elif "/actor/" in dlink:
            action_type = "actor"
            if "actorId=" in dlink and (not sid or sid == "0"):
                sid = dlink.split("actorId=")[1].split("&")[0]
        elif "/post/" in dlink or "detailVideo" in dlink:
            action_type = "post"
            if "id=" in dlink and (not sid or sid == "0"):
                sid = dlink.split("id=")[1].split("&")[0]

    poster_url = _extract_image_url(item)
    backdrop_url = _extract_backdrop_url(item, poster_url)

    score = item.get("imdbRatingValue") or item.get("imdbRate") or item.get("starRating") or item.get("score") or "N/A"
    release_date = str(item.get("releaseDate") or item.get("releaseTime") or item.get("year") or "")
    display_year = release_date[:4] if len(release_date) >= 4 else "N/A"

    duration_seconds = item.get("durationSeconds") or 0
    runtime = item.get("duration") or item.get("runtime") or item.get("minute")
    if isinstance(runtime, int):
        runtime = f"{runtime}m"
    elif (not runtime or runtime == "") and isinstance(duration_seconds, int) and duration_seconds > 0:
        mins = max(1, duration_seconds // 60)
        runtime = f"{mins // 60}h {mins % 60}m" if mins >= 60 else f"{mins}m"

    genre_raw = item.get("genre") or item.get("genres") or item.get("category") or ""
    if isinstance(genre_raw, list):
        genres = [str(g).strip() for g in genre_raw if str(g).strip()]
    elif isinstance(genre_raw, str):
        genres = [g.strip() for g in genre_raw.split(",") if g.strip()]
    else:
        genres = []

    raw_type = item.get("subjectType") or item.get("type") or item.get("subject_type")
    if not raw_type:
        raw_type = 2 if (item.get("episodeCount") or item.get("seasonCount") or item.get("seNum")) else 1

    is_fav = any(
        [
            item.get("isFavorite") in (1, True),
            item.get("is_favorite") == 1,
            item.get("fav") == 1,
            item.get("is_fav") == 1,
            item.get("isLike") == 1,
            item.get("is_like") == 1,
            item.get("wantToSee") == 1,
            item.get("likeStatus") == 1,
            item.get("collected") == 1,
            item.get("isCollect") in (1, True),
            item.get("collectedStatus") == 1,
            str(item.get("likeType")) == "1",
        ]
    )

    return {
        "subjectId": sid,
        "id": sid,
        "title": title,
        "cover": poster_url,
        "poster": poster_url,
        "backdrop": backdrop_url,
        "score": str(score),
        "releaseTime": display_year,
        "subjectType": raw_type,
        "runtime": str(runtime) if runtime else "",
        "durationSeconds": duration_seconds,
        "genres": genres,
        "country": item.get("countryName") or "",
        "contentRating": item.get("contentRating") or "",
        "seasonCount": item.get("seNum") or item.get("seasonCount") or 0,
        "season": item.get("season"),
        "episode": item.get("episode") or item.get("ep"),
        "seeTime": item.get("seeTime"),
        "seenStatus": item.get("seenStatus"),
        "likeStatus": 1 if is_fav else 0,
        "description": item.get("description") or "",
        "actionType": action_type,
        "categoryId": category_id,
        "deepLink": dlink,
        "isPost": action_type == "post",
        "streamUrl": item.get("playUrl", {}).get("playUrl") if isinstance(item.get("playUrl"), dict) else None,
        "isCollection": bool(item.get("isCollection", False)),
    }


def format_tab_sections(items: list) -> list:
    sections = []
    is_direct = True
    for row in items:
        if isinstance(row, dict) and any(
            row.get(k) for k in ("list", "items", "subjects", "movieList", "customData", "banner")
        ):
            is_direct = False
            break

    if is_direct and items:
        mapped = [map_item(m) for m in items if isinstance(m, dict) and (m.get("subjectId") or m.get("id"))]
        if mapped:
            return [{"title": "Featured", "type": "SUBJECTS_MOVIE", "items": mapped}]

    for row in items:
        if not isinstance(row, dict):
            continue
        title = row.get("title") or row.get("name") or "Section"
        inner = []
        for k in ("list", "items", "subjects", "movieList"):
            if isinstance(row.get(k), list) and row[k]:
                inner = row[k]
                break
        if not inner and isinstance(row.get("customData"), dict) and isinstance(row["customData"].get("items"), list):
            inner = row["customData"]["items"]
        if not inner and isinstance(row.get("banner"), dict) and isinstance(row["banner"].get("banners"), list):
            inner = row["banner"]["banners"]

        real_movies = []
        for i in inner:
            if not isinstance(i, dict):
                continue
            if isinstance(i.get("subject"), dict):
                real_movies.append(i["subject"])
            elif i.get("subjectId") or i.get("id"):
                real_movies.append(i)

        if real_movies:
            mapped = [map_item(m) for m in real_movies]
            sections.append(
                {
                    "title": title,
                    "type": str(row.get("subjectType") or row.get("type") or "SUBJECTS_MOVIE"),
                    "items": mapped,
                }
            )
    return sections


def _extract_items(value: Any, depth: int = 0) -> list:
    if value is None or depth > 6:
        return []
    if isinstance(value, list):
        flattened = []
        for item in value:
            if isinstance(item, dict) and any(
                isinstance(item.get(k), (list, dict)) for k in ("items", "list", "subjects", "movieList", "data")
            ):
                nested = next(
                    (item.get(k) for k in ("items", "list", "subjects", "movieList", "data") if item.get(k) is not None),
                    None,
                )
                flattened.extend(_extract_items(nested, depth + 1) or [item])
            else:
                flattened.append(item)
        return flattened
    if isinstance(value, dict):
        for key in ("items", "list", "subjects", "movieList", "results", "data"):
            if key in value:
                items = _extract_items(value[key], depth + 1)
                if items:
                    return items
    return []


@app.get("/home")
def get_home(
    response: Response,
    page: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    res = s["content"].get_categories(category_id=1, page=page)
    data = res.get("data") or {}
    items = data.get("list") or data.get("items") or data.get("subjects") or []
    return {"code": 0, "data": {"list": format_tab_sections(items)}}


@app.get("/movies")
def get_movies(
    response: Response,
    page: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    res = s["content"].get_categories(category_id=2, page=page)
    data = res.get("data") or {}
    items = data.get("list") or data.get("items") or data.get("subjects") or []
    return {"code": 0, "data": {"list": format_tab_sections(items)}}


@app.get("/series")
def get_series(
    response: Response,
    page: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    sections = []
    for tab_id, fallback_title in ((19, "Western TV Series"), (18, "Asian Drama"), (5, "Web Series")):
        try:
            res = s["content"].get_categories(category_id=tab_id, page=page)
            data = res.get("data") or {}
            items = data.get("list") or data.get("items") or data.get("subjects") or []
            tab_sections = format_tab_sections(items)
            for sec in tab_sections:
                if sec.get("title") == "Featured":
                    sec["title"] = fallback_title
            sections.extend(tab_sections)
        except Exception as e:
            logger.warning("Series tab %d error: %s", tab_id, e)
    return {"code": 0, "data": {"list": sections}}


@app.get("/anime")
def get_anime(
    response: Response,
    page: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    res = s["content"].get_categories(category_id=8, page=page)
    data = res.get("data") or {}
    items = data.get("list") or data.get("items") or data.get("subjects") or []
    return {"code": 0, "data": {"list": format_tab_sections(items)}}


@app.get("/western")
def get_western(page: int = 1, session_id: Optional[str] = Cookie(None), x_session_id: Optional[str] = Header(None)):
    s = get_session(_resolve_sid(session_id, x_session_id))
    res = s["content"].get_categories(category_id=19, page=page)
    data = res.get("data") or {}
    items = data.get("list") or data.get("items") or data.get("subjects") or []
    return {"code": 0, "data": {"list": format_tab_sections(items)}}


@app.get("/asian")
def get_asian(page: int = 1, session_id: Optional[str] = Cookie(None), x_session_id: Optional[str] = Header(None)):
    s = get_session(_resolve_sid(session_id, x_session_id))
    res = s["content"].get_categories(category_id=18, page=page)
    data = res.get("data") or {}
    items = data.get("list") or data.get("items") or data.get("subjects") or []
    return {"code": 0, "data": {"list": format_tab_sections(items)}}


@app.get("/tab/{tab_id}")
def get_tab_generic(tab_id: int, page: int = 1, session_id: Optional[str] = Cookie(None), x_session_id: Optional[str] = Header(None)):
    s = get_session(_resolve_sid(session_id, x_session_id))
    res = s["content"].get_categories(category_id=tab_id, page=page)
    data = res.get("data") or {}
    items = data.get("list") or data.get("items") or data.get("subjects") or []
    return {"code": 0, "data": {"list": format_tab_sections(items)}}


@app.get("/trending")
def get_trending(
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    for fn in (
        lambda: s["content"].get_trending(),
        lambda: s["content"].get_home_list(category_id=1),
        lambda: s["content"].get_categories(category_id=1, page=1),
    ):
        try:
            res = fn()
            items = _extract_items(res)
            mapped = [map_item(i) for i in items[:40] if isinstance(i, dict) and (i.get("subjectId") or i.get("id"))]
            if mapped:
                return {"code": 0, "data": mapped}
        except Exception as e:
            logger.warning("Trending candidate failed: %s", e)
    return {"code": 0, "data": []}


@app.get("/discovery")
def get_discovery(
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    try:
        res = s["content"].get_discovery()
        items = _extract_items(res)
        return {"code": 0, "data": [map_item(i) for i in items[:24] if isinstance(i, dict)]}
    except Exception as e:
        logger.error("Discovery error: %s", e)
        return {"code": 0, "data": []}


@app.get("/rankings")
def get_rankings(
    response: Response,
    tabId: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    variants = ["/wefeed-mobile-bff/tab/ranking-list", "/tab/ranking-list", "/subject-api/ranking-list"]
    for v in variants:
        try:
            res = s["content"].get_rankings(v, tab_id=tabId)
            data = res.get("data")
            if not isinstance(data, dict):
                continue
            formatted = []
            if isinstance(data.get("subjects"), list) and data["subjects"]:
                formatted.append({"title": "Top Rankings", "items": [map_item(i) for i in data["subjects"][:20]]})
            else:
                lists = data.get("lists") or data.get("list")
                if isinstance(lists, list):
                    for l in lists:
                        if not isinstance(l, dict):
                            continue
                        title = l.get("name") or l.get("title") or "Rankings"
                        items = l.get("items") or l.get("list") or l.get("subjects") or []
                        if items:
                            formatted.append({"title": title, "items": [map_item(i) for i in items[:20]]})
            if formatted:
                return {"code": 0, "data": formatted}
        except Exception as e:
            logger.warning("Rankings variant %s error: %s", v, e)
    return {"code": 0, "data": []}


@app.get("/search-suggestions")
def get_search_suggestions(
    response: Response,
    q: Optional[str] = None,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    try:
        if q and q.strip():
            res = s["content"].search(q.strip(), page=1, page_size=10)
            items = _extract_items(res)
        else:
            res = s["content"].get_search_suggestions()
            items = _extract_items(res)

        suggestions: List[str] = []
        seen = set()
        for i in items:
            text = i if isinstance(i, str) else (
                i.get("keyword") or i.get("title") or i.get("name") if isinstance(i, dict) else None
            )
            if text and text not in seen:
                seen.add(text)
                suggestions.append(text)
        return {"code": 0, "data": suggestions[:15]}
    except Exception as e:
        logger.error("Search suggestions error: %s", e)
        return {"code": 0, "data": []}


@app.get("/search")
def search(
    response: Response,
    q: str,
    page: int = 1,
    subject_type: int = 0,
    type: Optional[int] = None,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    if not q.strip():
        return {"code": 0, "data": {"items": []}}
    effective_type = type if type is not None else subject_type
    res = s["content"].search(q.strip(), page=page, subject_type=effective_type)
    items = _extract_items(res)
    mapped = []
    seen_ids = set()
    for i in items:
        if not isinstance(i, dict):
            continue
        m = map_item(i)
        if m["subjectId"] and m["subjectId"] not in seen_ids:
            seen_ids.add(m["subjectId"])
            mapped.append(m)
    return {"code": 0, "data": {"items": mapped[:40]}}


@app.get("/detail/{subject_id}")
def get_detail(
    subject_id: str,
    response: Response,
    depth: int = 0,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    res = s["content"].get_movie_detail(subject_id)
    data = res.get("data") or {}

    if not data or not (data.get("title") or data.get("name")):
        raise HTTPException(status_code=404, detail="Title not found")

    if not s["auth"].is_guest_mode:
        try:
            wl_res = s["user"].get_watchlist(page=1, per_page=50)
            wl_items = wl_res.get("data", {}).get("items") or wl_res.get("data", {}).get("list") or []
            if any(str(w.get("subject_id") or w.get("id") or w.get("subjectId")) == str(subject_id) for w in wl_items):
                data["isFavorite"] = 1
        except Exception:
            pass

    mapped = map_item(data, depth=depth)
    raw_cast = data.get("staffList") or data.get("actorList") or []
    mapped["cast"] = [map_actor(a) for a in raw_cast if isinstance(a, dict)]

    # Similar / related titles
    related_items = []
    try:
        rel_res = s["content"].get_related_playback(subject_id)
        rel_raw = _extract_items(rel_res)
        related_items = [map_item(r) for r in rel_raw[:16] if isinstance(r, dict) and (r.get("subjectId") or r.get("id"))]
    except Exception:
        pass
    mapped["related"] = related_items

    # Audio languages / dubs
    all_languages = []
    for dub in data.get("dubs") or []:
        if isinstance(dub, dict):
            all_languages.append(
                {
                    "id": None,
                    "subjectId": str(dub.get("subjectId") or ""),
                    "name": dub.get("lanName") or "Audio Dub",
                    "type": "dub",
                }
            )
    for d in data.get("resourceDetectors") or []:
        if isinstance(d, dict):
            all_languages.append(
                {
                    "id": str(d.get("resourceId") or ""),
                    "subjectId": subject_id,
                    "name": d.get("name") or "Resource",
                    "type": "resource",
                }
            )
    mapped["languages"] = all_languages
    return {"code": 0, "data": mapped}


@app.get("/episodes/{series_id}")
def get_episodes(
    series_id: str,
    response: Response,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    res = s["content"].get_episode_list(series_id)
    data = res.get("data") or {}
    raw_seasons = data.get("seasons") or res.get("seasons") or data.get("seasonList") or data.get("list") or []

    mapped_seasons = []
    for s_raw in raw_seasons:
        if not isinstance(s_raw, dict):
            continue
        num = int(s_raw.get("se") or s_raw.get("seasonNumber") or 1)
        eps = []
        for key in ("allEp", "epList", "episodeList", "episodes", "list", "items"):
            pool = s_raw.get(key)
            if not pool:
                continue
            if isinstance(pool, str):
                for e_num in [x.strip() for x in pool.split(",") if x.strip()]:
                    eps.append({"episodeNumber": e_num, "title": f"Episode {e_num}", "id": f"{series_id}_{num}_{e_num}"})
            elif isinstance(pool, list):
                for item in pool:
                    if isinstance(item, dict):
                        en = item.get("ep") or item.get("episodeNumber") or item.get("episode_number")
                        if en is not None:
                            eps.append(
                                {
                                    "episodeNumber": str(en),
                                    "title": item.get("title") or f"Episode {en}",
                                    "id": f"{series_id}_{num}_{en}",
                                    "thumbnail": _extract_image_url(item),
                                    "description": item.get("description") or "",
                                    "runtime": str(item.get("duration") or item.get("runtime") or ""),
                                }
                            )
                    else:
                        eps.append({"episodeNumber": str(item), "title": f"Episode {item}", "id": f"{series_id}_{num}_{item}"})
            if eps:
                break

        if not eps:
            max_ep = s_raw.get("maxEp") or s_raw.get("max_ep") or 0
            if isinstance(max_ep, str) and max_ep.isdigit():
                max_ep = int(max_ep)
            if isinstance(max_ep, int) and max_ep > 0:
                for i in range(1, max_ep + 1):
                    eps.append({"episodeNumber": str(i), "title": f"Episode {i}", "id": f"{series_id}_{num}_{i}"})

        if eps:
            mapped_seasons.append({"seasonNumber": num, "episodes": eps})

    return {"code": 0, "data": {"seasons": mapped_seasons}}


def _is_trap_clip(url: str) -> bool:
    if not url:
        return True
    lower = url.lower()
    return (
        "notice.mp4" in lower
        or ("macdn.aoneroom.com" in lower and "/other/" in lower)
        or "1c7de0bd3393702d9191801f15f88f8d" in lower
        or "9a0461bc39da389663bf3dbb17091d3f" in lower
        or "80da52722ee7de7a4303290af6783424" in lower
        or "b164fbfb4347792950bdfbfb563d39d9" in lower
    )


def _decode_sign_cookie_urlprefix(sign_cookie: str) -> Optional[str]:
    if not sign_cookie or "urlprefix=" not in sign_cookie:
        return None
    try:
        raw = sign_cookie.split("urlprefix=", 1)[1].split(";", 1)[0].split("&", 1)[0].strip()
        padded = raw + "=" * (-len(raw) % 4)
        decoded = base64.b64decode(padded).decode("utf-8", errors="ignore").strip()
        if decoded.startswith("http"):
            return decoded.rstrip("/") + "/"
    except Exception:
        pass
    return None


@app.get("/stream/{subject_id}")
def get_stream(
    subject_id: str,
    response: Response,
    season: int = 1,
    episode: int = 1,
    quality: Optional[str] = "720p",
    resource_id: Optional[str] = None,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])

    try:
        subject_detail = s["content"].get_movie_detail(subject_id).get("data") or {}
        is_movie = str(subject_detail.get("subjectType") or subject_detail.get("type")) == "1"
    except Exception:
        subject_detail = {}
        is_movie = False

    res_se = None if is_movie else season
    res_ep = None if is_movie else episode

    res = s["stream"].get_play_info_v2(subject_id, season=res_se, episode=res_ep)
    data = res.get("data", {}) if isinstance(res, dict) else {}
    streams = list(data.get("streams") or data.get("streamList") or [])
    subtitles_source = list(data.get("subTitleList") or [])

    if not streams:
        res = s["stream"].get_play_info(subject_id, season=season, episode=episode, resource_id=resource_id)
        data = res.get("data", {}) if isinstance(res, dict) else {}
        streams = list(data.get("streamList") or data.get("streams") or [])
        subtitles_source = list(data.get("subTitleList") or subtitles_source)

    try:
        r2_se = 0 if is_movie else season
        r2_ep = 0 if is_movie else episode
        res2 = s["stream"].get_resources_v2(subject_id, season=r2_se, episode=r2_ep)
        for r_item in (res2.get("data") or {}).get("list") or []:
            r_link = r_item.get("resourceLink") or r_item.get("downloadUrl") or r_item.get("url")
            if r_link:
                streams.append(
                    {
                        "url": r_link,
                        "resolutions": str(r_item.get("resolution") or "720"),
                        "quality": f"{r_item.get('resolution')}p" if r_item.get("resolution") else "Auto",
                        "signCookie": r_item.get("signCookie") or "",
                        "codecName": r_item.get("codecName") or "",
                        "id": str(r_item.get("resourceId") or ""),
                        "duration": r_item.get("duration") or 0,
                    }
                )
    except Exception as e:
        logger.warning("resource/v2 mirror lookup failed: %s", e)

    # Recover trap clips via signCookie urlprefix or resource-position/v2
    recovered: List[Dict[str, Any]] = []
    for st in streams:
        st_url = st.get("url") or ""
        st_cookie = st.get("signCookie") or ""
        st_rid = str(st.get("id") or "")
        if _is_trap_clip(st_url):
            prefix = _decode_sign_cookie_urlprefix(st_cookie)
            if prefix:
                for suffix in ("index.mpd", "index.m3u8"):
                    cand_url = prefix + suffix
                    recovered.append({**st, "url": cand_url})
            if st_rid:
                try:
                    rec_res = s["stream"].recover_resource_position_v2(subject_id, st_rid, st_url)
                    for rec_item in (rec_res.get("data") or {}).get("list") or []:
                        real_link = rec_item.get("resourceLink") or rec_item.get("url")
                        if real_link and not _is_trap_clip(real_link):
                            recovered.append(
                                {
                                    "url": real_link,
                                    "quality": f"{rec_item.get('resolution')}p"
                                    if rec_item.get("resolution")
                                    else st.get("quality", "Auto"),
                                    "signCookie": rec_item.get("signCookie") or st_cookie,
                                    "codecName": rec_item.get("codecName") or st.get("codecName", ""),
                                    "id": str(rec_item.get("resourceId") or st_rid),
                                    "duration": rec_item.get("duration") or st.get("duration", 0),
                                }
                            )
                except Exception:
                    pass
        else:
            recovered.append(st)

    if recovered:
        streams = recovered

    # Fallback to detail resourceDetectors
    if not streams:
        for det in subject_detail.get("resourceDetectors") or []:
            if resource_id and str(det.get("resourceId")) != str(resource_id):
                continue
            for res_item in det.get("resolutionList") or []:
                if not is_movie:
                    item_se = res_item.get("se") or res_item.get("season")
                    item_ep = res_item.get("ep") or res_item.get("episode")
                    if item_se is not None and item_ep is not None:
                        if int(item_se) != int(season) or int(item_ep) != int(episode):
                            continue
                stream_url = res_item.get("resourceLink") or res_item.get("downloadUrl")
                if stream_url and not _is_trap_clip(stream_url):
                    streams.append(
                        {
                            "url": stream_url,
                            "quality": f"{res_item.get('resolution')}p" if res_item.get("resolution") else "Auto",
                            "signCookie": det.get("signCookie") or res_item.get("signCookie") or "",
                            "codecName": res_item.get("codecName") or det.get("codecName") or "",
                            "id": str(res_item.get("resourceId") or det.get("resourceId") or ""),
                            "duration": res_item.get("duration") or det.get("duration") or 0,
                        }
                    )

    if not streams:
        raise HTTPException(status_code=404, detail="No playable streams available for this title.")

    global_cookie = (
        res.get("signCookie")
        or data.get("signCookie")
        or s["client"].session.cookies.get("signCookie")
        or ""
    )

    desired_q = (quality or "720p").lower().replace("p", "")

    def stream_sort_key(st: dict):
        u = (st.get("url") or "").lower()
        q = str(st.get("quality") or st.get("resolutions") or "").lower().replace("p", "")
        q_match = 0 if desired_q and desired_q in q else 1
        fmt_prio = 0 if ".m3u8" in u else (1 if ".mpd" in u else 2)
        return (q_match, fmt_prio)

    sorted_streams = sorted(streams, key=stream_sort_key)

    # Validate candidate stream reachability without crashing on SSL quirks
    working_stream = None
    for st in sorted_streams:
        u = st.get("url") or ""
        if not u:
            continue
        ck = st.get("signCookie") or global_cookie
        try:
            head_res = requests.head(
                u,
                headers={"User-Agent": "ExoPlayerLib/2.19.1", "Cookie": ck},
                timeout=4,
            )
            if head_res.status_code in (200, 206, 302):
                working_stream = st
                break
        except Exception:
            continue

    if not working_stream:
        working_stream = sorted_streams[0]

    working_url = working_stream.get("url", "")
    working_cookie = working_stream.get("signCookie") or global_cookie or ""
    is_hls = ".m3u8" in working_url.lower()
    is_dash = ".mpd" in working_url.lower()
    stream_referer = "https://sportslive.wine" if (is_hls or is_dash) else ""

    headers_dict = {"User-Agent": "ExoPlayerLib/2.19.1"}
    if working_cookie and "sign=" not in working_url:
        headers_dict["Cookie"] = (
            working_cookie
            if ("signCookie=" in working_cookie or "CloudFront-Policy" in working_cookie)
            else f"signCookie={working_cookie}"
        )
    if stream_referer:
        headers_dict["Referer"] = stream_referer

    # Duration calculation
    total_duration = int(working_stream.get("duration") or subject_detail.get("durationSeconds") or 0)
    if total_duration <= 0:
        runtime_str = str(subject_detail.get("runtime") or subject_detail.get("duration") or "0")
        digits = "".join(c for c in runtime_str if c.isdigit())
        if digits:
            total_duration = int(digits) * 60

    # Subtitles discovery
    all_subtitles: List[Dict[str, Any]] = []
    seen_sub_urls = set()

    def add_sub(sub: dict):
        if not isinstance(sub, dict):
            return
        u = sub.get("url") or ""
        if not u or "aa348f2541d13ffe" in u or u in seen_sub_urls:
            return
        seen_sub_urls.add(u)
        all_subtitles.append(
            {
                "id": str(sub.get("id") or len(all_subtitles)),
                "lan": sub.get("lan") or sub.get("languageCode") or "",
                "lanName": sub.get("lanName") or sub.get("language") or sub.get("lan") or "Subtitle",
                "url": u,
            }
        )

    for sub in subtitles_source:
        add_sub(sub)

    try:
        sub_rid = str(working_stream.get("id") or "") or subject_id
        ext_res = s["client"].request(
            "GET",
            "/wefeed-mobile-bff/subject-api/get-ext-captions",
            params={"resourceId": sub_rid, "subjectId": subject_id, "episode": episode},
        )
        ext_list = (ext_res.get("data") or {}).get("extCaptions") or (ext_res.get("data") or {}).get("list") or []
        for esub in ext_list:
            add_sub(esub)
    except Exception:
        pass

    best_sub = next(
        (s_item["url"] for s_item in all_subtitles if s_item["lan"] == "en" or "english" in s_item["lanName"].lower()),
        all_subtitles[0]["url"] if all_subtitles else None,
    )

    formatted_variants = []
    seen_q = set()
    for st in sorted_streams:
        u = st.get("url") or ""
        if not u:
            continue
        q_label = str(st.get("quality") or (f"{st['resolutions']}p" if st.get("resolutions") else "Auto"))
        if not q_label.lower().endswith("p") and q_label.isdigit():
            q_label = f"{q_label}p"
        ck = st.get("signCookie") or global_cookie or ""
        hdrs = {"User-Agent": "ExoPlayerLib/2.19.1"}
        if ck and "sign=" not in u:
            hdrs["Cookie"] = ck if ("signCookie=" in ck or "CloudFront-Policy" in ck) else f"signCookie={ck}"
        if ".m3u8" in u.lower() or ".mpd" in u.lower():
            hdrs["Referer"] = "https://sportslive.wine"
        formatted_variants.append(
            {
                "url": u,
                "quality": q_label,
                "codec": st.get("codecName") or st.get("codec") or "",
                "format": "hls" if ".m3u8" in u.lower() else ("dash" if ".mpd" in u.lower() else "mp4"),
                "streamId": str(st.get("id") or ""),
                "headers": hdrs,
            }
        )
        seen_q.add(q_label)

    return {
        "url": working_url,
        "cookie": working_cookie,
        "duration": total_duration,
        "subtitles": all_subtitles,
        "subtitle_url": best_sub,
        "isHls": is_hls,
        "isDash": is_dash,
        "streamId": str(working_stream.get("id") or ""),
        "qualityList": sorted(seen_q),
        "streams": formatted_variants,
        "episode": episode,
        "season": season,
        "referer": stream_referer,
        "headers": headers_dict,
    }


@app.get("/subtitles/{subject_id}")
def get_subtitles(
    subject_id: str,
    se: int = 1,
    ep: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    try:
        resource_id = subject_id
        det_res = s["client"].request("GET", "/wefeed-mobile-bff/subject-api/get", params={"subjectId": subject_id})
        detectors = (det_res.get("data") or {}).get("resourceDetectors") or []
        if detectors:
            resource_id = str(detectors[0].get("resourceId") or subject_id)
        res = s["client"].request(
            "GET",
            "/wefeed-mobile-bff/subject-api/get-ext-captions",
            params={"resourceId": resource_id, "subjectId": subject_id, "episode": ep},
        )
        ls = (res.get("data") or {}).get("extCaptions") or (res.get("data") or {}).get("list") or []
        return {"code": 0, "data": {"list": ls}}
    except Exception:
        return {"code": 0, "data": {"list": []}}


@app.get("/watchlist")
def get_watchlist(
    response: Response,
    page: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    if s["auth"].is_guest_mode:
        local_wl = _load_json_file(WATCHLIST_FILE, [])
        return {"code": 0, "data": {"list": local_wl}}
    try:
        res = s["user"].get_watchlist(page=page)
        data = res.get("data") or {}
        cloud_list = data.get("items") or data.get("list") or []
        return {"code": 0, "data": {"list": [map_item(x) for x in cloud_list]}}
    except Exception:
        return {"code": 0, "data": {"list": []}}


@app.post("/watchlist/toggle")
def toggle_watchlist(
    subject_id: str,
    active: Optional[bool] = None,
    add: Optional[bool] = None,
    subject_type: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    target_active = active if active is not None else (add if add is not None else True)
    if s["auth"].is_guest_mode:
        local_wl = _load_json_file(WATCHLIST_FILE, [])
        if target_active:
            if not any(str(x.get("subjectId")) == str(subject_id) for x in local_wl):
                try:
                    det = s["content"].get_movie_detail(subject_id).get("data") or {"subjectId": subject_id, "subjectType": subject_type}
                    local_wl.insert(0, map_item(det))
                except Exception:
                    local_wl.insert(0, {"subjectId": subject_id, "id": subject_id, "subjectType": subject_type})
        else:
            local_wl = [x for x in local_wl if str(x.get("subjectId")) != str(subject_id)]
        _save_json_file(WATCHLIST_FILE, local_wl)
        return {"status": "success", "active": target_active}

    action = 1 if target_active else 2
    res = s["user"].toggle_watchlist(subject_id, action=action, subject_type=subject_type)
    return {"status": "success", "active": target_active, "raw": res}


@app.get("/history")
def get_history(
    response: Response,
    page: int = 1,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    _set_session_cookie(response, s["id"])
    h = _load_json_file(HISTORY_FILE, {"default": [], "blacklist": []})
    blacklist = set(str(x) for x in h.get("blacklist", []))
    combined = {str(x.get("subjectId") or x.get("id")): x for x in h.get("default", [])}

    if not s["auth"].is_guest_mode:
        try:
            res = s["user"].get_history(page=page)
            cloud_list = (res.get("data") or {}).get("items") or (res.get("data") or {}).get("list") or []
            for c in cloud_list:
                sid_str = str(c.get("subjectId"))
                if sid_str not in combined and sid_str not in blacklist:
                    m = map_item(c)
                    m["seeTime"] = c.get("seeTime") or c.get("updateTime") or 0
                    combined[sid_str] = m
        except Exception:
            pass

    items = [v for k, v in combined.items() if k and k != "None" and k not in blacklist]
    items.sort(key=lambda x: int(x.get("seeTime", 0) or 0), reverse=True)
    return {"code": 0, "data": {"list": items}}


@app.get("/history/position")
def get_history_position(
    subject_id: str,
    resource_id: Optional[str] = None,
    stream_id: Optional[str] = None,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    rid = resource_id or stream_id or subject_id
    return s["client"].request(
        "GET",
        "/wefeed-mobile-bff/subject-api/resource-position",
        params={"subjectId": subject_id, "resourceId": rid},
    )


@app.post("/history/position")
def save_history_position(
    subject_id: str,
    resource_id: Optional[str] = None,
    stream_id: Optional[str] = None,
    position: Optional[int] = None,
    position_ms: Optional[int] = None,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    rid = resource_id or stream_id or subject_id
    pos = position if position is not None else (position_ms or 0)
    return s["client"].request(
        "POST",
        "/wefeed-mobile-bff/subject-api/resource-position",
        data={"subjectId": subject_id, "resourceId": rid, "position": pos},
    )


@app.post("/history/seen")
def mark_have_seen(
    subject_id: Optional[str] = None,
    progress: int = 0,
    total: int = 0,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    if not subject_id:
        raise HTTPException(status_code=400, detail="Missing subject_id")
    return s["user"].report_history(subject_id, progress, total)


@app.post("/history/progress")
def report_progress(
    req: ProgressReport,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    h = _load_json_file(HISTORY_FILE, {"default": [], "blacklist": []})
    items = [x for x in h.get("default", []) if str(x.get("subjectId")) != str(req.subject_id)]
    items.insert(
        0,
        {
            "subjectId": req.subject_id,
            "id": req.subject_id,
            "seeTime": req.progress_ms,
            "totalTime": req.total_ms,
            "status": req.status,
        },
    )
    h["default"] = items[:100]
    h["blacklist"] = [x for x in h.get("blacklist", []) if str(x) != str(req.subject_id)]
    _save_json_file(HISTORY_FILE, h)

    if s["auth"].is_guest_mode:
        return {"status": "success"}
    return s["user"].report_history(req.subject_id, req.progress_ms, req.total_ms, req.status)


@app.post("/history/delete/{subject_id}")
def delete_history_item(
    subject_id: str,
    session_id: Optional[str] = Cookie(None),
    x_session_id: Optional[str] = Header(None),
):
    s = get_session(_resolve_sid(session_id, x_session_id))
    h = _load_json_file(HISTORY_FILE, {"default": [], "blacklist": []})
    h["default"] = [x for x in h.get("default", []) if str(x.get("subjectId")) != str(subject_id)]
    bl = set(str(x) for x in h.get("blacklist", []))
    bl.add(str(subject_id))
    h["blacklist"] = list(bl)
    _save_json_file(HISTORY_FILE, h)

    if not s["auth"].is_guest_mode:
        res = s["user"].report_history(subject_id, 0, 0, status=0)
        return {"status": "success", "raw": res}
    return {"status": "success"}


if __name__ == "__main__":
    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("moviebox_api_server:app", host=host, port=port, reload=False)
