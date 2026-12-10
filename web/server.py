from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from core.models import ManualQueueItem, PriorityMode
from core.orchestrator import MinerOrchestrator

STATIC_DIR = Path(__file__).resolve().parent / "static"
orchestrator = MinerOrchestrator()
WEB_PASSWORD = os.environ.get("WEB_PASSWORD", "").strip()
_LOGIN_FAILURES: dict[str, list[float]] = {}
_LOGIN_MAX_ATTEMPTS = 5
_LOGIN_WINDOW_SECONDS = 300


def _get_client_ip(request: Request) -> str:
    if request.client and request.client.host:
        return str(request.client.host)
    return "unknown"


def _expected_web_token() -> str:
    if not WEB_PASSWORD:
        return ""
    return hmac.new(
        hashlib.sha256(WEB_PASSWORD.encode("utf-8")).digest(),
        b"drops-miner-web-session-v1",
        hashlib.sha256,
    ).hexdigest()


def _is_web_authenticated(cookie_val: Optional[str], header_val: Optional[str] = None) -> bool:
    if not WEB_PASSWORD:
        return True
    expected = _expected_web_token()
    if cookie_val and hmac.compare_digest(cookie_val, expected):
        return True
    if header_val and hmac.compare_digest(header_val.strip(), WEB_PASSWORD):
        return True
    return False


LOGIN_PAGE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Drops Miner — Sign In</title>
  <style>
    body { margin: 0; min-height: 100vh; display: flex; align-items: center; justify-content: center; background: #0b0f17; color: #f1f5f9; font-family: system-ui, -apple-system, sans-serif; }
    .card { width: 100%; max-width: 360px; background: #111827; border: 1px solid #1e293b; border-radius: 16px; padding: 28px; box-shadow: 0 20px 50px rgba(0,0,0,0.5); }
    .title { font-size: 18px; font-weight: 700; margin: 0 0 6px; }
    .sub { font-size: 12px; color: #94a3b8; margin: 0 0 20px; }
    input { width: 100%; box-sizing: border-box; background: #020617; border: 1px solid #334155; color: #fff; border-radius: 10px; padding: 10px 12px; font-size: 13px; outline: none; margin-bottom: 12px; }
    input:focus { border-color: #6366f1; }
    button { width: 100%; background: #4f46e5; color: #fff; border: none; border-radius: 10px; padding: 10px; font-size: 13px; font-weight: 700; cursor: pointer; }
    button:hover { background: #6366f1; }
    .err { color: #fda4af; font-size: 12px; margin-bottom: 12px; display: none; }
  </style>
</head>
<body>
  <form class="card" onsubmit="submitLogin(event)">
    <div class="title">🔒 Twitch &amp; Kick Drops Miner</div>
    <p class="sub">Enter your dashboard password to unlock controls.</p>
    <div id="err" class="err"></div>
    <input type="password" id="pw" placeholder="Dashboard password..." autofocus required />
    <button type="submit">Unlock Dashboard</button>
  </form>
  <script>
    async function submitLogin(e) {
      e.preventDefault();
      const err = document.getElementById('err');
      err.style.display = 'none';
      const res = await fetch('/api/web-auth/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ password: document.getElementById('pw').value })
      });
      if (res.ok) { location.href = '/'; }
      else {
        let msg = 'Incorrect password.';
        try {
          const data = await res.json();
          if (data && data.detail) msg = data.detail;
        } catch (_) {}
        err.innerText = msg;
        err.style.display = 'block';
      }
    }
  </script>
</body>
</html>"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    await orchestrator.start()
    try:
        yield
    finally:
        await orchestrator.stop()


app = FastAPI(
    title="Twitch & Kick Drops Miner",
    version="1.0.0",
    lifespan=lifespan,
)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


def _apply_security_headers(resp: Response, *, no_store: bool = False) -> Response:
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "DENY")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    if no_store:
        resp.headers.setdefault("Cache-Control", "no-store")
    return resp


@app.middleware("http")
async def web_auth_middleware(request: Request, call_next):
    path = request.url.path
    is_api = path.startswith("/api/")
    if (
        not WEB_PASSWORD
        or path in ("/login", "/api/web-auth/login", "/api/web-auth/logout", "/api/health", "/favicon.ico")
        or _is_web_authenticated(
            request.cookies.get("miner_session"),
            request.headers.get("X-Miner-Password"),
        )
    ):
        response = await call_next(request)
        return _apply_security_headers(response, no_store=is_api or path == "/login")
    if is_api:
        return _apply_security_headers(
            JSONResponse(status_code=401, content={"detail": "Web UI password required"}),
            no_store=True,
        )
    return _apply_security_headers(
        RedirectResponse(url="/login", status_code=302),
        no_store=True,
    )


# --- Request Schemas ---
class TokenLoginRequest(BaseModel):
    token: str


class KickCredentialsRequest(BaseModel):
    session_token: Optional[str] = None
    cookies_json: Optional[str] = None


class PriorityUpdateRequest(BaseModel):
    priority_mode: Optional[str] = None
    twitch_priority_only: Optional[bool] = None
    kick_priority_only: Optional[bool] = None
    twitch_priority_games: Optional[list[str]] = None
    kick_priority_games: Optional[list[str]] = None
    excluded_games: Optional[list[str]] = None


class PriorityGameActionRequest(BaseModel):
    platform: str  # "twitch" | "kick" | "exclude"
    game_name: str
    action: str    # "add" | "remove" | "up" | "down" | "top"


class QueueAddRequest(BaseModel):
    url: str
    target_minutes: int = 120
    game_name: str = ""


class QueueReorderRequest(BaseModel):
    item_ids: list[str]


class ClaimRequest(BaseModel):
    platform: str
    campaign_id: Optional[str] = None
    drop_id: Optional[str] = None


class QueueCampaignRequest(BaseModel):
    platform: str
    campaign_id: str


class SwitchChannelRequest(BaseModel):
    platform: str
    username: Optional[str] = None


class WebhookTestRequest(BaseModel):
    webhook_url: Optional[str] = None


class WebLoginRequest(BaseModel):
    password: str


class SettingsUpdateRequest(BaseModel):
    twitch_enabled: Optional[bool] = None
    kick_enabled: Optional[bool] = None
    auto_claim: Optional[bool] = None
    auto_switch: Optional[bool] = None
    auto_claim_points: Optional[bool] = None
    enable_badges_emotes: Optional[bool] = None
    prefer_manual_queue: Optional[bool] = None
    skip_unlinked_campaigns: Optional[bool] = None
    priority_mode: Optional[str] = None
    twitch_priority_only: Optional[bool] = None
    kick_priority_only: Optional[bool] = None
    inventory_refresh_minutes: Optional[int] = None
    channel_check_seconds: Optional[int] = None
    proxy: Optional[str] = None
    discord_webhook_url: Optional[str] = None


# --- Routes ---
@app.get("/login")
async def login_page(request: Request) -> Response:
    if not WEB_PASSWORD or _is_web_authenticated(
        request.cookies.get("miner_session"),
        request.headers.get("X-Miner-Password"),
    ):
        return RedirectResponse(url="/", status_code=302)
    return HTMLResponse(LOGIN_PAGE_HTML)


@app.post("/api/web-auth/login")
async def web_auth_login(
    req: WebLoginRequest, request: Request, response: Response
) -> dict[str, Any]:
    if not WEB_PASSWORD:
        return {"ok": True}
    ip = _get_client_ip(request)
    now = time.time()
    recent = [ts for ts in _LOGIN_FAILURES.get(ip, []) if now - ts < _LOGIN_WINDOW_SECONDS]
    if recent:
        _LOGIN_FAILURES[ip] = recent
    else:
        _LOGIN_FAILURES.pop(ip, None)

    if len(recent) >= _LOGIN_MAX_ATTEMPTS:
        retry_after = max(1, int(_LOGIN_WINDOW_SECONDS - (now - recent[0])))
        raise HTTPException(
            status_code=429,
            detail=f"Too many failed attempts. Try again in {retry_after}s.",
        )

    if not hmac.compare_digest(req.password.strip(), WEB_PASSWORD):
        recent.append(now)
        _LOGIN_FAILURES[ip] = recent
        if len(_LOGIN_FAILURES) > 500:
            stale_ips = [
                k
                for k, timestamps in _LOGIN_FAILURES.items()
                if not timestamps or (now - timestamps[-1]) >= _LOGIN_WINDOW_SECONDS
            ]
            for k in stale_ips:
                _LOGIN_FAILURES.pop(k, None)
            if len(_LOGIN_FAILURES) > 500:
                oldest_ip = min(_LOGIN_FAILURES, key=lambda k: _LOGIN_FAILURES[k][-1])
                _LOGIN_FAILURES.pop(oldest_ip, None)
        orchestrator.events.log(
            f"Failed dashboard login attempt from {ip}",
            platform="system",
            level="warn",
        )
        raise HTTPException(status_code=401, detail="Incorrect password.")

    _LOGIN_FAILURES.pop(ip, None)
    response.set_cookie(
        key="miner_session",
        value=_expected_web_token(),
        httponly=True,
        samesite="lax",
        max_age=2592000,
    )
    return {"ok": True}


@app.post("/api/web-auth/logout")
async def web_auth_logout(response: Response) -> dict[str, Any]:
    response.delete_cookie("miner_session")
    return {"ok": True}


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/favicon.ico", include_in_schema=False)
async def favicon() -> Response:
    return Response(status_code=204)


@app.get("/api/health")
async def health_check() -> dict[str, Any]:
    return {
        "status": "ok",
        "uptime_seconds": int(time.time() - orchestrator._started_at),
        "twitch": orchestrator.twitch.state.status.value,
        "kick": orchestrator.kick.state.status.value,
    }


@app.get("/api/status")
async def get_status() -> dict[str, Any]:
    data = orchestrator.get_full_status()
    data["available_games"] = orchestrator.get_available_games()
    data["web_auth_enabled"] = bool(WEB_PASSWORD)
    return data


@app.get("/api/campaigns")
async def get_campaigns(platform: str = "all") -> dict[str, Any]:
    return {
        "campaigns": orchestrator.get_all_campaigns(platform),
        "available_games": orchestrator.get_available_games(),
    }


@app.post("/api/campaigns/refresh")
async def refresh_campaigns(platform: str = "all") -> dict[str, Any]:
    tasks = []
    if platform in ("all", "twitch"):
        tasks.append(orchestrator.twitch.fetch_inventory())
    if platform in ("all", "kick"):
        tasks.append(orchestrator.kick.fetch_campaigns_and_progress())
    await asyncio.gather(*tasks, return_exceptions=True)
    return {
        "ok": True,
        "campaigns": orchestrator.get_all_campaigns(platform),
    }


@app.post("/api/campaigns/claim")
async def claim_drops(req: ClaimRequest) -> dict[str, Any]:
    claimed = 0
    if req.platform in ("all", "twitch"):
        if req.drop_id:
            drop = orchestrator.twitch._drops_by_id.get(req.drop_id)
            if drop and await orchestrator.twitch.claim_drop(drop):
                claimed += 1
        else:
            claimed += await orchestrator.twitch.claim_all_ready()

    if req.platform in ("all", "kick"):
        if req.campaign_id and req.drop_id:
            camp = orchestrator.kick._campaigns_by_id.get(req.campaign_id)
            if camp:
                drop = next((d for d in camp.drops if d.id == req.drop_id), None)
                if drop and await orchestrator.kick.claim_drop(camp, drop):
                    claimed += 1
        else:
            claimed += await orchestrator.kick.claim_all_ready()

    return {"ok": True, "claimed": claimed}


@app.post("/api/campaigns/queue")
async def queue_campaign(req: QueueCampaignRequest) -> dict[str, Any]:
    try:
        return await orchestrator.queue_campaign(req.platform, req.campaign_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.delete("/api/claims")
async def clear_claims_history() -> dict[str, Any]:
    orchestrator.config.clear_claims()
    return {"ok": True, "claims": []}


@app.post("/api/priority")
async def update_priority(req: PriorityUpdateRequest) -> dict[str, Any]:
    cfg = orchestrator.config
    if req.priority_mode is not None:
        try:
            cfg.priority_mode = PriorityMode(req.priority_mode)
        except ValueError:
            pass
    if req.twitch_priority_only is not None:
        cfg.twitch_priority_only = req.twitch_priority_only
    if req.kick_priority_only is not None:
        cfg.kick_priority_only = req.kick_priority_only
    if req.twitch_priority_games is not None:
        cfg.twitch_priority_games = [g.strip() for g in req.twitch_priority_games if g.strip()]
    if req.kick_priority_games is not None:
        cfg.kick_priority_games = [g.strip() for g in req.kick_priority_games if g.strip()]
    if req.excluded_games is not None:
        cfg.excluded_games = [g.strip() for g in req.excluded_games if g.strip()]
    cfg.save()
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {"ok": True, "config": cfg.to_dict()}


@app.post("/api/priority/game")
async def modify_priority_game(req: PriorityGameActionRequest) -> dict[str, Any]:
    cfg = orchestrator.config
    game = req.game_name.strip()
    if not game:
        raise HTTPException(status_code=400, detail="Game name required")

    if req.platform == "twitch":
        target = cfg.twitch_priority_games
    elif req.platform == "kick":
        target = cfg.kick_priority_games
    elif req.platform == "exclude":
        target = cfg.excluded_games
    else:
        raise HTTPException(status_code=400, detail="Invalid target list")

    existing_match = next((g for g in target if g.strip().lower() == game.lower()), None)

    if req.action == "add":
        if not existing_match:
            target.append(game)
        if req.platform == "exclude":
            cfg.manual_queue = [
                q
                for q in cfg.manual_queue
                if (q.game_name or "").strip().lower() != game.lower()
            ]
    elif req.action == "remove":
        if existing_match:
            target.remove(existing_match)
        if req.platform in ("twitch", "kick"):
            cfg.manual_queue = [
                q
                for q in cfg.manual_queue
                if not (
                    q.platform.value == req.platform
                    and q.campaign_id
                    and (q.game_name or "").strip().lower() == game.lower()
                )
            ]
    elif req.action == "top":
        if existing_match:
            target.remove(existing_match)
        target.insert(0, existing_match or game)
    elif req.action == "up" and existing_match:
        idx = target.index(existing_match)
        if idx > 0:
            target[idx - 1], target[idx] = target[idx], target[idx - 1]
    elif req.action == "down" and existing_match:
        idx = target.index(existing_match)
        if idx < len(target) - 1:
            target[idx + 1], target[idx] = target[idx], target[idx + 1]

    cfg.save()
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {"ok": True, "config": cfg.to_dict()}


@app.get("/api/queue")
async def get_manual_queue() -> dict[str, Any]:
    return {
        "queue": [item.model_dump(mode="json") for item in orchestrator.config.manual_queue]
    }


@app.post("/api/queue/add")
async def add_manual_queue(req: QueueAddRequest) -> dict[str, Any]:
    item = orchestrator.config.add_manual_queue_item(
        url=req.url,
        target_minutes=req.target_minutes,
        game_name=req.game_name,
    )
    orchestrator.events.emit("config_updated", orchestrator.config.to_dict())
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {
        "ok": True,
        "item": item.model_dump(mode="json"),
        "queue": [i.model_dump(mode="json") for i in orchestrator.config.manual_queue],
    }


@app.delete("/api/queue/{item_id}")
async def delete_manual_queue_item(item_id: str) -> dict[str, Any]:
    cfg = orchestrator.config
    cfg.manual_queue = [i for i in cfg.manual_queue if i.id != item_id]
    cfg.save()
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {
        "ok": True,
        "queue": [i.model_dump(mode="json") for i in cfg.manual_queue],
    }


@app.post("/api/queue/{item_id}/reset")
async def reset_manual_queue_item(item_id: str) -> dict[str, Any]:
    cfg = orchestrator.config
    for item in cfg.manual_queue:
        if item.id == item_id:
            item.finished = False
            item.elapsed_seconds = 0
    cfg.save()
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {
        "ok": True,
        "queue": [i.model_dump(mode="json") for i in cfg.manual_queue],
    }


@app.post("/api/queue/reorder")
async def reorder_manual_queue(req: QueueReorderRequest) -> dict[str, Any]:
    cfg = orchestrator.config
    by_id = {i.id: i for i in cfg.manual_queue}
    new_list = [by_id[iid] for iid in req.item_ids if iid in by_id]
    for remaining in cfg.manual_queue:
        if remaining.id not in req.item_ids:
            new_list.append(remaining)
    cfg.manual_queue = new_list
    cfg.save()
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {
        "ok": True,
        "queue": [i.model_dump(mode="json") for i in cfg.manual_queue],
    }


@app.post("/api/settings")
async def update_settings(req: SettingsUpdateRequest) -> dict[str, Any]:
    cfg = orchestrator.config
    old_proxy = cfg.proxy
    old_badges = cfg.enable_badges_emotes
    if req.twitch_enabled is not None:
        cfg.twitch_enabled = req.twitch_enabled
    if req.kick_enabled is not None:
        cfg.kick_enabled = req.kick_enabled
    if req.auto_claim is not None:
        cfg.auto_claim = req.auto_claim
    if req.auto_switch is not None:
        cfg.auto_switch = req.auto_switch
    if req.auto_claim_points is not None:
        cfg.auto_claim_points = req.auto_claim_points
    if req.enable_badges_emotes is not None:
        cfg.enable_badges_emotes = req.enable_badges_emotes
    if req.prefer_manual_queue is not None:
        cfg.prefer_manual_queue = req.prefer_manual_queue
    if req.skip_unlinked_campaigns is not None:
        cfg.skip_unlinked_campaigns = req.skip_unlinked_campaigns
    if req.priority_mode is not None:
        try:
            cfg.priority_mode = PriorityMode(req.priority_mode)
        except ValueError:
            pass
    if req.twitch_priority_only is not None:
        cfg.twitch_priority_only = req.twitch_priority_only
    if req.kick_priority_only is not None:
        cfg.kick_priority_only = req.kick_priority_only
    if req.inventory_refresh_minutes is not None:
        cfg.inventory_refresh_minutes = max(5, req.inventory_refresh_minutes)
    if req.channel_check_seconds is not None:
        cfg.channel_check_seconds = max(15, req.channel_check_seconds)
    if req.proxy is not None:
        cfg.proxy = req.proxy.strip()
    if req.discord_webhook_url is not None:
        cfg.discord_webhook_url = req.discord_webhook_url.strip()

    cfg.save()
    if cfg.proxy != old_proxy:
        await orchestrator.kick.reset_http_session()
    if cfg.enable_badges_emotes != old_badges:
        orchestrator.twitch._last_inventory_fetch = 0.0
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch._emit_state()
    orchestrator.kick._emit_state()
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {"ok": True, "config": cfg.to_dict()}


@app.post("/api/settings/test-webhook")
async def test_webhook(req: WebhookTestRequest) -> dict[str, Any]:
    ok, msg = await orchestrator.send_test_webhook(req.webhook_url)
    if not ok:
        raise HTTPException(status_code=400, detail=msg)
    return {"ok": True, "message": msg}


@app.get("/api/config/export")
async def export_config() -> dict[str, Any]:
    return orchestrator.config.to_dict()


@app.post("/api/config/import")
async def import_config(payload: dict[str, Any]) -> dict[str, Any]:
    cfg = orchestrator.config
    old_proxy = cfg.proxy
    old_badges = cfg.enable_badges_emotes
    if "twitch_enabled" in payload:
        cfg.twitch_enabled = bool(payload["twitch_enabled"])
    if "kick_enabled" in payload:
        cfg.kick_enabled = bool(payload["kick_enabled"])
    if "auto_claim" in payload:
        cfg.auto_claim = bool(payload["auto_claim"])
    if "auto_switch" in payload:
        cfg.auto_switch = bool(payload["auto_switch"])
    if "auto_claim_points" in payload:
        cfg.auto_claim_points = bool(payload["auto_claim_points"])
    if "enable_badges_emotes" in payload:
        cfg.enable_badges_emotes = bool(payload["enable_badges_emotes"])
    if "prefer_manual_queue" in payload:
        cfg.prefer_manual_queue = bool(payload["prefer_manual_queue"])
    if "skip_unlinked_campaigns" in payload:
        cfg.skip_unlinked_campaigns = bool(payload["skip_unlinked_campaigns"])
    if "twitch_priority_only" in payload:
        cfg.twitch_priority_only = bool(payload["twitch_priority_only"])
    if "kick_priority_only" in payload:
        cfg.kick_priority_only = bool(payload["kick_priority_only"])
    if "priority_mode" in payload:
        try:
            cfg.priority_mode = PriorityMode(str(payload["priority_mode"]))
        except ValueError:
            pass
    if "inventory_refresh_minutes" in payload:
        try:
            cfg.inventory_refresh_minutes = max(5, int(payload["inventory_refresh_minutes"]))
        except (TypeError, ValueError):
            pass
    if "channel_check_seconds" in payload:
        try:
            cfg.channel_check_seconds = max(15, int(payload["channel_check_seconds"]))
        except (TypeError, ValueError):
            pass
    if "discord_webhook_url" in payload and payload["discord_webhook_url"] is not None:
        cfg.discord_webhook_url = str(payload["discord_webhook_url"]).strip()
    if "proxy" in payload and payload["proxy"] is not None:
        cfg.proxy = str(payload["proxy"]).strip()
    if isinstance(payload.get("twitch_priority_games"), list):
        cfg.twitch_priority_games = [str(g).strip() for g in payload["twitch_priority_games"] if str(g).strip()]
    if isinstance(payload.get("kick_priority_games"), list):
        cfg.kick_priority_games = [str(g).strip() for g in payload["kick_priority_games"] if str(g).strip()]
    if isinstance(payload.get("excluded_games"), list):
        cfg.excluded_games = [str(g).strip() for g in payload["excluded_games"] if str(g).strip()]
    if isinstance(payload.get("manual_queue"), list):
        restored_queue: list[ManualQueueItem] = []
        for raw_item in payload["manual_queue"]:
            if isinstance(raw_item, dict):
                try:
                    restored_queue.append(ManualQueueItem(**raw_item))
                except Exception:
                    pass
        cfg.manual_queue = restored_queue
    cfg.save()
    if cfg.proxy != old_proxy:
        await orchestrator.kick.reset_http_session()
    if cfg.enable_badges_emotes != old_badges:
        orchestrator.twitch._last_inventory_fetch = 0.0
    orchestrator.events.emit("config_updated", cfg.to_dict())
    orchestrator.twitch._emit_state()
    orchestrator.kick._emit_state()
    orchestrator.twitch.wake()
    orchestrator.kick.wake()
    return {"ok": True, "config": cfg.to_dict()}


@app.post("/api/switch")
async def switch_channel(req: SwitchChannelRequest) -> dict[str, Any]:
    if req.platform == "twitch":
        if req.username:
            ok = await orchestrator.twitch.switch_to_channel(req.username)
            if not ok:
                raise HTTPException(status_code=400, detail=f"Twitch channel {req.username} is offline or invalid")
        else:
            orchestrator.twitch._pinned_channel = None
            orchestrator.twitch.state.watching_channel = None
            orchestrator.twitch._last_channel_check = 0.0
            orchestrator.twitch.wake()
    elif req.platform == "kick":
        if req.username:
            ok = await orchestrator.kick.switch_to_channel(req.username)
            if not ok:
                raise HTTPException(status_code=400, detail=f"Kick channel {req.username} is offline or invalid")
        else:
            orchestrator.kick._pinned_channel = None
            orchestrator.kick.state.watching_channel = None
            orchestrator.kick.wake()
    return {"ok": True}


# --- Authentication Endpoints ---
@app.post("/api/auth/twitch/device")
async def twitch_device_auth() -> dict[str, Any]:
    try:
        flow = await orchestrator.twitch.start_device_login()
        return {"ok": True, "flow": flow}
    except Exception as e:
        orchestrator.events.log(f"Twitch device login error: {e}", platform="twitch", level="error")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/auth/twitch/token")
async def twitch_token_auth(req: TokenLoginRequest) -> dict[str, Any]:
    ok = await orchestrator.twitch.set_manual_token(req.token)
    if not ok:
        raise HTTPException(status_code=401, detail="Invalid Twitch access token")
    return {"ok": True, "state": orchestrator.twitch.state.model_dump(mode="json")}


@app.post("/api/auth/twitch/logout")
async def twitch_logout() -> dict[str, Any]:
    await orchestrator.twitch.logout()
    return {"ok": True}


@app.post("/api/auth/kick/tv")
async def kick_tv_auth() -> dict[str, Any]:
    try:
        flow = await orchestrator.kick.start_tv_device_login()
        return {"ok": True, "flow": flow}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/auth/kick/credentials")
async def kick_credentials_auth(req: KickCredentialsRequest) -> dict[str, Any]:
    ok = await orchestrator.kick.set_manual_credentials(
        session_token=req.session_token,
        cookies_json=req.cookies_json,
    )
    if not ok:
        raise HTTPException(
            status_code=401,
            detail="Could not verify Kick credentials. Check your session_token or cookies JSON.",
        )
    return {"ok": True, "state": orchestrator.kick.state.model_dump(mode="json")}


@app.post("/api/auth/kick/logout")
async def kick_logout() -> dict[str, Any]:
    await orchestrator.kick.logout()
    return {"ok": True}


# --- WebSocket for Live Updates ---
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    if WEB_PASSWORD and not _is_web_authenticated(ws.cookies.get("miner_session")):
        await ws.close(code=4401)
        return
    await ws.accept()
    queue = orchestrator.events.subscribe()
    try:
        # Send initial snapshot
        init_data = orchestrator.get_full_status()
        init_data["web_auth_enabled"] = bool(WEB_PASSWORD)
        await ws.send_json(
            {
                "type": "init",
                "data": init_data,
            }
        )
        while True:
            event = await queue.get()
            await ws.send_json(event)
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        orchestrator.events.unsubscribe(queue)


def create_app(data_dir: Optional[Path] = None) -> FastAPI:
    """Return the configured FastAPI application."""
    return app

