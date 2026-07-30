"""
Web UI routes — read-only dashboard.

Two endpoints:
  GET /                    full page shell (loads HTMX, kicks off polling)
  GET /partials/dashboard  the HTMX target — all cards re-rendered each tick

Templates live in app/templates/; static assets at app/static/.
"""
from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from app.web import queries


_TEMPLATE_DIR = Path(__file__).resolve().parent.parent / "templates"
templates = Jinja2Templates(directory=str(_TEMPLATE_DIR))


router = APIRouter()


@router.get("/", response_class=HTMLResponse)
async def dashboard(request: Request) -> HTMLResponse:
    """Full-page shell. The body is empty until HTMX fetches the partial
    on `load`; subsequent ticks are driven by `every 5s`."""
    return templates.TemplateResponse(
        "dashboard.html",
        {"request": request},
    )


@router.get("/partials/dashboard", response_class=HTMLResponse)
async def dashboard_partial(request: Request) -> HTMLResponse:
    """All cards re-rendered as one HTML chunk. HTMX swaps this into
    `#dashboard-body` every 5 s."""
    settings = request.app.state.settings
    drawdown = request.app.state.drawdown
    session_factory = request.app.state.session_factory

    async with session_factory() as session:
        ctx = {
            "request": request,
            "settings": settings,
            "drawdown_state": drawdown.state(),
            "killswitch_engaged": drawdown.killswitch_engaged,
            "trades": await queries.recent_trades(session),
            "shadow_summary": await queries.shadow_block_summary(session),
            "positions": await queries.open_positions(session),
            "pnl_today": await queries.today_pnl_by_symbol(session),
            "strategy_stats": await queries.strategy_stats(session),
            "status_counts": await queries.trade_counts_by_status(session),
        }
    return templates.TemplateResponse("_dashboard_body.html", ctx)
