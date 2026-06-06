"""
ApeWisdom MCP Connector
=======================

A Model Context Protocol server that exposes ApeWisdom (Reddit/4chan stock &
crypto mention tracking) to Claude. It serves the social-mention input two of
your frameworks score on:

  * trending        -> the leaderboard (top tickers by 24h mentions)
  * ticker_mentions -> one ticker's current mentions / rank + 1-day change
  * compare_tickers -> current readings for a watchlist in a single fetch

Framework hooks (the connector returns the CURRENT value; see the velocity note):
  * SURGE     — S2 Reddit/WSB mention velocity (>10x 30-day baseline = 19 pts,
                decays after 72h). ApeWisdom is the "S2 baseline denominator."
  * IPO Alpha — SSB social mention velocity (Reddit >1,000/day pre-IPO = +3 pts).

IMPORTANT — why this connector is only HALF the S2 story (per the blueprint):
  ApeWisdom is PIT_NONE: it returns the LATEST value only. Velocity is a *rate*,
  so the framework's 30-day-baseline multiple and 72h decay CANNOT be computed
  from one reading. That history must come from daily snapshots in your PIT
  archiver. This connector gives the live numerator + a crude 1-day delta; the
  archiver gives the historical baseline the score actually needs.

ApeWisdom constraints (per the framework data blueprint, SRC-APEWISDOM):
  * FREE, REST_API, NO API KEY / no auth. Endpoint:
      https://apewisdom.io/api/v1.0/filter/{filter}[/page/{n}]   (100/page)
  * LIC_TOS_CHECK — review apewisdom.io terms before sustained automation; this
    server rate-limits itself and sends a contact User-Agent out of courtesy.
  * Response numbers arrive as strings -> parsed to int here.

Transports (same pattern as your EDGAR / FRED connectors):
  * stdio            (default)  -> local testing in Claude Desktop
  * streamable-http  (MCP_TRANSPORT=http) -> hosted URL for a claude.ai project,
                                            served at /mcp (PORT, default 8000)
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

BASE = "https://apewisdom.io/api/v1.0/filter"
MAX_RPS = float(os.environ.get("APEWISDOM_MAX_RPS", "2"))   # be a polite client
# ApeWisdom needs no contact, but sending one is good web citizenship.
USER_AGENT = os.environ.get(
    "APEWISDOM_USER_AGENT",
    "apewisdom-mcp-connector (personal research)",
)
DEFAULT_FILTER = os.environ.get("APEWISDOM_FILTER", "all-stocks")

# Filters published by apewisdom.io/api (subset most relevant to the frameworks).
VALID_FILTERS = {
    "all", "all-stocks", "all-crypto", "4chan", "wallstreetbets", "stocks",
    "investing", "options", "Daytrading", "SPACs", "WallStreetbetsELITE",
    "Wallstreetbetsnew", "CryptoCurrency", "CryptoCurrencies", "Bitcoin",
    "SatoshiStreetBets", "CryptoMoonShots", "CryptoMarkets",
}

# Hosted behind a proxy (Render/Fly/Cloud Run), requests carry a public Host
# header. The MCP SDK's DNS-rebinding protection would reject it ("Invalid Host
# header" / 421). This server serves only public, read-only data, so we disable
# that check. (It guards LOCAL servers against malicious web pages; it adds no
# security to a public remote server reached by Claude's backend.)
_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("apewisdom-social", transport_security=_security)


# ----------------------------------------------------------------------------
# Rate-limited HTTP layer
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            delta = time.monotonic() - self._last
            if delta < self._min_interval:
                await asyncio.sleep(self._min_interval - delta)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


def _check_filter(filter_name: str) -> str:
    f = (filter_name or DEFAULT_FILTER).strip()
    if f not in VALID_FILTERS:
        raise ValueError(
            f"Unknown filter '{f}'. Valid options include: "
            "all, all-stocks, all-crypto, wallstreetbets, stocks, investing, "
            "options, Daytrading, SPACs, 4chan (and crypto subreddits)."
        )
    return f


def _int(v: Any) -> int | None:
    """ApeWisdom returns numeric fields as strings; coerce to int."""
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


async def _get_page(filter_name: str, page: int) -> dict:
    await _limiter.wait()
    url = f"{BASE}/{filter_name}/page/{page}"
    async with httpx.AsyncClient(timeout=30.0,
                                 headers={"User-Agent": USER_AGENT}) as client:
        r = await client.get(url)
        r.raise_for_status()
        return r.json()


def _row(d: dict) -> dict:
    """Normalize one API result row, adding 1-day change fields."""
    rank = _int(d.get("rank"))
    rank_prev = _int(d.get("rank_24h_ago"))
    mentions = _int(d.get("mentions"))
    m_prev = _int(d.get("mentions_24h_ago"))
    chg = (mentions - m_prev) if (mentions is not None and m_prev is not None) else None
    pct = round(chg / m_prev * 100, 1) if (chg is not None and m_prev) else None
    # rank improvement: prev_rank - rank  (positive = climbed the leaderboard)
    rank_climb = (rank_prev - rank) if (rank is not None and rank_prev is not None) else None
    return {
        "ticker": d.get("ticker"),
        "name": d.get("name"),
        "rank": rank,
        "mentions": mentions,
        "upvotes": _int(d.get("upvotes")),
        "mentions_24h_ago": m_prev,
        "mentions_change_24h": chg,
        "mentions_change_pct_24h": pct,
        "rank_24h_ago": rank_prev,
        "rank_climb_24h": rank_climb,
    }


_VELOCITY_NOTE = (
    "ApeWisdom returns the LATEST value only. The numbers above are the current "
    "24h mention count and its 1-day change. The SURGE S2 score needs the "
    "30-day-baseline multiple (>10x = 19 pts) and 72h decay, which require "
    "archived daily snapshots (your PIT archiver) -- a single live reading "
    "cannot produce velocity."
)


async def _fetch_all(filter_name: str, max_pages: int = 10) -> list[dict]:
    """Fetch every page of a filter (100/page) up to a safety cap."""
    first = await _get_page(filter_name, 1)
    rows = list(first.get("results", []))
    pages = min(_int(first.get("pages")) or 1, max_pages)
    for p in range(2, pages + 1):
        data = await _get_page(filter_name, p)
        rows.extend(data.get("results", []))
    return rows


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def trending(filter_name: str = DEFAULT_FILTER, limit: int = 20) -> dict:
    """The current leaderboard: top tickers by 24h Reddit/4chan mentions.

    Use this for a "what's the crowd talking about right now" scan. Default
    filter is "all-stocks" (equity subreddits). For squeeze-specific watching,
    "wallstreetbets" narrows to WSB.

    Args:
        filter_name: One of all, all-stocks, all-crypto, wallstreetbets, stocks,
            investing, options, Daytrading, SPACs, 4chan, etc.
        limit: How many top tickers to return (default 20, max 100 per page).
    Returns:
        Ranked tickers with mentions, upvotes, and 1-day mention/rank changes.
    """
    f = _check_filter(filter_name)
    data = await _get_page(f, 1)
    rows = [_row(r) for r in data.get("results", [])[:max(1, min(limit, 100))]]
    return {
        "filter": f,
        "total_tickers_tracked": _int(data.get("count")),
        "returned": len(rows),
        "leaderboard": rows,
        "velocity_note": _VELOCITY_NOTE,
    }


@mcp.tool()
async def ticker_mentions(ticker: str, filter_name: str = DEFAULT_FILTER) -> dict:
    """One ticker's current mention count, rank, and 1-day change.

    Directly serves IPO Alpha's pre-IPO buzz check (e.g. Reddit > 1,000/day) and
    provides the SURGE S2 live numerator. Searches the filter's pages for the
    ticker; if it isn't currently mentioned it won't appear on the board.

    Args:
        ticker: Symbol, e.g. "GME" (case-insensitive).
        filter_name: Which board to search (default "all-stocks").
    Returns:
        The ticker's current reading, or a not-found marker if it isn't ranked.
    """
    f = _check_filter(filter_name)
    target = ticker.strip().upper()
    rows = await _fetch_all(f)
    match = next((r for r in rows if str(r.get("ticker", "")).upper() == target), None)
    if not match:
        return {
            "ticker": target, "filter": f, "found": False,
            "note": "Not currently on this board (no recent mentions, or not an "
                    "Infinite-Marketcap-listed ticker). Try filter='all'.",
        }
    return {
        "ticker": target, "filter": f, "found": True,
        "reading": _row(match),
        "velocity_note": _VELOCITY_NOTE,
    }


@mcp.tool()
async def compare_tickers(tickers: list[str],
                          filter_name: str = DEFAULT_FILTER) -> dict:
    """Current readings for several tickers at once (single board fetch).

    Efficient for a SURGE/IPO watchlist: fetches the board once and pulls each
    requested ticker from it.

    Args:
        tickers: Symbols, e.g. ["GME","AMC","BBBY"].
        filter_name: Which board to search (default "all-stocks").
    Returns:
        A reading per found ticker, plus a list of any not currently ranked.
    """
    f = _check_filter(filter_name)
    wanted = {t.strip().upper() for t in tickers}
    rows = await _fetch_all(f)
    by_ticker = {str(r.get("ticker", "")).upper(): r for r in rows}
    found, missing = {}, []
    for t in wanted:
        if t in by_ticker:
            found[t] = _row(by_ticker[t])
        else:
            missing.append(t)
    return {
        "filter": f,
        "found_count": len(found),
        "readings": found,
        "not_ranked": sorted(missing),
        "velocity_note": _VELOCITY_NOTE,
    }


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    # Startup marker — look for this line in your Render logs to confirm the
    # NEW code is running (and that the host-header fix is active).
    print(f"[apewisdom-social] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | "
          f"transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
