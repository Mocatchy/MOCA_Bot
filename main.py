import asyncio
from datetime import datetime, timezone
import math
import os
import random
from typing import Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(
    title="MOCA_Bot API",
    version="0.4.0",
    description="Backend API autonome pour l'analyse OB/FVG, les signaux, les zones, le WebSocket et la configuration MOCA_Bot",
)

allowed_origins_env = os.getenv("ALLOWED_ORIGINS", "")
allowed_origins = [
    origin.strip()
    for origin in allowed_origins_env.split(",")
    if origin.strip()
] or [
    "http://localhost:5173",
    "http://localhost:3000",
    "https://lovable.dev",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_origin_regex=r"https://.*\.(lovable\.app|lovableproject\.com)$",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_KEY = os.getenv("MOCA_API_KEY", "")
AUTO_SCAN_INTERVAL_SECONDS = int(os.getenv("AUTO_SCAN_INTERVAL_SECONDS", "60"))


async def verify_api_key(x_api_key: str | None = Header(default=None)) -> None:
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Cle API invalide ou manquante",
        )


def _is_valid_key(key: str | None) -> bool:
    return (not API_KEY) or (key == API_KEY)


class BotState(BaseModel):
    is_active: bool = True
    session: Literal["Asie", "Londres", "New York", "Hors session"] = "New York"
    mode: Literal["demo", "live"] = "demo"
    updated_at: datetime


class BotModeUpdate(BaseModel):
    mode: Literal["demo", "live"]


class Signal(BaseModel):
    id: str
    symbol: str
    timeframe: str
    direction: Literal["LONG", "SHORT"]
    entry_zone: str
    stop_loss: float
    take_profit_1: float
    take_profit_2: float | None = None
    risk_reward: str
    confidence: int = Field(ge=0, le=100)
    reason: str
    created_at: datetime


class ZoneOBFVG(BaseModel):
    id: str
    symbol: str
    timeframe: str
    zone_type: Literal["Bullish OB", "Bearish OB", "Bullish FVG", "Bearish FVG"]
    price_low: float
    price_high: float
    status: Literal["untested", "retesting", "mitigated", "invalidated"]
    detected_at: datetime


class StrategyConfig(BaseModel):
    bias_timeframes: list[str] = ["H4", "H1"]
    entry_timeframe: str = "M15"
    structure_mode: Literal["BOS", "CHoCH", "BOS_OR_CHoCH"] = "BOS_OR_CHoCH"
    min_fvg_atr_ratio: float = Field(default=0.5, ge=0.05, le=5.0)
    ob_max_candles: int = Field(default=40, ge=1, le=500)
    confirmation_mode: Literal["rejection", "micro_bos", "limit_order"] = "rejection"
    risk_per_trade_pct: float = Field(default=1.0, ge=0.1, le=10.0)
    max_daily_loss_pct: float = Field(default=3.0, ge=0.5, le=25.0)
    min_rr: float = Field(default=2.0, ge=0.5, le=20.0)
    allowed_sessions: list[str] = ["Londres", "New York"]
    pause_on_high_impact_news: bool = True


class TradingViewWebhookPayload(BaseModel):
    symbol: str = "XAU/USD"
    timeframe: str = "M15"
    direction: Literal["LONG", "SHORT"] = "LONG"
    entry_zone: str = "3705.00 - 3708.00"
    stop_loss: float = 3698.00
    take_profit_1: float = 3718.00
    take_profit_2: float | None = None
    risk_reward: str = "1:2.0"
    confidence: int = Field(default=85, ge=0, le=100)
    reason: str = "Alerte TradingView OB/FVG"
    zone_type: Literal["Bullish OB", "Bearish OB", "Bullish FVG", "Bearish FVG"] | None = None
    price_low: float | None = None
    price_high: float | None = None


class ScanRequest(BaseModel):
    symbol: str = "XAU/USD"
    timeframe: str | None = None


class Candle(BaseModel):
    open: float
    high: float
    low: float
    close: float


bot_state = BotState(
    is_active=True,
    session="New York",
    mode="demo",
    updated_at=datetime.now(timezone.utc),
)

strategy_config = StrategyConfig()

signals_store: list[Signal] = [
    Signal(
        id="sig-xau-001",
        symbol="XAU/USD",
        timeframe="M15",
        direction="LONG",
        entry_zone="2650.50 - 2653.00",
        stop_loss=2644.80,
        take_profit_1=2662.00,
        take_profit_2=2670.00,
        risk_reward="1:2.5",
        confidence=84,
        reason="BOS H1 haussier + retest Bullish OB + FVG M15",
        created_at=datetime.now(timezone.utc),
    )
]

zones_store: list[ZoneOBFVG] = [
    ZoneOBFVG(
        id="zone-xau-101",
        symbol="XAU/USD",
        timeframe="M15",
        zone_type="Bullish OB",
        price_low=2650.00,
        price_high=2653.20,
        status="retesting",
        detected_at=datetime.now(timezone.utc),
    ),
    ZoneOBFVG(
        id="zone-xau-102",
        symbol="XAU/USD",
        timeframe="M15",
        zone_type="Bullish FVG",
        price_low=2651.20,
        price_high=2654.50,
        status="untested",
        detected_at=datetime.now(timezone.utc),
    ),
]


def _fetch_candles(symbol: str, count: int) -> list[Candle]:
    """
    Génère une série OHLCV réaliste pour l'analyse autonome lorsque
    aucune source externe n'est encore branchée.
    """
    base_price = 3705.0 if "XAU" in symbol.upper() else 1.0850
    step = 2.4 if "XAU" in symbol.upper() else 0.0012
    rng = random.Random(f"{symbol}-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M')}")

    candles: list[Candle] = []
    current = base_price
    for i in range(count):
        drift = math.sin(i / 4.0) * step * 0.45 + rng.uniform(-step * 0.7, step * 0.8)
        o = round(current, 2 if "XAU" in symbol.upper() else 5)
        c = round(o + drift, 2 if "XAU" in symbol.upper() else 5)
        wick_up = rng.uniform(0.1, 0.8) * step
        wick_dn = rng.uniform(0.1, 0.8) * step
        h = round(max(o, c) + wick_up, 2 if "XAU" in symbol.upper() else 5)
        l = round(min(o, c) - wick_dn, 2 if "XAU" in symbol.upper() else 5)
        candles.append(Candle(open=o, high=h, low=l, close=c))
        current = c
    return candles


def _compute_atr(candles: list[Candle], period: int = 14) -> float:
    if len(candles) < 2:
        return 1.0
    trs: list[float] = []
    for idx in range(1, min(len(candles), period + 1)):
        curr = candles[-idx]
        prev = candles[-idx - 1]
        tr = max(
            curr.high - curr.low,
            abs(curr.high - prev.close),
            abs(curr.low - prev.close),
        )
        trs.append(tr)
    return max(sum(trs) / len(trs), 1e-6)


def _run_market_analysis(symbol: str, timeframe: str) -> dict[str, object]:
    normalized_symbol = symbol.upper()
    candles = _fetch_candles(normalized_symbol, max(min(strategy_config.ob_max_candles, 80), 30))
    atr = _compute_atr(candles)
    decimals = 2 if "XAU" in normalized_symbol else 5

    detected_zones: list[ZoneOBFVG] = []
    now = datetime.now(timezone.utc)

    start_idx = max(2, len(candles) - strategy_config.ob_max_candles)
    for i in range(start_idx, len(candles)):
        c_prev2 = candles[i - 2]
        c_curr = candles[i]

        if c_curr.low > c_prev2.high:
            gap = c_curr.low - c_prev2.high
            if gap / atr >= strategy_config.min_fvg_atr_ratio:
                detected_zones.append(
                    ZoneOBFVG(
                        id=f"zone-{uuid4().hex[:8]}",
                        symbol=normalized_symbol,
                        timeframe=timeframe,
                        zone_type="Bullish FVG",
                        price_low=round(c_prev2.high, decimals),
                        price_high=round(c_curr.low, decimals),
                        status="untested",
                        detected_at=now,
                    )
                )

        if c_curr.high < c_prev2.low:
            gap = c_prev2.low - c_curr.high
            if gap / atr >= strategy_config.min_fvg_atr_ratio:
                detected_zones.append(
                    ZoneOBFVG(
                        id=f"zone-{uuid4().hex[:8]}",
                        symbol=normalized_symbol,
                        timeframe=timeframe,
                        zone_type="Bearish FVG",
                        price_low=round(c_curr.high, decimals),
                        price_high=round(c_prev2.low, decimals),
                        status="untested",
                        detected_at=now,
                    )
                )

    last_candle = candles[-1]
    prev_candle = candles[-2]
    is_bullish_impulse = last_candle.close > prev_candle.high
    if is_bullish_impulse:
        ob_zone = ZoneOBFVG(
            id=f"zone-{uuid4().hex[:8]}",
            symbol=normalized_symbol,
            timeframe=timeframe,
            zone_type="Bullish OB",
            price_low=round(min(prev_candle.open, prev_candle.low), decimals),
            price_high=round(max(prev_candle.open, prev_candle.high), decimals),
            status="retesting",
            detected_at=now,
        )
        direction: Literal["LONG", "SHORT"] = "LONG"
    else:
        ob_zone = ZoneOBFVG(
            id=f"zone-{uuid4().hex[:8]}",
            symbol=normalized_symbol,
            timeframe=timeframe,
            zone_type="Bearish OB",
            price_low=round(min(prev_candle.low, prev_candle.open), decimals),
            price_high=round(max(prev_candle.high, prev_candle.open), decimals),
            status="retesting",
            detected_at=now,
        )
        direction = "SHORT"

    detected_zones.insert(0, ob_zone)
    for z in detected_zones[:4]:
        zones_store.insert(0, z)
    del zones_store[50:]

    entry_mid = round((ob_zone.price_low + ob_zone.price_high) / 2, decimals)
    risk_dist = max(atr * 1.2, abs(ob_zone.price_high - ob_zone.price_low), 1e-4)
    rr_ratio = max(strategy_config.min_rr, 2.0)

    if direction == "LONG":
        sl = round(ob_zone.price_low - risk_dist * 0.5, decimals)
        actual_risk = max(entry_mid - sl, 1e-4)
        tp1 = round(entry_mid + actual_risk * rr_ratio, decimals)
        tp2 = round(entry_mid + actual_risk * (rr_ratio + 1.0), decimals)
    else:
        sl = round(ob_zone.price_high + risk_dist * 0.5, decimals)
        actual_risk = max(sl - entry_mid, 1e-4)
        tp1 = round(entry_mid - actual_risk * rr_ratio, decimals)
        tp2 = round(entry_mid - actual_risk * (rr_ratio + 1.0), decimals)

    structure_label = strategy_config.structure_mode.replace("_", " / ")
    new_signal = Signal(
        id=f"sig-{uuid4().hex[:8]}",
        symbol=normalized_symbol,
        timeframe=timeframe,
        direction=direction,
        entry_zone=f"{ob_zone.price_low} - {ob_zone.price_high}",
        stop_loss=sl,
        take_profit_1=tp1,
        take_profit_2=tp2,
        risk_reward=f"1:{rr_ratio:.1f}",
        confidence=min(95, max(65, int(75 + (len(detected_zones) * 4)))),
        reason=f"Analyse auto ({structure_label}) + {ob_zone.zone_type} ({timeframe})",
        created_at=now,
    )
    signals_store.insert(0, new_signal)
    del signals_store[50:]

    return {
        "status": "scanned",
        "symbol": normalized_symbol,
        "timeframe": timeframe,
        "zones_added": len(detected_zones[:4]),
        "signal": new_signal,
        "zones": detected_zones[:4],
    }


async def _auto_scan_loop() -> None:
    while True:
        await asyncio.sleep(max(AUTO_SCAN_INTERVAL_SECONDS, 15))
        if bot_state.is_active:
            try:
                _run_market_analysis("XAU/USD", strategy_config.entry_timeframe)
            except Exception:
                pass


@app.on_event("startup")
async def on_startup() -> None:
    asyncio.create_task(_auto_scan_loop())


@app.get("/health")
def health_check() -> dict[str, str | datetime]:
    return {
        "status": "ok",
        "service": "MOCA_Bot API",
        "timestamp": datetime.now(timezone.utc),
    }


def _read_status() -> BotState:
    bot_state.updated_at = datetime.now(timezone.utc)
    return bot_state


def _toggle_bot(is_active: bool | None = None) -> BotState:
    bot_state.is_active = (not bot_state.is_active) if is_active is None else is_active
    bot_state.updated_at = datetime.now(timezone.utc)
    return bot_state


def _set_bot_mode(mode: Literal["demo", "live"]) -> BotState:
    bot_state.mode = mode
    bot_state.updated_at = datetime.now(timezone.utc)
    return bot_state


def _read_signals(symbol: str | None = None) -> list[Signal]:
    if symbol:
        normalized = symbol.upper()
        return [s for s in signals_store if s.symbol.upper() == normalized]
    return signals_store


def _read_zones(symbol: str | None = None) -> list[ZoneOBFVG]:
    if symbol:
        normalized = symbol.upper()
        return [z for z in zones_store if z.symbol.upper() == normalized]
    return zones_store


def _read_config() -> StrategyConfig:
    return strategy_config


def _save_config(new_config: StrategyConfig) -> StrategyConfig:
    global strategy_config
    strategy_config = new_config
    return strategy_config


@app.get("/api/status", response_model=BotState, dependencies=[Depends(verify_api_key)])
@app.get("/api/v1/status", response_model=BotState, dependencies=[Depends(verify_api_key)])
def get_status() -> BotState:
    return _read_status()


@app.post("/api/bot/toggle", response_model=BotState, dependencies=[Depends(verify_api_key)])
@app.post("/api/v1/bot/toggle", response_model=BotState, dependencies=[Depends(verify_api_key)])
def toggle_bot(is_active: bool | None = None) -> BotState:
    return _toggle_bot(is_active)


@app.post("/api/bot/mode", response_model=BotState, dependencies=[Depends(verify_api_key)])
@app.post("/api/v1/bot/mode", response_model=BotState, dependencies=[Depends(verify_api_key)])
def set_bot_mode(payload: BotModeUpdate) -> BotState:
    return _set_bot_mode(payload.mode)


@app.get("/api/signals", response_model=list[Signal], dependencies=[Depends(verify_api_key)])
@app.get("/api/v1/signals", response_model=list[Signal], dependencies=[Depends(verify_api_key)])
def get_signals(symbol: str | None = None) -> list[Signal]:
    return _read_signals(symbol)


@app.get("/api/zones", response_model=list[ZoneOBFVG], dependencies=[Depends(verify_api_key)])
@app.get("/api/v1/zones", response_model=list[ZoneOBFVG], dependencies=[Depends(verify_api_key)])
def get_zones(symbol: str | None = None) -> list[ZoneOBFVG]:
    return _read_zones(symbol)


@app.get("/api/config", response_model=StrategyConfig, dependencies=[Depends(verify_api_key)])
@app.get("/api/v1/config", response_model=StrategyConfig, dependencies=[Depends(verify_api_key)])
def get_config() -> StrategyConfig:
    return _read_config()


@app.put("/api/config", response_model=StrategyConfig, dependencies=[Depends(verify_api_key)])
@app.put("/api/v1/config", response_model=StrategyConfig, dependencies=[Depends(verify_api_key)])
def update_config(new_config: StrategyConfig) -> StrategyConfig:
    return _save_config(new_config)


@app.post("/api/scan", dependencies=[Depends(verify_api_key)])
@app.post("/api/v1/scan", dependencies=[Depends(verify_api_key)])
def run_scan(request: ScanRequest | None = None) -> dict[str, object]:
    payload = request or ScanRequest()
    tf = payload.timeframe or strategy_config.entry_timeframe
    return _run_market_analysis(payload.symbol, tf)


@app.websocket("/ws/signals")
async def websocket_signals(
    websocket: WebSocket,
    api_key: str | None = Query(default=None),
) -> None:
    header_key = websocket.headers.get("x-api-key")
    if not (_is_valid_key(api_key) or _is_valid_key(header_key)):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    await websocket.accept()
    try:
        while True:
            await websocket.send_json(
                {
                    "type": "signals_update",
                    "signals": [s.model_dump(mode="json") for s in signals_store],
                    "zones": [z.model_dump(mode="json") for z in zones_store[:10]],
                }
            )
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass


@app.post("/api/v1/webhook/tradingview", status_code=status.HTTP_201_CREATED)
def tradingview_webhook(payload: TradingViewWebhookPayload) -> dict[str, object]:
    now = datetime.now(timezone.utc)
    new_signal = Signal(
        id=f"sig-{uuid4().hex[:8]}",
        symbol=payload.symbol.upper(),
        timeframe=payload.timeframe,
        direction=payload.direction,
        entry_zone=payload.entry_zone,
        stop_loss=payload.stop_loss,
        take_profit_1=payload.take_profit_1,
        take_profit_2=payload.take_profit_2,
        risk_reward=payload.risk_reward,
        confidence=payload.confidence,
        reason=payload.reason,
        created_at=now,
    )
    signals_store.insert(0, new_signal)

    created_zone = None
    if payload.zone_type and payload.price_low is not None and payload.price_high is not None:
        created_zone = ZoneOBFVG(
            id=f"zone-{uuid4().hex[:8]}",
            symbol=payload.symbol.upper(),
            timeframe=payload.timeframe,
            zone_type=payload.zone_type,
            price_low=min(payload.price_low, payload.price_high),
            price_high=max(payload.price_low, payload.price_high),
            status="untested",
            detected_at=now,
        )
        zones_store.insert(0, created_zone)

    return {
        "status": "accepted",
        "signal": new_signal,
        "zone": created_zone,
    }
