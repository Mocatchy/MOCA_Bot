from datetime import datetime, timezone
import os
from typing import Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(
    title="MOCA_Bot API",
    version="0.2.0",
    description="Backend API pour les signaux OB/FVG, zones surveillees, configuration et webhooks TradingView",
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


async def verify_api_key(x_api_key: str | None = Header(default=None)) -> None:
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Cle API invalide ou manquante",
        )


class BotState(BaseModel):
    is_active: bool = True
    session: Literal["Asie", "Londres", "New York", "Hors session"] = "New York"
    mode: Literal["demo", "live"] = "demo"
    updated_at: datetime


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
    entry_zone: str = "3702.00 - 3705.00"
    stop_loss: float = 3696.50
    take_profit_1: float = 3715.00
    take_profit_2: float | None = None
    risk_reward: str = "1:2.3"
    confidence: int = Field(default=85, ge=0, le=100)
    reason: str = "Alerte TradingView OB/FVG"
    zone_type: Literal["Bullish OB", "Bearish OB", "Bullish FVG", "Bearish FVG"] | None = None
    price_low: float | None = None
    price_high: float | None = None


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
