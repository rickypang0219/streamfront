"""Microstructure OBI-5, Microprice, and Avellaneda-Stoikov (2008) Market-Making Engine."""

import math
from dataclasses import dataclass
from enum import Enum, auto

from foundation_model import EmissionMode, Envelope, EventId, StreamHealth

from .crypto_adaptor import DepthSnapshot, MarketTick


class InvalidMMConfigError(ValueError):
    def __init__(self, field: str, value: float) -> None:
        super().__init__(f"{field} must be positive, got {value}")


class QuoteStatus(Enum):
    ACTIVE = auto()
    PULLED = auto()


@dataclass(frozen=True, slots=True)
class MMConfig:
    gamma: float = 0.1
    kappa: float = 1.5
    horizon_s: float = 1.0
    ewma_alpha: float = 0.15
    min_sigma: float = 0.5
    obi_decay: float = 0.5
    obi_levels: int = 5

    def __post_init__(self) -> None:
        checks = (
            ("gamma", self.gamma),
            ("kappa", self.kappa),
            ("horizon_s", self.horizon_s),
            ("ewma_alpha", self.ewma_alpha),
            ("min_sigma", self.min_sigma),
            ("obi_levels", float(self.obi_levels)),
        )
        for name, val in checks:
            if not math.isfinite(val) or val <= 0.0:
                raise InvalidMMConfigError(name, val)
        if self.ewma_alpha > 1.0 or not math.isfinite(self.obi_decay) or self.obi_decay < 0:
            message = "expected ewma_alpha <= 1 and finite, non-negative obi_decay"
            raise ValueError(message)


@dataclass(frozen=True, slots=True)
class QuoteDecision:
    seqnum: int
    ts_ns: int
    status: QuoteStatus
    health: StreamHealth
    mode: EmissionMode
    obi5: float
    microprice: float
    sigma: float
    reservation_price: float
    bid_px: float | None
    ask_px: float | None
    inventory: float
    as_of: EventId


@dataclass(frozen=True, slots=True)
class QuoteSnapshot:
    """Legacy status observation. No pricing operation is run to produce this row."""

    seqnum: int
    ts_ns: int
    health: StreamHealth
    mode: EmissionMode
    obi5: float
    microprice: float
    sigma: float
    inventory: float
    config: MMConfig
    status: QuoteStatus = QuoteStatus.PULLED
    bid_px: None = None
    ask_px: None = None

    @property
    def reservation_price(self) -> float:
        """Lazily expose the legacy diagnostic to offline factor comparisons."""
        variance = self.sigma * self.sigma * self.config.horizon_s
        return self.microprice - self.inventory * self.config.gamma * variance


def compute_obi5(
    bids: tuple[tuple[float, float], ...],
    asks: tuple[tuple[float, float], ...],
    *,
    levels: int = 5,
    decay: float = 0.5,
) -> float:
    """Multi-level exponentially decayed Orderbook Imbalance in [-1, 1]."""
    bid_vol = 0.0
    ask_vol = 0.0
    for idx in range(levels):
        weight = math.exp(-decay * idx)
        if idx < len(bids):
            bid_vol += weight * bids[idx][1]
        if idx < len(asks):
            ask_vol += weight * asks[idx][1]
    denom = bid_vol + ask_vol
    if denom <= 0.0:
        return 0.0
    return (bid_vol - ask_vol) / denom


def compute_microprice(px_bid: float, qx_bid: float, px_ask: float, qx_ask: float) -> float:
    """Volume-weighted Microprice: (V_b * P_a + V_a * P_b) / (V_b + V_a)."""
    denom = qx_bid + qx_ask
    if denom <= 0.0:
        return 0.5 * (px_bid + px_ask)
    return (qx_bid * px_ask + qx_ask * px_bid) / denom


def compute_avellaneda_stoikov(
    microprice: float,
    inventory: float,
    sigma: float,
    *,
    gamma: float,
    kappa: float,
    horizon_s: float,
) -> tuple[float, float, float]:
    """Avellaneda-Stoikov (2008) reservation price and optimal bid/ask quotes."""
    sigma_sq_tau = (sigma * sigma) * horizon_s
    reservation = microprice - inventory * gamma * sigma_sq_tau
    spread = gamma * sigma_sq_tau + (2.0 / gamma) * math.log(1.0 + gamma / kappa)
    half_spread = 0.5 * spread
    return (reservation, reservation - half_spread, reservation + half_spread)


class MicrostructureMMEngine:
    """A stateful strategy for SignalProcessor. Only the legacy adapter keeps a trace."""

    def __init__(self, config: MMConfig | None = None, *, initial_inventory: float = 0.0) -> None:
        self._config = config or MMConfig()
        self.set_inventory(initial_inventory)
        self._last_price: float | None = None
        self._ewma_var = self._config.min_sigma * self._config.min_sigma
        self._obi5 = 0.0
        self._microprice = 0.0
        self._last_id: EventId | None = None
        self._valid = True
        self._updates = 0
        self._evaluations = 0
        self._active_count = 0
        self._pulled_count = 0
        self._decisions: list[QuoteDecision | QuoteSnapshot] = []

    @property
    def inventory(self) -> float:
        return self._inventory

    @property
    def sigma(self) -> float:
        return max(self._config.min_sigma, math.sqrt(self._ewma_var))

    @property
    def active_count(self) -> int:
        return self._active_count

    @property
    def pulled_count(self) -> int:
        return self._pulled_count

    @property
    def update_count(self) -> int:
        return self._updates

    @property
    def evaluation_count(self) -> int:
        return self._evaluations

    @property
    def decisions(self) -> tuple[QuoteDecision | QuoteSnapshot, ...]:
        """Per-envelope status history of the legacy API, including suppressed rows."""
        return tuple(self._decisions)

    def set_inventory(self, inventory: float) -> None:
        if not math.isfinite(inventory):
            message = "inventory must be finite"
            raise ValueError(message)
        self._inventory = inventory

    def _update_vol(self, price: float) -> None:
        if self._last_price is not None:
            delta = price - self._last_price
            alpha = self._config.ewma_alpha
            self._ewma_var = (1.0 - alpha) * self._ewma_var + alpha * (delta * delta)
        self._last_price = price

    def _ingest_tick(self, tick: MarketTick) -> None:
        if isinstance(tick, DepthSnapshot):
            self._obi5 = compute_obi5(
                tick.bids,
                tick.asks,
                levels=self._config.obi_levels,
                decay=self._config.obi_decay,
            )
            self._microprice = compute_microprice(
                tick.px_bid, tick.qx_bid, tick.px_ask, tick.qx_ask
            )
            self._update_vol(self._microprice)
        else:
            self._microprice = tick.px
            self._update_vol(tick.px)

    def update_state(self, env: Envelope[MarketTick]) -> bool:
        """Fold one ordered record, including history, without computing a quote."""
        tick = env.event.payload
        self._last_id = env.event.id
        self._updates += 1
        if not self._valid or not _valid_tick(tick):
            self._valid = False
            return False
        self._ingest_tick(tick)
        self._valid = all(math.isfinite(v) for v in (self._microprice, self._obi5, self._ewma_var))
        return self._valid

    def evaluate_signal(self, env: Envelope[MarketTick]) -> QuoteDecision:
        """Called by SignalProcessor only after the complete ordered batch has been folded."""
        if (
            not self._valid
            or self._last_id != env.event.id
            or env.mode is EmissionMode.REPLAY_HISTORICAL
        ):
            message = "cannot evaluate an invalid, historical or superseded state"
            raise ValueError(message)
        self._evaluations += 1
        sigma = self.sigma
        reservation, bid_px, ask_px = compute_avellaneda_stoikov(
            self._microprice,
            self._inventory,
            sigma,
            gamma=self._config.gamma,
            kappa=self._config.kappa,
            horizon_s=self._config.horizon_s,
        )
        valid = 0 < bid_px < reservation < ask_px and math.isfinite(ask_px)
        if valid:
            self._active_count += 1
        else:
            self._pulled_count += 1
        return QuoteDecision(
            seqnum=env.event.id.seqnum,
            ts_ns=env.event.ts_ns,
            status=QuoteStatus.ACTIVE if valid else QuoteStatus.PULLED,
            health=StreamHealth.HEALTHY,
            mode=env.mode,
            obi5=self._obi5,
            microprice=self._microprice,
            sigma=sigma,
            reservation_price=reservation,
            bid_px=bid_px if valid else None,
            ask_px=ask_px if valid else None,
            inventory=self._inventory,
            as_of=env.event.id,
        )

    def _observe(self, ts_ns: int, health: StreamHealth, mode: EmissionMode) -> QuoteSnapshot:
        return QuoteSnapshot(
            self._last_id.seqnum if self._last_id else 0,
            ts_ns,
            health,
            mode,
            self._obi5,
            self._microprice,
            self.sigma,
            self._inventory,
            self._config,
        )

    def on_envelope(
        self, env: Envelope[MarketTick], health: StreamHealth, *, fresh: bool = True
    ) -> QuoteDecision | QuoteSnapshot:
        """Compatibility adapter for one already-ordered envelope, with diagnostic history."""
        if self._last_id is not None and (
            env.event.id.topic != self._last_id.topic
            or env.event.id.epoch != self._last_id.epoch
            or env.event.id.seqnum <= self._last_id.seqnum
        ):
            return self._observe(env.event.ts_ns, health, env.mode)
        ready = self.update_state(env)
        result: QuoteDecision | QuoteSnapshot
        if (
            ready
            and fresh
            and health is StreamHealth.HEALTHY
            and env.mode is not EmissionMode.REPLAY_HISTORICAL
        ):
            result = self.evaluate_signal(env)
        else:
            result = self._observe(env.event.ts_ns, health, env.mode)
        self._decisions.append(result)
        return result

    def on_health_change(self, ts_ns: int, health: StreamHealth) -> QuoteSnapshot:
        """A health event may withdraw an old quote. It never creates a new quote."""
        if health is not StreamHealth.HEALTHY:
            self._pulled_count += 1
        return self._observe(ts_ns, health, EmissionMode.LIVE)


def _valid_tick(tick: MarketTick) -> bool:
    if isinstance(tick, DepthSnapshot):
        return (
            bool(tick.bids and tick.asks)
            and tick.px_bid < tick.px_ask
            and tick.bids[0] == (tick.px_bid, tick.qx_bid)
            and tick.asks[0] == (tick.px_ask, tick.qx_ask)
            and all(
                math.isfinite(x) and x > 0
                for side in (tick.bids, tick.asks)
                for level in side
                for x in level
            )
        )
    return all(math.isfinite(x) and x > 0 for x in (tick.px, tick.qx))
