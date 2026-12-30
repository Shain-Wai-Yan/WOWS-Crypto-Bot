import os
import logging
import math
import random
import time
from threading import Lock
from dataclasses import dataclass
from typing import Optional, List, Dict, Any, Callable
import requests

logger = logging.getLogger("WowsReconciliation")

@dataclass
class PositionSummary:
    symbol: str
    quantity: float
    avg_cost: float
    cost_basis_usd: float

@dataclass
class ReconciliationReport:
    in_sync: bool
    can_trade: bool
    status: str
    cash: float
    total_equity: float
    current_exposure: float
    max_exposure: float
    quarantine_count: int
    wows_positions: List[PositionSummary]
    discrepancy_reason: Optional[str] = None
    max_order_notional: float = 0.0


def blocked_report(status: str, reason: str) -> ReconciliationReport:
    return ReconciliationReport(False, False, status, 0.0, 0.0, 0.0, 0.0, 0, [], reason)


class EntryReconciliation:
    """Share a short-lived entry decision between the loop and entry callbacks."""

    RETRY_DELAYS = (60, 180, 300, 900)
    REFRESH_SECONDS = 900

    def __init__(self, clock=time.monotonic, jitter=random.uniform):
        self._clock = clock
        self._jitter = jitter
        self._lock = Lock()
        self._report = blocked_report("unverified", "Reconciliation has not run")
        self._next_check = float("-inf")
        self._failures = 0

    def current_report(self) -> ReconciliationReport:
        with self._lock:
            return self._report

    def invalidate(self) -> None:
        with self._lock:
            if self._report.can_trade is True:
                self._next_check = float("-inf")
            self._report = blocked_report("unverified", "Local positions need reconciliation")

    def refresh(self, check: Callable[[], ReconciliationReport]) -> ReconciliationReport:
        with self._lock:
            if self._clock() < self._next_check:
                return self._report

            try:
                report = check()
            except Exception:
                logger.exception("Could not verify reconciliation")
                report = blocked_report("unverified", "Could not read or reconcile local positions")

            if report.can_trade is True:
                if self._report.can_trade is not True:
                    logger.info("WOWS reconciliation passed: entries enabled.")
                self._failures = 0
                delay = self.REFRESH_SECONDS
            else:
                logger.warning("WOWS reconciliation blocked entries: %s", report.discrepancy_reason or report.status)
                delay = self.RETRY_DELAYS[min(self._failures, len(self.RETRY_DELAYS) - 1)]
                self._failures += 1
                delay = self._jitter(delay * 0.9, delay)

            self._report = report
            self._next_check = self._clock() + delay
            return report


class ReconciliationClient:
    """
    Performs startup and periodic parity verification between local Freqtrade
    trades and the authoritative WOWS paper-trading ledger.
    """
    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        bot_id: Optional[str] = None,
        quantity_tolerance: float = 1e-6,
    ):
        self.base_url = (base_url or os.getenv("WOWS_BASE_URL", "http://localhost:3000")).rstrip("/")
        self.api_key = api_key or os.getenv("BOT_API_KEY", "")
        self.bot_id = bot_id or os.getenv("BOT_ID", "freqtrade-alpha-1")
        self.tolerance = quantity_tolerance

    def fetch_wows_state(self) -> Optional[Dict[str, Any]]:
        """Queries GET /api/webhooks/bot/positions."""
        url = f"{self.base_url}/api/webhooks/bot/positions"
        headers = {"Authorization": f"Bearer {self.api_key}"}
        params = {"botId": self.bot_id}

        try:
            resp = requests.get(url, headers=headers, params=params, timeout=5.0, allow_redirects=False)
            if resp.status_code == 200:
                return resp.json()
            logger.error(f"Reconciliation query failed with HTTP {resp.status_code}: {resp.text}")
            return None
        except Exception as e:
            logger.error(f"Reconciliation network error: {e}")
            return None

    def reconcile(self, local_open_trades: List[Dict[str, Any]]) -> ReconciliationReport:
        """
        Compares local Freqtrade open trades with authoritative WOWS positions.
        Returns a ReconciliationReport with can_trade determination.
        """
        data = self.fetch_wows_state()
        if data is None:
            return blocked_report("unreachable", "Could not reach WOWS reconciliation endpoint")

        try:
            status = data["status"]
            if status not in ("running", "paused", "attention_required"):
                raise ValueError("invalid status")
            account = data.get("account", {})
            limits = data.get("limits", {})
            quarantine_count = data["unresolvedQuarantineCount"]
            if type(quarantine_count) is not int or quarantine_count < 0:
                raise ValueError("invalid quarantine count")

            cash = float(account.get("cash", 0.0))
            total_equity = float(account.get("totalEquity", 0.0))
            current_exposure = float(account.get("currentExposure", 0.0))
            max_exposure = float(limits.get("maxAggregateExposure", 0.0))
            raw_order_cap = float(limits.get("maxOrderNotional", 0.0) or 0.0)
            max_order_notional = raw_order_cap if math.isfinite(raw_order_cap) and raw_order_cap > 0 else 0.0

            raw_positions = data["positions"]
            if not isinstance(raw_positions, list):
                raise ValueError("invalid positions")
            wows_pos_map: Dict[str, PositionSummary] = {}
            for position in raw_positions:
                symbol = position["symbol"]
                quantity = float(position["quantity"])
                if not isinstance(symbol, str) or not symbol or symbol in wows_pos_map or not math.isfinite(quantity) or quantity <= 0:
                    raise ValueError("invalid position")
                wows_pos_map[symbol] = PositionSummary(
                    symbol=symbol,
                    quantity=quantity,
                    avg_cost=float(position.get("avgCostNative", 0.0)),
                    cost_basis_usd=float(position.get("costBasisUsd", 0.0)),
                )
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return blocked_report("unverified", "WOWS reconciliation response was invalid")

        # Build local map: symbol (normalized) -> total open amount
        local_pos_map: Dict[str, float] = {}
        for t in local_open_trades:
            # Pair e.g. 'SOL/USDT' -> 'SOLUSDT'
            clean_sym = t["pair"].replace("/", "").replace("-", "").replace("_", "").upper()
            amount = float(t["amount"])
            if not clean_sym or not math.isfinite(amount) or amount < 0:
                return blocked_report("unverified", "Local trade quantity or symbol was invalid")
            local_pos_map[clean_sym] = local_pos_map.get(clean_sym, 0.0) + amount

        # Check 1: Quarantine operational gate
        if quarantine_count > 0 or status == "attention_required":
            reason = f"Unresolved quarantined events present ({quarantine_count}). Status: {status}."
            logger.warning(f"Reconciliation blocked: {reason}")
            return ReconciliationReport(
                in_sync=False,
                can_trade=False,
                status="attention_required",
                cash=cash,
                total_equity=total_equity,
                current_exposure=current_exposure,
                max_exposure=max_exposure,
                quarantine_count=quarantine_count,
                wows_positions=list(wows_pos_map.values()),
                discrepancy_reason=reason,
                max_order_notional=max_order_notional,
            )

        # Check 2: Position set parity
        all_symbols = set(wows_pos_map.keys()).union(set(local_pos_map.keys()))
        for sym in all_symbols:
            wows_qty = wows_pos_map[sym].quantity if sym in wows_pos_map else 0.0
            local_qty = local_pos_map.get(sym, 0.0)

            if abs(wows_qty - local_qty) > self.tolerance:
                reason = f"Quantity mismatch on {sym}: WOWS has {wows_qty}, Freqtrade has {local_qty} (diff: {abs(wows_qty - local_qty):.6f})"
                logger.error(f"Reconciliation mismatch: {reason}")
                return ReconciliationReport(
                    in_sync=False,
                    can_trade=False,
                    status="attention_required",
                    cash=cash,
                    total_equity=total_equity,
                    current_exposure=current_exposure,
                    max_exposure=max_exposure,
                    quarantine_count=quarantine_count,
                    wows_positions=list(wows_pos_map.values()),
                    discrepancy_reason=reason,
                    max_order_notional=max_order_notional,
                )

        # Positions match cleanly
        logger.info(f"Reconciliation passed: {len(all_symbols)} positions in sync with WOWS.")
        return ReconciliationReport(
            in_sync=True,
            can_trade=(status == "running"),
            status=status,
            cash=cash,
            total_equity=total_equity,
            current_exposure=current_exposure,
            max_exposure=max_exposure,
            quarantine_count=0,
            wows_positions=list(wows_pos_map.values()),
            discrepancy_reason=None,
            max_order_notional=max_order_notional,
        )

    # Backward compatibility alias
    reconcile_positions = reconcile
