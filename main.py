import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import signal
import time
import uuid
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Sequence

import websockets


LOG_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("okx-arb-ws")


PUBLIC_WS = "wss://ws.okx.com:8443/ws/v5/public"
PRIVATE_WS = "wss://ws.okx.com:8443/ws/v5/private"
EPS = 1e-9


@dataclass
class BotConfig:
    api_key: str
    api_secret: str
    passphrase: str
    inst_id: str
    spread_bps: float
    order_size: str
    td_mode: str = "cash"
    is_demo: bool = False
    entry_basis_pct: float = 0.30
    retrace_pct: float = 0.05
    disarm_hysteresis_pct: float = 0.03
    armed_max_age_sec: int = 120
    cooldown_sec: int = 60


class EntryState(str, Enum):
    OUT = "OUT"
    ARMED = "ARMED"
    IN = "IN"


@dataclass
class EntryDecision:
    should_enter: bool = False
    reason: str = ""


class EntryStateMachine:
    """Entry gate with armed+peak-retrace logic."""

    def __init__(self, config: BotConfig):
        self.cfg = config
        self.state = EntryState.OUT
        self.armed_start_ts: Optional[float] = None
        self.peak_basis: Optional[float] = None
        self.peak_ts: Optional[float] = None
        self.last_basis: Optional[float] = None
        self.cooldown_until_ts: float = 0.0

    def on_tick(self, basis_pct: float, now: Optional[float] = None) -> EntryDecision:
        ts = now if now is not None else time.time()
        self.last_basis = basis_pct

        if ts + EPS < self.cooldown_until_ts:
            return EntryDecision(False, "cooldown")

        if self.state == EntryState.IN:
            return EntryDecision(False, "in_position")

        if self.state == EntryState.OUT:
            if basis_pct + EPS >= self.cfg.entry_basis_pct:
                self.state = EntryState.ARMED
                self.armed_start_ts = ts
                self.peak_basis = basis_pct
                self.peak_ts = ts
                logger.info(
                    "OUT -> ARMED | basis=%.6f%% entry=%.6f%% armed_start_ts=%.3f",
                    basis_pct,
                    self.cfg.entry_basis_pct,
                    ts,
                )
            return EntryDecision(False, "out")

        # ARMED
        if self.peak_basis is None or basis_pct > self.peak_basis + EPS:
            self.peak_basis = basis_pct
            self.peak_ts = ts
            logger.info("ARMED peak refresh | peak_basis=%.6f%% basis=%.6f%%", self.peak_basis, basis_pct)

        disarm_floor = self.cfg.entry_basis_pct - self.cfg.disarm_hysteresis_pct
        if basis_pct + EPS < disarm_floor:
            logger.info(
                "ARMED -> OUT | reason=below_entry_hysteresis basis=%.6f%% floor=%.6f%%",
                basis_pct,
                disarm_floor,
            )
            self.reset_to_out()
            return EntryDecision(False, "disarm_hysteresis")

        if self.armed_start_ts is not None and (ts - self.armed_start_ts) > self.cfg.armed_max_age_sec:
            logger.info(
                "ARMED -> OUT | reason=armed_timeout age=%.3fs limit=%ss",
                ts - self.armed_start_ts,
                self.cfg.armed_max_age_sec,
            )
            self.reset_to_out()
            return EntryDecision(False, "armed_timeout")

        peak = self.peak_basis if self.peak_basis is not None else basis_pct
        retrace_ok = basis_pct <= peak - self.cfg.retrace_pct + EPS
        still_above_entry = basis_pct + EPS >= self.cfg.entry_basis_pct
        logger.info(
            "ARMED check enter | peak_basis=%.6f%% basis=%.6f%% retrace_ok=%s",
            peak,
            basis_pct,
            retrace_ok,
        )
        if still_above_entry and retrace_ok:
            return EntryDecision(True, "retrace_trigger")

        return EntryDecision(False, "armed")

    def mark_entry_success(self) -> None:
        self.state = EntryState.IN

    def mark_entry_failure_or_rollback(self, now: Optional[float] = None) -> None:
        self.reset_to_out()
        self.start_cooldown(now)

    def mark_exit_success(self, now: Optional[float] = None) -> None:
        self.reset_to_out()
        self.start_cooldown(now)

    def start_cooldown(self, now: Optional[float] = None) -> None:
        ts = now if now is not None else time.time()
        self.cooldown_until_ts = ts + self.cfg.cooldown_sec
        logger.info("Cooldown started until %.3f (+%ss)", self.cooldown_until_ts, self.cfg.cooldown_sec)

    def reset_to_out(self) -> None:
        self.state = EntryState.OUT
        self.armed_start_ts = None
        self.peak_basis = None
        self.peak_ts = None


def simulate_entry_gate(series: Sequence[float], config: BotConfig, step_sec: float = 1.0) -> List[EntryDecision]:
    """Offline test helper; does not connect to OKX."""
    gate = EntryStateMachine(config)
    out: List[EntryDecision] = []
    t = 0.0
    for basis in series:
        d = gate.on_tick(basis, now=t)
        out.append(d)
        if d.should_enter:
            gate.mark_entry_success()
        t += step_sec
    return out


class EnvLoader:
    @staticmethod
    def load(path: str = "config.env") -> BotConfig:
        env: Dict[str, str] = {}
        if not os.path.exists(path):
            raise FileNotFoundError(f"Missing config file: {path}")

        with open(path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" not in line:
                    continue
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()

        required = [
            "OKX_API_KEY",
            "OKX_API_SECRET",
            "OKX_PASSPHRASE",
            "INST_ID",
            "SPREAD_BPS",
            "ORDER_SIZE",
        ]
        missing = [k for k in required if not env.get(k)]
        if missing:
            raise ValueError(f"Missing required config keys: {', '.join(missing)}")

        return BotConfig(
            api_key=env["OKX_API_KEY"],
            api_secret=env["OKX_API_SECRET"],
            passphrase=env["OKX_PASSPHRASE"],
            inst_id=env["INST_ID"],
            spread_bps=float(env["SPREAD_BPS"]),
            order_size=env["ORDER_SIZE"],
            td_mode=env.get("TD_MODE", "cash"),
            is_demo=env.get("IS_DEMO", "false").lower() == "true",
            entry_basis_pct=float(env.get("ENTRY_BASIS_PCT", "0.30")),
            retrace_pct=float(env.get("RETRACE_PCT", "0.05")),
            disarm_hysteresis_pct=float(env.get("DISARM_HYSTERESIS_PCT", "0.03")),
            armed_max_age_sec=int(env.get("ARMED_MAX_AGE_SEC", "120")),
            cooldown_sec=int(env.get("COOLDOWN_SEC", "60")),
        )


class OkxWsClient:
    def __init__(self, url: str, config: BotConfig, name: str):
        self.url = url
        self.config = config
        self.name = name
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.pending: Dict[str, asyncio.Future] = {}
        self.running = True
        self._listen_task: Optional[asyncio.Task] = None

    @property
    def headers(self) -> Dict[str, str]:
        if self.config.is_demo:
            return {"x-simulated-trading": "1"}
        return {}

    async def connect(self) -> None:
        logger.info("Connecting %s websocket: %s", self.name, self.url)
        self.ws = await websockets.connect(self.url, ping_interval=20, ping_timeout=20, extra_headers=self.headers)
        self._listen_task = asyncio.create_task(self._listen_loop())

    async def close(self) -> None:
        self.running = False
        if self.ws:
            await self.ws.close()
        if self._listen_task:
            await self._listen_task

    async def send(self, payload: Dict[str, Any]) -> None:
        if not self.ws:
            raise RuntimeError(f"{self.name} websocket not connected")
        await self.ws.send(json.dumps(payload))

    async def call(self, op: str, args: List[Dict[str, Any]], timeout: int = 10) -> Dict[str, Any]:
        req_id = str(uuid.uuid4())
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        self.pending[req_id] = fut
        await self.send({"id": req_id, "op": op, "args": args})
        try:
            response = await asyncio.wait_for(fut, timeout=timeout)
            return response
        finally:
            self.pending.pop(req_id, None)

    async def _listen_loop(self) -> None:
        assert self.ws is not None
        while self.running:
            try:
                message = await self.ws.recv()
            except websockets.ConnectionClosed:
                logger.warning("%s websocket closed", self.name)
                break

            data = json.loads(message)
            msg_id = data.get("id")
            if msg_id and msg_id in self.pending:
                fut = self.pending[msg_id]
                if not fut.done():
                    fut.set_result(data)
                continue

            await self.on_push(data)

    async def on_push(self, data: Dict[str, Any]) -> None:
        logger.debug("%s push: %s", self.name, data)


class ArbitrageBot:
    def __init__(self, config: BotConfig):
        self.config = config
        self.public_client = OkxWsClient(PUBLIC_WS, config, "public")
        self.private_client = OkxWsClient(PRIVATE_WS, config, "private")
        self.best_bid: Optional[float] = None
        self.best_ask: Optional[float] = None
        self.position_size: float = 0.0
        self._stop_event = asyncio.Event()
        self.entry_gate = EntryStateMachine(config)

        self.public_client.on_push = self._on_public_push
        self.private_client.on_push = self._on_private_push

    async def start(self) -> None:
        await self.public_client.connect()
        await self.private_client.connect()

        await self._login()
        await self._subscribe_channels()

        logger.info("Arbitrage bot started. instrument=%s", self.config.inst_id)
        await self._stop_event.wait()

    async def stop(self) -> None:
        self._stop_event.set()
        await self.public_client.close()
        await self.private_client.close()
        logger.info("Arbitrage bot stopped")

    async def _login(self) -> None:
        ts = str(time.time())
        sign = self._sign(ts, "GET", "/users/self/verify")
        resp = await self.private_client.call(
            op="login",
            args=[
                {
                    "apiKey": self.config.api_key,
                    "passphrase": self.config.passphrase,
                    "timestamp": ts,
                    "sign": sign,
                }
            ],
        )
        if resp.get("code") != "0":
            raise RuntimeError(f"Login failed: {resp}")
        logger.info("Private websocket login succeeded")

    def _sign(self, timestamp: str, method: str, request_path: str, body: str = "") -> str:
        message = f"{timestamp}{method}{request_path}{body}"
        mac = hmac.new(self.config.api_secret.encode(), message.encode(), hashlib.sha256)
        return base64.b64encode(mac.digest()).decode()

    async def _subscribe_channels(self) -> None:
        ticker_resp = await self.public_client.call(
            op="subscribe",
            args=[{"channel": "tickers", "instId": self.config.inst_id}],
        )
        if ticker_resp.get("code") not in ("0", None):
            raise RuntimeError(f"Ticker subscribe failed: {ticker_resp}")

        account_resp = await self.private_client.call(
            op="subscribe",
            args=[{"channel": "account"}, {"channel": "orders", "instType": "SPOT"}],
        )
        if account_resp.get("code") not in ("0", None):
            raise RuntimeError(f"Private subscribe failed: {account_resp}")
        logger.info("Subscribed to market/account/order channels")

    async def _on_public_push(self, data: Dict[str, Any]) -> None:
        arg = data.get("arg", {})
        if arg.get("channel") != "tickers":
            return

        for item in data.get("data", []):
            bid = float(item.get("bidPx", 0.0))
            ask = float(item.get("askPx", 0.0))
            if bid <= 0 or ask <= 0:
                continue

            self.best_bid, self.best_ask = bid, ask
            spread_bps = ((ask - bid) / bid) * 10000
            basis_pct = spread_bps / 100.0
            logger.info("ticker bid=%.6f ask=%.6f spread=%.2f bps basis=%.6f%%", bid, ask, spread_bps, basis_pct)

            decision = self.entry_gate.on_tick(basis_pct)
            if decision.should_enter:
                ok = await self._execute_arbitrage(bid=bid, ask=ask)
                if ok:
                    self.entry_gate.mark_entry_success()
                else:
                    self.entry_gate.mark_entry_failure_or_rollback()

    async def _on_private_push(self, data: Dict[str, Any]) -> None:
        arg = data.get("arg", {})
        channel = arg.get("channel")
        if channel == "orders":
            logger.info("order update: %s", data.get("data", []))
        elif channel == "account":
            logger.debug("account update: %s", data.get("data", []))

    async def _execute_arbitrage(self, bid: float, ask: float) -> bool:
        logger.info("Entry signal matched -> place sample hedge orders")

        buy = await self._place_order(side="buy", px=ask)
        sell = await self._place_order(side="sell", px=bid)

        if buy.get("code") == "0" and sell.get("code") == "0":
            logger.info("Arbitrage order pair sent successfully")
            return True

        logger.error("Arbitrage order failed buy=%s sell=%s", buy, sell)
        return False

    async def _place_order(self, side: str, px: float) -> Dict[str, Any]:
        payload = {
            "instId": self.config.inst_id,
            "tdMode": self.config.td_mode,
            "side": side,
            "ordType": "limit",
            "px": f"{px:.8f}",
            "sz": self.config.order_size,
        }
        logger.info("sending order: %s", payload)
        resp = await self.private_client.call(op="order", args=[payload])
        logger.info("order ack: %s", resp)
        return resp


async def run_bot() -> None:
    cfg = EnvLoader.load("config.env")
    bot = ArbitrageBot(cfg)

    loop = asyncio.get_running_loop()

    def stop_handler() -> None:
        logger.info("Received stop signal")
        asyncio.create_task(bot.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_handler)
        except NotImplementedError:
            pass

    await bot.start()


if __name__ == "__main__":
    try:
        asyncio.run(run_bot())
    except KeyboardInterrupt:
        pass
