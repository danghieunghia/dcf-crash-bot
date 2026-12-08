"""Telegram-controlled auto-bettor for Degen Coin Flip Crash (Solana).

BETTING
  /bet <SOL> <rounds> [cashout] [server]          Bet n rounds manually (server = all -> both)
  /autoall <threshold> <SOL> <rounds> [cashout] [server]
        Previous round > threshold -> bet a chain (no server = both servers in parallel)
  /autohot <x> <hits> <window> <SOL> <rounds> [cashout] [server]
        Enough high rounds (e.g. 2 of the last 5 > 10x) -> bet a chain
  /x100 on [threshold SOL rounds cashout] | off   Background: round > 100x -> bet on that server
  /stop [server]                                  Stop everything / one server

CHAIN RULES
  /onwin reset | shrink | stop [n]      On a win: restart n rounds | shrink n | stop (after n extra rounds)
  /afterchain wait | autoall | loop [n] | idle
        After a chain: keep waiting | autohot->autoall | autohot<->autoall | stop that server

MONITORING & SETTINGS
  /status  /settings  /history [rounds]  /gaps [multiplier] [count]
  /alert <x> <hits> <window> | on | off | auto on|off
  /tpsl <profit_%> <loss_%>   /set <command> <values...>   /quiet on|off
  /claim  /withdraw <SOL|all> -> /confirm
"""
import asyncio
import time
import re

import httpx
import logging
import os

from dotenv import load_dotenv
from telegram import BotCommand, Update
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters

import dealer
from chain import ChainPlayer
from game import GameFeed

load_dotenv()
WITHDRAW_ON = os.getenv("WITHDRAW_ENABLED", "false").lower() == "true"
AUTO_CLAIM = os.getenv("AUTO_CLAIM", "true").lower() == "true"
SOLANA_RPC = os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com")
# Extra SOL kept above the bet amount for transaction fees
BALANCE_BUFFER = float(os.getenv("BALANCE_BUFFER_SOL", "0.01"))
# Take profit / stop loss as % of the wallet balance when a command starts (0 = off)
TP_PCT = float(os.getenv("TAKE_PROFIT_PCT", "0"))
# Alert: among the last ALERT_WINDOW rounds, >= ALERT_HITS crashed above ALERT_X
ALERT_ON = os.getenv("ALERT_ON", "true").lower() == "true"
ALERT_X = float(os.getenv("ALERT_X", "10"))
ALERT_HITS = int(os.getenv("ALERT_HITS", "2"))
ALERT_WINDOW = int(os.getenv("ALERT_WINDOW", "5"))
ALERT_AUTOSTART = os.getenv("ALERT_AUTOSTART", "false").lower() == "true"
_HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(_HERE, "config.json")     # every setting changed via Telegram is stored here


def _read_json(path):
    try:
        import json as _j
        with open(path, encoding="utf-8") as f:
            return _j.load(f)
    except (OSError, ValueError):
        return None


def load_config() -> dict:
    c = _read_json(CONFIG_FILE)
    return c if isinstance(c, dict) else {}


CONFIG = load_config()
SL_PCT = float(os.getenv("STOP_LOSS_PCT", "0"))
TOKEN = os.environ["TELEGRAM_TOKEN"]
ALLOWED = int(os.environ["ALLOWED_USER_ID"])
WALLET = os.environ["WALLET_PUBKEY"]
MAX_BET = float(os.getenv("MAX_BET_SOL", "0.5"))
LAMPORTS = 1_000_000_000

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# never print Telegram URLs (they contain the bot token)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram").setLevel(logging.WARNING)
log = logging.getLogger("dcf")


class Runner:
    def __init__(self, app: Application):
        self.app = app
        self.browser = ChainPlayer()
        self.feed = GameFeed(WALLET)
        self.browser.feed = self.feed
        self.feed.zone_rooms.update({z: v["room"] for z, v in dealer.ZONES.items()})
        self.task: asyncio.Task | None = None
        self.stop_evt = asyncio.Event()
        self.live: dict = {}          # live autoall/autohot updates while running (shared by all lanes)
        self.cur_cmd: str | None = None
        self.lane_stops: dict[str, asyncio.Event] = {}   # server -> per-lane stop flag (shared dict)
        self.lane_tasks: dict[str, asyncio.Task] = {}
        self.skip_zones: list[str] = []                   # servers stopped individually (kept across restarts)
        self.mode = "idle"
        self.stats = {"bets": 0, "wins": 0, "losses": 0, "pnl": 0.0}
        self.claim_lock = asyncio.Lock()   # shared by lanes, prevents duplicate claims
        self.withdrawer = None
        # shared dict (copy.copy keeps the same dict) -> /tpsl changes apply to every lane immediately
        self._lim = {"tp": TP_PCT, "sl": SL_PCT}
        self._lim.update({k: v for k, v in (CONFIG.get("tpsl") or {}).items() if k in self._lim})
        self.opts = {"shrink": False, "quiet": True}
        self.opts.update(CONFIG.get("opts") or {})
        self.opts.setdefault("after", "wait")
        self.opts["after"] = {"cho": "wait", "nghi": "idle"}.get(self.opts["after"], self.opts["after"])
        self.alert = {"on": ALERT_ON, "x": ALERT_X, "hits": ALERT_HITS, "window": ALERT_WINDOW,
                      "autostart": ALERT_AUTOSTART}
        self.alert.update({k: v for k, v in (CONFIG.get("alert") or {}).items() if k in self.alert})
        self.alert_task: asyncio.Task | None = None
        self.base_balance = None   # wallet balance when the command started
        self.pnl_start = 0.0       # stats["pnl"] when the command started
        self.pending_withdraw = None   # (lamports, expires_at) waiting for /confirm
        self.sender = None             # used by /withdraw (manual withdrawal)
        if os.getenv("WITHDRAW_TO", "").strip() and not os.getenv("WITHDRAW_TO", "").startswith("DiaChi"):
            from withdraw import Withdrawer
            try:
                self.sender = Withdrawer(
                    private_key_b58=os.getenv("WITHDRAW_PRIVATE_KEY") or os.environ["PRIVATE_KEY"],
                    dest=os.environ["WITHDRAW_TO"], wallet_pubkey=WALLET,
                    rpc_url=os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com"),
                    percent=0, base="profit", min_sol=0,
                    reserve_sol=float(os.getenv("WITHDRAW_RESERVE_SOL", "0.02")),
                    delay_s=0, send_lock=ChainPlayer.SEND_LOCK)
            except Exception:  # noqa: BLE001
                log.exception("WITHDRAW_TO is invalid - /withdraw disabled")
        if WITHDRAW_ON:
            from withdraw import Withdrawer
            self.withdrawer = Withdrawer(
                private_key_b58=os.getenv("WITHDRAW_PRIVATE_KEY") or os.environ["PRIVATE_KEY"],
                dest=os.environ["WITHDRAW_TO"],
                wallet_pubkey=WALLET,
                rpc_url=os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com"),
                percent=float(os.getenv("WITHDRAW_PERCENT", "20")),
                base=os.getenv("WITHDRAW_BASE", "profit"),
                min_sol=float(os.getenv("WITHDRAW_MIN_SOL", "0.002")),
                reserve_sol=float(os.getenv("WITHDRAW_RESERVE_SOL", "0.02")),
                delay_s=float(os.getenv("WITHDRAW_DELAY_SEC", "20")),
                send_lock=ChainPlayer.SEND_LOCK, busy=ChainPlayer.betting_now,
            )

    async def _withdraw_after_claim(self, balance_before: int):
        try:
            msg = await self.withdrawer.after_claim(balance_before)
            if msg:
                await self.say(msg)
        except Exception as e:  # noqa: BLE001
            log.exception("Withdrawal failed")
            await self.say(f"⚠️ Withdrawal failed (the amount is kept for the next attempt): {e}")

    async def say(self, text: str):
        if self.opts.get("quiet") and is_noise(text):
            log.info("(quiet) %s", text.splitlines()[0][:120])
            return
        try:
            await self.app.bot.send_message(ALLOWED, text)
        except Exception:  # noqa: BLE001
            log.exception("Telegram send failed")

    async def wallet_balance(self) -> float | None:
        """SOL balance of the betting wallet (read from Solana). None if unavailable."""
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.post(SOLANA_RPC, json={"jsonrpc": "2.0", "id": 1, "method": "getBalance",
                                                   "params": [WALLET, {"commitment": "confirmed"}]})
                return int(r.json()["result"]["value"]) / LAMPORTS
        except Exception:  # noqa: BLE001
            log.exception("Could not read the wallet balance")
            return None

    async def ensure_balance(self, amount: float):
        """If the balance is too low for the next bet: pause until the wallet is topped up."""
        need = amount + BALANCE_BUFFER
        bal = await self.wallet_balance()
        if bal is None or bal >= need:
            return  # balance unknown -> let the transaction itself fail if needed
        self.note(f"⏸ Low balance: {bal:.4f} SOL (need ≥ {need:g} SOL for a {amount:g} SOL bet). "
                  f"Paused until the wallet is topped up…")
        mode_before, self.mode = self.mode, f"{self.mode} (waiting for SOL)"
        while not self.stop_evt.is_set():
            if AUTO_CLAIM:
                await self.try_claim()          # claim unclaimed winnings first
            await asyncio.sleep(10)
            bal = await self.wallet_balance()
            if bal is not None and bal >= need:
                self.mode = mode_before
                self.note(f"▶️ Balance OK: {bal:.4f} SOL → resuming.")
                return
        raise asyncio.CancelledError

    async def room_names(self) -> dict[int, str]:
        """API room -> server name (Crashley, Baby…). Unknown rooms show as 'Room N'."""
        rooms = await self.feed.active_rooms()
        names = {room: z for z, room in self.feed.zone_rooms.items()}
        if len(names) < len(rooms):
            try:
                st = await self.browser.state(check=False)
                if st["round"] and st["zone"] and st["zone"] not in self.feed.zone_rooms:
                    names[await self.feed.find_room(st["round"], st["zone"])] = st["zone"]
                if not self.busy:
                    left_names = [z for z in await self.browser.list_zones() if z not in names.values()]
                    left_rooms = [x for x in rooms if x not in names]
                    if len(left_names) == 1 and len(left_rooms) == 1:
                        names[left_rooms[0]] = left_names[0]
                        self.feed.zone_rooms[left_names[0]] = left_rooms[0]
            except Exception:  # noqa: BLE001
                log.exception("Could not resolve server names")
        return {room: names.get(room, f"Room {room}") for room in rooms}

    def start_alerts(self):
        if self.alert_task is None or self.alert_task.done():
            self.alert_task = asyncio.create_task(self._alert_loop())
        if getattr(self, "x100_task", None) is None or self.x100_task.done():
            self.x100_task = asyncio.create_task(self._x100_loop())

    # ---------- /x100: background mode ----------
    def x100_cfg(self):
        """(threshold, SOL, rounds, cashout, server|None) from the /x100 settings (/set x100 defaults)."""
        nums, zone = with_defaults("x100", self.opts.get("x100_args", []))
        return float(nums[0]), parse_amount(nums[1]), int(float(nums[2])), \
            (float(nums[3]) or None) if len(nums) > 3 else None, zone

    def x100_ready(self) -> bool:
        """/x100 only bets when: enabled, no main command is running, and /alert auto is off.
        (An /x100 chain on the other server does NOT count as busy - servers are independent.)"""
        return bool(self.opts.get("x100_on")) and not self.busy and not self.alert.get("autostart")

    def x100_running(self) -> dict:
        """server -> running /x100 lane."""
        shots = getattr(self, "x100_shots", None)
        if shots is None:
            shots = self.x100_shots = {}
        for z in [z for z, (t, _) in shots.items() if t.done()]:
            shots.pop(z)
        return shots

    def stop_x100(self, zone: str | None = None) -> list[str]:
        """Stop running /x100 chains (one server or all). A bet already sent still waits for its result + claim."""
        done = []
        for z, (t, ln) in self.x100_running().items():
            if zone is None or z.lower().startswith(zone.lower()):
                ln.stop_evt.set()
                done.append(z)
        return done

    def start_x100_shot(self, zone, rid, crash, x, amount, count, cashout):
        """Run one /x100 chain for server `zone` (independent lane, does not block the other server)."""
        import copy
        ln = copy.copy(self)
        ln.browser = copy.copy(self.browser)
        ln.browser.zone = zone
        ln.bet_zone = zone
        ln.errors = 0
        ln.stop_evt = asyncio.Event()
        ln.lane_stops = {}            # do not touch /autoall lanes
        if hasattr(ln, "root"):
            del ln.root

        async def run():
            try:
                ln.pnl_start = ln.stats["pnl"]
                ln.base_balance = await ln.wallet_balance()
                await ln.x100_shot(zone, rid, crash, x, amount, count, cashout)
            except Exception as e:  # noqa: BLE001
                log.exception("/x100 chain failed")
                await self.say(f"💥 [{zone}] /x100 chain error: {str(e).splitlines()[0]}")
        self.x100_running()[zone] = (asyncio.create_task(run()), ln)

    async def _x100_loop(self):
        seen: dict[int, int] = {}
        names: dict[int, str] = {}
        while True:
            try:
                if not self.opts.get("x100_on"):
                    seen.clear()
                    await asyncio.sleep(3)
                    continue
                if not names:
                    names = await self.room_names()
                if seen:
                    await self.feed.wait_new({r: seen.get(r, 0) for r in names}, None, 15)
                x, amount, count, cashout, only = self.x100_cfg()
                for room, name in names.items():
                    if only and not name.lower().startswith(only.lower()):
                        continue
                    _, fin = await self.feed.latest(room)
                    if not fin:
                        continue
                    if room not in seen:              # first pass: just record
                        seen[room] = fin["roundId"]
                        continue
                    if fin["roundId"] <= seen[room]:
                        continue
                    seen[room] = fin["roundId"]
                    crash = float(fin["gameResult"])
                    if crash <= x:
                        continue
                    if name in self.x100_running():
                        continue                    # this server already runs an /x100 chain - let it finish
                    if not self.x100_ready():
                        why = "another command is running" if self.busy else "/alert auto is on"
                        self.note(f"💯 [{name}] round {fin['roundId']} crashed {crash:g}x > {x:g}x - skipped because {why}.")
                        continue
                    self.start_x100_shot(name, fin["roundId"], crash, x, amount, count, cashout)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("/x100 watcher failed")
                names = {}
                await asyncio.sleep(10)

    async def x100_shot(self, zone, rid, crash, x, amount, count, cashout):
        """One /x100 chain on the server that crossed the threshold: stops on a win or when rounds run out."""
        await self.say(f"💯 [{zone}] round {rid} crashed {crash:g}x > {x:g}x → betting {amount:g} SOL "
                       f"(cashout {cashout or 'site default'}) up to {count} rounds on {zone}. Stops on a win or when done.")
        if AUTO_CLAIM:
            await self.try_claim()
        await self.browser.switch_zone(zone)
        await self.browser.prepare(amount, cashout)
        self.bet_zone = zone
        await self.run_series(amount, cashout, count, rid, 1, stop_on_win=True)
        self.note(f"💤 [{zone}] /x100 chain done - waiting for the next round > {x:g}x (/x100 off to disable).")

    async def _alert_loop(self):
        """Background watch of all servers; alerts when the newest round > X and the window has enough rounds > X."""
        seen: dict[int, int] = {}
        names: dict[int, str] = {}
        while True:
            try:
                if not self.alert["on"]:
                    await asyncio.sleep(5)
                    continue
                if not names:
                    names = await self.room_names()
                if seen:   # sleep until the shared watcher reports a new round (no own API polling)
                    await self.feed.wait_new({r: seen.get(r, 0) for r in names}, None, 15)
                a = self.alert
                for room, name in names.items():
                    rs = await self.feed.history(room, a["window"])
                    if not rs:
                        continue
                    newest = rs[0]
                    if room not in seen:            # first pass: just record, do not alert on old rounds
                        seen[room] = newest["roundId"]
                        continue
                    if newest["roundId"] <= seen[room]:
                        continue
                    seen[room] = newest["roundId"]
                    xs = [float(r["gameResult"]) for r in rs]
                    hits = sum(x > a["x"] for x in xs)
                    if xs[0] > a["x"] and hits >= a["hits"]:
                        line = "  ".join(f"{'🟡' if x > a['x'] else '⚪'}{x:g}x" for x in xs)
                        await self.say(
                            f"🔔 [{name}] {hits}/{len(xs)} recent rounds > {a['x']:g}x\n"
                            f"Round {newest['roundId']} just crashed at {xs[0]:g}x\n{line}\n(newest on the left)")
                        if a.get("autostart") and not self.busy:
                            await self.autostart_autoall(name)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("Alert watcher failed")
                names = {}
                await asyncio.sleep(10)

    async def autostart_autoall(self, trigger: str):
        """Alert fired while idle -> start /autoall with its defaults (/set autoall ...)."""
        nums, _ = with_defaults("autoall", [])
        try:
            threshold = float(nums[0])
            amount, count = parse_amount(nums[1]), int(float(nums[2]))
            cashout = float(nums[3]) if len(nums) > 3 else None
        except Exception as e:  # noqa: BLE001
            return await self.say(f"⚠️ Could not auto-start /autoall: invalid defaults ({e}). Check /set autoall")
        await self.say(f"🤖 Auto-started /autoall ONLY on {trigger} (the server that alerted): threshold {threshold:g}x, "
                       f"{amount:g} SOL x{count}" + (f", cashout {cashout:g}x" if cashout else "")
                       + "\nStop: /stop | disable auto-start: /alert auto off")
        self.launch(self.auto_all(threshold, amount, count, cashout or None, only_zone=trigger), ("autoall", [trigger]))

    def save_alert(self):
        save_config(self)

    def note(self, text: str):
        """Send a Telegram message in the background - never slows down betting."""
        asyncio.create_task(self.say(text))

    @property
    def busy(self) -> bool:
        return self.task is not None and not self.task.done()

    # ---------- one bet ----------
    async def one_bet(self, amount: float, cashout: float | None, after_round: int | None, label: str) -> tuple[bool | None, int]:
        """Prepare amount/cashout, wait for the next betting window (round > after_round) and join immediately.
        Returns (True=win / False=loss / None=bet not found, round_id)."""
        await self.ensure_balance(amount)                         # only bet with enough balance
        if after_round is None:
            self.note(f"{label} ⏳ Waiting for the betting window…")
        try:
            await self.browser.prepare(amount, cashout)          # done while waiting
            target = cashout or await self.browser.confirmed_cashout()
            rid, zone = await self.browser.wait_betting_open(after_round, self.stop_evt, getattr(self, "bet_zone", None))
            await self.browser.join()
            self.bet_zone = zone
            if self.withdrawer:
                self.withdrawer.spent += int(amount * LAMPORTS) + 10_000   # bet + estimated fee
            self.errors = 0
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            self.errors = getattr(self, "errors", 0) + 1
            log.exception("Bet failed")
            await self.say(f"⚠️ Bet failed ({self.errors}/3): {str(e).splitlines()[0]}")
            if self.errors >= 3:
                raise RuntimeError("Bet failed 3 times in a row") from e
            st = await self.browser.state()
            return None, st["round"] or (after_round or 0)
        self.note(f"{label} [{zone}] Bet sent for round {rid}")
        try:
            if not await self.browser.approve_done(30):       # wait for the bet transaction to confirm
                self.note(f"⚠️ Round {rid}: bet transaction not confirmed after 30s, checking the result anyway.")
        except Exception as e:  # noqa: BLE001
            self.errors = getattr(self, "errors", 0) + 1
            hint = ("\nℹ️ Out of compute units (busy round). The limit is raised automatically; check the 📜 log lines if it repeats."
                    if "exceeded" in str(e) else
                    "\nℹ️ See the 📜 lines for the reason. 'already' means the wallet already bet this round (another bot on the same wallet?)."
                    if "ProgramFailed" in str(e) or "custom program error" in str(e) else "")
            await self.say(f"⚠️ Bet for round {rid} rejected ({self.errors}/3): {str(e).splitlines()[0]}{hint}")
            if self.errors >= 3:
                raise RuntimeError("Bets rejected 3 times in a row") from e
            return None, rid
        try:
            room = await self.feed.find_room(rid, zone)       # current server -> API room
            rnd = await self.feed.wait_result(rid, room, getattr(self, "root", self).stop_evt)  # /stop <server> still waits for a bet already sent
        except Exception as e:  # noqa: BLE001  - result unavailable: report, claim if any, keep going
            log.exception("Could not read the round result")
            self.note(f"⚠️ [{zone}] Round {rid}: result unavailable ({str(e).splitlines()[0]}). Continuing.")
            if AUTO_CLAIM:
                self.browser.claim_hint = True
                await self.try_claim()
            return None, rid
        me = rnd.get("players", {}).get(WALLET)
        self.stats["bets"] += 1
        if not me:
            self.note(f"⚠️ Round {rid}: the wallet's bet was not found on the server (crash {rnd['gameResult']}x).")
            return None, rid
        bet_l = to_lamports(me.get("lamports"))
        reward_l = to_lamports(me.get("reward"))
        crash = float(rnd["gameResult"])
        # the API may not show the reward before a claim -> compute it from the cashout
        win = reward_l > 0 or (target is not None and crash >= target)
        if win and reward_l == 0 and target:
            reward_l = int(bet_l * target)
        bet, reward = bet_l / LAMPORTS, reward_l / LAMPORTS
        profit = reward - bet
        self.stats["pnl"] += profit
        self.stats["wins" if win else "losses"] += 1
        self.note(
            f"{'✅ WIN' if win else '❌ LOSS'} | [{zone}] round {rid} crashed {rnd['gameResult']}x\n"
            f"Bet {bet:g} SOL → got {reward:g} SOL ({profit:+.4f})\n"
            f"Total P/L: {self.stats['pnl']:+.4f} SOL"
        )
        if win:
            self.browser.claim_hint = True                     # claim right after a win
        if win and self.withdrawer:
            self.note(await self.withdrawer.on_win(bet_l, reward_l))   # record only, no transfer yet
        if AUTO_CLAIM:
            await self.try_claim()
        self.check_tp_sl()
        return win, rid

    def session_pnl(self) -> float:
        return self.stats["pnl"] - self.pnl_start

    def tp_sl_text(self) -> str:
        if not self.base_balance:
            return "TP/SL: no starting balance yet"
        tp = f"+{self.tp_pct:g}% (+{self.base_balance * self.tp_pct / 100:.4f} SOL)" if self.tp_pct else "off"
        sl = f"-{self.sl_pct:g}% (-{self.base_balance * self.sl_pct / 100:.4f} SOL)" if self.sl_pct else "off"
        pnl = self.session_pnl()
        return (f"Start {self.base_balance:.4f} SOL | this run: {pnl:+.4f} SOL ({pnl / self.base_balance * 100:+.1f}%)\n"
                f"Take profit: {tp} | Stop loss: {sl}")

    @property
    def tp_pct(self) -> float:
        return self._lim["tp"]

    @tp_pct.setter
    def tp_pct(self, v: float):
        self._lim["tp"] = v

    @property
    def sl_pct(self) -> float:
        return self._lim["sl"]

    @sl_pct.setter
    def sl_pct(self, v: float):
        self._lim["sl"] = v

    def check_tp_sl(self):
        """Stop when the current run's P/L reaches a limit."""
        if not self.base_balance or self.stop_evt.is_set():
            return
        pnl = self.session_pnl()
        pct = pnl / self.base_balance * 100
        if self.tp_pct and pct >= self.tp_pct:
            self.stop_all()
            self.disable_autostart("TAKE PROFIT")
            self.note(f"🎯 TAKE PROFIT reached: {pnl:+.4f} SOL ({pct:+.1f}%) ≥ {self.tp_pct:g}% "
                      f"of {self.base_balance:.4f} SOL → stopping.")
        elif self.sl_pct and pct <= -self.sl_pct:
            self.stop_all()
            self.disable_autostart("STOP LOSS")
            self.note(f"🛑 STOP LOSS reached: {pnl:+.4f} SOL ({pct:+.1f}%) ≤ -{self.sl_pct:g}% "
                      f"of {self.base_balance:.4f} SOL → stopping.")

    def disable_autostart(self, why: str):
        """On TP/SL, disable alert auto-start so the next alert does not resume betting."""
        if self.alert.get("autostart"):
            self.alert["autostart"] = False
            self.save_alert()
            self.note(f"🔕 Alert auto-start DISABLED because {why} was hit. Re-enable: /alert auto on")

    async def try_claim(self) -> bool:
        async with self.claim_lock:
            return await self._try_claim()

    async def _try_claim(self) -> bool:
        """Claim pending profits if any (after every round).
        After claiming, a withdrawal is only sent once the wallet balance has actually increased."""
        try:
            before = None
            if self.withdrawer:
                try:
                    before = await self.withdrawer.balance()
                    self.withdrawer.spent = 0
                except Exception:  # noqa: BLE001
                    log.exception("Could not read the wallet balance")
            if await self.browser.claim():
                self.note("🎁 Profits claimed, winnings on the way to the wallet.")
                if self.withdrawer and before is not None:
                    asyncio.create_task(self._withdraw_after_claim(before))
                return True
        except Exception as e:  # noqa: BLE001
            self.note(f"⚠️ Claim failed: {str(e).splitlines()[0]}")
        return False

    # ---------- lanes ----------
    def lane(self, zone: str) -> "Runner":
        """A 'lane' runs on one server: shares wallet, stats, TP/SL and /stop;
        has its own server, pending round and error counter."""
        import copy
        ln = copy.copy(self)
        ln.browser = copy.copy(self.browser)
        ln.browser.zone = zone
        ln.bet_zone = zone
        ln.errors = 0
        ln.stop_evt = asyncio.Event()          # own stop flag -> /stop <server> stops only this lane
        if self.stop_evt.is_set():
            ln.stop_evt.set()
        self.lane_stops[zone] = ln.stop_evt
        return ln

    @property
    def auto_running(self) -> bool:
        """Running /autoall or /autohot (supports live updates)."""
        return self.busy and self.cur_cmd in ("autoall", "autohot", "auto")

    def set_live_autoall(self, threshold, amount, count, cashout) -> str:
        self.live["autoall"] = {"threshold": threshold, "amount": amount, "count": count, "cashout": cashout}
        return (f"🔄 Running autoall updated: threshold {threshold:g}x, {amount:g} SOL × {count}, "
                f"cashout {cashout:g}x\n" if cashout else
                f"🔄 Running autoall updated: threshold {threshold:g}x, {amount:g} SOL × {count}\n") + \
            ("• SOL + cashout: from the next bet (a bet in flight keeps the old values)\n"
             "• Threshold + rounds: from the next chain\n"
             + ("• Currently in the autohot phase: used when switching to autoall" if self.cur_cmd == "autohot" else ""))

    def set_live_autohot(self, rule, amount, count, cashout) -> str:
        self.live["autohot"] = {"rule": rule, "amount": amount, "count": count, "cashout": cashout}
        x, hits, window = rule
        return (f"🔄 Running autohot updated: {hits}/{window} rounds > {x:g}x, {amount:g} SOL × {count}"
                + (f", cashout {cashout:g}x" if cashout else "") + "\n"
                "• SOL + cashout: from the next autohot bet\n"
                "• Condition + rounds: from the next autohot wait / chain")

    def stop_all(self):
        """Stop every lane (TP/SL, /stop without a server)."""
        self.stop_evt.set()
        root = getattr(self, "root", None)
        if root is not None:
            root.stop_evt.set()
        for e in self.lane_stops.values():
            e.set()

    async def all_lanes(self, label: str, make):
        """Run make(lane, server) in parallel on every server."""
        skip, self.skip_zones = self.skip_zones, []
        zones = [z for z in dealer.ZONES if z not in skip] or list(dealer.ZONES)
        self.lane_stops.clear()
        self.lane_tasks.clear()
        self.mode = f"{label} — song song {' + '.join(zones)}"
        await self.say(f"🔀 Running in parallel on {len(zones)} servers: {', '.join(zones)}"
                       + (f" (skipping {', '.join(skip)}, stopped individually)" if skip else "")
                       + "\nStop one server: /stop baby or /stop crashley")

        async def run(z):
            ln = self.lane(z)
            ln.root = self
            await make(ln, z)

        for z in zones:
            self.lane_tasks[z] = asyncio.create_task(run(z))
        # return_exceptions: one stopped/cancelled lane does not stop the others
        res = await asyncio.gather(*self.lane_tasks.values(), return_exceptions=True)
        self.lane_tasks.clear()
        self.lane_stops.clear()
        for r_ in res:
            if isinstance(r_, Exception) and not isinstance(r_, asyncio.CancelledError):
                raise r_

    async def stop_lane(self, zone: str) -> str:
        """Stop a single server while running in parallel (or its /x100 chain)."""
        x = self.stop_x100(zone)
        if x:
            return f"⏹ Stopped the /x100 chain on {', '.join(x)} (/x100 background mode stays on)."
        if not self.lane_stops:
            return "ℹ️ Not running on several servers. Use /stop to stop everything."
        match = [z for z in self.lane_stops if z.lower() == zone.lower()] or \
                [z for z in self.lane_stops if z.lower().startswith(zone.lower())]
        if not match:
            return f"❌ Server '{zone}' is not running. Running: {', '.join(self.lane_stops)}"
        z = match[0]
        if self.lane_stops[z].is_set():
            return f"ℹ️ {z} is already stopped."
        self.lane_stops[z].set()   # no hard cancel: a bet already sent still gets its result, claim and withdrawal
        try:   # remember it so a restart does not resume this server
            info = _json.load(open(RUNNING_FILE, encoding="utf-8"))
            info["skip"] = sorted(set(info.get("skip", [])) | {z})
            _json.dump(info, open(RUNNING_FILE, "w", encoding="utf-8"), ensure_ascii=False)
        except (OSError, ValueError):
            pass
        left = [k for k, e in self.lane_stops.items() if not e.is_set()]
        self.mode = self.mode.split(" (stopped")[0] + f" (stopped {', '.join(k for k in self.lane_stops if k not in left)})"
        if left:
            return f"⏹ Stopped {z}. Still running: {', '.join(left)}.\nIf {z} has a bet in the current round, its result and claim are still handled."
        return f"⏹ Stopped {z} - no server left running, the bot is idle."

    async def go_zone(self, zone: str | None):
        """Switch to the given server (case-insensitive, prefixes allowed: 'ba' = Baby)."""
        if not zone:
            return
        zones = await self.browser.list_zones()
        match = [z for z in zones if z.lower() == zone.lower()] or \
                [z for z in zones if z.lower().startswith(zone.lower())]
        if not match:
            raise RuntimeError(f"No server '{zone}'. Servers: {', '.join(zones)}")
        await self.browser.switch_zone(match[0])
        await self.say(f"🔀 Switched to server {match[0]}")

    async def manual(self, amount: float, count: int, cashout: float | None, zone: str | None = None):
        if is_all(zone):
            return await self.all_lanes(f"manual {amount} SOL x{count}",
                                        lambda ln, z: ln.manual(amount, count, cashout, z))
        self.mode = f"manual {amount} SOL x{count}"
        await self.go_zone(zone)
        await self.say(f"▶️ Manual: {count} bets × {amount} SOL, cashout {cashout or 'site default'}"
                       f" — server {(await self.browser.state())['zone']}")
        if AUTO_CLAIM:
            await self.try_claim()
        last = None  # None = may bet on the round that is open now
        self.bet_zone = None
        for i in range(1, count + 1):
            if self.stop_evt.is_set():
                break
            _, last = await self.one_bet(amount, cashout, last, f"[{i}/{count}]")
        await self.say("⏹ Manual run finished, bot idle.")

    # ---------- automatic modes ----------
    async def _live_bet_params(self, live_key, amount, cashout):
        """Pick up new SOL/cashout after a live update (/autoall or /set while running)."""
        L = self.live.get(live_key) if live_key else None
        if L and (L["amount"], L["cashout"]) != (amount, cashout):
            amount, cashout = L["amount"], L["cashout"]
            await self.browser.prepare(amount, cashout)
            self.note(f"🔄 Applying new values: {amount:g} SOL, cashout {cashout or 'site default'}")
        return amount, cashout

    async def run_series(self, amount, cashout, count, after, series, stop_on_win: bool = False,
                         live_key: str | None = None) -> int:
        """Bet up to `count` rounds in a row. On a win, follow /onwin:
        reset = restart count rounds | shrink = one round fewer per win | stop [n] = stop (after n extra rounds).
        stop_on_win (used by /x100) = stop on the first win."""
        rule = "stop" if self.opts.get("replay") is False else "shrink" if self.opts.get("shrink") else "reset"
        zone = getattr(self, "bet_zone", None)
        tag = f"chain #{series}" + (f" [{zone}]" if zone else "")
        n_bets = n_win = 0

        def summary(reason: str) -> str:
            return f"{reason}\n📊 {tag}: {n_bets} rounds, {n_win} won, {n_bets - n_win} lost."

        self.last_series = "stopped"   # "win" = ended by a win | "loss" = all rounds lost | "stopped" = /stop
        misses, limit = 0, count
        while misses < limit and not self.stop_evt.is_set():
            amount, cashout = await self._live_bet_params(live_key, amount, cashout)
            win, after = await self.one_bet(amount, cashout, after,
                                            f"[chain #{series} | {limit - misses}/{limit} left]")
            n_bets += 1
            n_win += bool(win)
            if win and (stop_on_win or rule == "stop"):
                extra = 0 if stop_on_win else int(self.opts.get("replay_extra") or 0)
                if extra > 0:
                    self.note(f"➕ Win → {extra} more round(s), then {tag} stops.")
                    for k in range(extra):
                        if self.stop_evt.is_set():
                            return after
                        amount, cashout = await self._live_bet_params(live_key, amount, cashout)
                        w2, after = await self.one_bet(amount, cashout, after,
                                                       f"[chain #{series} | extra {k + 1}/{extra}]")
                        n_bets += 1
                        n_win += bool(w2)
                self.note(summary(f"🏁 Win → {tag} stopped" + (f" after {extra} extra round(s)" if extra else "") + "."))
                self.last_series = "win"
                return after
            if win:
                misses = 0
                if rule == "shrink":
                    limit -= 1
                    if limit <= 0:
                        self.note(summary(f"🏁 Win - rounds shrank to 0 → {tag} finished."))
                        self.last_series = "win"
                        return after
                    self.note(f"🔁 Win → now up to {limit} rounds (started with {count}).")
                else:
                    self.note(f"🔁 Win → restarting, up to {limit} rounds.")
            else:
                misses += 1
        if not self.stop_evt.is_set():
            self.note(summary(f"👀 {limit} rounds without a win → {tag} ended."))
            self.last_series = "loss"
        return after

    async def run_series_live(self, amount, cashout, count, after, series, once, rule):
        """run_series for auto_all with live updates. Returns the (SOL, cashout) in use."""
        key = None if once else "autoall" if rule is None else "autohot"
        await self.run_series(amount, cashout, count, after, series, stop_on_win=once, live_key=key)
        L = self.live.get(key) if key else None
        return (L["amount"], L["cashout"]) if L else (amount, cashout)

    async def map_zones(self, only: str | None = None) -> dict[str, int]:
        """Map server names to API rooms by switching through each server once."""
        names = [z.strip() for z in os.getenv("ZONES", "").split(",") if z.strip()] or await self.browser.list_zones()
        names = [n for n in names if not re.search(r"\bduo\b", n, re.I)]
        if only:
            pick = [n for n in names if n.lower() == only.lower()] or \
                   [n for n in names if n.lower().startswith(only.lower())]
            if not pick:
                raise RuntimeError(f"No server '{only}'. Servers: {', '.join(names)}")
            names = pick[:1]
        if not names:
            raise RuntimeError("No server names found. Add ZONES=Crashley,Baby to .env")
        start = (await self.browser.state(check=False))["zone"]
        result = {}
        for name in names:
            await self.browser.switch_zone(name)
            rnd = (await self.browser.state())["round"]
            result[name] = await self.feed.find_room(rnd, name)
        # switch back to the starting server
        if start in result:
            await self.browser.switch_zone(start)
        return result

    async def auto_all(self, threshold: float, amount: float, count: int, cashout: float | None,
                       rule: tuple[float, int, int] | None = None, only_zone: str | None = None,
                       once: bool = False):
        """No server (or 'all') → one independent lane per server, in parallel.
        rule=None: signal when the last round > threshold.
        rule=(x, hits, window): signal when the last round > x AND at least `hits` of the last `window` rounds > x."""
        if only_zone is None or is_all(only_zone):
            name = "autohot" if rule else "x100" if once else "autoall"
            return await self.all_lanes(f"{name} {amount} SOL x{count}",
                                        lambda ln, z: ln.auto_all(threshold, amount, count, cashout, rule, z, once))
        if rule:
            x, hits, window = rule
            cond = f"{hits} of the last {window} rounds crash > {x:g}x"
            self.mode = f"autohot {hits}/{window} >{x:g}x, {amount} SOL x{count}"
        else:
            cond = f"the last round crashes > {threshold:g}x"
            self.mode = f"{'x100' if once else 'autoall'} >{threshold:g}x, {amount} SOL x{count}" + \
                (f" [{only_zone}]" if only_zone else "")
        await self.say("🔎 Probing servers…")
        zones = await self.map_zones(only_zone)
        await self.say(
            "🌐 Watching: " + ", ".join(f"{z} (room {r})" for z, r in zones.items()) +
            f"\nWhen {cond} → "
            f"bet {amount} SOL (cashout {cashout or 'site default'}) for up to {count} rounds."
            + (" A win or running out of rounds ends the chain." if once else "")
        )
        if AUTO_CLAIM:
            await self.try_claim()
        await self.browser.prepare(amount, cashout)
        seen = {}
        for z, room in zones.items():
            _, fin = await self.feed.latest(room)
            seen[z] = fin["roundId"] if fin else 0
        series = 0
        hot_saved = None   # /afterchain loop: autohot settings to return to
        loop_losses = 0    # consecutive lost autoall chains (loop mode)
        while not self.stop_evt.is_set():
            H = self.live.get("autohot")
            if H and not once:
                if rule is not None and (H["rule"], H["amount"], H["count"], H["cashout"]) != \
                        (rule, amount, count, cashout):
                    rule, amount, count, cashout = H["rule"], H["amount"], H["count"], H["cashout"]
                    await self.browser.prepare(amount, cashout)
                elif rule is None and hot_saved:
                    hot_saved = (H["rule"], H["amount"], H["count"], H["cashout"])
            L = self.live.get("autoall")
            if L and rule is None and not once and \
                    (L["threshold"], L["amount"], L["count"], L["cashout"]) != (threshold, amount, count, cashout):
                threshold, amount, count, cashout = L["threshold"], L["amount"], L["count"], L["cashout"]
                await self.browser.prepare(amount, cashout)
            # sleep until a watched server has a new round (shared watcher) - no busy polling
            await self.feed.wait_new({room: seen.get(z, 0) for z, room in zones.items()}, self.stop_evt, 15)
            for z, room in zones.items():
                if self.stop_evt.is_set():
                    return
                if rule:
                    rs = await self.feed.history(room, rule[2])
                    fin = rs[0] if rs else None
                else:
                    _, fin = await self.feed.latest(room)
                if not fin or fin["roundId"] <= seen[z]:
                    continue
                seen[z] = fin["roundId"]
                if rule:
                    xs = [float(r["gameResult"]) for r in rs]
                    n_hi = sum(v > rule[0] for v in xs)
                    if not (xs[0] > rule[0] and n_hi >= rule[1]):
                        continue
                    why = f"{n_hi}/{len(xs)} recent rounds > {rule[0]:g}x (" + " ".join(f"{v:g}" for v in xs) + ")"
                elif fin["gameResult"] <= threshold:
                    continue
                else:
                    why = f"round {fin['roundId']} crashed {fin['gameResult']}x > {threshold}x"
                series += 1
                self.note(f"📈 [{z}] {why} → chain #{series}")
                try:
                    await self.browser.switch_zone(z)
                except Exception as e:  # noqa: BLE001
                    self.note(f"⚠️ Could not switch to {z}: {str(e).splitlines()[0]}")
                    continue
                await self.browser.prepare(amount, cashout)
                self.bet_zone = z
                self.last_count = count
                amount, cashout = await self.run_series_live(amount, cashout, count, fin["roundId"], series, once, rule)
                if self.stop_evt.is_set():
                    return
                after_mode = self.opts.get("after", "wait")
                if after_mode == "idle" and not once:
                    self.note(f"💤 [{z}] Chain done → this server goes idle (/afterchain idle).")
                    return
                if after_mode == "loop" and rule is None and hot_saved:
                    # /afterchain loop n: n consecutive lost autoall CHAINS -> back to autohot; a win resets the count
                    need = max(1, int(self.opts.get("loop_n") or 1))
                    if self.last_series == "win":
                        loop_losses = 0
                    elif self.last_series == "loss":
                        loop_losses += 1
                        if loop_losses < need:
                            self.note(f"🔂 [{z}] Autoall lost chain {loop_losses}/{need} in a row → staying on autoall.")
                    if loop_losses < need:
                        continue
                    rule, amount, count, cashout = hot_saved
                    hot_saved = None
                    self.mode = f"autohot {rule[1]}/{rule[2]}>{rule[0]:g}x, {amount} SOL x{count} [{z}] (loop)"
                    loop_losses = 0
                    await self.say(f"🔁 [{z}] Autoall lost {need} chains in a row → back to waiting for autohot "
                                   f"({rule[1]}/{rule[2]} rounds > {rule[0]:g}x).")
                    await self.browser.prepare(amount, cashout)
                    continue
                if rule and after_mode in ("autoall", "loop"):
                    # after an autohot chain this server switches to /autoall (live values or /set autoall)
                    old_amount, old_count, old_cashout = amount, count, cashout
                    try:
                        L = self.live.get("autoall")
                        if L:
                            threshold, amount, count, cashout = L["threshold"], L["amount"], L["count"], L["cashout"]
                        else:
                            nums, _ = with_defaults("autoall", [])
                            threshold = float(nums[0])
                            amount, count = parse_amount(nums[1]), int(float(nums[2]))
                            cashout = (float(nums[3]) or None) if len(nums) > 3 else None
                    except Exception as e:  # noqa: BLE001
                        self.note(f"⚠️ Could not switch to /autoall (invalid /set autoall values: {e}) - staying on autohot.")
                    else:
                        if after_mode == "loop":
                            hot_saved = (rule, old_amount, old_count, old_cashout)
                            loop_losses = 0
                        rule = None
                        zones = {z: zones[z]}
                        self.mode = f"autoall >{threshold:g}x, {amount} SOL x{count} [{z}] (from autohot)"
                        await self.say(f"🔀 [{z}] Autohot chain done → switching {z} to /autoall: when the last round "
                                       f"> {threshold:g}x, bet {amount:g} SOL (cashout {cashout or 'site default'}) "
                                       f"for up to {count} rounds.")
                        await self.browser.prepare(amount, cashout)
                for z2, r2 in zones.items():          # ignore signals that appeared while betting
                    _, f2 = await self.feed.latest(r2)
                    if f2:
                        seen[z2] = f2["roundId"]
                break

    def launch(self, coro, cmd: tuple[str, list[str]] | None = None):
        """Run a betting command. cmd=(name, args) is written to running.json so the command
        resumes automatically if the bot restarts (network loss, host reboot…)."""
        self.stop_evt = asyncio.Event()
        self.live.clear()
        self.cur_cmd = cmd[0] if cmd else None
        stopped = self.stop_x100()
        if stopped:
            self.note(f"⏹ Stopped the /x100 chain on {', '.join(stopped)} because another command started "
                      "(a bet already sent still waits for its result).")
        if cmd:
            try:
                _json.dump({"cmd": cmd[0], "args": list(cmd[1]), "since": time.time()},
                           open(RUNNING_FILE, "w", encoding="utf-8"), ensure_ascii=False)
            except OSError:
                log.exception("Could not write running.json")

        async def wrapper():
            try:
                self.pnl_start = self.stats["pnl"]
                self.base_balance = await self.wallet_balance()
                if self.tp_pct or self.sl_pct:
                    if self.base_balance:
                        await self.say("📐 " + self.tp_sl_text())
                    else:
                        await self.say("⚠️ Could not read the wallet balance → take profit / stop loss inactive for this run.")
                await coro
            except asyncio.CancelledError:
                pass
            except Exception as e:  # noqa: BLE001
                log.exception("Run failed")
                import traceback
                frames = [f for f in traceback.extract_tb(e.__traceback__)
                          if os.path.dirname(os.path.abspath(f.filename)) == os.path.dirname(os.path.abspath(__file__))]
                where = " → ".join(f"{os.path.basename(f.filename)}:{f.lineno} {f.name}" for f in frames[-3:])
                await self.say(f"💥 Error: {str(e).splitlines()[0]}\n📍 {where}\nBot stopped.")
            finally:
                self.mode = "idle"
                # finished normally / stopped / failed → do not resume
                if not getattr(self, "shutting_down", False):
                    try:
                        os.remove(RUNNING_FILE)
                    except OSError:
                        pass

        self.task = asyncio.create_task(wrapper())


# ---------- Telegram handlers ----------
# "Technical" messages hidden by /quiet on. Still sent: WIN/LOSS, chain start/end, errors ⚠️💥, TP/SL,
# withdrawals, alerts 🔔 and command replies.
NOISE_PREFIXES = ("🔎", "🌐", "📍", "🎁", "🔁", "➕", "📝", "📐", "▶️ Balance OK", "💤")
NOISE_PARTS = ("Bet sent for round", "Waiting for the betting window", "- skipped because", "bet transaction not confirmed")


def is_noise(text: str) -> bool:
    t = text.lstrip()
    return t.startswith(NOISE_PREFIXES) or any(p in t for p in NOISE_PARTS)


def only_owner(fn):
    async def inner(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        if update.effective_user is None or update.effective_user.id != ALLOWED:
            return
        await fn(update, ctx)
    return inner


ALL_WORDS = {"all", "both"}


def is_all(zone: str | None) -> bool:
    """'all' / 'both' = run in parallel on every server."""
    return bool(zone) and zone.lower().replace(" ", "") in ALL_WORDS


def to_lamports(v) -> int:
    """The API returns amounts as int, float or string ('1057350000.0000001') -> integer lamports."""
    try:
        return int(round(float(str(v).strip() or 0)))
    except (TypeError, ValueError):
        return 0


def split_args(args: list[str]) -> tuple[list[str], str | None]:
    """Split numeric args from a server name. Accepts a decimal comma: 0,02 = 0.02."""
    nums, zone = [], None
    for a in args:
        a2 = a.replace(",", ".").rstrip("xX")
        try:
            float(a2)
            nums.append(a2)
        except ValueError:
            zone = a
    return nums, zone


# ---------- per-command defaults (stored in config.json) ----------
import json as _json
DEFAULT_ARGS = {   # parameter name, default value (cashout 0 = site default)
    "bet":     {"params": [["SOL", 0.01], ["rounds", 5], ["cashout", 2]], "server": ""},
    "autoall": {"params": [["threshold", 10], ["SOL", 0.01], ["rounds", 5], ["cashout", 2]]},
    "x100":    {"params": [["threshold", 100], ["SOL", 0.01], ["rounds", 5], ["cashout", 2]], "server": ""},
    "autohot": {"params": [["x", 10], ["hits", 2], ["window", 5], ["SOL", 0.01], ["rounds", 5], ["cashout", 11]],
                "server": ""},
    "history": {"params": [["rounds", 20]]},
}


def load_defaults() -> dict:
    d = _json.loads(_json.dumps(DEFAULT_ARGS))
    try:
        saved = CONFIG.get("defaults") or {}
        for cmd, v in saved.items():
            if cmd in d:
                vals = v.get("values", [])
                for i, val in enumerate(vals[:len(d[cmd]["params"])]):
                    d[cmd]["params"][i][1] = val
                if "server" in d[cmd] and "server" in v:
                    d[cmd]["server"] = v["server"]
    except FileNotFoundError:
        pass
    except Exception:  # noqa: BLE001
        log.exception("Invalid saved defaults, using built-in values")
    return d


def save_defaults(d: dict):
    CONFIG["defaults"] = {c: {"values": [p[1] for p in v["params"]],
                              **({"server": v["server"]} if "server" in v else {})} for c, v in d.items()}
    _write_config()


def _write_config():
    try:
        tmp = CONFIG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            _json.dump(CONFIG, f, ensure_ascii=False, indent=2)
        os.replace(tmp, CONFIG_FILE)
    except OSError:
        log.exception("Could not write config.json")


def save_config(r=None):
    """Save every setting (command defaults, /alert, options, TP/SL) to config.json."""
    if r is not None:
        CONFIG["alert"] = dict(r.alert)
        CONFIG["opts"] = dict(r.opts)
        CONFIG["tpsl"] = dict(r._lim)
    CONFIG["defaults"] = {c: {"values": [p[1] for p in v["params"]],
                              **({"server": v["server"]} if "server" in v else {})} for c, v in DEFAULTS.items()}
    _write_config()


DEFAULTS = load_defaults()
RUNNING_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "running.json")


def with_defaults(cmd: str, args: list[str]) -> tuple[list[str], str | None]:
    """Typed numbers replace defaults in order; missing ones come from the defaults."""
    nums, zone = split_args(args)
    d = DEFAULTS[cmd]
    merged = nums + [str(p[1]) for p in d["params"][len(nums):]]
    return merged, zone or d.get("server") or None


def describe_defaults(cmd: str) -> str:
    d = DEFAULTS[cmd]
    parts = []
    for name, val in d["params"]:
        parts.append(f"{name}={'site default' if name == 'cashout' and not float(val) else f'{val:g}' if isinstance(val, (int, float)) else val}")
    if "server" in d:
        parts.append(f"server={d['server'] or 'current'}")
    return " ".join(parts)


def parse_amount(s: str) -> float:
    v = float(s)
    if not 0 < v <= MAX_BET:
        raise ValueError(f"SOL amount must be in (0, {MAX_BET}] (MAX_BET_SOL in .env)")
    return v


@only_owner
async def cmd_help(update: Update, ctx):
    await update.message.reply_text(__doc__)


@only_owner
async def cmd_bet(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if r.busy:
        return await update.message.reply_text("The bot is running, /stop first.")
    nums, zone = with_defaults("bet", ctx.args)
    try:
        amount, count = parse_amount(nums[0]), int(float(nums[1]))
        cashout = float(nums[2]) if len(nums) > 2 else None
    except Exception as e:  # noqa: BLE001
        return await update.message.reply_text(
            f"Usage: /bet <SOL> <rounds> [cashout] [server]\nExample: /bet 0.02 5 11 Baby\n{e}")
    r.launch(r.manual(amount, count, cashout or None, zone), ("bet", ctx.args))


@only_owner
async def cmd_autoall(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if r.busy and not (r.auto_running and ctx.args):
        return await update.message.reply_text("The bot is running, /stop first.")
    nums, zone = with_defaults("autoall", ctx.args)
    try:
        threshold = float(nums[0])
        amount, count = parse_amount(nums[1]), int(float(nums[2]))
        cashout = float(nums[3]) if len(nums) > 3 else None
    except Exception as e:  # noqa: BLE001
        return await update.message.reply_text(f"Usage: /autoall <threshold> <SOL> <rounds> [cashout] [server]\n{e}")
    if r.busy:   # autoall/autohot running -> live update, no restart
        return await update.message.reply_text(
            r.set_live_autoall(threshold, amount, count, cashout or None)
            + ("\n(Server name ignored - to change servers, /stop and start again.)" if zone else ""))
    r.launch(r.auto_all(threshold, amount, count, cashout or None, only_zone=zone), ("autoall", ctx.args))


@only_owner
async def cmd_x100(update: Update, ctx):
    """/x100 on [threshold SOL rounds cashout server] | /x100 off | /x100"""
    r: Runner = ctx.application.bot_data["runner"]
    args = list(ctx.args)
    if args and args[0].lower() in ("on", "off"):
        r.opts["x100_on"] = args[0].lower() == "on"
        if args[1:]:
            r.opts["x100_args"] = args[1:]
    elif args:   # bare parameters = enable with them
        r.opts["x100_on"], r.opts["x100_args"] = True, args
    try:
        x, amount, count, cashout, zone = r.x100_cfg()
    except Exception as e:  # noqa: BLE001
        r.opts["x100_on"] = False
        return await update.message.reply_text(
            "Usage: /x100 on [threshold] [SOL] [rounds] [cashout] [server] | /x100 off\n"
            f"Example: /x100 on 100 0.02 5 11\n{e}")
    save_config(r)
    r.start_alerts()
    if not r.opts.get("x100_on"):
        return await update.message.reply_text("💯 /x100: OFF. Enable: /x100 on")
    warn = []
    if r.busy:
        warn.append("another command is running")
    if r.alert.get("autostart"):
        warn.append("/alert auto is ON (disable: /alert auto off)")
    await update.message.reply_text(
        f"💯 /x100: ON (background) — when a round crashes > {x:g}x on "
        f"{zone or 'Crashley or Baby'} → bet {amount:g} SOL (cashout {cashout or 'site default'}) "
        f"for up to {count} rounds on that server; stops on a win or when rounds run out.\n"
        "Only bets while the bot is idle AND /alert auto is off."
        + (f"\n⏸ Not betting right now because: {', '.join(warn)}." if warn else "\n✅ Ready and waiting."))

@only_owner
async def cmd_tpsl(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if ctx.args:
        try:
            r.tp_pct = float(ctx.args[0])
            r.sl_pct = float(ctx.args[1]) if len(ctx.args) > 1 else r.sl_pct
            save_config(r)
        except ValueError:
            return await update.message.reply_text("Usage: /tpsl <take_profit_%> <stop_loss_%>  (0 = off), e.g. /tpsl 300 35")
    await update.message.reply_text(
        f"Take profit: {r.tp_pct:g}% | Stop loss: {r.sl_pct:g}% (0 = off)\n"
        + (r.tp_sl_text() if r.busy else "Saved (kept across restarts). Measured against the wallet balance when a command starts."))


def _fmt_history(name: str, rounds: list[dict]) -> str:
    xs = [float(r["gameResult"]) for r in rounds]
    if not xs:
        return f"<b>{name}</b>: no data yet"
    def tag(x):
        return "🔴" if x < 2 else "🟢" if x < 10 else "🟡"
    rows = []
    for i in range(0, len(xs), 5):
        rows.append("  ".join(f"{tag(x)}{x:>6.2f}x" for x in xs[i:i + 5]))
    since10 = next((i for i, x in enumerate(xs) if x >= 10), None)
    return (
        f"<b>{name}</b>  (rounds {rounds[-1]['roundId']} → {rounds[0]['roundId']}, newest first)\n"
        "<pre>" + "\n".join(rows) + "</pre>\n"
        f"≥2x: {sum(x >= 2 for x in xs)}/{len(xs)} | ≥10x: {sum(x >= 10 for x in xs)}/{len(xs)} | "
        f"max {max(xs):.2f}x | median {sorted(xs)[len(xs) // 2]:.2f}x\n"
        f"Last ≥10x: {str(since10) + ' rounds ago' if since10 is not None else 'none in ' + str(len(xs)) + ' rounds'}"
    )


@only_owner
async def cmd_history(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    try:
        n = max(1, min(int(float(with_defaults("history", ctx.args)[0][0])), 50))
    except ValueError:
        n = 20
    await update.message.reply_text(f"Fetching the last {n} rounds of each server…")
    names = await r.room_names()
    rooms = list(names)
    parts = []
    for room in rooms:
        parts.append(_fmt_history(names.get(room, f"Room {room}"), await r.feed.history(room, n)))
    await update.message.reply_text(
        "\n\n".join(parts) + "\n\n🔴 &lt;2x  🟢 2–10x  🟡 ≥10x", parse_mode="HTML")


GAP_LEVELS = [100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]


@only_owner
async def cmd_gaps(update: Update, ctx):
    """/gaps            -> for ≥100x, ≥200x … ≥1000x: how many rounds since the last hit
       /gaps 100 [count] [scan_rounds] -> gaps between consecutive ≥100x hits (default 10)"""
    r: Runner = ctx.application.bot_data["runner"]
    nums, _ = split_args(ctx.args)
    try:
        level = float(nums[0]) if nums else None
        times = max(1, min(int(float(nums[1])), 50)) if len(nums) > 1 else 10
        limit = max(100, min(int(float(nums[2])), 10000)) if len(nums) > 2 else 5000
        if level is not None and level <= 1:
            raise ValueError
    except ValueError:
        return await update.message.reply_text(
            "Usage: /gaps  |  /gaps <multiplier> [count=10] [scan_rounds=5000]\nExample: /gaps 100  or  /gaps 200 15")
    await update.message.reply_text(
        f"🔍 Scanning up to {limit} rounds per server"
        + (f" for {times} gaps ≥{level:g}x" if level else "") + " (may take 1–3 minutes)…")
    names = await r.room_names()
    parts = []
    for room in names:
        if level:
            stop = lambda rs: sum(float(x["gameResult"]) >= level for x in rs) > times   # noqa: E731
        else:
            stop = lambda rs: any(float(x["gameResult"]) >= GAP_LEVELS[-1] for x in rs)  # noqa: E731
        rs, note = await r.feed.scan(room, limit, stop_when=stop)
        head = f"<b>{names[room]}</b> (scanned {len(rs)} rounds{', ' + note if note else ''})"
        if level:
            idx = [i for i, x in enumerate(rs) if float(x["gameResult"]) >= level]
            if not idx:
                parts.append(f"{head}\nNo round ≥{level:g}x in the last {len(rs)} rounds.")
                continue
            gaps = [idx[k + 1] - idx[k] for k in range(len(idx) - 1)][:times]
            line = f"Gaps[≥{level:g}x]: <b>{idx[0]}</b>" + (", " + ", ".join(map(str, gaps)) if gaps else "")
            if len(gaps) < times:
                line += f"  (only {len(idx)} hits in {len(rs)} rounds)"
            parts.append(f"{head}\n{line}")
        else:
            lines = [head]
            for lv in GAP_LEVELS:
                hit = next(((i, x) for i, x in enumerate(rs) if float(x["gameResult"]) >= lv), None)
                if hit:
                    i, x = hit
                    lines.append(f"• ≥{lv}x: <b>{i}</b> rounds ago — round {x['roundId']}, {float(x['gameResult']):g}x")
                else:
                    lines.append(f"• ≥{lv}x: none in {len(rs)} rounds")
            parts.append("\n".join(lines))
    await update.message.reply_text(
        "\n\n".join(parts) + "\n\nFirst number (bold) = rounds since the last hit (0 = the round that just ended)"
        + ("; the rest = gaps between consecutive hits, newest → oldest." if level else "."),
        parse_mode="HTML")


@only_owner
async def cmd_alert(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    a = r.alert
    args = ctx.args
    try:
        if args and args[0].lower() == "auto":
            if len(args) < 2 or args[1].lower() not in ("on", "off"):
                raise ValueError
            a["autostart"] = args[1].lower() == "on"
            if a["autostart"]:
                a["on"] = True
        elif args and args[0].lower() in ("on", "off"):
            a["on"] = args[0].lower() == "on"
        elif args:
            a["x"] = float(args[0])
            if len(args) > 1:
                a["hits"] = int(args[1])
            if len(args) > 2:
                a["window"] = int(args[2])
            a["on"] = True
    except ValueError:
        return await update.message.reply_text("Usage: /alert <multiplier> <hits> <window> | /alert on | /alert off\n"
                                               "/alert auto on | /alert auto off  (auto-start /autoall on an alert)\n"
                                               "Example: /alert 10 2 5")
    r.save_alert()
    r.start_alerts()
    nums, _ = with_defaults("autoall", [])
    auto = (f"🤖 Auto-start /autoall on alert: ON — uses /autoall defaults {' '.join(map(str, nums))} "
            f"(change with /set autoall …). Only while idle; turns itself off on TP/SL."
            if a.get("autostart") else "🤖 Auto-start /autoall on alert: OFF (enable: /alert auto on)")
    await update.message.reply_text(
        f"🔔 Alerts: {'ON' if a['on'] else 'OFF'} — when {a['hits']} of the last {a['window']} rounds "
        f"crash > {a['x']:g}x (all servers).\n{auto}")


@only_owner
async def cmd_autohot(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if r.busy and not (r.cur_cmd == "autohot" and ctx.args):
        return await update.message.reply_text("The bot is running, /stop first.")
    nums, zone = with_defaults("autohot", ctx.args)
    try:
        x, hits, window = float(nums[0]), int(float(nums[1])), int(float(nums[2]))
        amount, count = parse_amount(nums[3]), int(float(nums[4]))
        cashout = float(nums[5]) if len(nums) > 5 else None
        if not 1 <= hits <= window <= 50:
            raise ValueError("need 1 ≤ hits ≤ window ≤ 50")
    except Exception as e:  # noqa: BLE001
        return await update.message.reply_text(
            "Usage: /autohot <multiplier> <hits> <window> <SOL> <rounds> [cashout] [server]\n"
            "Example: /autohot 10 2 5 0.02 5 11  → when 2 of the last 5 rounds > 10x, bet 0.02 SOL for up to 5 rounds, cashout 11x\n"
            f"{e}")
    if r.busy:   # autohot running -> live update
        return await update.message.reply_text(r.set_live_autohot((x, hits, window), amount, count, cashout or None))
    r.launch(r.auto_all(x, amount, count, cashout or None, rule=(x, hits, window), only_zone=zone), ("autohot", ctx.args))


SET_HELP = (
    "Change defaults: /set <command> <values in order> [server]\n"
    "Examples:\n"
    "  /set bet 0.02 5 11 Baby   → /bet defaults to 0.02 SOL × 5 bets, cashout 11x, server Baby\n"
    "  /set autohot 10 2 5 0.03  → changes the first 4 values, keeps the rest\n"
    "  /set bet -                → clear the default server (use the current one)\n"
    "  cashout = 0 → use the cashout already set on the site"
)


@only_owner
async def cmd_set(update: Update, ctx):
    args = ctx.args
    if not args or args[0].lower().lstrip("/") not in DEFAULTS:
        lines = [f"/{c}: {describe_defaults(c)}" for c in DEFAULTS]
        return await update.message.reply_text("⚙️ Current defaults:\n" + "\n".join(lines) + "\n\n" + SET_HELP)
    cmd = args[0].lower().lstrip("/")
    d = DEFAULTS[cmd]
    clear_server = any(a in ("-", "none") for a in args[1:])
    nums, zone = split_args([a for a in args[1:] if a not in ("-", "none")])
    try:
        if len(nums) > len(d["params"]):
            raise ValueError(f"/{cmd} takes only {len(d['params'])} values: " + ", ".join(p[0] for p in d["params"]))
        new = [float(x) for x in nums]
        for (name, _), val in zip(d["params"], new):
            if name == "SOL":
                parse_amount(str(val))           # enforce MAX_BET_SOL
            if name in ("rounds", "hits", "window") and (val < 1 or val != int(val)):
                raise ValueError(f"{name} must be an integer ≥ 1")
    except Exception as e:  # noqa: BLE001
        return await update.message.reply_text(f"❌ {e}\n\n{SET_HELP}")
    for p, val in zip(d["params"], new):
        p[1] = int(val) if val == int(val) and p[0] != "SOL" else val
    if "server" in d:
        if clear_server:
            d["server"] = ""
        elif zone:
            d["server"] = zone
    save_defaults(DEFAULTS)
    await register_menu(ctx.application)
    extra = ""
    r: Runner = ctx.application.bot_data["runner"]
    if cmd == "autoall" and r.auto_running:
        v = [p[1] for p in d["params"]]
        try:
            extra = "\n\n" + r.set_live_autoall(float(v[0]), parse_amount(str(v[1])), int(v[2]),
                                                 (float(v[3]) or None) if len(v) > 3 else None)
        except Exception as e:  # noqa: BLE001
            extra = f"\n⚠️ Could not update the running command: {e}"
    if cmd == "autohot" and r.busy and r.cur_cmd == "autohot":
        v = [p[1] for p in d["params"]]
        try:
            extra = "\n\n" + r.set_live_autohot((float(v[0]), int(v[1]), int(v[2])), parse_amount(str(v[3])),
                                                 int(v[4]), (float(v[5]) or None) if len(v) > 5 else None)
        except Exception as e:  # noqa: BLE001
            extra = f"\n⚠️ Could not update the running command: {e}"
    await update.message.reply_text(f"✅ /{cmd} defaults: {describe_defaults(cmd)}\nSend /{cmd} (no arguments) to run it."
                                    + extra)


FEE_LAMPORTS = 10_000   # reserved for the withdrawal fee


@only_owner
async def cmd_withdraw(update: Update, ctx):
    """/withdraw <SOL> | /withdraw all — send to WITHDRAW_TO from .env (needs /confirm)."""
    r: Runner = ctx.application.bot_data["runner"]
    w = r.sender
    if not w:
        return await update.message.reply_text(
            "No destination wallet. Add WITHDRAW_TO=<address> to .env and restart the bot.")
    bal = await w.balance()
    can = max(0, bal - w.reserve - FEE_LAMPORTS)
    dest = f"{str(w.dest)[:6]}…{str(w.dest)[-4:]}"
    if not ctx.args:
        return await update.message.reply_text(
            f"Betting wallet balance: {bal / LAMPORTS:.6f} SOL\nMax withdrawable: {can / LAMPORTS:.6f} SOL "
            f"(keeping {w.reserve / LAMPORTS:g} SOL + fee)\nDestination: {dest}\n\n"
            "Usage: /withdraw 0.5  or  /withdraw all")
    arg = ctx.args[0].lower().replace(",", ".")
    try:
        lam = can if arg in ("all", "max") else int(round(float(arg) * LAMPORTS))
    except ValueError:
        return await update.message.reply_text("Invalid SOL amount. Example: /withdraw 0.5 or /withdraw all")
    if lam <= 0:
        return await update.message.reply_text(f"Not enough to withdraw: balance {bal / LAMPORTS:.6f} SOL, "
                                               f"must keep {w.reserve / LAMPORTS:g} SOL + fee.")
    if lam > can:
        return await update.message.reply_text(
            f"❌ Above the withdrawable amount: max {can / LAMPORTS:.6f} SOL (balance {bal / LAMPORTS:.6f} SOL, "
            f"keeping {w.reserve / LAMPORTS:g} SOL + fee). Use /withdraw all for the maximum.")
    r.pending_withdraw = (lam, time.time() + 60)
    warn = "\n⚠️ The bot is betting - a lower balance may pause it until topped up." if r.busy else ""
    await update.message.reply_text(
        f"💸 Withdraw {lam / LAMPORTS:.6f} SOL → {dest}\nBalance afterwards ≈ {(bal - lam - FEE_LAMPORTS) / LAMPORTS:.6f} SOL"
        f"{warn}\n\nSend /confirm within 60 seconds to proceed (otherwise cancelled).")


@only_owner
async def cmd_confirm(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    p, r.pending_withdraw = r.pending_withdraw, None
    if not p or time.time() > p[1]:
        return await update.message.reply_text("No pending withdrawal (or more than 60 seconds passed). Send /withdraw again.")
    lam, w = p[0], r.sender
    bal = await w.balance()
    if lam > bal - w.reserve - FEE_LAMPORTS:     # balance changed while waiting for confirmation
        return await update.message.reply_text(f"❌ The balance changed ({bal / LAMPORTS:.6f} SOL), not enough to withdraw "
                                               f"{lam / LAMPORTS:.6f} SOL. Send /withdraw again.")
    await update.message.reply_text("⏳ Sending the withdrawal…")
    try:
        sig = await w._send(lam)
    except Exception as e:  # noqa: BLE001
        return await update.message.reply_text(f"❌ Withdrawal failed: {str(e).splitlines()[0]}")
    await update.message.reply_text(f"✅ Withdrew {lam / LAMPORTS:.6f} SOL → {str(w.dest)[:6]}…{str(w.dest)[-4:]}\n"
                                    f"https://solscan.io/tx/{sig}")


WIN_TEXT = {"reset": "restart the full number of rounds", "shrink": "shrink the rounds (n → n-1 → …, stop at 0)",
            "stop": "stop the chain"}
AFTER_TEXT = {"wait": "wait for the next signal",
              "loop": "loop: autohot → autoall; n lost autoall chains in a row → back to autohot (/afterchain loop n)",
              "autoall": "autohot → switch that server to /autoall (/set autoall values)",
              "idle": "that server goes idle"}


def after_text(r) -> str:
    v = r.opts.get("after", "wait")
    if v == "loop":
        n = int(r.opts.get("loop_n") or 1)
        return (f"loop: autohot → autoall; autoall keeps going after wins, {n} lost chain(s) in a row "
                "→ back to waiting for autohot")
    return AFTER_TEXT[v]


def win_rule(r) -> str:
    if r.opts.get("replay") is False:
        extra = int(r.opts.get("replay_extra") or 0)
        return f"stop{f' {extra}' if extra else ''}"
    return "shrink" if r.opts.get("shrink") else "reset"


def win_rule_text(r) -> str:
    w = win_rule(r)
    if w.startswith("stop"):
        extra = int(r.opts.get("replay_extra") or 0)
        return "stop the chain" + (f" after {extra} extra round(s)" if extra else " immediately")
    return WIN_TEXT[w]


@only_owner
async def cmd_onwin(update: Update, ctx):
    """/onwin reset | shrink | stop [n]"""
    r: Runner = ctx.application.bot_data["runner"]
    args = [a.lower() for a in ctx.args]
    if args:
        try:
            if args[0] == "reset":
                r.opts.update(replay=True, shrink=False)
            elif args[0] == "shrink":
                r.opts.update(replay=True, shrink=True)
            elif args[0] == "stop":
                n = max(0, min(int(float(args[1])), 100)) if len(args) > 1 else 0
                r.opts.update(replay=False, replay_extra=n)
            else:
                raise ValueError
        except ValueError:
            return await update.message.reply_text(
                "Usage: /onwin reset | /onwin shrink | /onwin stop [extra_rounds]\n"
                "• reset: win → restart n rounds\n• shrink: win → n-1, n-2 … stop at 0\n"
                "• stop: win → stop the chain | stop 2: play 2 more rounds, then stop")
        save_config(r)
    await update.message.reply_text(
        f"🏆 On a win inside a chain: {win_rule_text(r)}  (/onwin {win_rule(r)})\n"
        "Applies to /autoall, /autohot and /alert auto. Change: /onwin reset | shrink | stop [n]")


@only_owner
async def cmd_afterchain(update: Update, ctx):
    """/afterchain wait | autoall | loop [n] | idle"""
    r: Runner = ctx.application.bot_data["runner"]
    if ctx.args:
        v = ctx.args[0].lower()
        if v == "loop":
            try:
                r.opts["loop_n"] = max(1, min(int(float(ctx.args[1])), 50)) if len(ctx.args) > 1 else 1
            except ValueError:
                return await update.message.reply_text("Usage: /afterchain loop [n]  (n = lost autoall chains in a row "
                                                       "before returning to autohot, e.g. /afterchain loop 2)")
        if v not in AFTER_TEXT:
            return await update.message.reply_text(
                "Usage: /afterchain wait | autoall | loop | idle\n" + "\n".join(f"• {k}: {t}" for k, t in AFTER_TEXT.items()))
        r.opts["after"] = v
        save_config(r)
    v = r.opts.get("after", "wait")
    await update.message.reply_text(f"⏭ After each chain: {after_text(r)}  (/afterchain {v}"
                                    f"{' ' + str(r.opts.get('loop_n') or 1) if v == 'loop' else ''})\n"
                                    "Takes effect immediately, including running commands.")


@only_owner
async def cmd_quiet(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if ctx.args and ctx.args[0].lower() in ("on", "off"):
        r.opts["quiet"] = ctx.args[0].lower() == "on"
        save_config(r)
    await update.message.reply_text(
        "🔇 Quiet mode: ON — only wins/losses, chain start/end (with summary), errors, TP/SL, withdrawals and "
        "🔔 alerts. Disable: /quiet off" if r.opts.get("quiet") else
        "🔊 Quiet mode: OFF — every step is reported. Enable: /quiet on")


@only_owner
async def cmd_settings(update: Update, ctx):
    """Every active setting on one screen."""
    r: Runner = ctx.application.bot_data["runner"]
    a = r.alert
    try:
        x, amount, count, cashout, zone = r.x100_cfg()
        x100 = (f"{'ON' if r.opts.get('x100_on') else 'OFF'} — > {x:g}x → {amount:g} SOL × {count}"
                f"{f', cashout {cashout:g}' if cashout else ''}{f' [{zone}]' if zone else ''}")
    except Exception:  # noqa: BLE001
        x100 = "invalid values - see /x100"
    rpc = os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com").split("//")[-1].split("/")[0]
    w = r.withdrawer
    lines = [
        "⚙️ <b>SETTINGS</b>",
        f"Wallet: <code>{WALLET[:6]}…{WALLET[-4:]}</code> | RPC: {rpc} | max bet {MAX_BET:g} SOL",
        "",
        "<b>Defaults (/set)</b>",
        *[f"• /{c}: {describe_defaults(c)}" for c in ("bet", "autoall", "autohot", "x100")],
        "",
        "<b>Chain rules</b>",
        f"• On win: {win_rule_text(r)} (/onwin {win_rule(r)})",
        f"• After chain: {after_text(r)} (/afterchain {r.opts.get('after', 'wait')})",
        f"• TP/SL: {r.tp_pct:g}% / {r.sl_pct:g}% (0 = off)",
        "",
        "<b>Background</b>",
        f"• /alert: {'ON' if a['on'] else 'OFF'} — {a['hits']}/{a['window']} rounds > {a['x']:g}x"
        f" | auto-start autoall: {'ON' if a.get('autostart') else 'OFF'}",
        f"• /x100: {x100}",
        "",
        "<b>Other</b>",
        f"• Quiet mode: {'ON' if r.opts.get('quiet') else 'OFF'} (/quiet)",
        f"• Auto-claim: {'ON' if AUTO_CLAIM else 'OFF'} | auto-withdraw: "
        + (f"{w.percent:g}% of profit, {w.delay_s:g}s after claim, keeps {w.reserve / LAMPORTS:g} SOL"
           if w else "OFF") + " (set in .env)",
    ]
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


@only_owner
async def cmd_stop(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if ctx.args and not is_all(" ".join(ctx.args)):
        return await update.message.reply_text(await r.stop_lane(" ".join(ctx.args)))
    try:
        os.remove(RUNNING_FILE)
    except OSError:
        pass
    r.stop_all()
    r.stop_x100()
    if r.task:
        r.task.cancel()
    await update.message.reply_text("⏹ Stopped."
                                    + ("\n🤖 Alert auto-start is still ON - disable: /alert auto off"
                                       if r.alert.get("autostart") else ""))


@only_owner
async def cmd_status(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    s = r.stats
    st = await r.browser.state()
    room = r.feed.zone_rooms.get(st["zone"])
    bal = await r.wallet_balance()
    await update.message.reply_text(
        f"Mode: {r.mode}" + (f" | /x100 betting: {', '.join(r.x100_running())}" if r.x100_running() else "")
        + "\n"
        f"Server: {st['zone']} (API room {room or 'not probed'})\n"
        f"Current round: {st['round']} | last: {st['last']}x | accepting bets: {'yes' if st['joinEnabled'] else 'no'}\n"
        f"Wallet balance: {f'{bal:.4f} SOL' if bal is not None else 'unavailable'}\n"
        f"Bets: {s['bets']} ({s['wins']} won, {s['losses']} lost)\nP/L: {s['pnl']:+.4f} SOL\n"
        + (r.tp_sl_text() if r.busy and r.base_balance else f"Take profit {r.tp_pct:g}% | Stop loss {r.sl_pct:g}%")
        + (f"\nAuto-withdraw: {r.withdrawer.percent:g}% ({r.withdrawer.base}) | withdrawn "
           f"{r.withdrawer.total_sent / LAMPORTS:.6f} SOL | awaiting claim {r.withdrawer.unclaimed / LAMPORTS:.6f} SOL | "
           f"claimed, pending {r.withdrawer.pending / LAMPORTS:.6f} SOL"
           if r.withdrawer else "\nAuto-withdraw: off")
    )


@only_owner
async def cmd_claim(update: Update, ctx):
    r: Runner = ctx.application.bot_data["runner"]
    if not await r.try_claim():
        await update.message.reply_text("Nothing to claim right now.")


MENU = [
    ("bet", "Manual bets: <SOL> <rounds> [cashout] [server]"),
    ("autoall", "Bet after a round > threshold: <threshold> <SOL> <rounds> [cashout] [server]"),
    ("autohot", "Bet when rounds run hot: <x> <hits> <window> <SOL> <rounds> [cashout] [server]"),
    ("x100", "Background: bet after a round > 100x | on [threshold SOL rounds cashout] | off"),
    ("stop", "Stop | /stop baby = stop only Baby"),
    ("onwin", "On a win: reset | shrink | stop [n]"),
    ("afterchain", "After a chain: wait | autoall | loop [n] | idle"),
    ("status", "Status, balance, P/L"),
    ("settings", "Show all settings"),
    ("history", "Recent rounds [rounds]"),
    ("gaps", "Gaps between big rounds: /gaps | /gaps 100 [count]"),
    ("alert", "High-round alerts: <x> <hits> <window> | on | off | auto on|off"),
    ("tpsl", "Take profit / stop loss: <profit_%> <loss_%>"),
    ("quiet", "Fewer messages: on | off"),
    ("claim", "Claim winnings"),
    ("withdraw", "Withdraw to WITHDRAW_TO: <SOL> or all (needs /confirm)"),
    ("help", "Help"),
]


async def register_menu(app: Application):
    """Register the command menu; descriptions show the current defaults."""
    items = []
    for c, d in MENU:
        desc = f"{d.split(':')[0]} — default {describe_defaults(c)}" if c in DEFAULTS else d
        items.append(BotCommand(c, desc[:256]))
    items.insert(len(items) - 1, BotCommand("set", "Show / change command defaults"))
    try:
        await app.bot.set_my_commands(items)
    except Exception:  # noqa: BLE001
        log.exception("Could not register the command menu")


class _FakeMessage:
    def __init__(self, runner):
        self.runner = runner

    async def reply_text(self, text, **_k):
        await self.runner.say(text)


class _FakeUpdate:
    def __init__(self, runner):
        self.message = _FakeMessage(runner)
        self.effective_user = type("U", (), {"id": ALLOWED})()


async def resume_after_restart(app: Application, runner):
    """If the bot restarted while a betting command was running, announce and resume it."""
    try:
        info = _json.load(open(RUNNING_FILE, encoding="utf-8"))
    except (OSError, ValueError):
        return
    text = f"/{info['cmd']} {' '.join(info.get('args', []))}".strip()
    await runner.say(f"⚠️ The bot restarted while running: {text}\n"
                     f"Resuming in 20 seconds — send /stop to cancel.")
    await asyncio.sleep(20)
    if runner.busy or not os.path.exists(RUNNING_FILE):
        return
    handler = {"bet": cmd_bet, "autoall": cmd_autoall, "autohot": cmd_autohot, "x100": cmd_x100}.get(info["cmd"])
    if handler:
        runner.skip_zones = list(info.get("skip", []))
        ctx = type("C", (), {"args": info.get("args", []), "application": app})()
        await handler(_FakeUpdate(runner), ctx)


async def on_start(app: Application):
    await register_menu(app)
    runner = Runner(app)
    app.bot_data["runner"] = runner
    try:
        await runner.browser.start()
    except Exception as e:  # noqa: BLE001
        await runner.say(f"🔴 {e}")
        raise
    runner.start_alerts()
    runner.resume_task = asyncio.create_task(resume_after_restart(app, runner))
    await runner.say(f"🟢 Bot ready. Wallet {runner.browser.pub[:6]}…, "
                     f"default server {runner.browser.zone}. Send /help for commands.")


async def on_stop(app: Application):
    r: Runner = app.bot_data.get("runner")
    if r:
        r.shutting_down = True
    if r:
        await r.feed.close()
        if r.withdrawer:
            await r.withdrawer.close()
        await r.browser.stop()


_last_conflict = [0.0]


async def on_error(update, ctx: ContextTypes.DEFAULT_TYPE):
    if type(ctx.error).__name__ == "Conflict":     # two bots polling with the same token
        if time.time() - _last_conflict[0] > 600:
            _last_conflict[0] = time.time()
            try:
                await ctx.bot.send_message(
                    ALLOWED, "🚨 A SECOND bot instance is running with the same Telegram token.\n"
                             "Both would bet the same rounds, overwrite each other's cashout and get bets rejected.\n"
                             "Stop the extra instance so only one process uses this token.")
            except Exception:  # noqa: BLE001
                pass
        return
    log.error("Command handler error", exc_info=ctx.error)
    try:
        await ctx.bot.send_message(ALLOWED, f"💥 Command error: {type(ctx.error).__name__}: {str(ctx.error).splitlines()[0] if str(ctx.error) else ''}")
    except Exception:  # noqa: BLE001
        pass


def main():
    app = (Application.builder().token(TOKEN)
           .connect_timeout(30).read_timeout(30).write_timeout(30).pool_timeout(30)
           .get_updates_connect_timeout(30).get_updates_read_timeout(60)
           .post_init(on_start).post_shutdown(on_stop).build())
    handlers = [("help", cmd_help), ("start", cmd_help), ("bet", cmd_bet), ("autoall", cmd_autoall),
                ("autohot", cmd_autohot), ("x100", cmd_x100), ("stop", cmd_stop), ("status", cmd_status),
                ("settings", cmd_settings), ("onwin", cmd_onwin), ("afterchain", cmd_afterchain),
                ("quiet", cmd_quiet), ("claim", cmd_claim), ("tpsl", cmd_tpsl), ("set", cmd_set),
                ("history", cmd_history), ("gaps", cmd_gaps), ("alert", cmd_alert),
                ("withdraw", cmd_withdraw), ("confirm", cmd_confirm)]
    for name, fn in handlers:
        app.add_handler(CommandHandler(name, fn))
    commands = dict(handlers)

    async def fallback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        """Commands typed with an extra '/' (//autoall ...) or unknown commands."""
        if update.effective_user is None or update.effective_user.id != ALLOWED or not update.message:
            return
        text = (update.message.text or "").strip()
        m = re.match(r"^/+([A-Za-z]+)(?:@\w+)?\s*(.*)$", text)
        if m and m.group(1).lower() in commands:
            ctx.args = m.group(2).split()
            await update.message.reply_text(f"(Interpreted as /{m.group(1).lower()})")
            return await commands[m.group(1).lower()](update, ctx)
        await update.message.reply_text("Unknown command. Send /help for the command list "
                                        "(commands start with ONE /).")

    app.add_handler(MessageHandler(filters.TEXT, fallback))
    app.add_error_handler(on_error)
    # bootstrap_retries=-1: keep retrying if the network is down at startup
    app.run_polling(bootstrap_retries=-1, timeout=30)


if __name__ == "__main__":
    main()
