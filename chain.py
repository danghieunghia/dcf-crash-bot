"""On-chain player: places bets directly on Solana, no browser or wallet extension needed.

Interface used by bot.py: state, prepare, wait_betting_open, join, approve_done, claim,
confirmed_cashout, list_zones, switch_zone.
"""
import asyncio
import base64
import email.utils
import json
import os
import time
from datetime import datetime

import httpx

import dealer
from solana_lite import Keypair, sign_tx

AUTH_API = "https://api.degencoinflip.com/v2"
LAMPORTS = 1_000_000_000
# Betting window: about 24.5 seconds after a round is created (measured on live data).
BET_OPEN_AFTER = float(os.getenv("BET_OPEN_AFTER_SEC", "1.5"))
BET_CLOSE_AFTER = float(os.getenv("BET_CLOSE_AFTER_SEC", "19"))


def _ts(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


class ChainPlayer:
    SEND_LOCK = asyncio.Lock()   # bets and withdrawals never overlap (shared by all lanes)
    LAST_OPEN: dict = {}         # server -> when the bot last entered a betting window

    @staticmethod
    def betting_now() -> bool:
        """True while a bet is being sent or a betting window was entered < 12s ago on any server."""
        return ChainPlayer.SEND_LOCK.locked() or any(time.time() - t < 12 for t in ChainPlayer.LAST_OPEN.values())
    def __init__(self, *_args):
        key = (os.getenv("PRIVATE_KEY") or os.getenv("WITHDRAW_PRIVATE_KEY") or "").strip()
        if not key:
            raise RuntimeError("PRIVATE_KEY missing in .env (private key of the betting wallet)")
        self.kp = Keypair.from_base58(key)
        self.pub = str(self.kp.pubkey)
        wallet = os.getenv("WALLET_PUBKEY", "").strip()
        if wallet and wallet != self.pub:
            raise RuntimeError("PRIVATE_KEY does not match WALLET_PUBKEY in .env")
        self.rpc = os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com")
        # also broadcast through extra RPCs (better landing rate; free RPC plans sometimes drop transactions)
        extra = os.getenv("SEND_RPCS", "https://api.mainnet-beta.solana.com")
        self.send_rpcs = [u.strip() for u in extra.split(",") if u.strip() and u.strip() != self.rpc]
        self._raw: dict[str, str] = {}
        z = os.getenv("DEFAULT_ZONE", "Crashley")
        self.zone = z if z in dealer.ZONES else "Crashley"
        self.http = httpx.AsyncClient(timeout=15)
        self.feed = None             # GameFeed (set by bot.py) - rate-limited round reader
        self.amount = None
        self.want_cashout: float | None = None
        self._token, self._token_exp = None, 0.0
        self._sig = None
        self._open_round = None
        self.clock_offset = 0.0      # game server clock minus local clock (seconds)
        self.claim_hint = False      # set by bot.py right after a win

    # ---------- startup ----------
    async def start(self):
        try:   # clock offset from the game API Date header
            r = await self.http.get("https://api.dealer.degencoinflip.com/v1/game/2/room/1/rounds",
                                    params={"limit": 1})
            srv = email.utils.parsedate_to_datetime(r.headers["date"]).timestamp()
            off = srv - time.time()
            if abs(off) < 600:
                self.clock_offset = off
            else:
                print(f"⚠️ Local clock is {off:+.0f}s off the game server - fix the system time (offset ignored)")
        except Exception:  # noqa: BLE001
            pass
        await self.token()   # log in right away to surface errors early
        print(f"Wallet {self.pub[:6]}…, default server {self.zone}, clock offset {self.clock_offset:+.1f}s")

    async def stop(self):
        await self.http.aclose()

    async def ensure_page(self):   # kept for interface compatibility
        return

    # ---------- RPC Solana ----------
    async def _rpc(self, method: str, params: list):
        # the public Solana RPC rate-limits per IP (two bots on one host easily hit 429) -> brief wait, then retry
        for attempt in range(5):
            r = await self.http.post(self.rpc, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            if r.status_code != 429 or attempt == 4:
                break
            await asyncio.sleep(0.6 * (attempt + 1))
        if r.status_code == 429:
            raise RuntimeError(f"RPC {method}: Solana RPC says too many requests (429) - consider a private RPC (SOLANA_RPC)")
        r.raise_for_status()
        data = r.json()
        if "error" in data:
            err = data["error"]
            msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
            det = err.get("data") if isinstance(err, dict) else None
            if isinstance(det, dict):   # simulation error: include the error code and a few log lines
                if det.get("err") is not None:
                    msg += f" | error: {json.dumps(det['err'])}"
                logs = [l for l in (det.get("logs") or []) if l][-3:]
                if logs:
                    msg += "\n📜 " + "\n📜 ".join(l[:160] for l in logs)
            raise RuntimeError(f"RPC {method}: {msg}")
        return data["result"]

    def round_age(self) -> float:
        """Seconds since the open round was created (game server clock)."""
        c = getattr(self, "_open_created", None)
        return (time.time() + self.clock_offset - c) if c else -1.0

    @staticmethod
    def _log_tail(logs) -> str:
        """Pick the most relevant program log lines to explain a failure."""
        if not logs:
            return "\n📜 (Solana RPC returned no logs)"
        keys = ("exceeded", "failed", "Error", "error", "insufficient", "consumed")
        pick = [l for l in logs if any(k in l for k in keys)][-3:] or logs[-2:]
        return "\n📜 " + "\n📜 ".join(x[:160] for x in pick)

    async def _send(self, message_builder) -> str:
        bh = (await self._rpc("getLatestBlockhash", [{"commitment": "confirmed"}]))["value"]["blockhash"]
        tx = sign_tx(message_builder(bh), self.kp)
        sig = await self._rpc("sendTransaction", [tx, {"encoding": "base64", "skipPreflight": True,
                                                       "maxRetries": 3}])
        self._raw = {sig: tx}
        self._fanout(tx)
        return sig

    def _fanout(self, tx: str):
        """Broadcast the same signed transaction (same signature, can only land once) via extra RPCs, fire-and-forget."""
        async def one(url):
            try:
                await self.http.post(url, json={"jsonrpc": "2.0", "id": 1, "method": "sendTransaction",
                                                "params": [tx, {"encoding": "base64", "skipPreflight": True,
                                                                "maxRetries": 0}]}, timeout=5)
            except Exception:  # noqa: BLE001
                pass
        for u in self.send_rpcs:
            asyncio.create_task(one(u))

    async def _confirm(self, sig: str, seconds: float) -> bool:
        end = time.time() + seconds
        start = last_push = time.time()
        while time.time() < end:
            st = (await self._rpc("getSignatureStatuses", [[sig], {"searchTransactionHistory": False}]))["value"][0]
            if st and st.get("err"):
                logs = None
                try:
                    tx = await self._rpc("getTransaction", [sig, {"encoding": "json", "commitment": "confirmed",
                                                                  "maxSupportedTransactionVersion": 0}])
                    logs = ((tx or {}).get("meta") or {}).get("logMessages")
                except Exception:  # noqa: BLE001
                    pass
                raise RuntimeError(f"Transaction rejected (sent at second {getattr(self, '_sent_age', -1):.1f} of the round): "
                                   f"{json.dumps(st['err'])}{self._log_tail(logs)}"
                                   f"\nhttps://solscan.io/tx/{sig}")
            if st and st.get("confirmationStatus") in ("confirmed", "finalized"):
                return True
            # not landed yet -> rebroadcast the same signed transaction every 2s for the first 20s (safe: same
            # signature, lands at most once). Dropped transactions are common on free RPC plans.
            raw = self._raw.get(sig)
            now = time.time()
            if raw and not st and now - start < 20 and now - last_push >= 2:
                last_push = now
                try:
                    await self._rpc("sendTransaction", [raw, {"encoding": "base64", "skipPreflight": True,
                                                              "maxRetries": 0}])
                except Exception:  # noqa: BLE001
                    pass
                self._fanout(raw)
            await asyncio.sleep(1)
        return False

    # ---------- login (same as signing the nonce in a wallet) ----------
    async def token(self) -> str:
        if self._token and time.time() < self._token_exp - 120:
            return self._token
        r = await self.http.get(f"{AUTH_API}/wallets/{self.pub}/nonce")
        r.raise_for_status()
        nonce = r.json()["payload"]["nonce"]
        sig = self.kp.sign(f"I am signing my one-time nonce: {nonce}".encode())
        r = await self.http.post(f"{AUTH_API}/authorize",
                                 content=json.dumps({"walletId": self.pub, "signature": base64.b64encode(sig).decode()}),
                                 headers={"Signature-Encoding": "base64", "Content-Type": "application/json"})
        r.raise_for_status()
        p = r.json()["payload"]
        self._token = p["idToken"]
        self._token_exp = float(p.get("exp") or (time.time() + 3000))
        return self._token

    # ---------- Auto cashout (stored on each server's game backend) ----------
    def _api(self, zone=None) -> str:
        return dealer.ZONES[zone or self.zone]["api"]

    async def confirmed_cashout(self) -> float | None:
        try:
            r = await self.http.get(f"{self._api()}/api/status/get_multiplier",
                                    headers={"Authorization": await self.token()})
            v = r.json().get("multiplier")
            return float(v) if v else None
        except Exception:  # noqa: BLE001
            return None

    async def set_cashout(self, x: float) -> float | None:
        r = await self.http.post(f"{self._api()}/api/status/set_cashout_multiplier",
                                 json={"multiplier": f"{x:.3f}"}, headers={"Authorization": await self.token()})
        v = r.json().get("multiplier") if r.status_code == 200 else None
        return float(v) if v else None

    # ---------- round state ----------
    async def state(self, check: bool = True) -> dict:
        room = dealer.ZONES[self.zone]["room"]
        rs = await self.feed.rounds(limit=3, room=room)
        cur = next((r for r in rs if r.get("gameResult") is None), None)
        fin = next((r for r in rs if r.get("gameResult") is not None), None)
        open_ = False
        if cur:
            age = time.time() + self.clock_offset - _ts(cur["createdAt"])
            open_ = BET_OPEN_AFTER <= age <= BET_CLOSE_AFTER
            if open_:
                self._open_created = _ts(cur["createdAt"])
        return {"round": (cur or rs[0])["roundId"] if rs else None, "joinEnabled": open_,
                "last": float(fin["gameResult"]) if fin else None, "zone": self.zone,
                "hasCard": True, "buttons": []}

    async def prepare(self, amount_sol: float, cashout: float | None):
        self.amount = round(amount_sol, 3)
        if not 0.001 <= self.amount <= 10:
            raise RuntimeError("Bet must be between 0.001 and 10 SOL")
        self.want_cashout = cashout
        if cashout and await self.confirmed_cashout() != cashout:
            await self.set_cashout(cashout)   # mid-round the server may ignore it - join() sets it again

    async def wait_betting_open(self, after_round, stop: asyncio.Event, zone=None):
        end = time.time() + 150
        while not stop.is_set():
            st = await self.state()
            fresh = after_round is None or (zone and zone != self.zone) or (st["round"] or 0) > after_round
            if st["joinEnabled"] and st["round"] and fresh:
                self._open_round = st["round"]
                ChainPlayer.LAST_OPEN[self.zone] = time.time()
                return st["round"], self.zone
            if time.time() > end:
                raise RuntimeError(f"No betting window on {self.zone} within 2.5 minutes (round {st['round']})")
            await asyncio.sleep(0.5)
        raise asyncio.CancelledError

    async def join(self):
        if self.amount is None or self._open_round is None:
            raise RuntimeError("Bet not prepared")
        if self.want_cashout:   # only bet when the server has the right cashout
            cur = await self.confirmed_cashout()
            if cur != self.want_cashout:
                cur = await self.set_cashout(self.want_cashout)
            if cur != self.want_cashout:
                raise RuntimeError(f"Server did not accept auto cashout {self.want_cashout:g}x (currently {cur}x) - skipping this round")
        room = dealer.ZONES[self.zone]["room"]
        rid = self._open_round
        # does the wallet already have a bet this round? (another bot on the same wallet) - wait at most 1s
        try:
            rs = await asyncio.wait_for(self.feed.rounds(limit=1, round_id=rid, room=room), 1.0)
            if rs and rs[0].get("roundId") == rid and self.pub in (rs[0].get("players") or {}):
                bet = rs[0]["players"][self.pub].get("lamports")
                raise RuntimeError(f"The wallet already has a bet in round {rid} ({float(bet or 0) / LAMPORTS:g} SOL) that this bot "
                                   f"did not place - a SECOND bot may be using the same wallet. Skipping.")
        except RuntimeError:
            raise
        except Exception:  # noqa: BLE001  (1s timeout / network error -> skip the check)
            pass
        if self.round_age() > BET_CLOSE_AFTER + 3:
            raise RuntimeError(f"Too late: second {self.round_age():.1f} of round {rid} (window ~24s) - skipping, not sent")
        async with ChainPlayer.SEND_LOCK:
            # Simulate first to learn the real compute-unit cost (busy rounds can exceed the default 120000),
            # then set the limit to actual usage + 30%.
            cu = 120_000
            try:
                bh = (await self._rpc("getLatestBlockhash", [{"commitment": "confirmed"}]))["value"]["blockhash"]
                sim_tx = sign_tx(dealer.join_message(self.kp.pubkey, room, self.amount, rid, bh, cu=1_400_000), self.kp)
                sim = (await self._rpc("simulateTransaction", [sim_tx, {"encoding": "base64", "sigVerify": False,
                                                                         "replaceRecentBlockhash": True,
                                                                         "commitment": "processed"}]))["value"]
                if sim.get("err"):
                    raise RuntimeError(f"Bet simulation failed (second {self.round_age():.1f} of the round): "
                                       f"{json.dumps(sim['err'])}{self._log_tail(sim.get('logs'))}")
                used = int(sim.get("unitsConsumed") or 0)
                if used:
                    cu = min(1_400_000, max(120_000, int(used * 1.3) + 5_000))
            except RuntimeError as e:
                if "Bet simulation failed" in str(e):
                    raise
            except Exception:  # noqa: BLE001  (network error while simulating -> send with a generous limit)
                cu = 300_000
            self._cu = cu
            self._sent_age = self.round_age()
            self._sig = await self._send(lambda bh: dealer.join_message(self.kp.pubkey, room, self.amount, rid, bh, cu=cu))
        print(f"Bet sent for round {rid} [{self.zone}]: https://solscan.io/tx/{self._sig}")

    async def approve_done(self, seconds: float) -> bool:
        """Wait for the bet transaction to confirm. Raises on failure."""
        return await self._confirm(self._sig, seconds) if self._sig else False

    # ---------- claim ----------
    async def claimable(self) -> int:
        info = (await self._rpc("getAccountInfo", [str(dealer.reward_pda(self.kp.pubkey)),
                                                   {"encoding": "base64", "commitment": "confirmed"}]))["value"]
        if not info:
            return 0
        size = len(base64.b64decode(info["data"][0]))
        rent = await self._rpc("getMinimumBalanceForRentExemption", [size])
        return max(0, int(info["lamports"]) - int(rent))

    async def claim(self) -> bool:
        """Claim pending winnings. Right after a win, waits up to 15s for the reward account to update."""
        hint, self.claim_hint = self.claim_hint, False
        amount = await self.claimable()
        for _ in range(5 if hint else 0):
            if amount > 5000:
                break
            await asyncio.sleep(3)
            amount = await self.claimable()
        if amount <= 5000 and not hint:
            return False
        sig = await self._send(lambda bh: dealer.claim_message(self.kp.pubkey, bh))
        print(f"Claim sent ({amount / LAMPORTS:.6f} SOL): https://solscan.io/tx/{sig}")
        return await self._confirm(sig, 30)

    # ---------- server ----------
    async def list_zones(self) -> list[str]:
        return list(dealer.ZONES)

    async def switch_zone(self, name: str):
        for z in dealer.ZONES:
            if z.lower() == name.lower():
                self.zone = z
                return
        raise RuntimeError(f"Unknown server {name}")
