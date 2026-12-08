"""Automatically withdraw part of the winnings to a chosen wallet (plain SOL transfer via Solana RPC)."""
import asyncio
import json
import base64

import httpx

from solana_lite import Keypair, Pubkey, compile_v0, sign_tx, transfer

LAMPORTS = 1_000_000_000


class Withdrawer:
    def __init__(self, private_key_b58: str, dest: str, wallet_pubkey: str, rpc_url: str,
                 percent: float, base: str, min_sol: float, reserve_sol: float = 0.02,
                 delay_s: float = 20, send_lock: asyncio.Lock | None = None, busy=None):
        self.kp = Keypair.from_base58(private_key_b58.strip())
        self.delay_s = delay_s          # wait after a claim before withdrawing (so it does not race the next bet)
        self.send_lock = send_lock or asyncio.Lock()
        self.busy = busy                # callable: True while any server is inside its betting window
        if str(self.kp.pubkey) != wallet_pubkey:
            raise ValueError("WITHDRAW_PRIVATE_KEY does not match WALLET_PUBKEY")
        self.dest = Pubkey(dest.strip())
        self.rpc = rpc_url
        self.percent = percent
        self.base = base  # "profit" = net win, "payout" = full amount received
        self.min_lamports = int(min_sol * LAMPORTS)
        self.reserve = int(reserve_sol * LAMPORTS)  # always kept in the wallet (fees, further bets)
        self.spent = 0          # lamports bet since the last claim (to compare balances correctly)
        self.unclaimed = 0      # lamports to withdraw from wins NOT yet claimed
        self.pending = 0        # lamports claimed and waiting to be withdrawn (accumulates while too small)
        self.total_sent = 0
        self.lock = asyncio.Lock()
        self.client = httpx.AsyncClient(timeout=20)

    async def _rpc(self, method: str, params: list):
        # the public Solana RPC rate-limits per IP (two bots on one host easily hit 429) -> brief wait, then retry
        for attempt in range(5):
            r = await self.client.post(self.rpc, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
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

    def amount_for_win(self, bet_lamports: int, reward_lamports: int) -> int:
        base = reward_lamports - bet_lamports if self.base == "profit" else reward_lamports
        return max(0, int(base * self.percent / 100))

    async def balance(self) -> int:
        return int((await self._rpc("getBalance", [str(self.kp.pubkey), {"commitment": "confirmed"}]))["value"])

    async def on_win(self, bet_lamports: int, reward_lamports: int) -> str:
        """Called on a win: only RECORD the amount. Money is withdrawn after it has been claimed."""
        async with self.lock:
            self.unclaimed += self.amount_for_win(bet_lamports, reward_lamports)
            return (f"📝 Withdrawal of {self.percent:g}% recorded: {self.unclaimed / LAMPORTS:.6f} SOL "
                    f"- will be sent after the profits are claimed.")

    async def after_claim(self, balance_before: int, wait_s: float = 90) -> str | None:
        """Called after a claim. Waits until the wallet balance actually increases, then withdraws."""
        if self.unclaimed == 0 and self.pending == 0:
            return None
        loop = asyncio.get_running_loop()
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)
        for _ in range(40):              # still inside some betting window -> wait a bit more (up to ~40s)
            if not (self.busy and self.busy()):
                break
            await asyncio.sleep(1)
        end = loop.time() + wait_s
        bal = balance_before
        while loop.time() < end:
            await asyncio.sleep(5)
            bal = await self.balance()
            if bal + self.spent > balance_before:   # add back what the bot bet while waiting
                break
        else:
            return (f"⏳ Claimed, but after {wait_s:.0f}s the wallet balance has not increased "
                    f"({bal / LAMPORTS:.6f} SOL) → not withdrawing now, will retry after the next claim.")
        async with self.lock:
            claimed = bal + self.spent - balance_before
            self.pending += self.unclaimed
            self.unclaimed = 0
            if self.pending < self.min_lamports:
                return (f"💰 Claimed +{claimed / LAMPORTS:.6f} SOL. Pending withdrawal {self.pending / LAMPORTS:.6f} SOL "
                        f"(waiting until it reaches {self.min_lamports / LAMPORTS:g} SOL)")
            amount = min(self.pending, max(0, bal - self.reserve - 10_000))  # keep reserve + fee
            if amount < self.min_lamports:
                return (f"⚠️ Balance {bal / LAMPORTS:.6f} SOL is too low to withdraw while keeping "
                        f"{self.reserve / LAMPORTS:g} SOL → holding {self.pending / LAMPORTS:.6f} SOL for later.")
            sig = await self._send(amount)
            self.pending -= amount
            self.total_sent += amount
            return (f"💸 Claimed +{claimed / LAMPORTS:.6f} SOL → withdrew {amount / LAMPORTS:.6f} SOL to "
                    f"{str(self.dest)[:6]}…{str(self.dest)[-4:]}\nTotal withdrawn: {self.total_sent / LAMPORTS:.6f} SOL\n"
                    f"https://solscan.io/tx/{sig}")

    async def _send(self, lamports: int) -> str:
        # Right after a claim + a new bet, public RPC simulation sometimes fails transiently (node not in sync yet).
        # -> use a "finalized" blockhash (every node knows it) and retry up to 4 times with growing delays.
        async with self.send_lock:
            return await self._send_locked(lamports)

    async def _send_locked(self, lamports: int) -> str:
        last = None
        for attempt in range(4):
            if attempt:
                await asyncio.sleep(5 * attempt)
            try:
                bh = (await self._rpc("getLatestBlockhash", [{"commitment": "finalized"}]))["value"]["blockhash"]
                msg = compile_v0(self.kp.pubkey, [transfer(self.kp.pubkey, self.dest, lamports)], bh)
                raw = sign_tx(msg, self.kp)
                sig = await self._rpc("sendTransaction", [raw, {"encoding": "base64",
                                                                "preflightCommitment": "confirmed"}])
                break
            except RuntimeError as e:
                last = e
                print(f"Withdraw attempt {attempt + 1} failed: {e}")
        else:
            raise RuntimeError(f"{last} (tried 4 times)")
        # wait up to ~60s for confirmation
        for _ in range(60):
            st = (await self._rpc("getSignatureStatuses", [[sig]]))["value"][0]
            if st and st.get("err"):
                raise RuntimeError(f"Withdrawal transaction failed: {st['err']}")
            if st and st.get("confirmationStatus") in ("confirmed", "finalized"):
                return sig
            await asyncio.sleep(1)
        raise TimeoutError(f"Withdrawal transaction {sig} not confirmed yet")

    async def close(self):
        await self.client.aclose()
