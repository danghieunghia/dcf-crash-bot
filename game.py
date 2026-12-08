"""Read Crash round state from the public Degen Coin Flip API."""
import asyncio
try:
    import fcntl
except ImportError:  # Windows
    fcntl = None
import json
import os
import time
from datetime import datetime, timezone

import httpx

ROUNDS_URL = "https://api.dealer.degencoinflip.com/v1/game/2/room/{room}/rounds"
MAX_ROOM = 6          # max number of API rooms (Crash servers) to probe
RECENT_SECONDS = 900  # a room counts as active only if it created a round in the last 15 minutes


MIN_INTERVAL = 2.0   # minimum seconds between two API calls (avoids HTTP 429)
MAX_BACKOFF = 60.0
SHARED_DIR = "/tmp/dcf-feed"   # shared by every bot running on the same host
CACHE_TTL = 4.5               # reuse round data younger than 4.5s (the shared watcher keeps it fresh)
HUB_MAX_AGE = 1.0             # shared watcher: refetch data older than 1s
HUB_INTERVAL = 1.0            # pause between two watcher checks of one room
LATEST_FETCH = 10             # always fetch 10 rounds so other modes/bots can share them


class GameFeed:
    def __init__(self, wallet_pubkey: str):
        self.wallet = wallet_pubkey
        self.client = httpx.AsyncClient(timeout=10, headers={
            "Origin": "https://app.degencoinflip.com",
            "Referer": "https://app.degencoinflip.com/",
        })
        self._lock = asyncio.Lock()
        self._last = 0.0
        self.zone_rooms: dict[str, int] = {}   # server name (Crashley, Baby...) -> API room number
        # ---- shared watcher: ONE loop per room, notifies every mode when a round finishes ----
        self._hub_tasks: dict[int, asyncio.Task] = {}
        self._cond = asyncio.Condition()
        self.last_fin: dict[int, int] = {}      # room -> roundId of the most recently finished round

    # ---- cache + request queue SHARED by all bots on the same host (same IP) ----
    # Whichever bot fetches first writes to /tmp/dcf-feed; the others read it instead of calling the API,
    # so several bots on one machine do not multiply requests and get rate-limited.
    def _cache_path(self, key: str) -> str:
        return os.path.join(SHARED_DIR, key + ".json")

    def _cache_get(self, key: str, ttl: float):
        try:
            with open(self._cache_path(key)) as f:
                d = json.load(f)
            if time.time() - d["t"] <= ttl:
                return d["data"]
        except Exception:  # noqa: BLE001
            pass
        return None

    def _cache_put(self, key: str, data) -> None:
        try:
            os.makedirs(SHARED_DIR, exist_ok=True)
            tmp = self._cache_path(key) + f".{os.getpid()}"
            with open(tmp, "w") as f:
                json.dump({"t": time.time(), "data": data}, f)
            os.replace(tmp, self._cache_path(key))
        except Exception:  # noqa: BLE001
            pass

    def _from_cache(self, limit, round_id, room, ttl: float = CACHE_TTL):
        latest = self._cache_get(f"latest_{room}", ttl)
        if round_id is None:
            if latest is not None and latest["limit"] >= limit:
                return latest["rounds"][:limit]
            return None
        if limit == 1 and latest is not None:
            for r in latest["rounds"]:
                if r.get("roundId") == round_id:
                    return [r]
        d = self._cache_get(f"r_{room}_{round_id}_{limit}", 60)
        if d is not None and (d.get("final") or self._cache_get(f"r_{room}_{round_id}_{limit}", CACHE_TTL) is not None):
            return d["rounds"]
        return None

    def _slot(self) -> float:
        """Reserve the next shared API slot. Returns seconds still to wait (0 = may call now)."""
        if fcntl is None:
            now = time.time()
            if getattr(self, "_next", 0) > now:
                return self._next - now
            self._next = now + MIN_INTERVAL
            return 0.0
        os.makedirs(SHARED_DIR, exist_ok=True)
        with open(os.path.join(SHARED_DIR, "throttle.lock"), "a+") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            try:
                f.seek(0)
                try:
                    nxt = float(f.read().strip() or 0)
                except ValueError:
                    nxt = 0.0
                now = time.time()
                if nxt > now:
                    return nxt - now
                f.seek(0)
                f.truncate()
                f.write(str(now + MIN_INTERVAL))
                return 0.0
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)

    def _block_all(self, seconds: float) -> None:
        """Got a 429 -> make every bot on this host back off."""
        if fcntl is None:
            self._next = time.time() + seconds
            return
        try:
            with open(os.path.join(SHARED_DIR, "throttle.lock"), "a+") as f:
                fcntl.flock(f, fcntl.LOCK_EX)
                f.seek(0)
                f.truncate()
                f.write(str(time.time() + seconds))
                fcntl.flock(f, fcntl.LOCK_UN)
        except Exception:  # noqa: BLE001
            pass

    async def rounds(self, limit: int = 5, round_id: int | None = None, room: int = 1,
                     max_age: float = CACHE_TTL) -> list[dict]:
        hit = self._from_cache(limit, round_id, room, max_age)   # fast path: no queueing
        if hit is not None:
            return hit
        fetch_limit = max(limit, LATEST_FETCH) if round_id is None else limit
        params = {"limit": fetch_limit}
        if round_id is not None:
            params["roundId"] = round_id
        backoff = 5.0
        while True:
            async with self._lock:  # within one bot: every call goes through one queue
                while True:
                    hit = self._from_cache(limit, round_id, room, max_age)
                    if hit is not None:
                        return hit
                    wait = self._slot()
                    if wait <= 0:
                        break
                    await asyncio.sleep(min(wait, 0.25))   # short wait, then check whether another bot fetched it
                try:
                    r = await self.client.get(ROUNDS_URL.format(room=room), params=params)
                    if r.status_code == 429 or r.status_code >= 500:
                        retry = r.headers.get("Retry-After")
                        delay = float(retry) if retry and retry.isdigit() else backoff
                        print(f"API returned {r.status_code}, retrying in {delay:.0f}s")
                        if r.status_code == 429:
                            self._block_all(delay)
                    else:
                        if r.status_code == 404:
                            return []
                        r.raise_for_status()
                        data = r.json().get("payload", [])
                        if round_id is None:
                            self._cache_put(f"latest_{room}", {"limit": fetch_limit, "rounds": data})
                            return data[:limit]
                        final = bool(data) and data[0].get("roundId") == round_id and data[0].get("gameResult") is not None
                        self._cache_put(f"r_{room}_{round_id}_{limit}", {"final": final, "rounds": data})
                        return data
                except (httpx.TransportError, ValueError) as e:
                    delay = backoff
                    print(f"Network error ({e}), retrying in {delay:.0f}s")
                await asyncio.sleep(delay)
            backoff = min(backoff * 2, MAX_BACKOFF)

    @staticmethod
    def _recent(rnd: dict) -> bool:
        try:
            t = datetime.fromisoformat(rnd["createdAt"].replace("Z", "+00:00"))
            return (datetime.now(timezone.utc) - t).total_seconds() < RECENT_SECONDS
        except Exception:  # noqa: BLE001
            return False

    async def find_room(self, round_id: int, zone: str | None) -> int:
        """Find the API room of the current server: the room whose round round_id was created recently."""
        cached = self.zone_rooms.get(zone or "")
        order = ([cached] if cached else []) + [r for r in range(1, MAX_ROOM + 1) if r != cached]
        for room in order:
            rs = await self.rounds(limit=1, round_id=round_id, room=room)
            if rs and rs[0].get("roundId") == round_id and self._recent(rs[0]):
                if zone:
                    self.zone_rooms[zone] = room
                return room
        raise RuntimeError(f"No API room has round {round_id} (server {zone})")

    async def active_rooms(self) -> list[int]:
        """Active API rooms (a new round within 15 minutes). Cached after the first probe."""
        if getattr(self, "_active", None):
            return self._active
        found = []
        for room in range(1, MAX_ROOM + 1):
            rs = await self.rounds(limit=1, room=room)
            if rs and self._recent(rs[0]):
                found.append(room)
        self._active = found
        return found

    async def history(self, room: int, n: int = 20) -> list[dict]:
        """The last n finished rounds of a room (newest first)."""
        rs = await self.rounds(limit=n + 2, room=room)
        return [r for r in rs if r.get("gameResult") is not None][:n]

    async def scan(self, room: int, max_rounds: int = 2000, page: int = 100, stop_when=None) -> tuple[list[dict], str]:
        """Fetch up to max_rounds finished rounds (newest first), paging by roundId.
        Stops early when stop_when(list) is True. Returns (rounds, note)."""
        out: list[dict] = []
        before = None
        note = ""
        while len(out) < max_rounds:
            rs = await self.rounds(limit=page, round_id=before, room=room)
            if before is not None:
                rs = [r for r in rs if r.get("roundId", 0) < before + 1]
            fin = [r for r in rs if r.get("gameResult") is not None and
                   (not out or r["roundId"] < out[-1]["roundId"])]
            if not fin:
                if before is not None and len(out) < max_rounds:
                    note = "could not fetch older rounds"
                break
            out.extend(fin)
            if stop_when and stop_when(out):
                break
            nxt = fin[-1]["roundId"] - 1
            if before is not None and nxt >= before:
                note = "API does not support paging"
                break
            before = nxt
            if len(rs) < page // 2:       # API returned fewer than asked -> no more data
                break
        return out[:max_rounds], note

    # ---------- shared watcher ----------
    def watch(self, rooms) -> None:
        """Start watching the given rooms (one loop per room, however many modes use it)."""
        for room in rooms:
            t = self._hub_tasks.get(room)
            if t is None or t.done():
                self._hub_tasks[room] = asyncio.create_task(self._hub_poll(room))

    async def _hub_poll(self, room: int):
        while True:
            try:
                rs = await self.rounds(limit=LATEST_FETCH, room=room, max_age=HUB_MAX_AGE)
                fin = next((r for r in rs if r.get("gameResult") is not None), None)
                if fin and fin["roundId"] > self.last_fin.get(room, 0):
                    self.last_fin[room] = fin["roundId"]
                    async with self._cond:
                        self._cond.notify_all()
                await asyncio.sleep(HUB_INTERVAL)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                print(f"Watcher for room {room} failed: {e}")
                await asyncio.sleep(5)

    async def wait_new(self, seen: dict[int, int], stop: asyncio.Event | None = None,
                       timeout: float = 15) -> list[int]:
        """Sleep until one of the rooms has a finished round newer than seen[room] (or timeout / stop).
        Replaces each mode polling the API on its own. Returns the rooms that have a new round."""
        self.watch(seen.keys())
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        async with self._cond:
            while True:
                new = [r for r, rid in seen.items() if self.last_fin.get(r, 0) > (rid or 0)]
                if new or (stop is not None and stop.is_set()):
                    return new
                left = end - loop.time()
                if left <= 0:
                    return []
                try:
                    await asyncio.wait_for(self._cond.wait(), min(left, 1.0))
                except asyncio.TimeoutError:
                    pass

    async def latest(self, room: int = 1) -> tuple[dict, dict | None]:
        """Return (current round without result, most recently finished round)."""
        rs = await self.rounds(limit=3, room=room)
        current = rs[0]
        finished = next((x for x in rs if x.get("gameResult") is not None), None)
        return current, finished

    async def wait_result(self, round_id: int, room: int, stop: asyncio.Event, timeout: float = 300) -> dict:
        """Wait until round round_id (in room) has a result."""
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while not stop.is_set() and loop.time() < end:
            rs = await self.rounds(limit=1, round_id=round_id, room=room)
            if rs and rs[0]["roundId"] == round_id and rs[0].get("gameResult") is not None:
                return rs[0]
            await asyncio.sleep(1.0)
        raise TimeoutError(f"Could not get the result of round {round_id}")

    async def close(self):
        await self.client.aclose()
