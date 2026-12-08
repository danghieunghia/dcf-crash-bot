"""Degen Coin Flip game program (DEALER): builds the `join` (bet) and `claim` instructions.
Constants come from the site's own code (app.degencoinflip.com, main chunk) and recorded real transactions."""
import struct

from solana_lite import Ix, Pubkey, SYSTEM, compile_v0, cu_limit, cu_price, find_pda

PROGRAM = Pubkey("DEALERKFspSo5RoXNnKAhRPhTcvJeqeEgAgZsNSjCx5E")
COLD_HOUSE = Pubkey("i821bbVqQguuDLQp72gNWd52KBXBcEAQc4sVtZxWk4n")
BOSS = Pubkey("DEALVwKJrYswMvZAwPP5DpaN7epa6VXn16ondftGY1cB")
JOIN_DISC = bytes.fromhex("ce37026a71dc11a3")
CLAIM_DISC = bytes.fromhex("3ec6d6c1d59f6cd2")
GAME_CRASH = 2
LAMPORTS = 1_000_000_000

# Crash servers (as defined by the site)
ZONES = {
    "Crashley": {"room": 1, "api": "https://crash-api.dealer.degencoinflip.com",
                 "ws": "wss://ws-view.dealer.degencoinflip.com"},
    "Baby": {"room": 2, "api": "https://crash-sg.degencoinflip.com",
             "ws": "wss://crash-sg-view.degencoinflip.com"},
}


def u16be(n: int) -> bytes:
    return n.to_bytes(2, "big")


def room_pda(room: int, game: int = GAME_CRASH) -> Pubkey:
    return find_pda([b"ROOM", u16be(game), u16be(room)], PROGRAM)


def house_pda() -> Pubkey:
    return find_pda([b"HOUSE"], PROGRAM)


def fee_pda(game: int = GAME_CRASH) -> Pubkey:
    return find_pda([b"FEE", u16be(game)], PROGRAM)


def reward_pda(player: Pubkey, game: int = GAME_CRASH) -> Pubkey:
    return find_pda([b"REWARD", u16be(game), bytes(player)], PROGRAM)


def join_ix(player: Pubkey, room: int, lamports: int, round_id: int, side: str = "NA",
            game: int = GAME_CRASH) -> Ix:
    s = side.encode()
    data = (JOIN_DISC + struct.pack("<HHQQ", game, room, lamports, round_id)
            + b"\x01" + struct.pack("<I", len(s)) + s)
    accounts = [(room_pda(room, game), False, True), (house_pda(), False, True), (fee_pda(game), False, True),
                (COLD_HOUSE, False, True), (BOSS, False, True), (player, True, True), (SYSTEM, False, False)]
    return Ix(PROGRAM, accounts, data)


def claim_ix(player: Pubkey, game: int = GAME_CRASH) -> Ix:
    return Ix(PROGRAM, [(reward_pda(player, game), False, True), (player, True, True), (SYSTEM, False, False)],
              CLAIM_DISC + struct.pack("<H", game))


def join_message(player: Pubkey, room: int, amount_sol: float, round_id: int, blockhash: str,
                 cu: int = 120_000) -> bytes:
    """Same as the site: priority fee 105000 + 50*round(100*SOL) micro-lamports (bets < 0.01 SOL: 1000), 120000 CU limit."""
    amount_sol = round(amount_sol, 3)
    price = 1000 if amount_sol < 0.01 else 105_000 + 50 * round(100 * amount_sol)
    ixs = [cu_price(price), cu_limit(cu),
           join_ix(player, room, round(amount_sol * LAMPORTS), round_id)]
    return compile_v0(player, ixs, blockhash)


def claim_message(player: Pubkey, blockhash: str) -> bytes:
    return compile_v0(player, [cu_price(50_000), cu_limit(50_000), claim_ix(player)], blockhash)
