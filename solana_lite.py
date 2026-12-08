"""Minimal pure-Python Solana helpers: base58, PDA derivation, building/signing v0 transactions.
Only needs the `cryptography` package (Ed25519 signing)."""
import base64
import hashlib
import struct

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives import serialization

_ALPH = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_IDX = {c: i for i, c in enumerate(_ALPH)}


def b58encode(b: bytes) -> str:
    n = int.from_bytes(b, "big")
    s = ""
    while n:
        n, r = divmod(n, 58)
        s = _ALPH[r] + s
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + s


def b58decode(s: str) -> bytes:
    n = 0
    for c in s:
        n = n * 58 + _IDX[c]
    body = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\0" * (len(s) - len(s.lstrip("1"))) + body


class Pubkey:
    __slots__ = ("b",)

    def __init__(self, v):
        self.b = b58decode(v) if isinstance(v, str) else bytes(v)
        if len(self.b) != 32:
            raise ValueError("Pubkey must be 32 bytes")

    def __bytes__(self):
        return self.b

    def __str__(self):
        return b58encode(self.b)

    __repr__ = __str__

    def __eq__(self, o):
        return isinstance(o, Pubkey) and o.b == self.b

    def __hash__(self):
        return hash(self.b)


# ---------- ed25519 on-curve check (for PDA derivation) ----------
_P = 2 ** 255 - 19
_D = (-121665 * pow(121666, _P - 2, _P)) % _P


def _on_curve(b: bytes) -> bool:
    y = int.from_bytes(b, "little") & ((1 << 255) - 1)
    if y >= _P:
        return False
    y2 = y * y % _P
    u = (y2 - 1) % _P
    v = (_D * y2 + 1) % _P
    x2 = u * pow(v, _P - 2, _P) % _P
    if x2 == 0:
        return True
    return pow(x2, (_P - 1) // 2, _P) == 1   # has a square root -> point is on the curve


def find_pda(seeds: list[bytes], program: Pubkey) -> Pubkey:
    for bump in range(255, -1, -1):
        h = hashlib.sha256(b"".join(seeds) + bytes([bump]) + bytes(program) + b"ProgramDerivedAddress").digest()
        if not _on_curve(h):
            return Pubkey(h)
    raise RuntimeError("Could not find a PDA")


# ---------- wallet ----------
class Keypair:
    def __init__(self, secret64: bytes):
        self._sk = Ed25519PrivateKey.from_private_bytes(secret64[:32])
        pub = self._sk.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        if len(secret64) == 64 and secret64[32:] != pub:
            raise ValueError("Invalid private key (embedded public key does not match)")
        self.pubkey = Pubkey(pub)

    @classmethod
    def from_base58(cls, s: str) -> "Keypair":
        return cls(b58decode(s.strip()))

    def sign(self, msg: bytes) -> bytes:
        return self._sk.sign(msg)


# ---------- v0 transactions ----------
def cu16(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


class Ix:
    def __init__(self, program: Pubkey, accounts: list[tuple[Pubkey, bool, bool]], data: bytes):
        self.program, self.accounts, self.data = program, accounts, data   # accounts: (key, signer, writable)


def compile_v0(payer: Pubkey, ixs: list[Ix], blockhash: str) -> bytes:
    """Compile a v0 message with the same account ordering as @solana/web3.js compileToV0Message."""
    order: list[Pubkey] = [payer]
    meta = {payer: [True, True]}               # [signer, writable]

    def add(k, signer, writable):
        if k not in meta:
            meta[k] = [signer, writable]
            order.append(k)
        else:
            meta[k][0] |= signer
            meta[k][1] |= writable

    for ix in ixs:
        add(ix.program, False, False)
        for k, s, w in ix.accounts:
            add(k, s, w)
    groups = [[k for k in order if meta[k][0] and meta[k][1]],
              [k for k in order if meta[k][0] and not meta[k][1]],
              [k for k in order if not meta[k][0] and meta[k][1]],
              [k for k in order if not meta[k][0] and not meta[k][1]]]
    keys = groups[0] + groups[1] + groups[2] + groups[3]
    idx = {k: i for i, k in enumerate(keys)}
    msg = bytearray([0x80])                     # version 0
    msg += bytes([len(groups[0]) + len(groups[1]), len(groups[1]), len(groups[3])])
    msg += cu16(len(keys)) + b"".join(bytes(k) for k in keys)
    msg += b58decode(blockhash)
    msg += cu16(len(ixs))
    for ix in ixs:
        msg += bytes([idx[ix.program]]) + cu16(len(ix.accounts)) + bytes(idx[k] for k, _, _ in ix.accounts)
        msg += cu16(len(ix.data)) + ix.data
    msg += cu16(0)                              # no address lookup tables
    return bytes(msg)


def sign_tx(message: bytes, kp: Keypair) -> str:
    """Return the signed transaction, base64-encoded (ready for sendTransaction)."""
    return base64.b64encode(cu16(1) + kp.sign(message) + message).decode()


# ---------- Compute Budget ----------
COMPUTE_BUDGET = Pubkey("ComputeBudget111111111111111111111111111111")
SYSTEM = Pubkey("11111111111111111111111111111111")


def cu_price(micro_lamports: int) -> Ix:
    return Ix(COMPUTE_BUDGET, [], bytes([3]) + struct.pack("<Q", micro_lamports))


def cu_limit(units: int) -> Ix:
    return Ix(COMPUTE_BUDGET, [], bytes([2]) + struct.pack("<I", units))


def transfer(src: Pubkey, dst: Pubkey, lamports: int) -> Ix:
    return Ix(SYSTEM, [(src, True, True), (dst, False, True)], struct.pack("<IQ", 2, lamports))
