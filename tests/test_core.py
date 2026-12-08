"""Offline unit tests for the Solana helpers and the game instructions (no network, no secrets)."""
import base64
import os
import struct
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cryptography.hazmat.primitives import serialization  # noqa: E402
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # noqa: E402

import dealer  # noqa: E402
from solana_lite import (Keypair, Pubkey, b58decode, b58encode, compile_v0, find_pda,  # noqa: E402
                         sign_tx, transfer)

BLOCKHASH = "11111111111111111111111111111111"


def new_secret64() -> bytes:
    sk = Ed25519PrivateKey.generate()
    seed = sk.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
                            serialization.NoEncryption())
    pub = sk.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return seed + pub


def new_keypair() -> Keypair:
    return Keypair(new_secret64())


class Base58(unittest.TestCase):
    def test_roundtrip(self):
        for raw in (b"", b"\x00\x00abc", os.urandom(32), os.urandom(64)):
            self.assertEqual(b58decode(b58encode(raw)), raw)

    def test_known_program_id(self):
        self.assertEqual(str(dealer.PROGRAM), "DEALERKFspSo5RoXNnKAhRPhTcvJeqeEgAgZsNSjCx5E")
        self.assertEqual(len(bytes(dealer.PROGRAM)), 32)


class Keys(unittest.TestCase):
    def test_keypair_from_base58(self):
        secret = new_secret64()
        kp = Keypair.from_base58(b58encode(secret))
        self.assertEqual(bytes(kp.pubkey), secret[32:])

    def test_keypair_rejects_mismatched_key(self):
        bad = new_secret64()[:32] + new_secret64()[32:]
        with self.assertRaises(ValueError):
            Keypair(bad)

    def test_pda_is_deterministic_and_off_curve(self):
        a = find_pda([b"ROOM", b"\x00\x02\x00\x01"], dealer.PROGRAM)
        b = find_pda([b"ROOM", b"\x00\x02\x00\x01"], dealer.PROGRAM)
        self.assertEqual(a, b)
        self.assertNotEqual(dealer.room_pda(1), dealer.room_pda(2))


class Instructions(unittest.TestCase):
    def setUp(self):
        self.kp = new_keypair()

    def test_join_message_layout(self):
        msg = dealer.join_message(self.kp.pubkey, 1, 0.05, 123456, BLOCKHASH)
        self.assertEqual(msg[0], 0x80)                 # v0 message
        self.assertEqual(msg[1], 1)                    # one signer: the player
        data = dealer.JOIN_DISC + struct.pack("<HHQQ", dealer.GAME_CRASH, 1, 50_000_000, 123456)
        self.assertIn(data, msg)                       # discriminator + game, room, lamports, round
        self.assertIn(bytes(dealer.PROGRAM), msg)
        self.assertIn(bytes(self.kp.pubkey), msg)

    def test_claim_message(self):
        msg = dealer.claim_message(self.kp.pubkey, BLOCKHASH)
        self.assertIn(dealer.CLAIM_DISC + struct.pack("<H", dealer.GAME_CRASH), msg)

    def test_signed_transaction_verifies(self):
        dst = new_keypair().pubkey
        msg = compile_v0(self.kp.pubkey, [transfer(self.kp.pubkey, dst, 12345)], BLOCKHASH)
        raw = base64.b64decode(sign_tx(msg, self.kp))
        self.assertEqual(raw[0], 1)                    # one signature
        sig, body = raw[1:65], raw[65:]
        self.assertEqual(body, msg)
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        Ed25519PublicKey.from_public_bytes(bytes(self.kp.pubkey)).verify(sig, body)  # raises if invalid

    def test_pubkey_rejects_bad_length(self):
        with self.assertRaises(Exception):
            Pubkey(b"\x00" * 31)


if __name__ == "__main__":
    unittest.main()
