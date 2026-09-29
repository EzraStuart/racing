import base64
import os

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

from recorder.auth import Signer, load_credentials


def rsa_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def test_rsa_signature_verifies_over_path_without_query():
    key = rsa_key()
    h = Signer("kid", key, clock_ms=lambda: 1700000000123).headers("GET", "/trade-api/v2/markets?limit=5")
    assert h["KALSHI-ACCESS-KEY"] == "kid"
    assert h["KALSHI-ACCESS-TIMESTAMP"] == "1700000000123"
    key.public_key().verify(
        base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]),
        b"1700000000123GET/trade-api/v2/markets",
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )


def test_ed25519_signature_verifies():
    key = ed25519.Ed25519PrivateKey.generate()
    h = Signer("kid", key, clock_ms=lambda: 42).headers("get", "/trade-api/ws/v2")
    key.public_key().verify(base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]), b"42GET/trade-api/ws/v2")


def _write_creds(d, mode):
    d.mkdir()
    (d / "api_key_id").write_text("kid\n")
    pem = d / "private_key.pem"
    pem.write_bytes(rsa_key().private_bytes(serialization.Encoding.PEM,
                                            serialization.PrivateFormat.PKCS8,
                                            serialization.NoEncryption()))
    os.chmod(pem, mode)


def test_load_credentials_ok(tmp_path):
    _write_creds(tmp_path / "e", 0o600)
    key_id, key = load_credentials(tmp_path / "e")
    assert key_id == "kid" and isinstance(key, rsa.RSAPrivateKey)


def test_load_credentials_refuses_readable_key(tmp_path):
    _write_creds(tmp_path / "e", 0o644)
    with pytest.raises(PermissionError):
        load_credentials(tmp_path / "e")
