"""
Kalshi request signing.

Each request carries three headers: KALSHI-ACCESS-KEY (key ID), KALSHI-ACCESS-TIMESTAMP (ms)
and KALSHI-ACCESS-SIGNATURE (base64). The signed message is timestamp_ms + METHOD + path,
where path includes the /trade-api/v2 prefix and excludes the query string. RSA keys sign
with PSS/SHA-256, salt length = digest length; Ed25519 keys sign the message directly.
The WebSocket handshake is signed as GET /trade-api/ws/v2. (docs.kalshi.com, 2026-09-29)

Credentials live in .envs/ (gitignored), never in code:
  .envs/api_key_id       - the key ID shown when the key was created
  .envs/private_key.pem  - the private key, chmod 600
"""
import base64
import stat
import time
from pathlib import Path
from urllib.parse import urlsplit

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa


def load_credentials(envs_dir: Path) -> tuple[str, object]:
    key_id = (envs_dir / "api_key_id").read_text().strip()
    pem_path = envs_dir / "private_key.pem"
    mode = pem_path.stat().st_mode
    if mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise PermissionError(
            f"{pem_path} is readable by group/others (mode {oct(mode & 0o777)}); chmod 600 it"
        )
    private_key = serialization.load_pem_private_key(pem_path.read_bytes(), password=None)
    if not isinstance(private_key, (rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey)):
        raise TypeError(f"unsupported key type {type(private_key).__name__}")
    return key_id, private_key


class Signer:
    def __init__(self, key_id: str, private_key, clock_ms=lambda: int(time.time() * 1000)):
        self.key_id = key_id
        self._key = private_key
        self._clock_ms = clock_ms

    def sign(self, message: bytes) -> bytes:
        if isinstance(self._key, ed25519.Ed25519PrivateKey):
            return self._key.sign(message)
        return self._key.sign(
            message,
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )

    def headers(self, method: str, path: str) -> dict:
        """`path` is the full URL path (e.g. /trade-api/v2/markets); any query string is dropped."""
        path = urlsplit(path).path
        ts = str(self._clock_ms())
        signature = self.sign((ts + method.upper() + path).encode("utf-8"))
        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-TIMESTAMP": ts,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("ascii"),
        }
