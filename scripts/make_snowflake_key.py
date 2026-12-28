"""Create a key pair for the Snowflake service user. The private key stays outside the repo."""
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

KEY_FILE = Path(r"F:\dev\keys\capstone_snowflake.p8")

if KEY_FILE.exists():
    raise SystemExit(f"{KEY_FILE} already exists, nothing changed")

key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
KEY_FILE.parent.mkdir(parents=True, exist_ok=True)
KEY_FILE.write_bytes(
    key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
)
public_pem = key.public_key().public_bytes(
    serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
).decode()
print("Private key saved to", KEY_FILE)
print("Public key for Snowflake (one line):")
print("".join(public_pem.splitlines()[1:-1]))