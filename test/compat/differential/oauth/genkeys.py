"""Writes the signing keys of the OAuth 2 differential test: private keys
for the test client, public keys (PEM) for the brokers."""
import os
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa

out = "/keys"
if os.path.exists(f"{out}/rsa.pem"):
    # Brokers already running read these at startup: keep them.
    raise SystemExit(0)
keys = {
    "rsa": rsa.generate_private_key(public_exponent=65537, key_size=2048),
    "rsa-other": rsa.generate_private_key(public_exponent=65537, key_size=2048),
    "ec": ec.generate_private_key(ec.SECP256R1()),
    "ed": ed25519.Ed25519PrivateKey.generate(),
}
for name, key in keys.items():
    with open(f"{out}/{name}.key", "wb") as f:
        f.write(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                  serialization.NoEncryption()))
    with open(f"{out}/{name}.pem", "wb") as f:
        f.write(key.public_key().public_bytes(serialization.Encoding.PEM,
                                              serialization.PublicFormat.SubjectPublicKeyInfo))
for name in os.listdir(out):
    os.chmod(f"{out}/{name}", 0o644)
print("keys written")
