import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
# Use cryptography==40.0.2

KEY_SIZE = 32
NONCE_SIZE = 12
TAG_SIZE = 16

SECURITY_OVERHEAD = NONCE_SIZE + TAG_SIZE

class SecurityError(Exception):
    """Raised when payload security validation fails."""
    pass

def generate_key() -> bytes:
    """Generate a random 256-bit AES key."""
    return AESGCM.generate_key(bit_length=256)

def encrypt_payload(
    payload: bytes,
    key: bytes,
    aad: bytes = None
) -> bytes:
    """Encrypt and authenticate a payload."""

    if len(key) != KEY_SIZE:
        raise SecurityError("Invalid key size")

    nonce = os.urandom(NONCE_SIZE)

    aesgcm = AESGCM(key)

    ciphertext = aesgcm.encrypt(
        nonce,
        payload,
        aad
    )

    return nonce + ciphertext

def decrypt_payload(
    encrypted_payload: bytes,
    key: bytes,
    aad: bytes = None
) -> bytes:
    """Verify and decrypt an encrypted payload."""

    if len(key) != KEY_SIZE:
        raise SecurityError("Invalid key size")

    if len(encrypted_payload) < SECURITY_OVERHEAD:
        raise SecurityError("Invalid encrypted payload size")

    nonce = encrypted_payload[:NONCE_SIZE]

    ciphertext = encrypted_payload[NONCE_SIZE:]

    aesgcm = AESGCM(key)

    try:
        return aesgcm.decrypt(
            nonce,
            ciphertext,
            aad
        )

    except InvalidTag as exc:
        raise SecurityError("Payload authentication failed") from exc