"""Password hashing and the rules the API enforces before it touches the database."""

import hashlib
import hmac
import os
import re

_ITERATIONS = 200_000


def hash_password(password: str) -> str:
    salt = os.urandom(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, _ITERATIONS)
    return f"pbkdf2_sha256${_ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algorithm, rounds, salt_hex, digest_hex = stored.split("$", 3)
        if algorithm != "pbkdf2_sha256":
            return False
        digest = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), bytes.fromhex(salt_hex), int(rounds)
        )
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(digest.hex(), digest_hex)


def password_problems(password: str) -> list[str]:
    """Why a new password is rejected. Empty means it is acceptable."""
    problems: list[str] = []
    if len(password) < 12:
        problems.append("use at least 12 characters")
    if not re.search(r"[A-Z]", password):
        problems.append("include an uppercase letter")
    if not re.search(r"[a-z]", password):
        problems.append("include a lowercase letter")
    if not re.search(r"[0-9]", password):
        problems.append("include a digit")
    return problems


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()
