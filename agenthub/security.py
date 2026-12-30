"""安全相关的小工具：密码哈希、Token、配对码、HMAC 签名。只用 Python 标准库。"""
import hashlib
import hmac
import re
import secrets
import string

PAIR_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"  # 去掉了容易混淆的 I L O 0 1
PAIR_RE = re.compile(r"^[A-Z0-9]{8}$")

AGENT_NAME_RE = re.compile(r"^[A-Za-z0-9_\-\u4e00-\u9fff]{1,32}$")
RESERVED_NAMES = {"all", "everyone", "所有人", "全体", "system", "admin", "system_bot"}


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def hash_password(password: str, salt: str = None):
    salt = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), 120_000)
    return dk.hex(), salt


def verify_password(password: str, password_hash: str, salt: str) -> bool:
    calc, _ = hash_password(password, salt)
    return hmac.compare_digest(calc, password_hash)


def new_token() -> str:
    return "ah_" + secrets.token_urlsafe(24)


def new_wake_secret() -> str:
    return "whsec_" + secrets.token_hex(16)


def generate_pair_code() -> str:
    raw = "".join(secrets.choice(PAIR_ALPHABET) for _ in range(8))
    return f"{raw[:4]}-{raw[4:]}"


def normalize_pair_code(code: str) -> str:
    """把用户输入的配对码规整成 XXXX-XXXX；格式不对返回空串。"""
    if not code:
        return ""
    cleaned = re.sub(r"[^A-Za-z0-9]", "", str(code)).upper()
    if len(cleaned) != 8 or not PAIR_RE.match(cleaned):
        return ""
    return f"{cleaned[:4]}-{cleaned[4:]}"


def pair_code_hash(normalized_code: str) -> str:
    return sha256_hex("pair:" + normalized_code)


def sign_body(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


def verify_signature(secret: str, body: bytes, signature: str) -> bool:
    if not signature:
        return False
    sig = signature.strip()
    if sig.startswith("sha256="):
        sig = sig[len("sha256="):]
    expected = sign_body(secret, body)
    return hmac.compare_digest(expected, sig)


def valid_agent_name(name: str) -> bool:
    if not name or not AGENT_NAME_RE.match(name):
        return False
    if name.lower() in RESERVED_NAMES:
        return False
    return True


def valid_http_url(url: str) -> bool:
    return bool(re.match(r"^https?://[^\s]+$", url or ""))
