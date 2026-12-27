import os


def _flag(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes")


DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tomato:tomato@localhost:5432/tomato")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DB_POOL = int(os.getenv("DB_POOL", "10"))

JWT_SECRET = os.getenv("JWT_SECRET", "dev-only-secret-change-me-in-production-0000")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
WEBHOOK_TOLERANCE_S = 300

ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "admin@tomato.dev")
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "")

EVAL_ENABLED = _flag("EVAL_ENABLED", "false")
SERVERLESS = bool(os.getenv("VERCEL"))  # no background tasks: dispatch runs inline and from a cron
RUN_WORKER = _flag("RUN_WORKER", "true") and not SERVERLESS
BATCHING = _flag("BATCHING", "true")

OFFER_TTL_S = int(os.getenv("OFFER_TTL_SECONDS", "30"))
OFFLINE_AFTER_S = int(os.getenv("OFFLINE_AFTER_SECONDS", "60"))
RADIUS_KM = float(os.getenv("DISPATCH_RADIUS_KM", "5"))
# a rider who let an offer expire is skipped for this order for this long
RETRY_COOLDOWN_S = int(os.getenv("RETRY_COOLDOWN_SECONDS", "90"))

LLM_BASE_URL = os.getenv("LLM_BASE_URL", "https://api.groq.com/openai/v1")
LLM_API_KEY = os.getenv("LLM_API_KEY", "")
LLM_MODEL = os.getenv("LLM_MODEL", "openai/gpt-oss-20b")
