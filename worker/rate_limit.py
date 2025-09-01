# worker/rate_limit.py
import os, time, hashlib, random
import redis

# --- Config ---
REDIS_URL = (
    os.getenv("REDIS_URL")
    or os.getenv("CELERY_BROKER_URL")
    or "redis://redis:6379/1"   # ค่าเริ่มต้น: ใช้ DB 1 แยกจาก Celery result/broker
)
MAX_CONCURRENCY = int(os.getenv("SCRAPE_CONCURRENCY_PER_DOMAIN", "2"))
RATE_PER_SEC     = float(os.getenv("SCRAPE_RATE_PER_DOMAIN", "1"))
MAX_TOKENS       = float(os.getenv("SCRAPE_BUCKET_MAX_TOKENS", "5"))   # ขนาดถังสูงสุด
KEY_TTL_SECONDS  = int(os.getenv("SCRAPE_KEY_TTL_SECONDS", "3600"))     # ป้องกันคีย์ค้าง
SLEEP_BASE       = 0.15  # หน่วงเล็กน้อยตอนรอ
SLEEP_JITTER     = 0.15

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

def _keys(domain: str):
    d = (domain or "").strip().lower()
    h = hashlib.sha1(d.encode("utf-8")).hexdigest()[:8]
    prefix = f"dom:{h}"
    return f"{prefix}:tokens", f"{prefix}:updated", f"{prefix}:inflight"

# Lua script: refill + check + reserve (atomic)
# KEYS: [tokens_key, ts_key, inflight_key]
# ARGV: [now, rate_per_sec, max_tokens, max_concurrency, ttl]
_LUA_ACQUIRE = """
local tokens_key    = KEYS[1]
local ts_key        = KEYS[2]
local inflight_key  = KEYS[3]

local now           = tonumber(ARGV[1])
local rate          = tonumber(ARGV[2])
local max_tokens    = tonumber(ARGV[3])
local max_conc      = tonumber(ARGV[4])
local ttl           = tonumber(ARGV[5])

local tokens   = tonumber(redis.call('GET', tokens_key))
local last     = tonumber(redis.call('GET', ts_key))
local inflight = tonumber(redis.call('GET', inflight_key))

if tokens == nil then tokens = 1.0 end
if last   == nil then last   = now  end
if inflight == nil then inflight = 0 end

-- refill
local elapsed = now - last
if elapsed < 0 then elapsed = 0 end
tokens = tokens + (elapsed * rate)
if tokens > max_tokens then tokens = max_tokens end

-- check quota & concurrency
if tokens >= 1.0 and inflight < max_conc then
  tokens   = tokens - 1.0
  inflight = inflight + 1
  redis.call('SET', tokens_key, tokens, 'EX', ttl)
  redis.call('SET', ts_key, now, 'EX', ttl)
  redis.call('SET', inflight_key, inflight, 'EX', ttl)
  return 1
else
  redis.call('SET', tokens_key, tokens, 'EX', ttl)
  redis.call('SET', ts_key, now, 'EX', ttl)
  redis.call('SET', inflight_key, inflight, 'EX', ttl)
  return 0
end
"""

# Lua script: release inflight (ไม่ให้ต่ำกว่า 0)
# KEYS: [inflight_key]
# ARGV: [ttl]
_LUA_RELEASE = """
local inflight_key = KEYS[1]
local ttl = tonumber(ARGV[1])

local inflight = tonumber(redis.call('GET', inflight_key))
if inflight == nil then inflight = 0 end
if inflight > 0 then
  inflight = inflight - 1
end
redis.call('SET', inflight_key, inflight, 'EX', ttl)
return inflight
"""

# cache sha
_acquire_sha = None
_release_sha = None

def _load_scripts():
    global _acquire_sha, _release_sha
    if _acquire_sha is None:
        _acquire_sha = r.script_load(_LUA_ACQUIRE)
    if _release_sha is None:
        _release_sha = r.script_load(_LUA_RELEASE)

def acquire(domain: str, timeout=60):
    """
    พยายามจองโควตา (1 token) + เพิ่ม inflight สำหรับโดเมน
    return True ถ้าจองได้ภายใน timeout, False ถ้ารอจนหมดเวลาแล้วยังไม่ได้
    """
    tokens_key, ts_key, inflight_key = _keys(domain)
    deadline = time.time() + timeout
    _load_scripts()

    while time.time() < deadline:
        now = time.time()
        try:
            ok = r.evalsha(
                _acquire_sha,
                3, tokens_key, ts_key, inflight_key,
                now, RATE_PER_SEC, MAX_TOKENS, MAX_CONCURRENCY, KEY_TTL_SECONDS
            )
        except redis.exceptions.ResponseError:
            # sha หาย/รีสตาร์ท redis → load ใหม่แล้วลองอีกครั้ง
            _load_scripts()
            ok = r.evalsha(
                _acquire_sha,
                3, tokens_key, ts_key, inflight_key,
                now, RATE_PER_SEC, MAX_TOKENS, MAX_CONCURRENCY, KEY_TTL_SECONDS
            )

        if int(ok) == 1:
            return True

        # ยังไม่ได้คิว → รอสักครู่ (มี jitter)
        time.sleep(SLEEP_BASE + random.random()*SLEEP_JITTER)

    return False

def release(domain: str):
    """
    คืน inflight สำหรับโดเมน (ไม่ให้ติดลบ) และต่ออายุคีย์
    """
    _, _, inflight_key = _keys(domain)
    _load_scripts()
    try:
        r.evalsha(_release_sha, 1, inflight_key, KEY_TTL_SECONDS)
    except redis.exceptions.ResponseError:
        _load_scripts()
        r.evalsha(_release_sha, 1, inflight_key, KEY_TTL_SECONDS)
