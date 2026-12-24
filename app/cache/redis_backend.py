import json
import math
import queue
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import redis


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlng / 2.0) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


class Subscription:
    """Thread-safe wrapper around a Redis Pub/Sub channel subscription."""

    def __init__(self, channel: str, q: "queue.Queue[Dict[str, Any]]", unsubscribe_cb):
        self.channel = channel
        self._q = q
        self._unsubscribe_cb = unsubscribe_cb
        self._closed = False

    def get(self, timeout: float = 15.0) -> Optional[Dict[str, Any]]:
        if self._closed:
            return None
        try:
            return self._q.get(timeout=timeout)
        except queue.Empty:
            return None

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._unsubscribe_cb()


_PROMOTE_DELAYED_LUA = """
local delayed_key = KEYS[1]
local queue_key = KEYS[2]
local now_ts = tonumber(ARGV[1])
local items = redis.call('ZRANGEBYSCORE', delayed_key, '-inf', now_ts, 'LIMIT', 0, 100)
if #items == 0 then
    return 0
end
for _, item in ipairs(items) do
    redis.call('ZREM', delayed_key, item)
    redis.call('LPUSH', queue_key, item)
end
return #items
"""

_RATE_LIMIT_LUA = """
local key = KEYS[1]
local now_ts = tonumber(ARGV[1])
local window_sec = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]
local cutoff = now_ts - window_sec

redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
local count = redis.call('ZCARD', key)
if count >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local reset_at = math.floor(now_ts + window_sec) + 1
    if oldest and #oldest >= 2 then
        reset_at = math.floor(tonumber(oldest[2]) + window_sec) + 1
    end
    return {0, 0, reset_at}
end

redis.call('ZADD', key, now_ts, member)
redis.call('EXPIRE', key, window_sec + 5)
local remaining = limit - count - 1
if remaining < 0 then remaining = 0 end
local reset_at = math.floor(now_ts + window_sec) + 1
return {1, remaining, reset_at}
"""


class RedisBackend:
    """
    Production Redis backend powering:
      - High-frequency rider GPS pings (pipelined GEOADD + ZADD + HSET)
      - O(log N) spatial nearest-rider search (GEOSEARCH)
      - 60-second silent rider pruning (ZRANGEBYSCORE + ZREM)
      - Async dispatch queue (LPUSH / BRPOP) + atomic Lua delayed retry ZSET
      - Live SSE tracking fanout (PUBLISH / SUBSCRIBE)
      - Atomic Lua sliding-window rate limiting
    """

    backend_name = "redis"

    GEO_KEY = "tomato:riders:geo"
    LAST_SEEN_KEY = "tomato:riders:last_seen"
    DISPATCH_QUEUE_KEY = "tomato:dispatch:queue"
    DISPATCH_DELAYED_KEY = "tomato:dispatch:delayed"

    def __init__(self, redis_url: str, max_connections: int = 128, connect_retries: int = 15):
        if not redis_url:
            raise ValueError("REDIS_URL is required (e.g. redis://redis:6379/0)")
        self.redis_url = redis_url
        self._pool = redis.ConnectionPool.from_url(
            redis_url,
            max_connections=max_connections,
            decode_responses=True,
            socket_timeout=10.0,
            socket_connect_timeout=5.0,
            health_check_interval=30,
        )
        self._client = redis.Redis(connection_pool=self._pool)

        last_err: Optional[Exception] = None
        for attempt in range(max(1, connect_retries)):
            try:
                self._client.ping()
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                if attempt < connect_retries - 1:
                    time.sleep(1.0)
        if last_err is not None:
            raise RuntimeError(f"Failed to connect to Redis at '{redis_url}': {last_err}") from last_err

        self._promote_script = self._client.register_script(_PROMOTE_DELAYED_LUA)
        self._rate_limit_script = self._client.register_script(_RATE_LIMIT_LUA)

    def ping(self) -> bool:
        return bool(self._client.ping())

    def update_rider_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        timestamp: float,
        speed_kmh: Optional[float] = None,
        heading: Optional[float] = None,
    ) -> None:
        pipe = self._client.pipeline(transaction=False)
        pipe.geoadd(self.GEO_KEY, (lng, lat, rider_id))
        pipe.zadd(self.LAST_SEEN_KEY, {rider_id: timestamp})
        meta = {
            "lat": str(lat),
            "lng": str(lng),
            "updated_at": str(timestamp),
            "speed_kmh": "" if speed_kmh is None else str(speed_kmh),
            "heading": "" if heading is None else str(heading),
        }
        pipe.hset(f"tomato:rider:meta:{rider_id}", mapping=meta)
        pipe.expire(f"tomato:rider:meta:{rider_id}", 3600)
        pipe.execute()

    def get_rider_location(self, rider_id: str) -> Optional[Dict[str, Any]]:
        raw = self._client.hgetall(f"tomato:rider:meta:{rider_id}")
        if not raw or "lat" not in raw:
            return None
        return {
            "lat": float(raw["lat"]),
            "lng": float(raw["lng"]),
            "updated_at": float(raw["updated_at"]),
            "speed_kmh": float(raw["speed_kmh"]) if raw.get("speed_kmh") else None,
            "heading": float(raw["heading"]) if raw.get("heading") else None,
        }

    def get_rider_last_seen(self, rider_id: str) -> Optional[float]:
        score = self._client.zscore(self.LAST_SEEN_KEY, rider_id)
        return float(score) if score is not None else None

    def get_riders_last_seen(self, rider_ids: List[str]) -> Dict[str, Optional[float]]:
        if not rider_ids:
            return {}
        scores = self._client.zmscore(self.LAST_SEEN_KEY, rider_ids)
        return {
            rid: (float(score) if score is not None else None)
            for rid, score in zip(rider_ids, scores)
        }

    def search_nearby_riders(
        self, lat: float, lng: float, radius_km: float, limit: int = 150
    ) -> List[Tuple[str, float, float, float]]:
        rows = self._client.geosearch(
            self.GEO_KEY,
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            count=limit,
            withdist=True,
            withcoord=True,
        )
        results: List[Tuple[str, float, float, float]] = []
        for member, dist, (rlng, rlat) in rows:
            results.append((str(member), float(dist), float(rlat), float(rlng)))
        return results

    def prune_offline_riders(self, cutoff_timestamp: float) -> List[str]:
        stale = self._client.zrangebyscore(self.LAST_SEEN_KEY, "-inf", cutoff_timestamp)
        if not stale:
            return []
        pipe = self._client.pipeline(transaction=False)
        pipe.zrem(self.GEO_KEY, *stale)
        pipe.zrem(self.LAST_SEEN_KEY, *stale)
        pipe.execute()
        return list(stale)

    def get_online_rider_count(self, cutoff_timestamp: float) -> int:
        return int(self._client.zcount(self.LAST_SEEN_KEY, cutoff_timestamp, "+inf"))

    def add_rider_active_order(self, rider_id: str, order_id: str) -> None:
        self._client.sadd(f"tomato:rider:orders:{rider_id}", order_id)

    def remove_rider_active_order(self, rider_id: str, order_id: str) -> None:
        self._client.srem(f"tomato:rider:orders:{rider_id}", order_id)

    def get_rider_active_orders(self, rider_id: str) -> List[str]:
        return list(self._client.smembers(f"tomato:rider:orders:{rider_id}"))

    def enqueue_dispatch(self, payload: Dict[str, Any]) -> None:
        self._client.lpush(self.DISPATCH_QUEUE_KEY, json.dumps(payload, separators=(",", ":")))

    def enqueue_dispatch_delayed(self, payload: Dict[str, Any], ready_at: float) -> None:
        self._client.zadd(self.DISPATCH_DELAYED_KEY, {json.dumps(payload, separators=(",", ":")): ready_at})

    def move_due_delayed_dispatches(self, now: float) -> int:
        return int(self._promote_script(keys=[self.DISPATCH_DELAYED_KEY, self.DISPATCH_QUEUE_KEY], args=[now]))

    def dequeue_dispatch(self, timeout: int = 5) -> Optional[Dict[str, Any]]:
        res = self._client.brpop(self.DISPATCH_QUEUE_KEY, timeout=max(1, int(timeout)))
        if not res:
            return None
        return json.loads(res[1])

    def dispatch_queue_depth(self) -> int:
        return int(self._client.llen(self.DISPATCH_QUEUE_KEY))

    def publish(self, channel: str, message: Dict[str, Any]) -> int:
        return int(self._client.publish(channel, json.dumps(message, separators=(",", ":"))))

    def subscribe(self, channel: str) -> Subscription:
        q: "queue.Queue[Dict[str, Any]]" = queue.Queue(maxsize=256)
        pubsub = self._client.pubsub(ignore_subscribe_messages=True)
        pubsub.subscribe(channel)
        stop_flag = threading.Event()

        def _reader():
            while not stop_flag.is_set():
                try:
                    msg = pubsub.get_message(timeout=0.5)
                    if msg and msg.get("type") == "message":
                        q.put_nowait(json.loads(msg["data"]))
                except queue.Full:
                    pass
                except Exception:
                    if stop_flag.is_set():
                        break
                    time.sleep(0.1)

        t = threading.Thread(target=_reader, name=f"sse-sub-{channel[-12:]}", daemon=True)
        t.start()

        def _unsub():
            stop_flag.set()
            try:
                pubsub.unsubscribe(channel)
                pubsub.close()
            except Exception:
                pass

        return Subscription(channel, q, _unsub)

    def check_rate_limit(self, key: str, limit: int, window_seconds: int = 60) -> Tuple[bool, int, int]:
        now = time.time()
        rk = f"tomato:rl:{key}"
        member = f"{now:.6f}:{time.time_ns()}"
        allowed, remaining, reset_at = self._rate_limit_script(
            keys=[rk],
            args=[now, window_seconds, limit, member],
        )
        return bool(int(allowed)), int(remaining), int(reset_at)

    def close(self) -> None:
        try:
            self._pool.disconnect()
        except Exception:
            pass
