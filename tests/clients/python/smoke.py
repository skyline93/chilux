import os
import sys

import redis


def main() -> int:
    host = os.environ.get("CHILUX_HOST", "127.0.0.1")
    port = int(os.environ.get("CHILUX_PORT", "6379"))

    r = redis.Redis(host=host, port=port, socket_timeout=5, decode_responses=True)
    assert r.ping() is True

    prefix = "chilux:smoke:python:"
    r.delete(prefix + "k1", prefix + "k2", prefix + "counter")
    assert r.set(prefix + "k1", "value", ex=60) is True
    assert r.get(prefix + "k1") == "value"
    ttl = r.ttl(prefix + "k1")
    assert 0 < ttl <= 60, f"unexpected ttl {ttl}"
    assert r.incr(prefix + "counter") == 1
    assert r.incr(prefix + "counter") == 2
    assert r.append(prefix + "k1", "!") == 6
    assert r.strlen(prefix + "k1") == 6
    assert r.set(prefix + "k2", "second") is True
    assert r.mget(prefix + "k1", prefix + "k2") == ["value!", "second"]
    assert r.type(prefix + "k1") == "string"
    assert r.exists(prefix + "k1", prefix + "k2") == 2

    info = r.info()
    assert "redis_version" in info and "chilux_version" in info

    keys = set()
    for key in r.scan_iter(match=prefix + "*", count=10):
        keys.add(key)
    assert prefix + "k1" in keys and prefix + "counter" in keys, keys

    pipe = r.pipeline(transaction=False)
    pipe.set(prefix + "k2", "pipelineset")
    pipe.get(prefix + "k2")
    assert pipe.execute() == [True, "pipelineset"]

    assert r.delete(prefix + "k1", prefix + "k2", prefix + "counter") == 3

    # RESP3 handshake through the client library.
    r3 = redis.Redis(
        host=host, port=port, socket_timeout=5, decode_responses=True, protocol=3
    )
    assert r3.ping() is True
    assert r3.set(prefix + "v3", "ok") is True
    assert r3.get(prefix + "v3") == "ok"
    r3.delete(prefix + "v3")
    r3.close()
    r.close()

    print(f"python (redis-py {redis.__version__}): ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
