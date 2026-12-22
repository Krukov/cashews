from __future__ import annotations

import asyncio
import contextlib
import time

import pytest
import redis

from cashews import Cache
from cashews.backends.memory import Memory

pytestmark = [pytest.mark.asyncio, pytest.mark.redis]


@pytest.fixture(name="create_cache", params=[2, 3], ids=["resp2", "resp3"])
def _create_cache(request, redis_dsn, backend_factory):
    from cashews.backends.redis.client_side import BcastClientSide

    if int(redis.__version__.split(".")[0]) < 5:
        if request.param == 3:
            pytest.skip("redis-py < 5 has no RESP3 support")
        kwargs = {}
    else:
        kwargs = {"protocol": request.param}

    async def call(local_cache=None):
        backend = backend_factory(BcastClientSide, redis_dsn, local_cache=local_cache, **kwargs)
        await backend.init()
        await backend.clear()
        return backend

    return call


async def test_set_get_bcast(create_cache):
    cachef_local = Memory()
    cachef = await create_cache(cachef_local)
    caches_local = Memory()
    caches = await create_cache(caches_local)

    await cachef.set("cashews", b"value", expire=0.5)
    await asyncio.sleep(0.1)  # skip init signal about invalidation
    assert await cachef.get("cashews") == b"value"
    assert await caches.get("cashews") == b"value"
    assert await cachef_local.get("cashews") == b"value"
    assert await caches_local.get("cashews") == b"value"
    await asyncio.sleep(1)
    assert await cachef_local.get("cashews") is None
    assert await caches_local.get("cashews") is None
    assert await caches.get("cashews") is None

    await caches.close()
    await cachef.close()


async def test_set_none_bcast(create_cache):
    cachef_local = Memory()
    cachef = await create_cache(cachef_local)
    caches_local = Memory()
    caches = await create_cache(caches_local)

    assert await caches.get("key") is None
    assert not await caches.exists("key")
    assert await caches_local.exists("key")
    assert await caches.get("key") is None

    await cachef.set("key", "val", expire=10000)
    await asyncio.sleep(0.2)  # skip init signal about invalidation
    assert await cachef.exists("key")
    assert await cachef_local.exists("key")

    assert await caches.get("key") == "val"
    assert await caches.exists("key")
    assert await caches_local.exists("key")

    await caches.close()
    await cachef.close()


async def test_del_bcast(create_cache):
    cachef_local = Memory()
    cachef = await create_cache(cachef_local)
    caches_local = Memory()
    caches = await create_cache(caches_local)

    await cachef.set("key", b"value")
    await asyncio.sleep(1)  # skip init signal about invalidation

    assert await cachef.get("key") == b"value"
    assert await caches.get("key") == b"value"
    await cachef.delete("key")
    await asyncio.sleep(1)  # skip init signal about invalidation
    assert await caches.get("key") is None

    await caches.close()
    await cachef.close()


async def test_rewrite_bcast(create_cache):
    cachef_local = Memory()
    cachef = await create_cache(cachef_local)
    caches_local = Memory()
    caches = await create_cache(caches_local)

    await cachef.set("key", b"value")
    await asyncio.sleep(0.1)  # skip init signal about invalidation

    assert await cachef.get("key") == b"value"
    assert await caches.get("key") == b"value"

    await caches.set("key", b"new", expire=0.5)
    await asyncio.sleep(0.1)  # skip init signal about invalidation

    assert await cachef.get("key") == b"new"

    await asyncio.sleep(0.5)
    assert await caches.get("key") is None
    assert await cachef.get("key") is None

    assert await cachef.incr("key") == 1
    assert await caches.incr("key") == 2

    await caches.close()
    await cachef.close()


async def test_set_not_exist_rejected_by_redis(create_cache):
    winner = await create_cache(Memory())
    loser_local = Memory()
    loser = await create_cache(loser_local)

    assert await winner.set("key", "real", exist=False)
    await asyncio.sleep(0.1)  # skip init signal about invalidation

    assert not await loser.set("key", "rejected", exist=False)
    assert await loser_local.get("key") is None
    assert await loser.get("key") == "real"
    assert await winner.get("key") == "real"

    await loser.close()
    await winner.close()


async def test_set_not_exist_rejected_with_local_miss(create_cache):
    from cashews.backends.redis.client_side import _empty_in_redis

    winner = await create_cache(Memory())
    loser_local = Memory()
    loser = await create_cache(loser_local)

    assert await winner.set("key", "real")
    await asyncio.sleep(0.1)  # skip init signal about invalidation
    await loser_local.set("key", _empty_in_redis)  # the invalidation has not been processed yet

    assert not await loser.set("key", "rejected", exist=False)
    assert await loser.get("key") == "real"

    await loser.close()
    await winner.close()


async def test_set_exist_rejected_by_redis(create_cache):
    local = Memory()
    cache = await create_cache(local)
    await asyncio.sleep(0.1)  # skip init signal about invalidation
    await local.set("key", "stale")  # the key is already gone from redis

    assert not await cache.set("key", "rejected", exist=True)
    assert await local.get("key") is None
    assert await cache.get("key") is None

    await cache.close()


async def test_simple_cmd_bcast_many(create_cache):
    from cashews.backends.redis.client_side import _empty_in_redis

    local = Memory()
    cache = await create_cache(local)
    await cache.set("key:1", "test")
    await cache.set("key:2", "test2")

    await cache.get("key:1")
    assert await local.get("key:1") == "test"

    assert await cache.get_many("key:1", "key:2", "key:3") == ("test", "test2", None)
    assert await local.get("key:2") == "test2"
    assert await local.get("key:3") is _empty_in_redis

    async for key in cache.scan("key:*"):
        assert key in ("key:1", "key:2")
        break
    else:
        raise AssertionError()

    async for key, value in cache.get_match("key:*"):
        assert key in ("key:1", "key:2")
        assert value in ("test", "test2")
        break
    else:
        raise AssertionError()

    await local.clear()

    assert await cache.get_many("key:1", "key:3") == ("test", None)

    async for key in cache.scan("key:*"):
        assert key in ("key:1", "key:2")

    async for key, value in cache.get_match("key:*"):
        assert key in ("key:1", "key:2")
        assert value in ("test", "test2")

    assert await local.get("key:1") == "test"

    await cache.delete_match("key:*")
    assert await cache.get("key:1") is None
    assert await local.get("key:1") is _empty_in_redis

    async for _ in cache.scan("key:*"):
        raise AssertionError()

    async for _ in cache.get_match("key:*"):
        raise AssertionError()

    await cache.close()


@pytest.mark.parametrize("client_side_listen_timeout", [None, 0.1])
async def test_unsafe_redis_down(client_side_listen_timeout: float | None):
    from cashews.backends.redis.client_side import BcastClientSide

    cache = BcastClientSide(
        client_side_listen_timeout=client_side_listen_timeout,
        suppress=False,
        address="redis://localhost:9223",
    )

    init_start = time.time()
    with pytest.raises(asyncio.TimeoutError):
        await cache.init()
    init_end = time.time()

    if client_side_listen_timeout is None:
        # defaults to socket_timeout, which defaults to 1.0
        client_side_listen_timeout = 1.0

    assert client_side_listen_timeout <= init_end - init_start <= client_side_listen_timeout * 5

    with contextlib.suppress(asyncio.CancelledError):
        await cache.close()


async def test_safe_redis_down():
    from cashews.backends.redis.client_side import BcastClientSide

    cache = BcastClientSide(address="redis://localhost:9223")

    await cache.init()

    with contextlib.suppress(asyncio.CancelledError):
        await cache.close()


async def test_listener_reconnects_without_leaking_connections(redis_dsn, backend_factory, monkeypatch):
    from redis.asyncio import Redis as RedisClient

    from cashews.backends.redis import client_side

    monkeypatch.setattr(client_side, "_RECONNECT_WAIT", 0.1)
    name = "cashews-listener-leak-test"
    # if each reconnect leaks a connection, this pool runs out on the second reconnect
    backend = backend_factory(client_side.BcastClientSide, redis_dsn, client_name=name, max_connections=2)
    await backend.init()
    admin = RedisClient.from_url(redis_dsn)

    async def wait_for_new_listener(old_id=None):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            for client in await admin.client_list(_type="pubsub"):
                # "t": key tracking is on, so this is a working listener and not a stale pubsub
                if client["name"] == name and "t" in client["flags"] and client["id"] != old_id:
                    return client["id"]
            await asyncio.sleep(0.05)
        pytest.fail("the listener did not reconnect")

    listener_id = await wait_for_new_listener()
    for _ in range(3):
        await admin.client_kill_filter(_id=listener_id)
        listener_id = await wait_for_new_listener(listener_id)

    await admin.close()
    await backend.close()


async def test_set_get_mem_overload(create_cache):
    cache = await create_cache(Memory(size=1))

    assert await cache.set("key1", "test")
    assert await cache.set("key2", "test")
    assert await cache.set("key1", "test2")

    assert await cache.get("key1", "test2")
    assert await cache.set("key2", "test")

    await cache.close()


async def test_set_tag_get(create_cache):
    backend = await create_cache()
    cache = Cache()
    cache._add_backend(backend)

    cache.register_tag("tag", "key{i}")
    assert await cache.set("key1", "test", expire=0.1, tags=["tag"])
    assert await cache.set("key2", "test", expire=0.1, tags=["tag"])
    assert await cache.set_pop("_tag:tag", count=1)
    await asyncio.sleep(0.11)
    assert not await cache.set_pop("_tag:tag", count=1)

    await cache.close()


async def test_peer_invalidation_drop_does_not_fire_on_remove_callbacks(create_cache):
    setter = await create_cache(Memory())
    peer = await create_cache(Memory())
    removed = []

    async def collect_removed(keys, backend):
        removed.extend(keys)

    peer.on_remove_callback(collect_removed)

    await peer.set("key", b"stale")
    await asyncio.sleep(1)  # let the peer's own broadcast consume its recently-update marker
    await setter.set("key", b"fresh")  # broadcast makes the peer drop its local replica
    await asyncio.sleep(1)

    assert await peer.get("key") == b"fresh"
    assert removed == []  # the key is alive in redis - nothing was removed

    await peer.delete("key")
    assert removed == ["key"]  # real deletes still notify the deleting client

    await peer.close()
    await setter.close()


@pytest.mark.skipif(int(redis.__version__.split(".")[0]) < 5, reason="redis-py < 5 has no protocol option")
async def test_listener_uses_resp2_main_client_keeps_protocol(redis_dsn, backend_factory):
    from cashews.backends.redis.client_side import BcastClientSide

    backend = backend_factory(BcastClientSide, redis_dsn, protocol=3)
    await backend.init()

    assert backend._client.connection_pool.connection_kwargs["protocol"] == 3
    assert backend._listen_client.connection_pool.connection_kwargs["protocol"] == 2

    await backend.close()
