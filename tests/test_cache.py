import asyncio
import importlib
from functools import wraps
from unittest.mock import ANY, Mock

import pytest

from cashews import Cache, decorators, key_context
from cashews.helpers import add_prefix
from cashews.key import get_cache_key as _orig_get_cache_key
from cashews.key_context import get as get_key_context

EXPIRE = 0.02


class CustomError(Exception):
    pass


async def test_fail_cache_simple(cache: Cache):
    @cache.failover(ttl=EXPIRE, exceptions=CustomError, key="fail")
    async def func(fail=False):
        if fail:
            raise CustomError()
        return b"ok"

    assert await func() == b"ok"
    assert await func(fail=True) == b"ok"

    await asyncio.sleep(EXPIRE * 2)
    with pytest.raises(CustomError):
        await func(fail=True)


async def test_fail_cache_fast_condition(cache: Cache):
    mem = set()

    def getter(key):
        return key in mem

    def setter(key, _):
        mem.add(key)

    fast_condition = decorators.fast_condition(getter=getter, setter=setter)

    @cache.failover(ttl=EXPIRE, condition=fast_condition, key="fail", prefix="")
    async def func(fail=False):
        if fail:
            raise CustomError()
        return b"ok"

    assert await func() == b"ok"
    assert await func(fail=True) == b"ok"
    assert await func(fail=True) == b"ok"
    assert "fail" in mem


async def test_cache_simple(cache: Cache):
    @cache.cache(ttl=EXPIRE, key="key")
    async def func(resp=b"ok"):
        return resp

    assert await func() == b"ok"

    await asyncio.sleep(0)
    assert await func(b"notok") == b"ok"

    await asyncio.sleep(EXPIRE * 1.1)
    assert await func(b"notok") == b"notok"


async def test_cache_simple_none(cache: Cache):
    mock = Mock()

    @cache(ttl=EXPIRE, key="key")
    async def func():
        mock()
        return None

    assert await func() is None
    assert mock.call_count == 1

    assert await func() is None
    assert mock.call_count == 1


async def test_cache_simple_cond(cache: Cache):
    mock = Mock()

    @cache(ttl=EXPIRE, key="key", condition=lambda x, *args, **kwargs: x == b"hit")
    async def func(resp=b"ok"):
        mock()
        return resp

    await func()
    assert mock.call_count == 1

    await func(b"notok")
    assert mock.call_count == 2

    await func(b"hit")
    assert mock.call_count == 3
    await func(b"hit")
    assert mock.call_count == 3


async def test_cache_simple_ttl(cache: Cache):
    mock = Mock()

    def _ttl(resp=b"ok"):
        if resp == b"ok":
            return 0.01
        return "2h"

    @cache(ttl=_ttl)
    async def func(resp=b"ok"):
        mock()
        return resp

    await func()
    await func()

    assert mock.call_count == 1
    await asyncio.sleep(0.02)

    await func()
    assert mock.call_count == 2

    await func(b"notok")
    assert mock.call_count == 3

    await asyncio.sleep(0.02)
    await func(b"notok")
    assert mock.call_count == 3


async def test_cache_simple_ttl_with_result(cache: Cache):
    mock = Mock()

    def _ttl(result, resp=b"ok"):
        if result == b"ok":
            return 0.01
        return "2h"

    @cache(ttl=_ttl)
    async def func(resp=b"ok"):
        mock()
        return resp

    await func()
    await func()

    assert mock.call_count == 1
    await asyncio.sleep(0.02)

    await func()
    assert mock.call_count == 2

    await func(b"notok")
    await func(resp=b"notok")
    assert mock.call_count == 3

    await asyncio.sleep(0.02)
    await func(b"notok")
    assert mock.call_count == 3


async def test_early_cache_simple(cache: Cache):
    @cache.early(ttl=EXPIRE, key="key")
    async def func(resp=b"ok"):
        return resp

    assert await func() == b"ok"

    await asyncio.sleep(0)
    assert await func(b"notok") == b"ok"

    await asyncio.sleep(EXPIRE * 1.1)
    assert await func(b"notok") == b"notok"


async def test_early_cache_no_background(cache: Cache):
    mock = Mock()

    @cache.early(ttl=EXPIRE, early_ttl=0.01, key="key", background=False)
    async def func(resp=b"ok"):
        mock()
        return resp

    assert await func() == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(0)
    assert await func(b"notok") == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(EXPIRE * 1.1)
    assert await func(b"notok") == b"notok"
    assert mock.call_count == 2


async def test_early_cache_background_error_logged(cache: Cache, caplog):
    @cache.early(ttl=10, early_ttl=0.01, key="key")
    async def func(fail=False):
        if fail:
            raise CustomError()
        return b"ok"

    assert await func() == b"ok"

    await asyncio.sleep(0.02)
    assert await func(fail=True) == b"ok"

    await asyncio.sleep(0.01)
    logged = [(record.name, record.exc_info[0]) for record in caplog.records if record.exc_info]
    assert logged == [("cashews.decorators.cache.early", CustomError)]


async def test_soft_cache_simple(cache: Cache):
    mock = Mock()

    @cache.soft(ttl=4 * EXPIRE, soft_ttl=EXPIRE, key="key")
    async def func(resp=b"ok"):
        mock()
        return resp

    assert await func() == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(0)
    assert await func(b"notok") == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(EXPIRE * 1.1)
    assert await func(b"notok") == b"notok"
    assert mock.call_count == 2


async def test_soft_cache_on_exc(cache: Cache):
    mock = Mock()

    @cache.soft(ttl=4 * EXPIRE, soft_ttl=EXPIRE, key="key")
    async def func(resp=b"ok"):
        if resp == b"notok":
            raise ValueError()
        mock()
        return resp

    assert await func() == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(0)
    assert await func(b"notok") == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(EXPIRE * 1.1)

    assert await func(b"notok") == b"ok"
    assert mock.call_count == 1

    await asyncio.sleep(EXPIRE * 3)
    with pytest.raises(ValueError):
        await func(b"notok")


@pytest.mark.xfail
async def test_early_cache_parallel(cache: Cache):
    mock = Mock()

    @cache.early(ttl=0.1, early_ttl=0.05, key="key")
    async def func(resp=b"ok"):
        await asyncio.sleep(0.01)
        mock(resp)
        return resp

    assert await func() == b"ok"  # warm

    assert mock.call_count == 1

    for _ in range(8):
        await asyncio.sleep(0.01)
        await asyncio.gather(*[func() for _ in range(10)])

    assert mock.call_count in (2, 3, 4)  # depends on backend


async def test_hit_cache(cache: Cache):
    mock = Mock()

    @cache.hit(ttl=1000, cache_hits=10, key="test")
    async def func(resp=b"ok"):
        mock(resp)
        return resp

    await func()  # cache
    await asyncio.gather(*[func() for _ in range(10)])  # get 10 hits
    assert mock.call_count in [1, 2]
    await func()  # cache
    assert mock.call_count in [2, 3]

    await asyncio.gather(*[func() for _ in range(10)])
    assert mock.call_count in [2, 3, 4]


async def test_hit_cache_early(cache: Cache):
    mock = Mock()

    @cache.hit(ttl=10, cache_hits=5, key="test", update_after=1)
    async def func(resp=b"ok"):
        mock(resp)
        return resp

    assert await func(b"1") == b"1"  # nocache
    assert mock.call_count == 1

    assert await func(b"2") == b"1"  # cache and update
    assert mock.call_count == 1

    await asyncio.sleep(0.01)
    assert mock.call_count == 2
    assert await func(b"3") == b"2"  # cache from prev and also update
    await asyncio.sleep(0.01)
    assert mock.call_count == 3


async def test_context_cache_detect_simple(cache: Cache):
    @cache(ttl=EXPIRE, key="key")
    async def func(resp=b"ok"):
        return resp

    with decorators.context_cache_detect as detector:
        assert await func() == b"ok"
        assert detector.calls == {}

        await asyncio.sleep(0)
        assert await func(b"notok") == b"ok"
        assert list(detector.calls.keys()) == [
            "key",
        ]

        await asyncio.sleep(EXPIRE * 1.1)
        assert await func(b"notok") == b"notok"
        assert len(detector.calls) == 1

    assert decorators.context_cache_detect._levels == {}


async def test_context_cache_detect_deep(cache: Cache):
    @cache(ttl=EXPIRE, key="key1")
    async def func1():
        return 1

    @cache(ttl=EXPIRE, key="key2")
    async def func2():
        return 2

    async def func():
        return await asyncio.gather(func1(), func2())

    with decorators.context_cache_detect as detector:
        await func()
        assert detector.calls == {}

        await asyncio.sleep(0)
        await func()

        assert len(detector.calls) == 2
        assert "key1" in detector.calls
        assert "key2" in detector.calls
    assert decorators.context_cache_detect._levels == {}


async def test_context_cache_detect_context(cache: Cache):
    @cache(ttl=EXPIRE, key="key1")
    async def func1():
        return 1

    @cache(ttl=EXPIRE, key="key2")
    async def func2():
        return 2

    async def func(*funcs):
        with decorators.context_cache_detect as detector:
            await asyncio.gather(*funcs)
            return len(detector.calls)

    await cache.set("key1", "test")
    await cache.set("key2", "test")
    assert await func1() == "test"
    assert await func2() == "test"

    with decorators.context_cache_detect as detector:
        assert await asyncio.create_task(func(func1())) == 1
        assert await asyncio.create_task(func(func1(), func2())) == 2
        assert await asyncio.create_task(func(func2())) == 1
        assert await asyncio.create_task(func(func2(), func2())) == 1

        assert len(detector.calls) == 2

    assert decorators.context_cache_detect._levels == {}


def _spy_get_cache_key(monkeypatch):
    rendered = []

    def spy(*args, **kwargs):
        result = _orig_get_cache_key(*args, **kwargs)
        rendered.append(result)
        return result

    locked_module = importlib.import_module("cashews.decorators.locked")
    simple_module = importlib.import_module("cashews.decorators.cache.simple")
    monkeypatch.setattr("cashews.key.get_cache_key", spy)
    monkeypatch.setattr(locked_module, "get_cache_key", spy)
    monkeypatch.setattr(simple_module, "get_cache_key", spy)
    return rendered


class _CountedItem:
    def __init__(self, value):
        self.value = value
        self.renders = 0

    def __str__(self):
        self.renders += 1
        return str(self.value)


async def test_cache_lock_renders_key_once_on_miss_and_hit(cache: Cache, target: Mock, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)
    calls = Mock()

    @cache(ttl=5, key="test:{item}", lock=True)
    async def func(item):
        calls(item.value)
        return f"val:{item.value}"

    first = _CountedItem(42)
    assert await func(first) == "val:42"
    assert rendered == ["test:42"]
    assert first.renders == 1
    assert calls.call_count == 1
    target.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)
    target.get.assert_called_once_with(key="test:42", default=ANY)
    target.set.assert_called_once_with(key="test:42", value="val:42", expire=5, exist=None)

    rendered.clear()
    target.reset_mock()

    second = _CountedItem(42)
    assert await func(second) == "val:42"
    assert rendered == ["test:42"]
    assert second.renders == 1
    assert calls.call_count == 1
    target.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)
    target.get.assert_called_once_with(key="test:42", default=ANY)
    target.set.assert_not_called()


@pytest.mark.parametrize(
    ("options", "expected_cache_key", "expected_lock_key"),
    (
        ({"lock": True, "protected": True, "prefix": ""}, "test:42", "lock:test:42"),
        ({"lock": True, "protected": False, "prefix": ""}, "test:42", "lock:test:42"),
        ({"lock": False, "protected": True, "prefix": ""}, "test:42", None),
        ({"lock": True, "protected": True, "prefix": "pre"}, "pre:test:42", "lock:test:42"),
        ({"lock": True, "protected": False, "prefix": "pre"}, "pre:test:42", "lock:test:42"),
        ({"lock": False, "protected": True, "prefix": "pre"}, "pre:test:42", None),
        ({"lock": True, "upper": True, "prefix": ""}, "test:42", "lock:test:42"),
        ({"lock": True, "upper": True, "prefix": "pre"}, "pre:test:42", "lock:test:42"),
    ),
)
async def test_cache_single_key_render_variants(
    cache: Cache, target: Mock, monkeypatch, options, expected_cache_key, expected_lock_key
):
    rendered = _spy_get_cache_key(monkeypatch)
    calls = Mock()

    @cache(ttl=5, key="test:{item}", **options)
    async def func(item):
        calls(item)
        return f"val:{item}"

    assert await func(42) == "val:42"
    assert rendered == ["test:42"]
    assert calls.call_count == 1
    target.get.assert_called_once_with(key=expected_cache_key, default=ANY)
    target.set.assert_called_once_with(key=expected_cache_key, value="val:42", expire=5, exist=None)
    if expected_lock_key is None:
        target.set_lock.assert_not_called()
    else:
        target.set_lock.assert_called_once_with(key=expected_lock_key, value=ANY, expire=5)

    rendered.clear()
    target.reset_mock()

    with decorators.context_cache_detect as detector:
        assert await func(42) == "val:42"
        assert list(detector.calls.keys()) == [expected_cache_key]

    assert rendered == ["test:42"]
    assert calls.call_count == 1
    target.get.assert_called_once_with(key=expected_cache_key, default=ANY)
    target.set.assert_not_called()
    if expected_lock_key is None:
        target.set_lock.assert_not_called()
    else:
        target.set_lock.assert_called_once_with(key=expected_lock_key, value=ANY, expire=5)


async def test_cache_lock_default_template_tags_and_add_prefix(cache: Cache, target: Mock, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)

    @cache(ttl=5, lock=True)
    async def default_key_func(item):
        return f"def:{item}"

    assert await default_key_func(7) == "def:7"
    assert len(rendered) == 1
    base_key = rendered[0]
    target.set_lock.assert_called_once_with(key=f"lock:{base_key}", value=ANY, expire=5)
    target.set.assert_called_once_with(key=base_key, value="def:7", expire=5, exist=None)

    rendered.clear()
    assert await default_key_func(7) == "def:7"
    assert rendered == [base_key]

    rendered.clear()
    tag_calls = Mock()

    @cache(ttl=5, key="tagged:{item}", prefix="pre", lock=True, tags=["tag:{item}"])
    async def tagged_func(item):
        tag_calls(item)
        return f"tagval:{item}:{tag_calls.call_count}"

    assert await tagged_func(42) == "tagval:42:1"
    assert rendered == ["tagged:42", "tag:42"]
    rendered.clear()
    assert await tagged_func(42) == "tagval:42:1"
    assert rendered == ["tagged:42", "tag:42"]

    await cache.delete_tags("tag:42")
    rendered.clear()
    assert await tagged_func(42) == "tagval:42:2"
    assert rendered == ["tagged:42", "tag:42"]

    cache.add_middleware(add_prefix("ns!"))
    rendered.clear()
    target.reset_mock()

    @cache(ttl=5, key="mw:{item}", lock=True)
    async def prefixed_mw_func(item):
        return f"mw:{item}"

    assert await prefixed_mw_func(9) == "mw:9"
    assert rendered == ["mw:9"]
    target.set_lock.assert_called_once_with(key="ns!lock:mw:9", value=ANY, expire=5)
    target.get.assert_called_once_with(key="ns!mw:9", default=ANY)
    target.set.assert_called_once_with(key="ns!mw:9", value="mw:9", expire=5, exist=None)


async def test_cache_lock_dynamic_prefix_and_empty_key_preserved(cache: Cache, target: Mock, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)

    @cache(ttl=5, key="test:{item}", prefix="p:{item}", lock=True)
    async def dyn_prefix_func(item):
        return f"dyn:{item}"

    assert await dyn_prefix_func(42) == "dyn:42"
    assert rendered == ["test:42", "p:42:test:42"]
    target.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)
    target.set.assert_called_once_with(key="p:42:test:42", value="dyn:42", expire=5, exist=None)

    rendered.clear()
    target.reset_mock()

    @cache(ttl=5, key="", lock=True)
    async def empty_key_func(item):
        return f"empty:{item}"

    assert await empty_key_func(42) == "empty:42"
    target.set_lock.assert_called_once_with(key="lock:", value=ANY, expire=5)
    cache_key = target.set.call_args.kwargs["key"]
    assert cache_key.endswith(":item:42")


async def test_cache_lock_memory_full_disable_skips_key_render(monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)
    local_cache = Cache()
    local_cache.setup("mem://")
    calls = Mock()

    try:

        @local_cache(ttl=5, key="test:{item}", lock=True)
        async def func(item):
            calls(item)
            return f"v:{item}:{calls.call_count}"

        with local_cache.disabling():
            assert await func(42) == "v:42:1"
            assert await func(42) == "v:42:2"
            assert rendered == []

        assert await func(42) == "v:42:3"
        assert rendered == ["test:42"]
        rendered.clear()
        assert await func(42) == "v:42:3"
        assert rendered == ["test:42"]
    finally:
        await local_cache.close()


@pytest.mark.parametrize("protected", (True, False))
async def test_cache_lock_concurrent_same_and_distinct_keys(cache: Cache, target: Mock, monkeypatch, protected):
    rendered = _spy_get_cache_key(monkeypatch)
    calls = []

    @cache(ttl=5, key="test:{item}", lock=True, protected=protected)
    async def func(item):
        calls.append(item)
        await asyncio.sleep(0.01)
        return f"val:{item}"

    same_results = await asyncio.gather(*(func(42) for _ in range(5)))
    assert same_results == ["val:42"] * 5
    assert calls == [42]
    assert rendered == ["test:42"] * 5

    rendered.clear()
    calls.clear()
    target.reset_mock()

    distinct_results = await asyncio.gather(*(func(i) for i in range(5)))
    assert distinct_results == [f"val:{i}" for i in range(5)]
    assert sorted(calls) == list(range(5))
    assert sorted(rendered) == [f"test:{i}" for i in range(5)]
    lock_keys = sorted(call.kwargs["key"] for call in target.set_lock.call_args_list)
    set_keys = sorted(call.kwargs["key"] for call in target.set.call_args_list)
    assert lock_keys == [f"lock:test:{i}" for i in range(5)]
    assert set_keys == [f"test:{i}" for i in range(5)]

    rendered.clear()
    calls.clear()
    hit_results = await asyncio.gather(*(func(i) for i in range(5)))
    assert hit_results == [f"val:{i}" for i in range(5)]
    assert calls == []
    assert sorted(rendered) == [f"test:{i}" for i in range(5)]


async def test_cache_lock_nested_recursive_and_key_context_isolation(cache: Cache, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)

    @cache(ttl=5, key="rec:{n}", lock=True)
    async def rec(n):
        if n == 0:
            return 0
        return n + await rec(n - 1)

    assert await rec(3) == 6
    assert rendered == ["rec:3", "rec:2", "rec:1", "rec:0"]

    rendered.clear()
    assert await rec(3) == 6
    assert rendered == ["rec:3"]

    rendered.clear()

    @cache(ttl=5, key="shared:{item}", lock=True)
    async def inner(item):
        return f"inner:{item}"

    @cache(ttl=5, key="shared:{item}", lock=True)
    async def outer(item):
        return f"outer:{item}->{await inner(item + 1)}"

    assert await outer(1) == "outer:1->inner:2"
    assert rendered == ["shared:1", "shared:2"]

    rendered.clear()

    with key_context(tenant=""):

        @cache(ttl=5, key="{@:get(tenant)}:{item}", lock=True)
        async def tenant_func(item):
            await asyncio.sleep(0.01)
            ctx, _ = get_key_context()
            return f"{ctx['tenant']}:{item}"

    async def run_for_tenant(tenant):
        with key_context(tenant=tenant):
            return await tenant_func(42)

    results = await asyncio.gather(run_for_tenant("a"), run_for_tenant("b"))
    assert results == ["a:42", "b:42"]
    assert sorted(rendered) == ["a:42", "b:42"]


async def test_cache_lock_preserves_intermediate_wraps_decorator(cache: Cache, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)
    middle_calls = Mock()

    def passthrough(fn):
        @wraps(fn)
        async def wrapper(*args, **kwargs):
            middle_calls(*args, **kwargs)
            return await fn(*args, **kwargs)

        return wrapper

    @decorators.locked(cache, ttl=5, key="test:{item}")
    @passthrough
    @decorators.cache(cache, ttl=5, key="test:{item}")
    async def func(item):
        return f"val:{item}"

    assert await func(42) == "val:42"
    assert middle_calls.call_count == 1
    assert rendered == ["lock:test:42", "test:42"]

    rendered.clear()
    should_fail = True

    @cache(ttl=5, key="retry:{item}", lock=True)
    async def flaky(item):
        nonlocal should_fail
        if should_fail:
            should_fail = False
            raise CustomError("boom")
        return f"ok:{item}"

    with pytest.raises(CustomError):
        await flaky(42)
    assert rendered == ["retry:42"]

    rendered.clear()
    assert await flaky(42) == "ok:42"
    assert rendered == ["retry:42"]

    rendered.clear()
    assert await flaky(42) == "ok:42"
    assert rendered == ["retry:42"]


async def test_cache_lock_falsy_none_prefix_preserved(cache: Cache, target: Mock, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)
    calls = Mock()

    @cache(ttl=5, key="test:{item}", prefix=None, lock=True)
    async def func(item):
        calls(item)
        return f"val:{item}"

    assert await func(42) == "val:42"
    assert rendered == ["test:42"]
    assert calls.call_count == 1
    target.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)
    target.set.assert_called_once_with(key="test:42", value="val:42", expire=5, exist=None)

    rendered.clear()
    target.reset_mock()

    assert await func(42) == "val:42"
    assert rendered == ["test:42"]
    assert calls.call_count == 1
    target.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)
    target.get.assert_called_once_with(key="test:42", default=ANY)
    target.set.assert_not_called()
