from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from functools import partial, wraps
from typing import TYPE_CHECKING

from cashews.backends.interface import _BackendInterface
from cashews.key import (
    _apply_key_prefix,
    _attach_shared_key_caller,
    _can_prepend_prefix,
    _get_shared_key_caller,
    get_cache_key,
    get_cache_key_template,
)
from cashews.ttl import ttl_to_seconds

if TYPE_CHECKING:  # pragma: no cover
    from cashews._typing import TTL, DecoratedFunc, Key, KeyOrTemplate

__all__ = ("locked",)


def locked(
    backend: _BackendInterface,
    key: KeyOrTemplate | None = None,
    ttl: TTL | None = None,
    wait: bool = True,
    prefix: str = "lock",
    check_interval: float = 0,
) -> Callable[[DecoratedFunc], DecoratedFunc]:
    """
    Decorator that can help you to solve Cache stampede problem (https://en.wikipedia.org/wiki/Cache_stampede),
    Lock following function calls till first one will be finished
    Can guarantee that one function call for given ttl, if ttl is None

    :param backend: cache backend
    :param key: custom cache key, may contain alias to args or kwargs passed to a call
    :param ttl: duration to lock wrapped function call
    :param wait: if true - wait till lock is released
    :param prefix: custom prefix for key, default 'lock'
    :param check_interval: interval in seconds between lock checks while it is waiting for the lock to be released
    """
    ttl = ttl_to_seconds(ttl)

    def _decor(func):
        _key_template = get_cache_key_template(func, key=key, prefix=prefix)
        if inspect.isasyncgenfunction(func):
            return _asyncgen_lock(func, backend, ttl, _key_template, wait, check_interval)
        _base_template = ""
        if _can_prepend_prefix(prefix):
            _base_template = _key_template if not prefix else get_cache_key_template(func, key=key)
        return _coroutine_lock(
            func,
            backend,
            ttl,
            _key_template,
            wait,
            check_interval,
            base_template=_base_template,
            prefix=prefix,
        )

    return _decor


def _coroutine_lock(
    func: DecoratedFunc,
    backend: _BackendInterface,
    ttl: TTL | None,
    key_template: KeyOrTemplate,
    wait: bool,
    check_interval: float,
    base_template: KeyOrTemplate = "",
    prefix: str = "",
) -> DecoratedFunc:
    inner_caller = _get_shared_key_caller(func, base_template)

    async def _call_with_base_key(base_key, args, kwargs):
        _ttl = ttl_to_seconds(ttl, *args, **kwargs, with_callable=True)
        _cache_key = _apply_key_prefix(base_key, prefix)
        async with backend.lock(_cache_key, _ttl, wait=wait, check_interval=check_interval):
            if inner_caller is not None:
                return await inner_caller(base_key, args, kwargs)
            return await func(*args, **kwargs)

    @wraps(func)
    async def _wrap(*args, **kwargs):
        if inner_caller is not None:
            _base_key = get_cache_key(func, base_template, args, kwargs)
            return await _call_with_base_key(_base_key, args, kwargs)
        _ttl = ttl_to_seconds(ttl, *args, **kwargs, with_callable=True)
        _cache_key = get_cache_key(func, key_template, args, kwargs)
        async with backend.lock(_cache_key, _ttl, wait=wait, check_interval=check_interval):
            return await func(*args, **kwargs)

    if base_template:
        _attach_shared_key_caller(_wrap, base_template, _call_with_base_key)

    return _wrap  # type: ignore[return-value]


def _asyncgen_lock(
    func,
    backend: _BackendInterface,
    ttl: TTL | None,
    key_template: KeyOrTemplate,
    wait: bool,
    check_interval: float,
):
    @wraps(func)
    async def _wrap(*args, **kwargs):
        _ttl = ttl_to_seconds(ttl, *args, **kwargs, with_callable=True)
        _cache_key = get_cache_key(func, key_template, args, kwargs)
        async with backend.lock(_cache_key, _ttl, wait=wait, check_interval=check_interval):
            async for chunk in func(*args, **kwargs):
                yield chunk
            return

    return _wrap


def thunder_protection(
    key: KeyOrTemplate | None = None,
) -> Callable[[DecoratedFunc], DecoratedFunc]:
    tasks: dict[str, asyncio.Task] = {}

    def _decor(func: DecoratedFunc) -> DecoratedFunc:
        _key_template = get_cache_key_template(func, key=key)
        inner_caller = _get_shared_key_caller(func, _key_template)

        def done_callback(_key: Key, _: asyncio.Task):
            del tasks[_key]

        async def _call_with_base_key(_key, args, kwargs):
            if _key in tasks:
                return await tasks[_key]
            coro = inner_caller(_key, args, kwargs) if inner_caller is not None else func(*args, **kwargs)
            task = asyncio.create_task(coro)
            tasks[_key] = task
            task.add_done_callback(partial(done_callback, _key))
            return await task

        @wraps(func)
        async def _wrapper(*args, **kwargs):
            _key = get_cache_key(func, _key_template, args, kwargs)
            return await _call_with_base_key(_key, args, kwargs)

        _attach_shared_key_caller(_wrapper, _key_template, _call_with_base_key)

        return _wrapper  # type: ignore[return-value]

    return _decor
