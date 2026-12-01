"""Live checks of autumn.EventBatchClient (and BatchClient on top of it).

    AUTUMN_MANAGER=127.0.0.1:9001 AUTUMN_SCOPE=kvc python python/tests/event_batch_e2e.py

The scope's namespace must exist. Keys go under ebc-e2e/<pid>/ and are deleted.
AUTUMN_TRANSPORT=ucx (cluster on UCX) also checks that pages inside a
registered region move without a staging copy.
"""
import os
import select
import threading
import time

import autumn

MGR = os.environ["AUTUMN_MANAGER"]
TRANSPORT = os.environ.get("AUTUMN_TRANSPORT", "tcp")
SCOPE = os.environ.get("AUTUMN_SCOPE", "kvc")
PFX = f"ebc-e2e/{os.getpid()}/".encode()
PAGE = 256 * 1024


def page(i, n=PAGE):
    return bytearray(bytes([i % 251]) * n)


def keys(tag, n):
    return [PFX + f"{tag}/{i}".encode() for i in range(n)]


def wait_event(c, want):
    """Drain completions until every id in `want` is in; returns {id: tuple}."""
    got = {}
    while not want <= set(got):
        r, _, _ = select.select([c.event_fd()], [], [], 30)
        assert r, "eventfd never turned readable"
        for comp in c.drain_completions():
            got[comp[0]] = comp
    return got


autumn.set_transport(TRANSPORT)
c = autumn.EventBatchClient(MGR, scope=SCOPE)
assert c.bulk() == (TRANSPORT == "ucx")

# submit + wait: set, get (byte-exact), exists, wrong-size get, delete.
ks = keys("a", 8)
vals = [page(i) for i in range(8)]
assert c.wait(c.submit_batch_set(ks, vals)) == [True] * 8
outs = [bytearray(PAGE) for _ in ks]
assert c.wait(c.submit_batch_get(ks, outs)) == [True] * 8
assert outs == vals
assert c.wait(c.submit_batch_exists(ks + keys("missing", 2))) == [True] * 8 + [False] * 2
assert c.wait(c.submit_batch_get(ks[:1], [bytearray(PAGE - 1)])) == [False]
assert c.wait(c.submit_batch_delete(ks[:4] + keys("missing", 1))) == [True] * 5
assert c.wait(c.submit_batch_exists(ks)) == [False] * 4 + [True] * 4

# Event form: several batches in flight, collected through the eventfd.
ek = keys("e", 16)
evals = [page(i + 7) for i in range(16)]
s1 = c.submit_batch_set(ek[:8], evals[:8])
s2 = c.submit_batch_set(ek[8:], evals[8:], ttl_secs=3600, ranks=list(range(8)))
got = wait_event(c, {s1, s2})
assert got[s1] == (s1, [True] * 8, None), got[s1]
assert got[s2] == (s2, [True] * 8, None), got[s2]
eouts = [bytearray(PAGE) for _ in ek]
g = c.submit_batch_get(ek + keys("missing", 1), eouts + [bytearray(PAGE)])
x = c.submit_batch_exists(keys("missing", 1))
got = wait_event(c, {g, x})
# A get with a missing key still ran; per-key results say which keys.
assert got[g] == (g, [True] * 16 + [False], None), got[g][:2]
assert eouts == evals
assert got[x] == (x, [False], None)
assert c.drain_completions() == []

# A batch taken by drain cannot be waited for; neither can an unknown id.
d = c.submit_batch_exists(ek[:1])
wait_event(c, {d})
for bad in (d, 10**9):
    try:
        c.wait(bad)
    except RuntimeError as e:
        assert "unknown or was already taken" in str(e)
    else:
        raise AssertionError(f"wait({bad}) should raise")

# A waiter racing a drain on its batch never hangs: it gets the result or
# an error saying the drain took it.
def _try_wait(i):
    try:
        c.wait(i)
        return "result"
    except RuntimeError as e:
        assert "already taken" in str(e), e
        return "taken"


outcomes = []
for n in range(10):
    big = c.submit_batch_set(keys(f"big{n}", 8), [page(i) for i in range(8)])
    res = []
    t = threading.Thread(target=lambda: res.append(_try_wait(big)))
    t.start()
    drained = False
    while t.is_alive() and not drained:
        select.select([c.event_fd()], [], [], 0.1)
        drained = any(comp[0] == big for comp in c.drain_completions())
    t.join(30)
    assert not t.is_alive(), "waiter hung after its batch was drained"
    assert res == ["taken" if drained else "result"], (res, drained)
    outcomes.append(res[0])
print("waiter vs drain outcomes:", outcomes)

# Size mismatch is refused before anything is submitted.
for bad_call in (
    lambda: c.submit_batch_get(ks[:2], [bytearray(PAGE)]),
    lambda: c.submit_batch_set(ks[:1], [bytes(PAGE)], ranks=[1, 2]),
    lambda: c.submit_batch_get(ks[:1], [bytes(PAGE)]),  # read-only
):
    try:
        bad_call()
    except ValueError:
        pass
    else:
        raise AssertionError("expected ValueError")

# Many threads waiting on one client at once (the sglang / vLLM shape).
errs = []


def worker(n):
    try:
        kk = keys(f"t{n}", 4)
        vv = [page(n * 4 + i) for i in range(4)]
        assert c.wait(c.submit_batch_set(kk, vv)) == [True] * 4
        oo = [bytearray(PAGE) for _ in kk]
        assert c.wait(c.submit_batch_get(kk, oo)) == [True] * 4
        assert oo == vv
    except Exception as e:  # noqa: BLE001
        errs.append(repr(e))


ts = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
for t in ts:
    t.start()
for t in ts:
    t.join(60)
assert not errs and not any(t.is_alive() for t in ts), errs

# close() and freeing a client wait for the batch in flight: once they
# return, its pages are fully loaded and nothing writes them any more.
BIG = 4 * 1024 * 1024
bk_big = keys("close", 16)
big_vals = [page(i + 5, BIG) for i in range(16)]
assert c.wait(c.submit_batch_set(bk_big, big_vals)) == [True] * 16


def check_settled(outs, how):
    snap = [bytes(o) for o in outs]
    time.sleep(0.5)
    assert [bytes(o) for o in outs] == snap, f"{how}: pages written after it returned"
    states = {"full" if o == v else "zero" if not any(o) else "partial" for o, v in zip(outs, big_vals * 4)}
    assert states == {"full"}, f"{how} did not let the get in flight finish ({states})"


def started_then(stop, queued=0):
    """A 256 MiB get under way, `queued` one-page gets behind it, then `stop`."""
    cl = autumn.EventBatchClient(MGR, scope=SCOPE)
    first = cl.submit_batch_get(bk_big[:1], [bytearray(BIG)])
    outs = [bytearray(BIG) for _ in range(4 * len(bk_big))]
    cl.submit_batch_get(bk_big * 4, outs)
    later = [[bytearray(BIG)] for _ in range(queued)]
    for o in later:
        cl.submit_batch_get(bk_big[:1], o)
    cl.wait(first)  # the worker takes the big get the moment this one ends
    time.sleep(0.001)
    stop(cl)
    return outs, later


outs, later = started_then(lambda cl: cl.close(), queued=2)
check_settled(outs, "close")
# The gets queued behind it are failed unstarted: their pages stay untouched.
assert all(not any(o) for q in later for o in q), "close ran a queued get"
closed = autumn.EventBatchClient(MGR, scope=SCOPE)
closed.close()
closed.close()
try:
    closed.submit_batch_exists(ek[:1])
except RuntimeError as e:
    assert "closed" in str(e)
else:
    raise AssertionError("submit after close should raise")


holder = []
outs, _ = started_then(lambda cl: holder.append(cl))
holder.clear()  # the last reference: the destructor runs here
check_settled(outs, "free")
c.close()

# BatchClient is submit + wait on the same engine.
b = autumn.BatchClient(MGR, scope=SCOPE)
bk = keys("b", 4)
bv = [page(i + 3) for i in range(4)]
assert b.put_from(bk, bv) == [True] * 4
bo = [bytearray(PAGE) for _ in bk]
assert b.get_into(bk, bo) == [True] * 4 and bo == bv
assert b.exists(bk) == [True] * 4
del b

# Over UCX, pages inside a registered region are sent and received in place.
rk = keys("r", 8)
if TRANSPORT == "ucx":
    arena = bytearray(2 * 8 * PAGE)
    region = autumn.register(arena)
    assert region.registered()
    view = memoryview(arena)
    src = [view[i * PAGE:(i + 1) * PAGE] for i in range(8)]
    dst = [view[(8 + i) * PAGE:(9 + i) * PAGE] for i in range(8)]
    for i, v in enumerate(src):
        v[:] = page(i + 11)
    before = autumn.ucx_am_counters()
    c4 = autumn.EventBatchClient(MGR, scope=SCOPE)
    assert c4.wait(c4.submit_batch_set(rk, src, region=region)) == [True] * 8
    assert c4.wait(c4.submit_batch_get(rk, dst, region)) == [True] * 8
    assert [bytes(d) for d in dst] == [bytes(v) for v in src]
    after = autumn.ucx_am_counters()
    delta = {k: after[k] - before[k] for k in after}
    print("ucx counters delta:", delta)
    assert delta["sent_memh"] >= 8 * PAGE and delta["staged"] == 0, delta
    assert delta["in_place"] >= 8 * PAGE and delta["landed"] == 0, delta
    c4.close()
    region.unregister()

# Clean up every key written.
c3 = autumn.EventBatchClient(MGR, scope=SCOPE)
all_keys = bk_big + rk + ks + ek + [k for n in range(10) for k in keys(f"big{n}", 8)] + bk + [k for n in range(8) for k in keys(f"t{n}", 4)]
assert c3.wait(c3.submit_batch_delete(all_keys)) == [True] * len(all_keys)
assert c3.wait(c3.submit_batch_exists(all_keys)) == [False] * len(all_keys)
c3.close()
print("event_batch_e2e: OK")
