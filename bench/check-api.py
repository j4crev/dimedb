"""Checks that a server keeps the API's promises.

    check-api.py host:port [retry window in seconds]

Run against every system before it is measured, so that none of them is fast
because it does less. Give the window only for a server whose keys expire.
"""

import http.client
import os
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

ADDRESS = sys.argv[1]
WINDOW = int(sys.argv[2]) if len(sys.argv) > 2 else 0
ACCOUNT = 1_000_000_007


def ask(method, path, body=None, key=None):
    c = http.client.HTTPConnection(ADDRESS, timeout=30)
    headers = {"Idempotency-Key": key} if key else {}
    c.request(method, path, body, headers)
    r = c.getresponse()
    got = r.status, r.read().decode()
    c.close()
    return got


def key(age=0):
    """A UUIDv7 made `age` seconds ago. Python 3.13 has no uuid.uuid7."""
    ms = int((time.time() - age) * 1000)
    random = int.from_bytes(os.urandom(10))
    value = ms << 80 | 7 << 76 | (random >> 68) << 64 | 2 << 62 | random & ((1 << 62) - 1)
    return str(uuid.UUID(int=value))


def expect(got, want):
    if got != want:
        sys.exit(f"got {got}, want {want}")


def balance(n):
    return 200, f'{{"balance":{n}}}'


path = f"/accounts/{ACCOUNT}"
expect(ask("GET", path), (404, '{"error":"no_such_account"}'))
expect(ask("POST", path + "/debit", '{"amount":1}', key()), (404, '{"error":"no_such_account"}'))
create = key()
new = f'{{"id":{ACCOUNT},"balance":100}}'
expect(ask("POST", "/accounts", new, create), (200, '{"ok":true}'))
expect(ask("POST", "/accounts", new, create), (200, '{"ok":true}'))
expect(ask("POST", "/accounts", new, key()), (409, '{"error":"exists"}'))
first = key()
expect(ask("POST", path + "/debit", '{"amount":30}', first), balance(70))
expect(ask("POST", path + "/debit", '{"amount":30}', key()), balance(40))
expect(ask("POST", path + "/debit", '{"amount":30}', first), balance(70))
expect(ask("POST", path + "/debit", '{"amount":31}', first), (422, '{"error":"idempotency_key_reused"}'))
expect(ask("POST", path + "/credit", '{"amount":30}', first), (422, '{"error":"idempotency_key_reused"}'))
expect(ask("POST", path + "/debit", '{"amount":41}', key()), (409, '{"error":"insufficient","balance":40}'))
expect(ask("POST", path + "/credit", '{"amount":60}', key()), balance(100))
# Retried after the funds ran out: still the first answer.
expect(ask("POST", path + "/debit", '{"amount":100}', key()), balance(0))
expect(ask("POST", path + "/debit", '{"amount":30}', first), balance(70))
expect(ask("POST", path + "/credit", '{"amount":1000}', key()), balance(1000))

with ThreadPoolExecutor(32) as pool:
    # One key, all at once: applied once, and everyone hears the same.
    for n in range(20):
        same = key()
        got = list(pool.map(lambda _: ask("POST", path + "/debit", '{"amount":1}', same), range(32)))
        expect(got, [balance(999 - n)] * 32)
    # More demand than funds: every unit is handed out exactly once.
    keys = [key() for _ in range(1200)]
    got = list(pool.map(lambda k: ask("POST", path + "/debit", '{"amount":1}', k), keys))
    won = sorted(body for status, body in got if status == 200)
    expect(won, sorted(balance(n)[1] for n in range(980)))
    expect(sum(status == 409 for status, _ in got), 220)
expect(ask("GET", path), balance(0))
# A key that does not say when it was made.
refused = (400, '{"error":"idempotency_key_must_be_uuidv7"}')
expect(ask("POST", path + "/credit", '{"amount":1}', str(uuid.uuid4())), refused)
if WINDOW:
    old = (422, '{"error":"idempotency_key_expired"}')
    expect(ask("POST", path + "/credit", '{"amount":1}', key(age=WINDOW + 60)), old)
    new = (422, '{"error":"idempotency_key_from_future"}')
    expect(ask("POST", path + "/credit", '{"amount":1}', key(age=-3600)), new)
expect(ask("GET", path), balance(0))
print(f"{ADDRESS}: keeps its promises")
