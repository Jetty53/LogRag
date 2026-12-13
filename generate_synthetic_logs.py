#!/usr/bin/env python3
"""Generate one support-bundle zip of correlated S1/S2 database logs."""

from __future__ import annotations

import random
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent
OUT_DIR = ROOT / "data" / "zips"
ZIP_NAME = "appdb-prod-support-bundle-20261211.zip"

DAY = datetime(2026, 12, 11, 14, 0, 0)
CLUSTER = "appdb-prod"

# Query plane (S1) and storage/WAL plane (S2), as separate hosts in a real dump.
S1_HOSTS = ("db-query-01", "db-query-02", "db-query-03", "db-query-04")
S2_HOSTS = ("db-store-01", "db-store-02", "db-store-03", "db-store-04")
HOURS = (14, 15, 16, 17)

USERS = ("app_rw", "app_ro", "migrator", "replicator", "dba")
CLIENTS = {
    "api-gw-11": "10.2.11.40",
    "api-gw-12": "10.2.11.41",
    "worker-billing": "10.2.20.12",
    "worker-reports": "10.2.20.18",
    "admin-console": "10.2.1.9",
}
TABLES = ("accounts", "transactions", "orders", "sessions", "audit_log")
SQL = (
    "SELECT * FROM accounts WHERE id = {id}",
    "SELECT balance FROM accounts WHERE customer_id = {id}",
    "UPDATE accounts SET balance = balance - {amt} WHERE id = {id}",
    "UPDATE accounts SET balance = balance + {amt} WHERE id = {id}",
    "INSERT INTO transactions (account_id, amount, kind) VALUES ({id}, {amt}, 'debit')",
    "DELETE FROM sessions WHERE expires_at < now()",
    "SELECT count(*) FROM orders WHERE status = 'open'",
)

# Planted RCA story: disk fills on primary storage, WAL flush fails,
# replica lags, query backends time out, pool exhausts.
INCIDENT = {
    "txid": "88123456",
    "query_id": "a1b2c3d4",
    "lsn": "18/4A2C10",
    "pid_s1": 21496,
    "pid_s1_b": 22011,
    "pid_s2_wal": 441,
    "pid_s2_repl": 512,
    "session": "4/8821",
    "disk": "/data/wal",
    "rel": "accounts",
    "client": "worker-billing",
}


def ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d} UTC"


def client_ip(name: str) -> str:
    return CLIENTS[name]


def prefix(dt: datetime, pid: int, user: str, host: str, service: str, client: str | None = None) -> str:
    who = f"{user}@appdb"
    src = f" from {client_ip(client)}" if client else ""
    return f"{ts(dt)} [{pid}] {who}{src} [{service}] [{host}] [{CLUSTER}]"


def sql_text(rng: random.Random) -> str:
    return rng.choice(SQL).format(id=rng.randint(1, 50_000), amt=rng.choice((1.25, 10.0, 49.99, 100, 250.5)))


def s1_background(rng: random.Random, dt: datetime, host: str) -> list[str]:
    pid = rng.randint(18000, 32000)
    user = rng.choice(USERS)
    client = rng.choice(list(CLIENTS))
    qid = f"{rng.randint(0, 0xFFFFFFFF):08x}"
    txid = str(rng.randint(10_000_000, 99_999_999))
    duration = rng.randint(1, 90)
    stmt = sql_text(rng)
    p = prefix(dt, pid, user, host, "S1", client)
    kind = rng.random()
    if kind < 0.08:
        return [
            f"{p} LOG:  connection received: host={client_ip(client)} port={rng.randint(40000, 60000)}",
            f"{prefix(dt + timedelta(milliseconds=2), pid, user, host, 'S1', client)} LOG:  connection authorized: user={user} database=appdb SSL enabled",
        ]
    if kind < 0.12:
        return [f"{p} LOG:  disconnection: session time: 0:{rng.randint(0, 4):02d}:{rng.randint(0, 59):02d}.{rng.randint(0, 999):03d} user={user} database=appdb"]
    if kind < 0.16:
        return [
            f"{p} LOG:  duration: {rng.randint(1200, 8000)}.{rng.randint(0, 999):03d} ms  statement: {stmt}",
            f"{p} DETAIL:  query_id={qid} txid={txid} rows={rng.randint(1000, 200000)}",
        ]
    return [
        f"{p} LOG:  duration: {duration}.{rng.randint(0, 999):03d} ms  execute <unnamed>: {stmt}",
        f"{p} DETAIL:  query_id={qid} txid={txid} session={rng.randint(1, 12)}/{rng.randint(100, 9999)}",
    ]


def s2_background(rng: random.Random, dt: datetime, host: str) -> list[str]:
    pid = rng.randint(400, 900)
    user = "replicator" if rng.random() < 0.5 else "postgres"
    p = prefix(dt, pid, user, host, "S2")
    lsn = f"{rng.randint(16, 20):X}/{rng.randint(0, 0xFFFFFF):06X}"
    kind = rng.random()
    if kind < 0.25:
        return [f"{p} LOG:  checkpoint starting: time"]
    if kind < 0.4:
        return [
            f"{p} LOG:  checkpoint complete: wrote {rng.randint(80, 4000)} buffers ({rng.uniform(0.1, 12):.1f}%); "
            f"{rng.randint(0, 4)} WAL file(s) added, {rng.randint(0, 3)} removed, {rng.randint(0, 2)} recycled; "
            f"write={rng.randint(10, 400)}.{rng.randint(0, 999):03d} s, sync={rng.randint(1, 80)}.{rng.randint(0, 999):03d} s"
        ]
    if kind < 0.7:
        return [
            f"{p} LOG:  restartpoint complete: redo lsn={lsn} replay_lag={rng.randint(0, 400)} ms "
            f"replay_rate={rng.uniform(2, 40):.1f} MB/s replica={host}"
        ]
    return [
        f"{p} LOG:  WAL flushed lsn={lsn} bytes={rng.randint(24, 8192)} duration_us={rng.randint(20, 900)} disk=/data/wal"
    ]


def incident_lines() -> dict[str, list[tuple[datetime, str]]]:
    """Lines keyed by zip path. Shared IDs so RCA can hop files."""
    i = INCIDENT
    t0 = datetime(2026, 12, 11, 16, 8, 12, 100000)
    out: dict[str, list[tuple[datetime, str]]] = defaultdict(list)

    def add(path: str, dt: datetime, line: str) -> None:
        out[path].append((dt, line))

    s2_primary = s2_path("db-store-01", 16, "postgresql")
    s2_wal = s2_path("db-store-01", 16, "wal")
    s2_repl = s2_path("db-store-02", 16, "postgresql")
    s1_a = s1_path("db-query-01", 16, "postgresql")
    s1_b = s1_path("db-query-02", 16, "postgresql")
    s1_slow = s1_path("db-query-01", 16, "slow")
    s1_pool = s1_path("db-query-03", 16, "postgresql")

    p_disk = prefix(t0, i["pid_s2_wal"], "postgres", "db-store-01", "S2")
    add(s2_wal, t0, f"{p_disk} WARNING:  filesystem {i['disk']} is {92}% full")
    add(
        s2_primary,
        t0 + timedelta(milliseconds=40),
        f"{prefix(t0 + timedelta(milliseconds=40), i['pid_s2_wal'], 'postgres', 'db-store-01', 'S2')} "
        f"WARNING:  checkpoints are occurring too frequently ({18} seconds apart)",
    )

    t1 = t0 + timedelta(seconds=46, milliseconds=220)
    p_wal = prefix(t1, i["pid_s2_wal"], "postgres", "db-store-01", "S2")
    add(s2_wal, t1, f"{p_wal} ERROR:  could not write to file \"pg_wal/00000001000000180000004A\": No space left on device")
    add(s2_wal, t1 + timedelta(milliseconds=1), f"{p_wal} DETAIL:  lsn={i['lsn']} disk={i['disk']} used_pct=99")
    add(s2_wal, t1 + timedelta(milliseconds=2), f"{p_wal} CONTEXT:  WAL flush while committing txid={i['txid']}")
    add(
        s2_primary,
        t1 + timedelta(milliseconds=8),
        f"{prefix(t1 + timedelta(milliseconds=8), i['pid_s2_wal'], 'postgres', 'db-store-01', 'S2')} "
        f"ERROR:  could not flush dirty data: No space left on device",
    )
    add(
        s2_primary,
        t1 + timedelta(milliseconds=9),
        f"{prefix(t1 + timedelta(milliseconds=9), i['pid_s2_wal'], 'postgres', 'db-store-01', 'S2')} "
        f"CONTEXT:  relation={i['rel']} lsn={i['lsn']} txid={i['txid']}",
    )

    t2 = t1 + timedelta(seconds=3, milliseconds=400)
    p_repl = prefix(t2, i["pid_s2_repl"], "replicator", "db-store-02", "S2")
    add(s2_repl, t2, f"{p_repl} WARNING:  replication lag is high")
    add(s2_repl, t2 + timedelta(milliseconds=1), f"{p_repl} DETAIL:  replay_lsn=18/4A1800 flush_lsn={i['lsn']} lag_ms=18420 replica=db-store-02 primary=db-store-01")
    add(s2_repl, t2 + timedelta(milliseconds=2), f"{p_repl} CONTEXT:  waiting for WAL from primary; last txid={i['txid']}")
    add(
        s2_path("db-store-02", 16, "wal"),
        t2 + timedelta(milliseconds=50),
        f"{prefix(t2 + timedelta(milliseconds=50), i['pid_s2_repl'], 'replicator', 'db-store-02', 'S2')} "
        f"ERROR:  replica apply stalled at lsn=18/4A1800 (primary lsn={i['lsn']})",
    )

    t3 = t2 + timedelta(seconds=2, milliseconds=80)
    client = i["client"]
    p_q = prefix(t3, i["pid_s1"], "app_rw", "db-query-01", "S1", client)
    stmt = "UPDATE accounts SET balance = balance - 250.50 WHERE id = 28807"
    add(s1_a, t3, f"{p_q} LOG:  process {i['pid_s1']} still waiting for ExclusiveLock on relation {i['rel']} after 21000.112 ms")
    add(s1_a, t3 + timedelta(milliseconds=1), f"{p_q} DETAIL:  query_id={i['query_id']} txid={i['txid']} session={i['session']} backend={i['pid_s1']}")
    add(s1_a, t3 + timedelta(milliseconds=2), f"{p_q} CONTEXT:  while inserting WAL record lsn={i['lsn']}")
    add(s1_slow, t3, f"{p_q} LOG:  duration: 21044.880 ms  execute <unnamed>: {stmt}")
    add(s1_slow, t3 + timedelta(milliseconds=1), f"{p_q} DETAIL:  query_id={i['query_id']} txid={i['txid']}")

    t4 = t3 + timedelta(seconds=1, milliseconds=50)
    p_q2 = prefix(t4, i["pid_s1_b"], "app_rw", "db-query-02", "S1", client)
    add(s1_b, t4, f"{p_q2} ERROR:  canceling statement due to statement timeout")
    add(s1_b, t4 + timedelta(milliseconds=1), f"{p_q2} DETAIL:  query_id={i['query_id']} txid={i['txid']} duration_ms=30012")
    add(s1_b, t4 + timedelta(milliseconds=2), f"{p_q2} HINT:  See storage logs on db-store-01 for WAL flush / disk errors at lsn={i['lsn']}")
    add(s1_b, t4 + timedelta(milliseconds=3), f"{p_q2} STATEMENT:  {stmt}")
    add(
        s1_a,
        t4 + timedelta(milliseconds=20),
        f"{prefix(t4 + timedelta(milliseconds=20), i['pid_s1'], 'app_rw', 'db-query-01', 'S1', client)} "
        f"ERROR:  could not serialize access due to concurrent update",
    )
    add(
        s1_a,
        t4 + timedelta(milliseconds=21),
        f"{prefix(t4 + timedelta(milliseconds=21), i['pid_s1'], 'app_rw', 'db-query-01', 'S1', client)} "
        f"DETAIL:  txid={i['txid']} query_id={i['query_id']} blocked behind WAL flush on db-store-01",
    )

    t5 = t4 + timedelta(seconds=4)
    p_pool = prefix(t5, 19801, "app_rw", "db-query-03", "S1", "api-gw-11")
    add(s1_pool, t5, f"{p_pool} FATAL:  remaining connection slots are reserved for non-replication superuser connections")
    add(s1_pool, t5 + timedelta(milliseconds=1), f"{p_pool} DETAIL:  max_connections=200 current=200 waiting=38 cause=backends stuck on txid={i['txid']}")
    add(
        s1_path("db-query-03", 16, "slow"),
        t5 + timedelta(milliseconds=2),
        f"{p_pool} LOG:  could not obtain connection from pool after 5000.000 ms query_id={i['query_id']}",
    )
    return out


def s1_path(host: str, hour: int, kind: str) -> str:
    name = {
        "postgresql": f"postgresql-{DAY:%Y-%m-%d}_{hour:02d}00.log",
        "slow": f"postgresql-slow-{DAY:%Y-%m-%d}_{hour:02d}00.log",
    }[kind]
    return f"appdb-prod-2026-12-11/s1-query/{host}/{name}"


def s2_path(host: str, hour: int, kind: str) -> str:
    name = {
        "postgresql": f"postgresql-{DAY:%Y-%m-%d}_{hour:02d}00.log",
        "wal": f"wal-{DAY:%Y-%m-%d}_{hour:02d}00.log",
    }[kind]
    return f"appdb-prod-2026-12-11/s2-storage/{host}/{name}"


def fill_file(
    rng: random.Random,
    path: str,
    hour: int,
    service: str,
    host: str,
    planted: list[tuple[datetime, str]],
) -> str:
    start = datetime(2026, 12, 11, hour, 0, 0)
    end = start + timedelta(hours=1)
    n = rng.randint(90, 160)
    events: list[tuple[datetime, str]] = list(planted)
    for _ in range(n):
        delta = rng.randint(0, 3599_000)
        dt = start + timedelta(milliseconds=delta)
        if not (start <= dt < end):
            continue
        if service == "S1":
            lines = s1_background(rng, dt, host)
        else:
            lines = s2_background(rng, dt, host)
        for j, line in enumerate(lines):
            events.append((dt + timedelta(milliseconds=j), line))
    events.sort(key=lambda x: x[0])
    header = (
        f"# PostgreSQL {CLUSTER} support dump\n"
        f"# service={'S1 query' if service == 'S1' else 'S2 storage'} host={host} "
        f"log_timezone=UTC\n"
    )
    return header + "\n".join(line for _, line in events) + "\n"


def collect_meta() -> str:
    i = INCIDENT
    return (
        f"bundle=appdb-prod-support-bundle-20261211\n"
        f"cluster={CLUSTER}\n"
        f"collected_at=2026-12-11T17:40:00Z\n"
        f"window=2026-12-11T14:00:00Z/2026-12-11T18:00:00Z\n"
        f"hosts_s1={','.join(S1_HOSTS)}\n"
        f"hosts_s2={','.join(S2_HOSTS)}\n"
        f"note=hourly rotated stderr logs; S1=query backends, S2=storage/WAL/replica\n"
        f"incident_hint_txid={i['txid']}\n"
        f"incident_hint_query_id={i['query_id']}\n"
        f"incident_hint_lsn={i['lsn']}\n"
    )


def build_archive(zip_path: Path) -> dict[str, int]:
    rng = random.Random(20261211)
    planted = incident_lines()
    files: dict[str, str] = {}
    counts = {"S1": 0, "S2": 0, ".log": 0, ".txt": 0}

    for host in S1_HOSTS:
        for hour in HOURS:
            for kind in ("postgresql", "slow"):
                path = s1_path(host, hour, kind)
                files[path] = fill_file(rng, path, hour, "S1", host, planted.get(path, []))
                counts["S1"] += 1
                counts[".log"] += 1

    for host in S2_HOSTS:
        for hour in HOURS:
            for kind in ("postgresql", "wal"):
                path = s2_path(host, hour, kind)
                files[path] = fill_file(rng, path, hour, "S2", host, planted.get(path, []))
                counts["S2"] += 1
                counts[".log"] += 1

    files["appdb-prod-2026-12-11/collect-meta.txt"] = collect_meta()
    counts[".txt"] += 1
    log_rows = []
    for p in sorted(files):
        if not p.endswith(".log"):
            continue
        if "/s1-query/" in p:
            service, host = "S1", p.split("/")[2]
        else:
            service, host = "S2", p.split("/")[2]
        log_rows.append(f"{p}\t{service}\t{host}")
    files["appdb-prod-2026-12-11/inventory.txt"] = "path\tservice\thost\n" + "\n".join(log_rows) + "\n"
    counts[".txt"] += 1

    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path in sorted(files):
            zf.writestr(path, files[path])
    counts["files"] = len(files)
    return counts


def main() -> None:
    for old in OUT_DIR.glob("service-logs-batch-*.zip"):
        old.unlink()

    zip_path = OUT_DIR / ZIP_NAME
    counts = build_archive(zip_path)
    size_mb = zip_path.stat().st_size / (1024 * 1024)
    summary = (
        f"{zip_path.name}: files={counts['files']} S1={counts['S1']} S2={counts['S2']} "
        f"log={counts['.log']} txt={counts['.txt']} size={size_mb:.2f}MB"
    )
    print(summary)
    print(
        "planted chain: disk full db-store-01 -> WAL lsn={lsn} txid={txid} -> "
        "replica db-store-02 -> timeout query_id={query_id} on db-query-01/02 -> pool on db-query-03".format(
            **INCIDENT
        )
    )
    (OUT_DIR / "README.txt").write_text(
        "One support-bundle zip, shaped like a production collect.\n"
        "Layout: appdb-prod-2026-12-11/s1-query/<host>/ and s2-storage/<host>/\n"
        "Hourly postgresql/slow (S1) and postgresql/wal (S2) stderr logs.\n"
        "Follow txid=88123456, query_id=a1b2c3d4, lsn=18/4A2C10 across files.\n\n"
        f"{summary}\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
