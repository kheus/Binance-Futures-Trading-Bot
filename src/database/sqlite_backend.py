"""SQLite stand-in for the PostgreSQL connection pool (light mode, BOT_LIGHT=1).

The rest of the code keeps writing PostgreSQL: the few constructs it uses are translated here.
Every statement commits on its own, so no write lock is ever held between two statements (the bot
runs its threads as eventlet green threads: a lock held across a switch would block them all).
"""
import os
import re
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal

SCHEMA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema_sqlite.sql")
_FORMAT = "%Y-%m-%dT%H:%M:%S.%f+00:00"  # fixed width: sorts and compares correctly as text

sqlite3.register_converter("TIMESTAMPTZ", lambda b: datetime.fromisoformat(b.decode()))


def _utc(d):
    return (d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d.astimezone(timezone.utc)).strftime(_FORMAT)


def _param(v):
    if isinstance(v, datetime):
        return _utc(v)
    if isinstance(v, Decimal):
        return float(v)
    return v.item() if hasattr(v, "item") else v  # numpy scalars would be stored as raw bytes


def translate(sql, has_params):
    sql = re.sub(r"::\w+", "", sql)
    sql = re.sub(r"\bRETURNING\s+\w+\s*$", "", sql.rstrip().rstrip(";"), flags=re.I)
    sql = re.sub(r"\bSERIAL PRIMARY KEY\b", "INTEGER PRIMARY KEY", sql, flags=re.I)
    sql = re.sub(r"\bDEFAULT NOW\(\)", f"DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000+00:00', 'now'))", sql, flags=re.I)
    return sql.replace("%s", "?").replace("%%", "%") if has_params else sql


class _Cursor:
    def __init__(self, db):
        self._cur = db.cursor()
        self._rows = []

    def execute(self, sql, params=None):
        sql = translate(sql, params is not None)
        self._rows = []
        if params is None and ";" in sql:
            self._cur.executescript(sql)
            return
        self._cur.execute(sql, [_param(p) for p in params or ()])
        if self._cur.description:
            self._rows = self._cur.fetchall()  # read at once: no statement stays open

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    description = property(lambda self: self._cur.description)
    rowcount = property(lambda self: self._cur.rowcount)

    def close(self):
        self._cur.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class SQLitePool:
    """One shared connection with the pool and connection methods the code calls."""
    autocommit = True

    def __init__(self, path):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.path = path
        self._db = sqlite3.connect(path, timeout=10, isolation_level=None, check_same_thread=False,
                                   detect_types=sqlite3.PARSE_DECLTYPES)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")  # a power cut must not lose a booked trade
        self._db.create_function("NOW", 0, lambda: _utc(datetime.now(timezone.utc)))
        self._db.create_function("to_timestamp", 1, lambda s: None if s is None else _utc(datetime.fromtimestamp(s, timezone.utc)))
        self._db.create_function("GREATEST", -1, lambda *a: max((x for x in a if x is not None), default=None))

    def getconn(self):
        return self

    def putconn(self, conn):
        pass

    def cursor(self):
        return _Cursor(self._db)

    def set_client_encoding(self, encoding):
        pass

    def commit(self):
        pass

    def rollback(self):
        pass

    def closeall(self):
        self._db.close()
