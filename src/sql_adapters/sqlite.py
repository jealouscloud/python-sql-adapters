"""
SQLite database adapter

This module provides a connector for SQLite databases,
basic context management for sessions, and execution of SQL statements.

It also enables foregin key constraints and uses WAL mode.
"""

from datetime import datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Mapping, Optional, Self, Type
from urllib.parse import quote

import sqlalchemy
from sqlalchemy import Engine, text

# ruff: noqa: I001
from sqlalchemy import (
    delete as delete,
    select as select,
    update as update,
)

# sqlite has custom upsert syntax
from sqlalchemy.dialects.sqlite import insert as insert

from sqlalchemy.dialects.sqlite import (
    BLOB as BLOB,
)
from sqlalchemy.dialects.sqlite import (
    BOOLEAN as BOOLEAN,
)
from sqlalchemy.dialects.sqlite import (
    CHAR as CHAR,
)
from sqlalchemy.dialects.sqlite import (
    DATE as DATE,
)
from sqlalchemy.dialects.sqlite import (
    DATETIME as DATETIME,
)
from sqlalchemy.dialects.sqlite import (
    DECIMAL as DECIMAL,
)
from sqlalchemy.dialects.sqlite import (
    FLOAT as FLOAT,
)
from sqlalchemy.dialects.sqlite import (
    INTEGER as INTEGER,
)
from sqlalchemy.dialects.sqlite import (
    JSON as JSON,
)
from sqlalchemy.dialects.sqlite import (
    NUMERIC as NUMERIC,
)
from sqlalchemy.dialects.sqlite import (
    REAL as REAL,
)
from sqlalchemy.dialects.sqlite import (
    SMALLINT as SMALLINT,
)
from sqlalchemy.dialects.sqlite import (
    TEXT as TEXT,
)
from sqlalchemy.dialects.sqlite import (
    TIME as TIME,
)
from sqlalchemy.dialects.sqlite import (
    TIMESTAMP as TIMESTAMP,
)
from sqlalchemy.dialects.sqlite import (
    VARCHAR as VARCHAR,
)
from sqlalchemy.engine import Connection
from sqlalchemy.types import TypeDecorator

from .connector import Connector


class _Config:
    """
    Global configuraiton for SQLite adapters

    data_dir: Optional[Path | str]
        Directory where SQLite database files are stored.

    default_engine_kwargs: dict[str, Any]
        Default keyword arguments passed to SQLAlchemy engine.
    """

    def __init__(self) -> None:
        self.data_dir: Optional[Path | str] = None
        self.default_engine_kwargs: dict[str, Any] = {"pool_size": 100}


Config: _Config = _Config()

# cache of created engines
CONNECTORS: dict[str, Engine] = {}


class TZDateTime(TypeDecorator[datetime]):
    """
    This is a custom SQLAlchemy type for storing timezone-aware datetimes
    in SQLite.
    It ensures that the datetime is stored in UTC as an integer timestamp with
    microsecond precision and retrieved as a timezone-aware datetime object.
    """

    impl = INTEGER
    cache_ok = True

    def process_bind_param(
        self, value: Optional[datetime | int | float], dialect: Any
    ) -> Optional[int]:
        if isinstance(value, datetime):
            if value.tzinfo is None:
                raise ValueError("Naive datetimes not allowed!")
            # UTC timestamp
            return int(value.timestamp() * 1_000_000)
        elif isinstance(value, (int | float)):
            return int(value * 1_000_000)
        elif value is None:
            return None
        else:
            raise ValueError(f"Invalid datetime type provided {type(value)}")
        return None

    def process_result_value(
        self, value: Optional[int], dialect: Any
    ) -> Optional[datetime]:
        if value is not None:
            return datetime.fromtimestamp(value / 1_000_000).astimezone()
        return value


def _resolve_path(title: str) -> Path:
    global Config
    if Config.data_dir is None:
        raise RuntimeError(
            "Received relative path but DATA_DIR is not set "
            "for sql_adapter.sqlite"
        )
    data_dir = Config.data_dir
    if not isinstance(data_dir, Path):
        data_dir = Path(data_dir)

    if not data_dir.exists():
        data_dir.mkdir()

    return data_dir / f"{title}.db"


class SqliteAdapter(Connector):
    """
    A connection to a SQLite database.
    To be inherited by a user adapter class.
    """

    ENGINES: dict[str, Engine] = {}

    def __init__(
        self,
        path: str,
        mode: Literal["ro", "rw"] = "rw",
        timeout: int = 5,
        enable_foreign_keys: bool = True,
        wal_mode: bool = True,
        engine_kwargs: Optional[Mapping[str, Any]] = None,
    ):
        """
        Initialize the SQLite connector.

        :param path: Path to sqlite database file
        :param mode: Mode for opening the database
        :param timeout: Timeout for database operations
        :param enable_foreign_keys: Enable foreign key constraints
        :param wal_mode: Enable Write-Ahead Logging
        :param engine_kwargs: Additional engine parameters passed to SQLAlchemy
        """
        if Path(path).is_absolute():
            self.path: Path = Path(path)
        else:
            self.path = _resolve_path(path)

        # hold the open conn if we have one
        self.conn: Connection | None = None

        self.mode = mode
        self.timeout = timeout
        self.enable_foreign_keys = enable_foreign_keys
        self.wal_mode = wal_mode

        global Config
        _engine_kwargs: dict[str, Any] = Config.default_engine_kwargs.copy()
        if engine_kwargs is not None:
            _engine_kwargs.update(engine_kwargs)

        cache_url = f"{self.path}:{self.mode}"
        if cache_url in CONNECTORS:
            engine = CONNECTORS[cache_url]
        else:
            engine = sqlalchemy.create_engine(
                f"sqlite:///{self.connect_string()}",
                **_engine_kwargs,
            )
            CONNECTORS[cache_url] = engine
        self.engine = engine

    @property
    def connection(self) -> Connection:
        """
        Get the connection to the SQLite database.
        """
        if self.conn is None:
            raise RuntimeError("Database connection not established")
        return self.conn

    def connect_string(self) -> str:
        mode = self.mode
        if mode == "rw":
            mode = "rwc"  # read/write/create

        # mode is a SQLite URI parameter, not a pysqlite one: SQLAlchemy only
        # forwards it when uri=true, otherwise it is silently dropped and the
        # file opens read/write. timeout and uri are consumed by SQLAlchemy
        # as driver kwargs; the rest stays on the file: URI.
        # Quote the path so ?, # and % in it aren't parsed as URI syntax.
        path = quote(str(self.path), safe="/")
        return f"file:{path}?mode={mode}&timeout={self.timeout}&uri=true"

    def __enter__(self) -> Self:
        """Establish a connection to the SQLite database"""
        if self.conn:
            raise RuntimeError(
                "Database connection already established, use __exit__ to close it"
            )

        self.conn = self.engine.connect()
        # conn.__enter__()  # start transaction
        # Switching journal mode is a write; on a ro connection it fails unless
        # the database is already in WAL. A writer is responsible for setting it.
        if self.wal_mode and self.mode != "ro":
            # WAL generally more efficient for concurrent reads/writes
            self.conn.execute(text("PRAGMA journal_mode=WAL"))

        if self.enable_foreign_keys:
            # Enable foreign key constraints
            self.conn.execute(text("PRAGMA foreign_keys=ON"))

        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        if self.conn:
            if exc_type is None and exc_val is None:
                self.conn.commit()
            else:
                self.conn.rollback()
            self.conn.close()
            self.conn = None
