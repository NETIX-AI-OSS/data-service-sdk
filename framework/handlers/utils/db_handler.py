from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from time import sleep
from typing import Any

import sqlalchemy
from sqlalchemy import Column, Engine, MetaData, Table, create_engine
from sqlalchemy.exc import DataError, IntegrityError, InterfaceError, NotSupportedError, OperationalError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.sql import text

from framework.types import RowMappings, TsdbTableColumn

logger = logging.getLogger(__name__)

# Total tries for one insert when the database connection fails.
MAX_INSERT_ATTEMPTS = 3

# The database refused the rows themselves; the connection is fine.
type RowRejection = IntegrityError | DataError | NotSupportedError


class TableHandler:  # pragma: no cover
    db_string: str

    def __init__(self, user: str, password: str, host: str, port: str, db_name: str) -> None:
        self.db_string = "postgresql+psycopg://" + user + ":" + password + "@" + host + ":" + port + "/" + db_name

    def make_table_if_not_exists(self, table_name: str, schema: Sequence[TsdbTableColumn]) -> MetaData:
        # Here you need to insert your own path to db
        engine = create_engine(self.db_string, connect_args={})
        metadata = MetaData()
        tables_list = []
        # for table in d['list']:
        # If table don't exist, Create.
        if not sqlalchemy.inspect(engine).has_table(table_name):
            column_counter = 0
            columns: list[Column] = []
            for item in schema:
                column_counter = column_counter + 1
                pkey = "pkey" in item and bool(item["pkey"])
                col_type = getattr(sqlalchemy, item["type"])
                logger.debug("Considering Column Payload: %s", item)
                columns.append(Column(item["col_name"], col_type, primary_key=pkey))
            table = Table(table_name, metadata, *columns)
            tables_list.append(table)
        else:
            logger.debug("Table already exists %s", table_name)

        logger.debug("Tables Processed: %s", str(tables_list))
        metadata.create_all(engine)  # Create table
        return metadata


class DataHandler:
    db_string: str
    session: Session | None = None
    table: Table | None = None
    table_name: str | None = None
    column_list: list[str] = []  # noqa: RUF012  # always overwritten per-instance before read
    # Set only by set_table; a session assigned by the caller may use an engine shared with others.
    _engine: Engine | None = None

    def __init__(self, user: str, password: str, host: str, port: str, db_name: str) -> None:
        self.db_string = "postgresql+psycopg://" + user + ":" + password + "@" + host + ":" + port + "/" + db_name

    def __get_column_names(self) -> list[str]:  # pragma: no cover
        if self.table is None:
            return []
        col_list = list(self.table.columns.values())
        column_list: list[str] = []
        for col in col_list:
            column_list.append(col.name)
        return column_list

    def __serialize_row(self, value: Mapping[str, Any]) -> dict[str, Any]:
        row = value
        trimmed_row: dict[str, Any] = {}
        for col in self.column_list:
            if col in row:
                trimmed_row[col] = row[col]
        return trimmed_row

    def set_table(self, table_name: str) -> None:  # pragma: no cover
        self.table_name = table_name
        engine = create_engine(self.db_string)
        meta = MetaData()
        try:
            meta.reflect(bind=engine)
            self.table = meta.tables[table_name]
        except Exception:
            engine.dispose()
            raise
        session = sessionmaker(bind=engine)
        self.session = session()
        self._engine = engine
        self.column_list = self.__get_column_names()
        logger.info("Set Table: %s", table_name)

    def close(self) -> None:
        """Close the session and dispose the engine set_table created; a caller-supplied engine is left alone."""
        if self.session is not None:
            self.session.close()
        if self._engine is not None:
            self._engine.dispose()

    def _reset_session(self) -> None:
        self.close()
        sleep(1)
        if self.table_name is None:
            raise RuntimeError("Table name not initialized")
        self.set_table(self.table_name)

    def _insert(self, rows: dict[str, Any] | list[dict[str, Any]]) -> RowRejection | None:
        # A rejection is returned, not raised, so callers cannot mistake a failed reconnect for one.
        attempt = 1
        while True:
            # Read again on every attempt: a reset replaces both.
            if self.session is None or self.table is None:
                raise RuntimeError("Table or session not initialized")
            try:
                if isinstance(rows, list):
                    self.session.execute(self.table.insert(), rows)
                else:
                    self.session.execute(self.table.insert().values(rows))
                self.session.commit()
                return None
            except (IntegrityError, DataError, NotSupportedError) as exc:
                self.session.rollback()
                return exc
            except OperationalError, InterfaceError:
                self.session.rollback()
                if attempt >= MAX_INSERT_ATTEMPTS:
                    raise
            except Exception:
                self.session.rollback()
                raise
            attempt += 1
            logger.warning("Retrying insert after reconnect, attempt %d of %d", attempt, MAX_INSERT_ATTEMPTS)
            self._reset_session()

    def insert_tsdb(self, msgs: RowMappings) -> None:
        if not msgs:
            return
        logger.debug(msgs)
        rows = [self.__serialize_row(m) for m in msgs]
        rejection = self._insert(rows)
        if rejection is None:
            logger.debug("Inserted %d msgs", len(rows))
        else:
            logger.warning("Bulk insert rejected, retrying individually: %s", str(rejection))
            self.insert_tsdb_linear(msgs)

    def insert_tsdb_linear(self, msgs: Mapping[str, Any] | Sequence[Mapping[str, Any]]) -> None:
        if not msgs:
            return
        if isinstance(msgs, Mapping):
            iterable: Sequence[Mapping[str, Any]] = [msgs]
        else:
            iterable = msgs
        logger.debug(iterable)
        for msg in iterable:
            rejection = self._insert(self.__serialize_row(msg))
            if rejection is None:
                logger.debug("Inserted msg")
            elif isinstance(rejection, IntegrityError):
                logger.warning("Duplicate payload : %s", msg)
            else:
                logger.warning("Bad payload : %s - %s", msg, str(rejection))

    def query_table(self, query: str) -> list[Any]:  # pragma: no cover
        if self.session is None:
            if self.table_name is None:
                raise RuntimeError("Table name not initialized")
            self.set_table(self.table_name)
        if self.session is None:
            raise RuntimeError("Session not initialized")
        result = self.session.execute(text(query))
        logger.debug(result)
        return list(result.all())
