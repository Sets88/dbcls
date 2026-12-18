import asyncio
import atexit
import concurrent.futures
import logging
import threading
import uuid
import weakref
from typing import List, Optional

import clickhouse_connect

from .base import (
    ClientClass,
    Result,
    ShowCommandsMixin,
)


logging.getLogger('urllib3.connectionpool').setLevel(logging.ERROR)

logger = logging.getLogger(__name__)

#: How long the program waits at exit for its ClickHouse sessions to close.
EXIT_CLOSE_TIMEOUT = 1.0

#: Every ClickhouseClient alive, for :func:`_close_at_exit`.
_clients: 'weakref.WeakSet[ClickhouseClient]' = weakref.WeakSet()


def _close_at_exit() -> None:
    """Close the sessions still open when the program ends.

    The driver's client holds an aiohttp session, and one that is merely
    dropped at exit says so: "Unclosed client session" and "Unclosed
    connector", logged as errors from its destructor — two lines in DBCLS_LOG
    at the end of every run, in a file kept for what went wrong.  A session
    is closed by a coroutine on the loop it was opened on, and dbcls' loop
    runs in a daemon thread that is still there at this point; a client whose
    loop has stopped (a script's ``asyncio.run``) is past closing, and left."""
    closing = []
    for client in list(_clients):
        loop = client._loop
        if client._opened and loop is not None and loop.is_running():
            closing.append(asyncio.run_coroutine_threadsafe(client.close(), loop))
    if closing:
        concurrent.futures.wait(closing, timeout=EXIT_CLOSE_TIMEOUT)


atexit.register(_close_at_exit)


class ClickhouseClient(ShowCommandsMixin, ClientClass):
    ENGINE = 'Clickhouse'

    SUPPORTS_COMPRESSION = True

    SUPPORTS_QUERY_CANCEL = True

    DEFAULT_PORT = '8123'
    RECONNECT_ERROR = clickhouse_connect.driver.exceptions.OperationalError
    DB_ERROR = clickhouse_connect.driver.exceptions.ClickHouseError

    SQL_COMMANDS =['TABLES', 'DATABASES', 'USE', 'SHOW', 'CLUSTERS']

    SQL_FUNCTIONS = [
        'today', 'yesterday', 'toStartOfDay', 'toStartOfMonth', 'toStartOfQuarter', 'toStartOfYear',
        'toStartOfMinute', 'toStartOfHour', 'toStartOfWeek', 'toDate', 'toFloat64', 'floor', 'round', 'ceil',
        'JSONExtractInt', 'JSONExtractString', 'JSONExtract', 'JSONExtractKeys', 'arraySlice', 'splitByChar',
        'any', 'toDateTime', 'quantile'
    ]

    def __init__(self, host, username, password, dbname, port='8123', compress=True):
        super().__init__(host, username, password, dbname or 'default', port)
        self.compress = compress
        # query_id of the statement currently in flight — what request_cancel
        # kills.  Written by the worker loop, read by the UI thread.
        self._query_id: Optional[str] = None
        # Every client connect() has opened and nobody has closed yet, and the
        # loop they were opened on — the only place they can be closed.
        self._opened: List = []
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        _clients.add(self)

    async def get_table_columns(self, table_name: str, database: str = None):
        result = await self._execute(f'DESCRIBE {self.get_table_ref(table_name, database or self.dbname)}')
        return [f"{row['name']}" for row in result.data]

    async def connect(self):
        await self._close_stale()
        self._loop = asyncio.get_running_loop()
        self.connection = await clickhouse_connect.get_async_client(
            host=self.host,
            port=self.port,
            username=self.username,
            password=self.password,
            database=self.dbname,
            compress=self.compress
        )
        self._opened.append(self.connection)

    async def _close_stale(self) -> None:
        """Close the clients left behind by ``self.connection = None``.

        That assignment is how a connection is dropped — after a cancel, a
        network error, a change of database or of compression — and it is made
        from the UI thread as well as from here, while a client holds an
        aiohttp session that only a coroutine on its own loop can close.  So
        dropping stays an assignment, and the closing is done by the next
        connect(), which is where a dropped connection is noticed anyway."""
        stale, self._opened = self._opened, []
        for client in stale:
            try:
                await client.close()
            except Exception:
                logger.debug('closing a dropped ClickHouse client failed', exc_info=True)

    async def close(self) -> None:
        """Drop the connection and close its session; the next query opens a
        new one."""
        self.connection = None
        await self._close_stale()

    def toggle_compression(self) -> bool:
        """Switch connection compression on/off and return the new state.
        Compression is fixed per connection — drop it so the next query
        reconnects with the new setting."""
        self.compress = not self.compress
        self.connection = None
        return self.compress

    async def change_database(self, database: str):
        # The database is fixed per connection — reconnect with the new one.
        self.connection = None
        return await super().change_database(database)

    async def _run_query(self, sql: str) -> Result:
        """Read the result block by block instead of in one gulp.

        A block is fetched and decoded off the event loop (the driver parses
        in a worker thread and hands the rows over), so between two blocks the
        coroutine is waiting: that is where the row count goes to the run
        overlay and, more importantly, where a cancellation lands.  Esc then
        returns the UI at once, and request_cancel() kills the query
        server-side so the block being waited for never has to arrive.

        One ``await connection.query(...)`` would do neither: the rows of the
        whole result would be turned into dicts on the loop with no await in
        sight, and a ``Task.cancel`` — a callback queued on that same loop —
        would wait behind them."""
        query_id = f'dbcls-{uuid.uuid4()}'
        data = []

        # Published before the first await: until the query starts returning
        # rows this is all request_cancel has to go on, and a heavy aggregation
        # spends most of its life right there.
        self._query_id = query_id
        try:
            stream = await self.connection.query_row_block_stream(
                query=sql, settings={'query_id': query_id}
            )
            query_result = stream.source
            columns = query_result.column_names

            # The `async with` closes the response even when the loop below is
            # left early.
            async with stream:
                async for block in stream:
                    data.extend(dict(zip(columns, row)) for row in block)
                    self.report_progress(len(data))
        except asyncio.CancelledError:
            # The connection goes with the query, so the next one starts on a
            # clean one instead of one with a half-read response in it.
            self.connection = None
            raise
        finally:
            self._query_id = None

        rowcount = len(data) or self._summary_rowcount(query_result.summary)

        return Result(data=data, rowcount=rowcount)

    @staticmethod
    def _summary_rowcount(summary) -> int:
        """How many rows a statement that returned none touched.

        The X-ClickHouse-Summary header is JSON with every number as a string
        ('"written_rows":"3"'), so it goes through int() before it can be
        compared with 0 — otherwise an empty SELECT reports "'0' rows affected"
        instead of "Empty set".  An INSERT counts in written_rows and leaves
        result_rows at 0, so written_rows is looked at first."""
        for key in ('written_rows', 'result_rows'):
            try:
                count = int(summary.get(key, 0))
            except (TypeError, ValueError):
                continue
            if count:
                return count
        return 0

    def request_cancel(self) -> None:
        """Kill the running query on the server (`KILL QUERY`).

        Called from the UI thread while the worker loop still owns
        `self.connection`, so the statement goes over a throwaway client of its
        own, in a thread of its own — the UI must not block on it."""
        query_id = self._query_id
        if not query_id:
            return

        threading.Thread(target=self._kill_query, args=(query_id,), daemon=True).start()

    def _kill_query(self, query_id: str) -> None:
        try:
            client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                database=self.dbname,
                compress=False,
            )
            try:
                if not self._kill_it(client, query_id):
                    self._replace_query(client, query_id)
            finally:
                client.close()
        except Exception:
            # Nothing to report to: the run is already being torn down, and a
            # failed cancel only means the query runs to its natural end.
            logger.warning('cancelling query %s failed', query_id, exc_info=True)

    @staticmethod
    def _kill_it(client, query_id: str) -> bool:
        """`KILL QUERY`, and whether it actually killed anything.

        Two ways for it not to.  It can be refused outright: KILL QUERY reads
        system.processes, and a plain user is often not granted it
        (ACCESS_DENIED, code 497).  Or it can succeed and match nothing —
        `WHERE query_id = …` sees no row the caller may not read, which is what
        a row policy on system.processes does, so cancelling would be a silent
        no-op.  Both mean the same thing here: being unable to *see* the query
        must not stop you from stopping your own.

        The reasons are logged at WARNING, not INFO: with the log at its default
        level, a cancel that quietly did nothing would leave no trace at all."""
        try:
            killed = client.query(
                'KILL QUERY WHERE query_id = {query_id:String}',
                parameters={'query_id': query_id},
            )
        except Exception as exc:
            logger.warning(
                'KILL QUERY %s refused (%s) — replacing the query instead',
                query_id, exc,
            )
            return False

        if not getattr(killed, 'result_rows', None):
            logger.warning(
                'KILL QUERY %s matched nothing — replacing the query instead',
                query_id,
            )
            return False
        return True

    @staticmethod
    def _replace_query(client, query_id: str) -> None:
        """Stop the query the way a user without system.processes still can.

        ClickHouse cancels a running query when a new one arrives under the
        same query_id from the same user with ``replace_running_query`` on —
        no privilege beyond running the query itself.  So the cheapest possible
        statement is sent wearing the doomed query's id, and the server does
        the killing."""
        client.command(
            'SELECT 1',
            settings={'query_id': query_id, 'replace_running_query': 1},
        )

