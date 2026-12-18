import asyncio
import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip('clickhouse_connect')

import clickhouse_connect  # noqa: E402

from dbcls.clients import clickhouse as clickhouse_module  # noqa: E402
from dbcls.clients.clickhouse import ClickhouseClient  # noqa: E402


def make_client(compress=True):
    return ClickhouseClient('localhost', 'user', 'pass', 'db', compress=compress)


def wait_for(predicate, timeout=2.0):
    """Poll *predicate* until it holds; returns whether it did.
    Blocking — only for waiting on a plain thread."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


async def await_for(predicate, timeout=2.0):
    """wait_for for use inside a test coroutine: yields to the event loop, so
    the query being watched actually gets to run."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.01)
    return predicate()


class FakeQueryResult:
    """What clickhouse_connect hands back from query(): KILL QUERY answers with
    a row per query it is killing, and with none at all when it matched none."""

    def __init__(self, rows):
        self.result_rows = rows


class FakeStream:
    """Stand-in for clickhouse_connect's StreamContext, read the way the
    native async client is: ``async with`` / ``async for``.

    Blocks are handed out one at a time; a *gate* event, if given, holds the
    stream back before the block with that index — which is how a query that
    keeps trickling data in is reproduced without a server."""

    def __init__(self, blocks, columns, summary=None, gate=None, gate_before=None):
        self.blocks = blocks
        self.source = SimpleNamespace(column_names=columns, summary=summary or {})
        self.gate = gate
        self.gate_before = gate_before
        self.closed = False
        self.blocks_read = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        self.closed = True

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.blocks_read == len(self.blocks):
            raise StopAsyncIteration
        if self.gate is not None and self.blocks_read == self.gate_before:
            await self.gate.wait()
        self.blocks_read += 1
        return self.blocks[self.blocks_read - 1]


class FakeConnection:
    def __init__(self, stream):
        self.stream = stream
        self.settings = None
        self.query = None

    async def query_row_block_stream(self, query=None, settings=None):
        self.query = query
        self.settings = settings
        return self.stream


class TestCompressionToggle:
    def test_supports_compression(self):
        assert ClickhouseClient.SUPPORTS_COMPRESSION is True

    def test_toggle_compression_switches_state(self):
        client = make_client(compress=True)

        assert client.toggle_compression() is False
        assert client.compress is False
        assert client.toggle_compression() is True
        assert client.compress is True

    def test_toggle_compression_drops_connection(self):
        client = make_client()
        client.connection = object()

        client.toggle_compression()

        assert client.connection is None


class TestStreamQuery:
    @pytest.mark.asyncio
    async def test_blocks_are_joined_into_row_dicts(self):
        client = make_client()
        client.connection = FakeConnection(
            FakeStream([[(1, 'a'), (2, 'b')], [(3, 'c')]], ('id', 'name'))
        )

        result = await client._run_query('SELECT id, name FROM t')

        assert result.data == [
            {'id': 1, 'name': 'a'},
            {'id': 2, 'name': 'b'},
            {'id': 3, 'name': 'c'},
        ]
        assert result.rowcount == 3

    @pytest.mark.asyncio
    async def test_empty_result_falls_back_to_summary_rowcount(self):
        client = make_client()
        client.connection = FakeConnection(
            FakeStream([], ('id',), summary={'result_rows': 7})
        )

        result = await client._run_query('SELECT 1 FORMAT Null')

        assert result.data == []
        assert result.rowcount == 7

    @pytest.mark.asyncio
    async def test_summary_strings_become_ints(self):
        # X-ClickHouse-Summary is JSON with every number quoted.
        client = make_client()
        client.connection = FakeConnection(
            FakeStream([], ('id',), summary={'written_rows': '0', 'result_rows': '0'})
        )

        result = await client._run_query('SELECT 1 WHERE 0')

        assert result.rowcount == 0
        assert str(result) == 'Empty set'

    @pytest.mark.asyncio
    async def test_insert_reports_written_rows(self):
        client = make_client()
        client.connection = FakeConnection(
            FakeStream([], (), summary={'written_rows': '3', 'result_rows': '0'})
        )

        result = await client._run_query('INSERT INTO t VALUES (1), (2), (3)')

        assert result.rowcount == 3
        assert str(result) == '3 rows affected'

    def test_summary_rowcount_ignores_garbage(self):
        assert ClickhouseClient._summary_rowcount({}) == 0
        assert ClickhouseClient._summary_rowcount({'written_rows': 'n/a', 'result_rows': '2'}) == 2
        assert ClickhouseClient._summary_rowcount({'written_rows': None}) == 0

    @pytest.mark.asyncio
    async def test_query_runs_under_a_known_query_id(self):
        client = make_client()
        connection = FakeConnection(FakeStream([[(1,)]], ('id',)))
        client.connection = connection

        await client._run_query('SELECT 1')

        assert connection.settings['query_id'].startswith('dbcls-')
        # Cleared once the query is over: there is nothing left to kill.
        assert client._query_id is None

    @pytest.mark.asyncio
    async def test_progress_is_reported(self):
        client = make_client()
        client.connection = FakeConnection(FakeStream([[(1,), (2,)]], ('id',)))
        reported = []
        client.on_progress = reported.append

        await client._run_query('SELECT id FROM t')

        assert reported[-1] == 2

    @pytest.mark.asyncio
    async def test_progress_is_reported_block_by_block(self):
        client = make_client()
        client.connection = FakeConnection(FakeStream([[(1,), (2,)], [(3,)], [(4,), (5,)]], ('id',)))
        reported = []
        client.on_progress = reported.append

        await client._run_query('SELECT id FROM t')

        assert reported == [2, 3, 5]

    @pytest.mark.asyncio
    async def test_the_stream_is_closed_behind_the_query(self):
        stream = FakeStream([[(1,)]], ('id',))
        client = make_client()
        client.connection = FakeConnection(stream)

        await client._run_query('SELECT id FROM t')

        assert stream.closed

    @pytest.mark.asyncio
    async def test_cancel_returns_at_once_and_drops_the_connection(self):
        """Esc must not wait for the rest of the transfer."""
        gate = asyncio.Event()
        stream = FakeStream(
            [[(1,)], [(2,)]], ('id',), gate=gate, gate_before=1
        )
        client = make_client()
        client.connection = FakeConnection(stream)

        task = asyncio.ensure_future(client._run_query('SELECT id FROM t'))
        # Let the reader through the first block and into the blocked read.
        assert await await_for(lambda: stream.blocks_read == 1)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert client.connection is None
        assert client._query_id is None
        # The block being waited for never came, and the stream is closed
        # behind the query all the same.
        assert stream.blocks_read == 1
        assert stream.closed

    @pytest.mark.asyncio
    async def test_query_id_is_published_while_the_query_runs(self):
        """request_cancel has something to kill from the moment the query is
        sent — not only once rows start arriving."""
        gate = asyncio.Event()
        stream = FakeStream([[(1,)]], ('id',), gate=gate, gate_before=0)
        client = make_client()
        client.connection = FakeConnection(stream)

        task = asyncio.ensure_future(client._run_query('SELECT id FROM t'))
        assert await await_for(lambda: client._query_id is not None)

        query_id = client._query_id
        gate.set()
        await task

        assert query_id.startswith('dbcls-')


class FakeDriverClient:
    """The driver's async client, as far as opening and closing one goes."""

    def __init__(self, fail_close=False):
        self.closed = 0
        self.fail_close = fail_close

    async def close(self):
        self.closed += 1
        if self.fail_close:
            raise RuntimeError('session already gone')


@pytest.fixture
def driver(monkeypatch):
    """clickhouse_connect.get_async_client handing out FakeDriverClients; the
    list is every client it has made, with the arguments it was asked with."""
    made = []

    async def get_async_client(**kwargs):
        client = FakeDriverClient()
        client.kwargs = kwargs
        made.append(client)
        return client

    monkeypatch.setattr(clickhouse_connect, 'get_async_client', get_async_client)
    return made


class TestSessions:
    """The native async client holds an aiohttp session: dropping one without
    closing it is an "Unclosed client session" error in the log."""

    @pytest.mark.asyncio
    async def test_connect_opens_a_client_with_the_connection_settings(self, driver):
        client = make_client(compress=False)

        await client.connect()

        assert client.connection is driver[0]
        assert driver[0].kwargs == {
            'host': 'localhost', 'port': '8123', 'username': 'user',
            'password': 'pass', 'database': 'db', 'compress': False}

    @pytest.mark.asyncio
    async def test_a_dropped_connection_is_closed_by_the_next_connect(self, driver):
        client = make_client()
        await client.connect()

        # how a connection is dropped everywhere: after a cancel, a network
        # error, toggle_compression, change_database
        client.connection = None
        assert driver[0].closed == 0
        await client.connect()

        assert driver[0].closed == 1
        assert client.connection is driver[1] and driver[1].closed == 0

    @pytest.mark.asyncio
    async def test_close_drops_the_connection_and_closes_it(self, driver):
        client = make_client()
        await client.connect()

        await client.close()
        await client.close()

        assert client.connection is None
        assert driver[0].closed == 1

    @pytest.mark.asyncio
    async def test_a_client_that_will_not_close_does_not_stop_the_reconnect(self, driver):
        client = make_client()
        await client.connect()
        driver[0].fail_close = True
        client.connection = None

        await client.connect()

        assert client.connection is driver[1]

    def test_sessions_left_open_are_closed_at_exit(self, driver):
        """dbcls' loop runs in a daemon thread for the life of the program."""
        loop = asyncio.new_event_loop()
        thread = threading.Thread(target=loop.run_forever, daemon=True)
        thread.start()
        try:
            client = make_client()
            asyncio.run_coroutine_threadsafe(client.connect(), loop).result(2)

            clickhouse_module._close_at_exit()

            assert driver[0].closed == 1
            assert client.connection is None
        finally:
            loop.call_soon_threadsafe(loop.stop)
            thread.join(2)
            loop.close()

    @pytest.mark.asyncio
    async def test_a_client_whose_loop_has_stopped_is_left_alone_at_exit(self, driver):
        client = make_client()
        await client.connect()
        client._loop = asyncio.new_event_loop()     # one that is not running
        try:
            clickhouse_module._close_at_exit()
        finally:
            client._loop.close()

        assert driver[0].closed == 0


class TestRequestCancel:
    def test_supports_query_cancel(self):
        assert ClickhouseClient.SUPPORTS_QUERY_CANCEL is True

    def test_kills_the_running_query(self, monkeypatch):
        killed = []

        class FakeKillClient:
            def query(self, cmd, parameters=None):
                killed.append((cmd, parameters))
                return FakeQueryResult([['dbcls-42', 'waiting']])

            def command(self, cmd, parameters=None, settings=None):
                raise AssertionError('the query was killed; nothing to replace')

            def close(self):
                killed.append('closed')

        monkeypatch.setattr(
            clickhouse_connect, 'get_client', lambda **kwargs: FakeKillClient()
        )
        client = make_client()
        client._query_id = 'dbcls-42'

        client.request_cancel()

        assert wait_for(lambda: 'closed' in killed)
        cmd, parameters = killed[0]
        assert 'KILL QUERY' in cmd
        assert parameters == {'query_id': 'dbcls-42'}

    def test_no_query_running_is_a_no_op(self, monkeypatch):
        def fail(**kwargs):
            raise AssertionError('should not connect')

        monkeypatch.setattr(clickhouse_connect, 'get_client', fail)
        client = make_client()

        client.request_cancel()

    def test_kill_failure_is_swallowed(self, monkeypatch):
        def fail(**kwargs):
            raise RuntimeError('no route to host')

        monkeypatch.setattr(clickhouse_connect, 'get_client', fail)
        client = make_client()
        client._query_id = 'dbcls-42'

        client.request_cancel()  # the run is already being torn down

    def test_falls_back_to_replacing_the_query_without_privileges(self, monkeypatch):
        """A user with no grant on system.processes cannot KILL — but can still
        stop their own query by re-sending its query_id."""
        commands = []

        class FakeKillClient:
            def query(self, cmd, parameters=None):
                commands.append((cmd, parameters, None))
                raise RuntimeError(
                    "Code: 497. DB::Exception: mnikitenko: Not enough privileges. "
                    "To execute this query, it's necessary to have the grant "
                    "SELECT(query_id, user, query) ON system.processes. (ACCESS_DENIED)"
                )

            def command(self, cmd, parameters=None, settings=None):
                commands.append((cmd, parameters, settings))

            def close(self):
                commands.append('closed')

        monkeypatch.setattr(
            clickhouse_connect, 'get_client', lambda **kwargs: FakeKillClient()
        )
        client = make_client()
        client._query_id = 'dbcls-42'

        client.request_cancel()

        assert wait_for(lambda: 'closed' in commands)
        cmd, _, settings = commands[1]
        assert 'KILL' not in cmd
        assert settings == {'query_id': 'dbcls-42', 'replace_running_query': 1}

    def test_a_kill_that_matches_nothing_falls_back_too(self, monkeypatch):
        """KILL QUERY is allowed but sees no row — a row policy on
        system.processes, or the query not registered yet.  It succeeds, kills
        nothing, and the cancel used to be a silent no-op."""
        commands = []

        class FakeKillClient:
            def query(self, cmd, parameters=None):
                commands.append((cmd, parameters, None))
                return FakeQueryResult([])

            def command(self, cmd, parameters=None, settings=None):
                commands.append((cmd, parameters, settings))

            def close(self):
                commands.append('closed')

        monkeypatch.setattr(
            clickhouse_connect, 'get_client', lambda **kwargs: FakeKillClient()
        )
        client = make_client()
        client._query_id = 'dbcls-42'

        client.request_cancel()

        assert wait_for(lambda: 'closed' in commands)
        cmd, _, settings = commands[1]
        assert 'KILL' not in cmd
        assert settings == {'query_id': 'dbcls-42', 'replace_running_query': 1}

    def test_the_connection_is_closed_when_both_ways_fail(self, monkeypatch):
        closed = []

        class FakeKillClient:
            def query(self, cmd, parameters=None):
                raise RuntimeError('nope')

            def command(self, cmd, parameters=None, settings=None):
                raise RuntimeError('nope')

            def close(self):
                closed.append(True)

        monkeypatch.setattr(
            clickhouse_connect, 'get_client', lambda **kwargs: FakeKillClient()
        )
        client = make_client()
        client._query_id = 'dbcls-42'

        client.request_cancel()

        assert wait_for(lambda: closed)
