import contextlib
import ipaddress
import logging
import select
import signal
import threading
import time
import traceback
from collections import namedtuple
import re
from typing import Any, Optional
import pgspecial as special
import psycopg
import psycopg.sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
import sqlparse

from .packages.parseutils import strip_trailing_comments
from .redact import redact_sql, redact_text

sqlparse.engine.grouping.MAX_GROUPING_DEPTH = None
sqlparse.engine.grouping.MAX_GROUPING_TOKENS = None

from .packages.parseutils.meta import FunctionMetadata, ForeignKey

_logger = logging.getLogger(__name__)

ViewDef = namedtuple("ViewDef", "nspname relname relkind viewdef reloptions checkoption")


# we added this funcion to strip beginning comments
# because sqlparse didn't handle tem well.  It won't be needed if sqlparse
# does parsing of this situation better


def remove_beginning_comments(command):
    # Regular expression pattern to match comments
    pattern = r"^(/\*.*?\*/|--.*?)(?:\n|$)"

    # Find and remove all comments from the beginning
    cleaned_command = command
    comments = []
    match = re.match(pattern, cleaned_command, re.DOTALL)
    while match:
        comments.append(match.group())
        cleaned_command = cleaned_command[len(match.group()) :].lstrip()
        match = re.match(pattern, cleaned_command, re.DOTALL)

    return [cleaned_command, comments]


def register_typecasters(connection):
    """Casts date and timestamp values to string, resolves issues with out-of-range
    dates (e.g. BC) which psycopg can't handle"""
    for forced_text_type in [
        "date",
        "time",
        "timestamp",
        "timestamptz",
        "bytea",
        "json",
        "jsonb",
    ]:
        connection.adapters.register_loader(forced_text_type, psycopg.types.string.TextLoader)


def _decode_if_bytes(value):
    """psycopg returns text columns as raw bytes when the client encoding
    cannot be decoded (e.g. SQL_ASCII); decode defensively so callers can
    treat the value as a regular str. See issues #1484 and #1518."""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value


def _decode_row(row):
    """psycopg returns text columns as raw bytes when the client encoding
    cannot be decoded (e.g. SQL_ASCII); decode every scalar value and every
    array element so callers can treat the whole row as regular str values.
    See issues #1484 and #1518."""
    return [[_decode_if_bytes(item) for item in value] if isinstance(value, list) else _decode_if_bytes(value) for value in row]


def sql_ascii_rows(fallback_encoding):
    """psycopg row factory for SQL_ASCII connections.

    With client_encoding SQL_ASCII the server validates nothing, so psycopg
    hands text back as raw bytes. Rows come out with every such value decoded:
    as UTF-8 when the bytes are valid UTF-8, with ``fallback_encoding``
    otherwise (array elements included). Any other connection gets the plain
    tuples psycopg builds by default.
    """

    def decode(value):
        if isinstance(value, bytes):
            try:
                return value.decode("utf-8")
            except UnicodeDecodeError:
                return value.decode(fallback_encoding, "replace")
        if isinstance(value, list):
            return [decode(item) for item in value]
        return value

    def factory(cursor):
        if cursor.description is None or cursor.connection.info.encoding != "ascii":
            return tuple
        return lambda values: tuple(decode(value) for value in values)

    return factory


def split_meta_command(sql):
    """Cut a backslash command at its newline, the way psql does.

    Returns ``(command, rest)``: the first line, and whatever followed it,
    which is more statements to run. Anything that is not a backslash command
    comes back whole with an empty ``rest``, and so does ``\\ns``, which saves
    a query that may well span several lines. ``\\copy`` ends at the first
    newline where its parentheses are closed: ``\\copy (`` with the query on
    the next lines stays whole, a one-line ``\\copy`` is cut like psql's.

    Without the cut a pasted dump's "\\restrict KEY" swallowed the next line
    into its token (so the closing "\\unrestrict KEY" never matched), and any
    meta-command took the SQL after it as its arguments. The one rule serves
    both the prompt (PGExecute.run) and -c/-f (PGCli._execute_statements):
    two copies of it had already drifted apart on the ``\\ns`` exception.
    """
    stripped = sql.strip()
    first_line, newline, rest = stripped.partition("\n")
    if not newline or not first_line.startswith("\\"):
        return sql, ""
    command = first_line.split(maxsplit=1)[0]
    if command == "\\ns":
        return sql, ""
    if command == "\\copy":
        end = _end_of_balanced_line(stripped)
        if end is None:
            return sql, ""
        return stripped[:end], stripped[end + 1 :]
    return first_line, rest


def _end_of_balanced_line(sql):
    """Index of the first newline outside parentheses, or None.

    String literals (with E'' backslash escapes), quoted identifiers,
    dollar-quoted bodies and comments are skipped, so a ``)`` or a newline
    inside them does not count. Cutting every ``\\copy`` at its first newline
    (20-oct-2026) left "\\copy (" without its TO clause; never cutting it let a
    psql-style one-line ``\\copy`` swallow the statement on the next line.
    """
    depth, i, n = 0, 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "\n" and depth <= 0:
            return i
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            if end == -1:
                return None
            i = end  # the newline itself is looked at on the next pass
            continue
        elif sql.startswith("/*", i):
            nested, i = 1, i + 2
            while i < n and nested:
                if sql.startswith("/*", i):
                    nested, i = nested + 1, i + 2
                elif sql.startswith("*/", i):
                    nested, i = nested - 1, i + 2
                else:
                    i += 1
            continue
        elif ch in "'\"":
            backslash_escapes = ch == "'" and i > 0 and sql[i - 1] in "eE"
            i += 1
            while i < n:
                if backslash_escapes and sql[i] == "\\":
                    i += 2
                    continue
                if sql[i] == ch:
                    if i + 1 < n and sql[i + 1] == ch:  # '' or "" escapes itself
                        i += 2
                        continue
                    break
                i += 1
        elif ch == "$":
            match = re.match(r"\$\w*\$", sql[i:])
            if match:
                end = sql.find(match.group(0), i + len(match.group(0)))
                if end == -1:
                    return None
                i = end + len(match.group(0))
                continue
        i += 1
    return None


# pg3: I don't know what is this
@contextlib.contextmanager
def _sigint_ignored():
    """Ignore Ctrl-C inside the block (main thread only, where signals live)."""
    try:
        previous = signal.signal(signal.SIGINT, signal.SIG_IGN)
    except ValueError:
        # Not the main thread: signal handlers cannot be changed here.
        yield
        return
    try:
        yield
    finally:
        # None means the old handler was not set from Python.
        signal.signal(signal.SIGINT, previous if previous is not None else signal.default_int_handler)


def _cancel_handle_of(conn):
    """libpq's cancel key for ``conn``'s backend, or None if it has none."""
    try:
        return conn.pgconn.get_cancel()
    except Exception as e:
        _logger.debug("No cancel key for the connection: %r", e)
        return None


class ProtocolSafeCursor(psycopg.Cursor):
    """This class wraps and suppresses Protocol Errors with pgbouncer database.
    See https://github.com/dbcli/pgcli/pull/1097.
    Pgbouncer database is a virtual database with its own set of commands."""

    def __init__(self, *args, **kwargs):
        self.protocol_error = False
        self.protocol_message = ""
        super().__init__(*args, **kwargs)

    def __iter__(self):
        if self.protocol_error:
            raise StopIteration
        return super().__iter__()

    def fetchall(self):
        if self.protocol_error:
            return [(self.protocol_message,)]
        return super().fetchall()

    def fetchone(self):
        if self.protocol_error:
            return (self.protocol_message,)
        return super().fetchone()

    # def mogrify(self, query, params):
    #     args = [Literal(v).as_string(self.connection) for v in params]
    #     return query % tuple(args)
    #
    def execute(self, *args, **kwargs):
        try:
            super().execute(*args, **kwargs)
            self.protocol_error = False
            self.protocol_message = ""
        except psycopg.errors.ProtocolViolation as ex:
            self.protocol_error = True
            self.protocol_message = str(ex)
            _logger.debug("%s: %s" % (ex.__class__.__name__, ex))


class PGExecute:
    # The boolean argument to the current_schemas function indicates whether
    # implicit schemas, e.g. pg_catalog
    search_path_query = """
        SELECT * FROM unnest(current_schemas(true))"""

    schemata_query = """
        SELECT  nspname
        FROM    pg_catalog.pg_namespace
        ORDER BY 1 """

    tables_query = """
        SELECT  n.nspname schema_name,
                c.relname table_name
        FROM    pg_catalog.pg_class c
                LEFT JOIN pg_catalog.pg_namespace n
                    ON n.oid = c.relnamespace
        WHERE   c.relkind = ANY(%s)
        ORDER BY 1,2;"""

    databases_query = """
        SELECT d.datname
        FROM pg_catalog.pg_database d
        ORDER BY 1"""

    full_databases_query = """
        SELECT d.datname as "Name",
            pg_catalog.pg_get_userbyid(d.datdba) as "Owner",
            pg_catalog.pg_encoding_to_char(d.encoding) as "Encoding",
            d.datcollate as "Collate",
            d.datctype as "Ctype",
            pg_catalog.array_to_string(d.datacl, E'\n') AS "Access privileges",
            CASE WHEN pg_catalog.has_database_privilege(d.datname, 'CONNECT')
                THEN pg_catalog.pg_size_pretty(pg_catalog.pg_database_size(d.datname))
                ELSE 'No Access'
            END AS "Size"
        FROM pg_catalog.pg_database d
        ORDER BY 1"""

    socket_directory_query = """
        SELECT setting
        FROM pg_settings
        WHERE name = 'unix_socket_directories'
    """

    view_definition_query = """
        WITH v AS (SELECT %s::pg_catalog.regclass::pg_catalog.oid AS v_oid)
        SELECT nspname, relname, relkind,
               pg_catalog.pg_get_viewdef(c.oid, true),
               array_remove(array_remove(c.reloptions,'check_option=local'),
                            'check_option=cascaded') AS reloptions,
               CASE
                 WHEN 'check_option=local' = ANY (c.reloptions) THEN 'LOCAL'::text
                 WHEN 'check_option=cascaded' = ANY (c.reloptions) THEN 'CASCADED'::text
                 ELSE NULL
               END AS checkoption
        FROM pg_catalog.pg_class c
        LEFT JOIN pg_catalog.pg_namespace n ON (c.relnamespace = n.oid)
        JOIN v ON (c.oid = v.v_oid)"""

    function_definition_query = psycopg.sql.SQL("SELECT pg_catalog.pg_get_functiondef(%s::pg_catalog.{}::pg_catalog.oid)")

    def __init__(
        self,
        database=None,
        user=None,
        password=None,
        host=None,
        port=None,
        dsn=None,
        notify_callback=None,
        sql_ascii_fallback_encoding="latin-1",
        **kwargs,
    ):
        self._conn_params = {}
        self._is_virtual_database = None
        # For text a SQL_ASCII connection returns as bytes; see sql_ascii_rows().
        self.sql_ascii_fallback_encoding = sql_ascii_fallback_encoding
        self.conn: Optional[psycopg.Connection[Any]] = None
        # libpq's cancel key for self.conn's backend; see send_saved_cancel().
        self._cancel_handle: Optional[Any] = None
        self.dbname: Optional[str] = None
        self.user: Optional[str] = None
        self.password: Optional[str] = None
        self.host: Optional[str] = None
        self.port: Optional[str] = None
        self.server_version: Optional[str] = None
        self.extra_args = None
        self.notify_callback = notify_callback
        # Whether the connection runs in autocommit mode. Toggled via \autocommit
        # and preserved across reconnects.
        self.auto_commit = True
        self.connect(database, user, password, host, port, dsn, **kwargs)
        self.reset_expanded = None

    @property
    def _conn(self) -> psycopg.Connection[Any]:
        """Return connection, asserting it exists. Use for type-safe access."""
        assert self.conn is not None, "Connection not established"
        return self.conn

    def is_virtual_database(self):
        if self._is_virtual_database is None:
            self._is_virtual_database = self.is_protocol_error()
        return self._is_virtual_database

    def copy(self):
        """Returns a clone of the current executor, on the same server and database.

        It is built from the exact connection string in use. Rebuilt from the
        separate parameters, a DSN connection lost whatever \\c had changed
        (database, or the server and an SSH tunnel's endpoint): connect() keeps
        only the DSN when given one.
        """
        return self.__class__(
            dsn=self._conninfo(self._conn_params),
            sql_ascii_fallback_encoding=self.sql_ascii_fallback_encoding,
        )

    @staticmethod
    def _conninfo(conn_params):
        """The connection string for these parameters; loose ones override the DSN's."""
        if "dsn" in conn_params:
            other_params = {k: v for k, v in conn_params.items() if k != "dsn"}
            return make_conninfo(conn_params["dsn"], **other_params)
        return make_conninfo(**conn_params)

    def connect(
        self,
        database=None,
        user=None,
        password=None,
        host=None,
        port=None,
        dsn=None,
        reset_endpoint=False,
        **kwargs,
    ):
        conn_params = self._conn_params.copy()
        if reset_endpoint:
            # Connecting to a different server: the previous one's host, port,
            # hostaddr (an SSH tunnel's 127.0.0.1) and password must not carry
            # over, or the new connection dials the old endpoint.
            endpoint = ("host", "hostaddr", "port", "password")
            for key in endpoint:
                conn_params.pop(key, None)
            if conn_params.get("dsn"):
                parsed = {k: v for k, v in conninfo_to_dict(conn_params["dsn"]).items() if k not in endpoint}
                conn_params["dsn"] = make_conninfo(**parsed)

        new_params = {
            "dbname": database,
            "user": user,
            "password": password,
            "host": host,
            "port": port,
            "dsn": dsn,
        }
        new_params.update(kwargs)

        if new_params["dsn"]:
            # Preserve hostaddr when using DSN (needed for SSH tunnels with .pgpass)
            preserved_params = {"dsn": new_params["dsn"], "password": new_params["password"]}
            if "hostaddr" in new_params:
                preserved_params["hostaddr"] = new_params["hostaddr"]
            # connect_timeout is resolved by PGCli (--timeout / config default) and
            # must survive alongside the dsn, like hostaddr.
            if "connect_timeout" in new_params:
                preserved_params["connect_timeout"] = new_params["connect_timeout"]
            new_params = preserved_params

            if new_params["password"]:
                new_params["dsn"] = make_conninfo(new_params["dsn"], password=new_params.pop("password"))

        conn_params.update({k: v for k, v in new_params.items() if v})

        conn = psycopg.connect(self._conninfo(conn_params))
        conn.cursor_factory = ProtocolSafeCursor
        conn.row_factory = sql_ascii_rows(self.sql_ascii_fallback_encoding)

        self._conn_params = conn_params
        if self.conn:
            self.conn.close()
        self.conn = conn
        self.conn.autocommit = self.auto_commit
        # Taken while the connection is open: psycopg may close it mid-cancel.
        self._cancel_handle = _cancel_handle_of(conn)

        if self.notify_callback is not None:
            self.conn.add_notify_handler(self.notify_callback)

        # When we connect using a DSN, we don't really know what db,
        # user, etc. we connected to. Let's read it.
        # Note: moved this after setting autocommit because of #664.
        dsn_parameters = conn.info.get_parameters()

        if dsn_parameters:
            self.dbname = dsn_parameters.get("dbname")
            self.user = dsn_parameters.get("user")
            self.host = dsn_parameters.get("host")
            self.port = dsn_parameters.get("port")
        else:
            self.dbname = conn_params.get("database")
            self.user = conn_params.get("user")
            self.host = conn_params.get("host")
            self.port = conn_params.get("port")

        self.password = password
        self.extra_args = kwargs

        if not self.host:
            self.host = "pgbouncer" if self.is_virtual_database() else self.get_socket_directory()

        self.pid = conn.info.backend_pid
        self.superuser = conn.info.parameter_status("is_superuser") in ("on", "1")
        self.server_version = conn.info.parameter_status("server_version") or ""

        # _set_wait_callback(self.is_virtual_database())

        if not self.is_virtual_database():
            register_typecasters(conn)

    @property
    def short_host(self):
        if not self.host:
            return ""
        try:
            ipaddress.ip_address(self.host)
            return self.host
        except ValueError:
            pass
        if "," in self.host:
            host, _, _ = self.host.partition(",")
        else:
            host = self.host
        short_host, _, _ = host.partition(".")
        return short_host

    def _select_one(self, cur, sql):
        """
        Helper method to run a select and retrieve a single field value
        :param cur: cursor
        :param sql: string
        :return: string
        """
        cur.execute(sql)
        return cur.fetchone()

    def failed_transaction(self):
        return self.conn.info.transaction_status == psycopg.pq.TransactionStatus.INERROR  # type: ignore[union-attr]

    def valid_transaction(self):
        status = self.conn.info.transaction_status  # type: ignore[union-attr]
        return status == psycopg.pq.TransactionStatus.ACTIVE or status == psycopg.pq.TransactionStatus.INTRANS

    def is_connection_closed(self):
        return self.conn.info.transaction_status == psycopg.pq.TransactionStatus.UNKNOWN  # type: ignore[union-attr]

    @property
    def transaction_indicator(self):
        if self.is_connection_closed():
            return "?"
        if self.failed_transaction():
            return "!"
        if self.valid_transaction():
            return "*"
        return ""

    def run(
        self,
        statement,
        pgspecial=None,
        exception_formatter=None,
        on_error_resume=False,
        explain_mode=False,
        restrict_token=None,
        notice_callback=None,
    ):
        """Execute the sql in the database and return the results.

        :param statement: A string containing one or more sql statements
        :param pgspecial: PGSpecial object
        :param exception_formatter: A callable that accepts an Exception and
               returns a formatted (title, rows, headers, status) tuple that can
               act as a query result. If an exception_formatter is not supplied,
               psycopg2 exceptions are always raised.
        :param on_error_resume: Bool. If true, queries following an exception
               (assuming exception_formatter has been supplied) continue to
               execute.

        :return: Generator yielding tuples containing
                 (title, rows, headers, status, query, success, is_special)
        """

        # Remove spaces and EOL
        statement = statement.strip()
        if not statement:  # Empty string
            yield None, None, None, None, statement, False, False

        # sql parse doesn't split on a comment first + special
        # so we're going to do it

        removed_comments = []
        sqlarr = []
        cleaned_command = ""

        # could skip if statement doesn't match ^-- or ^/*
        cleaned_command, removed_comments = remove_beginning_comments(statement)

        sqlarr = sqlparse.split(cleaned_command)

        # now re-add the beginning comments if there are any, so that they show up in
        # log files etc when running these commands

        if len(removed_comments) > 0:
            sqlarr = removed_comments + sqlarr

        # run each sql query
        sqlarr = list(sqlarr)
        while sqlarr:
            sql, rest = split_meta_command(sqlarr.pop(0))
            if rest:
                # What followed the backslash command on later lines.
                sqlarr[:0] = sqlparse.split(rest)
            # Remove spaces, eol and semi-colons.
            # Strip trailing comments first so rstrip(";") works when there are
            # comments after the semicolon, e.g.:
            #   vacuum freeze verbose t; -- 82% towards emergency
            # Not sqlparse's strip_comments: it reads "#" as a comment marker,
            # which in PostgreSQL is the bitwise XOR operator (issue #1646).
            sql = strip_trailing_comments(sql).strip().rstrip(";")
            sql = sql.strip()
            if not sql:
                continue
            try:
                # Try special (backslash / meta) commands FIRST, regardless of
                # explain mode. Otherwise, with explain mode (F5) on, commands
                # like \q, \d, exit, named queries, \i, \autocommit would get
                # the EXPLAIN prefix prepended and be shipped to the server as
                # invalid SQL -- leaving the user unable to even quit.
                if pgspecial:
                    # \G is treated specially since we have to set the expanded output.
                    if sql.endswith("\\G"):
                        if not pgspecial.expanded_output:
                            pgspecial.expanded_output = True
                            self.reset_expanded = True
                        sql = sql[:-2].strip()

                    # Block meta-commands during restricted mode (CVE-2025-8714).
                    # The token may be a callable, read per statement: a
                    # \restrict earlier in the same submission must already
                    # count, as it does in psql.
                    token = restrict_token() if callable(restrict_token) else restrict_token
                    if token and sql.startswith("\\"):
                        cmd_name = sql.split()[0] if sql.split() else sql
                        if cmd_name != "\\unrestrict":
                            yield (None, None, None, "Restricted mode active: only \\unrestrict is allowed", sql, False, True)
                            continue

                    # First try to run each query as special
                    _logger.debug("Trying a pgspecial command. sql: %r", redact_sql(sql))
                    try:
                        cur = self.conn.cursor()  # type: ignore[union-attr]
                    except psycopg.InterfaceError:
                        # edge case when connection is already closed, but we
                        # don't need cursor for special_cmd.arg_type == NO_QUERY.
                        # See https://github.com/dbcli/pgcli/issues/1014.
                        cur = None
                    try:
                        response = pgspecial.execute(cur, sql)
                        if cur and cur.protocol_error:
                            yield None, None, None, cur.protocol_message, statement, False, False
                            # this would close connection. We should reconnect.
                            self.connect()
                            continue
                        for result in response:
                            # e.g. execute_from_file already appends these
                            if len(result) < 7:
                                yield result + (sql, True, True)
                            else:
                                yield result
                        continue
                    except special.CommandNotFound:
                        # An unrecognized backslash command would be shipped to
                        # the server as SQL and die with a confusing
                        # 'syntax error at or near "\"'. Fail it client-side
                        # with a friendly message instead (psql meta-commands
                        # like \set / \i / \echo are client features pgcli does
                        # not implement). Note a missing semicolon glues the
                        # next statement onto it, so show only the command word.
                        if sql.startswith("\\"):
                            cmd_name = sql.split()[0].splitlines()[0]
                            yield (
                                None,
                                None,
                                None,
                                f"Unrecognized command: {cmd_name}. psql meta-commands (\\set, \\i, \\echo, ...) "
                                "are not supported by pgcli. Try \\? for available commands.",
                                sql,
                                False,
                                True,
                            )
                            # Honor on_error semantics like a server error would:
                            # with STOP, nothing after the bad command runs.
                            if not on_error_resume:
                                break
                            continue

                # Not a special command, so execute as normal sql. The EXPLAIN
                # prefix is applied ONLY here, to real SQL, so special commands
                # keep working while explain mode is on (see comment above).
                if explain_mode:
                    sql = self.explain_mode_sql(sql)

                yield self.execute_normal_sql(sql, notice_callback=notice_callback) + (sql, True, False)
            except psycopg.DatabaseError as e:
                # The server's message echoes the statement (LINE 1: ...), the
                # traceback carries the message: both are redacted too.
                _logger.error("sql: %r, error: %r", redact_sql(sql), redact_text(e))
                _logger.error("traceback: %r", redact_text(traceback.format_exc()))

                if self._must_raise(e) or not exception_formatter:
                    raise

                yield None, None, None, exception_formatter(e), sql, False, False

                if not on_error_resume:
                    break
            finally:
                if self.reset_expanded:
                    pgspecial.expanded_output = False
                    self.reset_expanded = None

    def _must_raise(self, e):
        """Return true if e is an error that should not be caught in ``run``.

        An uncaught error will prompt the user to reconnect; as long as we
        detect that the connection is still open, we catch the error, as
        reconnecting won't solve that problem.

        :param e: DatabaseError. An exception raised while executing a query.

        :return: Bool. True if ``run`` must raise this exception.

        """
        return self.conn.closed != 0  # type: ignore[union-attr]

    def _end_stray_copy(self, cancel):
        """Finish a COPY that cursor.execute() started and then refused.

        Without this the connection stays in the COPY state for the rest of
        the session.

        :param cancel: Bool. Whether a COPY TO STDOUT may be cancelled, which
            would abort a transaction, instead of read to the end.
        """
        pgconn = self.conn.pgconn  # type: ignore[union-attr]
        nonblocking = pgconn.nonblocking
        # Blocking mode, so libpq waits for the server instead of us polling.
        pgconn.nonblocking = 0
        try:
            try:
                # COPY FROM STDIN: abort it without sending any data.
                pgconn.put_copy_end(b"use \\copy instead")
            except psycopg.OperationalError:
                # COPY TO STDOUT: its rows are thrown away, so stop it rather
                # than read a big table to the end, then drain what was sent.
                if cancel:
                    try:
                        self.conn.cancel()  # type: ignore[union-attr]
                    except psycopg.Error as e:
                        _logger.debug("Could not cancel the COPY, reading it to the end: %s", e)
                while pgconn.get_copy_data(0)[0] > 0:
                    pass
            while pgconn.get_result() is not None:
                pass
        finally:
            pgconn.nonblocking = nonblocking

    def recover_from_interrupt(self, timeout=5.0):
        """Leave the connection usable after Ctrl-C interrupted a query.

        psycopg answers the first Ctrl-C by cancelling the query and then
        reading the server's reply. A second Ctrl-C during that cleanup, easy
        over an SSH tunnel where it takes a round trip or two, interrupts it:
        the cancel may never be sent and the reply is never read, so every
        later statement fails with "another command is already in progress"
        while the query keeps running on the server.

        Returns "idle" when the connection was not busy, "drained" once the
        query is cancelled and its reply read, or "closed" when the server did
        not answer within ``timeout`` and the connection had to be given up,
        so that the next statement reconnects. When psycopg already closed the
        connection, returns "recancelled" once the cancel saved at connect
        time went out, or "lost" if it could not be sent.
        """
        conn = self.conn
        if conn is None:
            return "idle"
        if conn.closed:
            # psycopg >= 3.3.9 closes the connection itself when a second
            # Ctrl-C interrupts its cancel (psycopg #1435). The connection can
            # no longer cancel anything, and the server only notices the
            # client is gone when it next sends data.
            if self._cancel_handle is None:
                return "idle"
            return "recancelled" if self.send_saved_cancel() else "lost"
        if conn.info.transaction_status != psycopg.pq.TransactionStatus.ACTIVE:
            return "idle"
        try:
            # cancel_safe() is psycopg >= 3.2; cancel() blocks but works on 3.0.
            if hasattr(conn, "cancel_safe"):
                conn.cancel_safe(timeout=timeout)
            else:
                conn.cancel()
        except Exception as e:
            _logger.debug("Cancel after an interrupted query failed: %r", e)
        if self._drain_results(timeout):
            return "drained"
        _logger.debug("Connection still busy %ss after the cancel, closing it", timeout)
        conn.close()
        return "closed"

    def abandon_connection(self, timeout=2.0):
        """Close the connection, first cancelling whatever it still runs.

        For when the user interrupts the recovery itself: closing alone would
        leave the query running on the server, which only notices the client
        is gone when it next sends it data. Ctrl-C is ignored for the at most
        ``timeout`` seconds the cancel takes, so it always goes out.
        """
        conn = self.conn
        if conn is None:
            return
        if conn.closed:
            self.send_saved_cancel(timeout)
            return
        try:
            if conn.info.transaction_status == psycopg.pq.TransactionStatus.ACTIVE:
                with _sigint_ignored():
                    if hasattr(conn, "cancel_safe"):
                        conn.cancel_safe(timeout=timeout)
                    else:
                        conn.cancel()
        except (Exception, KeyboardInterrupt) as e:
            # Best effort: the connection is closed below either way.
            _logger.debug("Cancel before closing failed: %r", e)
        finally:
            conn.close()

    def send_saved_cancel(self, timeout=2.0):
        """Cancel the backend's query with the key saved at connect time.

        It still works once the connection is closed. Ctrl-C is ignored while
        it is sent, for at most ``timeout`` seconds; the key is used only once,
        since the backend goes away with the closed connection. Returns True
        if the cancel request went out.
        """
        handle, self._cancel_handle = self._cancel_handle, None
        if handle is None:
            return False
        sent = threading.Event()

        def send():
            try:
                handle.cancel()
                sent.set()
            except Exception as e:
                _logger.debug("Cancel with the saved key failed: %r", e)

        # In a thread because libpq's cancel blocks with no timeout of its own.
        thread = threading.Thread(target=send, name="pgcli-cancel", daemon=True)
        with _sigint_ignored():
            thread.start()
            thread.join(timeout)
        return sent.is_set()

    def _drain_results(self, timeout):
        """Read and discard the reply of the query in flight.

        Waits at most ``timeout`` seconds; returns True once the connection is
        idle again.
        """
        pgconn = self.conn.pgconn  # type: ignore[union-attr]
        deadline = time.monotonic() + timeout
        try:
            while True:
                pgconn.consume_input()
                if pgconn.is_busy():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    select.select([pgconn.socket], [], [], remaining)
                    continue
                if pgconn.get_result() is None:
                    return True
        except psycopg.Error as e:
            _logger.debug("Draining an interrupted query failed: %r", e)
            return False

    def execute_normal_sql(self, split_sql, notice_callback=None):
        """Returns tuple (title, rows, headers, status)

        :param notice_callback: Optional callable that receives each NOTICE
               message as it arrives from the server. When provided, NOTICEs
               are streamed to the callback in real time instead of being
               accumulated in the title field. Useful for long-running
               commands like VACUUM VERBOSE, ANALYZE VERBOSE, REINDEX, etc.
        """
        _logger.debug("Regular sql statement. sql: %r", redact_sql(split_sql))

        title = ""

        def handle_notices(n):
            nonlocal title
            msg = ""
            if n.message_primary is not None:
                msg += n.message_primary
            if n.message_detail is not None:
                msg += f"\n{n.message_detail}"
            if notice_callback and msg:
                notice_callback(msg)
            else:
                title = f"{title}\n{msg}" if msg else title

        self.conn.add_notice_handler(handle_notices)  # type: ignore[union-attr]
        # One handler per statement, removed when the statement is done: left
        # in place they pile up, and with notice_callback every NOTICE would be
        # echoed once per statement run so far on this connection.
        try:
            if self.is_virtual_database() and "show help" in split_sql.lower():
                # see https://github.com/psycopg/psycopg/issues/303
                # special case "show help" in pgbouncer
                res = self.conn.pgconn.exec_(split_sql.encode())  # type: ignore[union-attr]
                return title, None, None, res.command_status.decode()

            cur = self.conn.cursor()  # type: ignore[union-attr]
            # Read it now: during the COPY the status only says ACTIVE.
            outside_transaction = self.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE  # type: ignore[union-attr]
            try:
                cur.execute(split_sql)
            except psycopg.ProgrammingError as e:
                # psycopg refuses COPY ... TO STDOUT / FROM STDIN here, but only
                # after the server has already entered the COPY state, which leaves
                # the connection busy: every later statement then fails with
                # "another command is already in progress" and pgcli believes a
                # transaction is open. Close the COPY before reporting the error.
                if self.conn.info.transaction_status != psycopg.pq.TransactionStatus.ACTIVE:  # type: ignore[union-attr]
                    raise
                self._end_stray_copy(cancel=outside_transaction)
                raise psycopg.ProgrammingError("COPY to STDOUT or from STDIN is not supported, use \\copy instead") from e

            # cur.description will be None for operations that do not return
            # rows.
            if cur.description:
                headers = [x[0] for x in cur.description]
                return title, cur, headers, cur.statusmessage
            elif cur.protocol_error:
                _logger.debug("Protocol error, unsupported command.")
                return title, None, None, cur.protocol_message
            else:
                _logger.debug("No rows in result.")
                return title, None, None, cur.statusmessage
        finally:
            self.conn.remove_notice_handler(handle_notices)  # type: ignore[union-attr]

    def search_path(self):
        """Returns the current search path as a list of schema names"""

        try:
            with self.conn.cursor() as cur:  # type: ignore[union-attr]
                _logger.debug("Search path query. sql: %r", self.search_path_query)
                cur.execute(self.search_path_query)
                return [x[0] for x in cur.fetchall()]
        except psycopg.ProgrammingError:
            fallback = "SELECT * FROM current_schemas(true)"
            with self.conn.cursor() as cur:  # type: ignore[union-attr]
                _logger.debug("Search path query. sql: %r", fallback)
                cur.execute(fallback)
                return cur.fetchone()[0]

    def ssl_state(self):
        """Return ``(in_use, sslmode)`` for the current connection, as libpq
        sees it on the client side.

        ``sslmode`` is the effective value, so one nobody set reads as libpq's
        default, "prefer". Protocol and cipher are left out on purpose: psycopg
        does not expose PQsslAttribute, and pg_stat_ssl describes the server's
        side, which behind a pooler is a different hop.
        """
        if self.conn is None:
            return False, None
        pgconn = self.conn.pgconn
        sslmode = None
        for option in pgconn.info:
            if option.keyword == b"sslmode":
                sslmode = option.val.decode() if option.val else None
                break
        return bool(pgconn.ssl_in_use), sslmode

    def view_definition(self, spec):
        """Returns the SQL defining views described by `spec`"""

        # 2: relkind, v or m (materialized)
        # 4: reloptions, null
        # 5: checkoption: local or cascaded
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            sql = self.view_definition_query
            _logger.debug("View Definition Query. sql: %r\nspec: %r", sql, spec)
            try:
                cur.execute(sql, (spec,))
            except psycopg.ProgrammingError:
                raise RuntimeError(f"View {spec} does not exist.")
            except psycopg.Error as e:
                # Anything else the server refuses, typically
                # InFailedSqlTransaction (25P02) when \ev runs inside an
                # aborted transaction. The REPL only catches RuntimeError
                # around the editor commands, so let the caller print the
                # server message instead of crashing (upstream issue #1392).
                raise RuntimeError(str(e).strip())
            result = ViewDef(*cur.fetchone())
            if result.relkind == "m":
                template = "CREATE OR REPLACE MATERIALIZED VIEW {name} AS \n{stmt}"
            else:
                template = "CREATE OR REPLACE VIEW {name} AS \n{stmt}"
            return (
                psycopg.sql
                .SQL(template)
                .format(
                    name=psycopg.sql.Identifier(result.nspname, result.relname),
                    stmt=psycopg.sql.SQL(result.viewdef),
                )
                .as_string(self.conn)
            )

    def function_definition(self, spec):
        """Returns the SQL defining functions described by `spec`"""

        lookup_type = "regprocedure" if spec.rstrip().endswith(")") else "regproc"
        sql = self.function_definition_query.format(psycopg.sql.Identifier(lookup_type))
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Function Definition Query. sql: %r\nspec: %r", sql, spec)
            try:
                cur.execute(sql, (spec,))
                result = cur.fetchone()
                return result[0]
            except psycopg.errors.AmbiguousFunction:
                raise
            except psycopg.ProgrammingError:
                raise RuntimeError(f"Function {spec} does not exist.")
            except psycopg.Error as e:
                # Same as view_definition(): \ef inside an aborted
                # transaction raised InFailedSqlTransaction straight through
                # the REPL (upstream issue #1392).
                raise RuntimeError(str(e).strip())

    def schemata(self):
        """Returns a list of schema names in the database"""

        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Schemata Query. sql: %r", self.schemata_query)
            cur.execute(self.schemata_query)
            return [x[0] for x in cur.fetchall()]

    def _relations(self, kinds=("r", "p", "f", "v", "m")):
        """Get table or view name metadata

        :param kinds: list of postgres relkind filters:
                'r' - table
                'p' - partitioned table
                'f' - foreign table
                'v' - view
                'm' - materialized view
        :return: (schema_name, rel_name) tuples
        """

        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            # sql = cur.mogrify(self.tables_query, kinds)
            # _logger.debug("Tables Query. sql: %r", sql)
            cur.execute(self.tables_query, [kinds])
            yield from cur

    def tables(self):
        """Yields (schema_name, table_name) tuples"""
        yield from self._relations(kinds=["r", "p", "f"])

    def views(self):
        """Yields (schema_name, view_name) tuples.

        Includes both views and and materialized views
        """
        yield from self._relations(kinds=["v", "m"])

    def _columns(self, kinds=("r", "p", "f", "v", "m")):
        """Get column metadata for tables and views

        :param kinds: kinds: list of postgres relkind filters:
                'r' - table
                'p' - partitioned table
                'f' - foreign table
                'v' - view
                'm' - materialized view
        :return: list of (schema_name, relation_name, column_name, column_type) tuples
        """

        if self.conn.info.server_version >= 80400:  # type: ignore[union-attr]
            columns_query = """
                SELECT  nsp.nspname schema_name,
                        cls.relname table_name,
                        att.attname column_name,
                        att.atttypid::regtype::text type_name,
                        att.atthasdef AS has_default,
                        pg_catalog.pg_get_expr(def.adbin, def.adrelid, true) as default
                FROM    pg_catalog.pg_attribute att
                        INNER JOIN pg_catalog.pg_class cls
                            ON att.attrelid = cls.oid
                        INNER JOIN pg_catalog.pg_namespace nsp
                            ON cls.relnamespace = nsp.oid
                        LEFT OUTER JOIN pg_attrdef def
                            ON def.adrelid = att.attrelid
                            AND def.adnum = att.attnum
                WHERE   cls.relkind = ANY(%s)
                        AND NOT att.attisdropped
                        AND att.attnum  > 0
                ORDER BY 1, 2, att.attnum"""
        else:
            columns_query = """
                SELECT  nsp.nspname schema_name,
                        cls.relname table_name,
                        att.attname column_name,
                        typ.typname type_name,
                        NULL AS has_default,
                        NULL AS default
                FROM    pg_catalog.pg_attribute att
                        INNER JOIN pg_catalog.pg_class cls
                            ON att.attrelid = cls.oid
                        INNER JOIN pg_catalog.pg_namespace nsp
                            ON cls.relnamespace = nsp.oid
                        INNER JOIN pg_catalog.pg_type typ
                            ON typ.oid = att.atttypid
                WHERE   cls.relkind = ANY(%s)
                        AND NOT att.attisdropped
                        AND att.attnum  > 0
                ORDER BY 1, 2, att.attnum"""

        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            # sql = cur.mogrify(columns_query, kinds)
            # _logger.debug("Columns Query. sql: %r", sql)
            cur.execute(columns_query, [kinds])
            yield from cur

    def table_columns(self):
        yield from self._columns(kinds=["r", "p", "f"])

    def view_columns(self):
        yield from self._columns(kinds=["v", "m"])

    def databases(self):
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Databases Query. sql: %r", self.databases_query)
            cur.execute(self.databases_query)
            return [x[0] for x in cur.fetchall()]

    def full_databases(self):
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Databases Query. sql: %r", self.full_databases_query)
            cur.execute(self.full_databases_query)
            headers = [x[0] for x in cur.description]
            return cur.fetchall(), headers, cur.statusmessage

    def roles(self):
        """Yields role names that can be used with SET ROLE."""
        query = """
            SELECT rolname
            FROM pg_catalog.pg_roles
            ORDER BY rolname
        """
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Roles Query. sql: %r", query)
            cur.execute(query)
            return [x[0] for x in cur.fetchall()]

    def settings(self):
        """Returns available PostgreSQL settings for SET command."""
        query = """
            SELECT name
            FROM pg_catalog.pg_settings
            WHERE context != 'internal'
            ORDER BY name
        """
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Settings Query. sql: %r", query)
            cur.execute(query)
            return [x[0] for x in cur.fetchall()]

    def is_protocol_error(self):
        query = "SELECT 1"
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Simple Query. sql: %r", query)
            cur.execute(query)
            return bool(cur.protocol_error)

    def get_socket_directory(self):
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Socket directory Query. sql: %r", self.socket_directory_query)
            cur.execute(self.socket_directory_query)
            result = cur.fetchone()
            return _decode_if_bytes(result[0]) if result else ""

    def foreignkeys(self):
        """Yields ForeignKey named tuples"""

        if self.conn.info.server_version < 90000:  # type: ignore[union-attr]
            return

        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            query = """
                SELECT s_p.nspname AS parentschema,
                       t_p.relname AS parenttable,
                       unnest((
                        select
                            array_agg(attname ORDER BY i)
                        from
                            (select unnest(confkey) as attnum, generate_subscripts(confkey, 1) as i) x
                            JOIN pg_catalog.pg_attribute c USING(attnum)
                            WHERE c.attrelid = fk.confrelid
                        )) AS parentcolumn,
                       s_c.nspname AS childschema,
                       t_c.relname AS childtable,
                       unnest((
                        select
                            array_agg(attname ORDER BY i)
                        from
                            (select unnest(conkey) as attnum, generate_subscripts(conkey, 1) as i) x
                            JOIN pg_catalog.pg_attribute c USING(attnum)
                            WHERE c.attrelid = fk.conrelid
                        )) AS childcolumn
                FROM pg_catalog.pg_constraint fk
                JOIN pg_catalog.pg_class      t_p ON t_p.oid = fk.confrelid
                JOIN pg_catalog.pg_namespace  s_p ON s_p.oid = t_p.relnamespace
                JOIN pg_catalog.pg_class      t_c ON t_c.oid = fk.conrelid
                JOIN pg_catalog.pg_namespace  s_c ON s_c.oid = t_c.relnamespace
                WHERE fk.contype = 'f';
                """
            _logger.debug("Functions Query. sql: %r", query)
            cur.execute(query)
            for row in cur:
                yield ForeignKey(*row)

    def functions(self):
        """Yields FunctionMetadata named tuples"""

        if self.conn.info.server_version >= 110000:  # type: ignore[union-attr]
            query = """
                SELECT n.nspname schema_name,
                        p.proname func_name,
                        p.proargnames,
                        COALESCE(proallargtypes::regtype[], proargtypes::regtype[])::text[],
                        p.proargmodes,
                        prorettype::regtype::text return_type,
                        p.prokind = 'a' is_aggregate,
                        p.prokind = 'w' is_window,
                        p.proretset is_set_returning,
                        d.deptype = 'e' is_extension,
                        pg_get_expr(proargdefaults, 0) AS arg_defaults
                FROM pg_catalog.pg_proc p
                        INNER JOIN pg_catalog.pg_namespace n
                            ON n.oid = p.pronamespace
                LEFT JOIN pg_depend d ON d.objid = p.oid and d.deptype = 'e'
                WHERE p.prorettype::regtype != 'trigger'::regtype
                ORDER BY 1, 2
                """
        elif self.conn.info.server_version > 90000:  # type: ignore[union-attr]
            query = """
                SELECT n.nspname schema_name,
                        p.proname func_name,
                        p.proargnames,
                        COALESCE(proallargtypes::regtype[], proargtypes::regtype[])::text[],
                        p.proargmodes,
                        prorettype::regtype::text return_type,
                        p.proisagg is_aggregate,
                        p.proiswindow is_window,
                        p.proretset is_set_returning,
                        d.deptype = 'e' is_extension,
                        pg_get_expr(proargdefaults, 0) AS arg_defaults
                FROM pg_catalog.pg_proc p
                        INNER JOIN pg_catalog.pg_namespace n
                            ON n.oid = p.pronamespace
                LEFT JOIN pg_depend d ON d.objid = p.oid and d.deptype = 'e'
                WHERE p.prorettype::regtype != 'trigger'::regtype
                ORDER BY 1, 2
                """
        elif self.conn.info.server_version >= 80400:  # type: ignore[union-attr]
            query = """
                SELECT n.nspname schema_name,
                        p.proname func_name,
                        p.proargnames,
                        COALESCE(proallargtypes::regtype[], proargtypes::regtype[])::text[],
                        p.proargmodes,
                        prorettype::regtype::text,
                        p.proisagg is_aggregate,
                        false is_window,
                        p.proretset is_set_returning,
                        d.deptype = 'e' is_extension,
                        NULL AS arg_defaults
                FROM pg_catalog.pg_proc p
                        INNER JOIN pg_catalog.pg_namespace n
                            ON n.oid = p.pronamespace
                LEFT JOIN pg_depend d ON d.objid = p.oid and d.deptype = 'e'
                WHERE p.prorettype::regtype != 'trigger'::regtype
                ORDER BY 1, 2
                """
        else:
            query = """
                SELECT n.nspname schema_name,
                        p.proname func_name,
                        p.proargnames,
                        NULL arg_types,
                        NULL arg_modes,
                        '' ret_type,
                        p.proisagg is_aggregate,
                        false is_window,
                        p.proretset is_set_returning,
                        d.deptype = 'e' is_extension,
                        NULL AS arg_defaults
                FROM pg_catalog.pg_proc p
                        INNER JOIN pg_catalog.pg_namespace n
                            ON n.oid = p.pronamespace
                LEFT JOIN pg_depend d ON d.objid = p.oid and d.deptype = 'e'
                WHERE p.prorettype::regtype != 'trigger'::regtype
                ORDER BY 1, 2
                """

        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            _logger.debug("Functions Query. sql: %r", query)
            cur.execute(query)
            for row in cur:
                yield FunctionMetadata(*_decode_row(row))

    def datatypes(self):
        """Yields tuples of (schema_name, type_name)"""

        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            if self.conn.info.server_version > 90000:  # type: ignore[union-attr]
                query = """
                    SELECT n.nspname schema_name,
                           t.typname type_name
                    FROM   pg_catalog.pg_type t
                           INNER JOIN pg_catalog.pg_namespace n
                              ON n.oid = t.typnamespace
                    WHERE ( t.typrelid = 0  -- non-composite types
                            OR (  -- composite type, but not a table
                                  SELECT c.relkind = 'c'
                                  FROM pg_catalog.pg_class c
                                  WHERE c.oid = t.typrelid
                                )
                          )
                          AND NOT EXISTS( -- ignore array types
                                SELECT  1
                                FROM    pg_catalog.pg_type el
                                WHERE   el.oid = t.typelem AND el.typarray = t.oid
                              )
                          AND n.nspname <> 'pg_catalog'
                          AND n.nspname <> 'information_schema'
                    ORDER BY 1, 2;
                    """
            else:
                query = """
                    SELECT n.nspname schema_name,
                      pg_catalog.format_type(t.oid, NULL) type_name
                    FROM pg_catalog.pg_type t
                         LEFT JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
                    WHERE (t.typrelid = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid))
                      AND t.typname !~ '^_'
                          AND n.nspname <> 'pg_catalog'
                          AND n.nspname <> 'information_schema'
                      AND pg_catalog.pg_type_is_visible(t.oid)
                    ORDER BY 1, 2;
                """
            _logger.debug("Datatypes Query. sql: %r", query)
            cur.execute(query)
            yield from cur

    def casing(self):
        """Yields the most common casing for names used in db functions"""
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            query = r"""
          WITH Words AS (
                SELECT regexp_split_to_table(prosrc, '\W+') AS Word, COUNT(1)
                FROM pg_catalog.pg_proc P
                JOIN pg_catalog.pg_namespace N ON N.oid = P.pronamespace
                JOIN pg_catalog.pg_language L ON L.oid = P.prolang
                WHERE L.lanname IN ('sql', 'plpgsql')
                AND N.nspname NOT IN ('pg_catalog', 'information_schema')
                GROUP BY Word
            ),
            OrderWords AS (
                SELECT Word,
                    ROW_NUMBER() OVER(PARTITION BY LOWER(Word) ORDER BY Count DESC)
                FROM Words
                WHERE Word ~* '.*[a-z].*'
            ),
            Names AS (
                --Column names
                SELECT attname AS Name
                FROM pg_catalog.pg_attribute
                UNION -- Table/view names
                SELECT relname
                FROM pg_catalog.pg_class
                UNION -- Function names
                SELECT proname
                FROM pg_catalog.pg_proc
                UNION -- Type names
                SELECT typname
                FROM pg_catalog.pg_type
                UNION -- Schema names
                SELECT nspname
                FROM pg_catalog.pg_namespace
                UNION -- Parameter names
                SELECT unnest(proargnames)
                FROM pg_proc
            )
            SELECT Word
            FROM OrderWords
            WHERE LOWER(Word) IN (SELECT Name FROM Names)
            AND Row_Number = 1;
            """
            _logger.debug("Casing Query. sql: %r", query)
            cur.execute(query)
            for row in cur:
                yield row[0]

    @staticmethod
    def explain_prefix():
        return "EXPLAIN (ANALYZE, COSTS, VERBOSE, BUFFERS, FORMAT JSON) "

    @staticmethod
    def explain_mode_sql(sql):
        """Return the SQL to run for ``sql`` while explain mode is on.

        Normally the prefix above is prepended. When the statement already is
        an EXPLAIN, prepending would produce ``EXPLAIN (...) explain (...)``
        and the server rejects it, which is what happens to anyone who types
        their own EXPLAIN with F5 on. Their options are kept instead, since
        they are usually richer than the fixed prefix (``wal``, ``memory``,
        ``serialize``, ``settings``), and only what the visualizer needs is
        added: ANALYZE for the timings and FORMAT JSON for the parser.

        A statement the visualizer cannot read (the user asked for text, yaml
        or xml) is returned untouched, and the formatter falls back to showing
        the plan verbatim.
        """
        stripped = sql.lstrip()
        if not re.match(r"explain\b", stripped, re.IGNORECASE):
            return PGExecute.explain_prefix() + sql

        rest = stripped[len("explain") :].lstrip()
        if not rest.startswith("("):
            # "EXPLAIN ANALYZE select ..." or a bare "EXPLAIN select ...": the
            # legacy syntax takes no parenthesised options, so leave it alone.
            return sql

        depth, end = 0, None
        for i, ch in enumerate(rest):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    end = i
                    break
        if end is None:
            return sql  # unbalanced; let the server complain about it

        options = rest[1:end]
        fmt = re.search(r"\bformat\s+(\w+)", options, re.IGNORECASE)
        if fmt and fmt.group(1).lower() != "json":
            return sql  # text, yaml or xml: show it as the user asked
        if not fmt:
            options += ", FORMAT JSON"
        # The visualizer needs the timings and the costs to draw anything.
        if not re.search(r"\banalyze\b", options, re.IGNORECASE):
            options = "ANALYZE, " + options
        if re.search(r"\bcosts\s+off\b", options, re.IGNORECASE):
            options = re.sub(r"\bcosts\s+off\b", "COSTS ON", options, flags=re.IGNORECASE)
        elif not re.search(r"\bcosts\b", options, re.IGNORECASE):
            options = "COSTS, " + options
        return "EXPLAIN (%s) %s" % (options.strip().strip(","), rest[end + 1 :])

    def get_timezone(self) -> str:
        query = psycopg.sql.SQL("show time zone")
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            cur.execute(query)
            result = cur.fetchone()
            return _decode_if_bytes(result[0]) if result else ""

    def set_timezone(self, timezone: str):
        query = psycopg.sql.SQL("set time zone {}").format(psycopg.sql.Identifier(timezone))
        with self.conn.cursor() as cur:  # type: ignore[union-attr]
            cur.execute(query)
