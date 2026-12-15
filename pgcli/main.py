from zoneinfo import ZoneInfoNotFoundError
from configobj import ParseError
import codecs
import configparser
from configparser import ConfigParser
from pgspecial.namedqueries import NamedQueries
from .namedqueries import ExtendedNamedQueries, server_major_version
from .dsnaliases import DsnAliases
from .config import ensure_private_file, skip_initial_comment

import os
import pathlib
import re
import sys
import traceback
import logging
import threading
import shutil
import functools
import datetime as dt
import itertools
import platform
from time import time, sleep
from typing import Any, List, NamedTuple, Optional

from cli_helpers.tabular_output import TabularOutputFormatter
from cli_helpers.tabular_output.preprocessors import (
    format_numbers,
    format_timestamps,
)
from cli_helpers.utils import strip_ansi
from .explain_output_formatter import ExplainOutputFormatter
import click
import sqlparse
from sqlparse import tokens as sqlparse_tokens
import tzlocal

try:
    import setproctitle
except ImportError:
    setproctitle = None
from prompt_toolkit.completion import DynamicCompleter, ThreadedCompleter
from prompt_toolkit.enums import DEFAULT_BUFFER, EditingMode
from prompt_toolkit.shortcuts import PromptSession, CompleteStyle
from prompt_toolkit.document import Document
from prompt_toolkit.filters import HasFocus, IsDone
from prompt_toolkit.formatted_text import ANSI
from prompt_toolkit.lexers import PygmentsLexer
from prompt_toolkit.layout.processors import (
    ConditionalProcessor,
    HighlightMatchingBracketProcessor,
    TabsProcessor,
)
from prompt_toolkit.history import FileHistory
from prompt_toolkit.auto_suggest import AutoSuggestFromHistory
from prompt_toolkit.cursor_shapes import ModalCursorShapeConfig
from pygments.lexers.sql import PostgresLexer

from pgspecial.main import PGSpecial, NO_QUERY, PAGER_OFF, PAGER_LONG_OUTPUT
import pgspecial as special

from . import auth
from . import pgpass
from .pgcompleter import PGCompleter
from .pgtoolbar import create_toolbar_tokens_func
from .pgstyle import style_factory, style_factory_output
from .pgexecute import PGExecute, split_meta_command
from .redact import redact_dsn, redact_process_title, redact_sql, redact_text
from .completion_refresher import CompletionRefresher
from .config import (
    get_casing_file,
    load_config,
    config_location,
    state_location,
    migrate_state_file,
    get_config,
    get_config_filename,
)
from .key_bindings import pgcli_bindings
from .packages.formatter.sqlformatter import register_new_formatter
from .packages.prompt_utils import confirm, confirm_destructive_query
from .packages.parseutils import is_destructive
from .packages.parseutils import strip_markdown
from .packages.parseutils import parse_destructive_warning
from .__init__ import __version__

click.disable_unicode_literals_warning = True


from getpass import getuser, getpass

from psycopg import DatabaseError, OperationalError, InterfaceError, Notify
from psycopg.conninfo import make_conninfo, conninfo_to_dict
from psycopg.errors import Diagnostic


from .ssh_tunnel import SSHTunnelError, SSHTunnelManager, SSH_TUNNEL_SUPPORT


# Ref: https://stackoverflow.com/questions/30425105/filter-special-chars-such-as-color-codes-from-shell-output
COLOR_CODE_REGEX = re.compile(r"\x1b(\[.*?[@-~]|\].*?(\x07|\x1b\\))")
DEFAULT_MAX_FIELD_WIDTH = 500


# Query tuples are used for maintaining history
class MetaQuery(NamedTuple):
    query: str = ""  # The entire text of the command
    successful: bool = False  # True If all subqueries were successful
    total_time: float = 0  # Time elapsed executing the query and formatting results
    execution_time: float = 0  # Time elapsed executing the query
    meta_changed: bool = False  # True if any subquery executed create/alter/drop
    db_changed: bool = False  # True if any subquery changed the database
    path_changed: bool = False  # True if any subquery changed the search path
    mutated: bool = False  # True if any subquery executed insert/update/delete
    is_special: bool = False  # True if the query is a special command


class OutputSettings(NamedTuple):
    table_format: Optional[str] = None
    dcmlfmt: Optional[str] = None
    floatfmt: Optional[str] = None
    column_date_formats: Optional[Any] = None
    missingval: str = "<null>"
    expanded: bool = False
    max_width: Optional[int] = None
    case_function: Any = lambda x: x
    style_output: Optional[Any] = None
    max_field_width: int = DEFAULT_MAX_FIELD_WIDTH
    tuples_only: bool = False
    show_status: bool = True
    explain_summary: bool = False


class PgCliQuitError(Exception):
    pass


def notify_callback(notify: Notify):
    click.secho(
        'Notification received on channel "{}" (PID {}):\n{}'.format(notify.channel, notify.pid, notify.payload),
        fg="green",
    )


_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


def ssl_banner(in_use, sslmode):
    """The SSL line of the startup banner, e.g. ``SSL: on (sslmode=verify-ca)``."""
    state = "on" if in_use else "off"
    return f"SSL: {state} (sslmode={sslmode})" if sslmode else f"SSL: {state}"


def plaintext_warning(in_use, sslmode, host):
    """Return a warning when sslmode=prefer quietly ended up unencrypted to a
    remote server, else None.

    prefer tries SSL and falls back to plaintext without an error, and libpq
    also verifies against ~/.postgresql/root.crt whenever that file exists, so
    a root.crt without the server's CA turns every prefer connection into an
    unencrypted one. ``host`` is the host libpq was asked for: through an SSH
    tunnel pgcli passes the real server there and 127.0.0.1 in hostaddr, so a
    tunnelled connection still counts as remote. Local sockets and loopback
    connections are not worth a warning, and an explicit sslmode=disable or
    allow is the user's own choice.
    """
    if in_use or sslmode != "prefer":
        return None
    if not host or host.startswith("/") or host in _LOCAL_HOSTS:
        return None
    return (
        f"Warning: the connection to {host} is not encrypted. sslmode=prefer falls back to plaintext "
        "without an error, for example when the server's CA is missing from ~/.postgresql/root.crt. "
        "Set sslmode=require or verify-ca to make that fail instead, or sslmode=disable to silence this warning."
    )


def get_connect_timeout(explicit, dsn, kwargs, default):
    """Pick the connection timeout to apply, in seconds.

    Precedence, highest first:

    1. ``explicit``, i.e. ``--timeout`` on the command line
    2. ``connect_timeout`` in the connection string, or in ``kwargs``
    3. ``$PGCONNECT_TIMEOUT``
    4. ``default``, the ``connect_timeout`` config value

    Returns ``None`` when the user already stated a timeout by one of the
    means we must not override, in which case the caller leaves the
    connection parameters alone and libpq reads it from where it already is.

    A default matters because libpq's own is 0, which waits until the
    operating system gives up on the TCP connection, so an unreachable host
    hangs for minutes.
    """
    if explicit is not None:
        return explicit
    if "connect_timeout" in kwargs:
        return None
    if dsn and "connect_timeout" in conninfo_to_dict(dsn):
        return None
    if os.environ.get("PGCONNECT_TIMEOUT"):
        return None
    return default


class PGCli:
    default_prompt = "\\u@\\h:\\d> "
    max_len_prompt = 30
    commands: Optional[tuple] = None
    input_files: Optional[tuple] = None

    def set_default_pager(self, config):
        configured_pager = config["main"].get("pager")
        os_environ_pager = os.environ.get("PAGER")

        if configured_pager:
            self.logger.info('Default pager found in config file: "%s"', configured_pager)
            os.environ["PAGER"] = configured_pager
        elif os_environ_pager:
            self.logger.info(
                'Default pager found in PAGER environment variable: "%s"',
                os_environ_pager,
            )
            os.environ["PAGER"] = os_environ_pager
        else:
            self.logger.info("No default pager found in environment. Using os default pager")

        # Set default set of less recommended options, if they are not already set.
        # They are ignored if pager is different than less.
        if not os.environ.get("LESS"):
            os.environ["LESS"] = "-SRXF"

    def __init__(
        self,
        force_passwd_prompt=False,
        never_passwd_prompt=False,
        pgexecute=None,
        pgclirc_file=None,
        row_limit=None,
        application_name="pgcli",
        single_connection=False,
        less_chatty=None,
        prompt=None,
        prompt_dsn=None,
        auto_vertical_output=False,
        warn=None,
        ssh_tunnel_url: Optional[str] = None,
        log_file: Optional[str] = None,
        output_file: Optional[str] = None,
        force_destructive: bool = False,
        tuples_only=None,
        no_timings=False,
        no_status=False,
        on_error: Optional[str] = None,
        connect_timeout: Optional[int] = None,
    ):
        self.force_passwd_prompt = force_passwd_prompt
        self.never_passwd_prompt = never_passwd_prompt
        self.pgexecute = pgexecute
        self.dsn_alias: Optional[str] = None
        self.service_name: Optional[str] = None
        self.watch_command = None
        self.force_destructive = force_destructive
        self.pgclirc_file = pgclirc_file

        # Load config.
        c = self.config = get_config(pgclirc_file)

        # at this point, config should be written to pgclirc_file if it did not exist. Read it.
        self.config_writer = load_config(get_config_filename(pgclirc_file))

        # make sure to use self.config_writer, not self.config
        # Use ExtendedNamedQueries to support loading from namedqueries.d directory
        NamedQueries.instance = ExtendedNamedQueries.from_config(self.config_writer)

        self.logger = logging.getLogger(__name__)
        self.initialize_logging()

        self.set_default_pager(c)
        self.output_file = None
        self.pgspecial = PGSpecial()

        self.hide_named_query_text = "hide_named_query_text" in c["main"] and c["main"].as_bool("hide_named_query_text")
        self.explain_mode = False
        self.multi_line = c["main"].as_bool("multi_line")
        self.multiline_mode = c["main"].get("multi_line_mode", "psql")
        self.vi_mode = c["main"].as_bool("vi")
        self.auto_expand = auto_vertical_output or c["main"].as_bool("auto_expand")
        self.auto_retry_closed_connection = c["main"].as_bool("auto_retry_closed_connection")
        self.expanded_output = c["main"].as_bool("expand")
        self.stream_results = c["main"].as_bool("stream_results")
        # psql-style paste: echo each statement + its result inline for a
        # multi-statement input. Default from config; toggle at runtime with F6.
        self.paste_mode = c["main"].as_bool("paste_mode")
        # Append an analysis summary (slowest nodes, time by relation, estimate
        # misses) after the EXPLAIN tree.
        self.explain_summary = c["main"].as_bool("explain_summary")
        # Connection autocommit. Default True (each statement commits on its own);
        # set False for manual transactions. Toggle at runtime with \autocommit.
        self.autocommit = c["main"].as_bool("autocommit")
        self.pgspecial.timing_enabled = c["main"].as_bool("timing")
        if row_limit is not None:
            self.row_limit = row_limit
        else:
            self.row_limit = c["main"].as_int("row_limit")

        # Application name: CLI arg > config file > default "pgcli"
        if application_name != "pgcli":
            # CLI argument was explicitly provided
            self.application_name = application_name
        else:
            # Read from config, defaulting to "pgcli"
            self.application_name = c["main"].get("application_name", "pgcli")

        # if not specified, set to DEFAULT_MAX_FIELD_WIDTH
        # if specified but empty, set to None to disable truncation
        # ellipsis will take at least 3 symbols, so this can't be less than 3 if specified and > 0
        max_field_width = c["main"].get("max_field_width", DEFAULT_MAX_FIELD_WIDTH)
        if max_field_width and max_field_width.lower() != "none":
            max_field_width = max(3, abs(int(max_field_width)))
        else:
            max_field_width = None
        self.max_field_width = max_field_width

        self.min_num_menu_lines = c["main"].as_int("min_num_menu_lines")
        self.multiline_continuation_char = c["main"]["multiline_continuation_char"]

        self.table_format = c["main"]["table_format"]
        self.tuples_only = bool(tuples_only)

        # Timing and status display flags (independent of tuples_only)
        # tuples_only suppresses both, but --no-timings/--no-status can be used independently
        self.show_timings = not no_timings
        self.show_status = not no_status
        if self.tuples_only:
            self.show_timings = False
            self.show_status = False

        self.syntax_style = c["main"]["syntax_style"]
        self.cli_style = c["colors"]
        self.wider_completion_menu = c["main"].as_bool("wider_completion_menu")
        self.destructive_warning = parse_destructive_warning(warn or c["main"].as_list("destructive_warning"))
        self.destructive_warning_restarts_connection = c["main"].as_bool("destructive_warning_restarts_connection")
        self.destructive_statements_require_transaction = c["main"].as_bool("destructive_statements_require_transaction")

        self.less_chatty = bool(less_chatty) or c["main"].as_bool("less_chatty")
        self.verbose_errors = "verbose_errors" in c["main"] and c["main"].as_bool("verbose_errors")
        self.null_string = c["main"].get("null_string", "<null>")
        self.prompt_format = prompt if prompt is not None else c["main"].get("prompt", self.default_prompt)
        self.prompt_dsn_format = prompt_dsn
        # --on-error on the command line overrides the config file value.
        self.on_error = (on_error or c["main"]["on_error"]).upper()
        # Connection timeout, in seconds. --timeout wins; otherwise the value in
        # the connection string (or $PGCONNECT_TIMEOUT) is left alone, and this
        # config default only applies when nothing else specifies one. libpq's
        # own default is 0, which waits until the OS gives up on the TCP
        # connection (minutes), so we ship a saner one.
        self.connect_timeout = connect_timeout
        self.default_connect_timeout = c["main"].as_int("connect_timeout")
        # Text from a SQL_ASCII connection arrives as raw bytes: UTF-8 is tried
        # first, then this encoding (see sql_ascii_rows in pgexecute.py).
        self.sql_ascii_fallback_encoding = c["main"].get("sql_ascii_fallback_encoding", "latin-1")
        try:
            codecs.lookup(self.sql_ascii_fallback_encoding)
        except LookupError:
            click.secho(
                f'Unknown sql_ascii_fallback_encoding "{self.sql_ascii_fallback_encoding}" in the config, using latin-1.',
                err=True,
                fg="yellow",
            )
            self.sql_ascii_fallback_encoding = "latin-1"
        self.decimal_format = c["data_formats"]["decimal"]
        self.float_format = c["data_formats"]["float"]
        self.column_date_formats = c["column_date_formats"]
        auth.keyring_initialize(c["main"].as_bool("keyring"), logger=self.logger)
        self.ssh_tunnel_save_password = c["main"].as_bool("ssh_tunnel_save_password")
        self.show_bottom_toolbar = c["main"].as_bool("show_bottom_toolbar")
        self.restrict_token = None  # Token for \restrict/\unrestrict mode (CVE-2025-8714)

        self.pgspecial.pset_pager(self.config["main"].as_bool("enable_pager") and "on" or "off")

        self.style_output = style_factory_output(self.syntax_style, c["colors"])

        self.now = dt.datetime.today()

        self.completion_refresher = CompletionRefresher()

        self.query_history: List[Any] = []

        self.auto_suggest = c["main"].as_bool("auto_suggest")

        # Initialize completer
        smart_completion = c["main"].as_bool("smart_completion")
        keyword_casing = c["main"]["keyword_casing"]
        single_connection = single_connection or c["main"].as_bool("always_use_single_connection")
        self.settings = {
            "casing_file": get_casing_file(c),
            "generate_casing_file": c["main"].as_bool("generate_casing_file"),
            "generate_aliases": c["main"].as_bool("generate_aliases"),
            "asterisk_column_order": c["main"]["asterisk_column_order"],
            "qualify_columns": c["main"]["qualify_columns"],
            "case_column_headers": c["main"].as_bool("case_column_headers"),
            "search_path_filter": c["main"].as_bool("search_path_filter"),
            "single_connection": single_connection,
            "less_chatty": less_chatty,
            "keyword_casing": keyword_casing,
            "alias_map_file": c["main"]["alias_map_file"] or None,
        }

        completer = PGCompleter(smart_completion, pgspecial=self.pgspecial, settings=self.settings)
        self.completer = completer
        self._completer_lock = threading.Lock()
        self.register_special_commands()

        self.prompt_app = None

        ssh_tunnels_config = c.get("ssh tunnels") or {}
        self._tunnel_manager = SSHTunnelManager(
            ssh_tunnel_url=ssh_tunnel_url,
            ssh_tunnel_config=ssh_tunnels_config,
            dsn_ssh_tunnel_config=c.get("dsn ssh tunnels"),
            logger=self.logger,
            allow_agent=str(ssh_tunnels_config.get("allow_agent", "True")).lower() == "true",
            host_key_policy=str(ssh_tunnels_config.get("host_key_policy", "auto-add")).lower(),
            secret_provider=self._ssh_tunnel_secret_provider,
            secret_saver=self._ssh_tunnel_secret_saver,
        )
        self.ssh_tunnel: Optional[Any] = None
        # The server the connection was asked for (before a tunnel turns it
        # into 127.0.0.1:<local port>), and the DSN alias that named it: \c
        # back to that server gets the alias's tunnel again, and the reconnect
        # never borrows the alias's bastion for another server.
        self._target: Optional[tuple] = None
        self._alias_name: Optional[str] = None
        self._alias_target: Optional[tuple] = None

        if log_file:
            # Every statement and every result lands here: owner-only, like
            # the history and the debug log.
            ensure_private_file(log_file)
            with open(log_file, "a+"):
                pass  # ensure writeable
        self.log_file = log_file

        # Set initial output file if specified via command line
        if output_file:
            output_file = os.path.abspath(os.path.expanduser(output_file))
            try:
                with open(output_file, "w"):
                    pass  # ensure writeable
            except OSError as e:
                click.secho(f"Cannot write to output file: {e}", err=True, fg="red")
                sys.exit(1)
        self.output_file = output_file

        # formatter setup
        self.formatter = TabularOutputFormatter(format_name=c["main"]["table_format"])
        register_new_formatter(self.formatter)

    def quit(self):
        raise PgCliQuitError

    def toggle_named_query_quiet(self):
        """Toggle hiding of named query text"""
        self.hide_named_query_text = not self.hide_named_query_text
        status = "ON" if self.hide_named_query_text else "OFF"
        message = f"Named query quiet mode: {status}"
        return [(None, None, None, message)]

    def toggle_autocommit(self, pattern, **_):
        r"""Toggle or set connection autocommit mode: \autocommit [on|off].

        With autocommit off, statements run inside a transaction until you issue
        an explicit COMMIT/ROLLBACK.
        """
        arg = (pattern or "").strip().lower()
        if arg in ("on", "true", "1"):
            target = True
        elif arg in ("off", "false", "0"):
            target = False
        elif arg == "":
            target = not self.pgexecute.auto_commit
        else:
            return [(None, None, None, "Usage: \\autocommit [on|off]")]

        if target == self.pgexecute.auto_commit:
            return [(None, None, None, "Autocommit already %s" % ("ON" if target else "OFF"))]

        # psycopg refuses to change autocommit inside an open transaction.
        if self.pgexecute.valid_transaction() or self.pgexecute.failed_transaction():
            return [(None, None, None, "Commit or rollback the current transaction before changing autocommit.")]

        try:
            self.pgexecute.conn.autocommit = target
        except Exception as e:
            return [(None, None, None, "Could not change autocommit: %s" % e)]
        self.pgexecute.auto_commit = target
        self.autocommit = target
        return [(None, None, None, "Autocommit %s" % ("ON" if target else "OFF"))]

    def show_query_history(self, pattern, **_):
        r"""Show the SQL statements run this session and how long each took: \hist [N].

        With an integer argument, show only the last N statements. Special
        commands (\d, \hist itself, etc.) are omitted.
        """
        limit = None
        arg = (pattern or "").strip()
        if arg:
            try:
                limit = int(arg)
            except ValueError:
                return [(None, None, None, "Usage: \\hist [N]")]
            if limit <= 0:
                return [(None, None, None, "Usage: \\hist [N]  (N must be a positive integer)")]

        entries = [q for q in self.query_history if q.query and q.query.strip() and not q.is_special]
        if not entries:
            return [(None, None, None, "No queries in this session yet.")]
        if limit is not None:
            entries = entries[-limit:]

        rows = []
        for idx, q in enumerate(entries, start=1):
            oneline = " ".join(q.query.split())
            if len(oneline) > 60:
                oneline = oneline[:57] + "..."
            rows.append((
                idx,
                "%0.3f" % q.total_time,
                "OK" if q.successful else "ERR",
                oneline,
            ))
        headers = ["#", "time(s)", "ok", "query"]
        status = "%d quer%s" % (len(rows), "y" if len(rows) == 1 else "ies")
        return [(None, rows, headers, status)]

    def _is_named_query_execution(self, text):
        """Check if the command is a named query execution (\n <name>)."""
        text = text.strip()
        return text.startswith("\\n ") and not text.startswith("\\ns ") and not text.startswith("\\nd ")

    def register_special_commands(self):
        self.pgspecial.register(
            self.toggle_named_query_quiet,
            "\\nq",
            "\\nq",
            "Toggle named query quiet mode (hide query text)",
            arg_type=NO_QUERY,
            case_sensitive=True,
        )

        self.pgspecial.register(
            self.toggle_autocommit,
            "\\autocommit",
            "\\autocommit [on|off]",
            "Toggle connection autocommit mode.",
        )

        self.pgspecial.register(
            self.show_query_history,
            "\\hist",
            "\\hist [N]",
            "Show SQL run this session with elapsed time (last N if given).",
            aliases=("\\history",),
        )

        self.pgspecial.register(
            self.change_db,
            "\\c",
            "\\c[onnect] database_name",
            "Change to a new database.",
            aliases=("use", "\\connect", "USE"),
        )

        def refresh_callback():
            return self.refresh_completions(persist_priorities="all")

        self.pgspecial.register(
            self.quit,
            "\\q",
            "\\q",
            "Quit pgcli.",
            arg_type=NO_QUERY,
            case_sensitive=True,
            aliases=(":q",),
        )
        self.pgspecial.register(
            self.quit,
            "quit",
            "quit",
            "Quit pgcli.",
            arg_type=NO_QUERY,
            case_sensitive=False,
            aliases=("exit",),
        )
        self.pgspecial.register(
            refresh_callback,
            "\\#",
            "\\#",
            "Refresh auto-completions.",
            arg_type=NO_QUERY,
        )
        self.pgspecial.register(
            refresh_callback,
            "\\refresh",
            "\\refresh",
            "Refresh auto-completions.",
            arg_type=NO_QUERY,
        )
        self.pgspecial.register(self.execute_from_file, "\\i", "\\i filename", "Execute commands from file.")
        self.pgspecial.register(
            self.change_directory,
            "\\cd",
            "\\cd [directory]",
            "Change the current working directory.",
        )
        self.pgspecial.register(
            self.list_directory,
            "\\ls",
            "\\ls [path]",
            "List files in a directory.",
        )
        self.pgspecial.register(
            self.write_to_file,
            "\\o",
            "\\o [filename]",
            "Send all query results to file.",
        )
        self.pgspecial.register(
            self.write_to_logfile,
            "\\log-file",
            "\\log-file [filename]",
            "Log all query results to a logfile, in addition to the normal output destination.",
        )
        self.pgspecial.register(self.info_connection, "\\conninfo", "\\conninfo", "Get connection details")
        self.pgspecial.register(
            self.change_table_format,
            "\\T",
            "\\T [format]",
            "Change the table format used to output results",
        )

        self.pgspecial.register(
            self.echo,
            "\\echo",
            "\\echo [string]",
            "Echo a string to stdout",
        )

        self.pgspecial.register(
            self.echo,
            "\\qecho",
            "\\qecho [string]",
            "Echo a string to the query output channel.",
        )

        self.pgspecial.register(
            self.toggle_verbose_errors,
            "\\v",
            "\\v [on|off]",
            "Toggle verbose errors.",
        )

        self.pgspecial.register(
            self.reload_named_queries,
            "\\nr",
            "\\nr",
            "Reload named queries from config and namedqueries.d.",
            arg_type=NO_QUERY,
        )

        self.pgspecial.register(
            self.edit_named_query,
            "\\ne",
            "\\ne name",
            "Edit a named query in the external editor.",
        )

        self.pgspecial.register(
            self.enter_restrict_mode,
            "\\restrict",
            "\\restrict token",
            "Enter restricted mode (pg_dump CVE-2025-8714 mitigation).",
        )

        self.pgspecial.register(
            self.exit_restrict_mode,
            "\\unrestrict",
            "\\unrestrict token",
            "Exit restricted mode (pg_dump CVE-2025-8714 mitigation).",
        )

    def toggle_verbose_errors(self, pattern, **_):
        flag = pattern.strip()

        if flag == "on":
            self.verbose_errors = True
        elif flag == "off":
            self.verbose_errors = False
        else:
            self.verbose_errors = not self.verbose_errors

        message = "Verbose errors %s." % ("on" if self.verbose_errors else "off")
        return [(None, None, None, message)]

    def echo(self, pattern, **_):
        return [(None, None, None, pattern)]

    def edit_named_query(self, pattern, **_):
        r"""Edit (or create) a named query in the external editor (\ne name).

        Loads the named query's SQL into $EDITOR; on save, persists it back to
        the main config's [named queries] section (like \ns). If the name does
        not exist, the editor opens empty and saving creates it.
        """
        name = pattern.strip()
        if not name:
            return [(None, None, None, "Usage: \\ne <name>")]

        existing = NamedQueries.instance.get(name)
        source = None
        if hasattr(NamedQueries.instance, "get_source"):
            source = NamedQueries.instance.get_source(name)

        sql, message = special.open_external_editor(sql=existing or "", editor=self._external_editor())
        if message:
            return [(None, None, None, message)]

        sql = (sql or "").strip()
        if not sql:
            return [(None, None, None, f"{name}: empty query, not saved.")]
        if existing is not None and sql == existing.strip():
            return [(None, None, None, f"{name}: no changes.")]

        NamedQueries.instance.save(name, sql)

        if existing is None:
            status = f"{name}: Created"
        elif source == "include":
            status = f"{name}: Saved to main config (overrides the namedqueries.d copy)"
        else:
            status = f"{name}: Saved"
        return [(None, None, None, status)]

    def reload_named_queries(self, pattern, **_):
        """Reload named queries from config and namedqueries.d directory."""
        # Re-read config file to catch any changes
        self.config_writer = load_config(get_config_filename(self.pgclirc_file))

        # Re-create NamedQueries instance and re-apply the server-version filter
        NamedQueries.instance = ExtendedNamedQueries.from_config(self.config_writer)
        self._filter_named_queries_for_server()

        # Count loaded queries
        count = len(NamedQueries.instance.list())
        return [(None, None, None, f"Reloaded {count} named queries.")]

    def enter_restrict_mode(self, pattern, **_):
        """Enter restricted mode (CVE-2025-8714 mitigation).

        This command is emitted by pg_dump to prevent injection of malicious
        meta-commands in dump files. The token must match the corresponding
        \\unrestrict command.

        Note: pgcli currently only recognizes these commands to allow
        restoring dumps from PostgreSQL 17.6+/16.10+/15.14+ etc.
        Full restriction of meta-commands is not yet implemented.
        """
        token = pattern.strip()
        if not token:
            return [(None, None, None, "\\restrict requires a token argument")]
        if self.restrict_token is not None:
            return [(None, None, None, "Already in restricted mode")]
        self.restrict_token = token
        return [(None, None, None, None)]  # Silent success

    def exit_restrict_mode(self, pattern, **_):
        """Exit restricted mode (CVE-2025-8714 mitigation).

        The token must match the one provided to \\restrict.
        """
        token = pattern.strip()
        if not token:
            return [(None, None, None, "\\unrestrict requires a token argument")]
        if self.restrict_token is None:
            return [(None, None, None, "Not in restricted mode")]
        if self.restrict_token != token:
            return [(None, None, None, "Token mismatch for \\unrestrict")]
        self.restrict_token = None
        return [(None, None, None, None)]  # Silent success

    def change_table_format(self, pattern, **_):
        try:
            if pattern not in TabularOutputFormatter().supported_formats:
                raise ValueError()
            self.table_format = pattern
            yield (None, None, None, f"Changed table format to {pattern}")
        except ValueError:
            msg = f"Table format {pattern} not recognized. Allowed formats:"
            for table_type in TabularOutputFormatter().supported_formats:
                msg += f"\n\t{table_type}"
            msg += "\nCurrently set to: %s" % self.table_format
            yield (None, None, None, msg)

    def info_connection(self, **_):
        if self.pgexecute.host.startswith("/"):
            host = 'socket "%s"' % self.pgexecute.host
        else:
            host = 'host "%s"' % self.pgexecute.host

        yield (
            None,
            None,
            None,
            'You are connected to database "%s" as user '
            '"%s" on %s at port "%s".' % (self.pgexecute.dbname, self.pgexecute.user, host, self.pgexecute.port),
        )

    def _change_db_target(self, host, port):
        """The (host, port) \\c switches to, or None when it is the current server."""
        current = getattr(self, "_target", None) or (self.pgexecute.host, int(self.pgexecute.port or 5432))
        try:
            target = (host or current[0], int(port) if port else current[1])
        except ValueError:
            raise ValueError(f"invalid port number: {port!r}") from None
        return None if target == current else target

    def _connect_elsewhere(self, database, user, host, port):
        """\\c to another server, through its own SSH tunnel if one is configured.

        The current connection's endpoint (a tunnel's hostaddr and local port,
        its password) must not carry over: kept, it dialed 127.0.0.1:<port>, a
        local server if one listened there, while the prompt named the new host.
        The previous tunnel survives a failed attempt and is closed after a
        successful one.
        """
        manager = self._tunnel_manager
        previous = manager.tunnel
        # Only the server the alias named gets the alias's tunnel; any other
        # server is looked up by host, and the prompt and the destructive
        # warning stop naming an alias that is not where we are.
        alias = self._alias_name if (host, port) == self._alias_target else None
        tunnel_host, tunnel_port = manager.start_tunnel(host=host, port=port, dsn_alias=alias)
        opened = manager.tunnel if manager.tunnel is not previous else None
        params = {"host": host, "port": tunnel_port}
        password = None
        if (tunnel_host, tunnel_port) != (host, port):
            params["hostaddr"] = "127.0.0.1"
            # libpq would look .pgpass up for the tunnel's local port.
            password = pgpass.lookup_password(host, port, database or self.pgexecute.dbname, user or self.pgexecute.user)
        extra = {k: v for k, v in (self.pgexecute.extra_args or {}).items() if k != "hostaddr"}
        try:
            self.pgexecute.connect(database=database, user=user, password=password, reset_endpoint=True, **params, **extra)
        except Exception:
            if opened is not None:
                opened.stop()
                manager.tunnel = previous
            raise
        if previous is not None and previous is not opened:
            previous.stop()
        manager.tunnel = opened
        self.ssh_tunnel = opened
        self._target = (host, port)
        self.dsn_alias = alias

    def change_db(self, pattern, **_):
        if pattern:
            # Get all the parameters in pattern, handling double quotes if any.
            infos = re.findall(r'"[^"]*"|[^"\'\s]+', pattern)
            # Now removing quotes.
            infos = [s.strip('"') for s in infos]

            infos.extend([None] * (4 - len(infos)))
            db, user, host, port = infos
            try:
                target = self._change_db_target(host, port)
                if target is None:
                    # Same server: keep its endpoint (an SSH tunnel's included).
                    self.pgexecute.connect(database=db, user=user, **self.pgexecute.extra_args)
                else:
                    self._connect_elsewhere(db, user, *target)
            except (OperationalError, ValueError, SSHTunnelError) as e:
                click.secho(str(e), err=True, fg="red")
                click.echo("Previous connection kept")
        else:
            self.pgexecute.connect()

        yield (
            None,
            None,
            None,
            'You are now connected to database "%s" as user "%s"' % (self.pgexecute.dbname, self.pgexecute.user),
        )

    @staticmethod
    def _sanitize_path(path_str):
        """Sanitize a user-provided file path.

        Resolves symlinks and blocks access to system-sensitive paths
        (/dev/, /proc/, /sys/) and non-regular files (pipes, sockets, etc.).

        Returns (resolved_path, error_message). error_message is None if OK.
        """
        resolved = os.path.realpath(os.path.expanduser(path_str))
        blocked = ("/dev/", "/proc/", "/sys/")
        if any(resolved.startswith(p) or resolved == p.rstrip("/") for p in blocked):
            return None, f"Access denied: path resolves to restricted location ({resolved})"
        if os.path.exists(resolved) and not os.path.isfile(resolved):
            return None, f"Not a regular file: {resolved}"
        return resolved, None

    def execute_from_file(self, pattern, **_):
        if not pattern:
            message = "\\i: missing required argument"
            return [(None, None, None, message, "", False, True)]
        try:
            filepath, err = self._sanitize_path(pattern)
        except OSError as e:
            return [(None, None, None, str(e), "", False, True)]
        if err:
            return [(None, None, None, err, "", False, True)]
        try:
            with open(filepath, encoding="utf-8") as f:
                query = f.read()
        except OSError as e:
            return [(None, None, None, str(e), "", False, True)]

        if self.destructive_warning:
            if (
                self.destructive_statements_require_transaction
                and not self.pgexecute.valid_transaction()
                and is_destructive(query, self.destructive_warning)
            ):
                message = "Destructive statements must be run within a transaction. Command execution stopped."
                return [(None, None, None, message)]
            destroy = confirm_destructive_query(query, self.destructive_warning, self.dsn_alias, self.force_destructive)
            if destroy is False:
                message = "Wise choice. Command execution stopped."
                return [(None, None, None, message)]

        on_error_resume = self.on_error == "RESUME"
        return self.pgexecute.run(
            query,
            self.pgspecial,
            on_error_resume=on_error_resume,
            explain_mode=self.explain_mode,
            restrict_token=lambda: self.restrict_token,
            notice_callback=lambda msg: click.echo(msg),
        )

    def change_directory(self, pattern, **_):
        try:
            directory = pathlib.Path(pattern or "~").expanduser()
            os.chdir(directory)
        except (OSError, RuntimeError) as e:
            return [(None, None, None, str(e), "", False, True)]

        return [(None, None, None, str(pathlib.Path.cwd()), "", True, True)]

    def list_directory(self, pattern, **_):
        try:
            path = pathlib.Path(pattern or ".").expanduser()
            path.stat()
            entries = list(path.iterdir()) if path.is_dir() else [path]
            entries_with_types = [(entry, entry.is_dir()) for entry in entries]
            entries_with_types.sort(key=lambda item: (not item[1], item[0].name.casefold(), item[0].name))
            output = "\n".join(entry.name + (os.sep if is_directory else "") for entry, is_directory in entries_with_types)
        except (OSError, RuntimeError) as e:
            return [(None, None, None, str(e), "", False, True)]

        return [(None, None, None, output, "", True, True)]

    def write_to_logfile(self, pattern, **_):
        if not pattern:
            self.log_file = None
            message = "Logfile capture disabled"
            return [(None, None, None, message, "", True, True)]

        log_file, err = self._sanitize_path(pattern)
        if err:
            self.log_file = None
            return [(None, None, None, err + "\nLogfile capture disabled", "", False, True)]

        try:
            ensure_private_file(log_file)
            with open(log_file, "a+"):
                pass  # ensure writeable
        except OSError as e:
            self.log_file = None
            message = str(e) + "\nLogfile capture disabled"
            return [(None, None, None, message, "", False, True)]

        self.log_file = str(log_file)
        message = 'Writing to file "%s"' % self.log_file
        return [(None, None, None, message, "", True, True)]

    def write_to_file(self, pattern, **_):
        if not pattern:
            self.output_file = None
            message = "File output disabled"
            return [(None, None, None, message, "", True, True)]
        filename, err = self._sanitize_path(pattern)
        if err:
            self.output_file = None
            return [(None, None, None, err + "\nFile output disabled", "", False, True)]
        if not os.path.isfile(filename):
            try:
                open(filename, "w").close()
            except OSError as e:
                self.output_file = None
                message = str(e) + "\nFile output disabled"
                return [(None, None, None, message, "", False, True)]
        self.output_file = filename
        message = 'Writing to file "%s"' % self.output_file
        return [(None, None, None, message, "", True, True)]

    def initialize_logging(self):
        configured = self.config["main"]["log_file"]
        # The file name the user chose, if any. "default" and a directory
        # keep pgcli.log, and the rotation modes name the file themselves.
        custom_name = None
        if configured == "default":
            # Logs are state, not config: use $XDG_STATE_HOME (~/.local/state),
            # migrating an existing ~/.config/pgcli/log on first run (issue #1497).
            log_file = migrate_state_file("log")
        else:
            log_file = os.path.expanduser(configured)
            if not os.path.isdir(log_file):
                custom_name = os.path.basename(log_file)

        # Get log rotation mode and destination
        log_rotation_mode = self.config["main"].get("log_rotation_mode", "none")
        log_destination = self.config["main"].get("log_destination", "default")
        # PostgreSQL-style log_truncate_on_rotation (default off): when a
        # rotation slot's filename comes around again (same weekday next week /
        # same day-of-month next month), truncate the stale file instead of
        # appending forever. Accepts on/off/true/false like postgresql.conf.
        truncate_raw = self.config["main"].get("log_truncate_on_rotation", False)
        if isinstance(truncate_raw, str):
            log_truncate_on_rotation = truncate_raw.strip().lower() in ("1", "true", "yes", "on")
        else:
            log_truncate_on_rotation = bool(truncate_raw)

        # Handle log_destination
        if log_destination == "default":
            # Same directory as log_file, or log_file itself when it is one.
            log_dir = log_file if os.path.isdir(log_file) else (os.path.dirname(log_file) or state_location())
        else:
            log_dir = os.path.expanduser(log_destination)

        os.makedirs(os.path.expanduser(log_dir), exist_ok=True)

        # Determine log filename based on rotation mode
        if log_rotation_mode == "day-of-week":
            # Rotate by day name (Mon, Tue, Wed, Thu, Fri, Sat, Sun)
            # Use %a format which gives abbreviated weekday name from system locale
            day_name = dt.datetime.now().strftime("%a")
            log_filename = f"pgcli-{day_name}.log"
        elif log_rotation_mode == "day-of-month":
            # Rotate by day number (01-31)
            day_num = dt.datetime.now().strftime("%d")
            log_filename = f"pgcli-{day_num}.log"
        elif log_rotation_mode == "date":
            # Rotate by date (YYYYMMDD), never overwrites
            date_str = dt.datetime.now().strftime("%Y%m%d")
            log_filename = f"pgcli-{date_str}.log"
        else:  # "none" or any other value - backwards compatible
            # The configured name, if the user gave one: it used to be ignored
            # and ~/x/mylog.txt ended up as ~/x/pgcli.log.
            log_filename = custom_name or "pgcli.log"

        log_file_path = os.path.join(log_dir, log_filename)

        log_level = self.config["main"]["log_level"]

        # Disable logging if value is NONE by switching to a no-op handler.
        # Set log level to a high value so it doesn't even waste cycles getting called.
        handler: logging.Handler
        if log_level.upper() == "NONE":
            handler = logging.NullHandler()
        else:
            expanded_log_path = os.path.expanduser(log_file_path)
            # Truncate a STALE rotation file (last written on a previous day),
            # so pgcli-Wed.log starts fresh next Wednesday instead of piling up
            # week after week. Same-day reopens keep appending, and only the
            # recycling modes are affected: "date" filenames are unique and
            # "none" is the legacy single file.
            file_mode = "a"
            if log_truncate_on_rotation and log_rotation_mode in ("day-of-week", "day-of-month") and os.path.exists(expanded_log_path):
                mtime_date = dt.date.fromtimestamp(os.path.getmtime(expanded_log_path))
                if mtime_date != dt.date.today():
                    file_mode = "w"
            # Before the handler creates it with the umask default.
            ensure_private_file(expanded_log_path)
            handler = logging.FileHandler(expanded_log_path, mode=file_mode, encoding="utf-8")

        level_map = {
            "CRITICAL": logging.CRITICAL,
            "ERROR": logging.ERROR,
            "WARNING": logging.WARNING,
            "INFO": logging.INFO,
            "DEBUG": logging.DEBUG,
            "NONE": logging.CRITICAL,
        }

        log_level = level_map[log_level.upper()]

        formatter = logging.Formatter("%(asctime)s (%(process)d/%(threadName)s) %(name)s %(levelname)s - %(message)s")

        handler.setFormatter(formatter)

        root_logger = logging.getLogger("pgcli")
        pgspecial_logger = logging.getLogger("pgspecial")
        # One handler per process, not one per PGCli(): the handler a previous
        # call installed is replaced, or every record is written once per
        # handler and their file descriptors pile up (the test suite builds
        # hundreds of PGCli objects and died under a 300-descriptor limit).
        handler.set_name("pgcli")
        for logger in (root_logger, pgspecial_logger):
            for stale in [h for h in logger.handlers if h.get_name() == "pgcli"]:
                logger.removeHandler(stale)
                stale.close()
        root_logger.addHandler(handler)
        root_logger.setLevel(log_level)

        root_logger.debug("Initializing pgcli logging.")
        root_logger.debug("Log file %r.", log_file_path)
        root_logger.debug("Log rotation mode: %r.", log_rotation_mode)

        pgspecial_logger.addHandler(handler)
        pgspecial_logger.setLevel(log_level)

    @staticmethod
    def _ssh_tunnel_keyring_key(context, kind):
        """Build the keyring entry name for an SSH tunnel secret.

        Passphrases are keyed by the (first) identity file path, since a
        passphrase belongs to the key and is reusable across tunnels. SSH
        passwords are keyed by user@host:port.
        """
        if kind == "passphrase":
            key_filenames = context.get("key_filenames") or []
            target = key_filenames[0] if key_filenames else "unknown"
            return f"ssh-tunnel-passphrase:{target}"
        return "ssh-tunnel-password:{username}@{hostname}:{port}".format(**context)

    def _ssh_tunnel_secret_provider(self, context):
        """Provide an SSH key passphrase / password when agent auth fails.

        Looks the secret up in the keyring first; if missing, prompts the user
        once. Returns (kind, secret, should_save) or None to abort.
        """
        kind = "passphrase" if context.get("key_filenames") else "password"
        kr_key = self._ssh_tunnel_keyring_key(context, kind)

        if auth.keyring:
            stored = auth.keyring_get_password(kr_key)
            if stored:
                self.logger.debug("Using stored SSH %s from keyring", kind)
                return (kind, stored, False)

        if kind == "passphrase":
            prompt_msg = "Passphrase for SSH key %s: " % context["key_filenames"][0]
        else:
            prompt_msg = "SSH password for {username}@{hostname}: ".format(**context)

        try:
            secret = getpass(prompt_msg)
        except (EOFError, KeyboardInterrupt):
            return None
        if not secret:
            return None

        if not auth.keyring:
            should_save = False
        elif self.ssh_tunnel_save_password:
            should_save = True
        else:
            should_save = confirm("Save this SSH secret in the keyring for next time?")
        return (kind, secret, should_save)

    def _ssh_tunnel_secret_saver(self, context, kind, secret):
        """Persist an SSH tunnel secret in the keyring after a successful auth."""
        if not auth.keyring:
            return
        kr_key = self._ssh_tunnel_keyring_key(context, kind)
        auth.keyring_set_password(kr_key, secret)
        self.logger.debug("Saved SSH %s to keyring", kind)

    def connect_dsn(self, dsn, **kwargs):
        self.connect(dsn=dsn, **kwargs)

    def connect_service(self, service, user):
        service_config, file = parse_service_info(service)
        if service_config is None:
            click.secho(f"service '{service}' was not found in {file}", err=True, fg="red")
            sys.exit(1)
        params = dict(service_config)
        database = params.pop("dbname", None)
        host = params.pop("host", None)
        service_user = params.pop("user", None)
        port = params.pop("port", None)
        passwd = params.pop("password", None)
        # Everything else in the section is a libpq keyword too (sslmode,
        # sslrootcert, sslcert, sslkey, application_name, options,
        # connect_timeout, ...) and `psql service=...` honors all of it. Only
        # the five above used to be passed on, so a service asking for
        # sslmode=require connected without SSL (upstream issue #1474).
        self.connect(
            database=database,
            host=host,
            user=user or service_user,
            port=port,
            passwd=passwd,
            **params,
        )
        self.service_name = service or os.getenv("PGSERVICE")

    def connect_uri(self, uri, user="", host="", port="", dbname=""):
        # Detect JDBC URIs and give a friendly error
        if uri.startswith("jdbc:"):
            raise click.ClickException(f"JDBC connection strings are not supported.\nRemove the 'jdbc:' prefix and use: {uri[5:]}")

        try:
            kwargs = conninfo_to_dict(uri)
        except Exception as e:
            raise click.ClickException(f"Invalid connection URI: {e}")

        remap = {"dbname": "database", "password": "passwd"}
        kwargs = {remap.get(k, k): v for k, v in kwargs.items()}

        # CLI flags override URI/DSN values, matching psql precedence (an
        # explicit -d/-U/-h/-p wins over the connection string). We must bake
        # the overrides back into the DSN string itself, because downstream the
        # DSN is treated as authoritative (PGExecute) and is re-parsed to derive
        # the SSH-tunnel target and .pgpass host/port -- so passing them only as
        # separate kwargs is not enough (they get dropped / overwritten by the
        # DSN's own values). We still pass them as kwargs too, to keep
        # .pgpass/keyring lookups aligned with the effective connection target.
        overrides = {}
        if user:
            kwargs["user"] = user
            overrides["user"] = user
        if host:
            kwargs["host"] = host
            overrides["host"] = host
        if port:
            kwargs["port"] = port
            overrides["port"] = port
        if dbname:
            kwargs["database"] = dbname
            overrides["dbname"] = dbname
        if overrides:
            try:
                uri = make_conninfo(uri, **overrides)
            except Exception as e:
                raise click.ClickException(f"Invalid connection URI: {e}")

        # Pass the (override-merged) URI as dsn parameter for .pgpass support with SSH tunnels
        self.connect(dsn=uri, **kwargs)

    def connect(self, database="", host="", user="", port="", passwd="", dsn="", **kwargs):
        # Connect to the database.

        if not user:
            user = getuser()

        if not database:
            database = user

        kwargs.setdefault("application_name", self.application_name)

        timeout = get_connect_timeout(self.connect_timeout, dsn, kwargs, self.default_connect_timeout)
        if timeout is not None:
            # Passed as a separate parameter rather than merged into the dsn, so
            # the user's connection string reaches PGExecute exactly as given.
            kwargs["connect_timeout"] = str(timeout)

        # If password prompt is not forced but no password is provided, try
        # getting it from environment variable.
        if not self.force_passwd_prompt and not passwd:
            if dsn:
                # Check if DSN contains a password - if so, don't use PGPASSWORD
                parsed_dsn = conninfo_to_dict(dsn)
                if "password" not in parsed_dsn:
                    passwd = os.environ.get("PGPASSWORD", "")
            else:
                passwd = os.environ.get("PGPASSWORD", "")

        # Prompt for a password immediately if requested via the -W flag. This
        # avoids wasting time trying to connect to the database and catching a
        # no-password exception.
        # If we successfully parsed a password from a URI, there's no need to
        # prompt for it, even with the -W flag
        if self.force_passwd_prompt and not passwd:
            passwd = click.prompt("Password for %s" % user, hide_input=True, show_default=False, type=str)

        key = f"{user}@{host}@{port}"

        if not passwd and auth.keyring:
            passwd = auth.keyring_get_password(key)

        def should_ask_for_password(exc):
            # Prompt for a password after 1st attempt to connect
            # fails. Don't prompt if the -w flag is supplied
            if self.never_passwd_prompt:
                return False
            error_msg = exc.args[0]
            if "no password supplied" in error_msg:
                return True
            if "password authentication failed" in error_msg:
                return True
            return False

        if dsn:
            parsed_dsn = conninfo_to_dict(dsn)
            if "host" in parsed_dsn:
                host = parsed_dsn["host"]
            if "port" in parsed_dsn:
                port = parsed_dsn["port"]

        # The server actually asked for, before a tunnel turns it into
        # 127.0.0.1:<local port>: \c and reconnects compare against it.
        try:
            self._target = (host or "localhost", int(port or 5432))
        except (TypeError, ValueError):
            # libpq would say the same a moment later; without this it was a
            # Python traceback out of int().
            click.secho(f'invalid port number: "{port}"', err=True, fg="red")
            sys.exit(1)
        self._alias_name = self.dsn_alias
        self._alias_target = self._target if self.dsn_alias else None
        try:
            tunnel_host, tunnel_port = self._tunnel_manager.start_tunnel(
                host=self._target[0],
                port=self._target[1],
                dsn_alias=self.dsn_alias,
            )
        except SSHTunnelError as e:
            # At startup there is nothing to fall back to. \c and the
            # reconnect catch this themselves and keep the session.
            click.secho(str(e), err=True, fg="red")
            sys.exit(1)

        if tunnel_host != (host or "localhost") or tunnel_port != int(port or 5432):
            self.ssh_tunnel = self._tunnel_manager.tunnel
            # Preserve original host for .pgpass lookup and SSL certificate verification
            # Use hostaddr to specify the actual connection endpoint (SSH tunnel)
            hostaddr = "127.0.0.1"

            # Resolve the password from .pgpass ourselves, using the ORIGINAL
            # host:port, BEFORE rewriting `port` to the tunnel's random local
            # port below. Otherwise libpq runs its own .pgpass lookup against
            # that random port and misses entries with an explicit port (only
            # `*` port entries would match). Workaround pending a base fix in
            # libpq (raised on the pgsql-hackers list); revert once that lands.
            if not passwd:
                pgpass_pw = pgpass.lookup_password(host or "localhost", port or 5432, database, user)
                if pgpass_pw:
                    passwd = pgpass_pw

            port = tunnel_port
            self.logger.debug("SSH tunnel ready, local port: %d, hostaddr: %s", port, hostaddr)

            if dsn:
                dsn = make_conninfo(dsn, host=host, hostaddr=hostaddr, port=port)
            else:
                kwargs["hostaddr"] = hostaddr

        # Attempt to connect to the database.
        # Note that passwd may be empty on the first attempt. If connection
        # fails because of a missing or incorrect password, but we're allowed to
        # prompt for a password (no -w flag), prompt for a passwd and try again.
        try:
            try:
                pgexecute = PGExecute(
                    database,
                    user,
                    passwd,
                    host,
                    port,
                    dsn,
                    notify_callback,
                    sql_ascii_fallback_encoding=self.sql_ascii_fallback_encoding,
                    **kwargs,
                )
            except (OperationalError, InterfaceError) as e:
                if should_ask_for_password(e):
                    passwd = click.prompt(
                        "Password for %s" % user,
                        hide_input=True,
                        show_default=False,
                        type=str,
                    )
                    pgexecute = PGExecute(
                        database,
                        user,
                        passwd,
                        host,
                        port,
                        dsn,
                        notify_callback,
                        **kwargs,
                    )
                else:
                    raise e
            if passwd and auth.keyring:
                auth.keyring_set_password(key, passwd)

        except Exception as e:  # Connecting to a database could fail.
            self.logger.debug("Database connection failed: %r.", e)
            self.logger.error("traceback: %r", redact_text(traceback.format_exc()))
            click.secho(str(e), err=True, fg="red")
            sys.exit(1)

        self.pgexecute = pgexecute
        self.service_name = None
        try:
            in_use, sslmode = pgexecute.ssl_state()
            warning = plaintext_warning(in_use, sslmode, pgexecute.conn.info.host if pgexecute.conn else None)
        except Exception as e:
            # A diagnostic must never cost the user a working connection.
            self.logger.debug("Could not read the SSL state: %r", e)
            warning = None
        if warning:
            click.secho(warning, err=True, fg="yellow")
        # Apply the configured autocommit mode (safe here: no open transaction
        # right after connect). Preserved across reconnects via pgexecute.auto_commit.
        if not self.autocommit:
            pgexecute.auto_commit = False
            if pgexecute.conn is not None:
                pgexecute.conn.autocommit = False

        self._filter_named_queries_for_server()

    def _filter_named_queries_for_server(self):
        """Offer only the namedqueries.d variants the connected server supports
        (psql .psqlrc-NN style; see ExtendedNamedQueries)."""
        try:
            if hasattr(NamedQueries.instance, "set_server_version") and self.pgexecute is not None and self.pgexecute.conn is not None:
                NamedQueries.instance.set_server_version(server_major_version(self.pgexecute.conn.info.server_version))
        except Exception as e:
            self.logger.warning("Could not filter named queries by server version: %s", e)

    @staticmethod
    def _external_editor():
        """Editor to use for \\e / \\ev / \\ef / \\ne.

        Honors ``$PSQL_EDITOR`` first (like psql); returns None otherwise so
        pgspecial/click falls back to ``$EDITOR`` / ``$VISUAL``.
        """
        return os.environ.get("PSQL_EDITOR") or None

    def handle_editor_command(self, text):
        r"""
        Editor command is any query that is prefixed or suffixed
        by a '\e'. The reason for a while loop is because a user
        might edit a query multiple times.
        For eg:
        "select * from \e"<enter> to edit it in vim, then come
        back to the prompt with the edited query "select * from
        blah where q = 'abc'\e" to edit it again.
        :param text: Document
        :return: Document
        """
        editor_command = special.editor_command(text)
        while editor_command:
            if editor_command == "\\e":
                filename = special.get_filename(text)
                query = special.get_editor_query(text) or self.get_last_query()
            else:  # \ev or \ef
                filename = None
                if editor_command == "\\ev":
                    query = self.pgexecute.view_definition(text.split()[1])
                elif editor_command == "\\ef":
                    spec = text.strip().split(maxsplit=1)[1]
                    # The optional editor line number is not part of the function signature.
                    spec = re.sub(r"\s+[0-9]+$", "", spec)
                    query = self.pgexecute.function_definition(spec)
            sql, message = special.open_external_editor(filename, sql=query, editor=self._external_editor())
            if message:
                # Something went wrong. Raise an exception and bail.
                raise RuntimeError(message)
            while True:
                try:
                    text = self.prompt_app.prompt(default=sql)  # type: ignore[attr-defined]
                    break
                except KeyboardInterrupt:
                    sql = ""

            editor_command = special.editor_command(text)
        return text

    def execute_command(self, text, handle_closed_connection=True):
        logger = self.logger

        query = MetaQuery(query=text, successful=False)

        try:
            if self.destructive_warning:
                if (
                    self.destructive_statements_require_transaction
                    and not self.pgexecute.valid_transaction()
                    and is_destructive(text, self.destructive_warning)
                ):
                    click.secho("Destructive statements must be run within a transaction.")
                    raise KeyboardInterrupt
                destroy = confirm_destructive_query(text, self.destructive_warning, self.dsn_alias, self.force_destructive)
                if destroy is False:
                    click.secho("Wise choice!")
                    raise KeyboardInterrupt
                elif destroy and not self.force_destructive:
                    click.secho("Your call!")

            output, query = self._evaluate_command(text)
        except KeyboardInterrupt:
            if self.destructive_warning_restarts_connection:
                # Restart connection to the database
                self.pgexecute.connect()
                logger.debug("cancelled query and restarted connection, sql: %r", redact_sql(text))
                click.secho("cancelled query and restarted connection", err=True, fg="red")
            else:
                logger.debug("cancelled query, sql: %r", redact_sql(text))
                click.secho("cancelled query", err=True, fg="red")
                self._recover_from_interrupt()
        except NotImplementedError:
            click.secho("Not Yet Implemented.", fg="yellow")
        except OperationalError as e:
            logger.error("sql: %r, error: %r", redact_sql(text), redact_text(e))
            logger.error("traceback: %r", redact_text(traceback.format_exc()))
            click.secho(str(e), err=True, fg="red")
            if handle_closed_connection:
                self._handle_server_closed_connection(text)
        except (PgCliQuitError, EOFError):
            raise
        except Exception as e:
            logger.error("sql: %r, error: %r", redact_sql(text), redact_text(e))
            logger.error("traceback: %r", redact_text(traceback.format_exc()))
            click.secho(str(e), err=True, fg="red")
        else:
            try:
                if self.output_file and not text.startswith(("\\o ", "\\log-file", "\\? ", "\\echo ")):
                    try:
                        with open(self.output_file, "a", encoding="utf-8") as f:
                            should_hide = (
                                self.hide_named_query_text
                                and query.is_special
                                and query.successful
                                and self._is_named_query_execution(text)
                            )
                            # psql writes ONLY results to the output file. Keep
                            # the query-text transcript solely for interactive
                            # \o sessions: with --tuples-only or in -c/-f mode
                            # the file must stay clean (e.g. generated .sql
                            # scripts), so the query text is omitted.
                            in_command_or_file_mode = bool(getattr(self, "commands", None)) or bool(getattr(self, "input_files", None))
                            if not should_hide and not self.tuples_only and not in_command_or_file_mode:
                                click.echo(text, file=f)
                            click.echo("\n".join(output), file=f)
                            click.echo("", file=f)  # extra newline
                    except OSError as e:
                        click.secho(str(e), err=True, fg="red")
                else:
                    # In stream / paste mode each result was already echoed live
                    # in _evaluate_command, so skip the buffered pager dump.
                    if output and not getattr(self, "_results_streamed", False):
                        self.echo_via_pager("\n".join(output))

                # Log to file in addition to normal output
                if self.log_file and not text.startswith(("\\o ", "\\log-file", "\\? ", "\\echo ")) and not text.strip() == "":
                    try:
                        with open(self.log_file, "a", encoding="utf-8") as f:
                            click.echo(dt.datetime.now().isoformat(), file=f)  # timestamp log
                            should_hide = (
                                self.hide_named_query_text
                                and query.is_special
                                and query.successful
                                and self._is_named_query_execution(text)
                            )
                            if not should_hide:
                                click.echo(text, file=f)
                            click.echo("\n".join(output), file=f)
                            click.echo("", file=f)  # extra newline
                    except OSError as e:
                        click.secho(str(e), err=True, fg="red")
            except KeyboardInterrupt:
                pass

            if self.pgspecial.timing_enabled and self.show_timings:
                # Only add humanized time display if > 1 second
                if query.total_time > 1:
                    print(
                        "Time: %0.03fs (%s), executed in: %0.03fs (%s)"
                        % (
                            query.total_time,
                            duration_in_words(query.total_time),
                            query.execution_time,
                            duration_in_words(query.execution_time),
                        )
                    )
                else:
                    print("Time: %0.03fs" % query.total_time)

            # Check if we need to update completions, in order of most
            # to least drastic changes
            if query.db_changed:
                with self._completer_lock:
                    self.completer.reset_completions()
                self.refresh_completions(persist_priorities="keywords")
            elif query.meta_changed:
                self.refresh_completions(persist_priorities="all")
            elif query.path_changed:
                logger.debug("Refreshing search path")
                with self._completer_lock:
                    self.completer.set_search_path(self.pgexecute.search_path())
                logger.debug("Search path: %r", self.completer.search_path)
        return query

    def _check_ongoing_transaction_and_allow_quitting(self):
        """Return whether we can really quit, possibly by asking the
        user to confirm so if there is an ongoing transaction.
        """
        if not self.pgexecute.valid_transaction():
            return True
        while 1:
            try:
                choice = click.prompt(
                    "A transaction is ongoing. Choose `c` to COMMIT, `r` to ROLLBACK, `a` to abort exit, `force` to exit anyway.",
                    default="a",
                )
            except click.Abort:
                # Print newline if user aborts with `^C`, otherwise
                # pgcli's prompt will be printed on the same line
                # (just after the confirmation prompt).
                click.echo(None, err=False)
                choice = "a"
            choice = choice.lower()
            if choice == "a":
                return False  # do not quit
            if choice == "force":
                return True  # quit anyway
            if choice == "c":
                query = self.execute_command("commit")
                return query.successful  # quit only if query is successful
            if choice == "r":
                query = self.execute_command("rollback")
                return query.successful  # quit only if query is successful

    def run_cli(self):
        logger = self.logger

        # Exit status, like psql: that of the last -c or -f that ran. A failed
        # -c exits 1, while a script exits 0 even with errors in it, unless
        # on_error = STOP (psql's ON_ERROR_STOP): then the first failure stops
        # everything after it, and a failed script exits 3.
        exit_code = 0

        # Handle command mode (-c flag) - similar to psql behavior
        # Multiple -c options are executed sequentially
        if hasattr(self, 'commands') and self.commands:
            try:
                for command in self.commands:
                    logger.debug("Running command: %s", redact_sql(command))
                    # Same path as typing it at the prompt, one statement at
                    # a time so \watch only repeats its own statement.
                    if self._execute_statements(command):
                        exit_code = 0
                    else:
                        exit_code = 1
                        if self.on_error != "RESUME":
                            sys.exit(1)
            except PgCliQuitError:
                # Normal exit from quit command
                sys.exit(0)
            except Exception as e:
                logger.error("Error executing command: %s", redact_text(e))
                logger.error("traceback: %r", redact_text(traceback.format_exc()))
                click.secho(str(e), err=True, fg="red")
                sys.exit(1)
            # psql runs both -c and -f when they are given together, so only
            # exit here when there is no file left to run.
            if not (hasattr(self, 'input_files') and self.input_files):
                sys.exit(exit_code)

        # Handle file mode (-f flag) - execute SQL from files
        # Multiple -f options are executed sequentially
        if hasattr(self, 'input_files') and self.input_files:
            try:
                for input_file in self.input_files:
                    logger.debug("Reading commands from file: %s", input_file)
                    with open(input_file, 'r', encoding='utf-8') as f:
                        file_content = f.read()
                    if file_content.strip():
                        logger.debug("Executing commands from file: %s", input_file)
                        # Statement by statement, like psql -f: \watch only
                        # repeats its own statement, not the whole file.
                        if not self._execute_statements(file_content) and self.on_error != "RESUME":
                            sys.exit(3)
                    exit_code = 0
            except PgCliQuitError:
                # Normal exit from quit command
                sys.exit(0)
            except Exception as e:
                logger.error("Error executing commands from file: %s", redact_text(e))
                logger.error("traceback: %r", redact_text(traceback.format_exc()))
                click.secho(str(e), err=True, fg="red")
                sys.exit(1)
            sys.exit(exit_code)

        history_file = self.config["main"]["history_file"]
        if history_file == "default":
            # History is state, not config: use $XDG_STATE_HOME (~/.local/state),
            # migrating an existing ~/.config/pgcli/history on first run (#1497).
            history_file = migrate_state_file("history")
        ensure_private_file(history_file)
        history = FileHistory(os.path.expanduser(history_file))
        self.refresh_completions(history=history, persist_priorities="none")

        self.prompt_app = self._build_cli(history)

        if not self.less_chatty:
            print("Server: PostgreSQL", self.pgexecute.server_version)
            try:
                print(ssl_banner(*self.pgexecute.ssl_state()))
            except Exception as e:
                # The banner is informational; never let it stop the REPL.
                self.logger.debug("Could not read the SSL state: %r", e)
            print("Version:", __version__)
            print("Home: http://pgcli.com")

        try:
            while True:
                try:
                    text = self.prompt_app.prompt()  # type: ignore[attr-defined]
                except KeyboardInterrupt:
                    continue
                except EOFError:
                    if not self._check_ongoing_transaction_and_allow_quitting():
                        continue
                    raise

                try:
                    text = self.handle_editor_command(text)
                except (RuntimeError, DatabaseError) as e:
                    logger.error("sql: %r, error: %r", redact_sql(text), redact_text(e))
                    logger.error("traceback: %r", redact_text(traceback.format_exc()))
                    click.secho(str(e), err=True, fg="red")
                    continue

                text = self._strip_markdown(text)
                if not text.strip():
                    continue

                try:
                    self.handle_watch_command(text)
                except PgCliQuitError:
                    if not self._check_ongoing_transaction_and_allow_quitting():
                        continue
                    raise

                self.now = dt.datetime.today()

                # Allow PGCompleter to learn user's preferred keywords, etc.
                with self._completer_lock:
                    self.completer.extend_query_history(text)

        except (PgCliQuitError, EOFError):
            if not self.less_chatty:
                print("Goodbye!")

    def handle_watch_command(self, text):
        # Initialize default metaquery in case execution fails
        self.watch_command, timing = special.get_watch_command(text)

        # If we run \watch without a command, apply it to the last query run.
        if self.watch_command is not None and not self.watch_command.strip():
            try:
                self.watch_command = self.query_history[-1].query
            except IndexError:
                click.secho("\\watch cannot be used with an empty query", err=True, fg="red")
                self.watch_command = None

        # If there's a command to \watch, run it in a loop.
        if self.watch_command:
            while self.watch_command:
                try:
                    query = self.execute_command(self.watch_command)
                    click.echo(f"Waiting for {timing} seconds before repeating")
                    sleep(timing)
                except KeyboardInterrupt:
                    self.watch_command = None

        # Otherwise, execute it as a regular command.
        else:
            query = self.execute_command(text)

        self.query_history.append(query)
        return query

    def _strip_markdown(self, text):
        """Pull the SQL out of text pasted from a markdown document.

        Pasting a chat or LLM answer brings the code fence along, and the
        server's answer ("syntax error at or near \"```\"") points at the
        fence rather than at anything useful. What was dropped is reported, so
        that running something other than what was pasted is never silent.
        """
        sql, removed = strip_markdown(text)
        if removed:
            click.secho("(%s removed)" % removed, err=True, fg="cyan")
        return sql

    def _execute_statements(self, text):
        r"""Run a block of SQL the way psql -c/-f does: one statement at a time.

        get_watch_command()'s regex captures ALL the text before a \watch, so
        feeding a whole file (or -c block) to handle_watch_command would make
        \watch repeat every statement in it. Splitting first keeps \watch
        scoped to its own statement, and a bare \watch picks up the previous
        statement through query_history, exactly like psql.

        A backslash command spans only its own line, like in psql, so a
        metacommand followed by SQL on the next line does not swallow the
        SQL (sqlparse only cuts at semicolons); see split_meta_command().

        Honors on_error: with STOP (the default), the first failed statement
        stops the run. Returns True when every statement succeeded.
        """
        ok = True
        statements = sqlparse.split(self._strip_markdown(text))
        while statements:
            statement = statements.pop(0)
            if not statement.strip():
                continue
            statement, rest = split_meta_command(statement)
            if rest:
                # Put what followed the backslash command back through the splitter.
                statements = sqlparse.split(rest) + statements
            query = self.handle_watch_command(statement)
            if query is not None and not query.successful:
                ok = False
                if self.on_error != "RESUME":
                    break
        return ok

    def _build_cli(self, history):
        key_bindings = pgcli_bindings(self)

        def get_message():
            if self.dsn_alias and self.prompt_dsn_format is not None:
                prompt_format = self.prompt_dsn_format
            else:
                prompt_format = self.prompt_format

            prompt = self.get_prompt(prompt_format)

            if prompt_format == self.default_prompt and len(prompt) > self.max_len_prompt:
                prompt = self.get_prompt("\\d> ")

            prompt = prompt.replace("\\x1b", "\x1b")
            return ANSI(prompt)

        def get_continuation(width, line_number, is_soft_wrap):
            continuation = self.multiline_continuation_char * (width - 1) + " "
            return [("class:continuation", continuation)]

        get_toolbar_tokens = create_toolbar_tokens_func(self)

        if self.wider_completion_menu:
            complete_style = CompleteStyle.MULTI_COLUMN
        else:
            complete_style = CompleteStyle.COLUMN

        with self._completer_lock:
            prompt_app = PromptSession(
                lexer=PygmentsLexer(PostgresLexer),
                reserve_space_for_menu=self.min_num_menu_lines,
                message=get_message,
                prompt_continuation=get_continuation,
                bottom_toolbar=get_toolbar_tokens if self.show_bottom_toolbar else None,
                complete_style=complete_style,
                input_processors=[
                    # Highlight matching brackets while editing.
                    ConditionalProcessor(
                        processor=HighlightMatchingBracketProcessor(chars="[](){}"),
                        filter=HasFocus(DEFAULT_BUFFER) & ~IsDone(),
                    ),
                    # Render \t as 4 spaces instead of "^I"
                    TabsProcessor(char1=" ", char2=" "),
                ],
                auto_suggest=AutoSuggestFromHistory() if self.auto_suggest else None,
                tempfile_suffix=".sql",
                # N.b. pgcli's multi-line mode controls submit-on-Enter (which
                # overrides the default behaviour of prompt_toolkit) and is
                # distinct from prompt_toolkit's multiline mode here, which
                # controls layout/display of the prompt/buffer
                multiline=True,
                history=history,
                completer=ThreadedCompleter(DynamicCompleter(lambda: self.completer)),
                complete_while_typing=True,
                style=style_factory(self.syntax_style, self.cli_style),
                include_default_pygments_style=False,
                key_bindings=key_bindings,
                enable_open_in_editor=True,
                enable_system_prompt=True,
                enable_suspend=True,
                editing_mode=EditingMode.VI if self.vi_mode else EditingMode.EMACS,
                search_ignore_case=True,
                cursor=ModalCursorShapeConfig() if self.vi_mode else None,
            )

            return prompt_app

    def _should_limit_output(self, sql, cur):
        """returns True if the output should be truncated, False otherwise."""
        if self.explain_mode or not sql or not self.row_limit or not cur:
            return False

        statements = sqlparse.parse(sql)
        if not statements:
            return False

        statement = statements[0]
        command = statement.token_first(skip_cm=True)
        if command and command.match(sqlparse_tokens.Keyword.CTE, "WITH"):
            _, command = statement.token_next_by(t=sqlparse_tokens.Keyword.DML)

        if not command or not command.match(sqlparse_tokens.Keyword.DML, "SELECT"):
            return False

        return cur.rowcount > self.row_limit and not any(token.match(sqlparse_tokens.Keyword, "LIMIT") for token in statement.tokens)

    def _limit_output(self, cur):
        limit = min(self.row_limit, cur.rowcount)
        new_cur = itertools.islice(cur, limit)
        new_status = "SELECT " + str(limit)
        click.secho("The result was limited to %s rows" % limit, fg="red")

        return new_cur, new_status

    def _output_width(self):
        """Columns available to auto-expand into, or None when it must not apply.

        In -c/-f mode no prompt is ever built, so the terminal is asked
        directly. psql's \\x auto only expands when the output is a terminal:
        a pipe, or a file set with -o or \\o, gets the plain table whatever
        its width.
        """
        if self.output_file:
            return None
        if self.prompt_app:
            return self.prompt_app.output.get_size().columns
        if sys.stdout.isatty():
            return shutil.get_terminal_size().columns
        return None

    def _evaluate_command(self, text):
        """Used to run a command entered by the user during CLI operation
        (Puts the E in REPL)

        returns (results, MetaQuery)
        """
        logger = self.logger
        logger.debug("sql: %r", redact_sql(text))

        # set query to formatter in order to parse table name
        self.formatter.query = text
        all_success = True
        meta_changed = False  # CREATE, ALTER, DROP, etc
        mutated = False  # INSERT, DELETE, etc
        db_changed = False
        path_changed = False
        output = []
        total = 0.0
        execution = 0.0

        # Run the query.
        start = time()
        on_error_resume = self.on_error == "RESUME"

        def _stream_notice(msg):
            click.echo(msg)

        res = self.pgexecute.run(
            text,
            self.pgspecial,
            lambda x: exception_formatter(x, self.verbose_errors),
            on_error_resume,
            explain_mode=self.explain_mode,
            restrict_token=lambda: self.restrict_token,
            notice_callback=_stream_notice,
        )

        is_special = False

        # Stream each statement's result as soon as it is ready (psql/pgAdmin
        # style) instead of buffering everything until the end. Gated on
        # output_file so `-o`/`\o` redirection keeps writing the buffered output.
        # paste_mode (F6): for a MULTI-statement input, also echo each statement
        # before its result, for the full psql-paste look.
        paste_echo = False
        if self.paste_mode and not self.output_file:
            try:
                paste_echo = len(sqlparse.split(text)) > 1
            except Exception:
                paste_echo = False
        stream = (self.stream_results and not self.output_file) or paste_echo
        self._results_streamed = stream

        for title, cur, headers, status, sql, success, is_special in res:
            logger.debug("headers: %r", headers)
            logger.debug("rows: %r", cur)
            # The status of a failed statement is the server's message, with
            # the statement echoed in it.
            logger.debug("status: %r", redact_text(status) if isinstance(status, str) else status)

            if self._should_limit_output(sql, cur):
                cur, status = self._limit_output(cur)

            if self.pgspecial.auto_expand or self.auto_expand:
                max_width = self._output_width()
            else:
                max_width = None

            expanded = self.pgspecial.expanded_output or self.expanded_output
            settings = OutputSettings(
                table_format=self.table_format,
                dcmlfmt=self.decimal_format,
                floatfmt=self.float_format,
                column_date_formats=self.column_date_formats,
                missingval=self.null_string,
                expanded=expanded,
                max_width=max_width,
                case_function=(self.completer.case if self.settings["case_column_headers"] else lambda x: x),
                style_output=self.style_output,
                max_field_width=self.max_field_width,
                tuples_only=self.tuples_only,
                show_status=self.show_status,
                explain_summary=self.explain_summary,
            )

            # Hide query text for named queries in quiet mode
            if (
                self.hide_named_query_text
                and is_special
                and success
                and self._is_named_query_execution(text)
                and title
                and title.startswith("> ")
            ):
                title = None

            if not success and status and self.tuples_only:
                # For a failed statement `status` is the error message, not
                # the "SELECT 3" footer that -t drops, so -t used to hide the
                # error completely. With -t stdout carries only rows, so the
                # error goes to stderr, as psql does.
                click.echo(status, err=True)
                status = None

            execution = time() - start
            formatted = format_output(title, cur, headers, status, settings, self.explain_mode, failed=not success)

            if paste_echo and sql:
                # Echo the statement before its result (psql-paste look).
                click.echo("> " + sql.strip())
            if stream:
                # format_output() is lazy: echoing it would exhaust it and leave
                # nothing for the buffered copy the log file is written from.
                formatted = list(formatted)
                if formatted:
                    click.echo("\n".join(formatted))
            output.extend(formatted)
            total = time() - start

            # Keep track of whether any of the queries are mutating or changing
            # the database
            if success:
                mutated = mutated or is_mutating(status)
                db_changed = db_changed or has_change_db_cmd(sql)
                meta_changed = meta_changed or has_meta_cmd(sql)
                path_changed = path_changed or has_change_path_cmd(sql)
            else:
                all_success = False

        meta_query = MetaQuery(
            text,
            all_success,
            total,
            execution,
            meta_changed,
            db_changed,
            path_changed,
            mutated,
            is_special,
        )

        return output, meta_query

    def _recover_from_interrupt(self):
        """Make sure Ctrl-C did not leave the connection busy.

        See PGExecute.recover_from_interrupt(). If yet another Ctrl-C lands
        while that runs, give the connection up rather than leave it stuck.
        """
        if self.pgexecute is None:
            return
        try:
            outcome = self.pgexecute.recover_from_interrupt()
        except KeyboardInterrupt:
            self.pgexecute.abandon_connection()
            outcome = "closed"
        if outcome == "recancelled":
            self.logger.debug("psycopg closed the connection mid-cancel; cancel sent again")
            click.secho(
                "The connection was closed while the query was being cancelled; the cancel has been sent "
                "again. The next statement reconnects.",
                err=True,
                fg="red",
            )
        elif outcome == "lost":
            self.logger.debug("psycopg closed the connection mid-cancel; the cancel could not be sent")
            click.secho(
                "The connection was closed while the query was being cancelled, and the query may still be "
                "running on the server. The next statement reconnects.",
                err=True,
                fg="red",
            )
        elif outcome == "closed":
            self.logger.debug("Connection closed after an interrupted query")
            click.secho(
                "The connection was still busy after the cancel and has been closed. If the cancel did not "
                "get through, the query may still be running on the server. The next statement reconnects.",
                err=True,
                fg="red",
            )

    def _revive_tunnel(self):
        """Reopen the SSH tunnel if its SSH connection died; returns connect() kwargs.

        A dropped tunnel takes its local port with it, so replaying the old
        connection parameters would dial a dead port. The new tunnel goes to
        the same server; only the local port changes. While the bastion stays
        unreachable the dead tunnel remains registered, so the next reconnect
        tries again instead of dialing the dead port for good.
        """
        manager = getattr(self, "_tunnel_manager", None)
        if manager is None or manager.tunnel is None:
            return {}
        if manager.tunnel.is_active:
            # Alive, but is the connection using it? When the first connect
            # through a revived tunnel failed, the connection parameters kept
            # the dead port and every later reconnect replayed it, for good.
            port = manager.tunnel.local_bind_port
            if port is not None and str(port) != str(self.pgexecute.port):
                return {"port": port}
            return {}
        dead = manager.tunnel
        self.logger.debug("SSH tunnel is down, reopening it")
        dead.stop()
        manager.tunnel = None
        assert self._target is not None, "a tunnel exists, so connect() recorded its target"
        host, port = self._target
        try:
            _, tunnel_port = manager.start_tunnel(host=host, port=port, dsn_alias=self.dsn_alias)
        except SSHTunnelError:
            manager.tunnel = dead
            raise
        self.ssh_tunnel = manager.tunnel
        return {"port": tunnel_port}

    def _handle_server_closed_connection(self, text):
        """Used during CLI execution."""
        try:
            click.secho("Reconnecting...", fg="green")
            self.pgexecute.connect(**self._revive_tunnel())
            click.secho("Reconnected!", fg="green")
        except (OperationalError, SSHTunnelError) as e:
            click.secho("Reconnect Failed", fg="red")
            click.secho(str(e), err=True, fg="red")
        else:
            retry = self.auto_retry_closed_connection or confirm("Run the query from before reconnecting?")
            if retry:
                click.secho("Running query...", fg="green")
                # Don't get stuck in a retry loop
                self.execute_command(text, handle_closed_connection=False)

    def refresh_completions(self, history=None, persist_priorities="all"):
        """Refresh outdated completions

        :param history: A prompt_toolkit.history.FileHistory object. Used to
                        load keyword and identifier preferences

        :param persist_priorities: 'all' or 'keywords'
        """

        callback = functools.partial(self._on_completions_refreshed, persist_priorities=persist_priorities)
        return self.completion_refresher.refresh(
            self.pgexecute,
            self.pgspecial,
            callback,
            history=history,
            settings=self.settings,
        )

    def _on_completions_refreshed(self, new_completer, persist_priorities):
        self._swap_completer_objects(new_completer, persist_priorities)

        if self.prompt_app:
            # After refreshing, redraw the CLI to clear the statusbar
            # "Refreshing completions..." indicator
            self.prompt_app.app.invalidate()

    def _swap_completer_objects(self, new_completer, persist_priorities):
        """Swap the completer object with the newly created completer.

        persist_priorities is a string specifying how the old completer's
        learned prioritizer should be transferred to the new completer.

          'none'     - The new prioritizer is left in a new/clean state

          'all'      - The new prioritizer is updated to exactly reflect
                       the old one

          'keywords' - The new prioritizer is updated with old keyword
                       priorities, but not any other.

        """
        with self._completer_lock:
            old_completer = self.completer
            self.completer = new_completer

            if persist_priorities == "all":
                # Just swap over the entire prioritizer
                new_completer.prioritizer = old_completer.prioritizer
            elif persist_priorities == "keywords":
                # Swap over the entire prioritizer, but clear name priorities,
                # leaving learned keyword priorities alone
                new_completer.prioritizer = old_completer.prioritizer
                new_completer.prioritizer.clear_names()
            elif persist_priorities == "none":
                # Leave the new prioritizer as is
                pass
            self.completer = new_completer

    def get_completions(self, text, cursor_positition):
        with self._completer_lock:
            return self.completer.get_completions(Document(text=text, cursor_position=cursor_positition), None)

    def get_prompt(self, string):
        # should be before replacing \\d
        string = string.replace("\\dsn_alias", self.dsn_alias or "")
        string = string.replace("\\service", self.service_name or "")
        string = string.replace("\\t", self.now.strftime("%x %X"))
        string = string.replace("\\u", self.pgexecute.user or "(none)")
        string = string.replace("\\H", self.pgexecute.host or "(none)")
        string = string.replace("\\h", self.pgexecute.short_host or "(none)")
        string = string.replace("\\d", self.pgexecute.dbname or "(none)")
        string = string.replace(
            "\\p",
            str(self.pgexecute.port) if self.pgexecute.port is not None else "5432",
        )
        string = string.replace("\\i", str(self.pgexecute.pid) or "(none)")
        string = string.replace("\\#", "#" if self.pgexecute.superuser else ">")
        string = string.replace("\\n", "\n")
        string = string.replace("\\T", self.pgexecute.transaction_indicator)
        return string

    def get_last_query(self):
        """Get the last query executed or None."""
        return self.query_history[-1][0] if self.query_history else None

    def is_too_wide(self, line):
        """Will this line be too wide to fit into terminal?"""
        if not self.prompt_app:
            return False
        return len(COLOR_CODE_REGEX.sub("", line)) > self.prompt_app.output.get_size().columns

    def is_too_tall(self, lines):
        """Are there too many lines to fit into terminal?"""
        if not self.prompt_app:
            return False
        return len(lines) >= (self.prompt_app.output.get_size().rows - 4)

    def echo_via_pager(self, text, color=None):
        # Disable pager for command mode (-c) and file mode (-f)
        in_command_or_file_mode = (hasattr(self, 'commands') and self.commands) or (hasattr(self, 'input_files') and self.input_files)
        if self.pgspecial.pager_config == PAGER_OFF or self.watch_command or in_command_or_file_mode:
            click.echo(text, color=color)
        elif self.pgspecial.pager_config == PAGER_LONG_OUTPUT and self.table_format != "csv":
            lines = text.split("\n")

            # The last 4 lines are reserved for the pgcli menu and padding
            if self.is_too_tall(lines) or any(self.is_too_wide(l) for l in lines):
                click.echo_via_pager(text, color=color)
            else:
                click.echo(text, color=color)
        else:
            click.echo_via_pager(text, color)


@click.command()
# Options sorted alphabetically by long option name for clean --help output
@click.option(
    "--application-name",
    default="pgcli",
    envvar="PGAPPNAME",
    help="Application name for the connection.",
)
@click.option(
    "--auto-vertical-output",
    is_flag=True,
    help="Automatically switch to vertical output mode if the result is wider than the terminal width.",
)
@click.option(
    "-c",
    "--command",
    "commands",
    multiple=True,
    help="Run command (SQL or internal) and exit. Multiple -c options are allowed.",
)
@click.option("-d", "--dbname", "dbname_opt", help="Database name to connect to.")
@click.option(
    "-D",
    "--dsn",
    default="",
    envvar="DSN",
    help="Use DSN configured into the [alias_dsn] section of pgclirc file.",
)
@click.option(
    "-f",
    "--file",
    "input_files",
    multiple=True,
    type=click.Path(exists=True, readable=True, dir_okay=False),
    help="Execute commands from file, then exit. Multiple -f options are allowed.",
)
# Default host is '' so psycopg can default to either localhost or unix socket
@click.option(
    "-h",
    "--host",
    default="",
    envvar="PGHOST",
    help="Host address of the postgres database.",
)
@click.option(
    "--init-command",
    "init_command",
    type=str,
    help="SQL statement to execute after connecting.",
)
@click.option(
    "--less-chatty",
    "less_chatty",
    is_flag=True,
    default=False,
    help="Skip intro on startup and goodbye on exit.",
)
@click.option(
    "-l",
    "--list",
    "list_databases",
    is_flag=True,
    help="List available databases, then exit.",
)
@click.option(
    "--list-dsn",
    "list_dsn",
    is_flag=True,
    help="List of DSN configured into the [alias_dsn] section of pgclirc file.",
)
@click.option(
    "--log-file",
    default=None,
    help="Write all queries & output into a file, in addition to the normal output destination.",
)
@click.option(
    "-w",
    "--no-password",
    "never_prompt",
    is_flag=True,
    default=False,
    help="Never prompt for password.",
)
@click.option(
    "--no-status",
    "no_status",
    is_flag=True,
    default=False,
    help="Suppress query status line (e.g., SELECT 1).",
)
@click.option(
    "--no-timings",
    "no_timings",
    is_flag=True,
    default=False,
    help="Suppress query execution time display.",
)
@click.option(
    "-o",
    "--output",
    "output_file",
    default=None,
    help="Send query results to file (or |pipe).",
)
@click.option(
    "--on-error",
    "on_error",
    type=click.Choice(["STOP", "RESUME"], case_sensitive=False),
    default=None,
    help="Whether to STOP or RESUME after an error in multi-statement input. Overrides the on_error config value.",
)
@click.option(
    "--timeout",
    "connect_timeout",
    type=click.INT,
    default=None,
    help="Seconds to wait for a connection before giving up (0 waits forever). Overrides the connection string and $PGCONNECT_TIMEOUT.",
)
@click.option(
    "-W",
    "--password",
    "prompt_passwd",
    is_flag=True,
    default=False,
    help="Force password prompt.",
)
@click.option(
    "--pgclirc",
    default=config_location() + "config",
    envvar="PGCLIRC",
    help="Location of pgclirc file.",
    type=click.Path(dir_okay=False),
)
@click.option(
    "--ping",
    "ping_database",
    is_flag=True,
    default=False,
    help="Check database connectivity, then exit.",
)
@click.option(
    "-p",
    "--port",
    default=5432,
    help="Port number at which the postgres instance is listening.",
    envvar="PGPORT",
    type=click.INT,
)
@click.option("--prompt", help='Prompt format (Default: "\\u@\\h:\\d> ").')
@click.option(
    "--prompt-dsn",
    help='Prompt format for connections using DSN aliases (Default: "\\u@\\h:\\d> ").',
)
@click.option(
    "--row-limit",
    default=None,
    envvar="PGROWLIMIT",
    type=click.INT,
    help="Set threshold for row limit prompt. Use 0 to disable prompt.",
)
@click.option(
    "--single-connection",
    "single_connection",
    is_flag=True,
    default=False,
    help="Do not use a separate connection for completions.",
)
@click.option(
    "--ssh-tunnel",
    default=None,
    help="Open an SSH tunnel to the given address and connect to the database from it.",
)
@click.option(
    "-t",
    "--tuples-only",
    "tuples_only",
    is_flag=True,
    default=False,
    help="Print rows only, suppress headers, status, and timing.",
)
@click.option(
    "-U",
    "--username",
    "username_opt",
    help="Username to connect to the postgres database.",
)
@click.option("-u", "--user", "username_opt", help="Username to connect to the postgres database.")
@click.option("-v", "--version", is_flag=True, help="Version of pgcli.")
@click.option(
    "--warn",
    default=None,
    help="Warn before running a destructive query.",
)
@click.option(
    "-y",
    "--yes",
    "force_destructive",
    is_flag=True,
    default=False,
    help="Force destructive commands without confirmation prompt.",
)
@click.argument("dbname", default=lambda: None, envvar="PGDATABASE", nargs=1)
@click.argument("username", default=lambda: None, envvar="PGUSER", nargs=1)
def cli(
    dbname,
    username_opt,
    host,
    port,
    prompt_passwd,
    never_prompt,
    single_connection,
    dbname_opt,
    username,
    version,
    pgclirc,
    dsn,
    row_limit,
    application_name,
    less_chatty,
    prompt,
    prompt_dsn,
    list_databases,
    ping_database,
    auto_vertical_output,
    list_dsn,
    warn,
    ssh_tunnel: str,
    init_command: str,
    log_file: str,
    force_destructive: bool,
    commands,
    input_files,
    tuples_only,
    no_timings: bool,
    no_status: bool,
    output_file: str,
    on_error: Optional[str],
    connect_timeout: Optional[int],
):
    if version:
        print("Version:", __version__)
        sys.exit(0)

    config_dir = os.path.dirname(config_location())
    if not os.path.exists(config_dir):
        os.makedirs(config_dir)

    # Migrate the config file from old location.
    config_full_path = config_location() + "config"
    if os.path.exists(os.path.expanduser("~/.pgclirc")):
        if not os.path.exists(config_full_path):
            shutil.move(os.path.expanduser("~/.pgclirc"), config_full_path)
            print("Config file (~/.pgclirc) moved to new location", config_full_path)
        else:
            print("Config file is now located at", config_full_path)
            print(
                "Please move the existing config file ~/.pgclirc to",
                config_full_path,
            )
    if list_dsn:
        try:
            cfg = load_config(pgclirc, config_full_path)
            dsn_aliases = DsnAliases.from_config(cfg)
            for alias in dsn_aliases:
                click.secho(alias + " : " + redact_dsn(dsn_aliases[alias]))
            sys.exit(0)
        except Exception:
            click.secho(
                "Invalid DSNs found in the config file. Please check the \"[alias_dsn]\" section in pgclirc.",
                err=True,
                fg="red",
            )
            sys.exit(1)

    if ssh_tunnel and not SSH_TUNNEL_SUPPORT:
        click.secho(
            'Cannot open SSH tunnel, "paramiko" package was not found. '
            "Please install pgcli with `pip install pgcli[sshtunnel]` if you want SSH tunnel support.",
            err=True,
            fg="red",
        )
        sys.exit(1)

    pgcli = PGCli(
        prompt_passwd,
        never_prompt,
        pgclirc_file=pgclirc,
        row_limit=row_limit,
        application_name=application_name,
        single_connection=single_connection,
        less_chatty=less_chatty,
        prompt=prompt,
        prompt_dsn=prompt_dsn,
        auto_vertical_output=auto_vertical_output,
        warn=warn,
        ssh_tunnel_url=ssh_tunnel,
        log_file=log_file,
        output_file=output_file,
        force_destructive=force_destructive,
        tuples_only=tuples_only,
        no_timings=no_timings,
        no_status=no_status,
        on_error=on_error,
        connect_timeout=connect_timeout,
    )

    # Assign command and file options
    pgcli.commands = commands if commands else None
    pgcli.input_files = input_files if input_files else None

    # Choose which ever one has a valid value.
    if dbname_opt and dbname:
        # work as psql: when database is given as option and argument use the argument as user
        username = dbname
    database = dbname_opt or dbname or ""
    # The database the user explicitly asked for (via -d or the positional arg),
    # captured before --list/--ping forces it to "postgres" below. Only this is
    # used to override a --dsn/URI's own database, so e.g. `--dsn alias -l` keeps
    # using the alias's database instead of forcing "postgres" into the DSN.
    explicit_dbname = database
    user = username_opt or username
    service = None
    if database.startswith("service="):
        service = database[8:]
        explicit_dbname = ""
    elif os.getenv("PGSERVICE") is not None:
        service = os.getenv("PGSERVICE")
    # because option --ping, --list or -l are not supposed to have a db name.
    # A CONNECTION STRING is not a db name though: a URI or a key=value conninfo
    # carries the whole connection (host, user, port, sslmode, ...), so replacing
    # it with "postgres" would throw all of that away and fall back to a local
    # socket connection as the OS user. Only a plain db name is discarded here.
    is_conn_string = "://" in database or ("=" in database and service is None)
    if (list_databases or ping_database) and not database:
        # psql keeps a database argument for --list (psql -l nonexistent fails
        # with "database does not exist"), so only fall back to "postgres" when
        # no database was given at all.
        database = "postgres"

    # psql/libpq precedence: for a --dsn / URI connection, only connection
    # params the user gave EXPLICITLY on the command line may override the
    # connection string. click defaults (--port defaults to 5432) and env vars
    # (PGPORT, PGHOST, PGDATABASE, ...) must NOT clobber the DSN's own values.
    ctx = click.get_current_context()

    def _from_cmdline(*params):
        for p in params:
            src = ctx.get_parameter_source(p)
            if src is not None and src.name == "COMMANDLINE":
                return True
        return False

    ov_host = host if _from_cmdline("host") else ""
    ov_port = str(port) if _from_cmdline("port") else ""
    ov_user = user if _from_cmdline("username_opt", "username") else ""
    ov_dbname = explicit_dbname if _from_cmdline("dbname_opt", "dbname") else ""

    # --list/--ping still need SOME database to connect to. When the connection
    # string does not name one, libpq would fall back to the OS user name (which
    # is rarely a real database), so use "postgres" like psql does. A connection
    # string that names its own database keeps it.
    list_fallback_dbname = ""
    if (list_databases or ping_database) and is_conn_string:
        try:
            if not conninfo_to_dict(database).get("dbname"):
                list_fallback_dbname = "postgres"
        except Exception:
            pass  # invalid conninfo: let the connection attempt report it

    cfg = load_config(pgclirc, config_full_path)
    if dsn != "":
        try:
            dsn_aliases = DsnAliases.from_config(cfg)
            dsn_config = dsn_aliases[dsn]
        except KeyError:
            click.secho(
                f"Could not find a DSN with alias {dsn}. Please check the \"[alias_dsn]\" section in pgclirc or dsn.d/ directory.",
                err=True,
                fg="red",
            )
            sys.exit(1)
        except Exception:
            click.secho(
                "Invalid DSNs found in the config file. Please check the \"[alias_dsn]\" section in pgclirc or dsn.d/ directory.",
                err=True,
                fg="red",
            )
            sys.exit(1)
        pgcli.dsn_alias = dsn
        pgcli.connect_uri(dsn_config, user=ov_user, host=ov_host, port=ov_port, dbname=ov_dbname)
    elif "://" in database:
        pgcli.connect_uri(database, user=ov_user, host=ov_host, port=ov_port, dbname=list_fallback_dbname)
    elif "=" in database and service is None:
        # key=value conninfo strings go through connect_uri too: it bakes the
        # explicit CLI overrides into the connstring (otherwise -U/-h/-p are
        # dropped downstream when a dsn is present) and passes the PARSED
        # components as kwargs, so the password prompt / keyring / .pgpass use
        # the connstring's user instead of the OS login name. No dbname
        # override here: the connstring itself IS the -d / positional value.
        pgcli.connect_uri(database, user=ov_user, host=ov_host, port=ov_port, dbname=list_fallback_dbname)
    elif service is not None:
        pgcli.connect_service(service, user)
    else:
        pgcli.connect(database, host, user, port)

    is_noninteractive = bool(commands) or bool(input_files)
    if not is_noninteractive and ("use_local_timezone" not in cfg["main"] or cfg["main"].as_bool("use_local_timezone")):
        server_tz = pgcli.pgexecute.get_timezone()

        def echo_error(msg: str):
            click.secho(
                "Failed to determine the local time zone",
                err=True,
                fg="yellow",
            )
            click.secho(
                msg,
                err=True,
                fg="yellow",
            )
            click.secho(
                f"Continuing with the default time zone as preset by the server ({server_tz})",
                err=True,
                fg="yellow",
            )
            click.secho(
                "Set `use_local_timezone = False` in the config to avoid trying to override the server time zone\n",
                err=True,
                dim=True,
            )

        local_tz = None
        try:
            local_tz = tzlocal.get_localzone_name()

            if local_tz is None:
                echo_error("No local time zone configuration found\n")
            elif local_tz != server_tz:
                click.secho(
                    f"Using local time zone {local_tz} (server uses {server_tz})",
                    fg="green",
                )
                click.secho(
                    "Use `set time zone <TZ>` to override, or set `use_local_timezone = False` in the config",
                    dim=True,
                )

                pgcli.pgexecute.set_timezone(local_tz)
        except ZoneInfoNotFoundError as e:
            # e.args[0] is the pre-formatted message which includes a list
            # of conflicting sources
            echo_error(e.args[0])

    # Merge init-commands: global, DSN-specific, then CLI-provided
    init_cmds: List[str] = []
    # 1) Global init-commands
    global_section = pgcli.config.get("init-commands", {})
    for _, val in global_section.items():
        if isinstance(val, (list, tuple)):
            init_cmds.extend(val)
        elif val:
            init_cmds.append(val)
    # 2) DSN-specific init-commands
    if dsn:
        alias_section = pgcli.config.get("alias_dsn.init-commands", {})
        if dsn in alias_section:
            val = alias_section.get(dsn)
            if isinstance(val, (list, tuple)):
                init_cmds.extend(val)
            elif val:
                init_cmds.append(val)
    # 3) CLI-provided init-command
    if init_command:
        init_cmds.append(init_command)
    if init_cmds:
        click.echo("Running init commands: %s" % "; ".join(init_cmds))
        for cmd in init_cmds:
            # Execute each init command
            list(pgcli.pgexecute.run(cmd))

    if list_databases:
        cur, headers, status = pgcli.pgexecute.full_databases()

        title = "List of databases"
        settings = OutputSettings(table_format="ascii", missingval="<null>")
        formatted = format_output(title, cur, headers, status, settings)
        pgcli.echo_via_pager("\n".join(formatted))

        sys.exit(0)

    if ping_database:
        try:
            list(pgcli.pgexecute.run("SELECT 1"))
        except Exception:
            click.secho(
                "Could not connect to the database. Please check that the database is running.",
                err=True,
                fg="red",
            )
            sys.exit(1)
        else:
            click.echo("PONG")
            sys.exit(0)

    pgcli.logger.debug(
        "Launch Params: \n\tdatabase: %r\tuser: %r\thost: %r\tport: %r",
        redact_dsn(database),  # a connection string carries the password
        user,
        host,
        port,
    )

    if setproctitle:
        obfuscate_process_password()

    pgcli.run_cli()


def obfuscate_process_password():
    setproctitle.setproctitle(redact_process_title(setproctitle.getproctitle()))


def has_meta_cmd(query):
    """Determines if the completion needs a refresh by checking if the sql
    statement is an alter, create, drop, commit or rollback."""
    try:
        first_token = query.split()[0]
        if first_token.lower() in ("alter", "create", "drop", "commit", "rollback"):
            return True
    except Exception:
        return False

    return False


def has_change_db_cmd(query):
    """Determines if the statement is a database switch such as 'use' or '\\c'"""
    try:
        first_token = query.split()[0]
        if first_token.lower() in ("use", "\\c", "\\connect"):
            return True
    except Exception:
        return False

    return False


def has_change_path_cmd(sql):
    """Determines if the search_path should be refreshed by checking if the
    sql has 'set search_path'."""
    return "set search_path" in sql.lower()


def is_mutating(status):
    """Determines if the statement is mutating based on the status."""
    if not status:
        return False

    mutating = {"insert", "update", "delete"}
    return status.split(None, 1)[0].lower() in mutating


def diagnostic_output(diagnostic: Diagnostic) -> str:
    fields = []

    if diagnostic.severity is not None:
        fields.append("Severity: " + diagnostic.severity)

    if diagnostic.severity_nonlocalized is not None:
        fields.append("Severity (non-localized): " + diagnostic.severity_nonlocalized)

    if diagnostic.sqlstate is not None:
        fields.append("SQLSTATE code: " + diagnostic.sqlstate)

    if diagnostic.message_primary is not None:
        fields.append("Message: " + diagnostic.message_primary)

    if diagnostic.message_detail is not None:
        fields.append("Detail: " + diagnostic.message_detail)

    if diagnostic.message_hint is not None:
        fields.append("Hint: " + diagnostic.message_hint)

    if diagnostic.statement_position is not None:
        fields.append("Position: " + diagnostic.statement_position)

    if diagnostic.internal_position is not None:
        fields.append("Internal position: " + diagnostic.internal_position)

    if diagnostic.internal_query is not None:
        fields.append("Internal query: " + diagnostic.internal_query)

    if diagnostic.context is not None:
        fields.append("Where: " + diagnostic.context)

    if diagnostic.schema_name is not None:
        fields.append("Schema name: " + diagnostic.schema_name)

    if diagnostic.table_name is not None:
        fields.append("Table name: " + diagnostic.table_name)

    if diagnostic.column_name is not None:
        fields.append("Column name: " + diagnostic.column_name)

    if diagnostic.datatype_name is not None:
        fields.append("Data type name: " + diagnostic.datatype_name)

    if diagnostic.constraint_name is not None:
        fields.append("Constraint name: " + diagnostic.constraint_name)

    if diagnostic.source_file is not None:
        fields.append("File: " + diagnostic.source_file)

    if diagnostic.source_line is not None:
        fields.append("Line: " + diagnostic.source_line)

    if diagnostic.source_function is not None:
        fields.append("Routine: " + diagnostic.source_function)

    return "\n".join(fields)


def exception_formatter(e, verbose_errors: bool = False):
    s = str(e)
    if verbose_errors:
        s += "\n" + diagnostic_output(e.diag)
    return click.style(s, fg="red")


def column_types_of(cur):
    """One Python type per column of ``cur``, for cli_helpers' number formats.

    A numeric column used to get two entries (float, then str from the
    fall-through), which shifted the type of every column after it.
    """
    column_types: List[type] = []
    for d in cur.description:
        col_type = cur.adapters.types.get(d.type_code)
        type_name = col_type.name if col_type else None
        if type_name in ("numeric", "float4", "float8"):
            column_types.append(float)
        elif type_name in ("int2", "int4", "int8"):
            column_types.append(int)
        else:
            column_types.append(str)
    return column_types


# The types psql right-aligns (column_type_alignment in src/fe_utils/print.c).
RIGHT_ALIGNED_TYPES = frozenset(("int2", "int4", "int8", "float4", "float8", "numeric", "oid", "xid", "xid8", "cid", "money"))


def column_alignments_of(cur):
    """tabulate's colalign for ``cur``: numbers to the right, the rest to the left, as psql does."""
    alignments = []
    for d in cur.description:
        col_type = cur.adapters.types.get(d.type_code)
        # The registry answers an array's oid with its element type: bigint[] is not a number.
        number = col_type is not None and col_type.oid == d.type_code and col_type.name in RIGHT_ALIGNED_TYPES
        alignments.append("right" if number else "left")
    return alignments


def format_output(title, cur, headers, status, settings, explain_mode=False, failed=False):
    output: Any = []
    expanded = settings.expanded or settings.table_format == "vertical"
    if settings.tuples_only:
        table_format = "plain"
    elif settings.expanded:
        table_format = "vertical"
    else:
        table_format = settings.table_format
    max_width = settings.max_width
    case_function = settings.case_function
    if explain_mode:
        formatter = ExplainOutputFormatter(max_width or 100, summary=settings.explain_summary)
    else:
        formatter = TabularOutputFormatter(format_name=table_format)

    def format_array(val):
        if val is None:
            return settings.missingval
        if not isinstance(val, list):
            return val
        return "{" + ",".join(str(format_array(e)) for e in val) + "}"

    def format_arrays(data, headers, **_):
        # New rows: the cursor's are tuples when no preprocessor ran before.
        data = [[format_array(val) if isinstance(val, list) else val for val in row] for row in data]

        return data, headers

    def format_status(cur, status):
        # redshift does not return rowcount as part of status.
        # See https://github.com/dbcli/pgcli/issues/1320
        if cur and hasattr(cur, "rowcount") and cur.rowcount is not None:
            if status and not status.endswith(str(cur.rowcount)):
                status += " %s" % cur.rowcount
        return status

    output_kwargs = {
        "sep_title": "RECORD {n}",
        "sep_character": "-",
        "sep_length": (1, 25),
        "missing_value": settings.missingval,
        "integer_format": settings.dcmlfmt,
        "float_format": settings.floatfmt,
        "column_date_formats": settings.column_date_formats,
        "preprocessors": (format_numbers, format_arrays),
        "disable_numparse": True,
        "preserve_whitespace": True,
        "style": settings.style_output,
        "max_field_width": settings.max_field_width,
    }
    if not settings.floatfmt:
        # Not align_decimals: with the column types known it padded every
        # float/numeric value, csv and tsv cells included, and crashed with -t
        # (no headers). Numbers are right-aligned instead, like psql.
        # format_arrays stays: without it arrays printed as Python lists.
        output_kwargs["preprocessors"] = (format_arrays,)

    if settings.column_date_formats:
        output_kwargs["preprocessors"] += (format_timestamps,)

    if table_format == "csv":
        # The default CSV dialect is "excel" which is not handling newline values correctly
        # Nevertheless, we want to keep on using "excel" on Windows since it uses '\r\n'
        # as the line terminator
        # https://github.com/dbcli/pgcli/issues/1102
        dialect = "excel" if platform.system() == "Windows" else "unix"
        output_kwargs["dialect"] = dialect

    if title and not settings.tuples_only:  # Only print the title if it's not None.
        output.append(title)

    if cur:
        headers = [] if settings.tuples_only else [case_function(x) for x in headers]
        # The types come from the cursor, which list(cur) below turns into plain
        # rows. Left to infer them from the values, cli_helpers files float and
        # Decimal alike under Decimal, which format_numbers does not treat as a
        # number: the float format never applied.
        column_types = column_types_of(cur) if hasattr(cur, "description") else None
        colalign = column_alignments_of(cur) if hasattr(cur, "description") and cur.description else None
        if max_width is not None:
            cur = list(cur)

        formatted = formatter.format_output(cur, headers, column_types=column_types, colalign=colalign, **output_kwargs)
        if isinstance(formatted, str):
            formatted = iter(formatted.splitlines())
        first_line = next(formatted)
        formatted = itertools.chain([first_line], formatted)
        if not explain_mode and not expanded and max_width and len(strip_ansi(first_line)) > max_width and headers:
            formatted = formatter.format_output(
                cur,
                headers,
                format_name="vertical",
                column_types=column_types,
                **output_kwargs,
            )
            if isinstance(formatted, str):
                formatted = iter(formatted.splitlines())

        output = itertools.chain(output, formatted)

    # Only print the status if it's not None and not suppressed. The status of
    # a failed statement is its error message, which --no-status must not hide.
    if status and (failed or (settings.show_status and not settings.tuples_only)):
        output = itertools.chain(output, [format_status(cur, status)])

    return output


def service_file_paths():
    """Return the service files libpq reads, in order: the per-user file, then the system one."""
    paths: list[str] = []
    user_file = os.getenv("PGSERVICEFILE")
    appdata = os.getenv("APPDATA")
    sysconfdir = os.getenv("PGSYSCONFDIR")
    if user_file:
        paths.append(user_file)
    elif platform.system() == "Windows":
        if appdata:
            paths.append(os.path.join(appdata, "postgresql", ".pg_service.conf"))
    else:
        paths.append(os.path.expanduser("~/.pg_service.conf"))
    if sysconfdir:
        paths.append(os.path.join(sysconfdir, "pg_service.conf"))
    return paths


def _read_service_file(service_file):
    with open(service_file, newline="") as f:
        skipped_lines = skip_initial_comment(f)
        # libpq takes everything after the "=" literally: "#" only starts a
        # comment at the beginning of a line, quotes and commas are part of the
        # value, and only trailing whitespace is trimmed. ConfigObj would strip
        # inline "# ..." as a comment, unquote 'x', and turn "a,b" into a list,
        # silently mangling passwords. See parseServiceFile() in
        # src/interfaces/libpq/fe-connect.c.
        service_file_config = ConfigParser(
            interpolation=None,
            delimiters=("=",),
            comment_prefixes=("#",),
            inline_comment_prefixes=None,
        )
        try:
            service_file_config.read_file(
                itertools.chain(itertools.repeat("\n", skipped_lines), f),
                source=service_file,
            )
        except configparser.Error as err:
            # The blank lines fed in above keep ConfigParser's line numbers
            # aligned with the real file, so report the first one it choked on.
            errors = getattr(err, "errors", None)
            line_number = errors[0][0] if errors else 0
            raise ParseError(str(err), line_number=line_number) from err
    return service_file_config


def parse_service_info(service):
    service = service or os.getenv("PGSERVICE")
    # Like libpq: the per-user file first, then the system one if the service
    # is not in it (upstream #1658).
    service_files = service_file_paths()
    for service_file in service_files:
        if not service or not os.path.exists(service_file):
            continue
        service_file_config = _read_service_file(service_file)
        if service in service_file_config:
            service_conf = dict(service_file_config[service])
            _warn_on_inline_comments(service, service_conf, service_file)
            return service_conf, service_file
    return None, " or ".join(service_files) or "any service file"


def _warn_on_inline_comments(service, service_conf, service_file):
    """Warn about values that look like they carry an end-of-line comment.

    pg_service.conf has no inline comments, unlike postgresql.conf, so
    ``port=5432 # prod`` makes libpq report `invalid integer value
    "5432 # prod"`, which does not mention comments at all. Values really
    containing " #" are legal, hence a warning rather than an error.
    """
    for key, value in service_conf.items():
        if isinstance(value, str) and " #" in value:
            click.secho(
                f'Warning: in {service_file}, service "{service}" has '
                f'{key}={value!r}. pg_service.conf has no end-of-line comments: '
                '"#" only starts a comment at the beginning of a line, so this '
                "is used as the literal value.",
                err=True,
                fg="yellow",
            )


def duration_in_words(duration_in_seconds: float) -> str:
    if not duration_in_seconds:
        return "0 seconds"
    components = []
    hours, remainder = divmod(duration_in_seconds, 3600)
    if hours > 1:
        components.append(f"{int(hours)} hours")
    elif hours == 1:
        components.append("1 hour")
    minutes, seconds = divmod(remainder, 60)
    if minutes > 1:
        components.append(f"{int(minutes)} minutes")
    elif minutes == 1:
        components.append("1 minute")
    if seconds >= 2:
        components.append(f"{int(seconds)} seconds")
    elif seconds >= 1:
        components.append("1 second")
    elif seconds:
        components.append(f"{round(seconds, 3)} second")
    return " ".join(components)


if __name__ == "__main__":
    cli()
