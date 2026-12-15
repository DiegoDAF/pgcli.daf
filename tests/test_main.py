import logging
import os
import pathlib
import stat
import platform
import re
import tempfile
import datetime
from unittest import mock
from unittest.mock import patch

import click
import pytest
from click.testing import CliRunner

try:
    import setproctitle
except ImportError:
    setproctitle = None

from configobj import ParseError
from pgcli.main import (
    cli,
    obfuscate_process_password,
    duration_in_words,
    format_output,
    get_connect_timeout,
    parse_service_info,
    notify_callback,
    PGCli,
    MetaQuery,
    OutputSettings,
    COLOR_CODE_REGEX,
)
from pgcli.pgexecute import PGExecute
from psycopg.errors import AmbiguousFunction
from psycopg.pq import TransactionStatus
from pgspecial.main import PAGER_OFF, PAGER_LONG_OUTPUT, PAGER_ALWAYS
from psycopg.conninfo import conninfo_to_dict
from utils import POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_PORT, POSTGRES_USER, dbtest, run, posix_only
from pgcli.main import plaintext_warning, ssl_banner
from collections import namedtuple


@pytest.fixture(autouse=True)
def _restore_pg_environment():
    # A few tests here set PGSERVICEFILE or delete PGPASSWORD straight in
    # os.environ (the service-file tests, test_pg_service_file); the suite
    # used to hand its caller a changed environment. Put both back.
    saved = {name: os.environ.get(name) for name in ("PGSERVICEFILE", "PGPASSWORD")}
    yield
    for name, value in saved.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


@pytest.mark.skipif(platform.system() == "Windows", reason="Not applicable in windows")
@pytest.mark.skipif(not setproctitle, reason="setproctitle not available")
def test_obfuscate_process_password():
    # Verify setproctitle works in this process state (other tests using
    # subprocess or Click runners can corrupt the process argv buffer,
    # making setproctitle silently fail to set/get titles)
    setproctitle.setproctitle("pgcli_test_canary")
    if setproctitle.getproctitle() != "pgcli_test_canary":
        pytest.skip("setproctitle not functional (process argv buffer corrupted by prior tests)")

    original_title = setproctitle.getproctitle()

    setproctitle.setproctitle("pgcli user=root password=secret host=localhost")
    obfuscate_process_password()
    title = setproctitle.getproctitle()
    expected = "pgcli user=root password=xxxx host=localhost"
    assert title == expected

    setproctitle.setproctitle("pgcli user=root password=top secret host=localhost")
    obfuscate_process_password()
    title = setproctitle.getproctitle()
    expected = "pgcli user=root password=xxxx host=localhost"
    assert title == expected

    setproctitle.setproctitle("pgcli user=root password=top secret")
    obfuscate_process_password()
    title = setproctitle.getproctitle()
    expected = "pgcli user=root password=xxxx"
    assert title == expected

    setproctitle.setproctitle("pgcli postgres://root:secret@localhost/db")
    obfuscate_process_password()
    title = setproctitle.getproctitle()
    expected = "pgcli postgres://root:xxxx@localhost/db"
    assert title == expected

    setproctitle.setproctitle(original_title)


def test_format_output():
    settings = OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g")
    results = format_output("Title", [("abc", "def")], ["head1", "head2"], "test status", settings)
    expected = [
        "Title",
        "+-------+-------+",
        "| head1 | head2 |",
        "|-------+-------|",
        "| abc   | def   |",
        "+-------+-------+",
        "test status",
    ]
    assert list(results) == expected


def test_column_date_formats():
    settings = OutputSettings(
        table_format="psql",
        column_date_formats={
            "date_col": "%Y-%m-%d",
            "datetime_col": "%I:%M:%S %m/%d/%y",
        },
    )
    data = [
        ("name1", "2024-12-13T18:32:22", "2024-12-13T19:32:22", "2024-12-13T20:32:22"),
        ("name2", "2025-02-13T02:32:22", "2025-02-13T02:32:22", "2025-02-13T02:32:22"),
    ]
    headers = ["name", "date_col", "datetime_col", "unchanged_col"]

    results = format_output("Title", data, headers, "test status", settings)
    expected = [
        "Title",
        "+-------+------------+-------------------+---------------------+",
        "| name  | date_col   | datetime_col      | unchanged_col       |",
        "|-------+------------+-------------------+---------------------|",
        "| name1 | 2024-12-13 | 07:32:22 12/13/24 | 2024-12-13T20:32:22 |",
        "| name2 | 2025-02-13 | 02:32:22 02/13/25 | 2025-02-13T02:32:22 |",
        "+-------+------------+-------------------+---------------------+",
        "test status",
    ]
    assert list(results) == expected


def test_no_column_date_formats():
    """Test that not setting any column date formats returns unaltered datetime columns"""
    settings = OutputSettings(table_format="psql")
    data = [
        ("name1", "2024-12-13T18:32:22", "2024-12-13T19:32:22", "2024-12-13T20:32:22"),
        ("name2", "2025-02-13T02:32:22", "2025-02-13T02:32:22", "2025-02-13T02:32:22"),
    ]
    headers = ["name", "date_col", "datetime_col", "unchanged_col"]

    results = format_output("Title", data, headers, "test status", settings)
    expected = [
        "Title",
        "+-------+---------------------+---------------------+---------------------+",
        "| name  | date_col            | datetime_col        | unchanged_col       |",
        "|-------+---------------------+---------------------+---------------------|",
        "| name1 | 2024-12-13T18:32:22 | 2024-12-13T19:32:22 | 2024-12-13T20:32:22 |",
        "| name2 | 2025-02-13T02:32:22 | 2025-02-13T02:32:22 | 2025-02-13T02:32:22 |",
        "+-------+---------------------+---------------------+---------------------+",
        "test status",
    ]
    assert list(results) == expected


def test_format_output_truncate_on():
    settings = OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g", max_field_width=10)
    results = format_output(
        None,
        [("first field value", "second field value")],
        ["head1", "head2"],
        None,
        settings,
    )
    expected = [
        "+------------+------------+",
        "| head1      | head2      |",
        "|------------+------------|",
        "| first f... | second ... |",
        "+------------+------------+",
    ]
    assert list(results) == expected


def test_format_output_truncate_off():
    settings = OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g", max_field_width=None)
    long_field_value = ("first field " * 100).strip()
    results = format_output(None, [(long_field_value,)], ["head1"], None, settings)
    lines = list(results)
    assert lines[3] == f"| {long_field_value} |"


@dbtest
def test_format_array_output(executor):
    statement = """
    SELECT
        array[1, 2, 3]::bigint[] as bigint_array,
        '{{1,2},{3,4}}'::numeric[] as nested_numeric_array,
        '{å,魚,текст}'::text[] as 配列
    UNION ALL
    SELECT '{}', NULL, array[NULL]
    """
    results = run(executor, statement)
    expected = [
        "+--------------+----------------------+--------------+",
        "| bigint_array | nested_numeric_array | 配列         |",
        "|--------------+----------------------+--------------|",
        "| {1,2,3}      | {{1,2},{3,4}}        | {å,魚,текст} |",
        "| {}           | <null>               | {<null>}     |",
        "+--------------+----------------------+--------------+",
        "SELECT 2",
    ]
    assert list(results) == expected


@dbtest
def test_format_array_output_expanded(executor):
    statement = """
    SELECT
        array[1, 2, 3]::bigint[] as bigint_array,
        '{{1,2},{3,4}}'::numeric[] as nested_numeric_array,
        '{å,魚,текст}'::text[] as 配列
    UNION ALL
    SELECT '{}', NULL, array[NULL]
    """
    results = run(executor, statement, expanded=True)
    # 配列 is two wide characters: its padding counts display width (cli_helpers 2.15.2+).
    expected = [
        "-[ RECORD 1 ]-------------------------",
        "bigint_array         | {1,2,3}",
        "nested_numeric_array | {{1,2},{3,4}}",
        "配列                 | {å,魚,текст}",
        "-[ RECORD 2 ]-------------------------",
        "bigint_array         | {}",
        "nested_numeric_array | <null>",
        "配列                 | {<null>}",
        "SELECT 2",
    ]
    assert "\n".join(results) == "\n".join(expected)


def test_format_output_auto_expand():
    settings = OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g", max_width=100)
    table_results = format_output("Title", [("abc", "def")], ["head1", "head2"], "test status", settings)
    table = [
        "Title",
        "+-------+-------+",
        "| head1 | head2 |",
        "|-------+-------|",
        "| abc   | def   |",
        "+-------+-------+",
        "test status",
    ]
    assert list(table_results) == table
    expanded_results = format_output(
        "Title",
        [("abc", "def")],
        ["head1", "head2"],
        "test status",
        settings._replace(max_width=1),
    )
    expanded = [
        "Title",
        "-[ RECORD 1 ]-------------------------",
        "head1 | abc",
        "head2 | def",
        "test status",
    ]
    assert "\n".join(expanded_results) == "\n".join(expanded)


@dbtest
def test_format_output_applies_the_float_format_to_float_and_numeric_columns(executor):
    # Left to infer the types from the values, cli_helpers files float and
    # Decimal alike under Decimal, which format_numbers skips: the float format
    # of [data_formats] never applied. The types now come from the cursor.
    with executor.conn.cursor() as cur:
        cur.execute("select 1234567::int4 as i, 123456.78::float8 as f, 123456.78::numeric as n")
        settings = OutputSettings(table_format="psql", dcmlfmt=",", floatfmt=",.2f")
        output = "\n".join(format_output(None, cur, ["i", "f", "n"], "SELECT 1", settings))
    assert "1,234,567" in output
    assert output.count("123,456.78") == 2


@dbtest
def test_format_output_formats_numbers_in_the_auto_vertical_fallback_too(executor):
    with executor.conn.cursor() as cur:
        cur.execute("select 1234567::int4 as i, 123456.78::float8 as f")
        settings = OutputSettings(table_format="psql", dcmlfmt=",", floatfmt=",.2f", max_width=5)
        output = "\n".join(format_output(None, cur, ["i", "f"], "SELECT 1", settings))
    assert "RECORD 1" in output and "1,234,567" in output and "123,456.78" in output


_NUMBERS_AND_TEXT = "select n, n::float8 as f, n::int as i, 12345::oid as o, 'x' as t from (values (1.5), (123.456)) as v(n) order by 1"


@dbtest
def test_format_output_right_aligns_number_columns_like_psql(executor):
    # psql right-aligns int, float, numeric, oid, xid, cid and money columns
    # (column_type_alignment in src/fe_utils/print.c) and left-aligns the rest.
    with executor.conn.cursor() as cur:
        cur.execute(_NUMBERS_AND_TEXT)
        lines = list(format_output(None, cur, ["n", "f", "i", "o", "t"], "SELECT 2", OutputSettings(table_format="psql")))
    assert lines[3] == "|     1.5 |     1.5 |   2 | 12345 | x |"
    assert lines[4] == "| 123.456 | 123.456 | 123 | 12345 | x |"


@dbtest
def test_format_output_keeps_number_arrays_left_aligned_like_psql(executor):
    # psycopg's type registry answers an array oid with the element type.
    with executor.conn.cursor() as cur:
        cur.execute("select array[1, 22]::bigint[] as a, 7::bigint as b union all select array[333]::bigint[], 1234")
        lines = list(format_output(None, cur, ["a", "b"], "SELECT 2", OutputSettings(table_format="psql")))
    assert lines[3:5] == ["| {1,22} |    7 |", "| {333}  | 1234 |"]


@dbtest
def test_format_output_shows_arrays_like_postgres_with_the_default_formats(executor):
    # Without a float format (the default) the preprocessors were replaced
    # wholesale, format_arrays included: arrays printed as Python lists,
    # ['a', 'b'] and [Decimal('1.5'), Decimal('2')].
    with executor.conn.cursor() as cur:
        cur.execute("select array['a', 'b'] as t, '{}'::text[] as e, array[1.5, 2]::numeric[] as n")
        lines = list(format_output(None, cur, ["t", "e", "n"], "SELECT 1", OutputSettings(table_format="psql")))
    assert lines[3] == "| {a,b} | {} | {1.5,2} |"


@dbtest
@pytest.mark.parametrize("table_format", ["csv", "tsv"])
def test_format_output_does_not_pad_numbers_in_delimited_output(executor, table_format):
    # align_decimals, active once the column types were known, padded every
    # float/numeric value: "  1.5" in a csv file.
    with executor.conn.cursor() as cur:
        cur.execute(_NUMBERS_AND_TEXT)
        lines = list(format_output(None, cur, ["n", "f", "i", "o", "t"], "SELECT 2", OutputSettings(table_format=table_format)))
    sep = "," if table_format == "csv" else "\t"
    assert lines[1].replace('"', "") == sep.join(["1.5", "1.5", "2", "12345", "x"])


@dbtest
def test_format_output_tuples_only_with_a_numeric_column(executor):
    # -t drops the headers, and align_decimals sized its work from them:
    # IndexError, "list index out of range", for any float or numeric column.
    with executor.conn.cursor() as cur:
        cur.execute(_NUMBERS_AND_TEXT)
        lines = list(format_output(None, cur, ["n", "f", "i", "o", "t"], "SELECT 2", OutputSettings(table_format="psql", tuples_only=True)))
    assert lines == ["    1.5      1.5    2  12345  x", "123.456  123.456  123  12345  x"]


def test_column_types_of_keeps_one_entry_per_column():
    # A numeric column used to add two entries (float, then str from the
    # fall-through), shifting the type of every column after it; the integer
    # format then skipped the ints that followed a numeric.
    from types import SimpleNamespace

    from pgcli.main import column_types_of

    names = {1700: "numeric", 23: "int4", 25: "text", 701: "float8"}
    cur = mock.Mock()
    cur.description = [SimpleNamespace(type_code=code) for code in (1700, 23, 25, 701, 9999)]
    cur.adapters.types.get.side_effect = lambda code: SimpleNamespace(name=names[code]) if code in names else None
    assert column_types_of(cur) == [float, int, str, float, str]


termsize = namedtuple("termsize", ["rows", "columns"])
test_line = "-" * 10
test_data = [
    (10, 10, "\n".join([test_line] * 7)),
    (10, 10, "\n".join([test_line] * 6)),
    (10, 10, "\n".join([test_line] * 5)),
    (10, 10, "-" * 11),
    (10, 10, "-" * 10),
    (10, 10, "-" * 9),
]

# 4 lines are reserved at the bottom of the terminal for pgcli's prompt
use_pager_when_on = [True, True, False, True, False, False]

# Can be replaced with pytest.param once we can upgrade pytest after Python 3.4 goes EOL
test_ids = [
    "Output longer than terminal height",
    "Output equal to terminal height",
    "Output shorter than terminal height",
    "Output longer than terminal width",
    "Output equal to terminal width",
    "Output shorter than terminal width",
]


@pytest.fixture
def pset_pager_mocks():
    cli = PGCli()
    cli.watch_command = None
    with (
        mock.patch("pgcli.main.click.echo") as mock_echo,
        mock.patch("pgcli.main.click.echo_via_pager") as mock_echo_via_pager,
        mock.patch.object(cli, "prompt_app") as mock_app,
    ):
        yield cli, mock_echo, mock_echo_via_pager, mock_app


@pytest.mark.parametrize("term_height,term_width,text", test_data, ids=test_ids)
def test_pset_pager_off(term_height, term_width, text, pset_pager_mocks):
    cli, mock_echo, mock_echo_via_pager, mock_cli = pset_pager_mocks
    mock_cli.output.get_size.return_value = termsize(rows=term_height, columns=term_width)

    with mock.patch.object(cli.pgspecial, "pager_config", PAGER_OFF):
        cli.echo_via_pager(text)

    mock_echo.assert_called()
    mock_echo_via_pager.assert_not_called()


@pytest.mark.parametrize("term_height,term_width,text", test_data, ids=test_ids)
def test_pset_pager_always(term_height, term_width, text, pset_pager_mocks):
    cli, mock_echo, mock_echo_via_pager, mock_cli = pset_pager_mocks
    mock_cli.output.get_size.return_value = termsize(rows=term_height, columns=term_width)

    with mock.patch.object(cli.pgspecial, "pager_config", PAGER_ALWAYS):
        cli.echo_via_pager(text)

    mock_echo.assert_not_called()
    mock_echo_via_pager.assert_called()


pager_on_test_data = [l + (r,) for l, r in zip(test_data, use_pager_when_on)]


@pytest.mark.parametrize("term_height,term_width,text,use_pager", pager_on_test_data, ids=test_ids)
def test_pset_pager_on(term_height, term_width, text, use_pager, pset_pager_mocks):
    cli, mock_echo, mock_echo_via_pager, mock_cli = pset_pager_mocks
    mock_cli.output.get_size.return_value = termsize(rows=term_height, columns=term_width)

    with mock.patch.object(cli.pgspecial, "pager_config", PAGER_LONG_OUTPUT):
        cli.echo_via_pager(text)

    if use_pager:
        mock_echo.assert_not_called()
        mock_echo_via_pager.assert_called()
    else:
        mock_echo_via_pager.assert_not_called()
        mock_echo.assert_called()


def test_unknown_sql_ascii_fallback_encoding_falls_back_to_latin1(tmpdir, capsys):
    rcfile = tmpdir.join("rcfile")
    rcfile.write("[main]\nsql_ascii_fallback_encoding = no-such-codec\n")
    cli = PGCli(pgclirc_file=str(rcfile))
    assert cli.sql_ascii_fallback_encoding == "latin-1"
    assert "no-such-codec" in capsys.readouterr().err


@dbtest
def test_sql_ascii_fallback_encoding_reaches_the_executor(tmpdir, executor):
    from utils import POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_PORT, POSTGRES_USER

    rcfile = tmpdir.join("rcfile")
    rcfile.write("[main]\nsql_ascii_fallback_encoding = cp1252\n")
    cli = PGCli(pgclirc_file=str(rcfile))
    cli.connect(database="_test_db", host=POSTGRES_HOST, user=POSTGRES_USER, port=POSTGRES_PORT, passwd=POSTGRES_PASSWORD)
    try:
        assert cli.pgexecute.sql_ascii_fallback_encoding == "cp1252"
    finally:
        cli.pgexecute.conn.close()


def _fake_two_statement_run():
    """Mimic pgexecute.run() yielding one result per statement."""
    yield (None, [("2024",)], ["now"], "SELECT 1", "select now()", True, False)
    yield (None, [("ok",)], ["pg_sleep"], "SELECT 1", "select pg_sleep(1)", True, False)


def test_stream_results_echoes_each_statement_inline(tmpdir):
    """With stream_results=True each statement result is echoed live and the
    buffered pager dump is skipped."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.stream_results = True
    cli.pgexecute = mock.Mock()
    cli.pgexecute.run.return_value = _fake_two_statement_run()

    with (
        mock.patch("pgcli.main.click.echo") as mock_echo,
        mock.patch.object(cli, "echo_via_pager") as mock_pager,
        mock.patch.object(cli, "_should_limit_output", return_value=False),
    ):
        cli.execute_command("select now(); select pg_sleep(1)")

    # One inline echo per statement, nothing dumped through the pager.
    assert mock_echo.call_count == 2
    mock_pager.assert_not_called()


@dbtest
def test_streamed_results_reach_the_log_file(executor, tmpdir, capsys):
    # format_output() is lazy: echoing it live used to exhaust it, so the
    # buffered copy the log file is written from came out empty.
    log = tmpdir.join("session.log")
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    cli.stream_results = True
    cli.log_file = str(log)
    with mock.patch.object(cli, "echo_via_pager") as mock_pager:
        cli.execute_command("select 424242 as marker")

    logged = log.read().split("select 424242 as marker", 1)[1]
    assert "424242" in logged
    # Still shown once on screen, live, and not again through the pager.
    assert capsys.readouterr().out.count("424242") == 1
    mock_pager.assert_not_called()


@dbtest
def test_restrict_in_a_pasted_batch_blocks_the_meta_commands_after_it(executor, tmpdir):
    # psql applies \\restrict line by line; pgcli read the token once per
    # submission, so a pasted dump's later meta-commands still ran.
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    output, _ = cli._evaluate_command("\\restrict k2\nselect 1;\n\\echo SHOULD_NOT_RUN\n")
    assert cli.restrict_token == "k2"
    assert not any(line == "SHOULD_NOT_RUN" for line in output)
    assert any("Restricted mode active" in line for line in output)


@dbtest
def test_a_pasted_dump_with_restrict_and_unrestrict_round_trips(executor, tmpdir):
    # pg_dump wraps its output in \\restrict KEY ... \\unrestrict KEY. The key
    # used to swallow the next line, so the closing \\unrestrict never matched
    # and the session stayed restricted.
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    output, _ = cli._evaluate_command("\\restrict K9\nselect 1;\n\\echo SHOULD_NOT_RUN\n\\unrestrict K9\n")
    assert not any(line == "SHOULD_NOT_RUN" for line in output)
    assert cli.restrict_token is None


@dbtest
def test_a_meta_command_ends_at_its_line(executor, tmpdir):
    # psql's rule: the SQL on the next line is a statement of its own, not
    # more arguments for the backslash command.
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    output, _ = cli._evaluate_command("\\echo marker\nselect 40 + 2 as answer;\n")
    assert "marker" in output
    assert any("42" in line for line in output)


@dbtest
def test_ns_still_saves_a_multi_line_query(executor, tmpdir):
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    cli._evaluate_command("\\ns two_lines select 1\n+ 1\n")
    from pgspecial.namedqueries import NamedQueries

    assert NamedQueries.instance.get("two_lines") == "select 1\n+ 1"


def test_no_stream_buffers_results_to_pager(tmpdir):
    """Default behavior (stream_results=False): nothing is echoed live, all
    output is dumped once through the pager."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    assert cli.stream_results is False  # default from packaged pgclirc
    cli.pgexecute = mock.Mock()
    cli.pgexecute.run.return_value = _fake_two_statement_run()

    with (
        mock.patch("pgcli.main.click.echo") as mock_echo,
        mock.patch.object(cli, "echo_via_pager") as mock_pager,
        mock.patch.object(cli, "_should_limit_output", return_value=False),
    ):
        cli.execute_command("select now(); select pg_sleep(1)")

    mock_echo.assert_not_called()
    mock_pager.assert_called_once()


def test_stream_results_disabled_when_output_file_set(tmpdir):
    """stream_results must not echo to stdout when output is redirected to a
    file (`-o`/`\\o`); the buffered output is returned for the file writer."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.stream_results = True
    cli.output_file = str(tmpdir.join("out.txt"))
    cli.pgexecute = mock.Mock()
    cli.pgexecute.run.return_value = _fake_two_statement_run()

    with (
        mock.patch("pgcli.main.click.echo") as mock_echo,
        mock.patch.object(cli, "_should_limit_output", return_value=False),
    ):
        output, _ = cli._evaluate_command("select now(); select pg_sleep(1)")

    # No live echo: streaming is suppressed when redirecting to a file.
    mock_echo.assert_not_called()
    # Output is buffered/returned instead, so the file writer can persist it.
    assert output


@pytest.mark.parametrize(
    "text,expected_length",
    [
        (
            "22200K .......\u001b[0m\u001b[91m... .......... ...\u001b[0m\u001b[91m.\u001b[0m\u001b[91m...... .........\u001b[0m\u001b[91m.\u001b[0m\u001b[91m \u001b[0m\u001b[91m.\u001b[0m\u001b[91m.\u001b[0m\u001b[91m.\u001b[0m\u001b[91m.\u001b[0m\u001b[91m...... 50% 28.6K 12m55s",  # noqa: E501
            78,
        ),
        ("=\u001b[m=", 2),
        ("-\u001b]23\u0007-", 2),
    ],
)
def test_color_pattern(text, expected_length):
    assert len(COLOR_CODE_REGEX.sub("", text)) == expected_length


@dbtest
def test_i_works(tmpdir, executor):
    sqlfile = tmpdir.join("test.sql")
    sqlfile.write("SELECT NOW()")
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgexecute=executor, pgclirc_file=rcfile)
    statement = r"\i {0}".format(sqlfile)
    run(executor, statement, pgspecial=cli.pgspecial)


def test_change_directory(tmp_path, monkeypatch):
    cli = object.__new__(PGCli)
    target = tmp_path / "target"
    target.mkdir()
    monkeypatch.chdir(tmp_path)

    result = cli.change_directory(str(target))

    assert pathlib.Path.cwd() == target
    assert result[0][3] == str(target)


def test_change_directory_reports_missing_path(tmp_path, monkeypatch):
    cli = object.__new__(PGCli)
    monkeypatch.chdir(tmp_path)

    result = cli.change_directory(str(tmp_path / "missing"))

    assert pathlib.Path.cwd() == tmp_path
    assert result[0][5:] == (False, True)
    assert "missing" in result[0][3]


@pytest.mark.parametrize("command", ["change_directory", "list_directory"])
def test_filesystem_commands_report_expanduser_errors(command):
    cli = object.__new__(PGCli)
    with mock.patch.object(pathlib.Path, "expanduser", side_effect=RuntimeError("unknown home")):
        result = getattr(cli, command)("~missing")

    assert result[0][3] == "unknown home"
    assert result[0][5:] == (False, True)


def test_list_directory(tmp_path):
    cli = object.__new__(PGCli)
    (tmp_path / "folder").mkdir()
    (tmp_path / "query.sql").write_text("select 1")

    result = cli.list_directory(str(tmp_path))

    assert result[0][3].splitlines() == [f"folder{os.sep}", "query.sql"]


def test_list_directory_reports_missing_path(tmp_path):
    cli = object.__new__(PGCli)

    result = cli.list_directory(str(tmp_path / "missing"))

    assert result[0][5:] == (False, True)
    assert "missing" in result[0][3]


@dbtest
def test_toggle_verbose_errors(executor):
    cli = PGCli(pgexecute=executor)

    cli._evaluate_command("\\v on")
    assert cli.verbose_errors
    output, _ = cli._evaluate_command("SELECT 1/0")
    assert "SQLSTATE" in output[0]

    cli._evaluate_command("\\v off")
    assert not cli.verbose_errors
    output, _ = cli._evaluate_command("SELECT 1/0")
    assert "SQLSTATE" not in output[0]

    cli._evaluate_command("\\v")
    assert cli.verbose_errors


@dbtest
def test_echo_works(executor):
    cli = PGCli(pgexecute=executor)
    statement = r"\echo asdf"
    result = run(executor, statement, pgspecial=cli.pgspecial)
    assert result == ["asdf"]


@dbtest
def test_qecho_works(executor):
    cli = PGCli(pgexecute=executor)
    statement = r"\qecho asdf"
    result = run(executor, statement, pgspecial=cli.pgspecial)
    assert result == ["asdf"]


def test_reload_named_queries():
    """Test \\nr command reloads named queries."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        # Create a config file with named queries
        config_file = os.path.join(tmpdir, "config")
        log_file = os.path.join(tmpdir, "pgcli.log")
        with open(config_file, "w") as f:
            f.write("[main]\n")
            f.write(f"log_file = {log_file}\n")
            f.write("[named queries]\n")
            f.write('query1 = "SELECT 1"\n')

        # Create namedqueries.d directory
        nq_dir = os.path.join(tmpdir, "namedqueries.d")
        os.makedirs(nq_dir)
        with open(os.path.join(nq_dir, "test.conf"), "w") as f:
            f.write('query2 = "SELECT 2"\n')

        cli = PGCli(pgclirc_file=config_file)

        # Run the reload command
        result = cli.reload_named_queries("")
        assert len(result) == 1
        assert "Reloaded" in result[0][3]
        assert "2 named queries" in result[0][3]

        # Add another query file and reload
        with open(os.path.join(nq_dir, "new.conf"), "w") as f:
            f.write('query3 = "SELECT 3"\n')

        result = cli.reload_named_queries("")
        assert "3 named queries" in result[0][3]


def test_edit_named_query():
    """Test \\ne edits/creates a named query via the external editor."""
    from pgspecial.namedqueries import NamedQueries

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        with open(config_file, "w") as f:
            f.write("[main]\n")
            f.write(f"log_file = {os.path.join(tmpdir, 'pgcli.log')}\n")

        cli = PGCli(pgclirc_file=config_file)

        # Create a new named query (editor returns SQL, no error).
        with mock.patch("pgcli.main.special.open_external_editor", return_value=("select 1", None)):
            out = cli.edit_named_query("foo")
        assert "Created" in out[0][3]
        assert NamedQueries.instance.get("foo") == "select 1"

        # Update the existing one.
        with mock.patch("pgcli.main.special.open_external_editor", return_value=("select 2", None)):
            out = cli.edit_named_query("foo")
        assert "Saved" in out[0][3]
        assert NamedQueries.instance.get("foo") == "select 2"

        # No changes -> not re-saved.
        with mock.patch("pgcli.main.special.open_external_editor", return_value=("select 2", None)):
            out = cli.edit_named_query("foo")
        assert "no changes" in out[0][3]

        # Empty editor result -> not saved, previous value kept.
        with mock.patch("pgcli.main.special.open_external_editor", return_value=("", None)):
            out = cli.edit_named_query("foo")
        assert "not saved" in out[0][3]
        assert NamedQueries.instance.get("foo") == "select 2"

        # Editor reported an error -> surfaced, nothing saved.
        with mock.patch("pgcli.main.special.open_external_editor", return_value=(None, "boom")):
            out = cli.edit_named_query("foo")
        assert out[0][3] == "boom"

        # Missing name -> usage message.
        out = cli.edit_named_query("")
        assert "Usage" in out[0][3]


def test_edit_named_query_overrides_include(tmpdir):
    """\\ne on a query that lives in namedqueries.d saves a copy to main config."""
    from pgspecial.namedqueries import NamedQueries

    config_file = str(tmpdir.join("config"))
    with open(config_file, "w") as f:
        f.write("[main]\n")
        f.write(f"log_file = {tmpdir.join('pgcli.log')}\n")
    nq_dir = tmpdir.mkdir("namedqueries.d")
    nq_dir.join("inc.conf").write('included = "select 100"\n')

    cli = PGCli(pgclirc_file=config_file)
    assert NamedQueries.instance.get("included") == "select 100"

    with mock.patch("pgcli.main.special.open_external_editor", return_value=("select 200", None)):
        out = cli.edit_named_query("included")
    assert "overrides" in out[0][3]
    assert NamedQueries.instance.get("included") == "select 200"


def test_restrict_mode_enter():
    """Test \\restrict command enters restricted mode."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        log_file = os.path.join(tmpdir, "pgcli.log")
        with open(config_file, "w") as f:
            f.write("[main]\n")
            f.write(f"log_file = {log_file}\n")

        cli = PGCli(pgclirc_file=config_file)
        assert cli.restrict_token is None

        # Enter restricted mode
        result = cli.enter_restrict_mode("test_token_abc123")
        assert result == [(None, None, None, None)]  # Silent success
        assert cli.restrict_token == "test_token_abc123"

        # Cannot enter again while already restricted
        result = cli.enter_restrict_mode("another_token")
        assert "Already in restricted mode" in result[0][3]


def test_restrict_mode_exit():
    """Test \\unrestrict command exits restricted mode."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        log_file = os.path.join(tmpdir, "pgcli.log")
        with open(config_file, "w") as f:
            f.write("[main]\n")
            f.write(f"log_file = {log_file}\n")

        cli = PGCli(pgclirc_file=config_file)

        # Cannot exit if not in restricted mode
        result = cli.exit_restrict_mode("any_token")
        assert "Not in restricted mode" in result[0][3]

        # Enter restricted mode first
        cli.enter_restrict_mode("correct_token")
        assert cli.restrict_token == "correct_token"

        # Wrong token should fail
        result = cli.exit_restrict_mode("wrong_token")
        assert "Token mismatch" in result[0][3]
        assert cli.restrict_token == "correct_token"  # Still restricted

        # Correct token should work
        result = cli.exit_restrict_mode("correct_token")
        assert result == [(None, None, None, None)]  # Silent success
        assert cli.restrict_token is None


def test_restrict_mode_requires_token():
    """Test \\restrict and \\unrestrict require token argument."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        log_file = os.path.join(tmpdir, "pgcli.log")
        with open(config_file, "w") as f:
            f.write("[main]\n")
            f.write(f"log_file = {log_file}\n")

        cli = PGCli(pgclirc_file=config_file)

        result = cli.enter_restrict_mode("")
        assert "requires a token" in result[0][3]

        result = cli.exit_restrict_mode("")
        assert "requires a token" in result[0][3]


def test_restrict_mode_blocks_meta_commands():
    """Test that meta-commands are blocked during restricted mode via pgexecute.run()."""
    from pgcli.pgexecute import PGExecute

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        log_file = os.path.join(tmpdir, "pgcli.log")
        with open(config_file, "w") as f:
            f.write("[main]\n")
            f.write(f"log_file = {log_file}\n")

        cli = PGCli(pgclirc_file=config_file)
        cli.enter_restrict_mode("secret_token")

        pgspecial = mock.MagicMock()

        # Meta-commands should be blocked before reaching pgspecial
        for cmd in ["\\d", "\\l", "\\dt", "\\i /tmp/evil.sql", "\\!", "\\e"]:
            # Call pgexecute.run() directly with a mock connection
            executor = mock.MagicMock(spec=PGExecute)
            executor.run = PGExecute.run.__get__(executor)
            executor.conn = mock.MagicMock()
            executor.reset_expanded = False
            result = list(executor.run(cmd, pgspecial=pgspecial, restrict_token="secret_token"))
            statuses = [r[3] for r in result if r[3]]
            assert any("Restricted mode active" in s for s in statuses), f"Expected '{cmd}' to be blocked in restricted mode"


def test_restrict_mode_allows_unrestrict_through():
    """Test that \\unrestrict passes through to pgspecial during restricted mode."""
    from pgcli.pgexecute import PGExecute

    pgspecial = mock.MagicMock()
    pgspecial.execute.return_value = iter([(None, None, None, "OK")])

    executor = mock.MagicMock(spec=PGExecute)
    executor.run = PGExecute.run.__get__(executor)
    executor.conn = mock.MagicMock()
    executor.reset_expanded = False

    result = list(executor.run("\\unrestrict my_token", pgspecial=pgspecial, restrict_token="secret"))
    # \unrestrict should NOT be blocked - it should reach pgspecial
    statuses = [r[3] for r in result if r[3]]
    assert not any("Restricted mode active" in s for s in statuses), "\\unrestrict should not be blocked in restricted mode"


def test_restrict_mode_allows_sql():
    """Test that regular SQL passes through during restricted mode."""
    from pgcli.pgexecute import PGExecute

    pgspecial = mock.MagicMock()
    from pgspecial.main import CommandNotFound

    pgspecial.execute.side_effect = CommandNotFound("not special")

    executor = mock.MagicMock(spec=PGExecute)
    executor.run = PGExecute.run.__get__(executor)
    executor.conn = mock.MagicMock()
    executor.reset_expanded = False
    executor.execute_normal_sql = mock.MagicMock(return_value=("title", [("1",)], ["?column?"], "SELECT 1"))

    result = list(executor.run("SELECT 1", pgspecial=pgspecial, restrict_token="secret"))
    statuses = [r[3] for r in result if r[3]]
    assert not any("Restricted mode active" in s for s in statuses), "Regular SQL should not be blocked in restricted mode"
    executor.execute_normal_sql.assert_called_once()


@dbtest
def test_logfile_works(executor):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        log_file = f"{tmpdir}/tempfile.log"
        cli = PGCli(pgexecute=executor, log_file=log_file)
        statement = r"\qecho hello!"
        cli.execute_command(statement)
        with open(log_file, "r") as f:
            log_contents = f.readlines()
        assert datetime.datetime.fromisoformat(log_contents[0].strip())
        assert log_contents[1].strip() == r"\qecho hello!"
        assert log_contents[2].strip() == "hello!"


def test_log_file_is_written_as_utf8(tmp_path):
    # The log records queries and errors, which can hold any character; the
    # locale encoding (e.g. cp1252 on Windows) cannot encode all of them.
    cli = PGCli()
    log_file = tmp_path / "pgcli.log"
    cli.config["main"]["log_file"] = str(log_file)
    cli.config["main"]["log_level"] = "DEBUG"
    root_logger = logging.getLogger("pgcli")
    handlers_before = list(root_logger.handlers)
    cli.initialize_logging()
    (handler,) = [h for h in root_logger.handlers if h not in handlers_before]
    try:
        assert handler.encoding == "utf-8"
        root_logger.debug("SELECT * FROM 注文明細")
        handler.flush()
        assert "SELECT * FROM 注文明細" in log_file.read_text(encoding="utf-8")
    finally:
        root_logger.removeHandler(handler)
        logging.getLogger("pgspecial").removeHandler(handler)
        handler.close()


@dbtest
def test_logfile_unwriteable_file(executor):
    cli = PGCli(pgexecute=executor)
    statement = r"\log-file forbidden.log"
    with mock.patch("builtins.open") as mock_open:
        mock_open.side_effect = PermissionError("[Errno 13] Permission denied: 'forbidden.log'")
        result = run(executor, statement, pgspecial=cli.pgspecial)
    assert result == ["[Errno 13] Permission denied: 'forbidden.log'\nLogfile capture disabled"]


@dbtest
def test_log_rotation_day_of_week(executor):
    """Test log rotation by day of week (Mon-Sun)"""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        # Mock config with day-of-week rotation
        config = {"main": {"log_file": "default", "log_rotation_mode": "day-of-week", "log_destination": tmpdir, "log_level": "INFO"}}

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor)
            cli.config = config
            cli.initialize_logging()

        # Check that log file has day-of-week naming (uses system locale)
        day_name = datetime.datetime.now().strftime("%a")
        expected_log = os.path.join(tmpdir, f"pgcli-{day_name}.log")

        assert os.path.exists(expected_log)


@dbtest
def test_log_rotation_day_of_month(executor):
    """Test log rotation by day of month (01-31)"""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        # Mock config with day-of-month rotation
        config = {"main": {"log_file": "default", "log_rotation_mode": "day-of-month", "log_destination": tmpdir, "log_level": "INFO"}}

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor)
            cli.config = config
            cli.initialize_logging()

        # Check that log file has day-of-month naming
        day_num = datetime.datetime.now().strftime("%d")
        expected_log = os.path.join(tmpdir, f"pgcli-{day_num}.log")

        assert os.path.exists(expected_log)


def _init_logging_with(executor, tmpdir, extra_main):
    """Run initialize_logging with a day-of-week rotation config + extras."""
    config = {
        "main": {
            "log_file": "default",
            "log_rotation_mode": "day-of-week",
            "log_destination": tmpdir,
            "log_level": "INFO",
            **extra_main,
        }
    }
    with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
        cli = PGCli(pgexecute=executor)
        cli.config = config
        cli.initialize_logging()
    day_name = datetime.datetime.now().strftime("%a")
    return os.path.join(tmpdir, f"pgcli-{day_name}.log")


@dbtest
def test_log_truncate_on_rotation_stale_file(executor):
    """With log_truncate_on_rotation on, a rotation file last written on a
    PREVIOUS day (last week's same-weekday slot) is truncated, not appended."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        day_name = datetime.datetime.now().strftime("%a")
        log_path = os.path.join(tmpdir, f"pgcli-{day_name}.log")
        with open(log_path, "w") as f:
            f.write("STALE CONTENT FROM LAST WEEK\n")
        week_ago = datetime.datetime.now() - datetime.timedelta(days=7)
        os.utime(log_path, (week_ago.timestamp(), week_ago.timestamp()))

        result = _init_logging_with(executor, tmpdir, {"log_truncate_on_rotation": "on"})

        assert result == log_path
        with open(log_path) as f:
            assert "STALE CONTENT" not in f.read()


@dbtest
def test_log_truncate_on_rotation_same_day_appends(executor):
    """Same-day reopens keep appending even with truncation enabled."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        day_name = datetime.datetime.now().strftime("%a")
        log_path = os.path.join(tmpdir, f"pgcli-{day_name}.log")
        with open(log_path, "w") as f:
            f.write("EARLIER SESSION TODAY\n")

        _init_logging_with(executor, tmpdir, {"log_truncate_on_rotation": "on"})

        with open(log_path) as f:
            assert "EARLIER SESSION TODAY" in f.read()


@dbtest
def test_log_truncate_on_rotation_default_off(executor):
    """Without the option (default off), stale files keep accumulating
    (backwards compatible behavior)."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        day_name = datetime.datetime.now().strftime("%a")
        log_path = os.path.join(tmpdir, f"pgcli-{day_name}.log")
        with open(log_path, "w") as f:
            f.write("STALE CONTENT FROM LAST WEEK\n")
        week_ago = datetime.datetime.now() - datetime.timedelta(days=7)
        os.utime(log_path, (week_ago.timestamp(), week_ago.timestamp()))

        _init_logging_with(executor, tmpdir, {})

        with open(log_path) as f:
            assert "STALE CONTENT" in f.read()


@dbtest
def test_log_rotation_date(executor):
    """Test log rotation by date (YYYYMMDD)"""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        # Mock config with date rotation
        config = {"main": {"log_file": "default", "log_rotation_mode": "date", "log_destination": tmpdir, "log_level": "INFO"}}

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor)
            cli.config = config
            cli.initialize_logging()

        # Check that log file has date naming
        date_str = datetime.datetime.now().strftime("%Y%m%d")
        expected_log = os.path.join(tmpdir, f"pgcli-{date_str}.log")

        assert os.path.exists(expected_log)


@dbtest
def test_log_rotation_none_backwards_compatible(executor):
    """Test that 'none' rotation mode maintains backwards compatibility"""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        # Mock config with no rotation (default)
        config = {"main": {"log_file": "default", "log_rotation_mode": "none", "log_destination": tmpdir, "log_level": "INFO"}}

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor)
            cli.config = config
            cli.initialize_logging()

        # Check that log file has standard naming (backwards compatible)
        expected_log = os.path.join(tmpdir, "pgcli.log")

        assert os.path.exists(expected_log)
        if os.name == "posix":
            # The log can carry every statement at DEBUG level: owner-only.
            assert stat.S_IMODE(os.stat(expected_log).st_mode) == 0o600


@dbtest
def test_log_destination_custom(executor):
    """Test custom log destination"""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        custom_log_dir = os.path.join(tmpdir, "custom_logs")
        os.makedirs(custom_log_dir)

        config = {"main": {"log_file": "default", "log_rotation_mode": "none", "log_destination": custom_log_dir, "log_level": "INFO"}}

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor)
            cli.config = config
            cli.initialize_logging()

        # Check that log file is in custom directory
        expected_log = os.path.join(custom_log_dir, "pgcli.log")

        assert os.path.exists(expected_log)


@pytest.mark.skipif(os.name != "posix", reason="file modes")
def test_the_query_log_file_is_private(tmpdir):
    # --log-file and \log-file hold every statement and every result. They
    # were created with the umask while history, the debug log and the config
    # are owner-only.
    old_umask = os.umask(0o022)
    try:
        log = tmpdir.join("queries.log")
        PGCli(pgclirc_file=str(tmpdir.join("rcfile")), log_file=str(log))
        assert stat.S_IMODE(os.stat(str(log)).st_mode) == 0o600

        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        later = tmpdir.join("later.log")
        cli.write_to_logfile(str(later))
        assert stat.S_IMODE(os.stat(str(later)).st_mode) == 0o600

        # An existing, wider file the user owns is tightened too, as the
        # history and the debug log are; documented, not accidental.
        shared = tmpdir.join("shared.log")
        shared.write("")
        os.chmod(str(shared), 0o644)
        cli.write_to_logfile(str(shared))
        assert stat.S_IMODE(os.stat(str(shared)).st_mode) == 0o600
    finally:
        os.umask(old_umask)


@dbtest
def test_watch_works(executor):
    cli = PGCli(pgexecute=executor)

    def run_with_watch(query, target_call_count=1, expected_output="", expected_timing=None):
        """
        :param query: Input to the CLI
        :param target_call_count: Number of times the user lets the command run before Ctrl-C
        :param expected_output: Substring expected to be found for each executed query
        :param expected_timing: value `time.sleep` expected to be called with on every invocation
        """
        with mock.patch.object(cli, "echo_via_pager") as mock_echo, mock.patch("pgcli.main.sleep") as mock_sleep:
            mock_sleep.side_effect = [None] * (target_call_count - 1) + [KeyboardInterrupt]
            cli.handle_watch_command(query)
        # Validate that sleep was called with the right timing
        for i in range(target_call_count - 1):
            assert mock_sleep.call_args_list[i][0][0] == expected_timing
        # Validate that the output of the query was expected
        assert mock_echo.call_count == target_call_count
        for i in range(target_call_count):
            assert expected_output in mock_echo.call_args_list[i][0][0]

    # With no history, it errors.
    with mock.patch("pgcli.main.click.secho") as mock_secho:
        cli.handle_watch_command(r"\watch 2")
    mock_secho.assert_called()
    assert r"\watch cannot be used with an empty query" in mock_secho.call_args_list[0][0][0]

    # Usage 1: Run a query and then re-run it with \watch across two prompts.
    run_with_watch("SELECT 111", expected_output="111")
    run_with_watch("\\watch 10", target_call_count=2, expected_output="111", expected_timing=10)

    # Usage 2: Run a query and \watch via the same prompt.
    run_with_watch(
        "SELECT 222; \\watch 4",
        target_call_count=3,
        expected_output="222",
        expected_timing=4,
    )

    # Usage 3: Re-run the last watched command with a new timing
    run_with_watch("\\watch 5", target_call_count=4, expected_output="222", expected_timing=5)


@dbtest
def test_execute_statements_runs_a_pasted_markdown_block(executor):
    """The unit tests cover strip_markdown() itself; this one covers the wiring,
    so removing the call from _execute_statements cannot pass unnoticed."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("```sql\nselect 111;\n```")
    assert ok is True
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert len(outputs) == 1 and "111" in outputs[0]


@dbtest
def test_execute_statements_reports_what_it_removed(executor, capsys):
    """Running something other than what was pasted must never be silent."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager"):
        cli._execute_statements("Here you go:\n\n```sql\nselect 111;\n```")
    assert "removed" in capsys.readouterr().err


@dbtest
def test_execute_statements_leaves_plain_sql_alone(executor, capsys):
    """The common case: no fence, nothing removed, nothing said."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("select 111;")
    assert ok is True
    assert "111" in [c[0][0] for c in mock_echo.call_args_list][0]
    assert "removed" not in capsys.readouterr().err


@dbtest
def test_execute_statements_splits_a_block(executor):
    """A multi-statement block runs one statement at a time, like psql -f."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("select 111;\nselect 222;")
    assert ok is True
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert len(outputs) == 2
    assert "111" in outputs[0] and "222" not in outputs[0]
    assert "222" in outputs[1] and "111" not in outputs[1]


@dbtest
def test_execute_statements_watch_repeats_only_its_own_statement(executor):
    r"""Regression: \watch at the end of a file repeated the WHOLE file."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo, mock.patch("pgcli.main.sleep") as mock_sleep:
        mock_sleep.side_effect = [None, KeyboardInterrupt]
        cli._execute_statements("select 111;\nselect 222; \\watch 4")
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    # select 111 once, then select 222 repeated by \watch until the Ctrl-C.
    assert "111" in outputs[0]
    for out in outputs[1:]:
        assert "222" in out
        assert "111" not in out, "\\watch repeated the whole block, not just its statement"
    assert mock_sleep.call_args_list[0][0][0] == 4


@dbtest
def test_execute_statements_bare_watch_uses_previous_statement(executor):
    r"""A \watch alone on its line picks up the statement before it."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo, mock.patch("pgcli.main.sleep") as mock_sleep:
        mock_sleep.side_effect = [KeyboardInterrupt]
        cli._execute_statements("select 333;\n\\watch 5")
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert len(outputs) >= 2
    for out in outputs:
        assert "333" in out
    assert mock_sleep.call_args_list[0][0][0] == 5


@dbtest
def test_execute_statements_on_error_stop_halts(executor):
    """With on_error = STOP (the default) the first failure stops the block."""
    cli = PGCli(pgexecute=executor)
    assert cli.on_error == "STOP"
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("select boom_not_a_column;\nselect 444;")
    assert ok is False
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert not any("444" in out for out in outputs), "the statement after the failure still ran"


@dbtest
def test_execute_statements_on_error_resume_continues(executor):
    """With on_error = RESUME the block keeps going after a failure."""
    cli = PGCli(pgexecute=executor, on_error="RESUME")
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("select boom_not_a_column;\nselect 444;")
    assert ok is False
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert any("444" in out for out in outputs)


@dbtest
def test_execute_statements_metacommand_spans_only_its_line(executor):
    """psql cuts a backslash command at its newline: a metacommand followed
    by SQL must not swallow the SQL (sqlparse only cuts at semicolons)."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("\\echo hola\nselect 42 as x;")
    assert ok is True
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    # Two separate outputs: the echo, then a real result table. Without the
    # line cut there is a single output where \echo swallowed the select and
    # repeated its text, which is why the select text alone proves nothing.
    assert len(outputs) == 2
    assert "hola" in outputs[0]
    assert "42" in outputs[1] and "hola" not in outputs[1]
    assert "SELECT 1" in outputs[1], "the select did not actually run"


@dbtest
def test_execute_statements_consecutive_metacommands(executor):
    """Several backslash commands on consecutive lines each run on their own."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("\\echo uno\n\\echo dos\nselect 7 as x;")
    assert ok is True
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert any("uno" in out and "dos" not in out for out in outputs)
    assert any("dos" in out and "uno" not in out for out in outputs)
    assert any("7" in out for out in outputs)


@dbtest
def test_execute_statements_sql_then_metacommand(executor):
    """A metacommand after SQL still runs alone, and the SQL after it too."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("select 1 as a;\n\\echo medio\nselect 2 as b;")
    assert ok is True
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert len(outputs) == 3
    assert "medio" in outputs[1]


@dbtest
def test_execute_statements_does_not_split_inside_literals(executor):
    """Semicolons inside string literals are not statement boundaries."""
    cli = PGCli(pgexecute=executor)
    with mock.patch.object(cli, "echo_via_pager") as mock_echo:
        ok = cli._execute_statements("select 'a;b' as x;")
    assert ok is True
    outputs = [c[0][0] for c in mock_echo.call_args_list]
    assert len(outputs) == 1
    assert "a;b" in outputs[0]


@dbtest
def test_history_file_is_secured_before_it_is_created(executor, tmpdir):
    """The history records every statement typed, so it is created 0600. The
    unit tests cover ensure_private_file(); this covers the call site, and the
    order: securing it after FileHistory opened it would leave a window where
    the file exists with the umask mode.

    FileHistory raises a sentinel to stop run_cli() right there, which is the
    cheapest way to reach a line that otherwise sits inside the prompt loop.
    """

    class Reached(Exception):
        pass

    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    with (
        mock.patch("pgcli.main.ensure_private_file") as mock_secure,
        mock.patch("pgcli.main.FileHistory", side_effect=Reached),
    ):
        with pytest.raises(Reached):
            cli.run_cli()

    secured = [c[0][0] for c in mock_secure.call_args_list]
    assert any(str(path).endswith("history") for path in secured), secured


def test_file_mode_runs_statements_and_exits_zero(tmpdir):
    """-f wiring: the file content goes through _execute_statements, exit 0."""
    sql_file = tmpdir.join("script.sql")
    sql_file.write("select 1;\nselect 2;")
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.input_files = [str(sql_file)]
    with mock.patch.object(cli, "_execute_statements", return_value=True) as mock_exec:
        with pytest.raises(SystemExit) as e:
            cli.run_cli()
    assert e.value.code == 0
    mock_exec.assert_called_once_with("select 1;\nselect 2;")


def test_file_mode_failed_statement_exits_nonzero(tmpdir):
    """-f with a failed statement and on_error = STOP exits 3, like psql
    with ON_ERROR_STOP (measured with psql 18)."""
    sql_file = tmpdir.join("script.sql")
    sql_file.write("select boom;")
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.input_files = [str(sql_file)]
    with mock.patch.object(cli, "_execute_statements", return_value=False):
        with pytest.raises(SystemExit) as e:
            cli.run_cli()
    assert e.value.code == 3


def test_command_mode_failed_statement_exits_nonzero(tmpdir):
    """A failed -c exits 1, like psql -c."""
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.commands = ["select boom;"]
    with mock.patch.object(cli, "_execute_statements", return_value=False):
        with pytest.raises(SystemExit) as e:
            cli.run_cli()
    assert e.value.code == 1


def test_command_and_file_both_run(tmpdir):
    """psql runs both -c and -f when given together; -c must not exit first."""
    sql_file = tmpdir.join("script.sql")
    sql_file.write("select 2;")
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.commands = ["select 1;"]
    cli.input_files = [str(sql_file)]
    with mock.patch.object(cli, "_execute_statements", return_value=True) as mock_exec:
        with pytest.raises(SystemExit) as e:
            cli.run_cli()
    assert e.value.code == 0
    assert [c[0][0] for c in mock_exec.call_args_list] == ["select 1;", "select 2;"]


def test_command_mode_alone_still_exits(tmpdir):
    """With no -f, the -c block still exits on its own."""
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.commands = ["select 1;"]
    with mock.patch.object(cli, "_execute_statements", return_value=True) as mock_exec:
        with pytest.raises(SystemExit) as e:
            cli.run_cli()
    assert e.value.code == 0
    mock_exec.assert_called_once_with("select 1;")


# Each case is psql 18 measured against a live server, with on_error = STOP
# standing for psql's ON_ERROR_STOP and RESUME for its default.
@pytest.mark.parametrize(
    "on_error, commands, files, expected_code, expected_runs",
    [
        # psql -c "select nope"  -> 1
        ("STOP", ["bad"], [], 1, ["bad"]),
        # psql -v ON_ERROR_STOP=1 -c "select nope" -c "select 9"  -> 1, 9 never runs
        ("STOP", ["bad", "good"], [], 1, ["bad"]),
        # psql -c "select 1" -c "select nope"  -> 1, the last -c failed
        ("RESUME", ["good", "bad"], [], 1, ["good", "bad"]),
        # psql -c "select 1" -c "select nope" -c "select 2"  -> 0, the last -c worked
        ("RESUME", ["good", "bad", "good"], [], 0, ["good", "bad", "good"]),
        # psql -v ON_ERROR_STOP=1 -f err.sql  -> 3
        ("STOP", [], ["bad"], 3, ["bad"]),
        # psql -v ON_ERROR_STOP=1 -f err.sql -f ok.sql  -> 3, ok.sql never runs
        ("STOP", [], ["bad", "good"], 3, ["bad"]),
        # psql -f err.sql -f ok.sql  -> 0, both run
        ("RESUME", [], ["bad", "good"], 0, ["bad", "good"]),
        # psql -v ON_ERROR_STOP=1 -c "select nope" -f err.sql  -> 1, the file never runs
        ("STOP", ["bad"], ["good"], 1, ["bad"]),
        # psql -c "select nope" -f err.sql  -> 0, the script ran last
        ("RESUME", ["bad"], ["bad"], 0, ["bad", "bad"]),
    ],
)
def test_exit_status_matches_psql(tmpdir, on_error, commands, files, expected_code, expected_runs):
    paths = []
    for i, content in enumerate(files):
        sql_file = tmpdir.join(f"script{i}.sql")
        sql_file.write(content)
        paths.append(str(sql_file))
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.on_error = on_error
    cli.commands = commands or None
    cli.input_files = paths or None
    with mock.patch.object(cli, "_execute_statements", side_effect=lambda text: text != "bad") as mock_exec:
        with pytest.raises(SystemExit) as e:
            cli.run_cli()
    assert e.value.code == expected_code
    assert [c[0][0] for c in mock_exec.call_args_list] == expected_runs


@dbtest
def test_failed_command_exits_1(executor, tmpdir):
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    cli.commands = ["select nope"]
    with pytest.raises(SystemExit) as e:
        cli.run_cli()
    assert e.value.code == 1


@dbtest
def test_failed_script_exits_3(executor, tmpdir):
    sql_file = tmpdir.join("script.sql")
    sql_file.write("select 1;\nselect nope;\nselect 2;\n")
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    cli.input_files = [str(sql_file)]
    with pytest.raises(SystemExit) as e:
        cli.run_cli()
    assert e.value.code == 3


@dbtest
def test_edit_function_by_signature(executor, tmpdir):
    executor.conn.execute("""
        CREATE FUNCTION example(integer) RETURNS text
            LANGUAGE sql AS $$ SELECT 'integer overload'::text $$;
        CREATE FUNCTION example(text, double precision) RETURNS text
            LANGUAGE sql AS $$ SELECT 'text overload'::text $$;
        CREATE FUNCTION example_unique() RETURNS text
            LANGUAGE sql AS $$ SELECT 'unique function'::text $$;
        CREATE FUNCTION "example (quoted)"() RETURNS text
            LANGUAGE sql AS $$ SELECT 'quoted function'::text $$;
    """)
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    cli.prompt_app = mock.Mock()
    cli.prompt_app.prompt.return_value = "SELECT 1"

    with mock.patch("pgcli.main.special.open_external_editor", return_value=("", None)) as editor:
        for spec, body in (
            ("example(integer)", "integer overload"),
            ("public.example(text, double precision)", "text overload"),
            ("example(integer) 3", "integer overload"),
            ("example_unique()", "unique function"),
            ("example_unique", "unique function"),
            ('"example (quoted)"', "quoted function"),
        ):
            assert cli.handle_editor_command(r"\ef " + spec) == "SELECT 1"
            assert body in editor.call_args.kwargs["sql"]

        editor.reset_mock()
        with pytest.raises(AmbiguousFunction, match="more than one function named"):
            cli.handle_editor_command(r"\ef example")
        with pytest.raises(RuntimeError, match="does not exist"):
            cli.handle_editor_command(r"\ef example(uuid)")
        editor.assert_not_called()


@dbtest
@pytest.mark.parametrize("editor_command", [r"\ef example", r"\ev example"])
def test_editor_in_failed_transaction(executor, tmpdir, capsys, editor_command):
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    executor.conn.execute("BEGIN")
    list(executor.run("SELECT 1 / 0", exception_formatter=str))
    prompt = mock.Mock()

    def commands():
        yield editor_command
        assert executor.conn.info.transaction_status == TransactionStatus.INERROR
        yield "ROLLBACK"
        raise EOFError

    prompt.prompt.side_effect = commands()
    with (
        mock.patch.object(cli, "refresh_completions"),
        mock.patch.object(cli, "_build_cli", return_value=prompt),
        mock.patch.object(cli, "echo_via_pager"),
        mock.patch("pgcli.main.special.open_external_editor") as editor,
    ):
        cli.run_cli()
    assert "current transaction is aborted" in capsys.readouterr().err
    editor.assert_not_called()
    with executor.conn.cursor() as cursor:
        cursor.execute("SELECT 1")
        assert cursor.fetchone() == (1,)


def test_missing_rc_dir(tmpdir):
    rcfile = str(tmpdir.join("subdir").join("rcfile"))

    PGCli(pgclirc_file=rcfile)
    assert os.path.exists(rcfile)


def test_quoted_db_uri(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://bar%5E:%5Dfoo@baz.com/testdb%5B"
        cli.connect_uri(uri)
    # connect_uri now passes the original URI as dsn for .pgpass support
    mock_connect.assert_called_with(dsn=uri, database="testdb[", host="baz.com", user="bar^", passwd="]foo")


def _service_conf(tmpdir, body):
    """Write a service file and point PGSERVICEFILE at it."""
    path = tmpdir.join(".pg_service.conf")
    path.write(body)
    os.environ["PGSERVICEFILE"] = path.strpath
    return path.strpath


# libpq takes service-file values literally: "#" only opens a comment at the
# start of a line, quotes and commas belong to the value, and only trailing
# whitespace is trimmed. Verified against psql on a live server; see
# parseServiceFile() in src/interfaces/libpq/fe-connect.c.
@pytest.mark.parametrize(
    "raw, expected",
    [
        ("abc#def", "abc#def"),
        ("#abc", "#abc"),
        ("abc #def", "abc #def"),
        ("a,b", "a,b"),
        ("'quoted'", "'quoted'"),
        ('"quoted"', '"quoted"'),
        ("a b", "a b"),
        ("a%b", "a%b"),
        ("a=b", "a=b"),
        ("abc   ", "abc"),
    ],
)
def test_pg_service_file_values_are_literal_like_libpq(tmpdir, raw, expected):
    path = _service_conf(tmpdir, f"[svc]\nhost=h\npassword={raw}\n")
    conf, used = parse_service_info("svc")

    assert used == path
    assert conf["password"] == expected


def test_pg_service_file_full_line_comments_still_work(tmpdir):
    """A "#" at the start of a line is still a comment, as libpq does."""
    _service_conf(tmpdir, "[svc]\n# this whole line is a comment\nhost=h\n")
    conf, _ = parse_service_info("svc")

    assert conf["host"] == "h"
    assert "# this whole line is a comment" not in conf


def test_pg_service_file_unknown_service_returns_none(tmpdir):
    """An unknown service name keeps returning (None, path) instead of raising."""
    path = _service_conf(tmpdir, "[known]\nhost=h\n")
    conf, used = parse_service_info("not_there")

    assert conf is None
    assert used == path


def test_pg_service_file_parse_error_reports_the_real_line(tmpdir):
    """Line numbers must count the leading junk that psql tolerates, so the
    number in the error matches what the user sees in an editor."""
    _service_conf(tmpdir, "a stray line\nanother one\n\n[svc]\nhost=h\nnot a valid entry\n")
    with pytest.raises(ParseError) as excinfo:
        parse_service_info("svc")

    assert excinfo.value.line_number == 6


def test_pg_service_file_warns_on_apparent_inline_comment(tmpdir, capsys):
    """pg_service.conf has no inline comments, unlike postgresql.conf, and
    libpq's error for the resulting value never mentions them."""
    _service_conf(tmpdir, "[svc]\nport=5432 # prod\n")
    conf, _ = parse_service_info("svc")

    assert conf["port"] == "5432 # prod"
    err = capsys.readouterr().err
    assert "no end-of-line comments" in err
    assert "port" in err


def test_pg_service_file_no_warning_without_inline_hash(tmpdir, capsys):
    """The warning must not fire on ordinary values."""
    _service_conf(tmpdir, "[svc]\nhost=h\npassword=abc#def\n")
    parse_service_info("svc")

    assert capsys.readouterr().err == ""


def test_pg_service_file(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        with open(tmpdir.join(".pg_service.conf").strpath, "w") as service_conf:
            service_conf.write(
                """File begins with a comment
            that is not a comment
            # or maybe a comment after all
            because psql is crazy

            [myservice]
            host=a_host
            user=a_user
            port=5433
            password=much_secure
            dbname=a_dbname

            [my_other_service]
            host=b_host
            user=b_user
            port=5435
            dbname=b_dbname
            """
            )
        os.environ["PGSERVICEFILE"] = tmpdir.join(".pg_service.conf").strpath
        cli.connect_service("myservice", "another_user")
        mock_connect.assert_called_with(
            database="a_dbname",
            host="a_host",
            user="another_user",
            port="5433",
            passwd="much_secure",
        )

    with mock.patch.object(PGExecute, "__init__") as mock_pgexecute:
        mock_pgexecute.return_value = None
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        os.environ["PGPASSWORD"] = "very_secure"
        cli.connect_service("my_other_service", None)
    mock_pgexecute.assert_called_with(
        "b_dbname",
        "b_user",
        "very_secure",
        "b_host",
        "5435",
        "",
        notify_callback,
        sql_ascii_fallback_encoding="latin-1",
        application_name="pgcli",
        connect_timeout="30",
    )
    del os.environ["PGPASSWORD"]
    del os.environ["PGSERVICEFILE"]


def test_pg_service_file_windows_default_location(tmp_path, monkeypatch):
    # Without PGSERVICEFILE or PGSYSCONFDIR, libpq reads
    # %APPDATA%\postgresql\.pg_service.conf on Windows.
    service_dir = tmp_path / "postgresql"
    service_dir.mkdir()
    (service_dir / ".pg_service.conf").write_text("[myservice]\nhost=a_host\ndbname=a_dbname\n")
    cli = PGCli(pgclirc_file=str(tmp_path / "rcfile"))
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.delenv("PGSYSCONFDIR", raising=False)
    monkeypatch.setenv("APPDATA", str(tmp_path))
    monkeypatch.setattr("pgcli.main.platform.system", lambda: "Windows")
    with mock.patch.object(cli, "connect") as mock_connect:
        cli.connect_service("myservice", "a_user")
    mock_connect.assert_called_with(database="a_dbname", host="a_host", user="a_user", port=None, passwd=None)


def service_cli(tmp_path, monkeypatch, system="Windows"):
    cli = PGCli(pgclirc_file=str(tmp_path / "rcfile"))
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.delenv("PGSYSCONFDIR", raising=False)
    monkeypatch.delenv("APPDATA", raising=False)
    monkeypatch.setattr("pgcli.main.platform.system", lambda: system)
    return cli


def write_service(path, service, host):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"[{service}]\nhost={host}\ndbname=a_dbname\n")


@pytest.mark.parametrize("system", ["Windows", "Linux"])
def test_pg_service_file_user_file_comes_first(tmp_path, monkeypatch, system):
    cli = service_cli(tmp_path, monkeypatch, system)
    user_file = tmp_path / "user" / ".pg_service.conf"
    write_service(user_file, "myservice", "user_host")
    write_service(tmp_path / "etc" / "pg_service.conf", "myservice", "system_host")
    monkeypatch.setenv("PGSERVICEFILE", str(user_file))
    monkeypatch.setenv("PGSYSCONFDIR", str(tmp_path / "etc"))
    with mock.patch.object(cli, "connect") as mock_connect:
        cli.connect_service("myservice", "a_user")
    assert mock_connect.call_args.kwargs["host"] == "user_host"


@pytest.mark.parametrize("system", ["Windows", "Linux"])
def test_pg_service_file_falls_back_to_system_file(tmp_path, monkeypatch, system):
    cli = service_cli(tmp_path, monkeypatch, system)
    user_file = tmp_path / "user" / ".pg_service.conf"
    write_service(user_file, "other_service", "user_host")
    write_service(tmp_path / "etc" / "pg_service.conf", "myservice", "system_host")
    monkeypatch.setenv("PGSERVICEFILE", str(user_file))
    monkeypatch.setenv("PGSYSCONFDIR", str(tmp_path / "etc"))
    with mock.patch.object(cli, "connect") as mock_connect:
        cli.connect_service("myservice", "a_user")
    assert mock_connect.call_args.kwargs["host"] == "system_host"


def test_pg_service_file_system_file_has_no_leading_dot(tmp_path, monkeypatch):
    service_cli(tmp_path, monkeypatch, "Linux")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    write_service(tmp_path / "etc" / ".pg_service.conf", "myservice", "dotted_host")
    monkeypatch.setenv("PGSYSCONFDIR", str(tmp_path / "etc"))
    assert parse_service_info("myservice")[0] is None


def test_pg_service_file_windows_without_appdata_ignores_cwd(tmp_path, monkeypatch):
    service_cli(tmp_path, monkeypatch)
    write_service(tmp_path / "postgresql" / ".pg_service.conf", "myservice", "cwd_host")
    monkeypatch.chdir(tmp_path)
    assert parse_service_info("myservice")[0] is None


def test_pg_service_file_passes_every_libpq_keyword(tmpdir, monkeypatch):
    """Upstream issue #1474: only host/port/user/dbname/password reached the
    connection, so sslmode, the certificate paths, application_name and
    connect_timeout from the service were silently dropped. A service that
    asked for sslmode=require then connected without SSL."""
    path = tmpdir.join(".pg_service.conf")
    path.write(
        "[secure]\n"
        "host=a_host\n"
        "port=5433\n"
        "user=a_user\n"
        "dbname=a_dbname\n"
        "sslmode=require\n"
        "sslrootcert=/path/to/ca.crt\n"
        "sslcert=/path/to/user.crt\n"
        "sslkey=/path/to/user.key\n"
        "application_name=from_service\n"
        "connect_timeout=7\n"
    )
    monkeypatch.setenv("PGSERVICEFILE", path.strpath)
    monkeypatch.delenv("PGPASSWORD", raising=False)
    with mock.patch.object(PGExecute, "__init__", return_value=None) as mock_pgexecute:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        cli.connect_service("secure", None)
    args, kwargs = mock_pgexecute.call_args
    assert args[:5] == ("a_dbname", "a_user", "", "a_host", "5433")
    assert kwargs["sslmode"] == "require"
    assert kwargs["sslrootcert"] == "/path/to/ca.crt"
    assert kwargs["sslcert"] == "/path/to/user.crt"
    assert kwargs["sslkey"] == "/path/to/user.key"
    # The service's own values win over pgcli's defaults, as with libpq.
    assert kwargs["application_name"] == "from_service"
    assert kwargs["connect_timeout"] == "7"


@dbtest
def test_pg_service_file_settings_reach_the_server(tmpdir, monkeypatch):
    path = tmpdir.join(".pg_service.conf")
    lines = [
        "[live]",
        f"host={POSTGRES_HOST}",
        f"port={POSTGRES_PORT}",
        f"user={POSTGRES_USER}",
        "dbname=postgres",
        "application_name=pgcli_service_1474",
    ]
    if POSTGRES_PASSWORD:
        lines.append(f"password={POSTGRES_PASSWORD}")
    path.write("\n".join(lines) + "\n")
    monkeypatch.setenv("PGSERVICEFILE", path.strpath)
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.connect_service("live", None)
    with cli.pgexecute.conn.cursor() as cur:
        cur.execute("show application_name")
        assert cur.fetchone()[0] == "pgcli_service_1474"


def test_ssl_db_uri(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://bar%5E:%5Dfoo@baz.com/testdb%5B?sslmode=verify-full&sslcert=m%79.pem&sslkey=my-key.pem&sslrootcert=c%61.pem"
        cli.connect_uri(uri)
    mock_connect.assert_called_with(
        dsn=uri,
        database="testdb[",
        host="baz.com",
        user="bar^",
        passwd="]foo",
        sslmode="verify-full",
        sslcert="my.pem",
        sslkey="my-key.pem",
        sslrootcert="ca.pem",
    )


def test_port_db_uri(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://bar:foo@baz.com:2543/testdb"
        cli.connect_uri(uri)
    mock_connect.assert_called_with(dsn=uri, database="testdb", host="baz.com", user="bar", passwd="foo", port="2543")


def test_multihost_db_uri(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://bar:foo@baz1.com:2543,baz2.com:2543,baz3.com:2543/testdb"
        cli.connect_uri(uri)
    mock_connect.assert_called_with(
        dsn=uri,
        database="testdb",
        host="baz1.com,baz2.com,baz3.com",
        user="bar",
        passwd="foo",
        port="2543,2543,2543",
    )


def test_application_name_db_uri(tmpdir, monkeypatch):
    # The expected empty password assumes no PGPASSWORD in the environment;
    # this used to hold only because an earlier test deleted the variable.
    monkeypatch.delenv("PGPASSWORD", raising=False)
    with mock.patch.object(PGExecute, "__init__") as mock_pgexecute:
        mock_pgexecute.return_value = None
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://bar@baz.com/?application_name=cow"
        cli.connect_uri(uri)
    # connect_uri now passes the URI as dsn
    mock_pgexecute.assert_called_with(
        "bar",
        "bar",
        "",
        "baz.com",
        "",
        uri,
        notify_callback,
        sql_ascii_fallback_encoding="latin-1",
        application_name="cow",
        connect_timeout="30",
    )


def test_jdbc_uri_error(tmpdir):
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    uri = "jdbc:postgresql://host:5432/db?sslmode=disable"
    with pytest.raises(click.ClickException) as exc_info:
        cli.connect_uri(uri)
    assert "JDBC" in str(exc_info.value)
    assert "postgresql://host:5432/db?sslmode=disable" in str(exc_info.value)


def test_invalid_uri_error(tmpdir):
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    with pytest.raises(click.ClickException) as exc_info:
        cli.connect_uri("not://a valid uri at all")
    assert "Invalid connection URI" in str(exc_info.value)


def test_uri_cli_user_override(tmpdir):
    # A -U override must be baked into the DSN (so it wins over the connection
    # string downstream) AND still passed as a kwarg (for .pgpass/keyring).
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://original_user:pass@host.com/mydb"
        cli.connect_uri(uri, user="override_user")
    _, kwargs = mock_connect.call_args
    baked = conninfo_to_dict(kwargs["dsn"])
    assert baked["user"] == "override_user"  # override baked into the dsn
    assert baked["dbname"] == "mydb"  # untouched keys preserved
    assert baked["host"] == "host.com"
    assert baked["password"] == "pass"
    assert kwargs["user"] == "override_user"  # also passed as kwargs
    assert kwargs["database"] == "mydb"
    assert kwargs["passwd"] == "pass"


def test_uri_cli_host_port_override(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://user:pass@original.com:5432/mydb"
        cli.connect_uri(uri, host="override.com", port="5433")
    _, kwargs = mock_connect.call_args
    baked = conninfo_to_dict(kwargs["dsn"])
    assert baked["host"] == "override.com"  # overrides baked in
    assert baked["port"] == "5433"
    assert baked["user"] == "user"  # preserved from the original uri
    assert baked["dbname"] == "mydb"
    assert kwargs["host"] == "override.com"  # also passed as kwargs
    assert kwargs["port"] == "5433"


def test_uri_cli_dbname_override(tmpdir):
    # The reported bug: -d must override the database of a --dsn/URI. The
    # override is baked into the dsn AND passed as the database kwarg.
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://original_user:pass@host.com/mydb"
        cli.connect_uri(uri, dbname="otherdb")
    _, kwargs = mock_connect.call_args
    baked = conninfo_to_dict(kwargs["dsn"])
    assert baked["dbname"] == "otherdb"  # override baked in (was "mydb")
    assert baked["user"] == "original_user"  # preserved
    assert baked["host"] == "host.com"
    assert kwargs["database"] == "otherdb"  # also passed as kwarg


def test_uri_cli_combined_dbname_and_user_override(tmpdir):
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        uri = "postgres://original_user:pass@host.com/mydb"
        cli.connect_uri(uri, user="u2", dbname="otherdb")
    _, kwargs = mock_connect.call_args
    baked = conninfo_to_dict(kwargs["dsn"])
    assert baked["dbname"] == "otherdb"  # both overrides baked in
    assert baked["user"] == "u2"
    assert baked["host"] == "host.com"  # preserved
    assert baked["password"] == "pass"
    assert kwargs["database"] == "otherdb"
    assert kwargs["user"] == "u2"


def test_uri_no_override_when_empty(tmpdir):
    # With no override the dsn must stay byte-identical to the original URI, so
    # .pgpass/SSH-tunnel DSN reparsing sees the untouched form.
    with mock.patch.object(PGCli, "connect") as mock_connect:
        with mock.patch("pgcli.main.make_conninfo") as mock_make_conninfo:
            cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
            uri = "postgres://bar:foo@baz.com/testdb"
            cli.connect_uri(uri, user="", host="", port="")
    mock_make_conninfo.assert_not_called()  # no re-serialization when nothing overrides
    _, kwargs = mock_connect.call_args
    assert kwargs["dsn"] == uri  # exact string identity
    assert kwargs["database"] == "testdb"
    assert kwargs["host"] == "baz.com"
    assert kwargs["user"] == "bar"
    assert kwargs["passwd"] == "foo"


def test_cli_dsn_default_port_not_forwarded_as_override(tmpdir):
    """cli(): the click default of --port (5432) must NOT be forwarded as a
    --dsn override, or it would clobber the DSN's own port. Only explicit
    command-line flags override the connection string.
    """
    rc = tmpdir.join("rcfile")
    rc.write("[alias_dsn]\nta = postgres://u@realhost:6000/realdb\n")
    runner = CliRunner()
    with patch.object(PGCli, "connect_uri", side_effect=RuntimeError("stop")) as mock_cu:
        runner.invoke(cli, ["--dsn", "ta", "--pgclirc", str(rc), "-c", "select 1"])
    _, kwargs = mock_cu.call_args
    assert kwargs["port"] == ""  # default 5432 NOT forwarded
    assert kwargs["host"] == ""
    assert kwargs["user"] == ""
    assert kwargs["dbname"] == ""


def test_cli_dsn_explicit_flags_forwarded_as_override(tmpdir):
    """Explicit -d/-p/-u on the command line ARE forwarded to override the DSN."""
    rc = tmpdir.join("rcfile")
    rc.write("[alias_dsn]\nta = postgres://u@realhost:6000/realdb\n")
    runner = CliRunner()
    with patch.object(PGCli, "connect_uri", side_effect=RuntimeError("stop")) as mock_cu:
        runner.invoke(
            cli,
            ["--dsn", "ta", "-d", "otherdb", "-p", "7000", "-u", "u2", "--pgclirc", str(rc), "-c", "select 1"],
        )
    _, kwargs = mock_cu.call_args
    assert kwargs["dbname"] == "otherdb"
    assert kwargs["port"] == "7000"
    assert kwargs["user"] == "u2"


def test_kv_connstring_cli_user_override(tmpdir):
    # Same contract as the URI form, for key=value conninfo strings: an explicit
    # -U override is baked into the connstring AND passed as a kwarg.
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli_obj = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        kv = "host=realhost port=6000 dbname=realdb user=usera"
        cli_obj.connect_uri(kv, user="userb")
    _, kwargs = mock_connect.call_args
    baked = conninfo_to_dict(kwargs["dsn"])
    assert baked["user"] == "userb"  # override baked into the connstring
    assert baked["dbname"] == "realdb"  # untouched keys preserved
    assert baked["host"] == "realhost"
    assert baked["port"] == "6000"
    assert kwargs["user"] == "userb"  # also passed as kwarg


def test_kv_connstring_parses_components_as_kwargs(tmpdir):
    # Without overrides the connstring stays byte-identical, and its PARSED user
    # is passed as a kwarg -- that is what the password prompt, keyring key and
    # .pgpass lookup use (previously they fell back to the OS login name).
    with mock.patch.object(PGCli, "connect") as mock_connect:
        cli_obj = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        kv = "host=realhost port=6000 dbname=realdb user=usera"
        cli_obj.connect_uri(kv)
    _, kwargs = mock_connect.call_args
    assert kwargs["dsn"] == kv  # untouched
    assert kwargs["user"] == "usera"  # parsed from the connstring
    assert kwargs["host"] == "realhost"
    assert kwargs["database"] == "realdb"


def test_cli_kv_connstring_forwards_overrides(tmpdir):
    """cli(): the key=value branch forwards explicit -U/-p to connect_uri (they
    used to be dropped downstream, so `pgcli "host=... user=a" -U b` connected
    as `a`)."""
    rc = tmpdir.join("rcfile")
    rc.write("[main]\n")
    runner = CliRunner()
    kv = "host=realhost port=6000 dbname=realdb user=usera"
    with patch.object(PGCli, "connect_uri", side_effect=RuntimeError("stop")) as mock_cu:
        runner.invoke(cli, [kv, "-U", "userb", "--pgclirc", str(rc), "-c", "select 1"])
    args, kwargs = mock_cu.call_args
    assert args[0] == kv  # the connstring is passed through as-is
    assert kwargs["user"] == "userb"  # explicit -U forwarded
    assert kwargs["port"] == ""  # click default (5432) NOT forwarded
    assert kwargs.get("dbname", "") == ""  # no db override: the connstring itself is the -d value


def test_cli_kv_connstring_no_flags_no_overrides(tmpdir):
    """cli(): with no explicit flags, the key=value branch forwards no overrides
    (env vars and click defaults must not clobber the connstring)."""
    rc = tmpdir.join("rcfile")
    rc.write("[main]\n")
    runner = CliRunner()
    kv = "host=realhost port=6000 dbname=realdb user=usera"
    with patch.object(PGCli, "connect_uri", side_effect=RuntimeError("stop")) as mock_cu:
        runner.invoke(cli, [kv, "--pgclirc", str(rc), "-c", "select 1"])
    args, kwargs = mock_cu.call_args
    assert args[0] == kv
    assert kwargs["user"] == ""
    assert kwargs["host"] == ""
    assert kwargs["port"] == ""


def test_notice_callback_streams_messages():
    """Test that notice_callback receives NOTICEs in real time instead of buffering."""
    streamed = []

    def callback(msg):
        streamed.append(msg)

    # Simulate the notice handler logic directly
    title = ""

    def handle_notices_with_callback(n_primary, n_detail, notice_callback):
        nonlocal title
        msg = ""
        if n_primary is not None:
            msg += n_primary
        if n_detail is not None:
            msg += f"\n{n_detail}"
        if notice_callback and msg:
            notice_callback(msg)
        else:
            title = f"{title}\n{msg}" if msg else title

    # With callback: messages go to callback, not title
    handle_notices_with_callback("first notice", None, callback)
    handle_notices_with_callback("second notice", "with detail", callback)
    assert streamed == ["first notice", "second notice\nwith detail"]
    assert title == ""

    # Without callback: messages accumulate in title
    handle_notices_with_callback("buffered notice", None, None)
    assert title == "\nbuffered notice"
    assert len(streamed) == 2


@pytest.mark.parametrize(
    "duration_in_seconds,words",
    [
        (0, "0 seconds"),
        (0.0009, "0.001 second"),
        (0.0005, "0.001 second"),
        (0.0004, "0.0 second"),  # not perfect, but will do
        (0.2, "0.2 second"),
        (1, "1 second"),
        (1.4, "1 second"),
        (2, "2 seconds"),
        (3.4, "3 seconds"),
        (60, "1 minute"),
        (61, "1 minute 1 second"),
        (123, "2 minutes 3 seconds"),
        (124.4, "2 minutes 4 seconds"),
        (3600, "1 hour"),
        (7235, "2 hours 35 seconds"),
        (9005, "2 hours 30 minutes 5 seconds"),
        (9006.7, "2 hours 30 minutes 6 seconds"),
        (86401, "24 hours 1 second"),
    ],
)
def test_duration_in_words(duration_in_seconds, words):
    assert duration_in_words(duration_in_seconds) == words


@pytest.mark.parametrize(
    "transaction_indicator,expected",
    [
        ("*", "*testuser"),  # valid transaction
        ("!", "!testuser"),  # failed transaction
        ("?", "?testuser"),  # connection closed
        ("", "testuser"),  # idle
    ],
)
def test_get_prompt_with_transaction_status(transaction_indicator, expected):
    cli = PGCli()
    cli.pgexecute = mock.MagicMock()
    cli.pgexecute.user = "testuser"
    cli.pgexecute.dbname = "testdb"
    cli.pgexecute.host = "localhost"
    cli.pgexecute.short_host = "localhost"
    cli.pgexecute.port = 5432
    cli.pgexecute.pid = 12345
    cli.pgexecute.superuser = False
    cli.pgexecute.transaction_indicator = transaction_indicator

    result = cli.get_prompt("\\T\\u")
    assert result == expected


@pytest.mark.parametrize("service_name", ["reporting", None])
def test_get_prompt_service_name(service_name):
    cli = PGCli()
    cli.pgexecute = mock.MagicMock(user="user", host="localhost", short_host="localhost", dbname="db", transaction_indicator="")
    cli.service_name = service_name
    assert cli.get_prompt("\\service> ") == f"{service_name or ''}> "


@pytest.mark.parametrize("service", ["reporting", None])
def test_connect_service_remembers_name(tmp_path, monkeypatch, service):
    cli = PGCli(pgclirc_file=str(tmp_path / "rcfile"))
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[reporting]\nhost=localhost\n")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    monkeypatch.setenv("PGSERVICE", "reporting")
    with mock.patch.object(cli, "connect"):
        cli.connect_service(service, None)
    assert cli.service_name == "reporting"


def test_direct_connection_clears_service_name(tmp_path):
    cli = PGCli(pgclirc_file=str(tmp_path / "rcfile"))
    cli.service_name = "reporting"
    with mock.patch("pgcli.main.PGExecute"):
        cli.connect(database="db", user="user", host="localhost")
    assert cli.service_name is None


def test_get_prompt_transaction_status_in_full_prompt():
    cli = PGCli()
    cli.pgexecute = mock.MagicMock()
    cli.pgexecute.user = "user"
    cli.pgexecute.dbname = "mydb"
    cli.pgexecute.host = "db.example.com"
    cli.pgexecute.short_host = "db.example.com"
    cli.pgexecute.port = 5432
    cli.pgexecute.pid = 12345
    cli.pgexecute.superuser = False
    cli.pgexecute.transaction_indicator = "*"

    result = cli.get_prompt("\\T\\u@\\h:\\d> ")
    assert result == "*user@db.example.com:mydb> "


@dbtest
def test_notifications(executor):
    run(executor, "listen chan1")

    with mock.patch("pgcli.main.click.secho") as mock_secho:
        run(executor, "notify chan1, 'testing1'")
        mock_secho.assert_called()
        arg = mock_secho.call_args_list[0].args[0]
    assert re.match(
        r'Notification received on channel "chan1" \(PID \d+\):\ntesting1',
        arg,
    )

    run(executor, "unlisten chan1")

    with mock.patch("pgcli.main.click.secho") as mock_secho:
        run(executor, "notify chan1, 'testing2'")
        mock_secho.assert_not_called()


def test_force_destructive_flag():
    """Test that PGCli can be initialized with force_destructive flag."""
    cli = PGCli(force_destructive=True)
    assert cli.force_destructive is True

    cli = PGCli(force_destructive=False)
    assert cli.force_destructive is False

    cli = PGCli()
    assert cli.force_destructive is False


@dbtest
def test_force_destructive_skips_confirmation(executor):
    """Test that force_destructive=True skips confirmation for destructive commands."""
    cli = PGCli(pgexecute=executor, force_destructive=True)
    cli.destructive_warning = ["drop", "alter"]

    # The proceed/abort decision lives inside confirm_destructive_query, which is
    # told to force; what must not happen is the user being prompted.
    with mock.patch("pgcli.packages.prompt_utils.confirm") as mock_prompt:
        # Execute a destructive command
        result = cli.execute_command("ALTER TABLE test_table ADD COLUMN test_col TEXT;")

        # Verify that the user was never prompted
        mock_prompt.assert_not_called()

        # Verify that the command was attempted (even if it fails due to missing table)
        assert result is not None


@dbtest
def test_without_force_destructive_calls_confirmation(executor):
    """Test that without force_destructive, confirmation is called for destructive commands."""
    cli = PGCli(pgexecute=executor, force_destructive=False)
    cli.destructive_warning = ["drop", "alter"]

    # Mock confirm_destructive_query to return True (user confirms)
    with mock.patch("pgcli.main.confirm_destructive_query", return_value=True) as mock_confirm:
        # Execute a destructive command
        result = cli.execute_command("ALTER TABLE test_table ADD COLUMN test_col TEXT;")

        # Verify that confirm_destructive_query WAS called
        mock_confirm.assert_called_once()

        # Verify that the command was attempted
        assert result is not None


@dbtest
def test_application_name_from_config(executor):
    """Test that application_name is read from config file."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        with open(config_file, "w") as f:
            f.write("[main]\napplication_name = my-custom-app\nlog_file = default\n")

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor, pgclirc_file=config_file)

        assert cli.application_name == "my-custom-app"


@dbtest
def test_application_name_cli_overrides_config(executor):
    """Test that CLI argument overrides config file value."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        with open(config_file, "w") as f:
            f.write("[main]\napplication_name = config-app\nlog_file = default\n")

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor, pgclirc_file=config_file, application_name="cli-app")

        assert cli.application_name == "cli-app"


@dbtest
def test_application_name_default_when_not_in_config(executor):
    """Test that default 'pgcli' is used when not specified in config."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        config_file = os.path.join(tmpdir, "config")
        with open(config_file, "w") as f:
            f.write("[main]\nlog_file = default\n")

        with mock.patch("pgcli.main.config_location", return_value=tmpdir + "/"):
            cli = PGCli(pgexecute=executor, pgclirc_file=config_file)

        assert cli.application_name == "pgcli"


@pytest.mark.parametrize(
    "sql, expected",
    [
        (
            "create user foo with password 'secret123'",
            "create user foo with password '***'",
        ),
        (
            "ALTER USER foo WITH PASSWORD 'my_pass'",
            "ALTER USER foo WITH PASSWORD '***'",
        ),
        (
            "CREATE ROLE admin WITH PASSWORD 'admin_pass' LOGIN",
            "CREATE ROLE admin WITH PASSWORD '***' LOGIN",
        ),
        (
            "ALTER ROLE admin PASSWORD 'new_pass'",
            "ALTER ROLE admin PASSWORD '***'",
        ),
        (
            "create user foo with encrypted password 'secret'",
            "create user foo with encrypted password '***'",
        ),
        (
            "SELECT * FROM users WHERE name = 'password'",
            "SELECT * FROM users WHERE name = 'password'",
        ),
    ],
)
def test_sql_password_redaction_in_logs(sql, expected):
    """PASSWORD clauses are redacted before logging (the real function, not a
    copy of its regex: this test used to pass with redact_sql deleted)."""
    from pgcli.redact import redact_sql

    assert redact_sql(sql) == expected


class TestSanitizePath:
    """Test _sanitize_path blocks restricted paths and non-regular files."""

    def test_normal_path(self, tmp_path):
        f = tmp_path / "test.sql"
        f.write_text("SELECT 1")
        resolved, err = PGCli._sanitize_path(str(f))
        assert err is None
        assert resolved == str(f)

    def test_nonexistent_path_ok(self, tmp_path):
        resolved, err = PGCli._sanitize_path(str(tmp_path / "new_file.txt"))
        assert err is None

    def test_home_tilde_expansion(self):
        resolved, err = PGCli._sanitize_path("~/test.sql")
        assert err is None
        assert resolved.startswith(os.path.expanduser("~"))

    @pytest.mark.parametrize("path", ["/dev/null", "/dev/random", "/proc/self/environ", "/sys/class"])
    @posix_only
    def test_blocked_system_paths(self, path):
        _, err = PGCli._sanitize_path(path)
        assert err is not None
        assert "restricted" in err.lower()

    def test_blocks_directory(self, tmp_path):
        _, err = PGCli._sanitize_path(str(tmp_path))
        assert err is not None
        assert "Not a regular file" in err

    def test_symlink_resolved(self, tmp_path):
        target = tmp_path / "real.txt"
        target.write_text("data")
        link = tmp_path / "link.txt"
        link.symlink_to(target)
        resolved, err = PGCli._sanitize_path(str(link))
        assert err is None
        assert resolved == str(target)

    @posix_only
    def test_symlink_to_dev_blocked(self, tmp_path):
        link = tmp_path / "sneaky"
        link.symlink_to("/dev/null")
        _, err = PGCli._sanitize_path(str(link))
        assert err is not None
        assert "restricted" in err.lower()


class TestNoTimingsNoStatus:
    """Tests for --no-timings and --no-status CLI flags."""

    def test_no_timings_flag_suppresses_timing(self):
        OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g")
        pgcli = PGCli(no_timings=True)
        assert pgcli.show_timings is False
        assert pgcli.show_status is True

    def test_no_status_flag_suppresses_status(self):
        OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g")
        pgcli = PGCli(no_status=True)
        assert pgcli.show_timings is True
        assert pgcli.show_status is False

    def test_both_flags_suppress_both(self):
        pgcli = PGCli(no_timings=True, no_status=True)
        assert pgcli.show_timings is False
        assert pgcli.show_status is False

    def test_defaults_show_both(self):
        pgcli = PGCli()
        assert pgcli.show_timings is True
        assert pgcli.show_status is True

    def test_tuples_only_suppresses_both(self):
        pgcli = PGCli(tuples_only=True)
        assert pgcli.show_timings is False
        assert pgcli.show_status is False
        assert pgcli.tuples_only is True

    def test_format_output_no_status(self):
        settings = OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g", show_status=False)
        results = format_output("Title", [("abc", "def")], ["head1", "head2"], "test status", settings)
        result_list = list(results)
        assert "test status" not in result_list

    def test_format_output_with_status(self):
        settings = OutputSettings(table_format="psql", dcmlfmt="d", floatfmt="g", show_status=True)
        results = format_output("Title", [("abc", "def")], ["head1", "head2"], "test status", settings)
        result_list = list(results)
        assert "test status" in result_list

    def test_cli_no_timings_passed_to_pgcli(self):
        runner = CliRunner()
        with patch.object(PGCli, "__init__", autospec=True, return_value=None) as mock_pgcli:
            runner.invoke(cli, ["--no-timings", "mydb"])
            call_kwargs = mock_pgcli.call_args[1]
            assert call_kwargs["no_timings"] is True
            assert call_kwargs["no_status"] is False

    def test_cli_no_status_passed_to_pgcli(self):
        runner = CliRunner()
        with patch.object(PGCli, "__init__", autospec=True, return_value=None) as mock_pgcli:
            runner.invoke(cli, ["--no-status", "mydb"])
            call_kwargs = mock_pgcli.call_args[1]
            assert call_kwargs["no_timings"] is False
            assert call_kwargs["no_status"] is True

    def test_tuples_only_format_output_plain_no_headers(self):
        """tuples_only produces plain output without headers, title, or status."""
        settings = OutputSettings(
            table_format="ascii",
            dcmlfmt="d",
            floatfmt="g",
            tuples_only=True,
            show_status=False,
        )
        results = format_output(
            "Title",
            [("abc", "def"), ("ghi", "jkl")],
            ["head1", "head2"],
            "test status",
            settings,
        )
        result_list = list(results)
        assert result_list == ["abc  def", "ghi  jkl"]

    def test_tuples_only_single_value(self):
        """tuples_only with a single value returns just that value."""
        settings = OutputSettings(
            table_format="ascii",
            dcmlfmt="d",
            floatfmt="g",
            tuples_only=True,
            show_status=False,
        )
        results = format_output(
            None,
            [("16",)],
            ["major_version"],
            "SELECT 1",
            settings,
        )
        result_list = list(results)
        assert result_list == ["16"]

    def test_tuples_only_is_pure_flag(self):
        """Regression: -t must be a pure flag, not consume the next argument."""
        runner = CliRunner()
        with patch.object(PGCli, "__init__", autospec=True, return_value=None) as mock_pgcli:
            result = runner.invoke(cli, ["--tuples-only", "--no-timings", "mydb"])
            assert result.exit_code != 2, f"Click parse error: {result.output}"
            call_kwargs = mock_pgcli.call_args[1]
            assert call_kwargs["tuples_only"] is True
            assert call_kwargs["no_timings"] is True


def test_psql_editor_env(tmpdir, monkeypatch):
    r"""\ne / \e / \ev / \ef honor $PSQL_EDITOR first (psql precedence)."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)

    monkeypatch.setenv("PSQL_EDITOR", "my-editor")
    assert cli._external_editor() == "my-editor"

    # \ne passes the resolved editor to open_external_editor.
    with mock.patch("pgcli.main.special.open_external_editor", return_value=("select 1", None)) as m:
        cli.edit_named_query("foo")
    assert m.call_args.kwargs.get("editor") == "my-editor"

    # Unset -> None, so pgspecial/click falls back to $EDITOR/$VISUAL.
    monkeypatch.delenv("PSQL_EDITOR")
    assert cli._external_editor() is None


def test_paste_mode_echoes_each_statement(tmpdir):
    """paste_mode=True + a MULTI-statement input echoes each statement before its
    result (psql-paste look) and streams inline (no buffered pager dump)."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.paste_mode = True
    cli.pgexecute = mock.Mock()
    cli.pgexecute.run.return_value = _fake_two_statement_run()

    with (
        mock.patch("pgcli.main.click.echo") as mock_echo,
        mock.patch.object(cli, "echo_via_pager") as mock_pager,
        mock.patch.object(cli, "_should_limit_output", return_value=False),
    ):
        cli.execute_command("select now(); select pg_sleep(1)")

    echoed = "\n".join(str(c.args[0]) for c in mock_echo.call_args_list if c.args)
    assert "> select now()" in echoed
    assert "> select pg_sleep(1)" in echoed
    mock_pager.assert_not_called()  # streamed inline


def test_paste_mode_single_statement_not_echoed(tmpdir):
    """paste_mode only kicks in for multiple statements; a single statement is
    not echoed and uses the normal buffered path."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.paste_mode = True

    def _one():
        yield (None, [("1",)], ["c"], "SELECT 1", "select 1", True, False)

    cli.pgexecute = mock.Mock()
    cli.pgexecute.run.return_value = _one()

    with (
        mock.patch("pgcli.main.click.echo") as mock_echo,
        mock.patch.object(cli, "echo_via_pager") as mock_pager,
        mock.patch.object(cli, "_should_limit_output", return_value=False),
    ):
        cli.execute_command("select 1")

    echoed = "\n".join(str(c.args[0]) for c in mock_echo.call_args_list if c.args)
    assert "> select 1" not in echoed
    mock_pager.assert_called_once()  # buffered, not streamed


def test_paste_mode_default_from_config(tmpdir):
    """paste_mode default is False and is read from the config."""
    rcfile = str(tmpdir.join("rcfile"))
    assert PGCli(pgclirc_file=rcfile).paste_mode is False
    rc2 = tmpdir.join("rc2")
    rc2.write("[main]\npaste_mode = True\n")
    assert PGCli(pgclirc_file=str(rc2)).paste_mode is True


def _make_cli_with_conn(tmpdir):
    """Build a PGCli with a mock pgexecute whose conn tracks .autocommit and
    reports no open transaction by default."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.pgexecute = mock.Mock()
    cli.pgexecute.auto_commit = True
    cli.pgexecute.conn.autocommit = True
    cli.pgexecute.valid_transaction.return_value = False
    cli.pgexecute.failed_transaction.return_value = False
    return cli


def test_autocommit_default_from_config(tmpdir):
    """autocommit default is True and is read from the config."""
    rcfile = str(tmpdir.join("rcfile"))
    assert PGCli(pgclirc_file=rcfile).autocommit is True
    rc2 = tmpdir.join("rc2")
    rc2.write("[main]\nautocommit = False\n")
    assert PGCli(pgclirc_file=str(rc2)).autocommit is False


def test_toggle_autocommit_off_then_on(tmpdir):
    """\\autocommit off / on flips both the flag and the live connection."""
    cli = _make_cli_with_conn(tmpdir)

    msg = cli.toggle_autocommit("off")[0][3]
    assert msg == "Autocommit OFF"
    assert cli.pgexecute.auto_commit is False
    assert cli.pgexecute.conn.autocommit is False
    assert cli.autocommit is False

    msg = cli.toggle_autocommit("on")[0][3]
    assert msg == "Autocommit ON"
    assert cli.pgexecute.auto_commit is True
    assert cli.pgexecute.conn.autocommit is True
    assert cli.autocommit is True


def test_toggle_autocommit_no_arg_toggles(tmpdir):
    """\\autocommit with no argument flips the current value."""
    cli = _make_cli_with_conn(tmpdir)
    assert cli.toggle_autocommit("")[0][3] == "Autocommit OFF"
    assert cli.pgexecute.auto_commit is False
    assert cli.toggle_autocommit("")[0][3] == "Autocommit ON"
    assert cli.pgexecute.auto_commit is True


def test_toggle_autocommit_already_in_state(tmpdir):
    """Setting autocommit to the value it already has is a no-op message."""
    cli = _make_cli_with_conn(tmpdir)
    assert cli.toggle_autocommit("on")[0][3] == "Autocommit already ON"
    # The live connection was not touched.
    assert cli.pgexecute.conn.autocommit is True


def test_toggle_autocommit_invalid_arg(tmpdir):
    """An unrecognized argument returns a usage hint and changes nothing."""
    cli = _make_cli_with_conn(tmpdir)
    msg = cli.toggle_autocommit("maybe")[0][3]
    assert "Usage" in msg
    assert cli.pgexecute.auto_commit is True


def test_toggle_autocommit_blocked_in_transaction(tmpdir):
    """Cannot change autocommit while a transaction is open."""
    cli = _make_cli_with_conn(tmpdir)
    cli.pgexecute.valid_transaction.return_value = True
    msg = cli.toggle_autocommit("off")[0][3]
    assert "transaction" in msg.lower()
    assert cli.pgexecute.auto_commit is True
    assert cli.pgexecute.conn.autocommit is True


def test_show_query_history_empty(tmpdir):
    """\\hist on a fresh session reports nothing yet."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    msg = cli.show_query_history("")[0][3]
    assert "No queries" in msg


def test_show_query_history_lists_sql_with_timing(tmpdir):
    """\\hist returns a table of SQL statements with elapsed time, skipping
    special commands."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.query_history = [
        MetaQuery(query="select 1", successful=True, total_time=0.012),
        MetaQuery(query="\\dt", successful=True, total_time=0.003, is_special=True),
        MetaQuery(query="update t set x = 1", successful=True, total_time=0.5),
        MetaQuery(query="select boom", successful=False, total_time=0.001),
    ]
    title, rows, headers, status = cli.show_query_history("")[0]
    assert headers == ["#", "time(s)", "ok", "query"]
    # The special command (\dt) is omitted; 3 SQL statements remain.
    assert len(rows) == 3
    queries = [r[3] for r in rows]
    assert "select 1" in queries
    assert "\\dt" not in queries
    assert rows[0][1] == "0.012"  # timing formatted
    assert rows[2][2] == "ERR"  # failed statement flagged
    assert "3 queries" in status


def test_show_query_history_last_n(tmpdir):
    """\\hist N shows only the last N SQL statements."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.query_history = [MetaQuery(query="select %d" % i, successful=True, total_time=0.001) for i in range(5)]
    _, rows, _, _ = cli.show_query_history("2")[0]
    assert len(rows) == 2
    assert rows[0][3] == "select 3"
    assert rows[1][3] == "select 4"


def test_show_query_history_invalid_arg(tmpdir):
    """A non-integer argument returns a usage hint."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    cli.query_history = [MetaQuery(query="select 1", successful=True, total_time=0.001)]
    assert "Usage" in cli.show_query_history("abc")[0][3]
    assert "Usage" in cli.show_query_history("-3")[0][3]


def test_show_query_history_truncates_long_query(tmpdir):
    """Long statements are collapsed to one line and truncated with an ellipsis."""
    rcfile = str(tmpdir.join("rcfile"))
    cli = PGCli(pgclirc_file=rcfile)
    long_sql = "select " + ", ".join("col%d" % i for i in range(40)) + "\nfrom t"
    cli.query_history = [MetaQuery(query=long_sql, successful=True, total_time=0.001)]
    _, rows, _, _ = cli.show_query_history("")[0]
    shown = rows[0][3]
    assert len(shown) == 60
    assert shown.endswith("...")
    assert "\n" not in shown


def test_on_error_cli_override(tmpdir):
    """--on-error overrides the config file's on_error value."""
    rcfile = str(tmpdir.join("rcfile"))
    assert PGCli(pgclirc_file=rcfile).on_error == "STOP"  # config default
    assert PGCli(pgclirc_file=rcfile, on_error="resume").on_error == "RESUME"
    assert PGCli(pgclirc_file=rcfile, on_error="STOP").on_error == "STOP"


def test_cli_on_error_passed_to_pgcli():
    """--on-error reaches PGCli normalized to upper case."""
    runner = CliRunner()
    with patch.object(PGCli, "__init__", autospec=True, return_value=None) as mock_pgcli:
        runner.invoke(cli, ["--on-error", "resume", "mydb"])
        assert mock_pgcli.call_args[1]["on_error"] == "RESUME"


def _exec_with_output_file(tmpdir, tuples_only=False, commands=None):
    """Drive execute_command with -o set and return the file contents."""
    rcfile = str(tmpdir.join("rcfile"))
    cli_obj = PGCli(pgclirc_file=rcfile)
    cli_obj.tuples_only = tuples_only
    if commands is not None:
        cli_obj.commands = commands
    outfile = str(tmpdir.join("out.sql"))
    cli_obj.output_file = outfile
    cli_obj.pgexecute = mock.Mock()

    def _rows():
        yield (None, [("vacuum (freeze, verbose) public.t1;",)], ["?column?"], "SELECT 1", "select 1", True, False)

    cli_obj.pgexecute.run.return_value = _rows()
    with mock.patch.object(cli_obj, "_should_limit_output", return_value=False):
        cli_obj.execute_command("select 'the query text'")
    with open(outfile) as f:
        return f.read()


def test_output_file_tuples_only_omits_query_text(tmpdir):
    """With --tuples-only, -o writes ONLY the rows (a generated .sql must not
    start with the SELECT that produced it)."""
    content = _exec_with_output_file(tmpdir, tuples_only=True)
    assert "the query text" not in content
    assert "vacuum (freeze, verbose) public.t1;" in content


def test_output_file_command_mode_omits_query_text(tmpdir):
    """In -c/-f mode, -o writes only results, matching psql -c ... -o file."""
    content = _exec_with_output_file(tmpdir, commands=["select 1"])
    assert "the query text" not in content
    assert "vacuum (freeze, verbose) public.t1;" in content


def test_output_file_interactive_keeps_transcript(tmpdir):
    """Interactive \\o keeps the query-text transcript (upstream behavior)."""
    content = _exec_with_output_file(tmpdir)
    assert "the query text" in content
    assert "vacuum (freeze, verbose) public.t1;" in content


def _cli_conn_target(argv, tmpdir):
    """Run cli() with argv and report which connect_* path it took."""
    rc = tmpdir.join("rcfile")
    rc.write("[main]\n")
    runner = CliRunner()
    with (
        patch.object(PGCli, "connect_uri", side_effect=RuntimeError("stop")) as mock_uri,
        patch.object(PGCli, "connect", side_effect=RuntimeError("stop")) as mock_plain,
    ):
        runner.invoke(cli, argv + ["--pgclirc", str(rc)])
    if mock_uri.called:
        return "uri", mock_uri.call_args
    if mock_plain.called:
        return "plain", mock_plain.call_args
    return "none", None


def test_list_databases_keeps_uri(tmpdir):
    """-l must not discard a connection URI: doing so used to fall back to a
    local socket connection as the OS user."""
    uri = "postgresql://someuser@somehost:6000/somedb"
    path, call = _cli_conn_target([uri, "-l"], tmpdir)
    assert path == "uri"
    assert call.args[0] == uri


def test_list_databases_keeps_kv_conninfo(tmpdir):
    """Same for a key=value conninfo string (which carries sslmode etc)."""
    kv = "host=somehost port=6000 user=someuser sslmode=verify-ca"
    path, call = _cli_conn_target([kv, "-l"], tmpdir)
    assert path == "uri"
    assert call.args[0] == kv


def test_ping_keeps_uri(tmpdir):
    """--ping has the same connection-string handling as -l."""
    uri = "postgresql://someuser@somehost:6000/somedb"
    path, call = _cli_conn_target([uri, "--ping"], tmpdir)
    assert path == "uri"
    assert call.args[0] == uri


def test_list_databases_without_conn_string_uses_postgres(tmpdir):
    """Without a connection string, -l still connects to the postgres db."""
    path, call = _cli_conn_target(["-h", "somehost", "-U", "someuser", "-l"], tmpdir)
    assert path == "plain"
    assert call.args[0] == "postgres"  # database


def test_list_databases_keeps_plain_dbname(tmpdir):
    """psql -l connects to the named database and lists from there
    (psql -l nonexistent fails with "database does not exist"), so a
    plain db name is kept."""
    path, call = _cli_conn_target(["mydb", "-l"], tmpdir)
    assert path == "plain"
    assert call.args[0] == "mydb"


def test_list_databases_no_dbname_gets_postgres(tmpdir):
    """With no database at all, -l connects to "postgres"."""
    path, call = _cli_conn_target(["-l"], tmpdir)
    assert path == "plain"
    assert call.args[0] == "postgres"


def test_list_databases_conn_string_without_dbname_falls_back(tmpdir):
    """A connection string with no database of its own gets "postgres" for -l:
    libpq would otherwise default to the OS user name, which rarely exists."""
    kv = "host=somehost user=someuser sslmode=verify-ca"
    path, call = _cli_conn_target([kv, "-l"], tmpdir)
    assert path == "uri"
    assert call.args[0] == kv  # connection string preserved
    assert call.kwargs["dbname"] == "postgres"  # only the missing db is filled in


def test_list_databases_conn_string_keeps_its_own_dbname(tmpdir):
    """A connection string that names a database keeps it under -l."""
    uri = "postgresql://someuser@somehost:6000/somedb"
    path, call = _cli_conn_target([uri, "-l"], tmpdir)
    assert path == "uri"
    assert call.kwargs["dbname"] == ""  # no override


def test_conn_string_without_list_gets_no_dbname_override(tmpdir):
    """Outside -l/--ping the fallback must not kick in."""
    kv = "host=somehost user=someuser"
    path, call = _cli_conn_target([kv], tmpdir)
    assert path == "uri"
    assert call.kwargs["dbname"] == ""


def _effective_connect_timeout(tmpdir, cli_timeout=None, dsn_timeout=None, env=None, cfgval=None):
    """The connect_timeout that actually reaches the connection."""
    rc = str(tmpdir.join("rcfile"))
    with open(rc, "w") as f:
        f.write("[main]\n" + (f"connect_timeout = {cfgval}\n" if cfgval else ""))
    environ = {k: v for k, v in os.environ.items() if k != "PGCONNECT_TIMEOUT"}
    if env:
        environ["PGCONNECT_TIMEOUT"] = env
    with mock.patch.dict(os.environ, environ, clear=True):
        cli_obj = PGCli(pgclirc_file=rc, connect_timeout=cli_timeout)
        dsn = "postgresql://u@h:5432/db" + (f"?connect_timeout={dsn_timeout}" if dsn_timeout else "")
        captured = {}

        def fake(*a, **k):
            captured["dsn"] = k.get("dsn") or (a[5] if len(a) > 5 else None)
            captured["kwargs"] = k
            raise RuntimeError("stop")

        # connect() turns a failed connection into sys.exit(1); let it.
        with mock.patch("pgcli.main.PGExecute", side_effect=fake), pytest.raises(SystemExit):
            cli_obj.connect(dsn=dsn, host="h", port="5432", user="u", database="db")
        # pgcli passes its resolved timeout as a parameter and leaves the dsn
        # untouched; a timeout that came in the dsn stays there.
        from_kwargs = captured.get("kwargs", {}).get("connect_timeout")
        return from_kwargs or conninfo_to_dict(captured.get("dsn") or "").get("connect_timeout")


DSN_WITH_TIMEOUT = "postgresql://u@h:5432/db?connect_timeout=15"
DSN_PLAIN = "postgresql://u@h:5432/db"


@pytest.mark.parametrize(
    "explicit, dsn, kwargs, env, expected, why",
    [
        (None, DSN_PLAIN, {}, None, 30, "nothing else set, so the config default applies"),
        (None, DSN_WITH_TIMEOUT, {}, None, None, "the connection string already says so"),
        (None, DSN_PLAIN, {"connect_timeout": "9"}, None, None, "the caller already says so"),
        (None, DSN_PLAIN, {}, "7", None, "libpq reads $PGCONNECT_TIMEOUT itself"),
        (None, DSN_WITH_TIMEOUT, {}, "7", None, "the connection string beats the environment"),
        (3, DSN_WITH_TIMEOUT, {}, "7", 3, "--timeout beats everything"),
        (0, DSN_WITH_TIMEOUT, {}, None, 0, "--timeout 0 is meaningful, not unset"),
        (None, None, {}, None, 30, "no dsn at all"),
    ],
)
def test_get_connect_timeout(explicit, dsn, kwargs, env, expected, why):
    environ = {k: v for k, v in os.environ.items() if k != "PGCONNECT_TIMEOUT"}
    if env:
        environ["PGCONNECT_TIMEOUT"] = env
    with mock.patch.dict(os.environ, environ, clear=True):
        assert get_connect_timeout(explicit, dsn, kwargs, 30) == expected, why


def test_connect_timeout_config_default_reaches_the_connection(tmpdir):
    """The helper is actually wired into connect(): libpq's own default of 0
    waits until the OS gives up, which takes minutes."""
    assert _effective_connect_timeout(tmpdir) == "30"


def test_connect_timeout_config_value_used(tmpdir):
    assert _effective_connect_timeout(tmpdir, cfgval=45) == "45"


def test_connect_timeout_cli_reaches_the_connection(tmpdir):
    assert _effective_connect_timeout(tmpdir, cli_timeout=3, dsn_timeout=15, env="7") == "3"


def test_connect_timeout_config_value_must_be_a_number(tmpdir):
    """A typo in the config is reported instead of being silently ignored."""
    rc = str(tmpdir.join("rcfile"))
    with open(rc, "w") as f:
        f.write("[main]\nconnect_timeout = soon\n")
    with pytest.raises(ValueError):
        PGCli(pgclirc_file=rc)


def test_cli_timeout_flag_passed_to_pgcli():
    runner = CliRunner()
    with patch.object(PGCli, "__init__", autospec=True, return_value=None) as mock_pgcli:
        runner.invoke(cli, ["--timeout", "12", "mydb"])
        assert mock_pgcli.call_args[1]["connect_timeout"] == 12


@pytest.mark.parametrize(
    ("in_use", "sslmode", "expected"),
    [
        (True, "verify-ca", "SSL: on (sslmode=verify-ca)"),
        (False, "prefer", "SSL: off (sslmode=prefer)"),
        (False, None, "SSL: off"),
    ],
)
def test_ssl_banner(in_use, sslmode, expected):
    assert ssl_banner(in_use, sslmode) == expected


@pytest.mark.parametrize(
    ("in_use", "sslmode", "host", "warns"),
    [
        # prefer quietly fell back to plaintext against a remote server
        (False, "prefer", "db.example.com", True),
        # SSL negotiated: nothing to say
        (True, "prefer", "db.example.com", False),
        # explicit choices are the user's call
        (False, "disable", "db.example.com", False),
        (False, "allow", "db.example.com", False),
        # local connections are not worth a warning
        (False, "prefer", "localhost", False),
        (False, "prefer", "127.0.0.1", False),
        (False, "prefer", "::1", False),
        (False, "prefer", "/var/run/postgresql", False),
        (False, "prefer", None, False),
    ],
)
def test_plaintext_warning(in_use, sslmode, host, warns):
    warning = plaintext_warning(in_use, sslmode, host)
    assert bool(warning) is warns
    if warns:
        assert host in warning
        assert "sslmode=disable" in warning


def test_connect_warns_when_prefer_ended_unencrypted(tmpdir, capsys):
    # Through an SSH tunnel pgcli passes the real server as host and the
    # tunnel's 127.0.0.1 as hostaddr, so the host is what libpq reports.
    fake = mock.MagicMock()
    fake.ssl_state.return_value = (False, "prefer")
    fake.conn.info.host = "db.remote.example"
    with mock.patch("pgcli.main.PGExecute", return_value=fake):
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        cli.connect(database="d", host="db.remote.example", user="u", port="5432", passwd="p")
    err = capsys.readouterr().err
    assert "the connection to db.remote.example is not encrypted" in err


def test_connect_is_quiet_when_ssl_is_in_use(tmpdir, capsys):
    fake = mock.MagicMock()
    fake.ssl_state.return_value = (True, "prefer")
    fake.conn.info.host = "db.remote.example"
    with mock.patch("pgcli.main.PGExecute", return_value=fake):
        cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
        cli.connect(database="d", host="db.remote.example", user="u", port="5432", passwd="p")
    assert "not encrypted" not in capsys.readouterr().err


@dbtest
def test_tuples_only_sends_errors_to_stderr(executor, capsys):
    # The error of a failed statement travels in `status`, the footer -t
    # drops, so -t used to print nothing at all for a broken query.
    cli = PGCli(pgexecute=executor, tuples_only=True)
    output, query = cli._evaluate_command("select nope")
    assert not query.successful
    assert 'column "nope" does not exist' in capsys.readouterr().err
    assert not any("nope" in line for line in output)


@dbtest
def test_tuples_only_rows_stay_on_stdout(executor, capsys):
    cli = PGCli(pgexecute=executor, tuples_only=True)
    output, query = cli._evaluate_command("select 42")
    assert query.successful
    assert any("42" in line for line in output)
    assert capsys.readouterr().err == ""


@dbtest
def test_no_status_still_shows_errors(executor):
    cli = PGCli(pgexecute=executor)
    cli.show_status = False
    output, query = cli._evaluate_command("select nope")
    assert not query.successful
    assert any('column "nope" does not exist' in line for line in output)


def test_verbose_errors_off_says_so(tmpdir):
    # Precedence: '"Verbose errors " + "on." if flag else "off."' printed just "off.".
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    assert cli.toggle_verbose_errors("on")[0][3] == "Verbose errors on."
    assert cli.toggle_verbose_errors("off")[0][3] == "Verbose errors off."


def test_format_output_keeps_the_error_of_a_failed_statement():
    settings = OutputSettings(table_format="psql", show_status=False)
    assert list(format_output(None, None, None, "boom", settings, failed=True)) == ["boom"]
    assert list(format_output(None, None, None, "SELECT 1", settings)) == []


@dbtest
def test_auto_expand_works_without_a_prompt(executor):
    # -c/-f mode never builds the prompt, and --auto-vertical-output (or
    # \x auto, or auto_expand in the config) then failed every statement
    # with "'NoneType' object has no attribute 'output'". Output that is not
    # a terminal gets the plain table, as psql's \x auto does.
    cli = PGCli(pgexecute=executor, auto_vertical_output=True)
    assert cli.prompt_app is None
    with mock.patch("pgcli.main.sys.stdout.isatty", return_value=False):
        output, query = cli._evaluate_command("select 1 as a, 2 as b")
    assert query.successful
    assert not any("RECORD 1" in line for line in output)


@dbtest
def test_auto_expand_without_a_prompt_asks_the_terminal(executor):
    cli = PGCli(pgexecute=executor, auto_vertical_output=True)
    with (
        mock.patch("pgcli.main.sys.stdout.isatty", return_value=True),
        mock.patch("pgcli.main.shutil.get_terminal_size", return_value=os.terminal_size((5, 24))),
    ):
        output, query = cli._evaluate_command("select 1 as a, 2 as b")
    assert query.successful
    assert any("RECORD 1" in line for line in output)


@dbtest
def test_a_multi_line_ns_is_saved_whole_in_command_mode(executor, tmpdir):
    # PGExecute.run() exempts \ns from the backslash-ends-at-its-newline rule
    # (it saves a query, which may span lines). The -c/-f path kept its own
    # copy of the rule without the exemption: "\ns q select 1,\n2;" saved
    # "select 1," and ran "2" as SQL.
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    with mock.patch.object(cli, "echo_via_pager"):
        ok = cli._execute_statements("\\ns two_lines_cmd select 1 as a,\n2 as b;")
    from pgspecial.namedqueries import NamedQueries

    assert ok is True
    assert NamedQueries.instance.get("two_lines_cmd") == "select 1 as a,\n2 as b"


def test_split_meta_command_keeps_a_multi_line_copy_whole():
    # The newline cut of 20-oct-2026 left "\\copy (" without its TO clause and
    # pgspecial raised "Missing keyword in \\copy command": every export script
    # with a query in parentheses over several lines stopped producing its file.
    from pgcli.pgexecute import split_meta_command

    copy = "\\copy (\n  select 1 as a,\n         2 as b\n) to 'out.csv' with (format csv, header true)"
    assert split_meta_command(copy) == (copy, "")
    assert split_meta_command(copy + ";\n") == (copy + ";\n", "")  # returned as given, run() strips it


def test_split_meta_command_still_cuts_the_other_commands_at_their_newline():
    from pgcli.pgexecute import split_meta_command

    assert split_meta_command("\\restrict KEY\nselect 1;") == ("\\restrict KEY", "select 1;")
    assert split_meta_command("\\echo x\nselect 1;") == ("\\echo x", "select 1;")
    assert split_meta_command("select 1\n+ 1;") == ("select 1\n+ 1;", "")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # psql's one-line \copy, no semicolon: the next line is a statement of its own
        ("\\copy t to 'a.csv' csv\nselect 1;", ("\\copy t to 'a.csv' csv", "select 1;")),
        ("\\copy (select 1) to 'a.csv'\nselect 2;", ("\\copy (select 1) to 'a.csv'", "select 2;")),
        # a multi-line query ends where its parentheses close
        ("\\copy (\n select 1\n) to 'a.csv'\nselect 2;", ("\\copy (\n select 1\n) to 'a.csv'", "select 2;")),
        # parentheses and newlines inside literals, identifiers, comments and $$ do not count
        (
            "\\copy (\n select ')' as \"x)\" -- )\n /* ) */ , $$\n)$$ as d, E'\\')' as e\n) to 'a.csv'\nselect 2;",
            ("\\copy (\n select ')' as \"x)\" -- )\n /* ) */ , $$\n)$$ as d, E'\\')' as e\n) to 'a.csv'", "select 2;"),
        ),
        # never closed: left whole for pgspecial to report
        ("\\copy (\n select 1\nto 'a.csv'", ("\\copy (\n select 1\nto 'a.csv'", "")),
    ],
)
def test_split_meta_command_ends_a_copy_where_its_parentheses_close(sql, expected):
    from pgcli.pgexecute import split_meta_command

    assert split_meta_command(sql) == expected


@dbtest
@pytest.mark.parametrize(
    "script",
    [
        # the fabric_cdp shape that broke on 26-oct-2026: leading comment, multi-line query
        "-- export\n\\copy (\n  select 1 as a,\n         ')' as b\n) to '{out}' with (format csv, header true);\nselect 42 as after;",
        # psql's one-line \copy without a semicolon, then a statement
        "\\copy (select 1 as a, ')' as b) to '{out}' with (format csv, header true)\nselect 42 as after;",
    ],
)
def test_copy_in_a_file_writes_its_csv_and_runs_what_follows(executor, tmpdir, script):
    out = tmpdir.join("out.csv")
    cli = PGCli(pgexecute=executor, pgclirc_file=str(tmpdir.join("rcfile")))
    with mock.patch.object(cli, "echo_via_pager") as pager:
        ok = cli._execute_statements(script.format(out=out))
    assert ok is True
    assert out.read() == "a,b\n1,)\n"
    assert any("42" in str(call) for call in pager.call_args_list)


def test_a_custom_log_file_name_is_honoured(tmpdir):
    # Only the directory of a configured log_file was used: ~/x/mylog.txt
    # ended up as ~/x/pgcli.log, with the comment in pgclirc describing a
    # /var/log attempt and a 30-day rotation that never existed.
    custom = str(tmpdir.join("mylog.txt"))
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.config = {"main": {"log_file": custom, "log_rotation_mode": "none", "log_destination": "default", "log_level": "INFO"}}
    cli.initialize_logging()
    assert os.path.exists(custom)
    assert not os.path.exists(str(tmpdir.join("pgcli.log")))


def test_a_directory_as_log_file_gets_pgcli_log_inside(tmpdir):
    log_dir = tmpdir.mkdir("logs")
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.config = {"main": {"log_file": str(log_dir), "log_rotation_mode": "none", "log_destination": "default", "log_level": "INFO"}}
    cli.initialize_logging()
    assert os.path.exists(str(log_dir.join("pgcli.log")))


def test_rotation_names_the_file_even_with_a_custom_log_file(tmpdir):
    custom = str(tmpdir.join("mylog.txt"))
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.config = {"main": {"log_file": custom, "log_rotation_mode": "date", "log_destination": "default", "log_level": "INFO"}}
    cli.initialize_logging()
    assert os.path.exists(str(tmpdir.join("pgcli-%s.log" % datetime.datetime.now().strftime("%Y%m%d"))))
    assert not os.path.exists(custom)


def test_the_debug_log_hides_role_passwords(tmpdir, caplog):
    # PGExecute masked PASSWORD '...' in its own log line, but PGCli logged the
    # raw statement first, so "alter role x password '...'" reached the log.
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.pgexecute = mock.Mock()
    cli.pgexecute.run.return_value = []
    with caplog.at_level(logging.DEBUG, logger="pgcli.main"):
        cli._evaluate_command("alter role bob password 's3cret'")
    assert "s3cret" not in caplog.text
    assert "password '***'" in caplog.text


def test_the_launch_params_log_hides_the_connection_string_password(tmpdir, monkeypatch, caplog):
    from pgcli.main import cli as pgcli_cli

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmpdir.join("xdg-config")))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmpdir.join("xdg-state")))
    with (
        mock.patch.object(PGCli, "connect_uri"),
        mock.patch.object(PGCli, "run_cli"),
        caplog.at_level(logging.DEBUG, logger="pgcli.main"),
    ):
        CliRunner().invoke(pgcli_cli, ["postgresql://u:s3cret@db.internal/appdb", "-c", "select 1", "--pgclirc", str(tmpdir.join("rc"))])
    assert "Launch Params" in caplog.text
    assert "s3cret" not in caplog.text
    assert "u:***@db.internal" in caplog.text


def test_auto_expand_never_widens_rows_written_to_an_output_file(tmpdir):
    # psql's \x auto does not expand into \o files: the terminal's width says
    # nothing about the file.
    out = tmpdir.join("out.txt")
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")), auto_vertical_output=True, output_file=str(out))
    with mock.patch("pgcli.main.sys.stdout.isatty", return_value=True):
        assert cli._output_width() is None
    cli.output_file = None
    with mock.patch("pgcli.main.sys.stdout.isatty", return_value=False):
        assert cli._output_width() is None


@dbtest
def test_a_failed_role_password_statement_leaves_no_secret_in_the_log(executor, caplog):
    # The "sql:" part of the ERROR line was masked; the "error:" part quoted
    # the server's "LINE 1: alter role ... password 's3cret'" echo, the
    # traceback carried the message and the "status:" debug line the same, at
    # the default log level.
    cli = PGCli(pgexecute=executor)
    with caplog.at_level(logging.DEBUG, logger="pgcli"):
        output, query = cli._evaluate_command("alter role no_such_role_zz password 's3cretXYZ' loginn")
    assert not query.successful
    assert "error:" in caplog.text and "traceback:" in caplog.text
    assert "s3cretXYZ" not in caplog.text


def test_the_debug_log_has_one_handler_per_process(tmpdir):
    # Every PGCli() added a FileHandler to the "pgcli" logger and never
    # removed the previous one: records written once per handler, one open
    # descriptor per instance (349 after a run of this suite).
    logger = logging.getLogger("pgcli")
    before = len(logger.handlers)
    PGCli(pgclirc_file=str(tmpdir.join("rc1")))
    PGCli(pgclirc_file=str(tmpdir.join("rc2")))
    cli = PGCli(pgclirc_file=str(tmpdir.join("rc3")))
    cli.initialize_logging()
    assert len(logger.handlers) <= before + 1
    assert len([h for h in logger.handlers if h.get_name() == "pgcli"]) == 1
    assert len([h for h in logging.getLogger("pgspecial").handlers if h.get_name() == "pgcli"]) == 1


def test_an_error_running_a_command_is_logged_redacted(tmpdir, caplog):
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.commands = ["alter role bob password 's3cret'"]
    with (
        mock.patch.object(cli, "_execute_statements", side_effect=RuntimeError("boom: alter role bob password 's3cret'")),
        caplog.at_level(logging.ERROR, logger="pgcli.main"),
        pytest.raises(SystemExit) as e,
    ):
        cli.run_cli()
    assert e.value.code == 1
    assert "Error executing command" in caplog.text and "traceback:" in caplog.text
    assert "s3cret" not in caplog.text


def test_an_error_running_a_file_is_logged_redacted(tmpdir, caplog):
    script = tmpdir.join("script.sql")
    script.write("alter role bob password 's3cret';")
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.input_files = [str(script)]
    with (
        mock.patch.object(cli, "_execute_statements", side_effect=RuntimeError("boom: alter role bob password 's3cret'")),
        caplog.at_level(logging.ERROR, logger="pgcli.main"),
        pytest.raises(SystemExit) as e,
    ):
        cli.run_cli()
    assert e.value.code == 1
    assert "Error executing commands from file" in caplog.text
    assert "s3cret" not in caplog.text


def test_auto_expand_at_the_prompt_asks_the_prompt_for_its_width(tmpdir):
    cli = PGCli(pgclirc_file=str(tmpdir.join("rcfile")))
    cli.prompt_app = mock.MagicMock()
    cli.prompt_app.output.get_size.return_value.columns = 123
    assert cli._output_width() == 123
