import os
import re
from textwrap import dedent

import psycopg
import pytest
from unittest.mock import patch, MagicMock
from pgspecial.main import PGSpecial, NO_QUERY
from utils import run, dbtest, requires_json, requires_jsonb

from pgcli.main import PGCli, exception_formatter as main_exception_formatter
from pgcli.packages.parseutils.meta import FunctionMetadata


def function_meta_data(
    func_name,
    schema_name="public",
    arg_names=None,
    arg_types=None,
    arg_modes=None,
    return_type=None,
    is_aggregate=False,
    is_window=False,
    is_set_returning=False,
    is_extension=False,
    arg_defaults=None,
):
    return FunctionMetadata(
        schema_name,
        func_name,
        arg_names,
        arg_types,
        arg_modes,
        return_type,
        is_aggregate,
        is_window,
        is_set_returning,
        is_extension,
        arg_defaults,
    )


@dbtest
def test_conn(executor):
    run(executor, """create table test(a text)""")
    run(executor, """insert into test values('abc')""")
    assert run(executor, """select * from test""", join=True) == dedent(
        """\
        +-----+
        | a   |
        |-----|
        | abc |
        +-----+
        SELECT 1"""
    )


@dbtest
def test_copy(executor):
    executor_copy = executor.copy()
    run(executor_copy, """create table test(a text)""")
    run(executor_copy, """insert into test values('abc')""")
    assert run(executor_copy, """select * from test""", join=True) == dedent(
        """\
        +-----+
        | a   |
        |-----|
        | abc |
        +-----+
        SELECT 1"""
    )


@dbtest
def test_bools_are_treated_as_strings(executor):
    run(executor, """create table test(a boolean)""")
    run(executor, """insert into test values(True)""")
    assert run(executor, """select * from test""", join=True) == dedent(
        """\
        +------+
        | a    |
        |------|
        | True |
        +------+
        SELECT 1"""
    )


@dbtest
def test_expanded_slash_G(executor, pgspecial):
    # Tests whether we reset the expanded output after a \G.
    run(executor, """create table test(a boolean)""")
    run(executor, """insert into test values(True)""")
    run(executor, r"""select * from test \G""", pgspecial=pgspecial)
    assert pgspecial.expanded_output is False


@dbtest
def test_schemata_table_views_and_columns_query(executor):
    run(executor, "create table a(x text, y text)")
    run(executor, "create table b(z text)")
    run(executor, "create view d as select 1 as e")
    run(executor, "create schema schema1")
    run(executor, "create table schema1.c (w text DEFAULT 'meow')")
    run(executor, "create schema schema2")

    # schemata
    # don't enforce all members of the schemas since they may include postgres
    # temporary schemas
    assert set(executor.schemata()) >= {
        "public",
        "pg_catalog",
        "information_schema",
        "schema1",
        "schema2",
    }
    assert executor.search_path() == ["pg_catalog", "public"]

    # tables
    assert set(executor.tables()) >= {
        ("public", "a"),
        ("public", "b"),
        ("schema1", "c"),
    }

    assert set(executor.table_columns()) >= {
        ("public", "a", "x", "text", False, None),
        ("public", "a", "y", "text", False, None),
        ("public", "b", "z", "text", False, None),
        ("schema1", "c", "w", "text", True, "'meow'::text"),
    }

    # views
    assert set(executor.views()) >= {("public", "d")}

    assert set(executor.view_columns()) >= {("public", "d", "e", "integer", False, None)}


@dbtest
def test_foreign_key_query(executor):
    run(executor, "create schema schema1")
    run(executor, "create schema schema2")
    run(executor, "create table schema1.parent(parentid int PRIMARY KEY)")
    run(
        executor,
        "create table schema2.child(childid int PRIMARY KEY, motherid int REFERENCES schema1.parent)",
    )

    assert set(executor.foreignkeys()) >= {("schema1", "parent", "parentid", "schema2", "child", "motherid")}


@dbtest
def test_functions_query(executor):
    run(
        executor,
        """create function func1() returns int
                     language sql as $$select 1$$""",
    )
    run(executor, "create schema schema1")
    run(
        executor,
        """create function schema1.func2() returns int
                     language sql as $$select 2$$""",
    )

    run(
        executor,
        """create function func3()
                     returns table(x int, y int) language sql
                     as $$select 1, 2 from generate_series(1,5)$$;""",
    )

    run(
        executor,
        """create function func4(x int) returns setof int language sql
                     as $$select generate_series(1,5)$$;""",
    )

    funcs = set(executor.functions())
    assert funcs >= {
        function_meta_data(func_name="func1", return_type="integer"),
        function_meta_data(
            func_name="func3",
            arg_names=["x", "y"],
            arg_types=["integer", "integer"],
            arg_modes=["t", "t"],
            return_type="record",
            is_set_returning=True,
        ),
        function_meta_data(
            schema_name="public",
            func_name="func4",
            arg_names=("x",),
            arg_types=("integer",),
            return_type="integer",
            is_set_returning=True,
        ),
        function_meta_data(schema_name="schema1", func_name="func2", return_type="integer"),
    }


@dbtest
def test_datatypes_query(executor):
    run(executor, "create type foo AS (a int, b text)")

    types = list(executor.datatypes())
    assert types == [("public", "foo")]


@dbtest
def test_database_list(executor):
    databases = executor.databases()
    assert "_test_db" in databases


@dbtest
def test_invalid_syntax(executor, exception_formatter):
    result = run(
        executor,
        "invalid syntax!",
        exception_formatter=lambda x: main_exception_formatter(x, verbose_errors=False),
    )
    assert 'syntax error at or near "invalid"' in result[0]
    assert "SQLSTATE" not in result[0]


@dbtest
def test_invalid_syntax_verbose(executor):
    result = run(
        executor,
        "invalid syntax!",
        exception_formatter=lambda x: main_exception_formatter(x, verbose_errors=True),
    )
    fields = r"""
Severity: ERROR
Severity \(non-localized\): ERROR
SQLSTATE code: 42601
Message: syntax error at or near "invalid"
Position: 1
File: scan\.l
Line: \d+
Routine: scanner_yyerror
    """.strip()
    assert re.search(fields, result[0])


@dbtest
def test_invalid_column_name(executor, exception_formatter):
    result = run(executor, "select invalid command", exception_formatter=exception_formatter)
    assert 'column "invalid" does not exist' in result[0]


@pytest.fixture(params=[True, False])
def expanded(request):
    return request.param


@dbtest
def test_unicode_support_in_output(executor, expanded):
    run(executor, "create table unicodechars(t text)")
    run(executor, "insert into unicodechars (t) values ('é')")

    # See issue #24, this raises an exception without proper handling
    assert "é" in run(executor, "select * from unicodechars", join=True, expanded=expanded)


@dbtest
def test_not_is_special(executor, pgspecial):
    """is_special is set to false for database queries."""
    query = "select 1"
    result = list(executor.run(query, pgspecial=pgspecial))
    success, is_special = result[0][5:]
    assert success is True
    assert is_special is False


@dbtest
def test_execute_from_file_no_arg(executor, pgspecial):
    r"""\i without a filename returns an error."""
    result = list(executor.run(r"\i", pgspecial=pgspecial))
    status, sql, success, is_special = result[0][3:]
    assert "missing required argument" in status
    assert success is False
    assert is_special is True


@dbtest
@patch("pgcli.main.os")
def test_execute_from_file_io_error(os, executor, pgspecial):
    r"""\i with an os_error returns an error."""
    # Inject an OSError.
    os.path.expanduser.side_effect = OSError("test")

    # Check the result.
    result = list(executor.run(r"\i test", pgspecial=pgspecial))
    status, sql, success, is_special = result[0][3:]
    assert status == "test"
    assert success is False
    assert is_special is True


@dbtest
def test_execute_from_commented_file_that_executes_another_file(executor, pgspecial, tmpdir):
    # https://github.com/dbcli/pgcli/issues/1336
    sqlfile1 = tmpdir.join("test01.sql")
    sqlfile1.write("-- asdf \n\\h")
    sqlfile2 = tmpdir.join("test00.sql")
    sqlfile2.write("--An useless comment;\nselect now();\n-- another useless comment")

    rcfile = str(tmpdir.join("rcfile"))
    print(rcfile)
    cli = PGCli(pgexecute=executor, pgclirc_file=rcfile)
    assert cli is not None
    statement = "--comment\n\\h"
    result = run(executor, statement, pgspecial=cli.pgspecial)
    assert result is not None
    assert result[0].find("ALTER TABLE")


@dbtest
def test_execute_commented_first_line_and_special(executor, pgspecial, tmpdir):
    # just some base cases that should work also
    statement = "--comment\nselect now();"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "now" in result

    statement = "/*comment*/\nselect now();"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "now" in result

    # https://github.com/dbcli/pgcli/issues/1362
    statement = "--comment\n\\h"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = "--comment1\n--comment2\n\\h"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = "/*comment*/\n\\h;"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = r"""/*comment1
    comment2*/
    \h"""
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = """/*comment1
    comment2*/
    /*comment 3
    comment4*/
    \\h"""
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = "    /*comment*/\n\\h;"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = "/*comment\ncomment line2*/\n\\h;"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    statement = "          /*comment\ncomment line2*/\n\\h;"
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result
    assert "ABORT" in result

    # With strip_comments=True, trailing comments are removed before execution,
    # so \h executes without the comment argument and shows full help.
    statement = """\\h /*comment4 */"""
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result or "No help" in result

    statement = r"""/*comment1*/
    \h
    /*comment4 */"""
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result or "No help" in result

    statement = """/*comment1
    comment3
    comment2*/
    \\h
    /*comment4
    comment5
    comment6*/"""
    result = run(executor, statement, join=True, pgspecial=pgspecial)
    assert result is not None
    assert "ALTER" in result or "No help" in result


@dbtest
def test_execute_commented_first_line_and_normal(executor, pgspecial, tmpdir):
    # https://github.com/dbcli/pgcli/issues/1403

    # just some base cases that should work also
    statement = "--comment\nselect now();"
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[1].find("now") >= 0

    statement = "/*comment*/\nselect now();"
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[1].find("now") >= 0

    # this simulates the original error (1403) without having to add/drop tables
    # since it was just an error on reading input files and not the actual
    # command itself

    # test that the statement works
    statement = """VALUES (1, 'one'), (2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # test the statement with a \n in the middle
    statement = """VALUES (1, 'one'),\n (2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # test the statement with a newline in the middle
    statement = """VALUES (1, 'one'),
     (2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # now add a single comment line
    statement = """--comment\nVALUES (1, 'one'), (2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # doing without special char \n
    statement = """--comment
    VALUES (1,'one'),
    (2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # two comment lines
    statement = """--comment\n--comment2\nVALUES (1,'one'), (2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # doing without special char \n
    statement = """--comment
    --comment2
    VALUES (1,'one'), (2, 'two'), (3, 'three');
    """
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # multiline comment + newline in middle of the statement
    statement = """/*comment
comment2
comment3*/
VALUES (1,'one'),
(2, 'two'), (3, 'three');"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0

    # multiline comment + newline in middle of the statement
    # + comments after the statement
    statement = """/*comment
comment2
comment3*/
VALUES (1,'one'),
(2, 'two'), (3, 'three');
--comment4
--comment5"""
    result = run(executor, statement, pgspecial=pgspecial)
    assert result is not None
    assert result[5].find("three") >= 0


@dbtest
def test_multiple_queries_same_line(executor):
    result = run(executor, "select 'foo'; select 'bar'")
    assert len(result) == 12  # 2 * (output+status) * 3 lines
    assert "foo" in result[3]
    assert "bar" in result[9]


@dbtest
def test_multiple_queries_with_special_command_same_line(executor, pgspecial):
    result = run(executor, r"select 'foo'; \d", pgspecial=pgspecial)
    assert len(result) == 11  # 2 * (output+status) * 3 lines
    assert "foo" in result[3]
    # This is a lame check. :(
    assert "Schema" in result[7]


@dbtest
def test_multiple_queries_same_line_syntaxerror(executor, exception_formatter):
    result = run(
        executor,
        "select 'fooé'; invalid syntax é",
        exception_formatter=exception_formatter,
    )
    assert "fooé" in result[3]
    assert 'syntax error at or near "invalid"' in result[-1]


@pytest.fixture
def pgspecial():
    return PGCli().pgspecial


@dbtest
def test_special_command_help(executor, pgspecial):
    result = run(executor, "\\?", pgspecial=pgspecial)[1].split("|")
    assert "Command" in result[1]
    assert "Description" in result[2]


@dbtest
def test_bytea_field_support_in_output(executor):
    run(executor, "create table binarydata(c bytea)")
    run(executor, "insert into binarydata (c) values (decode('DEADBEEF', 'hex'))")

    assert "\\xdeadbeef" in run(executor, "select * from binarydata", join=True)


@dbtest
def test_unicode_support_in_unknown_type(executor):
    assert "日本語" in run(executor, "SELECT '日本語' AS japanese;", join=True)


@dbtest
def test_unicode_support_in_enum_type(executor):
    run(executor, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy', '日本語')")
    run(executor, "CREATE TABLE person (name TEXT, current_mood mood)")
    run(executor, "INSERT INTO person VALUES ('Moe', '日本語')")
    assert "日本語" in run(executor, "SELECT * FROM person", join=True)


@requires_json
def test_json_renders_without_u_prefix(executor, expanded):
    run(executor, "create table jsontest(d json)")
    run(executor, """insert into jsontest (d) values ('{"name": "Éowyn"}')""")
    result = run(executor, "SELECT d FROM jsontest LIMIT 1", join=True, expanded=expanded)

    assert '{"name": "Éowyn"}' in result


@requires_jsonb
def test_jsonb_renders_without_u_prefix(executor, expanded):
    run(executor, "create table jsonbtest(d jsonb)")
    run(executor, """insert into jsonbtest (d) values ('{"name": "Éowyn"}')""")
    result = run(executor, "SELECT d FROM jsonbtest LIMIT 1", join=True, expanded=expanded)

    assert '{"name": "Éowyn"}' in result


@dbtest
def test_date_time_types(executor):
    run(executor, "SET TIME ZONE UTC")
    assert run(executor, "SELECT (CAST('00:00:00' AS time))", join=True).split("\n")[3] == "| 00:00:00 |"
    assert run(executor, "SELECT (CAST('00:00:00+14:59' AS timetz))", join=True).split("\n")[3] == "| 00:00:00+14:59 |"
    assert run(executor, "SELECT (CAST('4713-01-01 BC' AS date))", join=True).split("\n")[3] == "| 4713-01-01 BC |"
    assert run(executor, "SELECT (CAST('4713-01-01 00:00:00 BC' AS timestamp))", join=True).split("\n")[3] == "| 4713-01-01 00:00:00 BC |"
    assert (
        run(
            executor,
            "SELECT (CAST('4713-01-01 00:00:00+00 BC' AS timestamptz))",
            join=True,
        ).split("\n")[3]
        == "| 4713-01-01 00:00:00+00 BC |"
    )
    assert (
        run(executor, "SELECT (CAST('-123456789 days 12:23:56' AS interval))", join=True).split("\n")[3] == "| -123456789 days, 12:23:56 |"
    )


@dbtest
@pytest.mark.parametrize("value", ["10000000", "10000000.0", "10000000000000"])
def test_large_numbers_render_directly(executor, value):
    run(executor, "create table numbertest(a numeric)")
    run(executor, f"insert into numbertest (a) values ({value})")
    assert value in run(executor, "select * from numbertest", join=True)


@dbtest
@pytest.mark.parametrize("command", ["di", "dv", "ds", "df", "dT"])
@pytest.mark.parametrize("verbose", ["", "+"])
@pytest.mark.parametrize("pattern", ["", "x", "*.*", "x.y", "x.*", "*.y"])
def test_describe_special(executor, command, verbose, pattern, pgspecial):
    # We don't have any tests for the output of any of the special commands,
    # but we can at least make sure they run without error
    sql = r"\{command}{verbose} {pattern}".format(**locals())
    list(executor.run(sql, pgspecial=pgspecial))


@dbtest
@pytest.mark.parametrize("sql", ["invalid sql", "SELECT 1; select error;"])
def test_raises_with_no_formatter(executor, sql):
    with pytest.raises(psycopg.ProgrammingError):
        list(executor.run(sql))


@dbtest
def test_on_error_resume(executor, exception_formatter):
    sql = "select 1; error; select 1;"
    result = list(executor.run(sql, on_error_resume=True, exception_formatter=exception_formatter))
    assert len(result) == 3


@dbtest
def test_on_error_stop(executor, exception_formatter):
    sql = "select 1; error; select 1;"
    result = list(executor.run(sql, on_error_resume=False, exception_formatter=exception_formatter))
    assert len(result) == 2


@dbtest
@pytest.mark.parametrize(
    "sql",
    [
        "copy (select 1) to stdout",
        "copy (select generate_series(1, 10000)) to stdout csv",
        "copy test from stdin",
    ],
)
def test_copy_stdout_stdin_does_not_break_connection(executor, exception_formatter, sql):
    run(executor, "create table test(a text)")
    try:
        result = run(executor, sql, exception_formatter=exception_formatter)
        assert "use \\copy instead" in result[-1]
        assert not executor.valid_transaction()
        assert run(executor, "select 42", join=True) == dedent(
            """\
            +----------+
            | ?column? |
            |----------|
            |       42 |
            +----------+
            SELECT 1"""
        )
    finally:
        # A connection stuck in COPY keeps its locks, which would block the
        # fixture from dropping the tables.
        executor.conn.close()


@dbtest
def test_copy_stdout_keeps_open_transaction(executor, exception_formatter):
    try:
        run(executor, "begin")
        run(executor, "copy (select 1) to stdout", exception_formatter=exception_formatter)
        assert executor.conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
        run(executor, "rollback")
        assert executor.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    finally:
        executor.conn.close()


@dbtest
def test_copy_stdout_is_cancelled_outside_a_transaction(executor, exception_formatter, monkeypatch):
    # Without the cancel, the error waits until every row has been read and discarded.
    cancels = []
    cancel = executor.conn.cancel
    monkeypatch.setattr(executor.conn, "cancel", lambda: cancels.append(1) or cancel())
    try:
        result = run(executor, "copy (select generate_series(1, 1000000)) to stdout", exception_formatter=exception_formatter)
        assert "use \\copy instead" in result[-1]
        assert cancels == [1]
        assert run(executor, "select 1", join=True).endswith("SELECT 1")
    finally:
        executor.conn.close()


@dbtest
def test_copy_stdout_in_a_transaction_keeps_its_work(executor, exception_formatter, monkeypatch):
    # A cancel would abort the transaction, so the commit would roll back the insert.
    cancels = []
    cancel = executor.conn.cancel
    monkeypatch.setattr(executor.conn, "cancel", lambda: cancels.append(1) or cancel())
    try:
        run(executor, "create table test(a text)")
        run(executor, "begin")
        run(executor, "insert into test values ('kept')")
        run(executor, "copy (select generate_series(1, 1000)) to stdout", exception_formatter=exception_formatter)
        assert cancels == []
        run(executor, "commit")
        assert run(executor, "select a from test", join=True).endswith("SELECT 1")
    finally:
        executor.conn.close()


@dbtest
@pytest.mark.parametrize(
    ("sql", "error"),
    [
        ("select from", psycopg.errors.SyntaxError),
        ("select * from no_such_table", psycopg.errors.UndefinedTable),
    ],
)
def test_other_programming_errors_are_not_rewritten(executor, sql, error):
    with pytest.raises(error) as excinfo:
        list(executor.run(sql))
    assert "\\copy" not in str(excinfo.value)
    assert run(executor, "select 1", join=True).endswith("SELECT 1")


# @dbtest
# def test_unicode_notices(executor):
#     sql = "DO language plpgsql $$ BEGIN RAISE NOTICE '有人更改'; END $$;"
#     result = list(executor.run(sql))
#     assert result[0][0] == u'NOTICE:  有人更改\n'


@dbtest
def test_nonexistent_function_definition(executor):
    with pytest.raises(RuntimeError):
        executor.view_definition("there_is_no_such_function")


@dbtest
def test_function_definition(executor):
    run(
        executor,
        """
            CREATE OR REPLACE FUNCTION public.the_number_three()
            RETURNS int
            LANGUAGE sql
            AS $function$
              select 3;
            $function$
    """,
    )
    executor.function_definition("the_number_three")


@dbtest
def test_streamed_notice_arrives_once_after_earlier_statements(executor):
    # Every statement registered a notice handler and none was removed, so
    # after N statements a NOTICE reached the streaming callback N + 1 times.
    seen = []
    for _ in range(5):
        list(executor.run("select 1", notice_callback=seen.append))
    list(executor.run("do $$ begin raise notice 'once'; end $$", notice_callback=seen.append))
    assert seen == ["once"]


@dbtest
def test_buffered_notice_shows_once_after_earlier_statements(executor):
    for _ in range(3):
        list(executor.run("select 1"))
    title = list(executor.run("do $$ begin raise notice 'once'; end $$"))[0][0]
    assert title.count("once") == 1


@dbtest
def test_function_notice_order(executor):
    run(
        executor,
        """
        CREATE OR REPLACE FUNCTION demo_order() RETURNS VOID AS
        $$
        BEGIN
            RAISE NOTICE 'first';
            RAISE NOTICE 'second';
            RAISE NOTICE 'third';
            RAISE NOTICE 'fourth';
            RAISE NOTICE 'fifth';
            RAISE NOTICE 'sixth';
        END;
        $$
        LANGUAGE plpgsql;
    """,
    )

    executor.function_definition("demo_order")

    result = run(executor, "select demo_order()")
    assert "first\nsecond\nthird\nfourth\nfifth\nsixth" in result[0]
    assert "+------------+" in result[1]
    assert "| demo_order |" in result[2]
    assert "|------------|" in result[3]
    assert "|            |" in result[4]
    assert "+------------+" in result[5]
    assert "SELECT 1" in result[6]


@dbtest
def test_view_definition(executor):
    run(executor, "create table tbl1 (a text, b numeric)")
    run(executor, "create view vw1 AS SELECT * FROM tbl1")
    run(executor, "create materialized view mvw1 AS SELECT * FROM tbl1")
    result = executor.view_definition("vw1")
    assert 'VIEW "public"."vw1" AS' in result
    assert "FROM tbl1" in result
    # import pytest; pytest.set_trace()
    result = executor.view_definition("mvw1")
    assert "MATERIALIZED VIEW" in result


@dbtest
def test_nonexistent_view_definition(executor):
    with pytest.raises(RuntimeError):
        executor.view_definition("there_is_no_such_view")
    with pytest.raises(RuntimeError):
        executor.view_definition("mvw1")


def _abort_transaction(executor):
    """Open a transaction and fail a statement inside it, so the server
    rejects everything until ROLLBACK (SQLSTATE 25P02)."""
    with executor.conn.cursor() as cur:
        cur.execute("begin")
        with pytest.raises(psycopg.errors.DivisionByZero):
            cur.execute("select 1/0")


@dbtest
def test_function_definition_in_failed_transaction(executor):
    # Upstream issue #1392: \ef inside an aborted transaction took the whole
    # REPL down, because InFailedSqlTransaction is not a ProgrammingError and
    # run_cli() only catches RuntimeError around the editor commands.
    run(executor, "create or replace function the_number_three() returns int language sql as 'select 3'")
    _abort_transaction(executor)
    with pytest.raises(RuntimeError, match="current transaction is aborted"):
        executor.function_definition("the_number_three")
    executor.conn.rollback()


@dbtest
def test_view_definition_in_failed_transaction(executor):
    run(executor, "create table tbl1 (a text, b numeric)")
    run(executor, "create view vw1 AS SELECT * FROM tbl1")
    _abort_transaction(executor)
    with pytest.raises(RuntimeError, match="current transaction is aborted"):
        executor.view_definition("vw1")
    executor.conn.rollback()


@dbtest
def test_short_host(executor):
    with patch.object(executor, "host", "localhost"):
        assert executor.short_host == "localhost"
    with patch.object(executor, "host", "localhost.example.org"):
        assert executor.short_host == "localhost"
    with patch.object(executor, "host", "localhost1.example.org,localhost2.example.org"):
        assert executor.short_host == "localhost1"
    with patch.object(executor, "host", "ec2-11-222-333-444.compute-1.amazonaws.com"):
        assert executor.short_host == "ec2-11-222-333-444"
    with patch.object(executor, "host", "1.2.3.4"):
        assert executor.short_host == "1.2.3.4"


class VirtualCursor:
    """Mock a cursor to virtual database like pgbouncer."""

    def __init__(self):
        self.protocol_error = False
        self.protocol_message = ""
        self.description = None
        self.status = None
        self.statusmessage = "Error"

    def execute(self, *args, **kwargs):
        self.protocol_error = True
        self.protocol_message = "Command not supported"


@dbtest
def test_exit_without_active_connection(executor):
    quit_handler = MagicMock()
    pgspecial = PGSpecial()
    pgspecial.register(
        quit_handler,
        "\\q",
        "\\q",
        "Quit pgcli.",
        arg_type=NO_QUERY,
        case_sensitive=True,
        aliases=(":q",),
    )

    with patch.object(executor.conn, "cursor", side_effect=psycopg.InterfaceError("I'm broken!")):
        # we should be able to quit the app, even without active connection
        run(executor, "\\q", pgspecial=pgspecial)
        quit_handler.assert_called_once()

        # an exception should be raised when running a query without active connection
        with pytest.raises(psycopg.InterfaceError):
            run(executor, "select 1", pgspecial=pgspecial)


@dbtest
def test_hash_operator_survives_execution(executor):
    """# is bitwise XOR in PostgreSQL (issue #1646). The unit tests cover
    strip_trailing_comments(); this one covers the call site, so removing it
    from run() cannot go unnoticed: the answer would silently become 17."""
    result = list(executor.run("select 17 # 5 as answer"))
    rows = list(result[0][1])
    assert rows == [(20,)]


@dbtest
def test_trailing_comment_is_still_stripped_at_execution(executor, pgspecial):
    """The other half: what #1559 fixed must keep working. The observable case
    is \\G, which is only recognised at the end of the input, so the trailing
    comment has to be gone by then. Without the strip the server gets
    "select 1 \\G -- note" and answers: syntax error at or near "\\"."""
    result = list(executor.run("select 1 \\G -- a trailing note", pgspecial=pgspecial))
    # The row comes back at all: without the strip this is a syntax error.
    assert list(result[0][1]) == [(1,)]


@dbtest
def test_explain_mode_keeps_a_hand_written_explain(executor):
    """With F5 on, prepending the fixed prefix to a statement that already is
    an EXPLAIN produced "EXPLAIN (...) explain (...)" and a syntax error. The
    user's own options must reach the server instead."""
    result = list(executor.run("explain (analyze, verbose, buffers) select 1", explain_mode=True))
    rows = list(result[0][1])
    plan = rows[0][0]
    # FORMAT JSON is added for the visualizer, so the plan comes back as JSON
    # carrying the timings ANALYZE asked for.
    assert "Actual Total Time" in str(plan)


@dbtest
def test_explain_mode_still_wraps_plain_sql(executor):
    result = list(executor.run("select 1", explain_mode=True))
    assert "Actual Total Time" in str(list(result[0][1])[0][0])


@dbtest
def test_explain_mode_does_not_wrap_special_command(executor):
    """A special command (\\q) must still be dispatched as special -- NOT wrapped
    with the EXPLAIN prefix -- when explain mode (F5) is on.

    Regression for the bug where explain mode prepended ``EXPLAIN (...)`` to every
    input, turning ``\\q``/``\\d``/``exit`` into invalid SQL and leaving the user
    unable to even quit.
    """
    quit_handler = MagicMock()
    pgspecial = PGSpecial()
    pgspecial.register(
        quit_handler,
        "\\q",
        "\\q",
        "Quit pgcli.",
        arg_type=NO_QUERY,
        case_sensitive=True,
        aliases=(":q",),
    )
    with patch.object(executor, "execute_normal_sql") as normal_sql:
        list(executor.run("\\q", pgspecial=pgspecial, explain_mode=True))

    quit_handler.assert_called_once()  # special dispatched despite explain mode
    normal_sql.assert_not_called()  # never shipped to the server as SQL


@dbtest
def test_explain_mode_describe_command_runs_as_special(executor, pgspecial):
    """A real describe command (\\dt) runs as special, not EXPLAIN-wrapped, under
    explain mode."""
    with patch.object(executor, "execute_normal_sql") as normal_sql:
        result = list(executor.run("\\dt", pgspecial=pgspecial, explain_mode=True))

    normal_sql.assert_not_called()
    assert result[0][6] is True  # is_special flag set


@dbtest
def test_explain_mode_wraps_normal_sql(executor, pgspecial):
    """Normal SQL is still wrapped with the EXPLAIN prefix when explain mode is on."""
    with patch.object(executor, "execute_normal_sql", return_value=("", None, None, "")) as normal_sql:
        list(executor.run("select 1", pgspecial=pgspecial, explain_mode=True))

    normal_sql.assert_called_once()
    sent = normal_sql.call_args.args[0]
    assert sent == executor.explain_prefix() + "select 1"


@dbtest
def test_explain_mode_strips_G_suffix(executor, pgspecial):
    """`select ... \\G` under explain mode strips the \\G and wraps the clean SQL,
    instead of shipping a stray trailing backslash to the server."""
    with patch.object(executor, "execute_normal_sql", return_value=("", None, None, "")) as normal_sql:
        list(executor.run("select 1 \\G", pgspecial=pgspecial, explain_mode=True))

    sent = normal_sql.call_args.args[0]
    assert sent == executor.explain_prefix() + "select 1"
    assert "\\G" not in sent


@dbtest
def test_virtual_database(executor):
    virtual_connection = MagicMock()
    virtual_connection.cursor.return_value = VirtualCursor()
    with patch.object(executor, "conn", virtual_connection):
        result = run(executor, "select 1")
        assert "Command not supported" in result


@dbtest
def test_unknown_backslash_command_friendly_error(executor, pgspecial):
    """An unrecognized backslash command fails client-side with a friendly
    message instead of being shipped to the server as SQL."""
    with patch.object(executor, "execute_normal_sql") as normal_sql:
        result = list(executor.run("\\set ON_ERROR_STOP on", pgspecial=pgspecial))

    normal_sql.assert_not_called()  # never sent to the server
    title, rows, headers, status, sql, success, is_special = result[0]
    assert success is False
    assert is_special is True
    assert "Unrecognized command: \\set" in status
    assert "not supported by pgcli" in status


@dbtest
def test_unknown_backslash_command_stops_multi_statement(executor, pgspecial):
    """A psql meta-command glued to the next statement (no semicolon) fails as
    one unit, and with on_error_resume=False nothing else runs."""
    with patch.object(executor, "execute_normal_sql") as normal_sql:
        result = list(executor.run("\\set FOO bar\n\nbegin; select 1;", pgspecial=pgspecial, on_error_resume=False))

    normal_sql.assert_not_called()
    assert len(result) == 1  # the select never ran
    assert "Unrecognized command: \\set" in result[0][3]


# When the client encoding is one psycopg cannot decode (e.g. SQL_ASCII),
# text columns come back as raw bytes. See issues #1484 and #1518.


# psycopg rejects COPY ... TO STDOUT / FROM STDIN, but only once the server has
# entered the COPY state, which used to leave the connection busy for the rest
# of the session.


@dbtest
@pytest.mark.parametrize("sql", ["copy tbl to stdout", "copy tbl from stdin"])
def test_copy_stdio_leaves_the_connection_usable(executor, sql):
    run(executor, "create table tbl(a int)")
    run(executor, "insert into tbl values (1)")

    with pytest.raises(psycopg.ProgrammingError) as excinfo:
        run(executor, sql)

    assert "\\copy" in str(excinfo.value)
    assert executor.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    # The real regression: the next statement used to fail with
    # "another command is already in progress".
    assert run(executor, "select 42 as still_alive")


@dbtest
def test_other_programming_errors_are_not_swallowed(executor):
    """Only a COPY that left the connection ACTIVE gets the special handling."""
    with pytest.raises(psycopg.ProgrammingError) as excinfo:
        run(executor, "select %s")

    assert "\\copy" not in str(excinfo.value)


def _refused_copy_to_stdout(executor):
    """Run a COPY to stdout, which pgcli refuses, watching whether it gets cancelled."""
    with patch.object(executor.conn, "cancel", wraps=executor.conn.cancel) as cancel:
        with pytest.raises(psycopg.ProgrammingError):
            list(executor.run("copy (select generate_series(1, 100000)) to stdout"))
    return cancel


@dbtest
def test_copy_to_stdout_is_cancelled_outside_a_transaction(executor):
    """Reading a big table to the end only to throw it away could take hours."""
    assert _refused_copy_to_stdout(executor).call_count == 1
    assert executor.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    assert run(executor, "select 1 as x", join=True)


@dbtest
def test_copy_to_stdout_is_read_to_the_end_when_the_cancel_fails(executor):
    with patch.object(executor.conn, "cancel", side_effect=psycopg.OperationalError("no route")):
        with pytest.raises(psycopg.ProgrammingError) as excinfo:
            run(executor, "copy (select generate_series(1, 100000)) to stdout")
    assert "\\copy" in str(excinfo.value)
    assert run(executor, "select 1 as x", join=True)


@dbtest
def test_copy_to_stdout_keeps_an_open_transaction(executor):
    """Cancelling would abort the transaction: its commit would turn into a rollback."""
    run(executor, "create table copy_tx(a int)")
    run(executor, "begin")
    run(executor, "insert into copy_tx values (1)")
    assert _refused_copy_to_stdout(executor).call_count == 0
    assert executor.conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
    run(executor, "commit")
    assert "| 1 |" in run(executor, "select * from copy_tx", join=True)


@dbtest
def test_get_socket_directory_decodes_sql_ascii_bytes(executor):
    with patch.object(executor.conn, "cursor") as mock_cursor:
        mock_cursor.return_value.__enter__.return_value.fetchone.return_value = (b"/var/run/postgresql",)
        assert executor.get_socket_directory() == "/var/run/postgresql"


@dbtest
def test_get_socket_directory_str_unchanged(executor):
    with patch.object(executor.conn, "cursor") as mock_cursor:
        mock_cursor.return_value.__enter__.return_value.fetchone.return_value = ("/var/run/postgresql",)
        assert executor.get_socket_directory() == "/var/run/postgresql"


@dbtest
def test_get_timezone_decodes_sql_ascii_bytes(executor):
    with patch.object(executor.conn, "cursor") as mock_cursor:
        mock_cursor.return_value.__enter__.return_value.fetchone.return_value = (b"America/Argentina/Buenos_Aires",)
        assert executor.get_timezone() == "America/Argentina/Buenos_Aires"


@dbtest
def test_get_timezone_str_unchanged(executor):
    with patch.object(executor.conn, "cursor") as mock_cursor:
        mock_cursor.return_value.__enter__.return_value.fetchone.return_value = ("UTC",)
        assert executor.get_timezone() == "UTC"


@dbtest
def test_functions_decodes_sql_ascii_bytes(executor):
    row = (
        b"public",
        b"func_with_default",
        [b"x"],
        [b"integer"],
        [b"i"],
        b"integer",
        False,
        False,
        False,
        False,
        b"'10'::integer, NULL",
    )
    with patch.object(executor.conn, "cursor") as mock_cursor:
        mock_cursor.return_value.__enter__.return_value.__iter__.return_value = iter([row])
        funcs = list(executor.functions())

    assert len(funcs) == 1
    func = funcs[0]
    assert func.schema_name == "public"
    assert func.func_name == "func_with_default"
    assert func.arg_names == ("x",)
    assert func.arg_types == ("integer",)
    assert func.arg_modes == ("i",)
    assert func.return_type == "integer"
    assert func.is_public is True
    assert func.arg_defaults == ("'10'::integer", "NULL")


@dbtest
def test_functions_str_unchanged(executor):
    row = (
        "public",
        "func_plain",
        ["x"],
        ["integer"],
        ["i"],
        "integer",
        False,
        False,
        False,
        False,
        None,
    )
    with patch.object(executor.conn, "cursor") as mock_cursor:
        mock_cursor.return_value.__enter__.return_value.__iter__.return_value = iter([row])
        funcs = list(executor.functions())

    assert len(funcs) == 1
    func = funcs[0]
    assert func.schema_name == "public"
    assert func.func_name == "func_plain"
    assert func.arg_names == ("x",)
    assert func.return_type == "integer"
    assert func.arg_defaults == ()


def _server_sees_ssl(executor):
    with executor.conn.cursor() as cur:
        cur.execute("select ssl from pg_stat_ssl where pid = pg_backend_pid()")
        return cur.fetchone()[0]


@dbtest
def test_ssl_state_matches_the_server(executor):
    # Whatever the test server is configured with, pgcli must report the
    # same thing the server sees for this backend. No sslmode is given, so
    # the effective value is libpq's default.
    in_use, sslmode = executor.ssl_state()
    assert in_use is _server_sees_ssl(executor)
    assert sslmode == os.environ.get("PGSSLMODE", "prefer")


@dbtest
def test_ssl_state_with_ssl_disabled():
    from pgcli.pgexecute import PGExecute
    from utils import POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_PORT, POSTGRES_USER

    executor = PGExecute("postgres", POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_HOST, POSTGRES_PORT, None, sslmode="disable")
    try:
        assert executor.ssl_state() == (False, "disable")
        assert _server_sees_ssl(executor) is False
    finally:
        executor.conn.close()


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("\\restrict KEY\nselect 1;", ("\\restrict KEY", "select 1;")),
        ("\\echo hi\n\\unrestrict KEY", ("\\echo hi", "\\unrestrict KEY")),
        ("\\ns q select 1,\n2", ("\\ns q select 1,\n2", "")),
        ("select 1,\n2", ("select 1,\n2", "")),
        ("\\dt", ("\\dt", "")),
        ("  \\d t\n", ("  \\d t\n", "")),  # nothing to cut: returned as given
    ],
)
def test_split_meta_command(sql, expected):
    from pgcli.pgexecute import split_meta_command

    assert split_meta_command(sql) == expected


@dbtest
def test_run_logs_no_secret_for_a_failed_role_password_statement(executor, caplog):
    # Pins the three log lines of run()/execute_normal_sql(): the pgspecial
    # attempt, the regular statement and the error with its traceback.
    import logging

    from pgspecial.main import PGSpecial

    with caplog.at_level(logging.DEBUG, logger="pgcli.pgexecute"):
        list(executor.run("alter role no_such_role_zz password 's3cretXYZ' loginn", PGSpecial(), exception_formatter=str))
    assert "Regular sql statement" in caplog.text and "error:" in caplog.text
    assert "s3cretXYZ" not in caplog.text


@dbtest
def test_full_databases_lists_each_database_size(executor):
    # -l shows the size the way \l+ does; the expected value comes from the
    # same server. template0 is compared exactly because nothing writes to it
    # between the two reads; the other sizes only have to look like sizes.
    rows, headers, status = executor.full_databases()
    assert headers[-1] == "Size"
    with executor.conn.cursor() as cur:
        cur.execute("select pg_catalog.pg_size_pretty(pg_catalog.pg_database_size('template0'))")
        (expected,) = cur.fetchone()
    sizes = {row[0]: row[-1] for row in rows}
    assert sizes["template0"] == expected
    assert all(re.fullmatch(r"\d+ (bytes|kB|MB|GB|TB|PB)", size) for size in sizes.values()), sizes


# A SQL_ASCII database validates nothing, so psycopg hands its text back as raw
# bytes. The fixture needs a database of its own; the connection is closed and
# the database dropped at the end.


def _rows(executor, sql):
    # ProtocolSafeCursor.execute() returns None, so conn.execute() cannot be chained.
    with executor.conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


@pytest.fixture
def sql_ascii_executor():
    from pgcli.pgexecute import PGExecute
    from utils import POSTGRES_HOST, POSTGRES_PASSWORD, POSTGRES_PORT, POSTGRES_USER, db_connection

    name = "_test_sql_ascii"
    with db_connection().cursor() as cur:
        cur.execute(f"drop database if exists {name}")
        cur.execute(f"create database {name} encoding 'SQL_ASCII' template template0 lc_collate 'C' lc_ctype 'C'")
    executor = PGExecute(database=name, user=POSTGRES_USER, host=POSTGRES_HOST, password=POSTGRES_PASSWORD, port=POSTGRES_PORT, dsn=None)
    run(executor, "create table t(id int, name text, tags text[], blob bytea)")
    # 63616fe9 is "caoé" in latin-1 and not valid UTF-8; 636166c3a9 is "café" in UTF-8.
    run(
        executor,
        "insert into t values"
        " (1, convert_from(decode('63616fe9', 'hex'), 'SQL_ASCII'),"
        "     array[convert_from(decode('e9', 'hex'), 'SQL_ASCII')], decode('e9', 'hex')),"
        " (2, convert_from(decode('636166c3a9', 'hex'), 'SQL_ASCII'), null, null)",
    )
    yield executor
    executor.conn.close()
    with db_connection().cursor() as cur:
        cur.execute(f"drop database {name}")


@dbtest
def test_sql_ascii_text_decodes_utf8_first_then_the_fallback(sql_ascii_executor):
    assert sql_ascii_executor.conn.info.encoding == "ascii"  # what psycopg returns bytes for
    rows = _rows(sql_ascii_executor, "select id, name, tags, current_database() from t order by 1")
    assert rows == [(1, "caoé", ["é"], "_test_sql_ascii"), (2, "café", None, "_test_sql_ascii")]


@dbtest
def test_sql_ascii_bytea_reads_like_in_a_utf8_database(sql_ascii_executor, executor):
    # bytea is text-loaded (register_typecasters), so its hex form is plain ASCII.
    [(blob,)] = _rows(sql_ascii_executor, "select blob from t where id = 1")
    assert blob == _rows(executor, "select '\\xe9'::bytea")[0][0] == "\\xe9"


@dbtest
def test_sql_ascii_output_shows_text_not_bytes(sql_ascii_executor):
    output = run(sql_ascii_executor, "select id, name, tags, blob from t order by 1", join=True)
    assert "caoé" in output and "café" in output and "{é}" in output and "\\xe9" in output
    assert "b'" not in output and "0x63616fe9" not in output


@dbtest
def test_sql_ascii_fallback_encoding_is_configurable(sql_ascii_executor):
    from pgcli.pgexecute import PGExecute

    e = sql_ascii_executor
    cp1252 = PGExecute(
        database=e.dbname, user=e.user, host=e.host, password=e.password, port=e.port, dsn=None, sql_ascii_fallback_encoding="cp1252"
    )
    try:
        # 0x80 is the euro sign in cp1252 and a control character in latin-1.
        run(cp1252, "insert into t values (3, convert_from(decode('80', 'hex'), 'SQL_ASCII'), null, null)")
        assert _rows(cp1252, "select name from t where id = 3") == [("€",)]
        assert _rows(e, "select name from t where id = 3") == [("\x80",)]
    finally:
        cp1252.conn.close()


@dbtest
def test_sql_ascii_copy_keeps_the_fallback_encoding(sql_ascii_executor):
    sql_ascii_executor.sql_ascii_fallback_encoding = "cp1252"
    clone = sql_ascii_executor.copy()
    try:
        assert clone.sql_ascii_fallback_encoding == "cp1252"
        assert _rows(clone, "select convert_from(decode('80', 'hex'), 'SQL_ASCII')") == [("€",)]
    finally:
        clone.conn.close()


def test_sql_ascii_rows_leaves_other_connections_to_psycopg():
    from pgcli.pgexecute import sql_ascii_rows

    cursor = MagicMock()
    cursor.connection.info.encoding = "utf-8"
    assert sql_ascii_rows("latin-1")(cursor) is tuple  # psycopg's own default row maker
    cursor.connection.info.encoding = "ascii"
    cursor.description = None
    assert sql_ascii_rows("latin-1")(cursor) is tuple


def test_sql_ascii_rows_decodes_nested_lists():
    from pgcli.pgexecute import sql_ascii_rows

    cursor = MagicMock()
    cursor.connection.info.encoding = "ascii"
    make_row = sql_ascii_rows("latin-1")(cursor)
    assert make_row((b"caf\xc3\xa9", [b"\xe9", [b"x"]], None, 3)) == ("café", ["é", ["x"]], None, 3)
