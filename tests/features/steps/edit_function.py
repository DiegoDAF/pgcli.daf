"""
Steps for \\ef with a function signature, as psql takes it.
"""

from behave import when, then

import db_utils as dbutils
import wrappers


@when("we create two overloads of a function")
def step_create_overloads(context):
    cn = dbutils.create_cn(
        context.conf["host"],
        context.conf["pass"],
        context.conf["user"],
        context.conf["dbname"],
        context.conf["port"],
    )
    cn.autocommit = True
    with cn.cursor() as cur:
        cur.execute(
            "create or replace function public.behave_overload(integer) returns text language sql as $$ select 'overload_integer' $$"
        )
        cur.execute(
            "create or replace function public.behave_overload(text, double precision) returns text "
            "language sql as $$ select 'overload_text_double' $$"
        )
    cn.close()


@when("we edit the overload taking text and double precision")
def step_edit_overload(context):
    context.cli.sendline(r"\ef public.behave_overload(text, double precision)")
    wrappers.expect_exact(context, 'Entering Ex mode.  Type "visual" to go to Normal mode.', timeout=10)
    wrappers.expect_exact(context, ":", timeout=10)


@then("the editor shows the body of that overload")
def step_editor_shows_overload(context):
    context.cli.sendline("%p")
    wrappers.expect_exact(context, "overload_text_double", timeout=10)
    context.cli.sendline("q!")
    wrappers.wait_prompt(context)
    # Clear the function definition left in the prompt.
    context.cli.sendcontrol("c")
    context.atprompt = True


@then('pgcli shows "{text}"')
def step_pgcli_shows(context, text):
    wrappers.expect_exact(context, text, timeout=10)
