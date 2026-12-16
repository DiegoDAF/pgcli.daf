"""
Steps for column completion: type a query, put the cursor at the bar, press
Tab and run what the completion left. When the right column is offered the
query runs and shows its value; when it is not, the bare prefix stays and the
server says the column does not exist.
"""

import time

from behave import when

import db_utils as dbutils
import wrappers

LEFT = "\x1b[D"


@when("we create the tables behave_users and behave_orders")
def step_create_completion_tables(context):
    cn = dbutils.create_cn(
        context.conf["host"],
        context.conf["pass"],
        context.conf["user"],
        context.conf["dbname"],
        context.conf["port"],
    )
    cn.autocommit = True
    with cn.cursor() as cur:
        cur.execute("drop table if exists behave_users, behave_orders")
        cur.execute("create table behave_users(zz_uname text)")
        cur.execute("create table behave_orders(order_id int)")
        # The value is built here, so the typed query never contains it.
        cur.execute("insert into behave_users values ('name' || 4242)")
        cur.execute("insert into behave_orders values (1)")
    cn.close()
    context.cli.sendline("\\refresh")
    # "restarted" when the refresh from startup is still running.
    wrappers.expect_exact(
        context,
        ["Auto-completion refresh started in the background.", "Auto-completion refresh restarted."],
        timeout=10,
    )
    wrappers.wait_prompt(context)
    # The refresh runs in a background thread; give it time to load the tables.
    time.sleep(3)


@when('we complete with tab at the bar in "{query}"')
def step_complete_at_bar(context, query):
    before, after = query.split("|")
    context.cli.send(before + after)
    context.cli.send(LEFT * len(after))
    time.sleep(1)
    context.cli.send("\t")
    time.sleep(1)
    # The first Enter closes the completion menu, the second runs the query.
    context.cli.send("\r")
    time.sleep(0.5)
    context.cli.send("\r")
