"""
Steps for the service file lookup: the per-user file first, then
$PGSYSCONFDIR/pg_service.conf, as libpq does.
"""

import os
import subprocess
import tempfile

from behave import when


def _service_section(context, name):
    return "[{name}]\nhost={host}\nport={port}\nuser={user}\ndbname={dbname}\n".format(
        name=name,
        host=context.conf["host"],
        port=context.conf["port"],
        user=context.conf["user"],
        dbname=context.conf["dbname"],
    )


def _run_service(context, env):
    cmd = ["pgcli", "--less-chatty", "service=behave_service", "-c", "select 'service_ok' as r"]
    result = subprocess.run(cmd, cwd=context.package_root, env=env, capture_output=True, timeout=10)
    context.cmd_output = result.stdout + result.stderr
    context.exit_code = result.returncode


@when("we connect to a service that only $PGSYSCONFDIR/pg_service.conf has")
def step_service_in_sysconfdir(context):
    with tempfile.TemporaryDirectory() as sysconfdir:
        with open(os.path.join(sysconfdir, "pg_service.conf"), "w") as f:
            f.write(_service_section(context, "behave_service"))
        # PGSERVICEFILE stays on the fixture file, which has no such service.
        env = dict(os.environ, PGSYSCONFDIR=sysconfdir)
        _run_service(context, env)


@when("we connect to a service that only ~/.pg_service.conf has, with PGSYSCONFDIR set")
def step_service_in_home_file(context):
    with tempfile.TemporaryDirectory() as home:
        with open(os.path.join(home, ".pg_service.conf"), "w") as f:
            f.write(_service_section(context, "behave_service"))
        sysconfdir = os.path.join(home, "sysconf")
        os.mkdir(sysconfdir)
        # Without PGSERVICEFILE the per-user file is ~/.pg_service.conf, and
        # PGSYSCONFDIR only adds the system file after it.
        env = dict(os.environ, HOME=home, PGSYSCONFDIR=sysconfdir)
        env.pop("PGSERVICEFILE", None)
        _run_service(context, env)
