"""
Steps for the log file encoding: pgcli writes its log as UTF-8 whatever the
locale says, so non-ASCII text in errors is not lost.
"""

import os
import subprocess
import tempfile

from behave import when, then


@when("we run a query on a missing non-ASCII table under an ASCII locale")
def step_query_non_ascii_table_ascii_locale(context):
    context.log_dir = tempfile.mkdtemp(prefix="pgcli_log_")
    context.log_path = os.path.join(context.log_dir, "pgcli.log")
    rc = os.path.join(context.log_dir, "pgclirc")
    with open(rc, "w") as f:
        f.write(f"[main]\nlog_file = {context.log_path}\nlog_level = DEBUG\nkeyring = False\n")
    # An ASCII locale with neither UTF-8 mode nor locale coercion makes
    # open() default to ASCII, as a Windows code page does to cp1252.
    env = dict(os.environ, LC_ALL="C", LANG="C", PYTHONUTF8="0", PYTHONCOERCECLOCALE="0")
    env.pop("PYTHONIOENCODING", None)
    cmd = [
        "pgcli",
        "--less-chatty",
        "--pgclirc",
        rc,
        "-h",
        context.conf["host"],
        "-p",
        str(context.conf["port"]),
        "-U",
        context.conf["user"],
        "-d",
        context.conf["dbname"],
        "-c",
        'select * from U&"Caf\\00E9"',
    ]
    result = subprocess.run(cmd, cwd=context.package_root, env=env, capture_output=True, timeout=10)
    context.cmd_output = result.stdout + result.stderr
    context.exit_code = result.returncode


@then("the log file has the error naming that table")
def step_log_has_non_ascii_error(context):
    with open(context.log_path, encoding="utf-8") as f:
        log = f.read()
    for name in os.listdir(context.log_dir):
        os.remove(os.path.join(context.log_dir, name))
    os.rmdir(context.log_dir)
    assert 'relation "Café" does not exist' in log, f"Expected the error in the log, got: {log!r}"
