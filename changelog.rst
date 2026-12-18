Upcoming
========

Internal:
---------

* Upstream merged #1678 (``-t``/``--tuples-only`` failed with ``IndexError``
  on ``numeric`` and ``float`` columns, by PohpeDJH). The fork has not had
  that bug since 4.7.4, when numbers stopped going through ``align_decimals``
  and were right-aligned like psql, so its code stays as it was.

4.7.6 (2026-12-16) - upstream: 4.7.1
====================================

Bug fixes:
----------

* Two quick Ctrl-C on a long query cancel it on the server again. Since
  psycopg 3.3.9 a second Ctrl-C during its cancel closes the connection
  (psycopg #1435): the next statement worked, but the query kept running on
  the server, which only notices a closed client when it next sends it data.
  pgcli now sends the cancel again with the key libpq gave when connecting,
  which still reaches the backend after the connection is closed.
* Arrays show in Postgres format (``{a,b}``, ``{1.5,2}``) with the default
  ``[data_formats]``, instead of Python lists (``['a', 'b']``,
  ``[Decimal('1.5'), Decimal('2')]``). The array formatter only ran when a
  ``float`` format was set (upstream #1664, by jayhemnani9910).
* Completion treats the tables of a comma-separated ``FROM`` list like a single
  table, so upper-case names are folded: ``select  from USERS, ORDERS`` offered
  no columns (upstream #1662, by Lee Sang Gyu).
* ``\T sql-insert`` and ``sql-update`` double the single quotes inside values,
  so ``O'Brien`` gives ``'O''Brien'`` instead of broken SQL (upstream #1668,
  by Jay Hemnani).
* ``\T sql-insert`` and ``sql-update`` quote the schema and the table apart:
  ``public.people`` gives ``"public"."people"`` instead of the single
  identifier ``"public.people"`` (upstream #1669, by Jay Hemnani).
* The casing file and the log file are read and written as UTF-8 instead of
  the locale encoding, which broke non-ASCII identifiers and queries on
  Windows (upstream #1667, by Alex Castillo González).
* ``\ef`` selects an overloaded function by its argument types, as psql does:
  ``\ef public.example(text, double precision)`` opened nothing, and an
  ambiguous bare name said the function did not exist instead of PostgreSQL's
  "more than one function named" (upstream #1673, by Boulea7).
* ``row_limit`` applies to a ``with ... select`` and to a ``select`` over a
  subquery: the ``WITH`` was not taken as a ``SELECT``, and a ``LIMIT`` inside
  a subquery turned the limit off for the outer query (upstream #1675, by
  Manoj Kumar).
* Service files are looked up like libpq: the per-user file first
  (``%APPDATA%\postgresql\.pg_service.conf`` on Windows), then
  ``$PGSYSCONFDIR/pg_service.conf`` if the service is not there. The fork read
  ``$PGSYSCONFDIR/.pg_service.conf`` (with a dot) instead of the user's file,
  and never fell back to the system one (upstream #1658, by Wei-Lun Li).
* Completion recognizes CTEs declared with ``with recursive``, which were not
  taken as CTEs at all, so neither the CTE nor its columns were suggested
  (upstream #1670, by adityajai119).
* Completion offers the column names a CTE declares, as in
  ``with t(a, b) as (select x, y from z)``, instead of the ones of its query
  (upstream #1671, by adityajai119).

Internal:
---------

* Development guide: a "Before Opening a Pull Request" section asks to look
  for existing issues and PRs first, with a matching item in the pull request
  checklist (upstream #1666).
* Upstream merged #1674 (``apt-get update`` before installing pgbouncer in CI,
  which the fork already did) and #1636 (``COPY ... TO STDOUT``/``FROM STDIN``
  ended cleanly, the fork's ``_end_stray_copy`` already did the same).
* Python 3.10 is no longer supported and 3.15 is: ``requires-python`` is
  ``>=3.11`` and CI runs 3.11 to 3.15 (upstream #1676).
* CI also runs the unit and integration tests against PostgreSQL 15, 17 and
  19, besides 16 and 18.
* Integration (behave) scenarios for the bug fixes above: arrays,
  ``sql-insert``/``sql-update`` quoting, ``row_limit`` with CTEs and
  subqueries, service files, the UTF-8 log, ``\ef`` by signature, completion
  in CTEs and comma-separated ``FROM`` lists, and two quick Ctrl-C (through a
  TCP proxy that holds the cancel, so the second interrupt lands inside it).
  Each one fails without its fix.

4.7.5 (2026-11-24) - upstream: 4.7.1
====================================

Bug fixes:
----------

* ``copy ... to stdout`` is cancelled instead of read to the end before pgcli
  refuses it, which took as long as the whole table. Inside a transaction it is
  still read to the end, because a cancel would abort the transaction.
* Vi mode: leaving a Ctrl-R or Ctrl-S search started from insert mode goes back
  to insert mode instead of navigation mode, where Backspace only moved the
  cursor. Escape, ``/`` and ``?`` still end in navigation mode.
* Bash completion for ``pgcli_dump``, ``pgcli_dumpall`` and ``pgcli_isready``:
  ``--dsn`` aliases, ``--ssh-tunnel`` hosts and the wrapped tool's own long
  options. For ``pgcli``, ``-f``, ``-o``, ``--log-file`` and ``--pgclirc``
  complete file names, and ``--timeout``, ``--on-error``, ``--no-timings`` and
  ``--no-status`` are offered.
* Read ``alias_map_file`` as UTF-8 (with or without a BOM) instead of the
  locale encoding, which made non-ASCII aliases fail on Windows
  (upstream #1656, by Wei-Lun Li).

4.7.4 (2026-10-29) - upstream: 4.7.1
====================================

Features:
---------

* Add ``\cd`` and ``\ls`` filesystem commands, with path completion for
  filesystem-aware commands including ``\e``, ``\i``, ``\log-file``, and ``\o``
  (upstream #1613).
* ``-l``/``--list`` shows each database's size next to its access privileges,
  as ``\l+`` does: ``pg_size_pretty(pg_database_size())`` for the databases
  the user may connect to, ``No Access`` for the others.

Bug fixes:
----------

* On Windows the password file is read: by default at
  ``%APPDATA%\postgresql\pgpass.conf``, as libpq does, and without the 0600
  check, which libpq does not make there (Windows has no such mode bits).
  The SSH tunnel and the dump wrappers ignored every Windows user's file.
* ``Include`` in ``~/.ssh/config`` keeps a backslash that escapes nothing, as
  OpenSSH does: ``shlex`` dropped them all, so a Windows path such as
  ``C:\Users\me\.ssh\conf.d\*`` never matched.
* The history and log paths migrated to the state directory are normalised
  (``...\state/history`` on Windows).
* Fix the development setup instructions to activate the ``.venv`` directory
  created by ``uv venv`` (upstream #1650).
* A multi-line ``\copy (query) to 'file'`` works again. The 20-oct rule that
  ends a backslash command at its newline, psql's behaviour, was cutting
  ``\copy`` too, so the statement reached pgspecial as a bare ``\copy (`` and
  failed with "Missing keyword in \copy command. Either TO or FROM is
  required"; an export script run with ``-f`` produced no file. ``\copy`` now
  ends at the first newline where its parentheses are closed (quotes,
  comments and dollar quotes skipped), so a multi-line query stays whole and a
  psql-style one-line ``\copy`` without a semicolon still leaves the next line
  to run as its own statement.
* The ``float`` format of ``[data_formats]`` applies at last: the formatter was
  left to infer the column types from the values, and cli_helpers files float
  and Decimal alike under Decimal, which its number formatting does not treat
  as a number. The types now come from the cursor description (``float4``,
  ``float8`` and ``numeric`` as float, ``int2`` to ``int8`` as int), in the
  table and in the auto-vertical fallback.
* Number columns are right-aligned, as psql and pgAdmin show them: ``int2``,
  ``int4``, ``int8``, ``float4``, ``float8``, ``numeric``, ``oid``, ``xid``,
  ``xid8``, ``cid`` and ``money``, the types psql right-aligns. This replaces
  the decimal-point alignment, which once fed the real column types padded
  float and numeric values with spaces in csv and tsv output and crashed
  ``-t`` with "list index out of range".
* Text from a SQL_ASCII connection no longer comes out as hex (``0x63616fe9``)
  or as ``[b'\xe9']``: the server validates nothing there, so psycopg returns
  raw bytes, which pgcli now decodes as UTF-8 and, when that fails, with the
  new ``sql_ascii_fallback_encoding`` config option (``latin-1`` by default).
* ``--auto-vertical-output``, ``\x auto`` and ``auto_expand`` in the config work
  in ``-c``/``-f`` mode. The terminal width was read from the prompt, which
  those modes never build, so every statement failed with ``'NoneType' object
  has no attribute 'output'``. Without a prompt the terminal is asked directly,
  and only when the output is one: a pipe or a file gets the plain table, as
  with psql's ``\x auto``.

* ``\c db user otherhost`` to a server whose SSH tunnel cannot be opened keeps
  the current session, and so does the automatic reconnect when the bastion is
  down. The tunnel code exited the process on any failure, which was fine at
  startup and fatal once ``\c`` and the reconnect opened tunnels too. The dead
  tunnel stays registered after a failed reconnect, so the next one tries the
  bastion again.

* ``-f`` and ``-c`` no longer drop a leading ``LOAD``, ``REASSIGN OWNED`` or
  ``ANALYSE`` statement as "text before the statement". The detector that
  strips prose pasted from a chat missed those three keywords of the grammar,
  so a script that opened with ``load 'auto_explain';`` lost that statement and
  exited 0.

* Every fenced code block of a pasted markdown answer runs, not only the first
  one, and the report counts the blocks and mentions text outside them.

* A multi-line ``\ns`` in a ``-c`` string or an ``-f`` script saves the whole
  query. The rule that ends a backslash command at its newline exempts ``\ns``
  at the prompt, but the ``-c``/``-f`` path kept its own copy of the rule
  without the exemption, so ``\ns q select 1,\n2;`` saved ``select 1,`` and ran
  ``2`` as SQL. One shared function serves both paths now.

* An unquoted value with commas in ``dsn.d``, ``namedqueries.d``,
  ``[alias_dsn]`` or ``[named queries]`` is taken as written. ConfigObj split
  it into a list, so a multi-host DSN (``host=a,b port=5432 ...``) crashed
  ``pgcli --dsn`` with a traceback and made ``--list-dsn`` give up on every
  alias, and ``act = select pid, query from pg_stat_activity`` failed on
  ``\n act`` with "Bad arguments".

* ``--list-dsn`` hides the password of an alias in every spelling libpq
  accepts, ``sslpassword`` included. It masked ``://user:pass@`` only; a
  key=value alias with ``password=`` or a URL with ``?password=`` was printed
  with the secret.

* A custom ``log_file`` name is honoured with ``log_rotation_mode = none``.
  Only its directory was used, so ``log_file = ~/x/mylog.txt`` wrote
  ``~/x/pgcli.log``. The ``pgclirc`` comment, which described a
  ``/var/log/pgcli/pgcli.log`` attempt, a daily rotation keeping 30 days and
  ``pgcli.YYYY-MM-DD.log`` names that never existed, now describes the real
  behaviour.

* ``\v off`` prints "Verbose errors off." instead of "off.", and
  ``\c "my db"`` strips the quotes before asking for the database.

* The debug log no longer records passwords: the "Launch Params" line masked
  nothing of a connection string, the raw statement was logged before the
  ``PASSWORD '...'`` masking ran, and ``pgcli_dump --tunnel-verbose`` logged
  the child command line with ``-d postgresql://user:pass@...`` intact. The
  process title shown by ``ps`` also hides a password passed as ``?password=``
  in a URL's query string.

* A ``.pg_service.conf`` whose leading comment has non-ASCII characters parses
  again. The comment skipper advanced the text position by character count, so
  ``# Configuración`` put the parser down in the middle of the comment.

* The auto-vertical fallback gets one column type per column: a numeric column
  added two, shifting the type of every column after it, so the configured
  integer format skipped the integers that followed a numeric.

* The EXPLAIN visualizer describes ``CTE Scan`` (the table spelled it
  ``CTEScan``), ``Gather``, ``Gather Merge``, ``Memoize``, ``Incremental
  Sort``, ``WindowAgg``, ``Unique``, ``Materialize`` and the other common
  nodes instead of printing "Not found", and a plan without actual rows
  (``EXPLAIN (ANALYZE false, FORMAT JSON)`` with F5 on) no longer fails with
  ``KeyError: 'Rows Removed by Filter'``.

* ``--log-file`` and ``\log-file`` create their file readable by its owner
  only, like the history, the debug log and the config; an existing file the
  user owns is tightened the same way.

* An invalid regular expression in ``[ssh tunnels]`` or ``[dsn ssh tunnels]``
  is reported and skipped instead of being an uncaught ``re.error`` at every
  connection.

* A failure inside the background completion refresh is one line on the
  terminal, with the traceback in the log, and the extra connection it opened
  is closed. Python used to dump the whole traceback over the prompt and leave
  that connection open until exit; the previous completions stay in use either
  way.

* ``pgcli_isready`` reads the connection the way the dump wrappers do:
  ``--dsn ALIAS`` is the server to check (it only picked the tunnel and then
  checked ``localhost:5432``), a ``-d`` connection string counts for the tunnel
  decision, and ``-p abc`` is one line instead of a traceback.

* ``pgcli_dump`` and ``pgcli_dumpall`` read getopt's attached short options
  and flag clusters (``-hHOST``, ``-p5433``, ``-dDB``, ``-ch HOST``) for the
  tunnel decision; only the spaced forms were seen, so
  ``pgcli_dump -hdb.example.com mydb`` dialed the host directly and skipped
  its tunnel.

* A multi-host connection string (``host=a,b``, ``postgresql://a,b/db``) is
  refused only when an SSH tunnel would have to rewrite it. The URI form was
  refused before the tunnel decision, so a dump that needed no tunnel died
  with a message about tunnels, while the key=value form was quietly rewritten
  to one host with the tunnel pointed at ``a,b``.

* The EXPLAIN visualizer's exclusive time of a node above a ``CTE Scan`` no
  longer subtracts the scan's time, as pev meant: the port compared the node
  type against ``CTEScan``, so the exclusion never applied and the parent of a
  CTE scan showed less time than it spent.

* The debug log keeps one handler per process. Every ``PGCli()`` added a
  handler to the ``pgcli`` logger and never removed the previous one, so a
  reconfiguration wrote each record twice, and the test suite, which builds
  hundreds of them, ran out of file descriptors under a 300-descriptor limit.

* The log no longer gets a role password back through the server's error
  message. The ``sql:`` part of an ERROR line was masked, but the ``error:``
  part of the same line quoted the server's ``LINE 1: alter role x password
  '...'`` echo, and so did the traceback and the ``status:`` debug line, at
  the default log level. Error messages, tracebacks and statuses go through
  the same redaction now.

* The redaction knows every keyword libpq marks as a secret (read from libpq
  itself: ``password``, ``sslpassword`` and, with PostgreSQL 18,
  ``oauth_client_secret``), a URI with an empty user
  (``postgresql://:pass@host/db``), getopt's attached ``-dpassword=...``,
  connection strings inside SQL (``create subscription ... connection '...'``,
  ``dblink('...')``) and every spelling of a role password literal
  (``password'x'`` with no blank, a comment before it, ``U&'...'``, adjacent
  literals, a non-ASCII dollar tag). The process title masks URL passwords and
  key=value passwords in the same command line (it used to mask one kind or
  the other, so ``host=h password=x --ssh-tunnel ssh://me@bastion`` stayed in
  ``ps``), also hides ``sslpassword=`` and ``password = x``, and keeps the
  arguments that follow a masked password instead of cutting the title there.
  A URL whose query string holds ``@`` (``?application_name=me@laptop``) is no
  longer shown as a fake masked password by ``--list-dsn``. A tunnel URL
  written as ``ssh://user:password@bastion`` is masked in the log and in error
  messages, ``pgcli_isready -v`` redacts the command line it logs as the dump
  wrappers do, and ``pgcli_dump``, ``pgcli_dumpall`` and ``pgcli_isready``
  rewrite their own process title the way pgcli does.

* A reconnect through a revived SSH tunnel whose first connection attempt
  failed (bastion back before the network, database restarting) is retried
  through that tunnel. The connection parameters kept the dead local port, and
  every later reconnect replayed it for the rest of the session.

* ``\c`` to another server leaves the DSN alias behind: the prompt and the
  destructive-statement warning stop naming it, the reconnect no longer
  reopens the other server's tunnel through the alias's bastion, and ``\c``
  back to the alias's server gets the alias's tunnel again.

* A tunnel URL with an invalid port (``bastion:2222x``) and a connection
  string with a non-numeric port (``postgresql://h:abc/db``) are one line
  each instead of Python tracebacks. Stopping a tunnel whose forwarding
  thread never started no longer hangs, and Ctrl-C while the tunnel starts
  (at the passphrase prompt of a second authentication attempt) closes the
  first attempt's SSH session instead of leaving it open to the bastion.

* The dump wrappers read the database operand as a connection string, as
  pg_dump does: ``pgcli_dump postgresql://db.internal/mydb`` took its tunnel
  decision for localhost and pg_dump dialed the host directly. A keyword
  string without ``host=`` (``dbname=mydb user=bob``) counts as a connection
  string for the ``.pgpass`` lookup, ``pgcli_isready --dsn ALIAS --timeout 5``
  keeps the alias's database (``5`` used to replace it), and a dangling
  ``--host`` or ``--port`` is left for the tool to refuse instead of being
  rewritten twice.

* Saving a named query (``\ns``, ``\ne``) no longer drops every statement after
  the first when the text has a ``--`` comment. Line comments are turned into
  ``/* */`` before saving, and that pass rebuilt only the first statement, so
  ``select 1; select 2 -- note`` was stored as ``select 1;``.

* A NOTICE is shown once, not once per statement run so far. Each statement
  registered a notice handler that was never removed, and with the streamed
  NOTICE output every one of them echoed it: after ten statements a
  ``VACUUM VERBOSE`` printed each line eleven times.

* ``pgcli_dump`` and ``pgcli_dumpall`` refuse a URI with ``port=`` in its query
  string when tunnelling, as they already did for ``host=`` and ``hostaddr=``.
  libpq lets the query's port win over the URI's, so the rewritten
  ``postgresql://127.0.0.1:<tunnel>/db?port=5432`` sent pg_dump to port 5432 on
  this machine: with a local server there, the backup came from the wrong
  database, using the remote one's password.

* With ``stream_results`` on, or when pasted statements are echoed, the
  ``log_file`` / ``--log-file`` gets the result rows again. The live echo
  consumed the formatter's lazy output, so the log only got the timestamp and
  the query.

* ``pgcli_dump`` finds the database name the way pg_dump does, wherever it is
  on the command line. It only looked at the last argument, and took the value
  of any option other than ``-h``, ``-p``, ``-U``, ``-d``, ``-f`` and ``-F`` for
  the database, so ``-t public.orders`` asked ``.pgpass`` for a database
  called ``public.orders``, and ``pgcli_dump ventas -f out.sql`` did not see
  ``ventas`` at all.

* ``-v``/``--verbose`` reach pg_dump and pg_dumpall again, as their own verbose
  mode. The wrappers had taken them for the SSH tunnel debug output, which is
  now ``--tunnel-verbose``. ``pgcli_isready`` keeps ``-v``, since
  ``pg_isready`` has none.

* ``pgcli_dump --dsn ALIAS`` and ``pgcli_dumpall --dsn ALIAS`` use the alias as
  the connection, as ``pgcli --dsn`` does. The alias only picked the SSH tunnel:
  host, port, user, database and SSL settings were ignored, so the tunnel
  forwarded to ``localhost:5432`` on the far side and a DSN with
  ``sslmode=verify-ca`` and its CA bundle connected without them. The alias's
  connection string now reaches pg_dump as ``-d``; ``-h``, ``-p`` and ``-U``
  override it, a database name replaces its database, ``-d`` together with
  ``--dsn`` is refused, and a password in the alias travels in ``PGPASSWORD``,
  not on the command line. An unknown alias is an error, as in pgcli.

* A connection string the dump wrappers refuse (several hosts, ``host=`` or
  ``port=`` in a URI's query) or a non-numeric ``-p`` is reported in one red
  line instead of a Python traceback.

* ``\c db user otherhost port`` over an SSH tunnel connects to the other
  server. It kept the tunnel's ``hostaddr=127.0.0.1`` and dialed
  ``127.0.0.1:<port>``, a local server if one listens there, while the prompt
  showed the new host. Measured from a tunnelled DEV session: ``\c`` to
  another DEV cluster on 5432 reached this machine's own Postgres and failed
  only because its certificate did not match. ``\c`` to another server now
  gets its own tunnel when one is configured for it (or a direct connection
  when not), with ``.pgpass`` asked about the real server, and the previous
  tunnel is closed once the switch works or kept if it fails. ``\c`` to the
  same server, even naming its host and port, keeps the current endpoint.

* After ``\c`` to another database, the completion refresher reads that
  database. On a connection opened with a DSN it copied the original DSN and
  dropped what ``\c`` had changed, so completions came from the old database.

* Reconnecting after a dropped connection reopens the SSH tunnel when its SSH
  connection died instead of dialing the dead local port. A tunnel now counts
  as active only while its SSH transport is.

* ``\restrict`` (CVE-2025-8714) blocks meta-commands from the next statement
  on, also within the same pasted batch, as psql does line by line. The token
  was read once per submission, so pasting a dump that sets ``\restrict`` let
  the meta-commands after it in the paste run anyway.

* A backslash command ends at its line, as in psql, so the SQL on the next
  line runs as a statement instead of becoming its arguments. A pasted dump's
  ``\restrict KEY`` took the following line into its key, so the closing
  ``\unrestrict KEY`` never matched and the session stayed restricted. ``\ns``
  still saves a query that spans several lines.

Internal:
---------

* CI runs the unit tests on Windows too, against the PostgreSQL the
  ``windows-latest`` image ships; the tests that need POSIX file modes, device
  paths or FIFOs are skipped there, and the behave suite stays Linux-only
  (it drives pgcli through ``pexpect.spawn``).

4.7.3 (2026-10-19) - upstream: 4.7.1
====================================

Bug fixes:
----------

* ``pgcli_dump`` and ``pgcli_dumpall`` read the password file the way pgcli
  and libpq do. They had a looser reader of their own that ignored
  ``PGPASSFILE``, kept the backslash of an escaped ``\:`` (handing pg_dump a
  wrong password) and took a partial glob such as ``*.example.com`` as a
  pattern, which libpq reads literally. Measured on a real 451-entry file
  first: both readers agreed on every entry and on 110 DSN aliases, so the
  switch changes nothing there.

* ``%r`` and ``%p`` in a ``ProxyCommand`` from the SSH config now expand to the
  user and port the tunnel connects with, the tunnel URL first, as ssh does
  with the command line. paramiko used the Host block's ``User`` and ``Port``,
  so ``ssh://alice@db:2222`` handed the proxy ``blockuser`` and ``2022``, and it
  turned a literal ``%%`` into a broken token. ``%h`` and ``%n`` already
  matched. Tokens in ``ProxyJump`` stay as they were: OpenSSH 9.6 rejects them
  outright (``Invalid ProxyJump``), so there is no behaviour to match.

* ``-c`` together with ``-f`` ran only the ``-c``: the file was skipped
  without a word, a leftover of this fork's ``run_cli`` from before upstream
  made both run (#1542), as psql does. And the exit status now follows psql
  exactly: that of the last ``-c`` or ``-f``, a failed ``-c`` exits 1, and with
  ``on_error = STOP`` (psql's ``ON_ERROR_STOP``) the first failure stops the
  rest and a failed script exits 3 instead of 1. With ``RESUME`` a failed last
  ``-c`` exits 1 too, where it used to exit 0.

* A second Ctrl-C while a query is being cancelled no longer leaves the
  connection stuck. psycopg answers Ctrl-C by cancelling the query and then
  reading the server's reply; another Ctrl-C during that cleanup, easy over an
  SSH tunnel where it takes a round trip or two, cut it short, so the cancel
  could be lost, the query kept running on the server and every later
  statement failed with ``another command is already in progress``. After a
  cancelled query pgcli now checks the connection: if it is still busy it
  cancels again and reads the reply, and if the server does not answer within
  5 seconds, or yet another Ctrl-C arrives, it cancels (ignoring Ctrl-C for
  the at most 2 seconds that takes, so the query never outlives the session)
  and closes the connection so the next statement reconnects.

* ``-t``/``--tuples-only`` no longer hides SQL errors. The error of a failed
  statement travels where the status footer (``SELECT 3``) does, and ``-t``
  drops that footer, so a broken query printed nothing at all: the only sign
  was the exit code. Errors now go to stderr under ``-t``, as with
  ``psql -t``, so stdout still carries only rows. ``--no-status`` hid them the
  same way and now keeps them.

* ``pgcli service=name`` honors every setting in the service, not just host,
  port, user, dbname and password. ``sslmode``, ``sslrootcert``, ``sslcert``,
  ``sslkey``, ``application_name``, ``connect_timeout`` and the rest were
  dropped, so a service asking for ``sslmode=require`` connected without SSL
  where ``psql service=name`` refuses. The remaining keys now reach libpq
  as written, and the service's own values win over pgcli's defaults.
  Upstream issue #1474.

* When the SSH server cannot open the forwarded connection, pgcli now says so:
  ``SSH tunnel: bastion could not open a connection to db.internal:5432: Name
  or service not known``, followed by a hint to check the host and port. It
  used to print paramiko's raw ``Secsh channel 0 open FAILED`` line and then
  libpq's "server closed the connection unexpectedly", which points at the
  database. A typo in a DSN host, which only the far side fails to resolve,
  looked like a server crash. The raw paramiko line now goes to the log.

* A ``-c`` string or a script that starts with a blank line no longer reports
  ``1 line(s) of text before the statement removed``. The markdown stripper
  counted every line before the first statement, blank ones included, so a
  shell heredoc or a ``-c "`` followed by a newline was reported as if prose
  had been dropped. Only lines that carried something are counted now, and
  text made of blank lines only is passed through untouched.

Features:
---------

* The SSH tunnel also reads ``/etc/ssh/ssh_config`` and what it includes
  (``ssh_config.d/``), after ``~/.ssh/config``, the way ssh does: the first
  value found for a keyword wins, so a ``ProxyJump``, ``User`` or ``Port`` set
  system-wide now applies when the user's config does not set it. Relative
  ``Include`` paths in the system file are taken from ``/etc/ssh``. If paramiko
  cannot parse the system file it is skipped with a warning instead of losing
  the user's config too. On a stock Ubuntu ``/etc/ssh/ssh_config`` nothing the
  tunnel uses changes: 38 real hosts resolve the same, and as ``ssh -G`` does.

* The startup banner shows whether the connection is encrypted, with the
  effective ``sslmode``: ``SSL: on (sslmode=verify-ca)`` or ``SSL: off
  (sslmode=prefer)``. And when ``sslmode=prefer`` ends up unencrypted against
  a remote server, a warning says so, also with ``-c`` and ``-f``. ``prefer``
  falls back to plaintext without an error, and libpq verifies against
  ``~/.postgresql/root.crt`` whenever that file exists, so a ``root.crt``
  without the server's CA silently turns every ``prefer`` connection into an
  unencrypted one. A tunnelled connection counts as remote. Local sockets,
  loopback and an explicit ``sslmode=disable`` or ``allow`` stay quiet.

* A ``\service`` prompt token for connections made using ``service=...`` or
  ``PGSERVICE``. For example, set ``prompt = '\service> '``. Follows upstream
  #1632.

Internal:
---------

* ``cli_helpers >= 2.15.2``. That release aligns vertical (expanded) output
  by display width, so a header made of wide characters like ``配列`` lines up;
  ``test_format_array_output_expanded`` had the old misalignment written down
  and failed in CI the day it came out.

* Merged upstream through ``baf0f01d`` (#1625, dropping the stale ``xfail`` on
  the schema-qualified INSERT test and documenting the one still needed). Both
  changes were already here, word for word, since 4.6.2.
* Merged upstream through ``3c3776cf`` (#1632, the ``\service`` prompt token),
  annotating ``service_name`` as ``Optional[str]``: upstream assigns it
  ``None`` first, so mypy, which upstream CI does not run, rejected it.

4.7.2 (2026-10-07) - upstream: 4.7.1
====================================

Bug fixes:
----------

* ``\ef`` and ``\ev`` no longer crash pgcli when run inside an aborted
  transaction. The server answers "current transaction is aborted, commands
  ignored until end of transaction block", which psycopg raises as
  ``InFailedSqlTransaction``; only ``ProgrammingError`` was caught, so the
  exception escaped the REPL with a traceback and the session was lost. The
  server message is now printed in red, like any other error, and the
  transaction stays open for you to ``ROLLBACK``, which is what ``psql`` does.
  Upstream issue #1392.

* ``pgcli_dump`` and ``pgcli_dumpall`` now apply libpq's rule to ``.pgpass``:
  a file that is readable by group or others is refused, with the same warning
  libpq prints. They read it regardless of its mode, so a backup could
  authenticate with a password ``psql`` would have ignored, and the difference
  only showed up the day somebody tightened the file. ``pgcli`` itself already
  did this; the wrappers carried a second reader that had drifted. The
  permission check now lives in one place (``pgpass.has_safe_permissions``)
  and both use it. The matching logic is untouched, so which line wins does
  not change.

* ``pgcli_dump`` and ``pgcli_dumpall`` now route a URI connection string through
  the SSH tunnel. Given ``-d postgresql://user@db.internal:5432/mydb`` they read
  neither the host nor the port, so the tunnel was opened to ``localhost`` and
  the URI, which libpq lets win over the appended ``-h``/``-p``, sent pg_dump
  straight to the real host. Both halves failed silently. The URI is now parsed
  and rewritten onto the tunnel, keeping userinfo, query and percent-encoding
  verbatim, and IPv6 literals are bracketed. ``hostaddr=`` in a keyword/value
  connection string is rewritten too, for the same reason: it is what libpq
  actually dials. A connection string this code cannot rewrite honestly, such as
  a multi-host URI or one that sets ``host=`` in its query, is now reported
  instead of half-rewritten.

* ``pgcli_dump`` and ``pgcli_dumpall`` now read the user and database out of a
  connection string when looking up ``.pgpass``. Only the bare ``-d mydb`` form
  was understood, so a tunnelled dump given a URI or a keyword/value string
  asked ``.pgpass`` about the wrong user and, for a URI, about a database named
  after the whole URI. The lookup found nothing, or matched a wildcard line
  meant for somebody else.

* ``pgcli_dump`` and ``pgcli_dumpall`` no longer traceback on a non-numeric port
  in ``-p``, ``--port=`` or ``PGPORT``; they report which one is wrong. An empty
  ``PGPORT``, which a profile writing ``PGPORT=`` produces, falls back to 5432
  instead of taking the dump down.

* Treat ``#`` as the bitwise XOR operator it is in PostgreSQL, not as a comment
  marker. ``select 17 # 5`` returned 17 instead of 20, silently, because
  ``sqlparse.format(strip_comments=True)`` follows MySQL and drops everything
  after a ``#``. Trailing comments are now removed with PostgreSQL's own rules
  (``--`` to end of line, nestable ``/* */``, and markers inside string
  literals, quoted identifiers or dollar-quoted bodies left alone), so a
  comment after the final semicolon still goes and the rest of the statement
  reaches the server as written. An unterminated ``/*`` is kept, so the
  server still reports it instead of pgcli quietly running a shorter
  statement. Reported upstream as dbcli/pgcli#1646; the underlying sqlparse
  limitation is andialbrecht/sqlparse#539.

* SSH tunnel: honor ``ProxyJump`` from ``~/.ssh/config``. paramiko returns that
  directive verbatim instead of turning it into a ProxyCommand the way ssh
  does, so a database host reachable only through a jump host was dialed
  directly and failed with ``Name or service not known`` (the same config
  worked fine with plain ``ssh``). The tunnel now builds the exact
  ``ssh -W`` ProxyCommand OpenSSH derives, including ``user@host:port``,
  multi-hop chains (last hop dialed, earlier hops passed as ``-J``), IPv6
  literals, trailing comments and ``none``, and follows ssh's rule that the
  first ProxyCommand or ProxyJump directive read wins when both apply (so a
  ``ProxyCommand none`` still excludes one host from a wildcard jump). The
  DNS error now names the host and says what was looked at, instead of a
  bare errno; note that paramiko does not read ``Include`` directives.

* Create the history, log and config files readable by their owner only
  (0600), like psql's history and ``.pgpass``: the history records every
  statement typed, ``alter role ... password`` included, the log can carry
  the same at DEBUG level and the config can hold DSN passwords. They used
  to get the umask default (0644, or 0664 on many desktops). An existing
  history or log with wider permissions is tightened on the next run (the
  config only when pgcli creates it); device nodes such as ``/dev/null``,
  FIFOs and files owned by someone else are left alone.

Features:
---------

* Accept SQL pasted out of a markdown document. A block copied from a chat or
  an LLM answer carries its code fence, and sometimes the prose above it, so
  the server replies with a syntax error at or near "\`\`\`", which says
  nothing about the real problem. The fence is now removed and the statement
  runs. Text inside a fence wins, because a fence states exactly where the
  code is; without a fence, leading lines are dropped up to the first one that
  starts a statement, and if there is no such line the text is passed through
  untouched so the error still comes from the server. A lone fence is ignored
  rather than sent. What was dropped is reported, so running something other
  than what was pasted is never silent. Backslash commands, leading comments,
  CTEs and parenthesised queries are left alone.

* EXPLAIN diagnostics. With ``explain_summary`` on, the plan is now read for
  the problems its own numbers state outright: a hash or sort that spilled to
  disk, a bitmap that went lossy, a filter discarding far more rows than it
  keeps, an index-only scan still fetching from the heap, an inner side
  re-executed thousands of times, and parallel workers the planner asked for
  but did not get. Each one tags its node in the tree and is explained below
  it, grouped by what you would change: ``work_mem``, ``index``, ``vacuum``,
  ``parallel`` or ``plan``. The thresholds are deliberately conservative, since
  a warning that fires on a healthy plan teaches you to ignore all of them.
  Every rule was checked against a live server rather than read off the docs.

* Fix explain mode (F5) rejecting a statement that already is an ``EXPLAIN``.
  pgcli prepended its own ``EXPLAIN (ANALYZE, COSTS, VERBOSE, BUFFERS, FORMAT
  JSON)`` unconditionally, so typing a full ``explain (analyze, buffers, wal,
  memory, serialize) select ...`` produced ``EXPLAIN (...) explain (...)`` and
  the server answered with a syntax error, while the same statement worked in
  psql. The options written by the user are now kept, since they are usually
  richer than the fixed prefix, and only what the visualizer needs is added:
  ``ANALYZE``, ``COSTS`` and ``FORMAT JSON``. A plan requested as ``text``,
  ``yaml`` or ``xml`` is shown verbatim instead of failing, and the visualizer
  no longer raises ``KeyError`` or divides by zero on a plan that carries no
  costs or no timings.

* The EXPLAIN summary now reports the query statistics that
  explain.depesz.com shows under its Stats tab: total I/O (blocks read and
  written, with the temporary traffic called out separately), time grouped by
  node type with a count of each, and time by table broken down by the scan
  that read it. ``Time by relation`` became ``By table`` and gained the scan
  counts.

* F5 now cycles through three states instead of toggling two: off, the plan,
  and the plan with the analysis summary. The toolbar says which one is
  active, so the summary can be turned on for one query without editing the
  config. Turning explain mode off restores whatever ``explain_summary`` says,
  so a user who enabled it in the config keeps it.

* Restore the output column for functions whose arguments have no names.
  ``fields()`` zipped ``arg_names`` with ``arg_modes`` and gave up when the
  names were missing, so a function such as
  ``labels(variadic text[]) returns hstore`` offered no column at all and
  ``select labels from labels(...)`` had nothing to complete. When no argument
  carries an output mode, the function name is used as the column name, which
  is what pgcli already does for functions without output parameters.

Internal:
---------

* Cover the prompt-side modules that had almost no tests: ``pgbuffer`` (which
  decides whether Enter runs the query), ``pgtoolbar``, ``key_bindings`` and
  ``prompt_utils``, all four from 48-66% to 100%. Among the branches that had
  never been exercised: every function key except F5 and F9, the two ``enter``
  bindings that share a key and differ only by filter, the F5 explain cycle as
  the toolbar reports it, and ``-y``/``--yes`` skipping the destructive-query
  confirmation in a script, which works because ``force`` is checked before the
  tty test.

* Cover ``completion_refresher`` and ``pgstyle``, 64% and 48% to 100%. The nine
  refreshers had never been called in a test, only checked for being registered
  under the right name, and ``pgstyle`` had no test file at all. Now pinned: the
  restart handshake that makes a second refresh reuse the running thread instead
  of racing a new one against the same completer, the copied connection being
  closed again unless ``single_connection``, only the last 100 history entries
  being learned, and both directions of the token-to-class-name translation that
  ``[colors]`` depends on, including the AttributeError that makes a value
  literal for output styles but inheritable for prompt styles.

* The pg_dump and pg_dumpall wrappers no longer carry a byte-identical copy of
  ``parse_connection_args`` and ``build_tunneled_args``. The 167 duplicated lines
  moved to ``pgcli/dump_args.py``, and only the ``pgcli.dump`` copy had ever been
  tested, which is how the URI bug above survived in both. The new test module
  runs every case against both wrappers so they cannot drift apart again.

* ``tests/test_isready.py`` no longer depends on the developer's ``PGHOST``
  and ``PGPORT``: exporting a throwaway server for the dbtests (the documented
  way to run the full suite) made two default-value asserts fail.

* Fix the fork's own behave suite, red since the ``-c``/``-f`` exit code
  change: the two "invalid query" scenarios now expect the non-zero exit
  (psql itself exits 1 on ``-c`` with a failing statement), and the ``-t``
  special-command scenario passed ``\\dt`` with two backslashes, which pgcli
  rejected; the error used to exit 0, so the scenario tested nothing.

* The pgcli_dump/pgcli_dumpall behave steps capture output as bytes:
  ``pg_dump -F c`` writes a binary dump to stdout, and with ``text=True`` the
  step itself crashed with ``UnicodeDecodeError`` whenever a server answered.

* CI: GitHub now flags the CodeQL run because ``codeql-action@v2`` and
  ``actions/checkout@v3`` are deprecated; moved to v4 and v5. The test
  workflow also runs with a read-only token (``permissions: contents: read``).

* Require ``sqlparse >= 0.6.0``: every 0.5.x release carries the
  denial-of-service and escaping advisories fixed in 0.6.0, and a machine that
  already had 0.5.3 kept it because the old floor allowed it. ``click`` is
  capped below 9, as upstream does.

* Test hygiene: ``test_execute_statements_does_not_split_inside_literals`` was
  missing ``@dbtest`` (it errored instead of skipping without a server), and
  a ``parametrize`` fed an ``itertools.product`` iterator, which pytest 9 will
  reject (``PytestRemovedIn9Warning``); ``test_prompt_utils`` used
  ``click.get_text_stream``, which Click 9 removes (it is ``sys.stdin``).

* CI: test on Python 3.14 as well (the full suite passes on 3.14.0 locally;
  upstream's matrix already includes it).

* SSH tunnel: follow ``Include`` directives in ``~/.ssh/config``. paramiko's
  parser ignores them, so a host defined under ``~/.ssh/config.d/`` was
  invisible to the tunnel while plain ``ssh`` resolved it. The included files
  are now inlined the way ssh does it: several patterns per directive, globs
  sorted, relative paths taken from ``~/.ssh``, missing files skipped, nesting
  bounded, and the enclosing ``Host`` context restored afterwards. Seventeen
  configurations were compared against ``ssh -G`` and all match.

* Merged upstream 4.7.1. That release line is where our ``-c``/``--command``,
  ``-f``/``--file``, ``-y``/``--yes`` and ``-t``/``--tuples-only`` reached
  released pgcli: 4.7.0 shipped them and 4.7.1 fixed the version string it
  reported. The only code upstream added that we did not already have is the
  ``@dbtest`` marker on
  ``test_execute_statements_does_not_split_inside_literals``, which we had
  applied here on 2026-09-16.

* CI: refresh the apt lists before installing pgbouncer. The runner image
  ships lists from the day it was built, and when the mirror has moved on the
  install fails with a 404 for the old ``libevent`` and fail-fast cancels every
  matrix job, which is what happened on 2026-10-07.

4.6.2 (2026-09-16) - upstream: 4.6.0
====================================

Bug fixes:
----------

* Fix ``copy ... to stdout`` and ``copy ... from stdin`` leaving the session
  unusable. psycopg refuses those in ``cursor.execute()``, but only after the
  server has entered the COPY state, so the connection stayed busy and every
  later statement failed with "another command is already in progress" until
  the user reconnected. The COPY is now closed before the error is reported,
  and the message points at ``\copy``. Follows upstream #1636.

* Read ``.pg_service.conf`` values literally, the way libpq does. They were
  parsed with ConfigObj, which strips an inline ``# ...`` as a comment, removes
  surrounding quotes and turns ``a,b`` into a list, so a password such as
  ``abc#def`` silently arrived as ``abc``. libpq only treats ``#`` as a comment
  at the start of a line and trims nothing but trailing whitespace, and pgcli
  now matches it on all ten cases that were compared against a live server.
  pgcli also warns when a value contains `` #``, because ``pg_service.conf``
  has no end-of-line comments (unlike ``postgresql.conf``) and libpq's own
  error for, say, ``port=5432 # prod`` never mentions comments at all.

* ``-l``/``--list`` and ``--ping`` now keep a plain database name instead of
  replacing it with ``postgres``. psql connects to the named database and lists
  from there (``psql -l nonexistent`` fails with "database does not exist"), so
  only the case where no database is given at all falls back to ``postgres``.
  Follows the review of upstream #1621.

* Fix ``-f``/``-c`` repeating the whole block when it ends in ``\watch``: the
  watch regex captures all the text before it, so a multi-statement file ended
  up re-running every statement. Files and commands now run one statement at a
  time, like psql, so ``\watch`` only repeats its own statement (and a bare
  ``\watch`` picks up the one before it). A failed statement now also makes
  ``-f``/``-c`` exit non-zero when ``on_error`` is STOP, like psql with
  ``ON_ERROR_STOP``. A backslash command in a file also spans only its
  own line, like in psql, so a metacommand followed by SQL on the next line no
  longer swallows the SQL.

* Fix a prompt crash, garbled timezone output and a completion-refresh crash
  when the client encoding cannot decode text (e.g. SQL_ASCII), where psycopg
  returns text columns as raw bytes: the socket directory and timezone query
  results are now decoded defensively (so the prompt no longer raises a
  ``TypeError`` on Unix socket connections and the timezone startup message no
  longer shows a ``b'...'``-prefixed value), and the function metadata rows
  are decoded before building completions (so the background completion
  refresh no longer dies in ``parse_defaults`` with a ``TypeError``). Same
  guard as the completion metadata fix for issue #1405; see upstream issues
  #1484 and #1518.

Internal:
---------

* Drop the stale ``xfail`` on ``test_simple_insert_single_table_schema_qualified``.
  It was marked for an old ``sqlparse`` that mislabelled schema-qualified
  ``INSERT``; the test passes on the supported range, so with ``xfail_strict``
  off the marker only hid a passing test as an unreported XPASS. The remaining
  ``xfail`` on ``test_sub_select_multiple_col_name_completion`` now carries the
  reason it is still needed. Follows upstream #1625.

* Expose ``Changelog``, ``Repository`` and ``Issues`` project URLs in the
  package metadata, pointed at this fork. Follows upstream #1630.

4.6.1 (2026-08-27) - upstream: 4.6.0
====================================

Internal:
---------

* Recorded upstream 4.6.0 as merged. Every item in that release was already
  present here, so nothing changed in the tree: the Emacs cursor shape fix,
  bytes identifiers in completion metadata, columns after a column named
  ``type``, ``sqlparse`` 0.6.x, ``PSQL_EDITOR``, force-quit during a
  transaction, ``MAX_GROUPING_DEPTH``, the port in the keyring key and columns
  after ``GROUP BY``. Two of the release's items originated in this fork
  (``\ne`` and ``.pgpass`` over SSH tunnels).

* The ``connect_timeout`` config value is now read with ``as_int()`` when the
  configuration is loaded, so a non-numeric value is reported instead of being
  silently ignored, and the precedence rules moved into a ``get_connect_timeout()``
  helper that is unit tested directly. Follows review feedback on upstream #1622.

4.5.8 (2026-08-19) - upstream: 4.5.0
=====================================

Features:
---------
* New ``--timeout`` command line option and ``connect_timeout`` config value
  (default 30 seconds) for the connection timeout. Precedence, highest first:
  ``--timeout``, then a ``connect_timeout`` in the connection string, then
  ``$PGCONNECT_TIMEOUT``, then the config value. libpq's own default is 0,
  which waits until the operating system gives up on the TCP connection (that
  can take minutes), so an unreachable host now fails in seconds instead of
  hanging. The resolved value is passed as a connection parameter, leaving the
  user's connection string untouched.
* ``namedqueries.d`` files can now carry a server-version suffix in the
  filename, like psql's ``~/.psqlrc-17`` / ``~/.psqlrc-9.6``: the queries in
  ``activity-17.conf`` are only offered when the connected server is version
  17 or newer, and among several variants of the same query name the one with
  the highest version <= the server's wins (best-fit; a suffix-less file is
  the always-available fallback). The filter is applied on connect and kept
  across ``\nr`` reloads; version-gated queries whose requirements the server
  does not meet disappear from ``\n`` entirely. Recommended layout: one query
  per file, named after it.
* New ``log_truncate_on_rotation`` config option (default ``off``), like
  PostgreSQL's setting of the same name. With ``day-of-week`` /
  ``day-of-month`` log rotation, when a slot's filename comes around again
  (same weekday next week, same day number next month) and the existing file
  was last written on a previous day, it is truncated instead of appended
  forever -- previously ``pgcli-Wed.log`` accumulated every Wednesday since
  the feature existed, despite the docs claiming it "overwrites weekly".
  Same-day reopens still append; ``date`` and ``none`` modes are unaffected.
* New ``--on-error [STOP|RESUME]`` command line option to override the
  ``on_error`` config value, choosing whether execution stops or resumes after
  an error in multi-statement input (handy for ``-f`` migration scripts).

Bug fixes:
----------
* Security: allow (and require) a ``sqlparse`` release that is not affected by
  the 0.5.x advisories. The dependency was capped at ``<0.6``, which prevented
  installing 0.6.0 -- the release that fixes CVE-2026-59893 (quadratic regex
  handling of dollar-quoted literals), CVE-2026-71491 (quadratic DoS in
  ``group_comments``), CVE-2026-54284 (``TokenList.__init__`` materializing
  O(subtree) values) and CVE-2026-59894 (SQL string escaping in generated
  snippets). The floor is raised to ``>=0.5.0`` and the cap to ``<0.7``.
  Verified against 0.6.0: full unit suite and all 61 behave scenarios pass.
* Detect an unconditional ``UPDATE`` with sqlparse instead of splitting on
  whitespace, so a ``WHERE`` appearing inside a string literal, a comment or a
  subquery no longer suppresses the destructive-statement warning: e.g.
  ``update t set a = 'x where y'`` used to run without warning under
  ``destructive_warning = unconditional_update`` (upstream #1614,
  cherry-picked before merge).
* ``-l``/``--list`` and ``--ping`` no longer discard the connection string. The
  positional argument was unconditionally replaced with ``postgres`` ("these
  options do not take a db name"), which also threw away a connection URI or
  ``key=value`` conninfo -- host, user, port, ``sslmode``, everything -- and
  silently fell back to a local socket connection as the OS user. Only a plain
  database name is discarded now; a connection string is preserved, and if it
  does not name a database, ``postgres`` is used for the listing (like psql)
  instead of libpq's default of the OS user name.
* Named queries with embedded ``--`` line comments are no longer silently
  truncated. Multiline values are fully supported in ``namedqueries.d`` and the
  main config (ConfigObj triple quotes), keeping ``--`` comments bounded to
  their own line, and ``\ns``/``\ne`` now convert ``-- x`` line comments to
  ``/* x */`` block comments at save time (string literals are left alone), so
  a stored query survives being flattened to a single line.
* ``-o``/``--output`` no longer writes the query text into the output file when
  ``--tuples-only`` is set or when running in ``-c``/``-f`` mode: only the
  result rows are written, matching psql, so generated ``.sql`` scripts come
  out clean and executable. Interactive ``\o`` sessions keep the query-text
  transcript (upstream behavior).
* Unrecognized backslash commands now fail client-side with a friendly message
  ("Unrecognized command: \\set. psql meta-commands are not supported...")
  instead of being shipped to the server as SQL and dying with a confusing
  ``syntax error at or near "\"``. The failure honors ``on_error = STOP``, so a
  psql script run with ``-f`` stops at the first unsupported meta-command.
* Restore cursor shape behaviour for Emacs mode: ``ModalCursorShapeConfig`` is
  only applied when vi mode is on, so Emacs mode keeps the terminal's own
  cursor shape (upstream #1610, cherry-picked).
* CLI connection flags now also override a ``key=value`` conninfo string
  (``pgcli "host=... user=a" -U b``), completing the 4.5.7 fix that covered
  ``--dsn`` aliases and URIs: this third form still dropped ``-U``/``-h``/``-p``
  silently, connecting as the connstring's user while prompting for the
  override's. As part of the same fix, the password prompt, keyring entry and
  ``.pgpass`` lookup now use the connstring's user instead of falling back to
  the OS login name (no more "Password for daf" when the connstring says
  ``user=test2``).
* Suggest columns, not datatypes, after a column literally named ``type`` in a
  ``SELECT`` list (upstream #1611, cherry-picked).
* Fix ``TypeError: cannot use a string pattern on a bytes-like object`` when
  completion metadata comes back as bytes, e.g. with ``SQL_ASCII`` client
  encoding (upstream #1612, cherry-picked).
* Suggest columns after ``GROUP BY``, like ``ORDER BY`` already does
  (upstream #1599, cherry-picked).

Internal:
---------
* De-flake the behave editor scenarios: the pexpect ``expect_exact`` timeouts in
  ``tests/features/steps/iocommands.py`` (2s/1s/5s) intermittently expired on
  slow CI runners ("edit sql in file with external editor" errored on 3.10 in
  both upstream's CI and ours). All bumped to 10s; passing runs are unaffected
  since pexpect returns as soon as the expected text appears.

4.5.7 (2026-07-21) - upstream: 4.5.0
=====================================

Features:
---------
* Query-tool bundle inspired by pgAdmin. New ``\autocommit [on|off]`` special
  command (and matching ``autocommit`` config option, default ``True``) to run
  inside a manual transaction until an explicit COMMIT/ROLLBACK; the bottom
  toolbar flags ``Autocommit: OFF`` while it is off. New ``\hist [N]`` command
  that lists the SQL run this session with elapsed time (last N if given),
  skipping special commands. New F9 key binding that runs only the selected
  text (pgAdmin-style run-selection); make a selection with vi visual mode or
  shift+arrow keys in emacs mode, and the toolbar shows a ``[F9] Run selection``
  hint while text is selected. Note: Ctrl-C already cancels the running query
  server-side (handled by psycopg3's ``Connection.wait``), so no extra
  cancel-query wiring was needed.
* EXPLAIN analysis summary. When explain mode (F5) is on, the plan tree is now
  followed by a compact summary: the slowest nodes by EXCLUSIVE time (colored
  by share of total), time grouped by relation, and the worst planner
  row-estimate misses. Controlled by the ``explain_summary`` config option
  (default ``False``). Inspired by pgAdmin's graphical EXPLAIN.
* Add ``paste_mode`` config option (default ``False``) + F6 toggle: psql-style
  paste. When a MULTI-statement block is run, each statement is echoed followed
  by its result, interleaved (like pasting into psql). Off by default, so the
  current behavior is unchanged; flip it in the config or toggle at runtime with
  F6. Inspired by pgAdmin's PSQL tool.
* Store the log and history files under ``$XDG_STATE_HOME``
  (``~/.local/state/pgcli/``) instead of ``$XDG_CONFIG_HOME``, per the XDG Base
  Directory Spec (log/history are state, not config). Existing
  ``~/.config/pgcli/log`` and ``~/.config/pgcli/history`` files are migrated to
  the new location automatically on first run (issue #1497).
* Honor ``$PSQL_EDITOR`` for the editor commands (``\e``, ``\ev``, ``\ef``,
  ``\ne``), matching psql precedence: ``$PSQL_EDITOR`` first, then the usual
  ``$EDITOR`` / ``$VISUAL`` fallback (issue #1398).
* Resolve ``.pgpass`` ourselves for SSH tunnel connections. pgcli rewrites the
  connection port to the tunnel's random local port, which made libpq's own
  ``.pgpass`` lookup miss entries with an explicit port (only ``*`` port entries
  matched). pgcli now looks up the password from ``.pgpass`` using the ORIGINAL
  host:port before the rewrite, via a small libpq-compatible reader
  (``pgcli/pgpass.py``). Workaround pending a base fix in libpq.

Bug fixes:
----------
* Security: ``obfuscate_process_password`` used a greedy ``:(.*):(.*)@`` regex
  that, when the process title contained more than one connection URL, masked
  only the last password and leaked the earlier ones in the process title
  (visible via ``ps``). It now masks every URL's password with a per-URL
  character-class substitution.
* Explain mode (F5) no longer breaks special/meta commands. Previously, while
  explain mode was on, EVERY input got the ``EXPLAIN (...)`` prefix prepended and
  was sent to the server as SQL -- including backslash commands and the bare
  words ``exit``/``quit``. So ``\q``, ``\d``, ``\i``, named queries,
  ``\autocommit``, ``\G`` and the rest turned into invalid SQL, and the user
  could not even quit (``EXPLAIN (...) \q`` produced a syntax error, trapping the
  session, especially after an idle-timeout reconnect). pgcli now detects special
  commands FIRST and applies the EXPLAIN prefix only to genuine SQL, so meta
  commands keep working (and you can quit) while explain mode is on. As a side
  effect this also repairs ``\G`` under explain mode and keeps the restrict-mode
  meta-command guard authoritative. This is an upstream bug, present in
  dbcli/pgcli since the explain visualizer was added.
* CLI connection flags now override a ``--dsn`` / connection URI, matching psql
  precedence. Previously ``-d``/``-U``/``-h``/``-p`` were silently ignored when
  connecting via ``--dsn <alias>`` or a URI -- the connection string's own values
  always won, so e.g. ``pgcli --dsn prod -d otherdb`` still connected to the
  alias's database instead of ``otherdb``. The explicit flags are now applied on
  top of the connection string. Only genuinely explicit command-line flags
  override it: the ``--port`` default (5432) and environment variables such as
  ``PGPORT``/``PGHOST``/``PGDATABASE`` do not clobber the DSN's own
  host/port/user/database.

Internal:
---------
* ``confirm_destructive_query`` now takes a ``force`` parameter and owns the whole
  "should we proceed?" decision, instead of ``self.force_destructive`` being
  checked separately at both call sites. Behaviour is unchanged; the parameter
  defaults to ``False`` so existing callers are unaffected. Mirrors the review
  feedback on upstream PR #1544.
* Add a security-focused test suite (``tests/test_sec_*.py``): ``.pgpass``
  permission/escaping/wildcard handling, secret/path sanitization, ``\restrict``
  restricted-mode enforcement, and SSH tunnel keyring key scoping.
* Adopt the SPDX ``license = "BSD-3-Clause"`` expression (PEP 639) and drop the
  now-redundant license classifier (upstream #1601).
* Fix a broken build: our ``pyproject.toml`` declared both ``setuptools-scm``
  and a ``[tool.setuptools.dynamic]`` ``version = attr`` source; recent
  ``setuptools-scm`` treats that as a hard error. Removed ``setuptools-scm``
  (we version from ``pgcli/__init__.py`` with a manual bump per release).

4.5.2 (2026-06-26) - upstream: 4.5.0
=====================================

Features:
---------
* Add ``\ne <name>`` to edit a named query in the external editor. Loads the
  named query's SQL into ``$EDITOR``; on save it is persisted back to the main
  config's ``[named queries]`` section. If the name does not exist the editor
  opens empty and saving creates it. Editing a query that lives in
  ``namedqueries.d`` saves an overriding copy to the main config. Addresses the
  editor part of upstream issue #1430.

4.5.1 (2026-06-25) - upstream: 4.5.0
=====================================

Version realigned to track upstream: this fork now carries everything from
upstream 4.5.0 (all our cherry-picks landed there) plus the features below.
Previous fork release was 4.4.8.

Features:
---------
* Add ``stream_results`` config option (default ``False``). When enabled, the
  result of each statement is printed as soon as it finishes instead of being
  buffered and printed all together at the end. Pasting several statements
  (``select a; select b; select c;``) now shows each result live as its
  statement completes, similar to psql/pgAdmin. Note: in stream mode the pager
  is not used to wrap the combined output.
* Add ``ssh_tunnel_save_password`` config option (default ``False``). When the
  SSH agent cannot authenticate the tunnel (a passphrase-protected key with no
  agent, or password auth), pgcli now prompts for the key passphrase / SSH
  password and can store it in the OS keyring (reusing the existing keyring
  integration) so it is reused on the next connect, similar to pgAdmin. When
  ``True`` the secret is saved automatically after a successful connect; when
  ``False`` pgcli asks before saving. Requires ``keyring = True``.

4.4.8 (2026-06-01) - upstream: 4.4.0
=====================================

Upstream cherry-picks:
----------------------
* Fix completion crash when tables are created during refresh
  (upstream #1591). Guards against a race in the completion refresh
  thread when a relation is created between ``extend_relations`` and
  ``extend_columns``, which raised a ``KeyError``.
* Fix row-limit detection for multiline ``LIMIT`` clauses (upstream #1594).
  ``_has_limit`` now parses with ``sqlparse`` instead of a substring match,
  so ``LIMIT`` split across lines/tabs is detected and ``LIMIT`` inside
  comments or string literals no longer triggers the row-limit prompt.

4.4.7 (2026-05-18) - upstream: 4.4.0
=====================================

Upstream cherry-picks:
----------------------
* Allow force-quit when a transaction is running (upstream #1573).
  Pressing Ctrl-D or running ``\q`` now offers to exit even with an
  active transaction, instead of leaving the user stuck.
* Let ``sqlparse`` accept arbitrarily-large queries by disabling
  ``MAX_GROUPING_DEPTH`` and ``MAX_GROUPING_TOKENS`` (upstream #1595).
  Fixes crashes when parsing very large SQL.

Internal:
---------
* Pass ``PG*`` env variables to integration tests via ``tox.ini``
  ``passenv`` (upstream #1596). Fixes integration test breakage
  introduced by #1560.

4.4.6 (2026-05-11) - upstream: 4.4.0
=====================================

Upstream cherry-picks:
----------------------
* Respect DSN password over ``PGPASSWORD`` env var (upstream #1562).
* Make auto-suggest optional via ``auto_suggest`` config (upstream #1570).
* Add ``VERSION`` to built-in function completion (upstream #1574).
* Hide timezone notice when local and server timezones are the same
  (upstream #1580). Complements our existing suppression in
  non-interactive mode.
* Add support for Python 3.14 in classifiers (upstream #1583).
* Fix integration with IPython magic (upstream #1585).

Internal:
---------
* Remove outdated Vagrantfile (upstream #1581).
* Bump Dockerfile to Python 3.14 (upstream #1584).

4.4.5 (2026-03-30) - upstream: 4.4.0
=====================================

Features:
---------
* Streaming NOTICE output for long-running commands. Commands like
  ``VACUUM VERBOSE``, ``ANALYZE VERBOSE``, ``REINDEX`` now display server
  messages (NOTICEs) line by line as they arrive, instead of waiting until
  the command finishes. Also works in non-interactive mode (``-c``, ``-f``).
* Add test coverage reporting with ``pytest-cov``. Coverage reports are
  generated in CI and uploaded as artifacts (baseline: 68%).

4.4.4 (2026-03-27) - upstream: 4.4.0
=====================================

Features:
---------
* Autocomplete for ``SET`` command with ``pg_settings`` names. Typing
  ``SET`` and pressing TAB now suggests PostgreSQL runtime parameters like
  ``statement_timeout``, ``work_mem``, ``search_path``, etc. Parameters are
  queried live from the connected server (``pg_catalog.pg_settings``).
  Neither pgAdmin nor upstream pgcli have this feature.

4.4.3 (2026-03-27) - upstream: 4.4.0
=====================================

Features:
---------
* Sort ``--help`` options alphabetically for easier navigation.
* Drop Python 3.9 support (EOL October 2025). Minimum version is now 3.10.
* Update CI: PostgreSQL 10 → 16, fix duplicate checkout step.
* Suppress timezone message in non-interactive mode (``-c``, ``-f``).
* Add cursor shape support for vi mode: beam in INSERT, block in NORMAL,
  underline in REPLACE. Uses ``ModalCursorShapeConfig`` (upstream #1558).

Bug Fixes:
----------
* Show friendly error for JDBC URIs instead of traceback. Suggests removing
  the ``jdbc:`` prefix.
* CLI flags (``-U``, ``-h``, ``-p``) now override URI values, matching ``psql``
  behavior. Previously ``pgcli "postgres://user@host/db" -U other`` ignored ``-U``.
* Fix ``OSError`` not caught in ``_sanitize_path`` for ``\i`` command.
* Fix fragile test assertions that depended on result index positions.
* Fix behave integration tests for CI with PG 16:

  * ``file_option.feature``: check table borders instead of counting "SELECT" strings.
  * ``tuples_only.feature``: remove scenarios testing format argument (``-t`` is now a pure flag).
  * ``log_rotation.feature``: add missing ``we query`` step definition.

4.4.2 (2026-03-02) - upstream: 4.4.0
=====================================

Bug Fixes:
----------
* Fix trailing SQL comments causing query execution failure.
    * ``vacuum freeze verbose t; -- 82% towards emergency`` now works correctly
    * ``rstrip(";")`` failed when a comment followed the semicolon
    * Comments are now stripped before semicolon removal in ``pgexecute.py``
* Fix multiline mode not submitting queries with trailing comments.
    * ``_is_complete()`` in ``pgbuffer.py`` now strips comments before checking
      for a trailing semicolon
    * Previously ``SELECT 1; -- note`` would never submit in multiline mode

4.4.1 (2026-02-24) - upstream: 4.4.0
=====================================

Features:
---------
* Add ``pgcli_isready`` command - ``pg_isready`` wrapper with SSH tunnel support.
    * Same SSH tunnel integration as ``pgcli_dump``/``pgcli_dumpall``
    * Options: ``--ssh-tunnel``, ``--dsn``, ``-v``/``--verbose``
    * All ``pg_isready`` options are passed through
    * Exit codes: 0=accepting, 1=rejecting, 2=no response, 3=no attempt
* Complete ``\restrict`` meta-command blocking (CVE-2025-8714).
    * Meta-commands (``\d``, ``\l``, ``\i``, etc.) are now blocked during restricted mode
    * Only ``\unrestrict`` with the correct token is allowed through
    * Regular SQL statements continue to work normally during restricted mode
* Migrate SSH tunnel from ``sshtunnel`` to native Paramiko.
    * Eliminates dependency on unmaintained ``sshtunnel`` library
    * Allows ``paramiko >= 3.0`` without upper version bound (paramiko 4.x compatible)
    * Refactored ``main.py`` to use ``SSHTunnelManager`` (eliminated ~115 lines of duplicate code)
    * No changes to SSH tunnel configuration format or user-facing behavior
* Add ``--no-timings`` and ``--no-status`` CLI flags.
    * ``--no-timings``: Suppress query execution time display
    * ``--no-status``: Suppress query status line (e.g., ``SELECT 1``)
    * Independent of each other and of ``-t/--tuples-only``
    * ``-t`` continues to suppress both (backward compatible)
* Change ``-t/--tuples-only`` to a pure boolean flag.
    * Fixes bug where ``-t`` consumed the next CLI argument as a format value
    * ``-t`` now suppresses headers, title, status, timing, and forces plain format (no borders)
    * Single-value queries return just the raw value (e.g., ``16`` instead of an ASCII table)
    * Aligns with psql ``-t`` behavior for scripting use cases
* Read ``IdentityFile`` from ``~/.ssh/config`` for SSH tunnel authentication.
    * Paramiko now receives key files from SSH config instead of relying solely on ssh-agent
    * Host-specific keys are tried first, then wildcard (``Host *``) keys
    * Non-existent key files are silently skipped
    * ``look_for_keys=False`` is maintained to prevent blind scanning of ``~/.ssh/``
    * Auth order: key_filename (specific→wildcard) → agent → password
* Configurable SSH host key verification policy.
    * New ``host_key_policy`` setting in ``[ssh tunnels]`` config section
    * Options: ``auto-add`` (default, TOFU), ``warn`` (log warning), ``reject`` (known hosts only)
    * ``reject`` mode only connects to hosts already in ``~/.ssh/known_hosts``
* Add named query quiet mode to hide query text during execution (upstream #1551).
    * New ``\nq`` command to save queries that execute without printing the query text
    * ``quiet`` flag stored in named query metadata
    * Useful for utility queries where only the result matters
* Add ``\T`` prompt escape sequence to display transaction status (upstream #1553).
    * Shows transaction state in prompt: empty (idle), ``*`` (in transaction), ``!`` (failed transaction)
    * Similar to psql's ``%x`` prompt escape

Bug Fixes:
----------

Security:
---------
* Sanitize SSH tunnel passwords from debug logs.
    * SSH password is now redacted as `***` before logging tunnel params
    * Applies to both `main.py` and `ssh_tunnel.py` log messages
* Mask passwords in `--list-dsn` output.
    * Connection strings in URI format now show `***` instead of the password
* Use `re.fullmatch()` for SSH tunnel regex matching instead of `re.search()`.
    * Prevents partial hostname matches (e.g. "prod" no longer matches "nonprod")
    * Applies to both host-based and DSN-based tunnel config lookups
* Redact PASSWORD clauses from SQL debug logs.
    * `CREATE USER/ALTER USER/CREATE ROLE/ALTER ROLE` with PASSWORD are now logged
      with the password replaced by `***`
* Sanitize file paths in ``\i``, ``\o``, and ``\log-file`` commands.
    * Resolves symlinks before access to prevent path traversal
    * Blocks access to system paths (``/dev/``, ``/proc/``, ``/sys/``)
    * Rejects non-regular files (directories, pipes, sockets)


4.3.17 (2026-02-13) - upstream: 4.1.0
======================================

Features:
---------
* Add support for `\restrict` and `\unrestrict` commands (CVE-2025-8714).
    * These commands are emitted by pg_dump in PostgreSQL 17.6/16.10/15.14+ to prevent
      injection of malicious meta-commands in dump files
    * Allows restoring dumps created by recent PostgreSQL versions
    * Note: Full meta-command restriction not yet implemented, commands are recognized
      and tracked but other meta-commands are not blocked during restricted mode

Bug Fixes:
----------
* Fix `\np` command autocomplete not suggesting named queries.
    * Added `\np` to the list of commands that suggest named query names
    * Autocomplete now works for all named query commands: `\n`, `\nd`, `\np`, `\ns`


4.3.16 (2026-01-20) - upstream: 4.1.0
======================================

Bug Fixes:
----------
* Restore `dsn=uri` parameter in `connect_uri()` for proper `.pgpass` support.
    * Parameter was accidentally lost in a previous merge
    * Required for SSH tunnel connections to use `.pgpass` file correctly

Internal:
---------
* Fix all mypy type checking errors (136 errors resolved).
    * Convert namedtuples to `typing.NamedTuple` classes with proper defaults
    * Add type annotations throughout codebase
    * Files affected: sqlcompletion.py, tables.py, meta.py, pgexecute.py,
      main.py, ssh_tunnel.py, auth.py, config.py, pgcompleter.py, completion_refresher.py
* Fix log directory creation to properly create the full path.
    * Use `os.makedirs()` instead of `ensure_dir_exists()` for log directories


4.3.15 (2026-01-20) - upstream: 4.1.0
======================================

Features:
---------
* Add `allow_agent` config option in `[ssh tunnels]` section.
    * Enables SSH agent for keys with passphrase (default: True)
    * Set to False to use only keys specified in ~/.ssh/config
    * Fixes "No password or public key available!" error for passphrase-protected keys
    * Applies to pgcli, pgcli_dump, and pgcli_dumpall
* Add `\nr` command to reload named queries without restarting pgcli.
    * Reloads both main config and `namedqueries.d/` directory
    * Shows count of loaded queries after reload
    * Useful when editing queries in external editor
* Add `mypy` type checking to CI pipeline and pre-commit hooks.
* Add autocomplete support for `SET ROLE` command.
    * Suggests available PostgreSQL roles when typing ``SET ROLE``
    * Works with fuzzy matching like other completions
    * Roles are refreshed with other database metadata

Bug Fixes:
----------
* Fix bash completion showing "includedir" instead of DSN aliases.
    * Simplified awk pattern to avoid bash history expansion escaping `!` character
    * Now correctly reads DSN aliases from both config file and `dsn.d/` directory
* Fix `.pgpass` password lookup for `pgcli_dump` and `pgcli_dumpall` with SSH tunnels.
    * Password is now looked up using the original hostname before tunneling
    * Sets `PGPASSWORD` environment variable for pg_dump/pg_dumpall
    * Fixes "password authentication failed" when using SSH tunnels with `.pgpass`


4.3.13 (2026-01-19) - upstream: 4.1.0
======================================

Features:
---------
* Add support for organizing DSN aliases in separate files via `dsn.d` directory.
    * Use `includedir = "./dsn.d"` in `[alias_dsn]` section
    * Default directory is `dsn.d` in config directory (works without explicit directive)
    * Files can use simple format (just `alias = "connection_string"`) without `[alias_dsn]` header
    * Aliases from main config take precedence over included files
    * Files are loaded in alphabetical order (later files override earlier ones)
    * Example: `~/.config/pgcli/dsn.d/production.conf` with `prod-db = "postgresql://prod.example.com/app"`
    * Useful for organizing large collections of DSN aliases by environment or project

Bug Fixes:
----------
* Sort named queries alphabetically in `\n` output for easier navigation.


4.3.12 (2026-01-19) - upstream: 4.1.0
======================================

Features:
---------
* Add `pgcli_dump` and `pgcli_dumpall` commands (wrappers for pg_dump/pg_dumpall with SSH tunnel support).
    * Uses the same SSH tunnel configuration as pgcli
    * Supports `--ssh-tunnel` option for explicit tunnel URL
    * Supports `--dsn` option for DSN-based tunnel lookup
    * All pg_dump/pg_dumpall options are passed through unchanged
    * Automatically finds pg_dump/pg_dumpall in PATH or common PostgreSQL locations
    * Example: `pgcli_dump --ssh-tunnel user@bastion -h db.internal mydb > backup.sql`
    * Example: `pgcli_dumpall --dsn production -g -f globals.sql`
* Add reusable `SSHTunnelManager` class in `pgcli/ssh_tunnel.py` for SSH tunnel management.
    * Can be used by other tools to leverage pgcli's SSH tunnel configuration
    * Supports host-based and DSN-based tunnel lookup from config
* Add support for configurable `application_name` via config file.
    * New config option `application_name` in `[main]` section
    * Defaults to `pgcli` for backward compatibility
    * CLI flag `--application-name` and environment variable `PGAPPNAME` still override config
    * Priority order: CLI flag > env var > config file > default "pgcli"
    * Application name appears in `pg_stat_activity` and PostgreSQL logs
    * Useful for monitoring and debugging which script/application is making queries
* Improve bash completion with DSN alias autocompletion.
    * Added `_pgcli_dsn_aliases()` function to autocomplete DSN aliases from config
    * DSN aliases autocomplete when using `-D` or `--dsn` flags
    * Automatically reads from `~/.config/pgcli/config` [alias_dsn] section
    * Updated all CLI options in bash completion script
    * Example: `pgcli -D <TAB>` shows all configured DSN aliases
* Add support for organizing named queries in separate files via `includedir` directive.
    * Use `includedir = "./namedqueries.d"` in `[named queries]` section
    * Default directory is `namedqueries.d` in config directory (works without explicit directive)
    * Files can use simple format (just `key = "query"`) without `[named queries]` header
    * Queries from main config take precedence over included files
    * Files are loaded in alphabetical order (later files override earlier ones)
    * Example: `~/.config/pgcli/namedqueries.d/activity.conf` with `uptime = "select now()"`
    * Useful for organizing large collections of DBA queries by category

Bug Fixes:
----------
* Fix keyring key collision when using same user/host with different ports.
    * Include port in keyring service name to prevent password overwriting
    * Particularly useful when using SSH tunnels where host is always localhost
    * Key format changed from `user@host` to `user@host@port`

4.3.9 (2025-12-17) - upstream: 4.1.0
=====================================

Features:
---------
* Add support for `init-command` to run when the connection is established.
    * Command line option `--init-command`
    * Provide `init-command` in the config file
    * Support dsn specific init-command in the config file
* Add suggestion when setting the search_path
* Allow per dsn_alias ssh tunnel selection
* Add support for forcing destructive commands without confirmation.
    * Command line option `-y` or `--yes`.
    * Skips the destructive command confirmation prompt when enabled.
    * Useful for automated scripts and CI/CD pipelines.
* Add support for executing SQL commands from command line.
    * Command line option `-c` or `--command` to execute SQL and exit
    * Supports multiple `-c` options executed sequentially
    * Example: `pgcli -c "SELECT 1" -c "SELECT 2"`
* Add support for executing SQL from files.
    * Command line option `-f` or `--file` to execute SQL from file and exit
    * Supports multiple files executed in order
    * Example: `pgcli -f setup.sql -f data.sql`
* Add tuples-only output mode (psql-compatible).
    * Command line option `-t` or `--tuples-only` to print only rows without headers/status
    * Supports custom format: `-t minimal`, `-t simple`, etc.
    * Defaults to `csv-noheader` format
    * Suppresses timing, status messages, and headers
* Add output file redirection (psql-compatible).
    * Command line option `-o` or `--output` to redirect output to file
    * Similar to psql's `\o` command but from command line
    * Validates file is writable before execution
    * Example: `pgcli -o results.txt -c "SELECT * FROM users"`
* Add log rotation support with multiple modes (inspired by PostgreSQL `log_filename`).
    * Config option `log_rotation_mode`: `none` (default), `day-of-week`, `day-of-month`, `date`
    * Config option `log_destination`: customize log directory location
    * Day-of-week mode creates files like `pgcli-Mon.log`, overwrites weekly
    * Day-of-month mode creates files like `pgcli-01.log`, overwrites monthly
    * Date mode creates files like `pgcli-20250127.log`, never overwrites
    * Backward compatible: defaults to single `pgcli.log` file when `log_rotation_mode = none`
* Enable .pgpass support for SSH tunnel connections
    * Preserve original hostname for .pgpass lookup when using SSH tunnels
    * Use PostgreSQL's `hostaddr` parameter to specify tunnel endpoint
    * Add SSH configuration options (ssh_config_file, allow_agent, compression)
    * `.pgpass` file now works seamlessly with `--ssh-tunnel` option

Internal:
---------

* Moderize the repository
  * Use uv instead of pip
  * Use github trusted publisher for pypi release
  * Update dev requirements and replace requirements-dev.txt with pyproject.toml
  * Use ruff instead of black

Bug fixes:
----------

* Improve display of larger durations when passed as floats

4.3.0 (2025-03-22)
==================

Features
--------
* The session time zone setting is set to the system time zone by default

4.2.0 (2025-03-06)
==================

Features
--------
* Add a `--ping` command line option; allows pgcli to replace `pg_isready`
* Changed the packaging metadata from setup.py to pyproject.toml
* Add bash completion for services defined in the service file `~/.pg_service.conf`
* Added support for per-column date/time formatting using `column_date_formats` in config

Bug fixes:
----------
* Avoid raising `NameError` when exiting unsuccessfully in some cases
* Use configured `alias_map_file` to generate table aliases if available.

Internal:
---------

* Drop support for Python 3.8 and add 3.13.

4.1.0 (2024-03-09)
==================

Features:
---------
* Support `PGAPPNAME` as an environment variable and `--application-name` as a command line argument.
* Add `verbose_errors` config and `\v` special command which enable the
  displaying of all Postgres error fields received.
* Show Postgres notifications.
* Support sqlparse 0.5.x
* Add `--log-file [filename]` cli argument and `\log-file [filename]` special commands to
  log to an external file in addition to the normal output

Bug fixes:
----------

* Fix display of "short host" in prompt (with `\h`) for IPv4 addresses ([issue 964](https://github.com/dbcli/pgcli/issues/964)).
* Fix backwards display of NOTICEs from a Function ([issue 1443](https://github.com/dbcli/pgcli/issues/1443))
* Fix psycopg errors when installing on Windows.  ([issue 1413](https://https://github.com/dbcli/pgcli/issues/1413))
* Use a home-made function to display query duration instead of relying on a third-party library (the general behaviour does not change), which fixes the installation of `pgcli` on 32-bit architectures ([issue 1451](https://github.com/dbcli/pgcli/issues/1451))

==================
4.0.1 (2023-10-30)
==================

Internal:
---------
* Allow stable version of pendulum.

==================
4.0.0 (2023-10-27)
==================

Features:
---------

* Ask for confirmation when quitting cli while a transaction is ongoing.
* New `destructive_statements_require_transaction` config option to refuse to execute a
  destructive SQL statement if outside a transaction. This option is off by default.
* Changed the `destructive_warning` config to be a list of commands that are considered
  destructive. This would allow you to be warned on `create`, `grant`, or `insert` queries.
* Destructive warnings will now include the alias dsn connection string name if provided (-D option).
* pgcli.magic will now work with connection URLs that use TLS client certificates for authentication
* Have config option to retry queries on operational errors like connections being lost.
  Also prevents getting stuck in a retry loop.
* Config option to not restart connection when cancelling a `destructive_warning` query. By default,
  it will now not restart.
* Config option to always run with a single connection.
* Add comment explaining default LESS environment variable behavior and change example pager setting.
* Added `\echo` & `\qecho` special commands. ([issue 1335](https://github.com/dbcli/pgcli/issues/1335)).

Bug fixes:
----------

* Fix `\ev` not producing a correctly quoted "schema"."view"
* Fix 'invalid connection option "dsn"' ([issue 1373](https://github.com/dbcli/pgcli/issues/1373)).
* Fix explain mode when used with `expand`, `auto_expand`, or `--explain-vertical-output` ([issue 1393](https://github.com/dbcli/pgcli/issues/1393)).
* Fix sql-insert format emits NULL as 'None' ([issue 1408](https://github.com/dbcli/pgcli/issues/1408)).
* Improve check for prompt-toolkit 3.0.6 ([issue 1416](https://github.com/dbcli/pgcli/issues/1416)).
* Allow specifying an `alias_map_file` in the config that will use
  predetermined table aliases instead of generating aliases programmatically on
  the fly
* Fixed SQL error when there is a comment on the first line: ([issue 1403](https://github.com/dbcli/pgcli/issues/1403))
* Fix wrong usage of prompt instead of confirm when confirm execution of destructive query

Internal:
---------

* Drop support for Python 3.7 and add 3.12.

3.5.0 (2022/09/15):
===================

Features:
---------

* New formatter is added to export query result to sql format (such as sql-insert, sql-update) like mycli.

Bug fixes:
----------

* Fix exception when retrieving password from keyring ([issue 1338](https://github.com/dbcli/pgcli/issues/1338)).
* Fix using comments with special commands ([issue 1362](https://github.com/dbcli/pgcli/issues/1362)).
* Small improvements to the Windows developer experience
* Fix submitting queries in safe multiline mode ([1360](https://github.com/dbcli/pgcli/issues/1360)).

Internal:
---------

* Port to psycopg3 (https://github.com/psycopg/psycopg).
* Fix typos

3.4.1 (2022/03/19)
==================

Bug fixes:
----------

* Fix the bug with Redshift not displaying word count in status ([related issue](https://github.com/dbcli/pgcli/issues/1320)).
* Show the error status for CSV output format.


3.4.0 (2022/02/21)
==================

Features:
---------

* Add optional support for automatically creating an SSH tunnel to a machine with access to the remote database ([related issue](https://github.com/dbcli/pgcli/issues/459)).

3.3.1 (2022/01/18)
==================

Bug fixes:
----------

* Prompt for password when -W is provided even if there is a password in keychain. Fixes #1307.
* Upgrade cli_helpers to 2.2.1

3.3.0 (2022/01/11)
==================

Features:
---------

* Add `max_field_width` setting to config, to enable more control over field truncation ([related issue](https://github.com/dbcli/pgcli/issues/1250)).
* Re-run last query via bare `\watch`. (Thanks: `Saif Hakim`_)

Bug fixes:
----------

* Pin the version of pygments to prevent breaking change

3.2.0
=====

Release date: 2021/08/23

Features:
---------

* Consider `update` queries destructive and issue a warning. Change
  `destructive_warning` setting to `all|moderate|off`, vs `true|false`. (#1239)
* Skip initial comment in .pg_session even if it doesn't start with '#'
* Include functions from schemas in search_path. (`Amjith Ramanujam`_)
* Easy way to show explain output under F5

Bug fixes:
----------

* Fix issue where `syntax_style` config value would not have any effect. (#1212)
* Fix crash because of not found `InputMode.REPLACE_SINGLE` with prompt-toolkit < 3.0.6
* Fix comments being lost in config when saving a named query. (#1240)
* Fix IPython magic for ipython-sql >= 0.4.0
* Fix pager not being used when output format is set to csv. (#1238)
* Add function literals random, generate_series, generate_subscripts
* Fix ANSI escape codes in first line make the cli choose expanded output incorrectly
* Fix pgcli crashing with virtual `pgbouncer` database. (#1093)

3.1.0
=====

Features:
---------

* Make the output more compact by removing the empty newline. (Thanks: `laixintao`_)
* Add support for using [pspg](https://github.com/okbob/pspg) as a pager (#1102)
* Update python version in Dockerfile
* Support setting color for null, string, number, keyword value
* Support Prompt Toolkit 2
* Support sqlparse 0.4.x
* Update functions, datatypes literals for auto-suggestion field
* Add suggestion for schema in function auto-complete

Bug fixes:
----------

* Minor typo fixes in `pgclirc`. (Thanks: `anthonydb`_)
* Fix for list index out of range when executing commands from a file (#1193). (Thanks: `Irina Truong`_)
* Move from `humanize` to `pendulum` for displaying query durations (#1015)
* More explicit error message when connecting using DSN alias and it is not found.

3.0.0
=====

Features:
---------

* Add `__main__.py` file to execute pgcli as a package directly (#1123).
* Add support for ANSI escape sequences for coloring the prompt (#1122).
* Add support for partitioned tables (relkind "p").
* Add support for `pg_service.conf` files
* Add config option show_bottom_toolbar.

Bug fixes:
----------

* Fix warning raised for using `is not` to compare string literal
* Close open connection in completion_refresher thread

Internal:
---------

* Drop Python2.7, 3.4, 3.5 support. (Thanks: `laixintao`_)
* Support Python3.8. (Thanks: `laixintao`_)
* Fix dead link in development guide. (Thanks: `BrownShibaDog`_)
* Upgrade python-prompt-toolkit to v3.0. (Thanks: `laixintao`_)


2.2.0:
======

Features:
---------

* Add `\\G` as a terminator to sql statements that will show the results in expanded mode. This feature is copied from mycli. (Thanks: `Amjith Ramanujam`_)
* Removed limit prompt and added automatic row limit on queries with no LIMIT clause (#1079) (Thanks: `Sebastian Janko`_)
* Function argument completions now take account of table aliases (#1048). (Thanks: `Owen Stephens`_)

Bug fixes:
----------

* Error connecting to PostgreSQL 12beta1 (#1058). (Thanks: `Irina Truong`_ and `Amjith Ramanujam`_)
* Empty query caused error message (#1019) (Thanks: `Sebastian Janko`_)
* History navigation bindings in multiline queries (#1004) (Thanks: `Pedro Ferrari`_)
* Can't connect to pgbouncer database (#1093). (Thanks: `Irina Truong`_)
* Fix broken multi-line history search (#1031). (Thanks: `Owen Stephens`_)
* Fix slow typing/movement when multi-line query ends in a semicolon (#994). (Thanks: `Owen Stephens`_)
* Fix for PQconninfo not available in libpq < 9.3 (#1110). (Thanks: `Irina Truong`_)

Internal:
---------

* Add optional but default squash merge request to PULL_REQUEST_TEMPLATE

2.1.1
=====

Bug fixes:
----------
* Escape switches to VI navigation mode when not canceling completion popup. (Thanks: `Nathan Verzemnieks`_)
* Allow application_name to be overridden. (Thanks: `raylu`_)
* Fix for "no attribute KeyringLocked" (#1040). (Thanks: `Irina Truong`_)
* Pgcli no longer works with password containing spaces (#1043). (Thanks: `Irina Truong`_)
* Load keyring only when keyring is enabled in the config file (#1041). (Thanks: `Zhaolong Zhu`_)
* No longer depend on sqlparse as being less than 0.3.0 with the release of sqlparse 0.3.0. (Thanks: `VVelox`_)
* Fix the broken support for pgservice . (Thanks: `Xavier Francisco`_)
* Connecting using socket is broken in current master. (#1053). (Thanks: `Irina Truong`_)
* Allow usage of newer versions of psycopg2 (Thanks: `Telmo "Trooper"`_)
* Update README in alignment with the usage of newer versions of psycopg2 (Thanks: `Alexander Zawadzki`_)

Internal:
---------

* Add python 3.7 to travis build matrix. (Thanks: `Irina Truong`_)
* Apply `black` to code. (Thanks: `Irina Truong`_)

2.1.0
=====

Features:
---------

* Keybindings for closing the autocomplete list. (Thanks: `easteregg`_)
* Reconnect automatically when server closes connection. (Thanks: `Scott Brenstuhl`_)

Bug fixes:
----------
* Avoid error message on the server side if hstore extension is not installed in the current database (#991). (Thanks: `Marcin Cieślak`_)
* All pexpect submodules have been moved into the pexpect package as of version 3.0. Use pexpect.TIMEOUT (Thanks: `Marcin Cieślak`_)
* Resizing pgcli terminal kills the connection to postgres in python 2.7 (Thanks: `Amjith Ramanujam`_)
* Fix crash retrieving server version with ``--single-connection``. (Thanks: `Irina Truong`_)
* Cannot quit application without reconnecting to database (#1014). (Thanks: `Irina Truong`_)
* Password authentication failed for user "postgres" when using non-default password (#1020). (Thanks: `Irina Truong`_)

Internal:
---------

* (Fixup) Clean up and add behave logging. (Thanks: `Marcin Cieślak`_, `Dick Marinus`_)
* Override VISUAL environment variable for behave tests. (Thanks: `Marcin Cieślak`_)
* Remove build dir before running sdist, remove stray files from wheel distribution. (Thanks: `Dick Marinus`_)
* Fix unit tests, unhashable formatted text since new python prompttoolkit  version. (Thanks: `Dick Marinus`_)

2.0.2:
======

Features:
---------

* Allows passing the ``-u`` flag to specify a username. (Thanks: `Ignacio Campabadal`_)
* Fix for lag in v2 (#979). (Thanks: `Irina Truong`_)
* Support for multihost connection string that is convenient if you have postgres cluster. (Thanks: `Mikhail Elovskikh`_)

Internal:
---------

* Added tests for special command completion. (Thanks: `Amjith Ramanujam`_)

2.0.1:
======

Bug fixes:
----------

* Tab press on an empty line increases the indentation instead of triggering
  the auto-complete pop-up. (Thanks: `Artur Balabanov`_)
* Fix for loading/saving named queries from provided config file (#938). (Thanks: `Daniel Egger`_)
* Set default port in `connect_uri` when none is given. (Thanks: `Daniel Egger`_)
* Fix for error listing databases (#951). (Thanks: `Irina Truong`_)
* Enable Ctrl-Z to suspend the app (Thanks: `Amjith Ramanujam`_).
* Fix StopIteration exception raised at runtime for Python 3.7 (Thanks: `Amjith Ramanujam`_).

Internal:
---------

* Clean up and add behave logging. (Thanks: `Dick Marinus`_)
* Require prompt_toolkit>=2.0.6. (Thanks: `Dick Marinus`_)
* Improve development guide. (Thanks: `Ignacio Campabadal`_)

2.0.0:
======

* Update to ``prompt-toolkit`` 2.0. (Thanks: `Jonathan Slenders`_, `Dick Marinus`_, `Irina Truong`_)

1.11.0
======

Features:
---------

* Respect `\pset pager on` and use pager when output is longer than terminal height (Thanks: `Max Rothman`_)

1.10.3
======

Bug fixes:
----------

* Adapt the query used to get functions metadata to PG11 (#919). (Thanks: `Lele Gaifax`_).
* Fix for error retrieving version in Redshift (#922). (Thanks: `Irina Truong`_)
* Fix for keyring not disabled properly (#920). (Thanks: `Irina Truong`_)

1.10.2
======

Features:
---------

* Make `keyring` optional (Thanks: `Dick Marinus`_)

1.10.1
======

Bug fixes:
----------

* Fix for missing keyring. (Thanks: `Kenny Do`_)
* Fix for "-l" Flag Throws Error (#909). (Thanks: `Irina Truong`_)

1.10.0
======

Features:
---------
* Add quit commands to the completion menu. (Thanks: `Jason Ribeiro`_)
* Add table formats to ``\T`` completion. (Thanks: `Jason Ribeiro`_)
* Support `\\ev``, ``\ef`` (#754). (Thanks: `Catherine Devlin`_)
* Add ``application_name`` to help identify pgcli connection to database (issue #868) (Thanks: `François Pietka`_)
* Add `--user` option, duplicate of `--username`, the same cli option like `psql` (Thanks: `Alexandr Korsak`_)

Internal changes:
-----------------

* Mark tests requiring a running database server as dbtest (Thanks: `Dick Marinus`_)
* Add an is_special command flag to MetaQuery (Thanks: `Rishi Ramraj`_)
* Ported Destructive Warning from mycli.
* Refactor Destructive Warning behave tests (Thanks: `Dick Marinus`_)

Bug Fixes:
----------
* Disable pager when using \watch (#837). (Thanks: `Jason Ribeiro`_)
* Don't offer to reconnect when we can't change a param in realtime (#807). (Thanks: `Amjith Ramanujam`_ and `Saif Hakim`_)
* Make keyring optional. (Thanks: `Dick Marinus`_)
* Fix ipython magic connection (#891). (Thanks: `Irina Truong`_)
* Fix not enough values to unpack. (Thanks: `Matthieu Guilbert`_)
* Fix unbound local error when destructive_warning is false. (Thanks: `Matthieu Guilbert`_)
* Render tab characters as 4 spaces instead of `^I`. (Thanks: `Artur Balabanov`_)

1.9.1:
======

Features:
---------

* Change ``\h`` format string in prompt to only return the first part of the hostname,
  up to the first '.' character.  Add ``\H`` that returns the entire hostname (#858).
  (Thanks: `Andrew Kuchling`_)
* Add Color of table by parameter. The color of table is function of syntax style

Internal changes:
-----------------

* Add tests, AUTHORS and changelog.rst to release. (Thanks: `Dick Marinus`_)

Bug Fixes:
----------
* Fix broken pgcli --list command line option (#850). (Thanks: `Dmitry B`_)

1.9.0
=====

Features:
---------

* manage pager by \pset pager and add enable_pager to the config file (Thanks: `Frederic Aoustin`_).
* Add support for `\T` command to change format output. (Thanks: `Frederic Aoustin`_).
* Add option list-dsn (Thanks: `Frederic Aoustin`_).


Internal changes:
-----------------

* Removed support for Python 3.3. (Thanks: `Irina Truong`_)

1.8.2
=====

Features:
---------

* Use other prompt (prompt_dsn) when connecting using --dsn parameter. (Thanks: `Marcin Sztolcman`_)
* Include username into password prompt. (Thanks: `Bojan Delić`_)

Internal changes:
-----------------
* Use temporary dir as config location in tests. (Thanks: `Dmitry B`_)
* Fix errors in the ``tee`` test (#795 and #797). (Thanks: `Irina Truong`_)
* Increase timeout for quitting pgcli. (Thanks: `Dick Marinus`_)

Bug Fixes:
----------
* Do NOT quote the database names in the completion menu (Thanks: `Amjith Ramanujam`_)
* Fix error in ``unix_socket_directories`` (#805). (Thanks: `Irina Truong`_)
* Fix the --list command line option tries to connect to 'personal' DB (#816). (Thanks: `Isank`_)

1.8.1
=====

Internal changes:
-----------------
* Remove shebang and git execute permission from pgcli/main.py. (Thanks: `Dick Marinus`_)
* Require cli_helpers 0.2.3 (fix #791). (Thanks: `Dick Marinus`_)

1.8.0
=====

Features:
---------

* Add fish-style auto-suggestion from history. (Thanks: `Amjith Ramanujam`_)
* Improved formatting of arrays in output (Thanks: `Joakim Koljonen`_)
* Don't quote identifiers that are non-reserved keywords. (Thanks: `Joakim Koljonen`_)
* Remove the ``...`` in the continuation prompt and use empty space instead. (Thanks: `Amjith Ramanujam`_)
* Add \conninfo and handle more parameters with \c (issue #716) (Thanks: `François Pietka`_)

Internal changes:
-----------------
* Preliminary work for a future change in outputting results that uses less memory. (Thanks: `Dick Marinus`_)
* Remove import workaround for OrderedDict, required for python < 2.7. (Thanks: `Andrew Speed`_)
* Use less memory when formatting results for display (Thanks: `Dick Marinus`_).
* Port auto_vertical feature test from mycli to pgcli. (Thanks: `Dick Marinus`_)
* Drop wcwidth dependency (Thanks: `Dick Marinus`_)

Bug Fixes:
----------

* Fix the way we get host when using DSN (issue #765) (Thanks: `François Pietka`_)
* Add missing keyword COLUMN after DROP (issue #769) (Thanks: `François Pietka`_)
* Don't include arguments in function suggestions for backslash commands (Thanks: `Joakim Koljonen`_)
* Optionally use POSTGRES_USER, POSTGRES_HOST POSTGRES_PASSWORD from environment (Thanks: `Dick Marinus`_)

1.7.0
=====

* Refresh completions after `COMMIT` or `ROLLBACK`. (Thanks: `Irina Truong`_)
* Fixed DSN aliases not being read from custom pgclirc (issue #717). (Thanks: `Irina Truong`_).
* Use dbcli's Homebrew tap for installing pgcli on macOS (issue #718) (Thanks: `Thomas Roten`_).
* Only set `LESS` environment variable if it's unset. (Thanks: `Irina Truong`_)
* Quote schema in `SET SCHEMA` statement (issue #469) (Thanks: `Irina Truong`_)
* Include arguments in function suggestions (Thanks: `Joakim Koljonen`_)
* Use CLI Helpers for pretty printing query results (Thanks: `Thomas Roten`_).
* Skip serial columns when expanding * for `INSERT INTO foo(*` (Thanks: `Joakim Koljonen`_).
* Command line option to list databases (issue #206) (Thanks: `François Pietka`_)

1.6.0
=====

Features:
---------
* Add time option for prompt (Thanks: `Gustavo Castro`_)
* Suggest objects from all schemas (not just those in search_path) (Thanks: `Joakim Koljonen`_)
* Casing for column headers (Thanks: `Joakim Koljonen`_)
* Allow configurable character to be used for multi-line query continuations. (Thanks: `Owen Stephens`_)
* Completions after ORDER BY and DISTINCT now take account of table aliases. (Thanks: `Owen Stephens`_)
* Narrow keyword candidates based on previous keyword. (Thanks: `Étienne Bersac`_)
* Opening an external editor will edit the last-run query. (Thanks: `Thomas Roten`_)
* Support query options in postgres URIs such as ?sslcert=foo.pem (Thanks: `Alexander Schmolck`_)

Bug fixes:
----------
* Fixed external editor bug (issue #668). (Thanks: `Irina Truong`_).
* Standardize command line option names. (Thanks: `Russell Davies`_)
* Improve handling of ``lock_not_available`` error (issue #700). (Thanks: `Jackson Popkin <https://github.com/jdpopkin>`_)
* Fixed user option precedence (issue #697). (Thanks: `Irina Truong`_).

Internal changes:
-----------------
* Run pep8 checks in travis (Thanks: `Irina Truong`_).
* Add pager wrapper for behave tests (Thanks: `Dick Marinus`_).
* Behave quit pgcli nicely (Thanks: `Dick Marinus`_).
* Behave test source command (Thanks: `Dick Marinus`_).
* Behave fix clean up. (Thanks: `Dick Marinus`_).
* Test using behave the tee command (Thanks: `Dick Marinus`_).
* Behave remove boiler plate code (Thanks: `Dick Marinus`_).
* Behave fix pgspecial update (Thanks: `Dick Marinus`_).
* Add behave to tox (Thanks: `Dick Marinus`_).

1.5.1
=====

Features:
---------
* Better suggestions when editing functions (Thanks: `Joakim Koljonen`_)
* Command line option for ``--less-chatty``. (Thanks: `tk`_)
* Added ``MATERIALIZED VIEW`` keywords. (Thanks: `Joakim Koljonen`_).

Bug fixes:
----------

* Support unicode chars in expanded mode. (Thanks: `Amjith Ramanujam`_)
* Fixed "set_session cannot be used inside a transaction" when using dsn. (Thanks: `Irina Truong`_).

1.5.0
=====

Features:
---------
* Upgraded pgspecial to 1.7.0. (See `pgspecial changelog <https://github.com/dbcli/pgspecial/blob/master/changelog.rst>`_ for list of fixes)
* Add a new config setting to allow expandable mode (Thanks: `Jonathan Boudreau <https://github.com/AGhost-7>`_)
* Make pgcli prompt width short when the prompt is too long (Thanks: `Jonathan Virga <https://github.com/jnth>`_)
* Add additional completion for ``ALTER`` keyword (Thanks: `Darik Gamble`_)
* Make the menu size configurable. (Thanks `Darik Gamble`_)

Bug Fixes:
----------
* Handle more connection failure cases. (Thanks: `Amjith Ramanujam`_)
* Fix the connection failure issues with latest psycopg2. (Thanks: `Amjith Ramanujam`_)

Internal Changes:
-----------------

* Add testing for Python 3.5 and 3.6. (Thanks: `Amjith Ramanujam`_)

1.4.0
=====

Features:
---------

* Search table suggestions using initialisms. (Thanks: `Joakim Koljonen`_).
* Support for table-qualifying column suggestions. (Thanks: `Joakim Koljonen`_).
* Display transaction status in the toolbar. (Thanks: `Joakim Koljonen`_).
* Display vi mode in the toolbar. (Thanks: `Joakim Koljonen`_).
* Added --prompt option. (Thanks: `Irina Truong`_).

Bug Fixes:
----------

* Fix scoping for columns from CTEs. (Thanks: `Joakim Koljonen`_)
* Fix crash after `with`. (Thanks: `Joakim Koljonen`_).
* Fix issue #603 (`\i` raises a TypeError). (Thanks: `Lele Gaifax`_).


Internal Changes:
-----------------

* Set default data_formatting to nothing. (Thanks: `Amjith Ramanujam`_).
* Increased minimum prompt_toolkit requirement to 1.0.9. (Thanks: `Irina Truong`_).


1.3.1
=====

Bug Fixes:
----------
* Fix a crashing bug due to sqlparse upgrade. (Thanks: `Darik Gamble`_)


1.3.0
=====

IMPORTANT: Python 2.6 is not officially supported anymore.

Features:
---------
* Add delimiters to displayed numbers. This can be configured via the config file. (Thanks: `Sergii`_).
* Fix broken 'SHOW ALL' in redshift. (Thanks: `Manuel Barkhau`_).
* Support configuring keyword casing preferences. (Thanks: `Darik Gamble`_).
* Add a new multi_line_mode option in config file. The values can be `psql` or `safe`. (Thanks: `Joakim Koljonen`_)
  Setting ``multi_line_mode = safe`` will make sure that a query will only be executed when Alt+Enter is pressed.

Bug Fixes:
----------
* Fix crash bug with leading parenthesis. (Thanks: `Joakim Koljonen`_).
* Remove cumulative addition of timing data. (Thanks: `Amjith Ramanujam`_).
* Handle unrecognized keywords gracefully. (Thanks: `Darik Gamble`_)
* Use raw strings in regex specifiers. This preemptively fixes a crash in Python 3.6. (Thanks `Lele Gaifax`_)

Internal Changes:
-----------------
* Set sqlparse version dependency to >0.2.0, <0.3.0. (Thanks: `Amjith Ramanujam`_).
* XDG_CONFIG_HOME support for config file location. (Thanks: `Fabien Meghazi`_).
* Remove Python 2.6 from travis test suite. (Thanks: `Amjith Ramanujam`_)

1.2.0
=====

Features:
---------

* Add more specifiers to pgcli prompt. (Thanks: `Julien Rouhaud`_).
   ``\p`` for port info ``\#`` for super user and ``\i`` for pid.
* Add `\watch` command to periodically execute a command. (Thanks: `Stuart Quin`_).
    ``> SELECT * FROM django_migrations; \watch 1  /* Runs the command every second */``
* Add command-line option --single-connection to prevent pgcli from using multiple connections. (Thanks: `Joakim Koljonen`_).
* Add priority to the suggestions to sort based on relevance. (Thanks: `Joakim Koljonen`_).
* Configurable null format via the config file. (Thanks: `Adrian Dries`_).
* Add support for CTE aware auto-completion. (Thanks: `Darik Gamble`_).
* Add host and user information to default pgcli prompt. (Thanks: `Lim H`_).
* Better scoping for tables in insert statements to improve suggestions. (Thanks: `Joakim Koljonen`_).

Bug Fixes:
----------

* Do not install setproctitle on cygwin. (Thanks: `Janus Troelsen`_).
* Work around sqlparse crashing after AS keyword. (Thanks: `Joakim Koljonen`_).
* Fix a crashing bug with named queries. (Thanks: `Joakim Koljonen`_).
* Replace  timestampz alias since AWS Redshift does not support it. (Thanks: `Tahir Butt`_).
* Prevent pgcli from hanging indefinitely when Postgres instance is not running. (Thanks: `Darik Gamble`_)

Internal Changes:
-----------------

* Upgrade to sqlparse-0.2.0. (Thanks: `Tiziano Müller`_).
* Upgrade to pgspecial 1.6.0. (Thanks: `Stuart Quin`_).


1.1.0
=====

Features:
---------

* Add support for ``\db`` command. (Thanks: `Irina Truong`_)

Bugs:
-----

* Fix the crash at startup while parsing the postgres url with port number. (Thanks: `Eric Wald`_)
* Fix the crash with Redshift databases. (Thanks: `Darik Gamble`_)

Internal Changes:
-----------------

* Upgrade pgspecial to 1.5.0 and above.

1.0.0
=====

Features:
---------

* Upgrade to prompt-toolkit 1.0.0. (Thanks: `Jonathan Slenders`_).
* Add support for `\o` command to redirect query output to a file. (Thanks: `Tim Sanders`_).
* Add `\i` path completion. (Thanks: `Anthony Lai`_).
* Connect to a dsn saved in config file. (Thanks: `Rodrigo Ramírez Norambuena`_).
* Upgrade sqlparse requirement to version 0.1.19. (Thanks: `Fernando L. Canizo`_).
* Add timestamptz to DATE custom extension. (Thanks: `Fernando Mora`_).
* Ensure target dir exists when copying config. (Thanks: `David Szotten`_).
* Handle dates that fall in the B.C. range. (Thanks: `Stuart Quin`_).
* Pager is selected from config file or else from environment variable. (Thanks: `Fernando Mora`_).
* Add support for Amazon Redshift. (Thanks: `Timothy Cleaver`_).
* Add support for Postgres 8.x. (Thanks: `Timothy Cleaver`_ and `Darik Gamble`_)
* Don't error when completing parameter-less functions. (Thanks: `David Szotten`_).
* Concat and return all available notices. (Thanks: `Stuart Quin`_).
* Handle unicode in record type. (Thanks: `Amjith Ramanujam`_).
* Added humanized time display. Connect #396. (Thanks: `Irina Truong`_).
* Add EXPLAIN keyword to the completion list. (Thanks: `Amjith Ramanujam`_).
* Added sdist upload to release script. (Thanks: `Irina Truong`_).
* Sort completions based on most recently used. (Thanks: `Darik Gamble`)
* Expand '*' into column list during completion. This can be triggered by hitting `<tab>` after the '*' character in the sql while typing. (Thanks: `Joakim Koljonen`_)
* Add a limit to the warning about too many rows. This is controlled by a new config value in ~/.config/pgcli/config. (Thanks: `Anže Pečar`_)
* Improved argument list in function parameter completions. (Thanks: `Joakim Koljonen`_)
* Column suggestions after the COLUMN keyword. (Thanks: `Darik Gamble`_)
* Filter out trigger implemented functions from the suggestion list. (Thanks: `Daniel Rocco`_)
* State of the art JOIN clause completions that suggest entire conditions. (Thanks: `Joakim Koljonen`_)
* Suggest fully formed JOIN clauses based on Foreign Key relations. (Thanks: `Joakim Koljonen`_)
* Add support for `\dx` meta command to list the installed extensions. (Thanks: `Darik Gamble`_)
* Add support for `\copy` command. (Thanks: `Catherine Devlin`_)

Bugs:
-----

* Fix bug where config writing would leave a '~' dir. (Thanks: `James Munson`_).
* Fix auto-completion breaking for table names with caps. (Thanks: `Anthony Lai`_).
* Fix lexical ordering bug. (Thanks: `Anthony Lai`_).
* Use lexical order to break ties when fuzzy matching. (Thanks: `Daniel Rocco`_).
* Fix the bug in auto-expand mode when there are no rows to display. (Thanks: `Amjith Ramanujam`_).
* Fix broken `\i` after #395. (Thanks: `David Szotten`_).
* Fix multi-way joins in auto-completion. (Thanks: `Darik Gamble`_)
* Display null values as <null> in expanded output. (Thanks: `Amjith Ramanujam`_).
* Robust support for Postgres version less than 9.x. (Thanks: `Darik Gamble`_)

Internal Changes:
-----------------

* Update config file location in README. (Thanks: `Ari Summer`_).
* Explicitly add wcwidth as a dependency. (Thanks: `Amjith Ramanujam`_).
* Add tests for the format_output. (Thanks: `Amjith Ramanujam`_).
* Lots of tests for pgcompleter. (Thanks: `Darik Gamble`_).
* Update pgspecial dependency to 1.4.0.


0.20.1
======

Bug Fixes:
----------
* Fixed logging in Windows by switching the location of log and history file based on OS. (Thanks: Amjith, `Darik Gamble`_, `Irina Truong`_).

0.20.0
======

Features:
---------
* Perform auto-completion refresh in background. (Thanks: Amjith, `Darik Gamble`_, `Irina Truong`_).
  When the auto-completion entries are refreshed, the update now happens in a
  background thread. This means large databases with thousands of tables are
  handled without blocking.
* Add ``CONCURRENTLY`` to keyword completion. (Thanks: `Johannes Hoff`_).
* Add support for ``\h`` command. (Thanks: `Stuart Quin`_).
  This is a huge deal. Users can now get help on an SQL command by typing:
  ``\h COMMAND_NAME`` in the pgcli prompt.
* Add support for ``\x auto``. (Thanks: `Stuart Quin`_).
  ``\\x auto`` will automatically switch to expanded mode if the output is wider
  than the display window.
* Don't hide functions from pg_catalog. (Thanks: `Darik Gamble`_).
* Suggest set-returning functions as tables. (Thanks: `Darik Gamble`_).
  Functions that return table like results will now be suggested in places of tables.
* Suggest fields from functions used as tables. (Thanks: `Darik Gamble`_).
* Using ``pgspecial`` as a separate module. (Thanks: `Irina Truong`_).
* Make "enter" key behave as "tab" key when the completion menu is displayed. (Thanks: `Matheus Rosa`_).
* Support different error-handling options when running multiple queries. (Thanks: `Darik Gamble`_).
  When ``on_error = STOP`` in the config file, pgcli will abort execution if one of the queries results in an error.
* Hide the password displayed in the process name in ``ps``. (Thanks: `Stuart Quin`_)

Bug Fixes:
----------
* Fix the ordering bug in `\\d+` display, this bug was displaying the wrong table name in the reference. (Thanks: `Tamas Boros`_).
* Only show expanded layout if valid list of headers provided. (Thanks: `Stuart Quin`_).
* Fix suggestions in compound join clauses. (Thanks: `Darik Gamble`_).
* Fix completion refresh in multiple query scenario. (Thanks: `Darik Gamble`_).
* Fix the broken timing information.
* Fix the removal of whitespaces in the output. (Thanks: `Jacek Wielemborek`_)
* Fix PyPI badge. (Thanks: `Artur Dryomov`_).

Improvements:
-------------
* Move config file to `~/.config/pgcli/config` instead of `~/.pgclirc` (Thanks: `inkn`_).
* Move literal definitions to standalone JSON files. (Thanks: `Darik Gamble`_).

Internal Changes:
-----------------
* Improvements to integration tests to make it more robust. (Thanks: `Irina Truong`_).

0.19.2
======

Features:
---------

* Autocompletion for database name in \c and \connect. (Thanks: `Darik Gamble`_).
* Improved multiline query support by correctly handling open quotes. (Thanks: `Darik Gamble`_).
* Added \pager command.
* Enhanced \i to run multiple queries and display the results for each of them
* Added keywords to suggestions after WHERE clause.
* Enabled autocompletion in named queries. (Thanks: `Irina Truong`_).
* Path to .pgclirc can be specified in command line. (Thanks: `Irina Truong`_).
* Added support for pg_service_conf file. (Thanks: `Irina Truong`_).
* Added custom styles. (Contributor: `Darik Gamble`_).

Internal Changes:
-----------------

* More completer test cases. (Thanks: `Darik Gamble`_).
* Updated sqlparse version from 0.1.14 to 0.1.16. (Thanks: `Darik Gamble`_).
* Upgraded to prompt_toolkit 0.46. (Thanks: `Jonathan Slenders`_).

BugFixes:
---------
* Fixed the completer crashing on invalid SQL. (Thanks: `Darik Gamble`_).
* Fixed unicode issues, updated tests and fixed broken tests.

0.19.1
======

BugFixes:
---------

* Fix an autocompletion bug that was crashing the completion engine when unknown keyword is entered. (Thanks: `Darik Gamble`_)

0.19.0
======

Features:
---------

* Wider completion menus can be enabled via the config file. (Thanks: `Jonathan Slenders`_)

  Open the config file (~/.pgclirc) and check if you have
  ``wider_completion_menu`` option available. If not add it in and set it to
  ``True``.

* Completion menu now has metadata information such as schema, table, column, view, etc., next to the suggestions. (Thanks: `Darik Gamble`_)
* Customizable history file location via config file. (Thanks: `Çağatay Yüksel`_)

  Add this line to your config file (~/.pgclirc) to customize where to store the history file.

::

  history_file = /path/to/history/file

* Add support for running queries from a file using ``\i`` special command. (Thanks: `Michael Kaminsky`_)

BugFixes:
---------

* Always use utf-8 for database encoding regardless of the default encoding used by the database.
* Fix for None dereference on ``\d schemaname.`` with sequence. (Thanks: `Nathan Jhaveri`_)
* Fix a crashing bug in the autocompletion engine for some ``JOIN`` queries.
* Handle KeyboardInterrupt in pager and not quit pgcli as a consequence.

Internal Changes:
-----------------

* Added more behaviorial tests (Thanks: `Irina Truong`_)
* Added code coverage to the tests. (Thanks: `Irina Truong`_)
* Run behaviorial tests as part of TravisCI (Thanks: `Irina Truong`_)
* Upgraded prompt_toolkit version to 0.45 (Thanks: `Jonathan Slenders`_)
* Update the minimum required version of click to 4.1.

0.18.0
======

Features:
---------

* Add fuzzy matching for the table names and column names.

  Matching very long table/column names are now easier with fuzzy matching. The
  fuzzy match works like the fuzzy open in SublimeText or Vim's Ctrl-P plugin.

  eg: Typing ``djmv`` will match `django_migration_views` since it is able to
  match parts of the input to the full table name.

* Change the timing information to seconds.

  The ``Command Time`` and ``Format Time`` are now displayed in seconds instead
  of a unitless number displayed in scientific notation.

* Support for named queries (favorite queries). (Thanks: `Brett Atoms`_)

  Frequently typed queries can now be saved and recalled using a name using
  newly added special commands (``\n[+]``, ``\ns``, ``\nd``).

  eg:

::

    # Save a query
    pgcli> \ns simple select * from foo
    saved

    # List all saved queries
    pgcli> \n+

    # Execute a saved query
    pgcli> \n simple

    # Delete a saved query
    pgcli> \nd simple

* Pasting queries into the pgcli repl is orders of magnitude faster. (Thanks: `Jonathan Slenders`_)

* Add support for PGPASSWORD environment variable to pass the password for the
  postgres database. (Thanks: `Irina Truong`_)

* Add the ability to manually refresh autocompletions by typing ``\#`` or
  ``\refresh``. This is useful if the database was updated by an external means
  and you'd like to refresh the auto-completions to pick up the new change.

Bug Fixes:
----------

* Fix an error when running ``\d table_name`` when running on a table with rules. (Thanks: `Ali Kargın`_)
* Fix a pgcli crash when entering non-ascii characters in Windows. (Thanks: `Darik Gamble`_, `Jonathan Slenders`_)
* Faster rendering of expanded mode output by making the horizontal separator a fixed length string.
* Completion suggestions for the ``\c`` command are not auto-escaped by default.

Internal Changes:
-----------------

* Complete refactor of handling the back-slash commands.
* Upgrade prompt_toolkit to 0.42. (Thanks: `Jonathan Slenders`_)
* Change the config file management to use ConfigObj.(Thanks: `Brett Atoms`_)
* Add integration tests using ``behave``. (Thanks: `Irina Truong`_)

0.17.0
======

Features:
---------

* Add support for auto-completing view names. (Thanks: `Darik Gamble`_)
* Add support for building RPM and DEB packages. (Thanks: dp_)
* Add subsequence matching for completion. (Thanks: `Daniel Rocco`_)
  Previously completions only matched a table name if it started with the
  partially typed word. Now completions will match even if the partially typed
  word is in the middle of a suggestion.
  eg: When you type 'mig', 'django_migrations' will be suggested.
* Completion for built-in tables and temporary tables are suggested after entering a prefix of ``pg_``. (Thanks: `Darik Gamble`_)
* Add place holder doc strings for special commands that are planned for implementation. (Thanks: `Irina Truong`_)
* Updated version of prompt_toolkit, now matching braces are highlighted. (Thanks: `Jonathan Slenders`_)
* Added support of ``\\e`` command. Queries can be edited in an external editor. (Thanks: `Irina Truong`_)
  eg: When you type ``SELECT * FROM \e`` it will be opened in an external editor.
* Add special command ``\dT`` to show datatypes. (Thanks: `Darik Gamble`_)
* Add auto-completion support for datatypes in CREATE, SELECT etc. (Thanks: `Darik Gamble`_)
* Improve the auto-completion in WHERE clause with logical operators. (Thanks: `Darik Gamble`_)
*

Bug Fixes:
----------

* Fix the table formatting while printing multi-byte characters (Chinese, Japanese etc). (Thanks: `蔡佳男`_)
* Fix a crash when pg_catalog was present in search path. (Thanks: `Darik Gamble`_)
* Fixed a bug that broke `\\e` when prompt_tookit was updated. (Thanks: `François Pietka`_)
* Fix the display of triggers as shown in the ``\d`` output. (Thanks: `Dimitar Roustchev`_)
* Fix broken auto-completion for INNER JOIN, LEFT JOIN etc. (Thanks: `Darik Gamble`_)
* Fix incorrect super() calls in pgbuffer, pgtoolbar and pgcompleter. No change in functionality but protects against future problems. (Thanks: `Daniel Rocco`_)
* Add missing schema completion for CREATE and DROP statements. (Thanks: `Darik Gamble`_)
* Minor fixes around cursor cleanup.

0.16.3
======

Bug Fixes:
----------
* Add more SQL keywords for auto-complete suggestion.
* Messages raised as part of stored procedures are no longer ignored.
* Use postgres flavored syntax highlighting instead of generic ANSI SQL.

0.16.2
======

Bug Fixes:
----------
* Fix a bug where the schema qualifier was ignored by the auto-completion.
  As a result the suggestions for tables vs functions are cleaner. (Thanks: `Darik Gamble`_)
* Remove scientific notation when formatting large numbers. (Thanks: `Daniel Rocco`_)
* Add the FUNCTION keyword to auto-completion.
* Display NULL values as <null> instead of empty strings.
* Fix the completion refresh when ``\connect`` is executed.

0.16.1
======

Bug Fixes:
----------
* Fix unicode issues with hstore.
* Fix a silent error when database is changed using \\c.

0.16.0
======

Features:
---------
* Add \ds special command to show sequences.
* Add Vi mode for keybindings. This can be enabled by adding 'vi = True' in ~/.pgclirc. (Thanks: `Jay Zeng`_)
* Add a -v/--version flag to pgcli.
* Add completion for TEMPLATE keyword and smart-completion for
  'CREATE DATABASE blah WITH TEMPLATE <tab>'. (Thanks: `Daniel Rocco`_)
* Add custom decoders to json/jsonb to emulate the behavior of psql. This
  removes the unicode prefix (eg: u'Éowyn') in the output. (Thanks: `Daniel Rocco`_)
* Add \df special command to show functions. (Thanks: `Darik Gamble`_)
* Make suggestions for special commands smarter. eg: \dn - only suggests schemas. (Thanks: `Darik Gamble`_)
* Print out the version and other meta info about pgcli at startup.

Bug Fixes:
----------
* Fix a rare crash caused by adding new schemas to a database. (Thanks: `Darik Gamble`_)
* Make \dt command honor the explicit schema specified in the arg. (Thanks: `Darik Gamble`_)
* Print BIGSERIAL type as Integer instead of Float.
* Show completions for special commands at the beginning of a statement. (Thanks: `Daniel Rocco`_)
* Allow special commands to work in a multi-statement case where multiple sql
  statements are separated by semi-colon in the same line.

0.15.4
======
* Dummy version to replace accidental PyPI entry deletion.

0.15.3
======
* Override the LESS options completely instead of appending to it.

0.15.2
======
* Revert back to using psycopg2 as the postgres adapter. psycopg2cffi fails for some tests in Python 3.

0.15.0
======

Features:
---------
* Add syntax color styles to config.
* Add auto-completion for COPY statements.
* Change Postgres adapter to psycopg2cffi, to make it PyPy compatible.
  Now pgcli can be run by PyPy.

Bug Fixes:
----------
* Treat boolean values as strings instead of ints.
* Make \di, \dv and \dt to be schema aware. (Thanks: `Darik Gamble`_)
* Make column name display unicode compatible.

0.14.0
======

Features:
---------
* Add alias completion support to ON keyword. (Thanks: `Irina Truong`_)
* Add LIMIT keyword to completion.
* Auto-completion for Postgres schemas. (Thanks: `Darik Gamble`_)
* Better unicode handling for datatypes, dbname and roles.
* Add \timing command to time the sql commands.
  This can be set via config file (~/.pgclirc) using `timing = True`.
* Add different table styles for displaying output.
  This can be changed via config file (~/.pgclirc) using `table_format = fancy_grid`.
* Add confirmation before printing results that have more than 1000 rows.

Bug Fixes:
----------

* Performance improvements to expanded view display (\x).
* Cast bytea files to text while displaying. (Thanks: `Daniel Rocco`_)
* Added a list of reserved words that should be auto-escaped.
* Auto-completion is now case-insensitive.
* Fix the broken completion for multiple sql statements. (Thanks: `Darik Gamble`_)

0.13.0
======

Features:
---------

* Add -d/--dbname option to the commandline.
  eg: pgcli -d database
* Add the username as an argument after the database.
  eg: pgcli dbname user

Bug Fixes:
----------
* Fix the crash when \c fails.
* Fix the error thrown by \d when triggers are present.
* Fix broken behavior on \?. (Thanks: `Darik Gamble`_)

0.12.0
======

Features:
---------

* Upgrade to prompt_toolkit version 0.26 (Thanks: https://github.com/macobo)
  * Adds Ctrl-left/right to move the cursor one word left/right respectively.
  * Internal API changes.
* IPython integration through `ipython-sql`_ (Thanks: `Darik Gamble`_)
  * Add an ipython magic extension to embed pgcli inside ipython.
  * Results from a pgcli query are sent back to ipython.
* Multiple sql statements in the same line separated by semi-colon. (Thanks: https://github.com/macobo)

.. _`ipython-sql`: https://github.com/catherinedevlin/ipython-sql

Bug Fixes:
----------

* Fix 'message' attribute not found exception in Python 3. (Thanks: https://github.com/GMLudo)
* Use the database username as the database name instead of defaulting to OS username. (Thanks: https://github.com/fpietka)
* Auto-completion for auto-escaped column/table names.
* Fix i-reverse-search to work in prompt_toolkit version 0.26.

0.11.0
======

Features:
---------

* Add \dn command. (Thanks: https://github.com/CyberDem0n)
* Add \x command. (Thanks: https://github.com/stuartquin)
* Auto-escape special column/table names. (Thanks: https://github.com/qwesda)
* Cancel a command using Ctrl+C. (Thanks: https://github.com/macobo)
* Faster startup by reading all columns and tables in a single query. (Thanks: https://github.com/macobo)
* Improved psql compliance with env vars and password prompting. (Thanks: `Darik Gamble`_)
* Pressing Alt-Enter will introduce a line break. This is a way to break up the query into multiple lines without switching to multi-line mode. (Thanks: https://github.com/pabloab).

Bug Fixes:
----------
* Fix the broken behavior of \d+. (Thanks: https://github.com/macobo)
* Fix a crash during auto-completion. (Thanks: https://github.com/Erethon)
* Avoid losing pre_run_callables on error in editing.  (Thanks: https://github.com/catherinedevlin)

Improvements:
-------------
* Faster test runs on TravisCI. (Thanks: https://github.com/macobo)
* Integration tests with Postgres!! (Thanks: https://github.com/macobo)

.. _`Amjith Ramanujam`: https://blog.amjith.com
.. _`Andrew Kuchling`: https://github.com/akuchling
.. _`Darik Gamble`: https://github.com/darikg
.. _`Daniel Rocco`: https://github.com/drocco007
.. _`Jay Zeng`:  https://github.com/jayzeng
.. _`蔡佳男`: https://github.com/xalley
.. _dp: https://github.com/ceocoder
.. _`Jonathan Slenders`: https://github.com/jonathanslenders
.. _`Dimitar Roustchev`: https://github.com/droustchev
.. _`François Pietka`: https://github.com/fpietka
.. _`Ali Kargın`: https://github.com/sancopanco
.. _`Brett Atoms`: https://github.com/brettatoms
.. _`Nathan Jhaveri`: https://github.com/nathanjhaveri
.. _`Çağatay Yüksel`: https://github.com/cagatay
.. _`Michael Kaminsky`: https://github.com/mikekaminsky
.. _`inkn`: inkn
.. _`Johannes Hoff`: Johannes Hoff
.. _`Matheus Rosa`: Matheus Rosa
.. _`Artur Dryomov`: https://github.com/ming13
.. _`Stuart Quin`: https://github.com/stuartquin
.. _`Tamas Boros`: https://github.com/TamasNo1
.. _`Jacek Wielemborek`: https://github.com/d33tah
.. _`Rodrigo Ramírez Norambuena`: https://github.com/roramirez
.. _`Anthony Lai`: https://github.com/ajlai
.. _`Ari Summer`: Ari Summer
.. _`David Szotten`: David Szotten
.. _`Fernando L. Canizo`: Fernando L. Canizo
.. _`Tim Sanders`: https://github.com/Gollum999
.. _`Irina Truong`: https://github.com/j-bennet
.. _`James Munson`: https://github.com/jmunson
.. _`Fernando Mora`: https://github.com/fernandomora
.. _`Timothy Cleaver`: Timothy Cleaver
.. _`gtxx`: gtxx
.. _`Joakim Koljonen`: https://github.com/koljonen
.. _`Anže Pečar`: https://github.com/Smotko
.. _`Catherine Devlin`: https://github.com/catherinedevlin
.. _`Eric Wald`: https://github.com/eswald
.. _`avdd`: https://github.com/avdd
.. _`Adrian Dries`: Adrian Dries
.. _`Julien Rouhaud`: https://github.com/rjuju
.. _`Lim H`: Lim H
.. _`Tahir Butt`: Tahir Butt
.. _`Tiziano Müller`: https://github.com/dev-zero
.. _`Janus Troelsen`: https://github.com/ysangkok
.. _`Fabien Meghazi`: https://github.com/amigrave
.. _`Manuel Barkhau`: https://github.com/mbarkhau
.. _`Sergii`: https://github.com/foxyterkel
.. _`Lele Gaifax`: https://github.com/lelit
.. _`tk`: https://github.com/kanet77
.. _`Owen Stephens`: https://github.com/owst
.. _`Russell Davies`: https://github.com/russelldavies
.. _`Dick Marinus`: https://github.com/meeuw
.. _`Étienne Bersac`: https://github.com/bersace
.. _`Thomas Roten`: https://github.com/tsroten
.. _`Gustavo Castro`: https://github.com/gustavo-castro
.. _`Alexander Schmolck`: https://github.com/aschmolck
.. _`Andrew Speed`: https://github.com/AndrewSpeed
.. _`Dmitry B`: https://github.com/oxitnik
.. _`Marcin Sztolcman`: https://github.com/msztolcman
.. _`Isank`: https://github.com/isank
.. _`Bojan Delić`: https://github.com/delicb
.. _`Frederic Aoustin`: https://github.com/fraoustin
.. _`Jason Ribeiro`: https://github.com/jrib
.. _`Rishi Ramraj`: https://github.com/RishiRamraj
.. _`Matthieu Guilbert`: https://github.com/gma2th
.. _`Alexandr Korsak`: https://github.com/oivoodoo
.. _`Saif Hakim`: https://github.com/saifelse
.. _`Artur Balabanov`: https://github.com/arturbalabanov
.. _`Kenny Do`: https://github.com/kennydo
.. _`Max Rothman`: https://github.com/maxrothman
.. _`Daniel Egger`: https://github.com/DanEEStar
.. _`Ignacio Campabadal`: https://github.com/igncampa
.. _`Mikhail Elovskikh`: https://github.com/wronglink
.. _`Marcin Cieślak`: https://github.com/saper
.. _`Scott Brenstuhl`: https://github.com/808sAndBR
.. _`easteregg`: https://github.com/verfriemelt-dot-org
.. _`Nathan Verzemnieks`: https://github.com/njvrzm
.. _`raylu`: https://github.com/raylu
.. _`Zhaolong Zhu`: https://github.com/zzl0
.. _`Xavier Francisco`: https://github.com/Qu4tro
.. _`VVelox`: https://github.com/VVelox
.. _`Telmo "Trooper"`: https://github.com/telmotrooper
.. _`Alexander Zawadzki`: https://github.com/zadacka
.. _`Sebastian Janko`: https://github.com/sebojanko
.. _`Pedro Ferrari`: https://github.com/petobens
.. _`BrownShibaDog`: https://github.com/BrownShibaDog
.. _`thegeorgeous`: https://github.com/thegeorgeous
.. _`laixintao`: https://github.com/laixintao
.. _`anthonydb`: https://github.com/anthonydb
.. _`Daniel Kukula`: https://github.com/dkuku
