Upcoming
==============

### UPSTREAM AL 2026-12-10 (original/main sigue en 8b3b281f, nada mergeado desde el 28/11)
- [ ] #1608 (Ctrl-U/Ctrl-Y en vi): un tercero explico que en vi se pega con Esc + p; nada nuestro

### UPSTREAM AL 2026-12-03 (original/main 8b3b281f, mergeado en el fork 1480f733)
- [ ] Comentario de #1667 reescrito el 10/12 con la reproduccion real (locale ASCII), sin publicar
- [ ] #1664: Irina pidio (28/11) no atar format_arrays a floatfmt; el autor lo hizo en acf3e305
      (format_arrays siempre al final de los preprocessors). El fork lo resolvio distinto (1928b56e):
      cuando mergeen, alinear format_output a esa forma (conflicto esperado ahi)
- [ ] #1631 (passwords literales en service files): solo merge de main el 28/11, nada nuevo

### UPSTREAM AL 2026-11-24
- [ ] Terceros probados el 2026-11-26 contra PG 18: #1661 (\sf con colores) anda, \o y pipe sin
      escapes; #1665 (--env-file, dotenv) anda en smoke. Comentarios escritos, sin publicar (son
      features; Diego decide). #1663 (SSL de pg_service.conf): el fork ya pasa todos los params (#1474)

### UPSTREAM AL 2026-11-10

### WINDOWS CI EN UPSTREAM (2026-11-04)
- [ ] dbcli/pgcli#1657 en DRAFT (rama upstream/windows-unit-tests, bcee5e32 + b1901849 sobre original/main
      27be0dda): job windows-latest + 3 fixes de tests. Verde en el fork (2808 passed). Retoma #1442 de Damien.
      Sacar de draft cuando Diego diga; avisar en #1442
- [x] #1653 mergeado por Irina el 2026-11-03; traido al fork (3d9c8d79)

### PENDIENTES 2026-11-02 (decide Diego)
- [ ] REGRESION EN UPSTREAM (sigue con cli_helpers 2.15.5, verificado 2026-11-26 en dc9ce944): cli_helpers 2.15.3 (28/10, su #122, a partir de nuestro issue #121) infiere
      float para float/Decimal y despierta align_decimals en pgcli: `pgcli -t` con una columna numeric o
      float da "list index out of range" y el csv sale con espacios ("  1.5"). Verificado en original/main
      d948fd0b con 2.15.3. El fork no lo tiene (a4ccce28). Opciones: rehacer #1655 (draft) con el fix de
      a4ccce28 y sacarlo de draft; issue corto en pgcli; PR a cli_helpers (align_decimals dimensiona por
      headers y revienta con headers vacios)

### PENDIENTES 2026-10-29
- [ ] El checkout de pgcli.daf en `d` (HEAD 137867ce) tiene archivos modificados sin commitear
      (ci.yml, codeql.yml, AUTHORS, README...). No se toco el 2026-11-10: revisar antes de actualizarlo
- [ ] PR #1655 (draft) tiene la regresion de align_decimals (-t se cae, csv con espacios): rehacerlo
      con la alineacion a la derecha antes de sacarlo de draft
- [ ] .pgpass de lm1/lm2/beta: tienen el suyo (860 lineas vs 772 de t); Diego decide si se pisa

### PENDIENTES 2026-10-21 (decisiones de Diego de la madrugada)
- [ ] ACORDARSE: ~/.config/pgcli NO va a syncthing (decision 2026-10-21). Copiar a mano config y
      dsn.d a `d` cuando cambien
- [x] Candidatos a upstream de la revision (R1 y R13; los cosmeticos R9/R10/R11/R12 quedan):
      R1: rama `upstream/auto-expand-without-prompt` (0270ec58 sobre original/main 3c3776cf) pusheada
      al fork y PR ABIERTO con el OK de Diego ("dale"): dbcli/pgcli#1654. Tests: 2 nuevos, fallan sobre el
      main.py de upstream; test_main.py de upstream 109/110 (el rojo es test_format_array_output_expanded,
      ya roto en upstream por cli-helpers 2.15.2, lo arregla nuestro #1653). Autores limpios.
      R13 NO ES LO QUE PARECIA: el bloque de column_types es codigo muerto (se calcula despues de
      list(cur)); el bug real es que `float` de [data_formats] no aplica NUNCA (ni en el fork ni en
      upstream): sin tipos explicitos cli_helpers infiere y su TYPES rankea float y Decimal iguales,
      el inverso devuelve Decimal y format_numbers solo formatea `is float`. Diego: "dale gas" a las
      tres (2026-10-21 mediodia): (a) fork: commit 19c2ceea pusheado (CI verde 6/6) e instalado en t (sha256 del
      codigo 8667deed1e2ea3fe); tipos desde cur.description antes de list(cur), a las dos llamadas del
      formatter; 3 tests vivos que fallan sin el fix; suite 3965 passed. Efecto visible: `float` de
      [data_formats] aplica y los numerics/floats se alinean por el punto decimal por defecto.
      (b) PR dbcli/pgcli#1655 desde `upstream/number-formats-from-the-cursor` (fa71875f + df8e7a19).
      (c) issue dbcli/cli_helpers#121 (TYPES rankea float y Decimal en 3 desde v1.0.0, 2017)


### RELEVAMIENTO DE UPSTREAM 2026-10-02 (que cambio desde el 22/09)
# original/main SIN commits nuevos desde la 4.7.1 (101e523e, 20/09). fork/main no tiene nada
# de upstream sin mergear. La cola subio de 15 a 21 PRs abiertos y los mantenedores casi no
# aparecieron: lo unico de un mantenedor desde el 21/09 es una linea de dbaty en el #1625.
# Nuestros 5 abiertos (#1628, #1637, #1640, #1645, #1647) siguen SIN review humano, todos
# mergeables y con CI verde (el codex-review rojo de #1637/#1640 es el ruido de siempre).
- [ ] #1647 "# es XOR, no comentario" (arregla el issue #1646). MANDADO 2026-09-21, faltaba
      en la lista de "NUESTROS PRs". dbaty confirmo el bug en el issue; el PR sin review
- [ ] `upstream/test-future-proofing`: 2026-10-07 rebaseada sobre original/main (101e523e),
      579 tests verdes con -W error, autores limpios, pusheada al fork. Diego el 07/10: "nada
      a upstream", asi que NO se abre PR por ahora; la rama queda lista. SIN changelog: dbaty
      insistio el 01/10 en el #1625 en que los cambios de test no van al changelog
- [x] 4.7.2 RELEASED 2026-10-07 a pedido de Diego ("saca la 4.7.2 en release"): tag v4.7.2,
      GitHub release con el wheel y notas de todo lo que hay desde v4.6.2, instalada en `t`.
      Falta instalarla en `d` (sin respuesta por ssh ese dia)
- [ ] El .git de `d` quedo atras: `main` local en 9d6d114 (19/08), 146 commits detras de
      fork/main, con el working tree IDENTICO a fork/main (lo trae unison, que no sincroniza
      .git). Ademas user.name ahi sigue en "DiegoDAF" (el arreglo a "Diego" fue solo en `t`).
      No commitear desde `d` hasta alinear: `git reset fork/main` (mixto, no toca archivos).
      2026-10-07: `d` no respondio por ssh (timeout), sigue pendiente
# TERCEROS con movimiento:
#   - #1636 COPY (anandghegde): el autor volvio a contestar el 02/10 la pregunta de j-bennet
#     del 14/09; sin respuesta de mantenedores. Nosotros ya lo tenemos
#   - #1642 `\crosstabview` (anandghegde, NUEVO 19/09, +355 lineas, toca main.py, pgbuffer.py
#     y pgexecute.py): sin reviews. No lo tenemos; cherry-pick cuando entre
#   - #1633 Keychain macOS: dos approvals de UsmanGhias, que NO es mantenedor (association
#     NONE); no destraba el merge
#   - #1625 xfail: dbaty repitio el 01/10 que saque la entrada del changelog
#   - #1629 (dbaty, SQL_ASCII) sigue en draft, parado desde el 04/09: 28 dias. Bloquea el #1628
#   - #1641 (dbaty, pin de actions + Dependabot): abierto desde el 19/09, sin review
#   - sin cambios: #1638, #1631, #1635, #1632, #1613, #1605, #1571 y la discussion #1603

### EN ESPERA, DECISION DE DIEGO (aplazado el 2026-09-22: "lo vemos mas tarde")
- [x] 1) PERMISOS DEL .pgpass: RESUELTO 2026-09-22 (a2b603ab), con el alcance acotado que
      pidio Diego ("tirale el control de 0600"): se agrego SOLO el chequeo de permisos, no la
      unificacion de los dos lectores.
      # El chequeo ahora vive en un solo lugar, `pgpass.has_safe_permissions()` (era privado,
      # pasa a publico), y lo usan tanto pgcli como los wrappers. Los wrappers ademas IMPRIMEN
      # el mismo warning que libpq ("has group or world access; permissions should be u=rw
      # (0600) or less") en vez de devolver None calladitos: si no, el dia que alguien apreta
      # los permisos el backup falla sin explicacion.
      # MEDIDO contra el .pgpass real antes de tocar: 544 lineas, 541 con comodin, 3 concretas,
      # y las 3 siguen resolviendo. 4 tests, verificados con mutacion (fallan sin el chequeo).
- [x] RESUELTO 2026-10-16 (ae285aac), ver abajo. Era: unificar el MATCHEO de los dos lectores. Siguen siendo dos
      implementaciones: la de los wrappers hace fnmatch sobre host/database/user (soporta globs
      tipo `*.example.com`) y la de pgpass.py compara por igualdad o `*`. Cambiar de una a otra
      puede dejar de matchear lineas que hoy matchean, y en el .pgpass real 541 de 544 lineas
      usan comodines, asi que el riesgo es concreto. Medir entrada por entrada antes de tocar
- [ ] 2) INSTALAR LA BUILD CON EL FIX DE URI en las dos maquinas de trabajo: corren la build del
      2026-09-22 de la manana, que NO tiene el fix de `-d postgresql://...` ni los 139 tests.
      # 2026-09-22: los 4 servidores SI quedaron con la build nueva (sha256 d3c989914a46...).
      # El inventario por maquina vive FUERA de este repo, en ../instalaciones-locales.md:
      # los hostnames de infra no van a un repo publico.
      # La version sigue en 4.7.2 SIN bumpear (a proposito), asi que `pgcli --version` no
      # distingue una build de la otra: comparar por el sha256 del codigo instalado.
      # Build de la manana, hoy instalada en las dos: a4de3d09e19eafa071c4d06c6f14d64e367c1233f4e7db1275113c06f3c3e6fe
      # Receta: python -m build --wheel && uv tool install --force --reinstall --python 3.12 \
      #   "dist/pgcli-4.7.2-py3-none-any.whl[sshtunnel,keyring]"   (y scp del wheel a `d`)

### LECCION 2026-09-21: ESPERAR A QUE BAJE LA COLA NOS COSTO DOS PRs
# Los dos eran fixes triviales y objetivos, de los que entran en un minuto:
#   - CodeQL deprecado: lo mandamos (#1639) y dbaty ya lo tenia hecho y con mas cosas (#1641)
#   - el @dbtest faltante: lo teniamos ARREGLADO EN RAMA desde el 16/09 y no lo mandamos.
#     Ben Beasley (musicinmybrain) lo mando como #1643 y se mergeo en un dia. Encima el test
#     sin @dbtest lo habiamos introducido NOSOTROS en upstream con los PRs de -c/-f
- [ ] REGLA NUEVA: la politica de "no saturar la cola" aplica a FEATURES, no a fixes chicos y
      objetivos. Esos se mandan apenas estan listos
- [ ] REGLA NUEVA (pedido de Diego el 21/09): al mandar un PR, revisar los LINTERS, no solo la
      suite. El #1645 volvio con una alerta de CodeQL ("except clause does nothing but pass and
      there is no explanatory comment") con ruff, mypy y 2794 tests en verde. CodeQL NO aparece
      como check rojo: llega como comentario inline de github-advanced-security[bot], hay que
      leerlo con `gh api repos/dbcli/pgcli/pulls/<n>/comments`.
      Todo `except` que se trague un error lleva comentario adentro explicando por que

### PENDIENTE DE DIEGO (auditoria 2026-09-16): decisiones y pushes
- [x] RESUELTO 2026-09-17 (11f60e0): `Include` de `~/.ssh/config` ahora se expande antes de que
      paramiko parsee. Medido 17/17 contra `ssh -G`. Lo no obvio, que hubo que MEDIR: ssh
      RESTAURA el contexto Host/Match despues del include, y ademas solo procesa el include si
      ese bloque matchea; un archivo plano no puede expresar esa condicion para los bloques que
      el incluido abre, asi que en ese caso se conservan las directivas sueltas que si aplican
      al padre y se descarta el resto con un debug. El config real de Diego (39 hosts, sin
      Include) resuelve identico que antes
- [x] RESUELTO 2026-10-16 (2ffb2a91 y 9466290d), ver abajo. Era: `/etc/ssh/ssh_config` y `/etc/ssh/ssh_config.d/` siguen sin
      leerse (ssh los lee DESPUES del config del usuario). Y `%r`/`%p` dentro de un ProxyJump se
      expanden con el User/Port del bloque o el usuario LOCAL, nunca con los de la URL del tunel:
      eso es de paramiko y no se arregla por la API publica
- [x] PUSH HECHO 2026-09-16: `fork/main` = `1cbc87f`, 20 commits despues del tag v4.6.2. Ninguno
      bumpea `__version__` (sigue 4.6.2, sin release nueva). CI del fork VERDE por primera vez
      desde antes del 09-10: los 5 jobs de la matriz (3.10 a 3.14) con unit + integration (behave)
      + ReST + ruff + mypy, y CodeQL en verde con las actions v4/v5 pinneadas por SHA
- [x] HECHO 2026-09-16 14:50: build local 4.6.2 (con los 21 commits) instalada en `t` y en `d`
      (`--force --reinstall --python 3.12`, extras `[sshtunnel,keyring]`). OJO: el numero de version
      es 4.6.2 igual que el release publicado, pero el codigo tiene los commits de la auditoria
- [x] WORKAROUND REVERTIDO en `t`: los 3 bloques volvieron a `ProxyJump` (backup del workaround en
      `~/.ssh/config.bak-workaround-20260916-1448`). VALIDADO contra los 3 hosts reales: el tunel SSH
      levanta por el jump y el canal direct-tcpip llega a 5432 y 6432 del otro lado. Sin tocar
      ninguna base: solo se abrio y cerro el canal TCP, sin handshake de PG ni queries
- [x] `d` estaba prendida y tenia 4.6.1 (no 4.5.8 como decia la nota): actualizada a la build nueva.
      Su `~/.ssh/config` no tiene ni ProxyJump ni ProxyCommand, no alcanza esos hosts por jump
- [x] PERMISOS: el fix solo ajusta el archivo que abre, asi que los logs rotados de otros dias y el
      `history` seguian 664. Pasados a 600 a mano en `t` y `d` (one-shot; de aca en mas los crea
      pgcli con 600). El history solo se ajusta solo en modo interactivo: el bloque `-c`/`-f` sale
      antes de llegar a esa linea, por diseno
- [ ] HISTORIAL PUBLICO: `todo.md` nombro la cuenta de trabajo en los commits c229a45 (2026-09-03) y
      9e02396 (2026-09-10), ya pusheados a `fork/main` (repo publico). El archivo actual ya esta
      limpio (9a709eb); reescribir el historial es decision de Diego (implica force-push del fork)
- [x] HECHO 2026-09-17: los dos CLAUDE.md (`~/scripts/` y `~/.claude/`) decian `pgcli.dev/`, un
      directorio que NO existe. Ahora dicen `pgcli.daf/`, con una linea aclarando el nombre viejo
      y otra diciendo que `pgcli/pgcli/` es el clon de solo lectura de referencia. Backups al lado
- [x] HECHO 2026-09-17: de los 4 candidatos chicos salidos de la auditoria, DOS se mandaron
      (#1639 CodeQL y #1640 sqlparse) y los otros dos quedaron en rama, listos (ver la seccion
      "LISTOS PARA MANDAR"). El de ProxyJump no va a pgcli: upstream usa la libreria `sshtunnel`,
      cuyo `_read_ssh_config` tambien lee solo proxycommand; ese PR iria a pahaz/sshtunnel
- [x] 2026-10-16: rama upstream/exit-status-like-psql lista, PR a la espera del OK de Diego. Era: upstream mergeo #1542/#1543/#1544 con `-c`/`-f` saliendo con exit 0 aunque falle un statement;
      el fork sale con 1 (psql -c tambien sale 1; -f sale 3 con ON_ERROR_STOP). Evaluar PR
      "exit non-zero on error like psql" cuando haya lugar en la cola

### CHEQUEO OBLIGATORIO ANTES DE QUE MERGEE UN PR (anotado 2026-09-10)
# QUE PASO: en el grafico de contribuidores de dbcli/pgcli del ultimo mes aparecen
# la cuenta de TRABAJO (2 commits) y `claude` (3 commits). NO son commits sueltos:
# GitHub, al hacer SQUASH MERGE, agrega como Co-authored-by a TODOS los autores
# distintos de la rama. Yo mire solo el campo author y dije que upstream estaba
# limpio; estaba equivocado, hay que mirar la rama ENTERA y los trailers.
#   - la cuenta de trabajo salio de 3 merges hechos con el boton "Update branch" de la
#     web estando logueado con la cuenta de trabajo: 19c9730 (2026-03-27) y c8f1b0d
#     (2026-08-24) en feature/command-option, a665991 (2026-08-24) en feature/yes-option.
#     Terminaron como co-autores de 924e7d4 (#1542) y 8e4aef4 (#1544).
#   - claude salio de los trailers Co-Authored-By que arrastraban esas ramas
#     (12 en command-option, 9 en yes-option).
# NO SE PUEDE DESHACER: ya esta en main de dbcli.
- [ ] SIEMPRE antes de mandar un PR y ANTES de que lo mergeen:
      bash ../check_pr_authors.sh <rama> original/main   (vive fuera del repo, en ~/scripts/pgcli/)
      (mira autores de toda la rama + trailers; probado: detecta el caso del #1542)
- [ ] NUNCA apretar "Update branch" en la web sin mirar con que cuenta estas logueado.
      Mejor hacer el merge local y pushear, que ahi manda la identidad del repo
- [x] Arreglado el user.name local de pgcli.daf: decia "DiegoDAF", ahora "Diego"
      (tu CLAUDE.md pide "Diego"; habia 61 commits con el nombre equivocado)
- [x] RESUELTO (verificado 2026-10-21): el user.email GLOBAL ya es el noreply de GitHub, asi que
      ningun repo sin override commitea con el gmail personal; el includeIf de trabajo queda igual

### PLAN DE PRs A UPSTREAM (mapa completo, revisado 2026-09-16 con datos frescos de la API)

# --- MARCADOR ---------------------------------------------------------------
# 11 PRs nuestros MERGEADOS: #1542 -c, #1543 -f, #1544 -y, #1545 -t, #1546 .pgpass+tunel,
#   #1559 comentarios finales, #1609 \ne, #1619 timeouts behave, #1620 explain mode,
#   #1621 -l/--ping, #1622 --timeout
# 6 cerrados sin mergear (viejos, reemplazados): #1530, #1538, #1539, #1540, #1541, #1547
# 2 ABIERTOS hoy: #1637 y #1628
# La cola de upstream tiene 15 PRs abiertos en total, o sea que 2 nuestros es razonable.

### NUESTROS PRs (estado 2026-09-21)
# UPSTREAM PUBLICO 4.7.0 el 19/09 y 4.7.1 el 20/09. La 4.7.0 es LA RELEASE DONDE SALIERON
# NUESTRAS FEATURES: -c/--command, -f/--file, -y/--yes y -t/--tuples-only. La 4.7.1 salio al
# dia siguiente solo para arreglar el numero que reportaba `pgcli --version`.
- [ ] #1637 "--no-timings / --no-status" (item 11 del #1603). OJO 2026-10-14: --no-status oculta errores, ver #1649. Abierto 15/09, sin review. ESPERAR
- [ ] #1628 "SQL_ASCII". BLOQUEADO por el #1629 de dbaty, que lleva 17 DIAS SIN UN SOLO
      COMENTARIO (parado desde el 04/09). Ojo: la 4.7.0 trae un fix de encoding que SUENA igual
      ("TypeError: cannot use a string pattern on a bytes-like object ... SQL_ASCII") pero es el
      del escape_name (#1612), que ya estaba: NO cubre lo nuestro (crash del prompt por
      get_socket_directory() ni el mensaje con b'...' del timezone).
      DECIDIR: preguntar en el #1629 si piensan avanzarlo y ofrecer tomarlo nosotros
- [ ] #1640 "sqlparse >= 0.6.0". SIGUE VIGENTE: upstream continua en >=0.3.0 con los 11 avisos
- [ ] #1645 "history/log/config en 0600". MANDADO 2026-09-21. Rebasado sobre 4.7.1
- [x] #1639 "CodeQL v4" CERRADO por dbaty el 21/09: "I did the same (and some more) in a
      separate pull request: #1641". Su PR ademas pinnea todas las actions y suma Dependabot
- [x] COMENTARIO en el #1638 (PR ajeno de Tatamis): le marcamos que su fix NO alcanzaba (el
      crash se MOVIA de meta.py:162 a pgcompleter.py:77). Lo reprodujo, aplico nuestra
      sugerencia y agrego tests. Ejemplo de que comentar PRs ajenos con evidencia medida sirve

### PROXIMOS A MANDAR, uno por vez y solo cuando baje la cola
- [ ] 1) Item 8 del #1603: `-o/--output`   <-- EL SIGUIENTE
      # Misma familia de scripting que los 4 que ya entraron (-c, -f, -y, -t). Chico y
      # autocontenido. Ahora tiene mejor pie que nunca: los 4 hermanos estan mergeados.
- [ ] 2) Item 6 del #1603: namedqueries.d + sufijo de version (estilo psqlrc-NN)
      # La version del server sale del startup packet (conn.info.server_version), sin
      # round-trip extra.
- [ ] 3) Item 5 del #1603: `dsn.d/`  (BAJADO el 2026-09-03, sigue ultimo)
      # Perdio su respaldo: el issue #1489 lo cerro j-bennet al mergear el #1617 de
      # ChrisJr404 (72c5f91), que resuelve -D y --list-dsn por otra via, sin drop-in.
      # a) hay que REBASAR sobre esa forma nueva (toca las mismas 2 lineas de main.py)
      # b) el pitch se para solo en el valor de la feature (Diego tiene 105 alias)
      # c) PREGUNTAR en el #1603 si les interesa el formato drop-in ANTES de escribir el PR
- [ ] NO MANDAR: item 21 (log_truncate_on_rotation) depende del item 12 (rotacion de logs),
      que upstream ya pospuso una vez ("revisit" en los #1541/#1547).

### LISTOS PARA MANDAR: 2 ramas ya escritas, probadas y esperando lugar en la cola
# Las cuatro salieron de la auditoria del 2026-09-16. Dos se mandaron el 17 (#1639 y #1640).
# Estas dos estan COMPLETAS: nacen de original/main, suite completa verde contra PG real,
# ruff y format limpios, y check_pr_authors.sh dice Limpio. Solo falta apretar el boton.
- [ ] RAMA `upstream/test-future-proofing` (2 archivos, 13 lineas, SIN changelog: upstream no
      registra cambios de test) -> "tests: stop using two APIs that the next major bump removes"
      # (a) `itertools.product` pasado a `parametrize` en test_smart_completion_multiple_schemata:
      #     pytest ya avisa (PytestRemovedIn10Warning) y pytest 10 lo convierte en error
      # (b) `click.get_text_stream("stdin")` en test_prompt_utils: Click 9 lo elimina y ya avisa.
      #     Es literalmente `sys.stdin`, y el test solo usa `.isatty()`
      # NO esta pusheada al fork todavia
- [ ] RAMA `upstream/private-state-files` (4 archivos, 117 lineas, 6 tests + changelog)
      -> "Create the history, log and config files readable by their owner only"
      # El mas grande de los cuatro y el unico que puede generar discusion, por eso va ultimo.
      # Adaptado al codigo de UPSTREAM (no tiene rotacion de logs ni $XDG_STATE_HOME, los puntos
      # de enganche son otros: main.py:663 el handler y main.py:1113 el FileHistory).
      # Incluye los dos casos que marco la revision adversarial: `/dev/null` (history_file
      # apuntando ahi es el modo "no grabar nada"; como root un chmod lo romperia para todo el
      # sistema) y FIFO (colgaba el arranque en open()). fstat+fchmod, sin ventana TOCTOU.
      # MANDAR CUANDO entre alguno de los que estan en vuelo. NO esta pusheada al fork todavia

### PRs DE TERCEROS que nos tocan (estado 2026-09-16)
- [ ] #1629 dbaty (SQL_ASCII): BLOQUEA nuestro #1628 por acuerdo. Sin movimiento desde el 04/09
- [ ] #1631 jackwalkerlabs (passwords literales en service files): CONFLICTING, 4 reviews.
      Detras de el tenemos ENCOLADO nuestro PR del warning por comentarios inline (a617ff2)
- [ ] #1635 jackwalkerlabs (ConfigObj -> configparser en pgclirc): va a CHOCAR con nuestro
      config.py. Ya lo probamos contra el pgclirc real de Diego: 85 claves, 84 identicas, y
      arregla un crash que hoy existe con una coma en `prompt`. Cuando entre, rebasar
- [ ] #1636 anandghegde (COPY stdin/stdout): 3 reviews. Nosotros YA lo tenemos aplicado
- [ ] #1633 MelvinCERBA (Keychain macOS): cherry-pick cuando entre
- [ ] #1632 jackwalkerlabs (service names en el prompt): 0 comentarios, nadie lo mira
- [ ] #1613 dcavalcante (meta-comandos de filesystem): 0 comentarios desde el 12/08
- [ ] #1605 youdie006: j-bennet le pidio resolver conflictos el 04/09, sigue sin moverse
- [ ] #1625 pacocartones (xfail): discutido, sin cerrar
- [ ] #1571 jrraymond ($XDG_STATE_HOME para log e history): TRABADO desde MAYO por conflictos.
      NOSOTROS YA LO TENEMOS implementado y funcionando desde la v4.5.7. Oportunidad: ofrecer
      nuestra version o ayudarlo a destrabarlo, es un feature que ya usamos todos los dias

### DISCUSSION #1603 "Features I maintain on top of upstream"
# https://github.com/dbcli/pgcli/discussions/1603 - creada 2026-06-03 por DiegoDAF
# Lectura honesta: como vidriera NO funciono. 1 upvote y cero comentarios de terceros en
# 3 meses, nadie pidio nunca un numero. Los 11 merges vinieron de mandar PRs chicos, no de
# la lista. Igual sirve como indice propio y como carta de presentacion al mandar cada PR.
# REESCRITA el 2026-09-16: ahora es SOLO una lista de PENDIENTES (decision de Diego).
# Quedaron 18 items; salieron los mergeados (4, 7, 9, 10 y 23) y todo el historial de merges.
# La numeracion NO se toca nunca: los numeros son con lo que la gente elige un item, y hay
# comentarios viejos que los citan. Por eso hay huecos, con una linea arriba que lo explica.
# El 2026-09-16, a pedido de Diego, se saco tambien la seccion final de bugs de upstream y
# los 4 candidatos de la auditoria: el post termina en el bloque Status.
- [ ] MANTENIMIENTO: cada vez que mergeen algo nuestro, SACAR ese item del post (no marcarlo
      como merged). Hoy quedan por sacar, cuando entren: item 11 (#1637) y los que sigan
- [ ] Eventual: sumar ssh_tunnel_save_password como feature a ofrecer en la lista
- [x] CONSULTA de Diego 2026-09-17: contador de visitas estilo odometro en el post. EVALUADO,
      NO se hace. Tres razones: (a) GitHub no sirve imagenes externas directo, las proxya por
      Camo y las cachea, asi que el numero cuenta refrescos del proxy y no visitas; (b) seria un
      beacon de un TERCERO dentro de un repo AJENO: cada persona que abra la discussion le pega
      a ese servicio por una imagen que pusimos nosotros, y queda escrito en el markdown;
      (c) la senal real ya la tenemos (1 upvote, 0 comentarios en 3 meses) y la metrica que
      importa son los merges, que vienen de mandar PRs chicos.
      SI Diego quiere el juguete, el lugar legitimo es el README de NUESTRO repo `pgcli.daf`,
      donde ademas GitHub Insights ya da trafico y clones reales sin depender de terceros

### FORK: features inspiradas en pgadmin4 (analisis 2026-07-15)
# Lista completa (47) + detalle en notas LOCALES (no en este repo publico):
#   ../pgadmin-feature-ideas.md  (los 47, con valor/portabilidad/esfuerzo)
#   ../pgadmin-feature-plans.md  (planes detallados de EXPLAIN / Query-tool / Conexiones)
- [x] #1 psql-style paste (paste_mode + F6 toggle) -> v4.5.4, PUSHEADO
- [x] #2 EXPLAIN summary (slowest nodes / time by relation / estimate misses; explain_summary default False) -> v4.5.5, LOCAL listo para push
- [x] #3 Query-tool bundle -> v4.5.6, LOCAL (commit sin push; falta test de Diego en nb). Ver seccion 2026-07-15
- [~] #4 Conexiones -> CERRADO 2026-07-17 (redundante, verificado en codigo). post-connect SQL: YA ESTA (init-commands global/DSN/--init-command). .pg_service.conf: YA ESTA (parse_service_info lee ~/.pg_service.conf/PGSERVICEFILE/PGSYSCONFDIR + service=/PGSERVICE). keepalives + connect_timeout: ya usables por passthrough de libpq en el connstring (?connect_timeout=10&keepalives=1...), feature dedicada = YAGNI. SSL ~ expansion: unico gap real (no se expande ~ en sslrootcert/sslcert/sslkey) pero usamos rutas absolutas -> sin necesidad practica. Reabrir solo si aparece un caso concreto
- [ ] Backlog (~40 restantes en ideas.md): sub-warnings de EXPLAIN (nested-loop/hash-spill/bitmap-recheck), tweaks de autocomplete, params chicos de conexion, y varios de bajo valor. Ir picando por valor

### Bookkeeping / nice-to-have
- [x] CERRADO 2026-09-17: el #1601 esta mergeado upstream desde el 2026-06-03 y nosotros YA
      tenemos lo que importa (`license = "BSD-3-Clause"`). Lo de `setuptools_scm` NO se adopta a
      proposito: tomaria la version de los tags de git y pelearia con nuestro bump manual de
      `pgcli/__init__.py`. Esa decision ya esta escrita como comentario en el pyproject
# (nota vieja) - toca como versionamos, revisar con calma
- [x] CERRADO 2026-09-17: las tres ramas que figuraban como borrables (feature/stream-results,
      feature/ssh-tunnel-keyring, integration/nb-install) YA NO EXISTEN, ni local ni en el fork.
      Verificado con `git rev-parse` y `git ls-remote`

### AUDITORIA READ-ONLY 2026-10-16/20: fixes pendientes (reporte: ../pgcli-daf-audit-2026-10-20.md)
# Auditoria profunda de TODO el fork (4 auditorias paralelas + re-verificacion manual de cada
# hallazgo contra c7d12637 / 4.7.3; los HIGH se reprodujeron en vivo). Tests: 3663 passed,
# coverage 88%. Resultado: 4 HIGH, 10 MEDIUM, 9 LOW. Ningun HIGH toca el camino de conexion
# normal. Los dos primeros (H4, M1) son codigo que tambien existe en upstream: candidatos a
# PR chico. Orden sugerido de fixes:
- [ ] HIGH-1 (H1) streaming + log file: `format_output` devuelve un chain PAREZOSO; main.py:1909-1911
      lo consume con join() y `output.extend(formatted)` agrega nada -> con stream_results=true
      + --log-file/log_file el log pierde TODAS las filas (van al terminal, no al archivo).
      Fix: materializar la lista antes del join + test
- [ ] HIGH-2 (H2) namedqueries.py:31-43: line_comments_to_block itera solo parsed[0] -> guardar
      una named query MULTI-statement con cualquier `--` descarta calladamente todo lo que sigue
      a la primera. Verificado en vivo ("select 1; -- c\nselect 2" queda "select 1; /* c */\n").
      Fix: iterar todos los statements + test de regresion
- [ ] HIGH-3 (H3) dump_args.py:85-91: `port=` en el query string del URI NO se rechaza y
      rewrite_uri lo conserva -> libpq dialecta 127.0.0.1:<puerto original> en vez del puerto
      del tunel; con PG local en ese puerto se hace el dump de la DB LOCAL creyendo que es la
      remota. Verificado contra libpq real. Fix: rechazar `port` como a host/hostaddr
- [ ] HIGH-4 (H4) pgexecute.py:677: add_notice_handler sin remove -> tras N statements cada
      NOTICE se imprime N veces + memoria sin tope. Fix: try/finally con remove_notice_handler.
      CANDIDATO A PR UPSTREAM
- [ ] MEDIUM-5 (M1) pgexecute.py:557: put_copy_end(b"use \copy instead") ENVIA esa fila como
      ultimo row del COPY FROM STDIN -> se INSERTA en la tabla destino (corrupcion silente).
      Fix: put_copy_end(None). Candidato a PR upstream
- [ ] MEDIUM-6 (M2) `\c newdb newhost` con tunel: connect() copia _conn_params viejos
      (hostaddr=127.0.0.1 + puerto del tunel) -> dialecta el tunel viejo, el host nuevo solo
      sirve para .pgpass/SSL. main.py:795 + pgexecute.py:254-290
- [ ] MEDIUM-7 (M3) `\watch` en -c/-f: loop infinito hasta Ctrl-C (psql lo ignora en modo no
      interactivo). main.py:1646-1653. Fix: ejecutar una vez (o saltar) en command/file mode
- [ ] MEDIUM-8 (M4) restrict mode (CVE-2025-8714): el token se snapshot-kea por invocacion de
      run(); un \restrict en medio de un batch multi-statement (paste interactivo) no protege
      el resto del batch. El camino -f SI esta seguro (run() por statement). Fix: provider del
      token por statement
- [ ] MEDIUM-9 (M5) ssh_tunnel.py:686-689: URL del tunel (puede ser ssh://user:pass@host) se
      imprime a STDERR en el error de no-hostname y a DEBUG en el match. Fix: borrar userinfo
- [ ] MEDIUM-10 (M6) dump.py:105-124: parse_user_and_database lee el valor de opciones que no
      conoce (-t, -n, --exclude-table, --role...) como database -> lookup de .pgpass con dbname
      equivocado (falla con lineas exactas)
- [ ] MEDIUM-11 (M7) dump.py:191-196/dumpall.py:87-92: el -v/--verbose del wrapper se come el
      -v propio de pg_dump -> el verbose de pg_dump nunca se activa
- [ ] MEDIUM-12 (M8) pgcli_dump --dsn X no resuelve el alias a host/port/user/db (pgcli --dsn
      SI lo hace, main.py:1197-1208) -> el tunel lleva a localhost:5432 en el bastion
- [ ] MEDIUM-13 (M9) main.py:417-431: -o/--output y --log-file CLI bypasean _sanitize_path
      (los metacomandos \o/\log-file SI lo usan, main.py:877)
- [ ] MEDIUM-14 (M10) main.py:1553: -f abre el archivo sin _sanitize_path (inconsistente con
      M9)
- [ ] LOW (L1-L9, ver reporte): URI con password en log DEBUG (main.py:2595), SQL crudo en log
      DEBUG antes del masking (main.py:1808), cmd del dump con credenciales en log (dump.py:281),
      re.error sin atrapar (ssh_tunnel.py:592/604), traceback de ValueError en el wrapper,
      fallback dsn->host sin documentar, thread de refresh sin try/except (pierde callback +
      fuga de conexion en modo 2-conexiones), auto-reconnect con _conn_params viejos sin
      re-evaluar el tunel, SQL_ASCII muestra bytes como repr

2026-12-18
===================
- [x] CI de la release (cf67ea93) y del README (2c15be9c) verdes: 10 jobs, Windows y CodeQL en los dos
- [x] Upstream: #1677/#1678 (PohpeDJH) `-t` con numeric/float tiraba IndexError (align_decimals despierto por
      cli_helpers >= 2.15.3); Irina mergeo #1678 (9df52128): conserva los headers hasta despues de los
      preprocessors. El fork NO lo tiene (a4ccce28 saco align_decimals en 4.7.4): repro del issue, -t en vivo y la
      4.7.6 instalada, sin error. En upstream sigue el csv con padding (`" 1.5"`)
- [x] Corregido: con -t el fork YA alinea los numeros a la derecha en vivo (`9990  1125.0  22.5`). Lo de "a la
      izquierda" salio de probar format_output con filas sueltas, sin cursor ni tipos. No hay nada que arreglar
- [x] Fork: merge de upstream 9df52128 (bb9d8428, Diego: "si a los 3"). main.py queda como estaba (sin
      align_decimals desde 4.7.4, -t ya vacia los headers antes; el test del caso ya existia),
      tests/test_tuples_only.py sigue borrado, AUTHORS suma PohpeDJH, changelog en una seccion Upcoming nueva.
      Suite 4131 passed; ruff, mypy y rest limpios
- [x] Issue del csv con padding en upstream: reproducido en vivo en main 9df52128 (`" 1.5"`, `" 3.5"`), con
      cli_helpers 2.15.2 sale limpio y con 2.15.3 no. Borrador mostrado a Diego, SIN publicar (pidio verlo antes)

2026-12-16
===================
- [x] Upstream mergeo #1676 (Irina: saca Python 3.10, suma 3.15; 67bb260d, CI verde 3.11 a 3.15). Sin otros
      merges. #1675: Irina le agradecio al autor, sigue abierto. #1642 (\crosstabview) solo mergeo main.
      #1498 (docs de Debian): un tercero abrio dbcli/pgcli.com#79, nada nuestro
- [x] Fork: merge de upstream 67bb260d (749d9af0). Conflicto en ci.yml: matriz 3.11 a 3.15 con el Postgres
      16 del fork y el job 3.14 contra 18; publish.yml sigue borrado. Changelog en Internal. Suite 4129
      passed, 0 skipped; mypy, ruff 0.17.6 y rest limpios. CI del fork en f2a54344 verde: 3.11 a 3.15,
      3.14 contra 18, Windows y CodeQL
- [x] #1651 y #1657 re-sincronizados con 67bb260d (Diego: solo el resync, sin mensajes): 6475008b y
      7bb7ffa7, sin conflictos, autores limpios. Suite de upstream en cada rama: 2828 y 2821 passed.
      CI de upstream verde en las dos (3.11 a 3.15, CodeQL; #1657 tambien Windows): se fue el rojo de 3.12
- [x] Barrido de PRs abiertos para traer antes del release: nuevos sin evaluar #1670 (WITH RECURSIVE no
      se reconoce como CTE) y #1671 (lista de columnas declarada de la CTE), adityajai119, chicos. Los dos
      bugs se reproducen en el fork; aplicados juntos en un worktree aparte, `WITH RECURSIVE t(n)` da ('n',)
      y los tests de completion pasan (435). `AS MATERIALIZED` tampoco se reconoce, ya en main (no es de ellos)
- [x] Traidos al fork (Diego: "traiga nomas"): #1670 4e73b4cc y #1671 48208e72 (autor adityajai119,
      cherry-pick -x; changelog y AUTHORS resueltos a mano con el nuestro). Cada test nuevo falla sin su
      fix. Suite 4131 passed, 0 skipped; mypy, ruff 0.17.6 y rest limpios. E2E con PGCompleter, cursor
      antes de `from t`: `with recursive t(n)` ofrece n (antes nada), `with t(a, b) as (select ... x, y)`
      ofrece a, b (antes x, y)
      CI del fork en fa24a2dd verde: 3.11 a 3.15, 3.14 contra 18, Windows y CodeQL
- [x] Versiones (Diego: "estamos bien con todas?"): Python, CI 3.11 a 3.15 verde y las maquinas en 3.12
      (masdeli 3.13). Postgres: CI cubre 16 y 18; local, suite pytest contra 17 (initdb descartable) y
      contra 19.0 (contenedor postgres:19 descartable): 4131 passed, 0 skipped en las dos. Humo del CLI
      contra 19 (-l, \dt, \d, \df, \du, explain, arrays, numeric) sin errores. Behave solo corre en CI
- [x] CI del fork contra Postgres 15, 17 y 19 (Diego: "agreguemos pg 17 y 19, 15 tambien"): tres jobs
      3.14 mas, junto al de 18; los 3.11 a 3.15 siguen contra 16. Antes, suite local contra 15.18
      (contenedor descartable): 4131 passed, 0 skipped
      CI del fork en d8482542 verde: los 10 jobs (3.11 a 3.15 contra 16; 3.14 contra 15, 17, 18 y 19,
      unit + behave), Windows y CodeQL
- [x] Release 4.7.6 pedida (Diego: "saque release nomas"); frenada para sumar behave (Diego: "todos los
      bug fixes ... se agrego su test unitario y de behave?" -> unitarios si, behave ninguno). Bump parqueado
      en la rama release-4.7.6-bump (eca06cd9), fuera de main
- [x] Behave para los 12 fixes (fa19b06e): output_formats (arrays, sql-insert/update, row_limit con CTE y
      subquery), service_files (system file y ~/.pg_service.conf con PGSYSCONFDIR), log_encoding (LC_ALL=C),
      edit_function (\ef por firma y nombre ambiguo, con ex), completion (Tab en with recursive, columnas
      declaradas, FROM con comas en mayusculas) y doble Ctrl-C a traves de un proxy TCP que demora el cancel
      (sin proxy el bug no se reproduce: el cancel local dura <1 ms). Los 14 escenarios pasan con los fixes
      y fallan contra v4.7.5 (doble Ctrl-C: 3/3 y 3/3; el log de v4.7.5 dice "closing connection" y la
      query sigue active). Ojo: el harness lanza `python -c` con cwd en el repo, asi que para probar otro
      codigo hay que copiar tests/features al worktree. Behave completo: 76 passed, 9 skipped
- [x] CI de cb9f98cf rojo en 3.14/17 (el resto cancelado por fail-fast): el escenario de FROM con comas
      esperaba "refresh started" y salio "refresh restarted" (el refresh del arranque seguia corriendo).
      Fix 75fb9784: acepta los dos mensajes, como specials, y espera 3 s al refresh
- [x] CI del fork en 75fb9784 verde: los 10 jobs (77 escenarios behave en 15 y 19, los nuevos incluidos),
      Windows y CodeQL
- [x] 4.7.6 preparada: bump reaplicado (db113153, local), suite 4131 passed, wheel construido e instalado en t
      (codigo 9bdc899ed69d9999), humo contra dev OK
- [x] 4.7.6 instalada en lm1, lm2, beta y d (Diego: "instalala en todas las compus mias"): las cinco con 9bdc899ed69d9999
- [x] 4.7.6 PUBLICADA (Diego: "subi el release al fork"): tag anotado v4.7.6 sobre db113153, push de main (cf67ea93)
      y del tag, GitHub release "pgcli.daf 4.7.6" con el wheel (asset verificado identico, sha256 aa5d5c0c...)
- [x] README de la home actualizado a 4.7.6 (seguia en 4.7.4: la 4.7.5 salio sin tocarlo): latest release, URLs de
      `uv tool install` (wheel y tag) y ejemplo de Versions, mas el piso de Python 3.11. URL del wheel: 200 y sha256
      correcto. Regla nueva (Diego): cada release actualiza el README; anotada en CLAUDE.md (paso 10) y en memoria

2026-12-15
===================
- [x] #1674 (apt-get update en CI) MERGEADO por Irina el 15/12 (6018e27e, autores limpios). Tambien
      mergeo #1636 (COPY, 757d0011). #1638 lo cerro su autor
- [x] Fork: merge de upstream 757d0011 (c14c92c9). Conflicto en pgexecute: queda el codigo del fork
      (`_end_stray_copy`, mismo enfoque que #1636), se saco el `_end_copy` duplicado que el auto-merge
      metia; el test nuevo de #1636 esperaba el 42 alineado a la izquierda, el fork lo alinea a la
      derecha como psql. Suite 4112 passed, 0 skipped; mypy y ruff 0.17.6 limpios
- [x] #1651 y #1657 re-sincronizados con 757d0011 (12b6f072 y ba9d3011, sin conflictos, autores
      limpios). Suite de upstream en cada rama: 2828 y 2821 passed
- [x] CI de upstream: #1651 (12b6f072) verde 7/7 -> READY el 15/12. #1657 (ba9d3011) rojo en 3.12: ahora
      fallo el propio `apt-get update` porque packages.microsoft.com respondio 403 ("no longer signed").
      Transitorio del runner; no podemos relanzarlo (solo un maintainer). Windows paso
- [x] Traidos al fork (Diego: "1675 y 1658"): #1675 c6f5cf14 (row_limit con CTE y subqueries; 5 tests
      fallan sin el fix) y #1658 9d4b4c0b (service files como libpq: archivo del usuario, %APPDATA% en
      Windows, y despues $PGSYSCONFDIR/pg_service.conf sin punto; adaptado al parser literal del fork,
      4 de los 6 tests fallan sin el fix). Suite 4129 passed, 0 skipped; mypy y ruff 0.17.6 limpios. E2E:
      un servicio que solo esta en $PGSYSCONFDIR/pg_service.conf conecta al PG 18 de pruebas

2026-12-10
===================
- [x] Puesta al dia con upstream: sin merges desde el 28/11; nuestros PRs sin cambios (#1649 y #1657
      ready, el resto draft). Nuevo #1672/#1673 (\ef con firma), reproducido en el fork contra PG 18.
      CI del fork verde (4b3e43a7 y el CodeQL programado del 08/12)
- [x] #1673 traido al fork (Diego: "dale al 1673"), con su autor: `\ef` elige la sobrecarga por firma
      (regprocedure), el nombre ambiguo muestra el error de PG. Conflicto en function_definition: el
      re-raise de AmbiguousFunction va antes del except de #1392. El test nuevo falla sin el fix;
      suite contra PG 18: 4104 passed, 0 skipped, 1 xfailed; mypy y ruff 0.17.6 limpios. E2E con
      pexpect y editor falso: cada firma abre su sobrecarga, el ambiguo da "more than one function named"
- [x] Build de main bcfe2c96 (codigo 7acac4defca654d0) instalada en las cinco maquinas (Diego: "compila y
      distribui"), verificada por hash. Trajo psycopg 3.3.10 y cli_helpers 2.15.7: suite re-corrida con
      esas versiones, 4104 passed
- [x] #1651 y #1657 puestos al dia con original/main 8b3b281f (merges ef4e59b2 y 3cccd20a, sin
      conflictos, autores limpios). Diego: #1651 a ready cuando el CI de upstream quede verde
- [x] #1667 reproducido en Linux: con LC_ALL=C PYTHONUTF8=0 el log de main pierde la linea del error
      (`--- Logging error --- UnicodeEncodeError`); con el PR queda escrita
- [x] CI de upstream ROJO en #1651 (ef4e59b2, py3.11) y #1657 (3cccd20a, py3.13): "Install pgbouncer" da
      404 en libevent (imagen ubuntu-26.04 20261129, listas de apt viejas; upstream hace `apt install`
      sin `apt-get update`). Mismo caso que el fork en octubre; la rama `upstream/ci-apt-update`
      (9dcaecb3, una linea) mergea limpio con main. En octubre Diego dijo "nada a upstream": preguntar

2026-12-03
===================
- [x] Puesta al dia: #1666 (CONTRIBUTING "Before Opening a Pull Request") MERGEADO el 28/11 como
      8b3b281f, autores limpios (solo Diego). Mergeado en el fork (1480f733, conflicto solo en el
      changelog: entrada nueva en Upcoming/Internal)
- [x] Sin respuestas en nuestros comentarios del 26/11 (#1204, #1392, #1422, #1607, #1636, #1662);
      nuestros PRs sin cambios (#1649 y #1657 ready, el resto draft)
- [x] Traidos al fork (Diego: "trae los tres"), un commit por PR con su autor: #1668 b5dab845
      (comilla simple duplicada en sql-insert/update), #1669 6bb7a586 ("schema"."tabla"), #1667
      559be5dd (casing file y log en UTF-8; en el fork el FileHandler lleva mode=file_mode y el
      encoding). Los 5 tests nuevos fallan sin los fixes. Suite contra PG 18 scram: 4103 passed,
      0 skipped, 1 xfailed (sqlparse, conocido); ruff y mypy limpios. E2E: `\T sql-insert` de
      s1.people con O'Brien vuelve a correr en PG 18; la salida vieja da `relation "s1.people" does
      not exist` y `syntax error at or near "Brien"`
- [x] CI del fork rojo en 0424c92a y 784ee915: el merge 1480f733 corto el subrayado del titulo 4.7.4
      del changelog (el script tomo el final del subrayado como separador del conflicto) y
      `tox -e rest` fallo. Arreglado en ef44bf5b: CI verde 7/7 + CodeQL

2026-11-26
===================
- [x] Triage de upstream: reproducidos #1204 (los tres PRs arreglan; difieren en variadic con nombre
      y OUT sin nombre), #1607 (psycopg 3.3.8 trabado, 3.3.9 reconecta pero el query sigue en el
      server), #1392 (arreglado por #1648), #1505 vs #1636 76d4da97 (anda en los dos caminos), #1422
      (SQL_ASCII: el refresh muere en parse_defaults y Tab no completa; #1629 lo arregla)
- [x] Comentarios publicados en #1392, #1636, #1607 y #1422 (OK de Diego)
- [x] Fork 9027d5f6: con psycopg >= 3.3.9 un segundo Ctrl-C hace que psycopg cierre la conexion
      (#1435) y el query seguia en el server; ahora se reenvia el cancel con la clave de PQgetCancel
      guardada al conectar (thread, 2 s, Ctrl-C ignorado). 2 tests que fallan sin el fix; e2e con
      proxy de 150 ms: 0 pg_sleep vivos con psycopg 3.3.8 y 3.3.9
- [x] Suite con cli_helpers 2.15.5 y psycopg 3.3.9: 4025 passed, 0 skipped; ruff y mypy limpios
- [x] #1651 (draft): rama al dia con original/main dc9ce944 (merge 5531b5ab, conflicto solo en el
      changelog) + el fix del cancel guardado (93f26c33). Suite de upstream 2820 passed, 0 skipped;
      los 7 tests fallan en main; e2e con proxy de 150 ms OK con psycopg 3.3.8 y 3.3.9. Cuerpo
      actualizado (3.3.9 cierra la conexion, #1444 era duplicado de psycopg #1435). CI verde 7/7.
      Sigue en draft
- [x] Fork 1928b56e: arrays en formato Postgres con los [data_formats] por defecto (salian como listas
      de Python, numeric[] como [Decimal('1.5')]); el preprocesador se perdia sin `float` desde 2017.
      Mismo bug que arregla upstream #1664. format_arrays arma filas nuevas (recibia tuplas)
- [x] Comentarios publicados en #1664 y #1662 (reproducidos, antes y despues; OK de Diego)
- [x] Build de `main` d1cbe223 instalada en `t`, `lm1`, `lm2`, `beta` y `d` (codigo b8ba1e3a0135f618
      en las cinco): arrays, #1662 y doble Ctrl-C verificados con el pgcli instalado en `t`
- [x] CI del fork rojo en 09e73e5e (py3.10): test_query_is_cancelled_when_psycopg_closed_the_connection.
      Causa: un cancel que llega antes de que el backend arranque el query se descarta, y el test
      cancelaba microsegundos despues del send_query. Reproducido con un proxy que demora el query y no
      el cancel; los tests ahora esperan el query `active` (fork 6dcee05d, #1651 ae542ff5)
- [x] Fork 5103a99a: #1662 (FROM con comas en mayusculas no completaba columnas), autor Lee Sang Gyu
- [x] #1204: comentario publicado con la comparacion de #1605/#1638/#1659 y la recomendacion de #1605
      (OK de Diego); #1636 76d4da97 revisado y comentado en el triage
- [x] #1656: mergeado en upstream (dc9ce944) y traido al fork (43c318eb, en la 4.7.5)
- [x] Build de `main` 6713270b (dice 4.7.5; wheel en dist/main-6713270b/, codigo 895e2666507896f0,
      psycopg 3.3.9, cli_helpers 2.15.5) instalada en `t`, `lm1`, `lm2`, `beta` y `d`. Doble Ctrl-C
      verificado con el pgcli instalado en `t`

2026-11-24
===================
- [x] Merge de original/main dc9ce944 (01adc31e): #1648 ya lo teniamos desde 4.7.2 (#1392); se
      conservo el log redactado y entro su test. #1656 ya estaba (43c318eb)
- [x] Suite con cli_helpers 2.15.4, psycopg 3.3.9 y sqlparse 0.6.1 contra PG 18 scram descartable:
      4023 passed, 0 skipped. ruff y mypy limpios
- [x] 4.7.5 (Diego: "saquemos nuestro release"): bump f52b6ec8, changelog `4.7.5 (2026-11-24) -
      upstream: 4.7.1`, wheel dist/pgcli-4.7.5-py3-none-any.whl (sha256 a0a82b38...) instalado en `t`
      con --reinstall (codigo 9e89abb484bf6fd8, 37 archivos; keyring SecretService OK)
- [x] 4.7.5 PUBLICADA (Diego: "saca el 475"): CI del fork verde 7/7, tag anotado v4.7.5 sobre f52b6ec8,
      GitHub release con el wheel (asset verificado identico, sha256 a0a82b38...), fila en la tabla

2026-11-10
===================
- [x] 4.7.4 instalada en `d`: mismo wheel que `t` (dist/main-6b64b038, sha256 2693b560) por scp,
      `uv tool install --force --reinstall`; codigo instalado igual en ambas (98fca7ce).
      `pgcli -D st-bentobox-dev-ro -c` OK desde `d`. El nombre `d` ya resuelve por ssh
- [x] ~/.config/pgcli de `t` a `d`: config + dsn.d (232 archivos, 0 diferencias). Los viejos de
      `d` a la papelera (tenian nombres pre-rename: pg2/pg3.masdelivery.com, holocron, airflow2)

2026-11-05
===================

- [x] `copy ... to stdout` rechazado: se cancela en vez de leerse entero (30M filas: 43 s -> 1,6 s). Dentro
      de una transaccion se sigue leyendo entero: el cancel la aborta y su commit pasa a ser rollback
- [x] Vi: salir de una busqueda Ctrl-R/Ctrl-S iniciada en insert vuelve a insert. prompt_toolkit
      (`stop_search`) siempre deja navegacion, donde Backspace solo mueve el cursor. Esc, `/` y `?`
      siguen terminando en navegacion. Tests con teclas reales en test_key_bindings.py

2026-10-30
===================

- [x] 4.7.4 PUBLICADA ("publique nomas"): tag v4.7.4 sobre 02c66376, GitHub release con el wheel
      (asset identico al local). Instalada en t, lm1, lm2, beta; `d` apagada

2026-10-29
===================

- [x] Numeros alineados a la derecha como psql (a4ccce28): colalign por tipo (los de
      column_type_alignment de psql), arrays a la izquierda. Saca align_decimals, que desde 19c2ceea
      rompia -t ("list index out of range") y metia espacios en csv/tsv. 5 tests (fallan sin el fix),
      pytest 4004, behave 62. Instalado en t, lm1, lm2, beta
- [x] 4.7.4 preparada (Diego: "saca un release, 474 capicua"): bump 02c66376 local, wheel
      dist/pgcli-4.7.4-py3-none-any.whl (sha256 b81b66e0...) instalado en t, lm1, lm2, beta (codigo
      93cd03ad29436845). Notas en ../release_notes_v4.7.4.md. Falta "publicalo"

2026-10-28
===================

- [x] Windows CI en el fork (nada a upstream, "primero seamos forkeros"): job windows-latest con el
      PostgreSQL 17 de la imagen, solo unit tests (behave usa pexpect.spawn). Salieron dos bugs reales:
      .pgpass ignorado en Windows (chequeo 0600) y Include del ssh config sin backslashes (shlex).
      5 commits 4cbf3a91..3cafe0dd; Windows 3955 passed, Linux 4000. CI 7/7 verde
- [x] Build 3cafe0dd + config de pgcli (rsync desde t, backups ~/.config/pgcli.bak-20261028-*) en t, d,
      lm1, lm2, beta. .pgpass sin tocar en lm1/lm2/beta
- [x] \copy multilinea (60a6ea9f de la otra sesion) corregido en 518f4ebf: termina donde cierran sus
      parentesis; el fix original rompia el \copy de una linea estilo psql

2026-10-26
===================

### PUESTA AL DIA CON UPSTREAM (Diego: "no pushees nada")
- [x] Upstream mergeo #1613 (\cd/\ls + path completion) y #1650 (docs uv venv) el 24/10. Merge en la
      rama LOCAL `sync/upstream-2026-10-26` (4aec1830, sin pushear): conflictos en sqlcompletion.py (Path
      tipado con only_directories), test_main.py (imports) y changelog; faltaba `import pathlib` en main.py.
      pytest 3980 passed / 1 xfailed, behave 62/62, ruff/mypy ok, `\ls` probado por -c
- [x] Los 7 PRs en conflicto (#1645 #1647 #1651 #1652 #1653 #1654 #1655), todos solo por changelog.rst:
      original/main mergeado en cada rama LOCAL, las dos entradas conservadas. Suite de upstream verde en
      cada una salvo el rojo preexistente test_format_array_output_expanded (lo arregla #1653, que da verde)
- [x] j-bennet apreto "Update branch" en #1649 el 24/10 (f887059d): rama local alineada. #1637 y #1640
      siguen mergeables
- [x] Diego: "dale": main ff a 4aec1830 (el sync) y pusheado; las 7 ramas pusheadas. Los 10 PRs quedan
      MERGEABLE (#1653 CLEAN; el resto UNSTABLE por el rojo de cli-helpers que arregla #1653 + codex-review).
      Build de 4aec1830 instalada en t (sha256 del codigo 318391670bc0f2b9, 37 archivos); DEV por el tunel
      y `\ls` ok. `d` sigue con 19c2ceea

2026-10-21
===================

### DECISIONES DE DIEGO (madrugada) Y LO QUE SALIO DE ELLAS
- [x] L9 (auditoria 2026-10-20), opcion (b): el texto que una conexion SQL_ASCII devuelve como
      bytes se decodifica UTF-8 y, si falla, con `sql_ascii_fallback_encoding` (pgclirc, default
      latin-1). row_factory de psycopg en la conexion (pgexecute.sql_ascii_rows), bytea queda como
      en una base UTF-8, copy() hereda el encoding, codec invalido en la config avisa y usa latin-1.
      9 tests nuevos (fallan sin el fix) + repro vivo en una base SQL_ASCII del PG descartable
      (antes: `0x63616fe9` y `[b'\xe9']`). Commit ad20e73a
- [x] L6: queda como esta, documentado en pgclirc ([dsn ssh tunnels]). Commit 4b3686e2
- [x] behave tambien usa el backend nulo del keyring (environment.py): la corrida de hoy habia
      guardado postgres@127.0.0.1@55433 en el keyring real. Commit b85b1bb0
- [x] Suite completa con los tres: 3962 passed / 1 xfailed, behave 62/62, ruff/mypy/docutils ok.
      Diego: "si push & install": pusheados al fork (main = b85b1bb0) e instalados en t (sha256 del
      codigo 17acb3d694a45ed8); verificado en vivo contra la base SQL_ASCII descartable y contra DEV
- [x] Keyring: borradas las 7 entradas loopback descartables + la de 55433 (quedan 206; se mantienen
      postgres@localhost@5432, postgres@localhost@None y daf@localhost@None)
- [x] ~/.local/state/pgcli en t: a la papelera `log` (huerfano del 27/08), `my.log` y `mylog.txt`
      (restos de tests) y `pgcli.log` (1.1 GB que escribio la suite antes del aislamiento)
- [x] Ramas borradas: review/2026-10-20, review-2026-10-20-prerebase, -prerebase2 y
      fix/sql-ascii-bytes-decode (mergeada). Quedan tmp-1645, pr1546 y rebase/* (viejas, sin mergear)
- [x] Decisiones sin cambio de codigo: el stripper de markdown sigue aplicando a -f; la columna Size
      de -l queda al final; el historial publico se deja (sin force-push)
- [x] `d` volvio a estar online (tarde): instalada la MISMA build que t (main 19c2ceea, sha256 del codigo
      8667deed1e2ea3fe, 37 archivos; wheel por scp a dist/main-19c2ceea/, uv tool install --force
      --reinstall --python 3.12 con [sshtunnel,keyring]). Config igualada: solo diferian .pgpass (copiado
      de t, backup ~/.pgpass.bak-20261021-1704 en d) y un cert de servidor de dsn.d (faltaba en d); config,
      dsn.d, namedqueries.d, .psqlrc* y el completion ya eran identicos (270 archivos por hash). Queda en
      d un dsn.d/*.conf.bak-20260821 extra que pgcli no lee. El .git de d sigue atrasado, a proposito

2026-10-20
===================

### PENDIENTES DE DIEGO (respuesta: "1. pasalo, 2. yo me encargo, 3 y 4 lo vemos en un rato")
- [x] #1637: pusheados 1f03e94e (errores visibles con --no-status), 56b053a3 (merge de original/main)
      y 5b6b7171 (changelog fuera de la 4.7.0). PR en 5b6b7171, cuerpo con el parrafo "Errors stay
      visible". Su build puede caer en el test de cli-helpers hasta que entre #1653
- [x] Rotar las passwords de workforce que se filtraron el 15/10: lo hace Diego
- [ ] `aws login` (que cuenta va como default) y syncthing para ~/.config/pgcli: "lo vemos en un rato"

### AUDITORIA READ-ONLY COMPLETADA (reanudada tras el corte de luz del 19/10)
- [x] Auditoria profunda de TODO el fork cerrada: 4 auditorias paralelas (main/ssh_tunnel,
      pgexecute/completer, dump wrappers, seguridad) + re-verificacion manual de CADA hallazgo
      contra c7d12637; los HIGH se reprodujeron en vivo (sqlparse, libpq real)
- [x] Test status: pytest 3663 passed / 8 skipped / 1 xfailed en 62s, coverage 88%
- [x] Reporte completo (en ingles, fuera del repo): ../pgcli-daf-audit-2026-10-20.md
      (4 HIGH, 10 MEDIUM, 9 LOW + seccion VERIFIED OK + orden sugerido de fixes)
- [x] Fixes pendientes anotados en Upcoming ("AUDITORIA READ-ONLY 2026-10-16/20")

### REVISION PROFUNDA DEL FORK (tarde/noche; Diego: "revisada super bien profunda... todo RO")
- [x] Los 6 grupos de la auditoria (H2/H4, H3, H1, dump wrappers, \c/reconnect, restrict) corregidos
      en main (9916c536..d5ccfcc5 + 3f7d9a56 por el CI con scram), instalados en t
- [x] Revision propia de TODO pgcli/ (11.4k lineas): 2 HIGH (auto-expand rompia -c/-f; \c a un host
      con tunel caido cerraba pgcli, regresion de 12d92428), 6 MEDIUM, 9 LOW + L1/L2/L3/L4/L7 de la
      auditoria. Cada fix con su test (falla sin el fix), un commit por fix
- [x] Un agente adversarial (14 hallazgos) + 4 lentes EN SERIE (tunel/args 10, enmascarado 11,
      tests/entorno 3, historia/docs): todo corregido. El panel paralelo de 4 agentes murio por
      el limite de sesion (767k tokens, cero resultados): de a uno, incluso con ultracode
- [x] Hallazgos graves de las lentes: tras revivir un tunel, un connect fallido dejaba el puerto
      muerto para siempre; el `error:` del log repetia la sentencia con la password (LINE 1: ...)
      a nivel INFO; la suite escribia passwords de prueba en el KEYRING REAL (keyring = True por
      defecto) y en ~/.local/state/pgcli -> conftest aisla XDG_STATE_HOME y usa el backend nulo
- [x] Nuevo pgcli/redact.py (redact_dsn/redact_sql/redact_text/redact_process_title) con las
      palabras clave secretas leidas de libpq (password, sslpassword, oauth_client_secret)
- [x] Deps del venv al dia (psycopg 3.3.6, paramiko 5.1.0, click 8.5.0, pygments 2.21.0, wcwidth
      0.9.3, mypy 2.4.0, ruff 0.17.1); pip-audit limpio; Actions del CI a sus ultimas versiones
      (checkout v7.0.1, setup-uv v10.3.0, setup-python v7.0.0) + un job con postgres:18
- [x] Historia reconstruida dos veces (cherry-pick) para que cada commit lleve sus hunks y pase sus
      tests; arbol final identico. Backups: review-2026-10-20-prerebase y -prerebase2 (borrar)
- [x] Suite final: 3952 passed / 1 xfailed / 0 skipped, behave 62, ruff/mypy/docutils limpios
- [x] Diego ("arreglalo todo, pushea, instala en t"): main ff a e7086511, pusheado al fork,
      instalado en t (sha256 del codigo 3d8340621a5435f3, 37 archivos, sigue diciendo 4.7.3)
- [x] Smoke en DEV con la instalacion nueva: \c de un servidor DEV a otro por sus propios tuneles,
      pgcli_dump/pgcli_dumpall/pgcli_isready --dsn, --list-dsn sin passwords, -c sin auto-expand
- [x] CI del fork en e7086511: todo verde salvo el job nuevo (3.14, PG 18): la imagen del runner
      trae pg_dump 16 ("aborting because of server version mismatch" contra postgres:18) y
      pg_wrapper ignora -h. Fix d1812a4e: instalar postgresql-client-<matrix> desde PGDG (la
      imagen borra el repo) y poner /usr/lib/postgresql/<N>/bin primero en el PATH. CI verde 6/6
- [x] `-l` muestra el tamaño de cada db (columna Size como `\l+`: pg_size_pretty(pg_database_size()),
      `No Access` sin CONNECT); test contra servidor vivo + escenario behave. Commit 0193b5a8
      pusheado al fork e instalado en t (2026-10-21, madrugada; sha256 del codigo 6babda378266349d).
      CI verde 6/6. `d` sin respuesta por ssh, sigue con el release 4.7.3
- [x] Keyring: borradas 30 entradas de tests (16 hosts ficticios + 14 loopback descartables);
      quedan 10 loopback ambiguas (postgres@localhost@5432, daf@127.0.0.1@5439, vigil@localhost...)
- [ ] Informe: ../pgcli-daf-deep-review-2026-10-20.md. Decisiones tomadas por mi: el stripper de
      markdown sigue aplicando a -f (lista de keywords completa, riesgo bajo); CTE Scan excluido
      del tiempo exclusivo como pev lo quiso; CI con PG 16 + un job PG 18. Quedan: L6 y L9 de la
      auditoria; `d` sigue en 4.7.3; proxima release mensual 2026-11-17

2026-10-19
===================

### `d` PUESTA AL DIA (pedido de Diego: "si" a .pgpass y .git en d)
- [x] Descubierto: syncthing NO sincroniza ~/.config/pgcli (ni el .pgpass) entre t y d, solo el arbol
      de scripts y otras carpetas. El dsn.d de d estaba semanas atras: 26 aliases sin el
      sslmode=verify-ca + bundle de RDS del 09/10 (caian a texto plano por la trampa del root.crt),
      7 aliases que no tenia y los 3 muertos todavia ahi
- [x] dsn.d de d: backup completo en d, copia desde t (nuevos y actualizados + carpeta de archivo),
      los 3 muertos retirados (identicos a los archivados, a la papelera). Los .conf quedan con hash
      identico en las dos maquinas
- [x] .pgpass de d: ya estaba copiado de t despues del archivado del 15/10 (0 hosts muertos, workforce
      con el host nuevo). Solo 3 lineas de rnd-dify con una password vieja: desde d pedia password,
      desde t conectaba. Reemplazadas por las de t (con backup en d), ahora conecta
- [x] .git del fork en d: HEAD estaba en 9d6d1140 (19/08). Verificado antes: los 157 archivos de
      fork/main identicos en el working tree, HEAD ancestro de fork/main. `reset --mixed fork/main`
      (no toca archivos) y user.name = Diego. La rama local fix/function-fields-variadic-column
      (2bea3311, 22/06) no esta en ningun remoto pero su contenido ya esta en main; queda en d

### RELEASE 4.7.3 (pedido de Diego: "instala la version en t y prepara el release de nuestro fork")
- [x] `__version__` 4.7.3 y seccion del changelog cerrada como `4.7.3 (2026-10-19) - upstream: 4.7.1`
      (c7d12637, pusheado, SIN tag). Upstream sigue en 4.7.1 (GitHub y PyPI)
- [x] Control de release contra PG descartable: pytest 3663 passed, behave 15 features / 62
      escenarios sin fallos (pgbouncer salteado local, lo corre el CI), ruff, mypy, docutils
- [x] Wheel 4.7.3 instalado en `t` (codigo 8a59ca959643ffce): -c + -f, exit 1 / 3, DSN de dev
      por el tunel y pgcli_dump autenticando por el tunel
- [x] PUBLICADA (Diego: "publique nomas"): tag anotado v4.7.3 sobre c7d12637, GitHub release
      "pgcli.daf 4.7.3" (Latest) con el wheel; el asset descargado da el mismo sha256 que el local
- [x] 4.7.3 instalada en `d` el mismo dia (wheel por scp, sha256 7c665eec igual al de t; codigo
      8a59ca959643ffce, el mismo que en t). DSN de dev por el tunel OK. Por ssh el keyring de `d`
      esta bloqueado ("Failed to unlock the collection!"): sin sesion de escritorio que lo abra,
      pgcli avisa y usa el .pgpass. No es de la 4.7.3

### RELEVAMIENTO DE UPSTREAM (pedido de Diego: "lo de siempre, ponete al dia")
- [x] original/main sin commits nuevos desde 3c3776cf (15/10). Nuestros 8 PRs abiertos sin
      comentarios ni reviews de terceros desde el 16/10; #1645, #1647, #1649 CLEAN, el resto
      UNSTABLE por codex-review o por el test de cli-helpers 2.15.2 (#1653 lo arregla)
- [x] psycopg#1444: dvarrazzo contesto el 18/10 "I'll look into this slop, but, FYI, yes, there
      is: Connection.info.transaction_status". Tiene razon: la frase "no public way to tell it
      apart" del issue era falsa (info.transaction_status da ACTIVE). Ese mismo dia un tercero
      (devpryan7792) abrio psycopg#1448 con exactamente el arreglo propuesto (cerrar la conexion
      si otra interrupcion cae en la limpieza, sync y async, con tests). Sin comentarios aun
- [x] Respondido en psycopg#1444 reconociendo el error, y la frase falsa tachada en el cuerpo del issue
- [x] pgcli usa el publico `conn.info.transaction_status` en la recuperacion del Ctrl-C: fork
      12dffa1e, #1651 769b3d34. Mismo valor, sin cambio de comportamiento
- [x] Terceros: #1605 (crash completando funciones con args variadicos sin nombre) se movio el
      18/10; el fork YA lo cubre (`self.arg_names or []`). j-bennet comento #1613 y #1650 el 16/10

2026-10-16
===================

### TANDA "dale a 4, 5 6, cerra 7 y segui con 8"
- [x] 4) Rama `upstream/ef-failed-transaction` borrada del fork y local (era 423b8969)
- [x] 7) #1628 (SQL_ASCII) CERRADO con comentario: #1629 primero, la oferta del fixture sigue
- [x] 5) #1651: Ctrl-C ignorado durante el cancel de ultimo recurso (max 2s), asi la query no
      queda huerfana en el servidor. Fork 99e45343, PR 709267d8 + cuerpo actualizado. Punta a
      punta con 150ms: 2, 3, 4 y 6 Ctrl-C rapidos dejan todo limpio (antes 4 dejaba el sleep)
- [x] 6) Exit codes de -c/-f como psql (medido con psql 18): el de la ultima accion; -c que
      falla = 1; con STOP (ON_ERROR_STOP) la primera falla corta todo y un -f que falla = 3;
      con RESUME corre todo. Rama upstream/exit-status-like-psql (9dde7db0), 11 tests + 2
      escenarios behave que afirmaban "exits successfully" con una query invalida (los
      escribimos nosotros en #1542). PR SIN ABRIR: el texto espera el OK de Diego
- [x] 6 en el fork (75744246): `-c` junto con `-f` corria SOLO el -c, el archivo se ignoraba
      callado (el fork se quedo con su run_cli viejo al tomar #1542). Arreglado + exit codes
- [x] CI del fork rojo por cli-helpers 2.15.2 (salio hoy 16:15 UTC, su #117): alinea la salida
      vertical por ancho de pantalla y `test_format_array_output_expanded` tenia la
      desalineacion vieja escrita. 572a4f8f: expectativa corregida + piso cli_helpers >= 2.15.2.
      OJO: upstream tiene el MISMO test, se le va a poner rojo a todos los PRs al re-correr
- [x] 8a) El tunel lee tambien /etc/ssh/ssh_config (+ ssh_config.d), despues del del usuario,
      el primer valor gana. Include relativos desde /etc/ssh, "Host *" de separador. 38 hosts
      reales identicos a antes y a `ssh -G`. Fixture autouse para que ningun test dependa del
      config de sistema de la maquina (2ffb2a91)
- [x] 8b) %r/%p en ProxyCommand con el usuario/puerto efectivos (URL primero), y %% literal.
      En ProxyJump NO: OpenSSH 9.6 rechaza el config entero ("Invalid ProxyJump") (9466290d)
- [x] 8c) Los wrappers de dump usan pgpass.lookup_password (libpq): PGPASSFILE, escapes, sin
      globs parciales. Medido antes sobre el .pgpass real: 451 entradas y 110 aliases, cero
      diferencias (ae285aac)
- [x] Build de main 5ef8267c instalada en `t` (sha256 del codigo e61a6b86a90227fa, cli-helpers 2.15.2).
      Verificado: -c + -f corren los dos, exit 1 / 3, doble Ctrl-C limpio, DSN de workforce dev por
      el tunel, y pgcli_dump autentica por el tunel con el lector nuevo del .pgpass
- [x] PR #1653 a upstream: expectativa del test + piso cli_helpers >= 2.15.2 (rama upstream/cli-helpers-2.15.2)
- [x] PR #1652 a upstream: exit codes de -c/-f como psql (rama upstream/exit-status-like-psql).
      Su build puede caer en test_format_array_output_expanded hasta que entre #1653

2026-10-15
===================

### RELEVAMIENTO DE UPSTREAM (pedido de Diego: "volve a mirar el proyecto padre")
- [x] j-bennet mergeo hoy #1632 (jackwalkerlabs): escape `\service` en el prompt con el nombre
      del service (cierra el issue #1624). original/main = 3c3776cf, un commit adelante nuestro.
      Nada mas se movio desde el 14/10: #1649 sin review, #1648 (el de \ef/\ev) sin review
- [x] Merge simulado contra nuestro main: conflicto solo en changelog.rst y en el final de
      connect(), su `self.service_name = None` contra nuestro aviso SSL. Resolucion: las dos,
      `self.service_name = None` justo despues de `self.pgexecute = pgexecute`. Su linea en
      connect_service() cae bien despues de nuestro connect(**params) del #1474
- [x] MERGEAR original/main (3c3776cf): hecho mas abajo, "4, 6, 5 y 8"
- [x] Borrador de recordatorio a mantenedores NO enviado (Diego: "nada"); queda en
      ../borrador_recordatorio_prs_upstream.md

### PRs EN CONFLICTO POR EL #1632 (pedido de Diego: "mira los prs, hay varios con conflicts")
- [x] #1649, #1647 y #1645 quedaron DIRTY por el merge del #1632. Conflicto unico en los tres:
      changelog.rst, su "Features:" (\service) contra nuestro "Bug fixes:" en Upcoming.
      Resolucion: las dos secciones, Features primero (orden de las versiones publicadas)
- [x] Merge de original/main en cada rama (7627513f, da42f8f0, 8cf8677e), pusheados al fork.
      Antes de pushear: mismos archivos en el diff contra original/main, check_pr_authors
      limpio, pytest completo contra PG descartable sin skips (2796 / 2816 / 2800), ruff,
      ruff format y docutils ok, behave command_option 8/8 en #1649. Los tres MERGEABLE/CLEAN
- [x] #1640 y #1637 UNSTABLE solo por codex-review (ruido de todo el repo), builds verdes.
      #1628 CLEAN. Ningun comentario de mantenedores sin responder; el aviso CodeQL del #1645
      (except vacio) era del commit c7ce80e7 y ya estaba resuelto

### 4, 6, 5 y 8 (pedido de Diego: "dale a 4 y 6. 5 solo en t")
- [x] Merge de original/main (3c3776cf, #1632) en main: 3234239e. Conflictos en changelog.rst y
      en el final de connect(), resueltos como estaba previsto. mypy rechazaba el
      `self.service_name = None` de upstream seguido de un str (upstream no corre mypy):
      anotado `Optional[str]`. Suite 3631 passed, ruff/format/mypy/docutils ok
- [x] #1637: --no-status tambien escondia los errores de SQL (el mismo hueco que -t, ver #1649).
      Fix de una linea: `show_status=self.show_status or not success`. 2 tests contra PG real,
      uno falla sin el fix. Merge de original/main, y la entrada del changelog habia quedado en
      la 4.7.0 ya publicada: movida a Upcoming. Suite 2804 passed, autores limpios
- [ ] #1637: pushear 1f03e94e, 56b053a3, 5b6b7171 (LOCALES) y sumar al cuerpo del PR el parrafo
      sobre errores, cuando Diego apruebe los mensajes
- [x] Build de main 3234239e instalada en `t` (sha256 del codigo b9204718476aa6ce, sigue diciendo
      4.7.2). Verificado: keyring, --no-status y -t con un error, DSN de dev por el tunel.
      `d` sigue con la build de 0e80c560 (apagada)
- [ ] Borrar la rama upstream/ef-failed-transaction (423b8969, nunca tuvo PR; el fix esta en
      main como a902fab5 y el #1648 de upstream lo cubre). El borrado lo hace Diego

### BUG: doble Ctrl-C deja la conexion trabada (pedido de Diego: "investiga este error")
- [x] Sintoma (visto en prod por un tunel): `^C^C` sobre un SELECT largo, y despues todo
      falla con "sending query failed: another command is already in progress"
- [x] Causa: psycopg 3.3 (`Connection.wait`) atrapa el primer Ctrl-C, manda el cancel y lee la
      respuesta (hasta 5s cada cosa); un segundo Ctrl-C durante esa limpieza la corta, el cancel
      puede no salir y la respuesta queda sin leer. pgcli imprimia "cancelled query" sin mirar
      la conexion. Upstream tiene el mismo handler
- [x] Reproducido con pexpect + proxy TCP de 150ms por sentido: dos Ctrl-C a 0.15s o 0.4s dejan
      la conexion trabada y el pg_sleep corriendo; sin latencia no pasa
- [x] Fix c93a8209: `PGExecute.recover_from_interrupt()` (cancel de nuevo + lectura acotada con
      psycopg.pq, 5s) y `abandon_connection()` (cancel con tope de 2s y cierre) para un Ctrl-C
      mas durante la recuperacion; la sentencia siguiente reconecta por el camino de siempre.
      4 tests que fallan sin el fix. Con 1, 2 y 3 Ctrl-C queda limpio; con 4 seguidos la
      conexion anda pero el ultimo se saltea el cancel (se avisa que la query puede seguir)
- [x] Build de main 51ccf4c8 instalada en `t` (sha256 del codigo 6e0de6c5535bcd9c); doble
      Ctrl-C con 150ms de latencia verificado contra el binario instalado
- [x] PR a upstream #1651 (rama upstream/ctrl-c-recovery, 66099085, sobre original/main
      3c3776cf). Reproductor punta a punta sobre el codigo de upstream: trabada sin el fix, OK
      con el fix. 4 tests que fallan en main, suite 2798 passed
- [x] Issue psycopg/psycopg#1444: reproductor solo con psycopg 3.3.6 + propuesta minima
      (cerrar la conexion con pgconn.finish() si otra interrupcion cae en la limpieza, como
      ya hacen con el timeout en #1371). Ojo: en #1435 dvarrazzo dijo que cancelar durante una
      cancelacion es "undefined realm" pero que consideraria un PR no invasivo; ofrecimos PR

2026-10-14
===================

### FIX: `-t` y `--no-status` ocultaban los errores de SQL (pedido de Diego: "arreglalo y prepara el pr")
- [x] Causa: el error de un statement fallido viaja en `status`, el mismo campo del pie
      "SELECT 3", y format_output() lo descarta con -t (y con --no-status). Medido con
      `-c "select nope"`: con -t nada (exit 1), con --no-status solo "Time:". Upstream 4.7.x con
      -t: nada y EXIT 0. psql -t: error por stderr, exit 1
- [x] FORK 5df02030: con -t el error va a stderr (stdout queda solo con filas, como psql -t);
      format_output() recibe `failed` y nunca descarta el status de un statement fallido, asi
      --no-status lo sigue mostrando. 3 dbtests (2 fallan sin el fix; el tercero cuida que una
      query sana no escriba en stderr), 1 unitario, 1 escenario behave con stdout/stderr
      separados. Suite 3626 passed, behave 51 escenarios ok
- [x] RAMA UPSTREAM `upstream/tuples-only-errors` (98ef37ad, desde original/main baf0f01d):
      solo la parte de -t (upstream no tiene --no-status). 2 dbtests + escenario behave nuevo
      en command_option.feature (upstream no tenia NINGUN escenario de -t). Suite de la rama
      2791 passed; behave completo 34 ok; sin el fix fallan el test y el escenario. Autores
      limpios. NO toca el exit 0 de -c ante errores (es otro tema, ver Upcoming)
- [x] PR #1649 ABIERTO el 2026-10-14 con el texto que aprobo Diego, SIN la linea "Generated with
      Claude Code" (pedido explicito). Rama y autores limpios
- [x] CI del #1649 VERDE: build 3.10 a 3.14, CodeQL y Analyze ok, sin comentarios inline.
      codex-review rojo, el ruido de siempre
- [ ] Esperar review del #1649
- [x] PUSH hecho con gh en DiegoDAF: main del fork y la rama `upstream/tuples-only-errors`
- [ ] Nuestro PR abierto #1637 (--no-timings/--no-status) tiene el MISMO agujero con
      --no-status: sumarle el `failed` de format_output cuando Diego diga
- [ ] Instalar en `t` y `d` la build con este fix cuando Diego quiera

### UPSTREAM 2026-10-14: el PR #1648 (ac1982, abierto hoy) arregla el #1392
- [x] Mismo bug que arreglamos el 07/10 (\ef/\ev en transaccion abortada) y que no mandamos:
      ellos atrapan DatabaseError en run_cli(), nosotros convertimos el error en RuntimeError
      dentro de pgexecute. Compatibles. Nuestra rama `upstream/ef-failed-transaction` queda
      redundante. Cuando lo mergeen, traerlo (sin conflicto esperado mas alla del changelog)

### DEPLOY EN `d` (pedido de Diego: "d ya esta prendida, deployale esta misma version")
- [x] `d` tenia la build del 22/09 (sha256 a4de3d09...). Mismo wheel que `t` copiado por scp al
      mismo path (md5 a3c66156... identico; el de `d` quedo como .bak-20261014-1012; syncthing
      NO sincroniza dist/). `uv tool install --force --reinstall --python 3.12` con
      `[sshtunnel,keyring]`. Verificado: sha256 del codigo c54eb8e8d7539b41 = `t`, paramiko 5.0,
      sqlparse 0.6.0, psycopg 3.3.6. Conecta a dev por el tunel via lm2 con SSL verificado
- [x] Por SSH el keyring de `d` esta bloqueado ("Failed to unlock the collection!"): pgcli avisa
      y sigue con .pgpass. Es la sesion SSH sin escritorio, no la build
- [ ] Sigue pendiente alinear el .git de `d` (ver Upcoming); no se toco

2026-10-13
===================

### RELEVAMIENTO DE UPSTREAM (pedido de Diego: "ponete al dia con el proyecto padre")
- [x] original/main: UN commit nuevo, baf0f01d (#1625 de pacocartones, mergeado el 12/10): saca
      el xfail viejo del INSERT con schema y documenta el que sigue. Ya lo teniamos IDENTICO
      desde 4.6.2. Mergeado en main (8fc73d14) sin cambio de contenido; entrada en Upcoming
- [x] j-bennet volvio a aparecer el 12/10: mergeo #1625 y le pidio a dcavalcante resolver
      conflictos en #1613 (meta-comandos de filesystem + completado de paths); el autor ya los
      resolvio. #1632 (service name en el prompt) tambien se actualizo. Ninguno mergeado
- [x] Merge simulado de los dos contra nuestro main: conflictos CHICOS. #1632: su
      `self.service_name = None` choca con el aviso SSL al final de connect() (quedan los dos).
      #1613: nosotros pasamos `Path` a clase NamedTuple y ellos le agregan `only_directories`
      con default False + PATH_COMMANDS/DIRECTORY_COMMANDS (se combina en una sola clase);
      imports de tests/test_main.py (quedan los dos). changelog, lo de siempre
- [ ] Cuando mergeen #1613 o #1632, traerlos con esas resoluciones
- [x] BUILD INSTALADA EN `t` (pedido de Diego: "instala en t"), desde 0e80c560: suite 3622
      passed contra PG 18 descartable, ruff y mypy limpios. `--force --reinstall --python 3.12`
      con `[sshtunnel,keyring]`; sha256 del codigo instalado = repo (c54eb8e8d7539b41); keyring
      SecretService; psycopg subio a 3.3.6. Probado contra dev: aviso de prefer sin cifrar,
      DSN verify-ca sin aviso, error claro del tunel con host mal escrito. La linea `SSL:` del
      banner no se ve en `t` porque el config tiene less_chatty = True (verificada con config vacio)
- [x] Nuestros 5 PRs (#1628, #1637, #1640, #1645, #1647) sin review, todos mergeables. Sin
      pings: Diego pidio "nada a upstream" el 07/10
- [x] Pusheados a fork los 8 commits locales (los 3 arreglos del 09/10 + todo + merge), con gh
      de nuevo en DiegoDAF

2026-10-09
===================

### LOS 4 CANDIDATOS (pedido de Diego: "ok dale a los 4")
- [x] 1) `pgcli service=x` respeta todo el service (upstream #1474), cf16232b. Medido: con
      sslmode=require contra PG sin SSL, antes conectaba sin cifrar y ahora falla como libpq.
      Se pasan las claves del archivo que pgcli ya parseo (no `service=` a libpq: busca los
      archivos en otro orden y podria no encontrar un service que hoy anda). 2 tests
- [x] 2) Error claro cuando el bastion no puede abrir el canal, cf05d666: "SSH tunnel: <bastion>
      could not open a connection to <host>:<port>: Name or service not known" + pista. El
      motivo solo viaja en el log de paramiko: el transporte del tunel loguea ahora a un canal
      propio bajo pgcli con un filtro que lo guarda. La linea cruda de paramiko va al log, no
      a la terminal. Probado con un host mal escrito via el bastion de dev. Tests con mutacion
- [x] 3) Banner con `SSL: on/off (sslmode=...)` y aviso cuando prefer termino sin cifrar contra
      un host remoto (incluye tunel), 35f4a277. Sin protocolo/cifrado: psycopg no expone
      PQsslAttribute y pg_stat_ssl detras de un pooler es otro tramo. Probado contra dev:
      prefer sin CA avisa, verify-ca con el bundle no. 6 tests (2 contra servidor vivo)
- [x] Suite 3622 passed, 8 skipped, 1 xfailed; behave 50 escenarios ok (sin dump_commands,
      que pega al PG local real); ruff, format, mypy y docutils limpios
- [x] 4) DSN locales (fuera del repo): los 22 de RDS que iban con sslmode=disable o sin sslmode
      pasaron a verify-ca con el bundle, con backup .bak-20261009-* de cada uno. Los 6 de
      dev/qa probados: TLSv1.3. Los 16 archivos de prod (17 alias) NO se probaron (regla: no
      conectar a prod); los prueba Diego con `bash ../check_dsn_ssl.sh`, que imprime el cp
      para volver atras si alguno falla
- [ ] Diego: correr `bash ~/scripts/pgcli/check_dsn_ssl.sh` y avisar si falla alguno
- [x] PUSH hecho el 2026-10-13 con gh de nuevo en DiegoDAF
- [x] Build local nueva instalada en `t` el 2026-10-13

2026-10-08
===================

### "(1 line(s) of text before the statement removed)" en un script con -c (reporte de Diego)
- [x] NO se reproducia ni local ni por DSN dev con el texto actual del script. El log DEBUG de
      pgcli (pgcli-Wed.log, 07/10 11:19) mostro que el `-c` de esa corrida empezaba con una
      LINEA EN BLANCO antes del `select`; el script se edito el 08/10 10:57 y ya no la tiene.
      El stripper de markdown contaba las lineas en blanco como prosa
- [x] FIX 0902ea1e: solo cuentan las lineas con contenido; si antes del statement hay solo
      blancos, el texto pasa intacto y sin mensaje. 2 tests nuevos (fallan sin el fix) y el
      test de prosa existente ahora espera 1 linea, no 2. En Upcoming del changelog, SIN
      release
- [x] BUILD LOCAL INSTALADA EN `t` (pedido de Diego: "pasalo a t"): suite 3602 passed, 8
      skipped, 1 xfailed contra PG 18 descartable; ruff, format y mypy limpios. Instalada con
      `--force --reinstall --python 3.12` y `[sshtunnel,keyring]`. Sigue diciendo 4.7.2 (sin
      bump) pero NO es el wheel del release: sha256 del codigo instalado b044e0d785373b05
      (el del release era 765f7ae5...). keyring SecretService activo; `-c` con salto de linea
      inicial contra DEV ya no muestra el mensaje. El wheel del release quedo en dist/ como
      `pgcli-4.7.2-py3-none-any.whl.release-v4.7.2-bak-20261008-1109` (y en el GitHub release)

2026-10-07
===================

### RELEVAMIENTO DE UPSTREAM (pedido de Diego: "controla el proyecto principal por novedades")
- [x] original/main SIGUE en 101e523e (4.7.1, 20/09): 17 dias sin commits. Cero actividad de
      mantenedores desde la linea de dbaty del 01/10 en #1625. 21 PRs abiertos, los mismos del
      02/10. Nuestros 5 (#1628, #1637, #1640, #1645, #1647) sin review humano, mergeables, CI
      verde salvo el codex-review de siempre en #1637/#1640
- [x] Issues: 29 abiertos, ninguno nuevo desde el 21/09. Triage de los que podiamos arreglar:
      #1392 ARREGLADO HOY (abajo). #1204 (NoneType en fields()) YA guardado en el fork, es lo
      mismo que proponen #1605 y #1638 arriba. #1512 (# en password de pg_service) y #1505
      (COPY cuelga la sesion) ya resueltos en 4.6.2. #1422 (bytes por socket unix) cubierto por
      los guards de SQL_ASCII. #1607 no reproducible segun devadathanmb. #1606/#1608 son
      keybindings de vi-mode, territorio de prompt_toolkit (ya hay issue alla, el 2075)
- [ ] #1521/#1478 (titulo de \d con comodines y \d+): arreglado en pgspecial PR 159 y
      TAGGEADO como 2.3.0 el 14/09 en GitHub, pero NO ESTA EN PYPI (uv: "no version of
      pgspecial==2.3.0"). Cuando lo publiquen: subir el piso a `pgspecial>=2.3.0` y correr la
      suite entera (el titulo nuevo puede mover expectativas de \d). Nuestro venv tiene 2.2.1

### FIX #1392: \ef y \ev dentro de una transaccion abortada tiraban abajo pgcli
- [x] REPRODUCIDO contra PG 18 descartable: `begin; select 1/0;` y despues \ef f (o \ev v)
      -> psycopg.errors.InFailedSqlTransaction sin atrapar. Root cause: es InternalError, no
      ProgrammingError, y run_cli() solo atrapa RuntimeError alrededor del editor
- [x] FIX en pgexecute.py (function_definition y view_definition): `except psycopg.Error`
      -> RuntimeError con el mensaje del servidor. El REPL lo imprime en rojo y la transaccion
      queda abierta para ROLLBACK, como psql. 2 tests @dbtest que fallan sin el fix
- [x] Suite completa contra el descartable: 3600 passed, 8 skipped, 1 xfailed. ruff, format y
      mypy limpios. Changelog en Upcoming (y plegados dos "Bug fixes:" seguidos que habia)
- [x] Rama `upstream/ef-failed-transaction` sobre original/main, pusheada al fork, autores
      limpios. Diego: "nada a upstream", sin PR por ahora
- [ ] Si algun dia se manda, revisar el comentario inline de CodeQL (regla del 21/09): los dos
      `except psycopg.Error` nuevos llevan comentario explicando por que

### RELEASE 4.7.2 (pedido de Diego: "nada a upstream, saca la 4.7.2 en release e instalala aca")
- [x] Upcoming plegado en la seccion 4.7.2 del changelog, fechada 2026-10-07 (27 items: 8
      fixes, 6 features, 13 internos; habia dos "Internal:" y quedaron en uno). Commit 55fbfc36
- [x] Wheel nuevo (el del 22/09 fue a la papelera), instalado en `t` con
      `--force --reinstall --python 3.12` y `[sshtunnel,keyring]`. Verificado: --version 4.7.2,
      sha256 del codigo instalado = repo (765f7ae5...), keyring SecretService activo, paramiko
      5.0, sqlparse 0.6.0, `-c` contra DEV por tunel SSH responde
- [x] Tag anotado v4.7.2 + `git push fork main --tags` (se fue tambien el v4.7.1 de upstream,
      como ya estaba el v4.7.0; inofensivo) + GitHub release "pgcli.daf 4.7.2" con el wheel
- [x] El snippet de chequeo de keyring del CLAUDE.md estaba roto (`from pgcli import logging`);
      corregido alli. Tabla de releases y proxima revision (2026-11-17) actualizadas
- [ ] Instalar 4.7.2 en `d` cuando vuelva a responder (y alinear su .git, ver arriba)

### CI DEL FORK ROJO POR apt (no por el codigo)
- [x] El run del push a2b603ab..d42bf016 cayo en "Install pgbouncer": el runner trae listas de
      apt del dia de la imagen (ubuntu24/20260927.320) y el mirror ya no tenia ese libevent
      (404). Fail-fast cancelo los otros 4 jobs. Relanzado: fallo igual, es la imagen
- [x] FIX d1179ce6: `sudo apt-get update` antes del `apt install pgbouncer`. CI verde con ese
      commit. Misma linea en la rama `upstream/ci-apt-update` (upstream tiene el mismo paso
      sin update), pusheada al fork, autores limpios. Diego: "nada a upstream", sin PR

### GITHUB: push rechazado con "Internal Server Error" (16:00-16:30 UTC)
- [x] 4 intentos seguidos rechazados para un commit nuevo, con cualquier nombre de rama; refs a
      objetos que ya tenia el repo pasaban. githubstatus decia "All Systems Operational". Al
      quinto intento entro sin cambiar nada. Si vuelve a pasar: esperar y reintentar, no
      recrear el commit

2026-10-02
===================

### RELEVAMIENTO DE UPSTREAM (pedido de Diego: "ponete al dia con el proyecto padre")
- [x] Fetch de `fork` y `original` desde `d`, PRs e issues por la API. Resultado y pendientes
      en la seccion "RELEVAMIENTO DE UPSTREAM 2026-10-02" de Upcoming

2026-09-22
===================

### MODULOS FLOJOS: LOS SEIS AL 100% (pedido de Diego, segunda tanda)
# Se priorizo por VALOR, no por porcentaje: primero lo nuestro y lo que se ve en cada linea
# que el usuario mira, no el numero global.
- [x] `pgbuffer.py` 63->100%. NO tenia archivo de test propio, y es lo que decide si Enter
      ejecuta la query. Incluye el guard de regresion del XOR (#1646): `select 17 # 5;` tiene
      que verse como completo
- [x] `pgtoolbar.py` 66->100%. Cubiertos los tres estados del ciclo de F5, F6, autocommit OFF,
      el hint de F9 y los estados de transaccion
- [x] `key_bindings.py` 61->100%. F2, F3, F4 y F6 no tenian ningun test (F5 y F9 si). Tambien
      los dos bindings de `enter` que comparten tecla y se diferencian solo por el filtro
- [x] `packages/prompt_utils.py` 48->100%. Lo importante: `-y/--yes` saltea la confirmacion
      destructiva TAMBIEN sin tty, porque `force` se chequea ANTES del test de tty. Los dos
      tests que habia estaban envueltos en `if not stdin.isatty()`, asi que en terminal no
      probaban nada, y el primero ni llegaba al chequeo que su nombre menciona
- [x] `completion_refresher.py` 64->100%. Los 9 refreshers nunca se habian ejecutado en un test
- [x] `pgstyle.py` 48->100%. NO tenia archivo de test. Los tests definen su propio estilo de
      pygments en vez de afirmar sobre "native", cuyos colores cambian entre versiones
- [x] TOTAL del repo: 81 -> 87%. 3594 passed (eran 3321 al empezar el dia): +273 tests
# DOS SUPUESTOS MIOS QUE LA MEDICION CORRIGIO, y por eso conviene medir antes de afirmar:
#   1) El connstring de `-d` NO ignora `-h`/`-p`: lo que el connstring dice gana, lo que omite
#      lo completan los flags. El codigo estaba bien; el test mio estaba mal.
#   2) `get_app()` fuera de una aplicacion NO lanza: devuelve un DummyApplication con
#      selection_state None. El comentario que escribi decia lo contrario

### TESTS DE LOS WRAPPERS DE BACKUP + BUG DE URI EN -d (pedido de Diego: "subir la calidad")
# Punto de partida medido con coverage, no a ojo: dumpall.py 51% y SIN archivo de test propio,
# dump.py 68%. Lo no cubierto era justo parse_connection_args y build_tunneled_args, o sea el
# corazon del wrapper. Los tests viejos importaban esas funciones SOLO de pgcli.dump; la copia
# de dumpall no se probaba nunca.
- [x] BUG REAL encontrado y arreglado: una URI en `-d` (postgresql://user@host:port/db) no se
      parseaba ni se reescribia. Doble falla silenciosa: (a) el tunel se armaba a "localhost" en
      vez de al host real, y (b) pg_dump recibia la URI intacta mas `-h 127.0.0.1`, y la URI GANA,
      asi que se conectaba derecho al host real ignorando el tunel.
      MEDIDO con pg_dump 18 real, no deducido:
        viejo: pg_dump -d postgresql://daf@db.inexistente.invalid:5432/postgres -h 127.0.0.1 -p 55432
               -> "could not translate host name db.inexistente.invalid"  (bypass del tunel)
        nuevo: las 4 formas (URI, URI con query, keyword/value, flags) conectan por el tunel
- [x] SEGUNDA MITAD del mismo bug: parse_user_and_database solo entendia `-d mydb` pelado. Con una
      URI el "database" terminaba siendo la URI entera y el user quedaba en "postgres", asi que el
      lookup de .pgpass buscaba lo que no era. Eso es lo que decide si un dump tunelizado autentica
- [x] Tambien: `hostaddr=` en keyword/value ahora se reescribe (es lo que libpq realmente disca,
      dejarlo en la IP real tambien saltea el tunel); puerto no numerico en -p/--port/PGPORT ya no
      es un traceback sino un mensaje; PGPORT vacio cae al 5432 en vez de tumbar el dump
- [x] URIs que NO se pueden reescribir con honestidad (multi-host, host=/hostaddr= en el query)
      ahora se reportan en vez de reescribirse a medias
- [x] DRY: las 167 lineas duplicadas byte a byte entre dump.py y dumpall.py se fueron a
      `pgcli/dump_args.py`. Un fix en una sola copia era exactamente el modo de falla que tuvimos
- [x] COVERAGE: dump_args.py 100%, dump.py 68->98%, dumpall.py 51->97%, total 81->85%.
      139 tests nuevos en `tests/test_dump_args.py`, todos parametrizados sobre los DOS wrappers
      para que no vuelvan a divergir. Suite: 3460 passed, 8 skipped, 1 xfailed. ruff/mypy limpios
- [x] Un test viejo (test_dump.py::test_postgresql_uri_in_dbname) AFIRMABA el bug con el comentario
      "host extraction from URI is not done". Actualizado al comportamiento correcto
- [x] Los dos pendientes que salieron de aca subieron a Upcoming (permisos de .pgpass,
      instalar la build con el fix). Diego: "lo vemos mas tarde", 2026-09-22
- [ ] NO CORRIDO localmente: los escenarios behave de dump_commands.feature apuntan a
      `-h localhost` puerto 5432, que es tu Postgres real. Los valida el CI contra el suyo

### 4.7.2 COMPILADA E INSTALADA EN LAS DOS MAQUINAS (pedido de Diego)
# NO es un release: no se toco `__version__` (ya estaba en 4.7.2 desde el 21/09), no hay tag
# nuevo ni GitHub release. Es una build local para usar el codigo del dia a dia.
- [x] Suite completa contra PG descartable (initdb trust, puerto 55432, `unix_socket_directories=''`):
      3321 passed, 8 skipped, 1 xfailed. Sin la base eran 170 skipped, o sea que los `@dbtest`
      corrieron de verdad. ruff, ruff format y mypy limpios
- [x] Wheel `dist/pgcli-4.7.2-py3-none-any.whl` (md5 c44daa0a318a2b7cc83e86b158c610cb), copiado
      a `d` en la MISMA ruta del repo (antes el receipt de `d` apuntaba a `/tmp`, que no dice nada)
- [x] `uv tool install --force --reinstall --python 3.12 "<wheel>[sshtunnel,keyring]"` en `t` y en `d`.
      Verificado en ambas: paramiko 5.0.0, sqlparse 0.6.0, keyring SecretService activo,
      los 4 ejecutables responden

### LECCION: `md5sum ~/.local/bin/pgcli` NO sirve para comparar versiones
# Diego lo uso para comparar `t` con `d` y dieron distinto, pero ese archivo es el console script
# que genera uv. La UNICA diferencia era el shebang: `.../bin/python3` en `t` y `.../bin/python`
# en `d`, dos symlinks al MISMO interprete, escritos por versiones distintas de uv.
# El md5 cambia aunque el codigo sea identico, y peor: NO cambia cuando el codigo si difiere.
- [x] LO QUE SI HABIA: las dos decian `Version: 4.6.2` y el CODIGO era distinto (6 archivos:
      ssh_tunnel, explain_output_formatter, key_bindings, pgexecute, pgtoolbar, pyev). A `d` se le
      instalo la build del 16/09 y a `t` la del 17/09, que ya traia el fix de `Include` en
      ~/.ssh/config (11f60e02) y los cinco commits de EXPLAIN/F5. Mismo numero, codigo distinto:
      es exactamente la trampa de bumpear `__version__` tarde
- [ ] FORMA CORRECTA de comparar dos maquinas (dejar a mano, da un solo hash del codigo instalado):
      ssh <host> '~/.local/share/uv/tools/pgcli/bin/python3 -c "
      import hashlib,pathlib,glob
      p=pathlib.Path(glob.glob(\"/home/daf/.local/share/uv/tools/pgcli/lib/python3*/site-packages/pgcli\")[0])
      h=hashlib.sha256()
      for f in sorted(p.rglob(\"*.py\")): h.update(f.read_bytes())
      print(h.hexdigest())"'
      # 2026-09-22, las dos maquinas: a4de3d09e19eafa071c4d06c6f14d64e367c1233f4e7db1275113c06f3c3e6fe

2026-09-17
===================

### LIMPIEZA DEL todo.md (autorizada por Diego)
- [x] Bajadas a su fecha las 6 secciones de trabajo ya cerrado de agosto y septiembre, que
      seguian ocupando Upcoming. Su contenido esta mas abajo, tal cual estaba
- [x] ARCHIVADAS 5 secciones cuyo contenido ya era FALSO o estaba duplicado:
      - "UPSTREAM - estado real AUDITADO 2026-07-14": listaba #1542/#1543/#1544/#1545 como OPEN.
        Los cuatro se mergearon entre el 3 y el 9 de septiembre
      - "TIMEOUTS de conexion": el trabajo esta HECHO (--timeout salio en 4.5.8 y upstream lo
        mergeo como #1622). Los 28 "pendientes" eran el ranking de candidatos a PR de agosto,
        que hoy duplica y contradice al PLAN DE PRs A UPSTREAM
      - "Issues upstream - triage": decia que #1518/#1484 estaba "PENDIENTE (decision Diego)"
        cuando es el PR #1628, abierto desde el 1 de septiembre; y que $XDG_STATE_HOME era
        "NO AHORA" cuando esta en el fork desde la v4.5.7
      - "Discussion #1603 (features sobre upstream)": duplicaba la seccion nueva, y describia
        un cross-link que se reemplazo al reescribir el post el 2026-09-16
      - "BUG 2026-08-10 (`--` en named queries)": estaba entero en [x], sin pendientes
- [x] Upcoming queda solo con lo vivo. Nada se borro: todo el texto esta mas abajo

### 2026-08-31: fix \watch en -f/-c (bug encontrado por j-bennet en #1543)
- [x] j-bennet volvio (mergeo #1619, #1620 y #1622; dbaty revisa, ella mergea) y probando #1543
      encontro que `pgcli -f archivo` con `\watch` al final repetia el ARCHIVO ENTERO
      (el regex de get_watch_command captura todo el texto previo, es DOTALL)
- [x] Fix en NUESTRO fork (cede0f6): -f y -c pasan por _execute_statements() que splitea con
      sqlparse.split() y ejecuta de a un statement, como psql. \watch queda scoped a su statement;
      \watch pelado usa query_history. BONUS: -f/-c ahora salen con exit 1 si fallo un statement
      con on_error=STOP (como psql con ON_ERROR_STOP); RESUME mantiene exit 0.
      9 tests (5 fallan sin el fix). Wheel 4.6.1 recompilado e instalado con el fix.
- [x] Fix portado al PR #1543 (c724219, sin el cambio de exit codes para mantener el PR minimo)
      + merge de main + respuesta a j-bennet
- [x] #1621: aceptada la sugerencia de j-bennet (simplificar el override de -l). VERIFICADO contra
      psql real: `psql -l dbinexistente` falla con "database does not exist", o sea psql CONSERVA
      el nombre posicional; su version es mas fiel que la nuestra. Aplicado manteniendo el
      try/except (conninfo malformado -> error limpio de conexion, no traceback). bfea2cb
- [x] #1542/#1544/#1545 re-mergeados (conflicto solo en changelog por el Upcoming del #1620)

### 2026-09-01: PR #1628 (SQL_ASCII bytes) + merge del #1621
- [x] #1621 MERGEADO por j-bennet (9da9c8d). Van 8 PRs nuestros mergeados
- [x] Revisado el prototipo local `pr-sql-ascii-clean` (2 pasadas): fix de los issues #1518/#1484
      (psycopg devuelve bytes con encoding SQL_ASCII; crash de prompt, timezone b'...', muerte del
      refresh de completions en parse_defaults). Guards en socket dir, timezone y function metadata,
      mismo decode("utf-8","replace") del #1612. 6 tests (3 fallan sin fix), suite 2758 verde,
      adversarial ok. Primera pasada: fallaba ruff format y habia 2 commits; el prototipo lo
      squasheo y formateo (b9c9c56)
- [x] PR #1628 abierto con la nota de alcance deliberado (function_definition/search_path/schemata/
      databases sin guard, no involucrados en los crashes reportados). Respuestas pegadas en
      #1518 y #1484 con el link. #1603 actualizado (1621 merged + 1628 en la lista de bugs)
- [ ] Los guards ya estan en nuestro main (61f8102+63be76c); evaluar guardar tambien los 4 paths
      restantes en NUESTRO fork (alla no hace falta PR chico)

### 2026-09-01: metacomandos por linea en -f/-c (repregunta de j-bennet en #1543)
- [x] j-bennet pregunto como maneja sqlparse.split los metacomandos. Diego anticipo el agujero:
      interactivo submitea apenas el buffer arranca con \ (pgbuffer.py:53), pero en archivo
      `\echo hola` + select en la linea siguiente viajaban como UN chunk y el metacomando se
      TRAGABA el SQL (igual en el codigo viejo: pgexecute.run usa el mismo sqlparse.split adentro)
- [x] Fix (fork ae445f0+a7a1397, rama #1543 6f3bb1d): regla de psql, un backslash command abarca
      solo su linea; el resto del chunk vuelve al splitter. 3 tests (los 3 fallan sin el fix,
      tras endurecer el assert: el \echo tragon repite el texto del select en su salida, asi
      que assertar solo por texto no probaba nada). Wheel 4.6.1 recompilado e instalado

### 2026-09-10: #1542 MERGEADO (van 12) + rumbo del #1628 decidido
- [x] #1542 (-c/--command) MERGEADO por j-bennet: "Sounds good, let's merge." El nudge del dia
      anterior lo destrabo en menos de 3 horas. Van 12 PRs nuestros mergeados
- [x] #1628: j-bennet eligio la OPCION 3 del nudge: "get #1629 in first to fix the issue for the
      plain ASCII users (because we assume this is most users), then follow-up to fix less common
      problems". Le contestamos aceptando (issuecomment-5618880770) y ofreciendo a dbaty: (a) el
      fixture y tests de SQL_ASCII (que corren en el container UTF-8 del CI sin tocar el workflow,
      via `create database ... encoding 'SQL_ASCII' template template0`, al lado del create_db()
      que ya existe en tests/db_utils.py) y (b) una pasada de review cuando salga de draft
- [ ] ESPERAR que mergee el #1629 (sigue en DRAFT, sin tocar desde el 04/09) y recien ahi rehacer
      el #1628 como follow-up: fallback al decode defensivo cuando el server tire
      CharacterNotInRepertoire, o sea el override de encoding queda como camino primario
- [x] main sincronizado con upstream hasta 924e7d4 (46fa7df + merge -s ours de360a9). De los 4
      commits, 3 son nuestros que volvieron (#1542/#1544/#1545); el unico contenido real que
      faltaba era el #1630 (urls del pyproject), aplicado apuntando a NUESTRO fork.
      OJO con eso: meter el header [project.urls] en el medio del bloque [project] se traga
      requires-python y dependencies dentro de esa tabla. Va DESPUES de la ultima clave.
      Verificado parseando el TOML y leyendo la METADATA del wheel construido

### 2026-09-09: destrabar los 2 PRs abiertos
- [x] #1542: j-bennet pidio resolver conflictos el 04/09, los resolvi ese mismo dia pero
      NUNCA le conteste (misma trampa de julio: pushear el fix no es contestar la review).
      Comentario mandado (issuecomment-5605732251) avisando que quedo CLEAN 7/7, y de paso
      documentando los 2 cambios que salieron del merge con el -f ya mergeado: el -c usa
      _execute_statements (el \watch queda scoped) y -c junto con -f corren LOS DOS como psql
- [x] #1628: nudge pidiendo decision (issuecomment-5605735480). NO lo cerramos: el #1629 de
      dbaty sigue en DRAFT sin tocar desde el 04/09 y su propio autor lo llama "not fully
      tested"; cerrar el nuestro dejaria cero mergeable con los issues #1518/#1484 abiertos.
      El nudge ofrece 3 salidas (cerramos el nuestro / hacemos la version combinada / #1629
      primero y el fallback despues) para que elijan sin que parezca defensa de territorio
- [ ] ESPERAR respuesta. Si eligen la opcion 2, el trabajo es: override_client_encoding como
      mecanismo primario + decode defensivo como fallback ante CharacterNotInRepertoire

### 2026-09-08: PRs de terceros que nos afectan (barrido del repo padre)
# Upstream quieto desde el 04/09 (8e4aef4). Nuestros 2 abiertos sin novedad:
# #1542 CLEAN esperando review; #1628 esperando que decidan entre el nuestro y el #1629
# de dbaty (que sigue en DRAFT desde el 04/09, sin respuesta a nuestra comparacion medida).
- [x] HECHO 2026-09-09 (a617ff2): workaround propio, NO esperamos el merge del #1631.
      parse_service_info() pasa de ConfigObj a ConfigParser(interpolation=None,
      delimiters=("=",), comment_prefixes=("#",), inline_comment_prefixes=None).
      MAPEADO contra libpq real (10 casos, sonda = dbname que el server devuelve textual):
      coincidimos 10/10. Antes divergiamos en 5: abc#def -> 'abc', #abc -> '', a,b -> lista,
      'quoted'/"quoted" -> sin comillas.
      EXTRA que el #1631 no tiene: warning cuando un valor contiene " #", porque
      pg_service.conf NO soporta comentarios inline (a diferencia de postgresql.conf, ver
      guc-file.l:95) y el error de libpq ('invalid integer value "5432 # prod"') no los
      menciona. 14 tests, 7 fallan sin el fix. Idea de parche a PG anotada en
      ~/scripts/postgres/todo.md
- [ ] PR ENCOLADO (no mandar todavia): el WARNING de comentarios inline en service files.
      Es lo unico nuestro que el #1631 no cubre, y es el workaround real de la limitacion de
      libpq. DEPENDE del #1631: sin parseo literal el valor ya viene mutilado y el warning
      nunca se dispara, por eso NO se puede armar la rama sobre el main de upstream de hoy
      (sigue con ConfigObj). Cuando el #1631 mergee: rama desde original/main y portar de
      nuestro a617ff2 solo la funcion _warn_on_inline_comments() + sus 2 tests
      (test_pg_service_file_warns_on_apparent_inline_comment y el _no_warning_without_inline_hash).
      NO portar el cambio de parseo, ese ya lo hace el #1631.
- [x] Aportado al #1631 (2026-09-09, issuecomment-5605504837): tabla de los 10 casos medidos
      contra libpq real, la explicacion de para que sirve el itertools.repeat (dbaty lo
      cuestionaba: mantiene la numeracion de linea, sin el la linea 6 se reporta como 3),
      la CORRECCION de que el KeyError que dbaty temia NO existe (la guarda `if service not in`
      esta y ConfigParser.__contains__ devuelve False; probado con su codigo exacto, y sus
      comentarios son 4h POSTERIORES al unico commit asi que no es que se agrego despues),
      y el aviso de que la excepcion cambia de configobj.ParseError a configparser.ParsingError
      (nadie la captura, solo cambia el traceback). Ofrecidos los tests parametrizados
- [~] #1631 (jackwalkerlabs) "Preserve literal passwords in PostgreSQL service files":
      ES UN BUG REAL NUESTRO, verificado. parse_service_info() usa ConfigObj, que trata el
      `#` como comentario inline: un `password=abc#def` en .pg_service.conf se lee como 'abc'.
      Reproducido en nuestro fork. Su fix cambia a ConfigParser(interpolation=None,
      delimiters=("=",), comment_prefixes=("#",)). CHERRY-PICK cuando mergee.
      Impacto practico para Diego HOY: bajo, no tiene ~/.pg_service.conf. Pero tiene 5
      entradas en .pgpass con `#` en el password, asi que si algun dia migra a service file
      lo muerde en silencio. dbaty ya lo comento (2 veces el 07/09)
- [ ] #1633 (MelvinCERBA) "Avoid rewriting passwords loaded from keyring":
      APLICA A NUESTRO FORK: tenemos identico `if passwd and auth.keyring:
      auth.keyring_set_password(key, passwd)` (main.py:1219). Reescribimos la pass en el
      keyring en CADA conexion exitosa, incluso cuando la acabamos de leer de ahi.
      En macOS eso resetea el "Allow Once" del Keychain; en Linux es solo escritura inutil.
      Prioridad baja para nosotros, pero cherry-pick candidate
- [ ] #1632 (jackwalkerlabs) "Show PostgreSQL service names in the prompt": feature nueva
      (token `\service` en el prompt). No la tenemos. Solo util si usamos service files
- [~] #1630 (Add Changelog project URL) y #1625 (remove stale xfail): irrelevantes para nosotros

### UPSTREAM (dbcli/pgcli) - estado real AUDITADO 2026-07-14
# Auditado con workflow (19 features): TODOS estan en nuestra fork; 18/19 NO
# estan en upstream (solo pgcli_isready se pisa con el --ping de upstream).
# Cruzado con estado de PRs. Regla: 1 PR chico y aislado por feature.

## EN VUELO - PR abierto, solo esperar review de j-bennet (NO es trabajo nuevo)
- [ ] -c/--command            -> PR #1542 OPEN (CLEAN, review respondido 2026-07-21)
- [ ] -f/--file               -> PR #1543 OPEN (style arreglado; 1 flake del test del editor en 3.10, pedirle re-run a j-bennet)
- [ ] -y/--yes                -> PR #1544 OPEN (CLEAN, refactor de review aplicado)
- [ ] -t/--tuples-only        -> PR #1545 OPEN (CLEAN, al dia con upstream 2026-07-21)

## MERGED
- [x] trailing SQL comments   -> #1559 (en upstream 4.5.0)
- [x] .pgpass + SSH tunnel    -> PR #1546 MERGED 2026-07-24 (d69ecbe en upstream main)! Nuestro fork ya lo tenia; nada que cherry-pickear
- [x] \ne editar named query  -> PR #1609 MERGED 2026-08-03 (5d5e082)! Fork ya tiene version propia mas rica (namedqueries.d/get_source); nada que cherry-pickear

## !! ACCION: #1543 esta trabado por una PREGUNTA SIN RESPONDER de j-bennet (25/07)
- [ ] j-bennet pregunto: "There seems to be a persistent failure in the integration scenario:
      `Scenario: edit sql in file with external editor`. Does that pass for you locally?"
      NUNCA se respondio (Diego mando la respuesta anterior, sobre destructive commands, pero no esta).
      Por eso el PR no se movio. Tenemos LA respuesta: pasa local, es el flake de pexpect timeout=2,
      y ya lo arreglamos en nuestro fork (commit 1c4c4c8, timeouts -> 10s, verificado verde).
      Ofrecer ese parche como PR chico aparte

## PRs NUEVOS en upstream (revisado 2026-08-18) - utilidad para nosotros
- [ ] #1614 (VXNCXNX, ABIERTO): detectar UPDATE incondicional con sqlparse en vez de split por espacios.
      ARREGLA UN BUG REAL NUESTRO (verificado): `update t set a = 'x where y', b = 2` NO dispara el
      warning porque el `where` suelto adentro del string literal enga~na al split ingenuo. Es un
      agujero de seguridad para laburo en prod con destructive_warning. CHERRY-PICK cuando mergee
      (o implementarlo nosotros si tarda)
- [ ] #1615 + issue #1618: soporte sqlparse 0.6.x. Tenemos pin `sqlparse >=0.3.0,<0.6` (0.5.5 instalado).
      No urge, pero hay que seguirlo para cuando salga 0.6
- [~] #1617 (ChrisJr404, ABIERTO): fix de deteccion de alias_dsn para --list-dsn y -D (root cause de
      #1489: usan load_config pelado en vez de get_config). REDUNDANTE PARA NOSOTROS: probado en home
      fresco, nuestro refactor de DsnAliases ya no tiene el sintoma (--list-dsn sale limpio con exit 0,
      --dsn inexistente da el mensaje correcto). Revisar por si trae algun matiz al mergear
- [x] #1616 (ChrisJr404) MERGEADO 2026-08-18: honrar PSQL_EDITOR. ERA NUESTRA FEATURE (la tenemos desde
      v4.5.3 pero nunca la mandamos). Nada que pickear: misma semantica neta (ellos devuelven
      EDITOR/VISUAL explicito, nosotros None y deja que click caiga solo). Leccion: lo que no
      mandamos, lo manda otro
# NOTA: #1616 lo mergeo dbaty, NO j-bennet (j-bennet sin actividad desde el 3/8). Hay revisor nuevo
# moviendo cosas (49 minutos de abierto a mergeado). Buen momento para destrabar nuestros PRs

## EN OBSERVACION: PR #1613 (dcavalcante, ABIERTO 2026-08-12) - cherry-pick cuando mergee
- [ ] "Add filesystem meta-commands and path completion" (+150/-7): agrega \cd y \ls, y extiende
      el path completion (hoy SOLO existe para \i) a \e, \i, \log-file, \ls, \o.
      UTIL para nosotros: completar rutas en \o y \e es lo que mas usamos. \cd/\ls es de yapa.
      NO pickear todavia: esta sin mergear, es de un contribuidor nuevo, el CI de builds ni corrio
      (codex-review fail; primer PR necesita aprobacion de workflow) y cambia la firma del
      namedtuple Path (Path(only_directories=False)), asi que puede moverse en el review

## CHERRY-PICKS desde upstream: HECHOS 2026-08-03 (f0b0733 + d195baa, pusheados)
- [x] #1611: sugerir columnas tras una columna llamada "type" (fixes #1412)
- [x] #1612: decodificar identifiers bytes en completion metadata (fixes #1405)

## BUG DE UPSTREAM que arreglamos nosotros (PR-worthy, aislado en commit 5d60b80)
- [ ] explain mode (F5) rompe special commands: `if explain_mode / elif pgspecial` en pgexecute.run() -> los meta-comandos nunca se detectan con F5 ON. Fix nuestro en 4.5.7. original/main tiene el bug identico (commit 372da81, 2022). EXCELENTE candidato a PR upstream (self-contained, con tests). Ademas arregla \G en explain mode y el guard de restrict-mode

### TIMEOUTS de conexion (consulta Diego 2026-08-19, medido)
# pgcli NO setea ningun connect_timeout para la conexion a Postgres: usa el default de libpq, que es
# 0 = esperar indefinidamente (en la practica hasta que el SO abandone el TCP, ~2 min en Linux).
# Medido contra 192.0.2.1 (traga los SYN): sin connect_timeout seguia colgado a los 30s; con
# connect_timeout=5 corta exacto a los 5s. PGCONNECT_TIMEOUT tambien funciona (passthrough libpq).
# Lo unico que SI tiene timeout propio es el handshake del tunel SSH: 10s hardcodeado en
# ssh_tunnel.py (_base_connect_kwargs).
- [x] HECHO 2026-08-19 (commit 8f460ef): opcion --timeout + config connect_timeout (default 30).
      Precedencia: --timeout > connect_timeout del connstring > $PGCONNECT_TIMEOUT > config.
      El valor resuelto viaja como PARAMETRO aparte (no se mergea al dsn), asi el connstring del
      usuario llega intacto; PGExecute lo preserva junto al dsn igual que hostaddr.
      8 tests + medicion e2e por cada nivel. Candidato a PR upstream (no tienen nada de esto)
- [x] HECHO 2026-08-19: los 104 DSN de Diego en dsn.d/ ahora llevan connect_timeout=15
      (backup en ~/.config/pgcli/dsn.d.bak-<ts>). 3 de ellos estaban SIN comillas y necesitaron
      un segundo pase; los 104 parsean OK
# HALLAZGO de test isolation: tests que dejan correr connect() con PGExecute mockeado ESCRIBEN en el
# keyring REAL del sistema (auth.keyring_set_password tras "conectar" con exito). Encontradas y
# borradas 2 entradas basura: 'bar@baz.com@' y 'b_user@b_host@5435' (esta ultima con la password de
# test 'very_secure'). Ademas test_pg_service_file setea PGPASSWORD y solo lo borra si PASA: si falla,
# la variable se filtra y hace fallar tests posteriores en cascada. Vale aislar esto en algun momento

## RELEASE v4.5.8 (2026-08-19) - PUBLICADO
# tag v4.5.8 + GitHub release con wheel, pusheado a fork/main, instalado en nb.
# 37 commits y 16 items de changelog desde v4.5.7. Destacados: --timeout/connect_timeout,
# namedqueries versionadas, sqlparse 0.6.x (4 CVEs), UPDATE incondicional con sqlparse,
# fix de explain mode, fix de -l, fix de -o, error amigable de \cmd, log_truncate_on_rotation.
# 8 PRs abiertos en upstream: #1542 #1543 #1544 #1545 #1619 #1620 #1621 #1622

## ESTADO CI DE NUESTROS PRs (18/08) - leer antes de asustarse por rojos
# 1) `codex-review` FALLA EN TODOS los PRs del repo, incluso en los YA MERGEADOS (#1616). Es su bot,
#    no es nuestro. Ignorar ese check.
# 2) `gh pr checks` muestra los jobs CANCELLED (por fail-fast) como "fail". Siempre mirar las
#    conclusiones reales por job: gh run view <id> --json jobs
# 3) #1619 y #1621: TODOS los builds en verde
# 4) #1620: el unico fallo real fue build 3.14 -> el flake del editor externo (iocommands.feature:3).
#    En el MISMO commit, 3.10 dio 22 scenarios passed / 0 failed. Justamente lo que arregla #1619.
#    Comentado en el PR; si #1619 entra primero, rebasar #1620 encima

## PLAN DE PRs A UPSTREAM (armado 2026-08-18, de SIMPLE a COMPLEJO)
# Regla de siempre: 1 PR = 1 cosa, con tests y changelog, rama limpia desde original/main.
# Anotar cada uno en la discussion #1603 a medida que se mandan.
#
# TIER 1 - bugs de UPSTREAM, chicos y aislados (mayor chance de merge rapido)
- [x] 1. behave de-flake -> PR #1619 MANDADO 2026-08-18 (rama upstream/deflake-editor-timeouts).
        Solo tests + changelog, 2 archivos. Linkeado a la pregunta de j-bennet en #1543
- [x] 2. explain mode rompe special commands -> PR #1620 MANDADO 2026-08-18
        (rama upstream/explain-mode-special-commands). 4 tests (3 fallan sin el fix), suite 2734
- [x] 3. -l/--ping descartan el connection string -> PR #1621 MANDADO 2026-08-18
        (rama upstream/list-keeps-connection-string). Salio MAS SIMPLE que en nuestro fork: upstream
        ya importa make_conninfo, asi que el fallback de dbname se resuelve ahi mismo sin tocar
        connect_uri. 5 tests (4 fallan sin el fix), suite 2735
- [ ] 4. error amigable para \comandos desconocidos (hoy se mandan al server y vuelve
        'syntax error at or near "\"'). ~15 lineas + tests
- [x] EXTRA. --timeout + connect_timeout config -> PR #1622 MANDADO 2026-08-19
        (rama upstream/connect-timeout). Item 23 de la #1603. 7 tests, suite 2737
#
# TIER 2 - features chicas y autocontenidas
- [ ] 5. --no-timings / --no-status
- [ ] 6. SET ROLE <role> autocomplete
- [ ] 7. --on-error [STOP|RESUME] (util sobre todo con -f, pero se sostiene solo)
- [ ] 8. SET <param> autocomplete desde pg_settings vivo (core de pgcli, buena aceptacion esperable)
#
# TIER 3 - features medianas
- [ ] 9. streaming NOTICE output (VACUUM/ANALYZE VERBOSE linea por linea)
- [ ] 10. -o/--output
- [ ] 11. \restrict / \unrestrict (mitigacion CVE-2025-8714)
- [ ] 12. paste_mode + F6
- [ ] 13. stream_results
#
# TIER 4 - grandes, hay que partirlos
- [ ] 14. namedqueries.d/ + \nr
- [ ] 15. EXPLAIN summary
- [ ] 16. Query-tool bundle: partir en 3 (\autocommit / \hist / F9 run-selection)
- [ ] 17. namedqueries versionadas por server (DEPENDE del 14)
- [ ] 18. pgcli_dump / pgcli_dumpall (el mas grande: necesita SSHTunnelManager reusable)
#
# BLOQUEADOS (esperar que mergeen otros PRs nuestros primero)
- [~] fix de -o con --tuples-only / -c / -f: upstream no tiene -t ni -c/-f todavia (#1542/#1543/#1545)
- [~] log_truncate_on_rotation: depende de que entre log rotation (que ya rebotaron una vez)
- [~] multilinea + defusal de `--` en named queries: depende del 14
#
# NO UPSTREAMEABLES (decidido con evidencia)
- [~] fixes de override de DSN (--dsn / URI / key=value): entrelazados con nuestro ruteo dsn=, que
      upstream no tiene. Ver auditoria 2026-07-21
- [~] dsn.d/: ademas ahora #1617 esta arreglando #1489 por otro camino; evaluar cuando mergee
- [~] ssh_tunnel_save_password / paramiko nativo: ver seccion DESCARTADOS

## GENUINAMENTE PENDIENTE (nuestro, confirmado NO en upstream, SIN PR)
# Buenos candidatos (self-contained, aditivos, no entrelazados con sshtunnel):
- [ ] dsn.d/ (DSN aliases drop-in) - ademas resuelve issue abierto #1489. BUEN candidato
- [ ] namedqueries.d/ (named queries drop-in) + \nr (reload)
- [ ] SET <param> autocomplete desde pg_settings vivo - core de pgcli, alta aceptacion probable
- [ ] SET ROLE <role> autocomplete
- [ ] streaming NOTICE output (VACUUM/ANALYZE VERBOSE linea por linea)
- [ ] stream_results (output por statement estilo pgAdmin) - v4.5.1
- [ ] -o/--output (redirigir resultados a archivo)
- [ ] --no-timings / --no-status
- [ ] \restrict / \unrestrict (mitigacion CVE-2025-8714) - chequear si upstream sumo algo
- [ ] sanitizacion de passwords/paths en logs
- [ ] log_rotation_mode + log_destination (#1547 y #1541 cerrados; revisit si lo queremos)
# Pesados / baja prioridad:
- [ ] pgcli_dump / pgcli_dumpall (wrappers SSH tunnel) - PR GRANDE (necesita SSHTunnelManager reusable, upstream lo tiene inline)
- [ ] ssh_tunnel_save_password (keyring, v4.5.2) - depende de hooks paramiko; adaptar a sshtunnel es nicho

## DESCARTADOS para upstream (no mandar)
- [~] pgcli_isready: upstream YA tiene `--ping` (reemplaza pg_isready). Redundante
- [~] paramiko nativo (IdentityFile/User/Port/ProxyCommand de ~/.ssh/config): upstream lo obtiene GRATIS de la lib sshtunnel (_read_ssh_config, verificado 2026-07-14). Solo era necesario en la fork por reemplazar sshtunnel->paramiko. Nada que mandar (a lo sumo un toggle allow_agent, menor)

# Nota: el archivo `TODO` (mayusculas) en el repo es de UPSTREAM (dbcli/pgcli lo trae), no es nuestro tracking. El nuestro es este todo.md

### Issues upstream - triage (que podemos hacer)
- [ ] #1518 / #1484 (crash de arranque con client encoding SQL_ASCII: `TypeError: replace() argument 2 must be str, not bytes`)
      # REPRODUCIDO e2e 2026-08-31 (ver seccion de fecha). Root cause: con SQL_ASCII el TextLoader de
      # psycopg (3.2.3 Y 3.3.4) devuelve los text como bytes; pgcli los mete en self.host
      # (get_socket_directory, SOLO cuando se conecta por socket sin -h), en el mensaje de timezone
      # (show time zone) y en search_path. La 4.3.0 cae en los DOS paths (prompt + completion thread).
      # NUESTRA FORK: el path de completion YA esta guardado (escape_name decodifica bytes, PR #1612),
      # pero SIGUE cayendo en el prompt por get_socket_directory() (pgexecute.py:759, sin defensa) y
      # get_timezone() (pgexecute.py ~992) hace str(bytes) -> mensaje verde con b'...' (no crashea, feo).
      # PENDIENTE (decision Diego): fix de decodificacion defensiva en esas dos funciones + tests.
      # El PR upstream queda en cola segun el PLAN DE PRs (WAIT hasta 3-4 abiertos)
- [ ] #1590 (completion_refresh KeyError) - YA lo arreglamos via cherry-pick #1591 (v4.4.8). El PR #1591 (de shgol) esta abierto pero CONFLICTING. Postear comentario confirmando el fix + empujar rebase (texto listo en la conversacion)
- [ ] #1497 (log/history a $XDG_STATE_HOME en vez de $XDG_CONFIG_HOME) - NO AHORA. Requiere: nueva funcion state_location() en config.py + cambiar resolucion de "default" de log_file/history_file (main.py:700-701 y 1169-1170) + fallback de log_destination (main.py:708-715) + MIGRACION (mover archivos viejos al arrancar, camino recomendado (a)) + tests + changelog + bump
- [ ] #1489 (alias dsn no detectado) - NO se reproduce en 4.5.1. Era 4.1.0 en Windows. El fix vive en NUESTRO refactor de DsnAliases (dsn.d/), no upstreameado: item #5 de la discussion #1603. Comentar pidiendo retest y/o linkear al #5
- [ ] #1398 [easy] (respetar PSQL_EDITOR env var) - quick win ajeno, por si sumamos PRs

### Discussion #1603 (features sobre upstream)
- [x] 2026-08-19: CROSS-LINK hecho en las dos direcciones. En la #1603: item 4 marcado como MERGED
      (#1546), item 7 -> #1542 + #1543, item 9 -> #1544, item 10 -> #1545, y una seccion de status al
      final que ademas lista los 3 PRs de bugs de upstream (#1619/#1620/#1621) aclarando que NO son
      items del catalogo. En cada PR: footer diciendo que item es. Ojo: `gh pr edit` NO sirve
      (rompe por el deprecation de Projects classic); usar `gh api -X PATCH repos/.../pulls/N`
- [x] Numeracion arreglada: habia DOS items 18 (stream_results y EXPLAIN summary). stream_results
      paso a ser el 22 para que los numeros sean unicos (la discussion dice "pick a number")
- [ ] Eventual: sumar ssh_tunnel_save_password como feature a ofrecer en la lista

### BUG anotado 2026-08-10: `--` en named queries de una linea comenta el RESTO de la query
# Sintoma: al aplanar una query multilinea a `name = "sql"` (formato namedqueries.d),
# un comentario `-- ...` embebido deja de comentar "su linea" y comenta todo lo que
# sigue. Y no es solo al convertir: pgexecute.run() hace sqlparse.format(strip_comments)
# sobre el statement ya aplanado, asi que cualquier named query de una linea con `--`
# adentro pierde el resto al EJECUTARSE.
# Opciones de fix (evaluar al implementar):
#   a) al aplanar/guardar: convertir `-- x` a `/* x */` (seguro, preserva el comentario)
#   b) soportar valores MULTILINEA en namedqueries.d (ConfigObj banca triple-quote):
#      la query conserva sus saltos de linea y el `--` vuelve a comentar solo su linea.
#      Bonus: adios al infierno de una-linea para queries largas
#   c) strip de comentarios en el momento de la conversion (lo que hice a mano hoy)
# PROPUESTA: (b) como fix de fondo + (a) como salvaguarda en \ns/\ne al guardar
- [x] HECHO 2026-08-10: multilinea soportado punta a punta (ConfigObj triple-quote, doc en pgclirc) + save() de \ns/\ne convierte `-- x` a `/* x */` token-aware (sqlparse; literales intactos). 5 tests

2026-09-16
===================

### AUDITORIA 2026-09-16: seguridad, obsoletos y updates pendientes (pedido "quemate los tokens")
- [x] METODO: el workflow de 8 finders en paralelo murio entero por limite de sesion (reset 13:00);
      se rehizo solo y secuencial ("de a uno", pedido de Diego). Un unico agente revisor adversarial
      al final sobre los commits del dia
- [x] CI DEL FORK ROJA en cada push desde el 09-10 (tres escenarios behave): los de "query invalida"
      esperaban exit 0 pero el fork sale con 1 desde cede0f6 (medido: psql -c sale 1; -f sale 0 sin
      ON_ERROR_STOP y 3 con), y `-t -c '\\dt'` pasaba DOS backslashes (antes el error salia 0 y el
      escenario no probaba nada). Arreglado en da977fa + rename `test_diego_column` -> `test_column`
- [x] FUGA DE IDENTIDAD en el repo publico: `todo.md` (trackeado) nombraba la cuenta de trabajo y
      paths `/home/daf`; limpiado en 9a709eb. Los tests con `@gmail.com`/`amazonaws` son data de upstream
- [x] PERMISOS: `~/.local/state/pgcli/history`, `log` y los `pgcli-*.log` rotados estaban 0664 (umask)
      mientras `.psql_history` y `.pgpass` son 0600; el history guarda cada statement (passwords de
      `alter role` incluidas). `ensure_private_file()` en config.py: crea 0600 y ajusta existentes.
      Aplicado a config por defecto, history y cada log al abrirlo (c0fe4e4, 4 tests)
- [x] DEPS: OSV sobre los 68 paquetes del .venv: solo `cryptography 48.0.0` (7 avisos, 3 HIGH) en el
      venv de DESARROLLO; el tool instalado ya tenia 50.0.1. Actualizado el venv. `sqlparse >=0.5.0`
      permitia 0.5.x con 11 avisos (asi `d` quedo en 0.5.3): piso subido a 0.6.0 y `click < 9` como
      upstream (49aa999). Sin DeprecationWarnings al importar ni en los tests unitarios
- [x] CI CONFIG: `codeql-action@v2` + `checkout@v3` deprecados (annotation "failure" de GitHub):
      v4/v5 (0ad4f8e); `permissions: contents: read` en ci.yml (no usa secrets). Python 3.14 sumado a
      la matriz tras correr la suite completa con 3.14.0: 3222 passed (0c850e4). Sin dependabot (ni
      upstream): se decidio no agregarlo, las deps se refrescan a mano por release
- [x] SYNC UPSTREAM: solo faltaba 2de6387 (merge de #1614); `parseutils` del fork era identico,
      merge -> 16e6e7c (solo AUTHORS y la linea de test). Cuidado: mi assert `"=======" not in s`
      matcheaba subrayados RST y commiteo marcadores de conflicto; corregido con amend
- [x] TESTS DE ENTORNO: `test_isready.py` leia PGHOST/PGPORT del entorno (fixture autouse, fa839d3);
      los steps de `pgcli_dump` capturaban con text=True y `pg_dump -F c` es binario (f45abb8);
      `@dbtest` faltante + `itertools.product` en parametrize + `click.get_text_stream` (ff5c696, y sig.)
- [x] DOCS: README regenerado desde `--help` (faltaban --on-error y --timeout, 5227c9d); CLAUDE.md
      del proyecto: version 4.6.2, bloque DSSKey marcado OBSOLETO, tabla de releases completa,
      proxima revision 2026-10-17. pgclirc vs codigo: sin drift (casing_file/destructive_warning/
      use_local_timezone se leen por otras vias). Keyring: la clave ya incluye el puerto (#1536 cubierto)
- [x] LIMPIO (revisado, sin hallazgo): subprocess solo con listas (sin shell=True) en dump/dumpall/
      isready; ProxyCommand via shlex.join; logs no vuelcan kwargs/DSN con password; ~/.ssh/config
      no se lee salvo el host del tunel; bind del forwarder en 127.0.0.1; ruff extendido: solo
      B904/ARG (callbacks de prompt_toolkit y params de API, no bugs)
- [x] CORREO/UPSTREAM: nada nuevo salvo #1614 mergeado y Vincent explicando el rebase; PRs abiertos
      sin cambios respecto al barrido anterior
- [x] REVISION ADVERSARIAL (un agente, al final) sobre los commits del dia: 11 puntos, 8 aplicados:
      `ProxyCommand none` en un host especifico debe anular el ProxyJump de `Host *` (paramiko lo
      guarda como None y lo salteabamos; idioma estandar de exclusion), comentario `#` al final de
      la linea, `ssh://` con puerto invalido perdia los IdentityFile, hint del error de DNS honesto,
      `ensure_private_file` con fstat+fchmod (antes `history_file = /dev/null` como root habria
      dejado /dev/null 0600 y un FIFO colgaba el arranque), log asegurado ANTES del FileHandler,
      changelog sin prometer el chmod del config existente, codeql.yml pinneado por SHA.
      Paridad con OpenSSH re-medida: 10/10. Sin aplicar (limitaciones de paramiko, anotadas abajo)

### FIX: el tunel SSH ignoraba ProxyJump del ~/.ssh/config (encontrado 2026-09-16 en el proyecto vps, arreglado el mismo dia)
- [x] HECHO: `_proxy_command_from_proxyjump()` + `_proxy_command_from_host_config()` en `pgcli/ssh_tunnel.py`
      replican `ssh.c` ("Setting implicit ProxyCommand from ProxyJump"): el ULTIMO salto se marca con
      `-W '[host]:port'` y los anteriores van en `-J a,b`; `user@host:port`, IPv6 `[v6]:port`, URI `ssh://`
      y `none` contemplados. Precedencia igual a OpenSSH, medida con `ssh -v`: gana la PRIMERA directiva
      leida (ProxyCommand o ProxyJump), y `ProxyJump none` NO bloquea un ProxyCommand posterior. El dict
      de `SSHConfig.lookup()` conserva ese orden, asi que se itera por orden de aparicion
- [x] PARIDAD MEDIDA: 8/8 configs de prueba dan el mismo comando que imprime `ssh -v` (OpenSSH 9.6)
- [x] ERROR MEJORADO: `socket.gaierror` ahora dice `could not resolve SSH host 'X' from this machine` y,
      si no habia proxy, `(no ProxyJump/ProxyCommand applies to it in ~/.ssh/config, so it was dialed directly)`
- [x] TESTS: `TestProxyJump` en `tests/test_ssh_tunnel.py` (12 tests: helpers, precedencia, regresion del
      tunel construyendo `paramiko.ProxyCommand` desde ProxyJump, y los dos mensajes de error)
- [x] CHANGELOG: entrada en Upcoming (sale en la proxima release, la 4.6.2 ya estaba publicada)
- [ ] PENDIENTE: cuando se instale una version con el fix, volver el `~/.ssh/config` de `t` a `ProxyJump`
      (backup `~/.ssh/config.bak-20260916-1139`). Hasta entonces el workaround con ProxyCommand sigue andando
- [ ] UPSTREAM: dbcli/pgcli usa la libreria `sshtunnel` (no nuestro modulo), que tiene el MISMO defecto
      (`_read_ssh_config` solo mira `proxycommand`). El fix alla seria un PR a pahaz/sshtunnel, no a pgcli
- [x] DIAGNOSTICO ORIGINAL (sesion vps):
- [x] SINTOMA: `pgcli --dsn <alias>` contra un host que en `~/.ssh/config` se alcanza por `ProxyJump`
      falla con `SSH tunnel failed: [Errno -2] Name or service not known`, mientras que `ssh <host>`
      con el MISMO config conecta sin problema. O sea que el config esta bien y el que no lo honra
      somos nosotros
- [x] CAUSA RAIZ, verificada con paramiko 5.0.0: `pgcli/ssh_tunnel.py` linea ~389 hace
      `proxycommand = host_config.get("proxycommand")`, pero `paramiko.SSHConfig.lookup()` devuelve
      la clave **`proxyjump` cruda y NO la traduce** a `proxycommand`. Comprobado imprimiendo las
      claves del lookup: aparece `proxyjump`, no aparece `proxycommand`. Con lo cual `proxycommand`
      queda en None, no se pasa `sock` y paramiko intenta resolver el hostname final LOCALMENTE.
      Si ese nombre solo existe en el DNS del otro lado del jump, no resuelve y muere ahi
- [x] POR QUE NO SE VEIA HASTA AHORA: el caso tapaba el bug. Mientras la maquina tenia una VPN
      propia hacia esa red, resolvia el nombre interno y conectaba DIRECTO, sin usar el jump nunca.
      El bug estuvo siempre, latente. Aparecio al mudar la VPN a otra maquina
- [x] FIX PROPUESTO, chico y acotado a esa funcion: si `host_config` trae `proxyjump` y NO trae
      `proxycommand`, sintetizar `ssh -W %h:%p <valor de proxyjump>`, que es exactamente lo que hace
      OpenSSH por dentro. El resto de la cadena ya funciona: `_base_connect_kwargs()` construye
      `paramiko.ProxyCommand(...)` y lo pasa como `sock`
- [x] VALIDADO A MANO ANTES DE ESCRIBIR CODIGO: armando el `SSHClient` con ese ProxyCommand
      sintetizado, el tunel establece y el canal `direct-tcpip` a `localhost:5432` abre, sin VPN
      y sin resolver el nombre interno en la maquina local
- [x] CONTEMPLAR que `ProxyJump` admite varios saltos separados por coma (`a,b,c`) y la forma
      `user@host:port`. El caso de un salto es el comun; para la cadena, OpenSSH anida. Decidir si
      se soporta solo el primer salto o la cadena entera, y si no se soporta, que avise claro
      en vez de fallar con un error de DNS que no dice nada
- [x] TEST: fixture de `~/.ssh/config` con `ProxyJump`, y assert de que el tunel recibe un
      `ssh_proxy_command` no vacio. Hoy ese caso no esta cubierto, por eso paso
- [x] OJO CON EL MENSAJE DE ERROR, que es la mitad del problema: `Name or service not known` mando
      la investigacion a la red y al DNS cuando el defecto estaba en el parseo del config. Vale
      agregar contexto al error diciendo QUE nombre no resolvio y si habia un proxy configurado
- [x] PUEDE SER PR AL REPO OFICIAL: no depende de nada nuestro, el codigo de arriba es comun
- [x] WORKAROUND YA APLICADO en `t` el 2026-09-16, y no es el fix: en `~/.ssh/config` se cambio
      `ProxyJump X` por `ProxyCommand ssh -W %h:%p X` en los tres bloques de esa red. Backup en
      `~/.ssh/config.bak-20260916-1139`. Cuando el fork tenga el fix, se puede volver atras

2026-08-31
===================
- [x] Triage upstream: REPRODUCCION e2e de #1518/#1484 (crash de bytes con SQL_ASCII). Resumen en la seccion de triage de Upcoming
  - Setup: venv con el stack exacto del reporter (pgcli 4.3.0 + psycopg 3.2.3 en /tmp/repro430) + cluster PG 18.6 SQL_ASCII desechable en /tmp/repro-sqla (puerto 15532, socket en /var/run/postgresql, corriendo como postgres). pty via `script -qc` porque 4.3.0 no tiene -c/-f
  - 4.3.0: los DOS tracebacks del issue, identicos (prompt: main.py:1323 get_prompt en el replace de \\H; completion thread: escape_name en set_search_path). Captura en /tmp/repro430_e2e.out
  - Fork instalada contra el mismo cluster: MISMO crash de prompt (main.py:1908) + mensaje de timezone con b'...' (get_timezone hace str() sobre bytes). Captura en /tmp/fork_e2e.out
  - El mensaje verde que no aparecia en NUESTRO repro: la config real de Diego trae `use_local_timezone = False` y la 4.3.0 mergea la config real via load_config aun con --pgclirc apuntando a vacio, asi que el bloque entero se saltea. El reporter tenia el default True. En la prueba de la fork se uso XDG_CONFIG_HOME aislado con el flag en True
  - Descartado red herring: ConnectionInfo.get_parameters() decodifica todo a str, no es la fuente de los bytes
  - Cluster detenido; scratch en /tmp (repro430, repro-sqla, forkcfg, los dos .out) sin limpiar

2026-08-21
===================
- [x] PR #1622 (--timeout): review de dbaty ("Nice addition, thanks!") con 3 pedidos, los 3 aplicados y pusheados (97696ea) + respuesta en el PR
  - (1) leer el config con `c["main"].as_int("connect_timeout")` en __init__ en vez de `.get()` + try/except int en connect(): es el patron del proyecto (row_limit, min_num_menu_lines), la clave siempre existe porque `connect_timeout = 30` viene en el pgclirc default, y un valor mal tipeado se reporta en vez de ignorarse en silencio
  - (2) extraido `get_connect_timeout(explicit, dsn, kwargs, default)`: la tabla de precedencia es ahora un test parametrizado que lo llama directo, mas 2 tests end-to-end que prueban que esta enganchado en connect()
  - (3) comentario desactualizado en pgexecute (solo aplicaba upstream; nuestro fork ya lo tenia correcto porque su implementacion es distinta)
  - Portado (1) y (2) a nuestro fork. Suite: 3142 + 27 passed, 0 failed. Verificacion adversarial: el test de validacion falla con el codigo viejo
  - OJO: exportar PGHOST/PGPORT/PGUSER para habilitar los @dbtest rompe 2 tests de test_isready.py (leen el entorno real). Correr esa suite aparte con `env -u PGHOST -u PGPORT -u PGUSER`. Es aislamiento flojo preexistente, no un bug nuestro
- [x] Deploy de 4.5.8 en la maquina `d` (Linux Mint 22.2), dejandola identica a `t`. Estado inicial: ya tenia el CODIGO 4.5.8 pero con dependencias VIEJAS (paramiko 3.5.1, sqlparse 0.5.3 con los 4 CVEs, psycopg 3.2.13, cli_helpers 2.7.0) porque `uv tool install --force` NO refresca deps que sigan satisfaciendo el rango: hace falta `--reinstall`
  - Reinstalado con `uv tool install --force --reinstall --python 3.12 "dist/pgcli-4.5.8-py3-none-any.whl[sshtunnel,keyring]"` (el venv corria 3.10.17, ahora 3.12 como en `t`). Las 28 deps coinciden una a una
  - Instalado el bash completion (no estaba): copia estable en ~/.local/share/bash-completion/completions/pgcli + source en ~/.bashrc. 103 alias en el tab de --dsn
  - Copiados los 11 ~/.psqlrc* (en `d` solo estaba ~/.psqlrc y desactualizado: le faltaban 44 \set). Backup previo
  - dsn.d: `d` tenia un alias que no estaba en `t` (creado el 20/08 ahi mismo). Le agregue connect_timeout=15 y lo copie a `t`. Ahora 104 archivos, md5 identico en las dos
  - Repo: HEAD estaba en ef9c378 con 8 archivos "modificados" que en realidad YA eran el contenido de 9d6d114 (syncthing sincroniza el working tree pero NO el .git). Verificado archivo por archivo contra fork/main y realineado con `git reset --mixed fork/main` (no toca el working tree). Limpio en v4.5.8
  - Test funcional en ambas maquinas contra un DSN de dev: PONG, query real, 110 named queries cargadas de 116 (filtro por version del server andando), --timeout, error amigable de \cmd invalido, y el fix de -l con connection string. Salida identica

2026-08-11
===================
- [x] De-flake behave: timeouts de pexpect en iocommands.py (2s/1s/5s -> 10s). El escenario del editor externo erroraba intermitente en runners lentos (upstream #1543/#1544/#1609 y nuestro propio CI en cee716d). Commit 1c4c4c8, CI del fork verde de nuevo. Mismo parche ofrecido a j-bennet en el hilo de #1543
- [x] FIX -l/--ping descartaban el connection string (reporte Diego): cli() reemplazaba el argumento posicional por "postgres" siempre que se pasara --list/--ping, tirando la URI/conninfo entera (host, user, port, sslmode) y cayendo a socket local con el usuario del SO. Ahora solo se descarta un nombre de base pelado; los connection strings pasan intactos. Sub-caso: si el connstring no nombra base, se inyecta "postgres" para el listado (como psql) en vez del default de libpq (nombre del usuario del SO). Commit c23353a, 8 tests (5 fallan sin el fix), suite 3145 con DB, instalado en nb
  - Nota: sus pruebas 1 y 2 fallaban por OTRA cosa (sin sslrootcert en la forma -h/-U, y en la 2 uso sintaxis de query URL `&` en vez de conninfo con ESPACIOS). Con el fix, `pgcli -h <host> -U <user> -l "sslmode=verify-ca sslrootcert=/path"` ya funciona
  - Candidato a PR upstream (el clobber es de ellos)

2026-08-10
===================
- [x] row_limit = 0 en la config personal de Diego (chau "The result was limited to 1000 rows" para el; el default del producto queda 1000, cero cambio de codigo)
- [x] 4 named queries wraparround_* nuevas (pedido Diego): wraparround_db (edad xid por database), wraparround_top10/top1000 (relaciones por edad de relfrozenxid, limit 10/1000), wraparround_top10_gexec (generador de vacuum freeze). En namedqueries.d (un archivo c/u, sin sufijo = todas las versiones) Y como \set en ~/.psqlrc + los 10 ~/.psqlrc-XX (backups .bak-<ts> hechos). OJO al aplanar: se saco el comentario -- embebido de la query original (comentaba el resto de la linea). Verificado: \n en pgcli + :var en psql + gexec con -t -o genera .sql limpio

2026-08-07
===================
- [x] FIX -o/--output escribia la QUERY en el archivo de salida (reporte Diego: -t -c "select 'vacuum...'" -o vac.sql dejaba el archivo sucio). Regla nueva alineada a psql: el transcript de la query queda SOLO en \o interactivo; con --tuples-only o en modo -c/-f van solo las filas. Commit 49d7947, LOCAL sin push. 3 tests (2 fallan sin el fix); suite 3132 con DB; instalado en nb
  - Nota para Diego: su archivo ademas estaba VACIO de filas porque el filtro era pg_total_relation_size < 3000 (BYTES, nada mide eso; una pagina ya son 8192). Seguramente queria < 3 GB
  - Candidato a PR upstream (el transcript en -o es de ellos)

2026-08-05
===================
- [x] Error amigable para \comandos desconocidos (pedido Diego tras el caso \set ON_ERROR_STOP en -f): en vez de mandar el meta-comando al server como SQL (syntax error confuso), pgcli falla client-side con mensaje claro. Respeta on_error=STOP (el primer intento con `continue` seguia ejecutando el resto del archivo; lo cazo el test). Commit 2d15a04, LOCAL sin push
- [x] Flag --on-error [STOP|RESUME]: override por invocacion del on_error de la config (util para -f). Mismo commit
  - 4 tests nuevos; suite 3129 con DB; instalado en nb. Smoke: archivo con \set -> error amigable y para; con --on-error RESUME sigue

2026-08-03
===================
- [x] CURADO FINAL namedqueries.d: baseline PG12 + nombres psqlrc como canon (decision Diego)
  - Baseline PG12: fuera los fallbacks 9.6/-10; el contenido valido en 12 pasa a ser el archivo base sin sufijo. Quedan SOLO 6 versionados: pg_stat_statements_human-13, pg_stat_io-16, checkpoints-17, node0-17, vacuum_current_activity_{full,min}-17
  - Dedupe: ganan los nombres del psqlrc; 13 renombres de enero a papelera (activity_1min->activity1minute, sessions_*->pg_sessions_*, slot_distance->slotDistance, cache_hit_index->cache_hit_cache_index, cache_hit_ratio->cache_hit_ratio_buffers, pg_stat_statements_top->pg_stat_statements_human, idles_5min->activesidles5minutes, actives_5min/activity_5min/activity_full_query/search_path->sp, etc.)
  - Custom sin contraparte psqlrc que QUEDAN: idle_txn, locks_who_waiting, vacuum_progress, index_create_progress
  - Estado final: 112 archivos, 107 queries (106 en PG12-15, pg_stat_io suma en 16+). E2E PG18 OK. ~/.psqlrc-* intactos
- [x] CONVERSION COMPLETA ~/.psqlrc-9.6..18 -> namedqueries.d versionados (pedido Diego; psqlrc INTACTOS, solo lectura)
  - 104 \set SQL detectados (111 menos prompts/menu). Resultado: 133 archivos, 120 queries en servers modernos, gating real: 117 en 9.6 / 119 en 12 / 120 en 16+
  - Variantes creadas: checkpoints-17 y node0-17 (pg_stat_checkpointer), vacuum_current_activity_{full,min}-17, pg_stat_statements_human-13 (total_time->total_exec_time), pg_stat_io-16, index_create_progress-12, partitions-10, y -10 para replication/pg_sessions*/slotDistance/sequences
  - Stubs de psqlrc ("requiere PG12+", "particionado declarativo no existe en 9.6", select de literal) tratados como AUSENTES -> la query desaparece en servers viejos en vez de mostrar el cartelito
  - 19 archivos existentes reemplazados por la version psqlrc (mas fresca, regenerada 07-31); 23 identicos se conservaron; 16 nombres solo-pgcli intactos. Todo lo reemplazado en papelera via gio trash
  - E2E PG18: 122 en \n; checkpoints/pg_stat_io/bloat ejecutan OK
  - PENDIENTE curado por Diego: quedaron duplicados semanticos con nombre distinto (activity1minute vs activity_1min, slotDistance vs slot_distance, pg_sessions_blocked vs sessions_blocked, etc.) - podar cuando decida con cual quedarse

2026-07-31
===================
- [x] FEATURE namedqueries.d versionados por server, estilo .psqlrc-NN (pedido Diego 2026-07-29; LOCAL commit a0621ec, sin push)
  - Sufijo de version en el filename: `activity-17.conf` = requiere server >= 17; sin sufijo = fallback universal. Best-fit: gana la variante con mayor version <= server; si TODAS las variantes piden server mas nuevo, la query desaparece de \n. Soporta punteadas pre-10 (`-9.6`). Antes de conectar se ofrece la variante mas alta
  - Filtro aplicado post-connect (_filter_named_queries_for_server) y preservado en \nr (que recreaba la instancia y lo perdia). \c no cambia de server en pgcli -> sin re-filtro extra
  - Compat total: archivos agrupados legacy siguen andando (el sufijo aplica a todas las queries del archivo)
  - 8 tests nuevos en test_namedqueries.py; suite 3118 con DB; ruff+mypy limpios. Instalado en nb
  - Config PERSONAL de Diego migrada: 13 .conf agrupados -> 59 archivos query-por-archivo (originales en papelera via gio trash; set cargado verificado IDENTICO). Unica variante real creada: index_create_progress-12.conf (pg_stat_progress_create_index es PG12+; en <12 desaparece, chau stub "requiere PG12+")
  - HALLAZGO: los ~/.psqlrc-9.6..18 fueron regenerados 2026-07-31 10:30 y sus diferencias entre versiones son SOLO formato (case/espacios) para las queries que mapean a namedqueries -> no habia variantes reales que crear (se probaron 7 y se revirtieron). Cuando Diego tenga SQL genuinamente distinto por version (ej: activity con query_id PG14+), crear <name>-<ver>.conf y listo

2026-07-16
===================
- [x] FIX -d/--dsn override (reportado por Diego): los flags CLI (-d/-U/-h/-p) se ignoraban con --dsn/URI; el connection string siempre ganaba (ej: `pgcli --dsn prod -d otherdb` conectaba igual a la db del alias). Folded en 4.5.7 (SIN bump; Diego pidio no subir version). LOCAL, sin push
  - Root cause (2 capas): (1) PGExecute.connect() reduce a preserved_params={dsn,password,hostaddr} cuando hay dsn -> descarta dbname/user/host/port; (2) PGCli.connect() re-deriva host/port del dsn. Solo lo embebido en el dsn toma efecto
  - Fix: connect_uri() hornea los overrides en el dsn via make_conninfo (+ los sigue pasando como kwargs para pgpass/keyring). Precedencia psql: SOLO flags explicitos de command line overridean (via ctx.get_parameter_source == COMMANDLINE); ni el default de -p (5432) ni env vars (PGPORT/PGHOST/PGDATABASE) pisan el dsn
  - Gotcha encontrado: -p tiene default=5432 (no vacio) -> `if port:` siempre true horneaba 5432 sobre TODO dsn. Por eso el gate por parameter-source. Tambien: -l/--ping fuerza database=postgres -> capturar explicit_dbname antes del clobber
  - Workflow de review adversarial (3 agentes): encontro la regresion de -l/--ping + el multi-host+`-h` (minor, no fixeado, narrow). connect_uri es NUESTRO (dsn=routing), NO es PR upstream limpio
  - 6 tests en test_main.py (2 actualizados + 4 nuevos: dbname override, combined, port-default-no-forwarded, explicit-flags-forwarded). Adversarial: los 6 fallan sin el fix. Suite 2973 (sin DB) / 3102 (con DB throwaway). ruff+mypy limpios. End-to-end verificado por CLI real (6 escenarios)
- [x] FIX explain mode (F5) rompia special commands (v4.5.7, LOCAL commit 5d60b80, SIN push; pendiente test de Diego)
  - Bug (screenshot de Diego): con F5/explain ON, pgexecute.run() tenia `if explain_mode: prefijo / elif pgspecial:` -> el if/elif salteaba la deteccion de special commands, asi \q, exit, \d, \i, named queries, \autocommit, \G, \c... se volvian `EXPLAIN (...) <cmd>` -> syntax error. No se podia ni salir (peor tras reconnect por idle-timeout, que reintenta el comando)
  - Confirmado en log ~/.local/state/pgcli/pgcli-Wed.log + reproducido a nivel run() en PG throwaway
  - Fix: `if pgspecial:` (special SIEMPRE primero) + mover el prefijo EXPLAIN a justo antes de execute_normal_sql (solo SQL real). Bonus: arregla \G en explain mode y mantiene el guard de restrict-mode (CVE-2025-8714) que tambien quedaba bypasseado por F5
  - BUG DE UPSTREAM (original/main tiene el if/elif identico; commit 372da81 "add explain visualizer #1279", 2022). Candidato a PR upstream -> ver seccion UPSTREAM
  - Workflow (5 agentes) para mapear blast radius / diseño / upstream / tests / regresion
  - 4 tests nuevos @dbtest (special no envuelto / describe corre como special / SQL normal si envuelto / \G stripped). Verificacion adversarial: 3 fallan sin el fix. Suite 2969 passed (sin DB), ruff+mypy limpios. Build+install 4.5.7 con [sshtunnel,keyring]

2026-07-15
===================
- [x] #3 Query-tool bundle (v4.5.6, LOCAL, commit a main SIN push; pendiente test de Diego en nb)
  - [x] autocommit toggle: special command `\autocommit [on|off]` + config `autocommit` (default True). Se preserva en reconexiones (pgexecute.auto_commit). Bloquea el cambio si hay transaccion abierta. Toolbar marca "Autocommit: OFF" cuando esta off. 6 unit tests. Smoke test end-to-end: rollback efectivo con off, auto-commit con on
  - [x] \hist [N]: historial de SQL de la sesion con timing (total_time) + OK/ERR, salteando special commands. Usa self.query_history (MetaQuery). Alias \history. 5 unit tests. Verificado end-to-end (incluye flag ERR en query fallida y limite N)
  - [x] execute-selection: binding F9 (filter=has_selection) corre solo el texto seleccionado (estilo pgAdmin run-selection). Seleccion via vi visual mode o shift+flechas en emacs. Toolbar muestra hint "[F9] Run selection" solo cuando hay seleccion. 3 unit tests (test_key_bindings.py nuevo)
  - [~] cancel-query: NO hacia falta. psycopg3 3.3.4 ya cancela server-side en Ctrl-C (Connection.wait captura KeyboardInterrupt -> _try_cancel/cancel_safe -> drena QueryCanceled -> re-lanza). Verificado empiricamente con PG throwaway: backend queda idle y la conexion reusable. Agregar cancel propio seria doble-cancel/dead-code
  - [~] macros: DESCARTADO. Se solapa con named queries (\n, \ns, \ne, \nr que ya guardan/ejecutan snippets); lo unico que suman es bindear snippet a tecla -> bajo valor en REPL, riesgo de colision de teclas + bindings dinamicos
  - [x] post_connection_sql: YA EXISTIA como init-commands (global/DSN/--init-command). Sin trabajo
  - [x] changelog 4.5.6 (unreleased) + bump __init__ 4.5.5->4.5.6 + pgclirc (autocommit=True)
  - [x] Suite completa: 2969 passed, 135 skipped, 1 xfailed, 1 xpassed. ruff + mypy limpios
  - [x] Build wheel 4.5.6 + install `uv tool install --force ...[sshtunnel,keyring]`. Verificado: version, keyring (SecretService), paramiko 5.0, comandos registrados, F9 bound

2026-06-26
===================
- [x] Feature \ne <name>: editar named query en $EDITOR y guardar a [named queries] (crea si no existe; copia override si venia de namedqueries.d). Special command + handler edit_named_query. 2 unit tests. Diego lo probo interactivo: OK
- [x] Fix SSL en dsn.d: agregado sslmode=verify-ca + sslrootcert a los DSN de AWS locales que faltaban (con backup previo). Verificado con `select 1` en dev/qa. (Detalle operativo interno, fuera de este repo)
- [x] /fewer-permission-prompts: agregados 3 patrones read-only a .claude/settings.json (gmail search_threads, ruff check *, journalctl *)
- [x] Release v4.5.2 (\ne) pusheado a fork + GitHub release. NOTA: no habia que sacarlo (Diego no lo pidio explicito); se deja porque ya esta. Aprendido: release solo con "saca el release"
- [x] Verificar CI en fork: 4.5.1 pgcli workflow success; 4.5.2 pgcli workflow success (3.10/3.11/3.12/3.13) + CodeQL. behave (stream_results.feature) paso en CI (no corria local)

2026-06-25
===================
- [x] RELEASE v4.5.1: merge de ambos features a main, tag v4.5.1, push a fork (DiegoDAF/pgcli.daf), GitHub release con changelog completo desde v4.4.8 (https://github.com/DiegoDAF/pgcli.daf/releases/tag/v4.5.1)
- [x] Feature stream_results (default False): output por statement en vivo (estilo psql/pgAdmin) en vez de buffer al final. Validado interactivamente por Diego ("lo veo bien")
- [x] Feature ssh_tunnel_save_password (default False): guarda passphrase/password del tunel SSH en keyring del OS (estilo pgAdmin). Validado por Diego; keyring round-trip verificado en su maquina (secretstorage)
- [x] ProxyCommand retry-safe: proxycommand como string, ProxyCommand fresco por intento (test dedicado)
- [x] Tests: 3 unit stream (test_main.py) + 12 unit ssh (test_ssh_tunnel.py), todos verdes; mypy + ruff limpios; 223 passed / 20 skipped en el suite relevante
- [x] behave: stream_results.feature escrito (wiring OK via dry-run); ssh no factible (sin servidor SSH), cubierto por unit tests
- [x] Realineacion de version: 4.4.8 -> 4.5.1 (track upstream 4.5.0). Decidido: ambos features en 4.5.1, no 4.5.2
- [x] Install ahora requiere extras [sshtunnel,keyring]; CLAUDE.md (parent) actualizado: seccion CRITICA, proceso de release, Ultima Version Liberada y tabla de releases
- [x] Instalado en nb 4.5.1 con [sshtunnel,keyring]; config de Diego: stream_results=True, ssh_tunnel_save_password=True, keyring=True
- [x] Revertir corrupcion accidental en changelog.rst (#1573 -> valor CSS hsla(...))
- [x] Revisar repo padre: upstream en 4.5.0, ya tenemos todo via cherry-picks; solo commits de infra nuevos (#1600/#1601/#1602)
- [x] Triage de issues upstream (ver Upcoming); #1489 revisado (no se reproduce)
- [x] Discussion #1603: item #18 (stream_results) posteado por Diego
- [x] Crear este todo.md
