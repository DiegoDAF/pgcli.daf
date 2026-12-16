Feature: output formats and the row limit

  Scenario: arrays show in postgres format with the default data formats
     When we run pgcli with "-c "select array['a','b'] as arr, array[1.5, 2]::numeric[] as nums""
      then we see "{a,b}" in the output
      and we see "{1.5,2}" in the output
      and we don't see "['a', 'b']"
      and pgcli exits successfully

  Scenario: sql-insert doubles quotes and quotes the schema and the table apart
     When we run pgcli with "-c "create temp table people(id int, name text)" -c "insert into people values (1, 'O''Brien')" -c '\T sql-insert' -c 'select * from pg_temp.people'"
      then we see "INSERT INTO "pg_temp"."people" ("id", "name") VALUES" in the output
      and we see "('1', 'O''Brien')" in the output
      and pgcli exits successfully

  Scenario: sql-update doubles quotes and quotes the schema and the table apart
     When we run pgcli with "-c "create temp table people(id int, name text)" -c "insert into people values (1, 'O''Brien')" -c '\T sql-update' -c 'select * from pg_temp.people'"
      then we see "UPDATE "pg_temp"."people" SET" in the output
      and we see ""name" = 'O''Brien'" in the output
      and pgcli exits successfully

  Scenario: the row limit applies to a select with a cte
     When we run pgcli with "--row-limit 3 -c 'with s as (select generate_series(1, 10) g) select g from s'"
      then we see "The result was limited to 3 rows" in the output
      and we see "SELECT 3" in the output
      and pgcli exits successfully

  Scenario: the row limit applies to a select over a subquery with its own limit
     When we run pgcli with "--row-limit 3 -c 'select g from (select generate_series(1, 10) g limit 20) s'"
      then we see "The result was limited to 3 rows" in the output
      and we see "SELECT 3" in the output
      and pgcli exits successfully
