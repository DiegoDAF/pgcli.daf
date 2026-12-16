Feature: service files are looked up like libpq

  Scenario: a service only in the system service file connects
     When we connect to a service that only $PGSYSCONFDIR/pg_service.conf has
      then we see "service_ok" in the output
      and pgcli exits successfully

  Scenario: ~/.pg_service.conf is read even when PGSYSCONFDIR is set
     When we connect to a service that only ~/.pg_service.conf has, with PGSYSCONFDIR set
      then we see "service_ok" in the output
      and pgcli exits successfully
