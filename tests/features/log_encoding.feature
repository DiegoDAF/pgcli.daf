Feature: pgcli writes its log as UTF-8

  Scenario: an error naming a non-ASCII table is logged under an ASCII locale
     When we run a query on a missing non-ASCII table under an ASCII locale
      then the log file has the error naming that table
      and we don't see "Logging error"
