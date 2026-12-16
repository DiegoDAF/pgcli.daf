Feature: column completion in CTEs and comma-separated FROM lists

  Scenario: complete a column of a cte declared with recursive
     When we complete with tab at the bar in "with recursive t(zz_col) as (select 4000 + 242) select zz_| from t"
      then pgcli shows "4242"

  Scenario: complete a column name that a cte declares
     When we complete with tab at the bar in "with t(zz_col) as (select 4000 + 242 as yy_other) select zz_| from t"
      then pgcli shows "4242"

  Scenario: complete a column of upper-case tables in a comma-separated from list
     When we create the tables behave_users and behave_orders
      and we complete with tab at the bar in "select zz_| from BEHAVE_USERS, BEHAVE_ORDERS"
      then pgcli shows "name4242"
