Feature: \ef selects an overloaded function by its argument types

  Scenario: edit one overload of a function by its signature
     When we create two overloads of a function
      and we edit the overload taking text and double precision
      then the editor shows the body of that overload

  Scenario: a bare name with several overloads is ambiguous
     When we create two overloads of a function
      and we send "\ef behave_overload"
      then pgcli shows "more than one function named"
