Feature: Adding numbers

  Scenario: two and two make four
    Given the numbers 2 and 2
    When they are added
    Then the sum is 4

  Scenario: zero leaves a number unchanged
    Given the numbers 7 and 0
    When they are added
    Then the sum is 7
