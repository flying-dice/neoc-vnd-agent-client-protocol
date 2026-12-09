Feature: End a connection
  As a program in front of a coding agent
  I want to close a connection, and to bound a wait the agent never ends
  So that nothing keeps running that I have finished with

  Scenario: A closed connection refuses every later call
    When I close the connection and use it again
    Then I get the value "closed closed closed"

  Scenario: A transport's read that closes the connection ends the wait
    When I close the connection from the transport's read while the agent says nothing
    Then I get the value "closed 1"

  Scenario: A transport function may close its connection and nothing else
    When a transport function calls another call on its own connection
    Then I get the value "invalid_input"

  Scenario: An agent that hangs up in the middle of a turn ends the turn with a closed error
    Given an agent that hangs up in the middle of its turn
    When I read the turn and then ask for the next message
    Then I get the value "lost closed"

  Scenario Outline: A transport function that raises ends the connection, and says why
    When the transport's <function> raises the error "<error>"
    Then the answer mentions "<error>"

    Examples:
      | function | error                |
      | read     | the container is gone |
      | write    | the input is closed   |
