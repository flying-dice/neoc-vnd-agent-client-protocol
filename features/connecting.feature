Feature: Connect to an agent and initialize
  As a program in front of a coding agent
  I want to open a connection over the lines my own functions read and write
  So that I talk to any agent I can reach, and know what it is and what it can do

  Scenario: The connection says what the agent is and can do
    When I connect and initialize
    Then I get the value "1 fixture Fixture true true false 0"

  Scenario: An agent that speaks another version of the protocol is refused
    Given an agent that answers initialize with protocol version 2
    When I initialize and ask how it ends
    Then I get the value "rpc -32600"

  Scenario: An agent that refuses to initialize says why
    Given an agent that answers initialize with the error -32000 "sign in first"
    When I initialize and ask how it ends
    Then I get the value "rpc -32000"

  Scenario: A transport is used by one connection
    When I connect twice over the same transport
    Then I get the value "invalid_input"

  Scenario Outline: A transport that is not two functions is refused before anything is called
    When I make a transport from <transport>
    Then I get the value "raised"

    Examples:
      | transport                                                          |
      | { read = agent.read }                                              |
      | { write = agent.write }                                            |
      | { read = agent.read, write = "agent.write" }                       |
      | { read = agent.read, write = agent.write, close = agent.write }    |
      | "ws://127.0.0.1:1/acp"                                             |
