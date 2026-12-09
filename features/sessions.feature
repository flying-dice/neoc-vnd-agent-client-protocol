Feature: Start and load sessions
  As a program in front of a coding agent
  I want a session in a folder, with the MCP servers it needs
  So that the agent works where and with what I say

  Scenario: A new session is in the folder it was asked for
    When I start a session in "/work/project"
    Then I get the value "s1 true"

  Scenario Outline: The MCP servers a session names reach the agent as the wire has them
    When I start a session with <server> MCP server
    Then I get the value true

    Examples:
      | server  |
      | a stdio |
      | an http |

  Scenario: A script's empty table is an empty list
    When I start a session with a stdio MCP server that has no arguments or variables
    Then I get the value true

  Scenario: A loaded session has its modes and none of its history
    Given an agent that replays a loaded session's history
    When I load the session "s1"
    Then I get the value "s1 ask Ask"

  Scenario: An agent that refuses a session says why
    Given an agent that answers session/new with the error -32602 "cwd must be absolute"
    When I start a session and ask how it ends
    Then I get the value "rpc -32602 cwd must be absolute"
