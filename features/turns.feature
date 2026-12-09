Feature: Read what the agent does in a turn
  As a program in front of a coding agent
  I want a prompt's messages in the order the agent sent them, up to the answer that ends the turn
  So that I show what it says, answer what it asks, and know why it stopped

  Scenario Outline: The agent's message chunks arrive in order
    Given an agent that says <count> message chunks in answer to a prompt
    When I send the prompt "go" and read the turn
    Then I get the value <text>

    Examples:
      | count | text                       |
      | 0     | "\|end_turn"               |
      | 1     | "w1 \|end_turn"            |
      | 3     | "w1 w2 w3 \|end_turn"      |

  Scenario Outline: A permission request is answered with one of the agent's options
    Given an agent that says 4 message chunks in answer to a prompt
    And an agent that asks permission half way through its turn
    When I read the turn, answering permission requests with the option "<option>"
    Then I get the value "w1 w2 w3 w4 |<option>"

    Examples:
      | option |
      | yes    |
      | no     |

  Scenario: A request the client offers nothing for is refused as an unknown method
    Given an agent that asks to read a file before it answers
    When I read the turn and the agent's file request is refused
    Then I get the value " -32601"

  Scenario: A cancel answers the waiting permission request first and the agent ends the turn cancelled
    Given an agent that says 2 message chunks in answer to a prompt
    And an agent that asks permission half way through its turn
    When I cancel the turn while a permission request waits
    Then I get the value "cancelled cancelled true invalid_input"

  Scenario: An error the agent answers a prompt with ends that turn, and the session goes on
    Given an agent that answers a prompt with the error "model down"
    When I read two turns in a row
    Then I get the value "rpc -32603 model down / nil"

  Scenario: A prompt may be made of several blocks
    Given an agent that says 1 message chunk in answer to a prompt
    When I send a prompt of 3 blocks and read its turn
    Then I get the value "w1  true"
