Feature: Turns of every size
  As a program in front of a coding agent
  I want long turns and large messages to arrive whole
  So that nothing the agent says is lost or cut

  Scenario Outline: A turn of many message chunks arrives whole and in order
    Given an agent that says <count> message chunks in answer to a prompt
    When I send the prompt "go" and read the turn
    Then the answer mentions "w<count> |end_turn"

    Examples:
      | count |
      | 100   |
      | 2000  |

  Scenario Outline: A large message arrives whole
    Given an agent that says 1 message chunk of <size> each
    When I read the turn and measure what the agent said
    Then I get the value "<bytes> end_turn"

    Examples:
      | size | bytes   |
      | 64 KB | 65536   |
      | 1 MB | 1048576 |
