Feature: Take what an agent sends as data
  As a program in front of an agent I do not control
  I want what it sends read, never trusted
  So that an update I do not know or one that is not what ACP says is given as it was sent, and nothing it sends crashes me

  Scenario: Updates of a kind ACP v1 does not have are given as `other`, as the agent sent them
    Given an agent that sends updates of kinds ACP v1 does not have
    And an agent that says 1 message chunk in answer to a prompt
    When I read the turn and note the kinds of what the agent sent
    Then I get the value "other:from_the_future:from_the_future other:plan:plan agent_message_chunk"

  Scenario: An agent of another protocol version is refused, not trusted
    Given an agent that answers initialize with protocol version 99
    When I initialize and ask how it ends
    Then I get the value "rpc -32600"
