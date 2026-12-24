# RAEP 3.0 wire reference

<!-- Generated from the wire declarations. Do not edit. -->

## Optional mechanisms

An empty dependency cell requires only Core. Support is negotiated per connection.

| Name | Requires | Semantics |
|---|---|---|
| `durable_recovery` |  | Recover protocol continuity across server restarts. |
| `steering` |  | Address input to active work and observe its application. |
| `client_tools` |  | Request tool execution from an authorized client. |
| `streaming_input` |  | Submit input incrementally. |
| `content_transfer` |  | Transfer bounded content fragments. |
| `presentation` |  | Publish semantic resource views. |
| `scoped_create` |  | Create a session with verified host-issued admission evidence. |

## Messages

The mechanism column covers the frame itself. Nested actions still require negotiation and authorization.

| Discriminator | Mechanism | Semantics |
|---|---|---|
| `request.discover` | Core | Discover public agents and contracts. |
| `request.attach` | Core | Bind to a new or existing session. |
| `request.detach` | Core | Release this attachment. |
| `request.close` | Core | Request closure of a session. |
| `request.resource` | Core | Retrieve an authorized resource projection. |
| `request.presentation` | presentation | Read the current semantic view of an authorized resource. |
| `request.submit` | Core | Submit one complete input. |
| `request.cancel` | Core | Request execution cancellation. |
| `request.invoke` | Core | Invoke an exact extension contract. |
| `request.respond_interaction` | Core | Reply to one pending interaction. |
| `request.steer` | steering | Address input to active work. |
| `request.stream_input` | streaming_input | Deliver input incrementally. |
| `request.transfer` | content_transfer | Transfer a bounded fragment. |
| `response.discovery` | Core | Return visible public descriptors. |
| `response.attached` | Core | Report an authorized binding. |
| `response.detached` | Core | Confirm binding removal. |
| `response.closed` | Core | Confirm session closure. |
| `response.resource` | Core | Return public resource content. |
| `response.presentation` | presentation | Return the requested semantic view without creating a subscription. |
| `response.accepted` | Core | Confirm execution admission. |
| `response.cancellation_requested` | Core | Confirm the request, not cancellation itself. |
| `response.invoked` | Core | Return a value or execution identity. |
| `response.interaction_received` | Core | Confirm accepted response. |
| `response.steered` | steering | Report steering milestone. |
| `response.input_received` | streaming_input | Confirm input fragment. |
| `response.transferred` | content_transfer | Confirm transfer. |
| `response.rejected` | Core | Reject the correlated request. |
| `event.withheld` | Core | Advance delivery at an undisclosed event without revealing its body or request. |
| `event.execution` | Core | Publish execution lifecycle or activity. |
| `event.message` | Core | Publish visible output incrementally. |
| `event.tool` | Core | Observe a tool call. |
| `event.reasoning` | Core | Show only host-exposed reasoning. |
| `event.interaction` | Core | Report an interaction. |
| `event.usage` | Core | Publish measured usage. |
| `event.operation_result` | Core | Deliver validated output of prolonged work. |
| `event.steering` | steering | Report a change in steering state. |
| `event.presentation` | presentation | Publish a versioned semantic view. |
| `event.extension` | Core | Publish an explicit extension observation. |
| `control.hello` | Core | Offer server capabilities and limits. |
| `control.negotiate` | Core | Identify client and offer support. |
| `control.welcome` | Core | Establish negotiated support. |
| `control.ack` | Core | Acknowledge a delivered position. |
| `control.heartbeat` | Core | Signal liveness. |
| `control.delivery_interrupted` | Core | Server to client only: stop delivery on the named attachment without settling any request. |
| `control.replay` | Core | Resume a retained stream. |
