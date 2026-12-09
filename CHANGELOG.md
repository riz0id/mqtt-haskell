## Unreleased

First release, 0.1.0.0.

### Added

- An MQTT 3.1.1 and 5.0 client in `Network.MQTT`: `connect`, `publish`,
  `subscribe`, `unsubscribe`, `receive` and `disconnect`.
- `reconnect`, which continues a closed client's session state in the same
  process and resends unacknowledged PUBLISHes and PUBRELs on Session
  Present 1.
- `reauthenticate` for MQTT 5.0 re-authentication.
- `closeReason`, which says why a connection closed, and `serverReference`,
  which reads the Server Reference from that reason.
- `tcpTransport`, a TCP `Transport`.
- MQTT 5.0 features: topic aliases in both directions, shared subscriptions,
  Message Expiry, and enhanced authentication through an `AuthHandler`.
- Flow control with Receive Maximum, and Maximum Packet Size, both ways.
- The Session Present rule: a client with no session state closes the
  connection when CONNACK has Session Present 1.
- `SessionStore`, set through `optionsSessionStore`, keeps a session outside
  the process. The library writes and reads the bytes; the caller supplies
  `sessionLoad`, `sessionSave` and `sessionDelete`. A `PersistentSession`
  connect with the same ClientId resumes the stored session, and a
  `CleanSession` connect deletes it.
- `disconnectWith` sends a DISCONNECT with a reason code and properties, such
  as 0x04, Disconnect with Will Message, or a Session Expiry Interval.
- `clientDisconnectReason` checks a DISCONNECT reason code against the codes a
  client may send (v5 Table 3-10, and 0x9B, which v5 §3.3.4 has a client
  use). A DISCONNECT with another code fails with
  `InvalidDisconnectReason`, nothing is sent, and the connection stays open.
  After a CONNECT with a Session Expiry Interval of 0, a DISCONNECT that sets
  a non-zero one fails with `SessionExpiryNotAllowed` the same way (v5
  §3.14.2.2.2).
- On reconnect with no ClientId, the server-assigned ClientId of the session
  is used (v5 [MQTT-3.1.3-2]).
- `withConnection` connects, runs an action with the client, and disconnects
  when the action returns. If the action throws, the transport is closed
  instead.

### Breaking

This is the first release, so these describe the API rather than changes:

- `connect` returns `(Client, ConnAck)`.
- `ConnectError` is `ConnectClosed`, `ConnectLocalFailure` or `ConnectTimeout`.
  `ConnectClosed` carries the `CloseReason` of a connection that closed before
  it was accepted: `ClosedRefused` with the refusing `ConnAck`, `ClosedByServer`
  with the server's DISCONNECT, `ClosedProtocolError`, `ClosedAuthFailed` or
  `ClosedTransport`. A connect closed for silence, by the ping timeout
  included, is `ConnectTimeout`.
- `publish`, `subscribe`, `unsubscribe`, `reauthenticate` and `disconnectWith`
  return `Either LocalError` with a result of their own: a `PublishResult`
  (`Sent`, `Acknowledged` or `Rejected`), the reason codes of a SUBACK or
  UNSUBACK, the server's final `Auth`, or `()`.
- `ConnectOptions` has the field `optionsSessionStore`. Set it to `Nothing`
  to keep sessions in memory, as before.
- `optionsKeepAlive` is a `KeepAlive`, not a `Word16`. Use `KeepAliveDisabled`
  for no Keep Alive, and `KeepAlive n` for n seconds.
- `optionsPingTimeout` and `optionsConnectTimeout` are `Maybe DiffTime`, not
  nanoseconds. `Nothing`, or zero or less, is the 30 s default.
- `CloseReason` has the constructor `ClosedConnectSilence`.
- `LocalError` has the constructors `InvalidDisconnectReason` and
  `SessionExpiryNotAllowed`.
- `LocalError` has the constructor `EmptyClientId`. A zero-byte ClientId with
  `PersistentSession` fails with `ConnectLocalFailure EmptyClientId`, and
  nothing is sent.
- `receive` throws `ConnectionClosed`, which carries the `CloseReason`, once the
  connection has closed and nothing is left to take. It is not an end-of-file
  `IOError`.
- `LocalError` has the constructors `WildcardNotSupported`,
  `SharedNotSupported` and `SubscriptionIdentifierNotSupported`. A SUBSCRIBE
  that uses what the CONNACK said the server does not support fails with one
  of them, and nothing is sent (v5 §3.2.2.3.11 to §3.2.2.3.13).
- The Session Expiry Interval and Server Keep Alive of `ConnAckProperties`,
  and the Session Expiry Interval of `DisconnectProperties`, are `Maybe`:
  `Nothing` is the absent property and `Just 0` is an explicit 0.
- A Session Expiry Interval in the CONNACK replaces the one the CONNECT asked
  for (v5 §3.2.2.3.2), and a Server Keep Alive of 0 turns keep-alive off.
- `integralToMessageExpiryInterval` returns in an `Alternative`, and gives
  `empty` for a value that does not fit in four bytes.
- PINGREQ is also sent when nothing has been received for the Keep Alive, so
  a server that has gone silent is noticed while the client keeps sending.
- A PUBLISH resent after a reconnect is checked against the new CONNACK's
  Maximum QoS and Retain Available. A resend the CONNACK no longer allows fails
  with `QoSNotSupported` or `RetainNotSupported`, and nothing is sent.
- A QoS 1 publish whose PUBACK has a reason code of 0x80 or more gives
  `Rejected`, as a PUBREC does (v5 §2.4). PUBCOMP always gives
  `Acknowledged`.
- `ConnectReturnCode` is a newtype over the byte on the wire, with a pattern
  for each named code. A reserved code is `ConnectReturnCode 9`; there is no
  `ReturnReserved`.
- `EncodeError` has the constructor `AuthenticationDataWithoutMethod`: a
  CONNECT with Authentication Data and no Authentication Method is not sent
  (v5 §3.1.2.11.10).
- A `SharedSubscription` is refused on 3.1.1 with `UnsupportedInV311`. For a
  3.1.1 server that offers `$share`, use a `PlainFilter` that starts with
  `$share/`.
- `mkClientId` and `mkSharedFilter` refuse U+0000. `SharedFilterError` has the
  constructor `SharedGroupContainsNull`.
- A stored session is not read when it holds a packet identifier of 0, one
  identifier in two flows, a PUBLISH whose QoS does not fit its flow, or a
  PUBLISH that cannot be sent again. The connect then starts without it.

- The named reason codes are patterns of `ReasonCode`, such as
  `ReasonSuccess` and `ReasonProtocolError`, so they can be matched on as well
  as used as values. `reasonIsFailure` says whether a code is 0x80 or more.
- `mkClientId` gives a `ClientIdError` for a ClientId it refuses.
- A message that carries a Subscription Identifier is refused with the
  `LocalError` `SubscriptionIdentifierNotAllowed` (v5 [MQTT-3.3.4-6]). The codec
  now encodes one in a PUBLISH, as a server sends it, so `EncodeError` has no
  `SubscriptionIdentifierInPublish`.
- `ConnectProperties`, `PublishProperties` and `AuthProperties` have defaults
  (`defaultConnectProperties` and so on) and `Default` instances, like the
  other properties records.
- `decodePacket` returns a `Parsed Packet`, which `DecodeResult` now names. Its
  constructors are unchanged.
- The engine's `Config` holds its ping timeout and ping lead as `TimeDelta`.
- The writer sends the packets queued at one time in one `transportSend`.
- The answer of an `AuthHandler` is sent with the CONNECT's Authentication
  Method, whatever method the handler put in it, as the AUTH of
  `reauthenticate` is (v5 [MQTT-4.12.0-5]). An answer with another method, or
  none, no longer closes the connection.
- A transport already at end of stream fails `connect` with `ClosedTransport`
  at once. The end of stream could reach the engine before the CONNECT did and
  be dropped, and the connect then waited for its timeout.
- The engine's `Negotiated` holds its values in the types of the properties
  they come from: the Keep Alive as a `KeepAlive`, both Maximum Packet Sizes as
  a `PacketSize`, both Receive Maximums as a `ReceiveMaximum`, the CONNECT's
  Session Expiry Interval as a `SessionExpiryInterval`, and the Authentication
  Method as a `Text` that is empty when the CONNECT had none.

### Known limits

- Without `optionsSessionStore`, a session lives in memory: a new process
  cannot resume it, and the connect closes with a Protocol Error on Session
  Present 1.
- With a store, the session is written when the connection ends, not while it
  is open. A crash in the middle of a connection loses what changed since the
  last write. The store must also make the write durable and atomic: the
  library does not check either.
- With an Authentication Method in the CONNECT, nothing but AUTH and DISCONNECT
  may be sent before CONNACK, so no PINGREQ can keep the Keep Alive. The
  connect fails with `ConnectTimeout` once the Keep Alive has passed in silence
  (v5 [MQTT-3.1.2-30]).
- A received QoS 0 PUBLISH with DUP set is accepted with DUP cleared. The
  specification states DUP 0 as a rule for the sender only.
- A publish already sent when the connection closes fails with
  `NotConnected`, and `reconnect` sends it again if the session resumes
  ([MQTT-4.4.0-1]): delivery across a reconnect is at least once. A publish
  not yet sent fails with `NotConnected` and is never sent.
- PUBACK and PUBREC go out when a message enters the delivery queue, so the
  server does not send it again. Before exiting, call `receive` until it
  throws `ConnectionClosed`, or the messages still queued are lost.
- A QoS 2 message for which no PUBREC had gone out when the connection closed
  is not returned by the closed handle. The server sends it again when the
  session resumes, in the same process or from the store, and that copy is
  delivered ([MQTT-4.4.0-1]). It is lost if the session does not resume.
- While the application is not calling `receive` and the delivery queue is
  full, the client stops reading. Acknowledgements for its own publishes wait
  until it reads again, and the ping timeout is not counted meanwhile.
- A write to a peer that has stopped reading ends when the ping timeout
  closes the connection. With a Keep Alive of 0 it does not end by itself;
  `disconnect` then returns after waiting for the ping timeout.
- `transportClose` must make a blocked `transportSend` or `transportRecv`
  return or throw.
- The client never follows a server redirection (Server Reference).
- No automatic reconnect with backoff.
- No TLS transport yet, and no WebSocket transport.
- A Clean Start 1 CONNECT discards the local session state when it is sent,
  even if the CONNACK refuses it. A refused connection cannot resume the
  session.
- A session with no Session Expiry Interval (or CleanSession 1 on 3.1.1) ends
  with its connection: the local state is discarded, so a Session Present 1
  reconnect closes with DISCONNECT 0x82.
- A message with a Message Expiry Interval of 0 is refused locally with
  `MessageExpired`.
