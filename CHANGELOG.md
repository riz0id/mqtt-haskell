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
- `clientDisconnectReason` checks a DISCONNECT reason code against the codes a
  client may send (v5 Table 3-10). A DISCONNECT with another code fails with
  `InvalidDisconnectReason`, and nothing is sent.
- On reconnect with no ClientId, the server-assigned ClientId of the session
  is used (v5 [MQTT-3.1.3-2]).

### Breaking

This is the first release, so these describe the API rather than changes:

- `connect` returns `(Client, ConnAck)`.
- `ConnectRefused` carries the refusing `ConnAck`.
- `ConnectError` has the constructors `ConnectAuthFailed` and
  `ConnectProtocolError`.
- `ConnectOptions` has the field `optionsSessionStore`. Set it to `Nothing`
  to keep sessions in memory, as before.
- `CloseReason` has the constructor `ClosedConnectSilence`.
- `LocalError` has the constructor `InvalidDisconnectReason`.
- A PUBLISH resent after a reconnect is checked against the new CONNACK's
  Maximum QoS and Retain Available. A resend the CONNACK no longer allows fails
  with `QoSNotSupported` or `RetainNotSupported`, and nothing is sent.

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
