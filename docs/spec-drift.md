# Spec drift

Where `mqtt-haskell` differs from the MQTT 3.1.1 and 5.0 specifications, as
checked by reading the code against each tagged statement in Appendix B of
both specifications, and against the untagged client rules in the prose.
Scope is the client only. Server-only statements are not applicable.

This file describes the code as it stands. The first review's findings and
the seven items fixed after it are listed below, with the test that covers
each fix. `docs/conformance.md` maps tags to tests.

## Method

Every tag in both specifications was assigned to a read-only reviewer by
chapter: 141 tags for 3.1.1 and 251 for 5.0. Each tag got one verdict: OK
(with the code that does it), DRIFT, AMBIGUOUS, UNTESTED, or N/A. Every DRIFT
item was then checked against the spec text and the code by hand before any
change.

## Fixed

Each item is a real difference from the specification, fixed with a test.

| Spec | Was | Now | Test |
|---|---|---|---|
| 5.0 MQTT-3.14.2-1 | Engine DISCONNECT sent any reason code | A reason only a server may send fails with `InvalidDisconnectReason`, nothing sent (`clientDisconnectReason`) | `disconnectReasonCheck` |
| 3.1.1 and 5.0 MQTT-3.3.1-2 | A received QoS 0 PUBLISH with DUP was Malformed and closed the connection | Accepted, DUP cleared; the encoder still refuses DUP on QoS 0 | `DUP on a QoS 0 PUBLISH is accepted with DUP cleared` (both versions) |
| 3.1.1 and 5.0 MQTT-4.6.0-4 | PUBRELs resent after a resume followed PUBLISH send order, not PUBREC arrival order | An entry awaiting PUBCOMP moves to the back when its PUBREC arrives, so resumed PUBRELs follow arrival order | `pubrelOrderResumed`; AckOrder invariant |
| 3.1.2-4 and 5.0 MQTT-3.2.2-4, 3.1.1 MQTT-3.1.2-6 | A session with no expiry (or CleanSession 1) kept its local state after the connection closed, so a Session Present 1 from a broken server would resume it | The state is discarded when an accepted connection ends and its session does not outlive it (`endSession`). A refused or failed connection keeps it | `endedSessionRefused`, `endedByDisconnect`, `cleanSessionEnds311`, `refusedKeepsSession` |
| 5.0 MQTT-3.1.2-23 and 3.1.1 MQTT-4.1-1 | Session state lived in memory only, so a new process could not resume it | `SessionStore` (`optionsSessionStore`): the caller supplies load, save and delete; the library writes the session when a connection ends that outlives it, and a `PersistentSession` connect with the same ClientId resumes it | `storeResumes` (both versions), `storeResumesEmpty`, `storeCleanDeletes`, and the snapshot tests; checked end to end against Mosquitto in three processes |
| 5.0 MQTT-3.1.3-2 | A reconnect with no ClientId sent an empty id again and started a new session | The server-assigned ClientId is kept with the session and sent on reconnect; a given ClientId must match the session's | `assignedClientId`, `reconnectAssignedClientId` |
| 3.1.1 MQTT-3.1.2-23, 5.0 MQTT-3.1.2-20 | No PINGREQ before CONNACK, so a CONNACK slower than the Keep Alive left a silent gap | A PINGREQ goes out before CONNACK when due, unless an Authentication Method was sent. With one, the connect closes at the point a PINGREQ would have gone out, so the silence never reaches the Keep Alive (see Decisions) | `pingBeforeConnAck`, `authReplyRestartsSilence` |
| 5.0 MQTT-3.1.2-23, MQTT-3.2.2-4 | A connect the server refused, or that failed before CONNACK, deleted the stored session when its CONNECT asked for no expiry | A connection that was never accepted leaves the stored session as it was (`persistSession`); a Clean Start connect still removes it | `storeKeptOnRefusal` |
| 5.0 §3.3.2.3.3 | A restored message did not count the time it was held in this process, so the next save kept its full interval | It counts from the moment the session was restored, on the clock the engine ticks use | `restoredAgesInProcess` |

Earlier fixes, in the first pass: the resend after a resume ignored the new
CONNACK's Maximum QoS and Retain Available (MQTT-3.2.2-11, -14); Request
Problem Information 0 was not enforced (5.0 §3.1.2.11.7); the encoder sent
CONNECT values the decoder refuses (5.0 §3.1.2.11.3 and others); and the
CHANGELOG described the Clean Start 1 behaviour wrongly.

## Residual deviations

1. **Session state is written when a connection ends, not as it changes.**
   The 3.1.1 specification requires the Client to store session state "for the
   entire duration of the Session" (MQTT-4.1.0-1, listed in `conformance.md` as
   MQTT-4.1-1). 5.0 requires the Client to store it after the connection closes
   when the Session Expiry Interval is above 0 (MQTT-3.1.2-23). The second is
   met. The first is met across a clean close, but a crash in the middle of a
   connection loses what changed since the last write. Closing this needs a
   write on every change to the session, which is a follow-on.

2. **The store's durability is the caller's responsibility.** The library
   cannot make a write durable or atomic. A store that loses a write loses the
   session, and the next connect finds none, which closes with 0x82 if the
   server still has it. This is documented on `SessionStore`.

3. **Without a store, a session does not survive a process restart.** This is
   the default, and the caller chooses it. Within a process, `reconnect` keeps
   the session as the specification requires.

## Decisions

Where two rules conflict, or the specification allows more than one reading,
the library picks one. Each is a choice, and each can be changed.

- **Authentication Method and the Keep Alive before CONNACK.** 5.0
  MQTT-3.1.2-30 forbids anything but AUTH and DISCONNECT before CONNACK when an
  Authentication Method is sent, while MQTT-3.1.2-23 requires a PINGREQ within
  the Keep Alive. The library follows -30, and closes the connect attempt at
  the point a PINGREQ would have gone out. The connection never stays silent
  longer than the Keep Alive. A slow server that would answer after that point
  fails the connect with `ConnectTimeout`.
- **DUP on a received QoS 0 PUBLISH.** MQTT-3.3.1-2 binds the sender, not the
  receiver. The library accepts the packet and clears the flag, rather than
  closing the connection on a peer that breaks one rule.
- **Session Present 1 on a session that ends with its connection.** The session
  ends when an accepted connection closes with Session Expiry Interval 0, or
  CleanSession 1 on 3.1.1. A later Session Present 1 then has nothing to resume
  and closes with DISCONNECT 0x82 (5.0 MQTT-3.2.2-4).
- **Clean Start 1 discards at CONNECT.** The local state goes when the CONNECT
  is sent, even if the CONNACK refuses it. A refused connection cannot resume
  the session.
- **A reconnect with a different ClientId** is refused with `ClientIdChanged`,
  since the ClientId identifies the session (5.0 MQTT-3.1.3-2).
- **A connection that was never accepted** ends nothing. The stored session is
  left as it was, and its saved time is not refreshed, so repeated refused
  connects cannot extend the session's life. A connect with an empty ClientId
  loads no stored session: a restart must reuse the identifier the server
  assigned.

## Coverage gaps

The behaviour below is implemented, or holds by construction, but no test
checks it. None is a known difference from the specification.

- [MQTT-3.14.4-2] (3.1.1): nothing is sent after a user-initiated DISCONNECT.
  The protocol-error path is tested; the user path is not.
- [MQTT-3.3.2-2] (3.1.1, 5.0): an inbound topic name with a wildcard is refused
  by the decoder, but no test sends one.
- [MQTT-4.7.1-2] (5.0) and [MQTT-4.7.1-3] (3.1.1): a `+` that does not fill a
  whole level is refused by `mkTopicFilter`, but no test reaches it.
- [MQTT-4.7.3-3] (3.1.1, 5.0): the 65,535-byte limit on a filter is checked,
  but has no test.
- [MQTT-3.8.3-1], [MQTT-3.10.3-1] (5.0): a NUL in a SUBSCRIBE or UNSUBSCRIBE
  filter is refused on decode and checked on encode, but the encode path has
  no test.
- [MQTT-3.7.2-2], [MQTT-3.7.2-3] (5.0): PUBCOMP carries no properties. The
  engine never adds any, so this holds by construction.
- [MQTT-3.15.1-1] (5.0): an AUTH packet with non-zero fixed-header flags is
  refused on decode, but no test sends one.
- [MQTT-4.4.0-2] (5.0): a PUBACK with a reason of 0x80 or more is tested only
  for PUBREC.
- [MQTT-4.8.0-2] (3.1.1): a non-IO exception in the reader or delivery thread
  would end that thread without closing the connection. No test covers it.
- The store's behaviour when a crash interrupts a connection is not tested,
  because the library does not write mid-connection (residual deviation 1).

## Not applicable

- Server-only statements: 192 tags across both specifications (71 for 3.1.1,
  121 for 5.0), counting the N/A column of the first review.
- WebSocket (MQTT 3.1.1 chapter 6, 5.0 [MQTT-6.0.0-*]): not implemented, as the
  CHANGELOG says.
- TLS: not implemented. The CHANGELOG records that it is absent, and the work
  plan tracks it as WP-21 and WP-22.

## Verification

- `cabal build all`: no warnings.
- `hlint src test scripts`: no hints.
- `cabal test all`: 512 tests without a broker; with `MQTT_MOSQUITTO` set to
  Mosquitto 2.0.22, 548 tests pass, on two runs.
- End to end, against Mosquitto, in three separate processes: a subscriber with
  a store disconnects; a publisher sends a QoS 1 message while the subscriber is
  away; a new process with the same store gets Session Present 1 and receives
  the message. The same process without a store fails with 0x82.

## Notes

- The 3.1.1 half of `docs/conformance.md` is mapped only for the tags this
  pass touched. The rest of that table is still unmapped.
- The 5.0 table writes `[MQTT-3.2-1]` and `[MQTT-3.2-2]` where the specification
  has `[MQTT-3.2.0-1]` and `[MQTT-3.2.0-2]`. This is deliberate:
  `scripts/traceability.hs` normalises the tag, and the table lists the mapping
  at the end of each section.
