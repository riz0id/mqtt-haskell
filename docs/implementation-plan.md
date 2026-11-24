# mqtt-haskell implementation plan

Status: plan only. The repository still contains the skeleton (`Network.MQTT` exports nothing).

Sources: `docs/mqtt-v3.1.1-specification.md` (and the PDF) and `docs/mqtt-v5.0-specification.md`. Section references are written `v3 §x` or `v5 §x`. Normative tags are the `[MQTT-x.y.z-n]` identifiers from each spec's Appendix B.

## 1. Scope

- Build a spec-compliant **MQTT client** library that speaks both MQTT 3.1.1 and MQTT 5.0, over TCP first and TLS second.
- **Client only in v1.** Broker rules are catalogued below for reference but not implemented. A broker needs a retained-message store, session store, Will routing and subscription routing, which is a separate project. The sans-IO engine (§3) keeps that option open.
- Not in v1: WebSocket transport (v3 §6, v5 §6), automatic reconnect with backoff, and automatic following of server redirection (v5 §4.11, where the spec says a client SHOULD switch but the reference format is not normative).
- Assumption to confirm: client-only, both protocol versions in one library.

## 2. Decisions

Defaults are proposed. Phase 0 cannot close until they are accepted or changed.

| # | Decision | Proposed default | Reason |
|---|---|---|---|
| 1 | Role | Client only | Smallest spec surface that is still useful |
| 2 | API shape | One API for both versions; `ProtocolVersion` is chosen in `ConnectOptions` | Users switch versions by changing one field. Version-specific fields are typed so that misuse is a compile error where practical |
| 3 | Concurrency | One engine thread owns all protocol state. Public calls enqueue a command and wait on a `TMVar` | Avoids locks around packet-ID, in-flight and quota state |
| 4 | Dependencies | `bytestring`, `text`, `containers`, `stm`, `network`. `tls` behind a cabal flag. Tests use `tasty` and `QuickCheck` | Add each one to cabal only when code uses it (`-Wunused-packages`) |
| 5 | Malformed input | Strict on framing and on every MUST about encoding (UTF-8 validity, U+0000, minimal Variable Byte Integer). Tolerant of control characters (§8) | Matches the spec's MUSTs while staying interoperable |
| 6 | Inbound delivery | Bounded queue. A QoS 1 PUBACK or QoS 2 PUBREC is sent only after the message is enqueued. Advertised Receive Maximum equals the queue capacity | Back-pressure reaches the socket, and acknowledgement order is preserved (§5.2) |
| 7 | Session mapping | 3.1.1 `CleanSession=false` maps to 5.0 `Clean Start=0` plus a non-zero Session Expiry Interval, default `0xFFFFFFFF` | v5 §3.1.2.11.2 has a non-normative note saying Clean Start=0 with no interval is the same as 3.1.1 `CleanSession=0`. That contradicts the normative rule that an absent interval means 0 |

## 3. Architecture

Modules, top down. Only `Client` and `Transport` do IO.

```
Network.MQTT                        public re-exports
Network.MQTT.Client                 runtime: threads, command queue, connection lifecycle;
                                    also defines Command and Input
  Network.MQTT.Client.ConnectOptions  ConnectOptions, SessionPolicy, AuthHandler, Transport record
Network.MQTT.Engine                 pure, sans-IO protocol state machine, both versions;
                                    also ConnState, InFlight, Negotiated, PendingAck
  Network.MQTT.Engine.Config        engine configuration
  Network.MQTT.Engine.MonoTime      monotonic clock reading
  Network.MQTT.Engine.Outcome       request results; LocalError
  Network.MQTT.Engine.Output        effects for the runtime; CloseReason
  Network.MQTT.Engine.RequestId     application request identifier
Network.MQTT.Codec                  decode result and error types; encoding and framing come later
  Network.MQTT.Packet               packet ADT; also Ack, SubAck, Subscribe, UnsubAck, Unsubscribe
  Network.MQTT.Packet.Auth
  Network.MQTT.Packet.ConnAck
  Network.MQTT.Packet.ConnAckResult CONNACK result; also ConnectReturnCode (3.1.1)
  Network.MQTT.Packet.Connect
  Network.MQTT.Packet.Disconnect
  Network.MQTT.Packet.Publish
  Network.MQTT.Property             properties (5.0); identifier codecs come later
  Network.MQTT.ReasonCode           5.0 reason codes
Network.MQTT.Topic                  name and filter validation, matching, $share parsing
Network.MQTT.<Type>                 value types: QoS, ProtocolVersion, PacketId, TopicName,
                                    ClientId, Message (with Payload), Subscription (with
                                    SubscribeOptions, RetainHandling), SubscriptionFilter
                                    (with TopicFilter, SharedFilter)
```

Engine shape (illustrative, not final):

```haskell
data Input
  = Command Command          -- from the user: publish, subscribe, unsubscribe, disconnect
  | Received Packet          -- decoded from the wire
  | Tick MonoTime            -- keep-alive clock, supplied by the runtime
  | TransportFailed IOError

data Output
  = Send Packet              -- written in order by the writer thread
  | Deliver Message          -- enqueued for the application
  | Complete RequestId Outcome
  | Close CloseReason

step :: Config -> Input -> Engine -> (Engine, [Output])
```

The engine holds: connection state, the packet-ID allocator, outbound in-flight messages in send order, inbound QoS 2 IDs awaiting PUBREL, the outbound quota (5.0), topic-alias maps (5.0), commands waiting for quota, and keep-alive deadlines. All of it is reset on connect, except the session data kept for a persistent session.

## 4. Where the two versions differ

| Area | MQTT 3.1.1 | MQTT 5.0 |
|---|---|---|
| Protocol level | 4 | 5 |
| Session | `CleanSession` flag | `Clean Start` plus Session Expiry Interval |
| CONNECT properties | none | yes |
| CONNACK result | return code, 0x00 to 0x05 | reason code, plus properties |
| PUBACK, PUBREC, PUBREL, PUBCOMP | packet ID only | packet ID, reason code, properties. Short forms exist (§8) |
| SUBSCRIBE payload | requested-QoS byte | options byte: No Local, Retain As Published, Retain Handling |
| SUBACK result | 0x00, 0x01, 0x02, 0x80 | reason codes |
| DISCONNECT | client to server only; no body | both directions; reason code and properties |
| AUTH packet | none | yes (enhanced authentication, v5 §4.12) |
| Shared subscriptions (`$share`) | none | yes (v5 §4.8.2) |
| Topic aliases, Receive Maximum, Message Expiry, Subscription Identifiers, User Properties, request/response | none | yes |
| Will | topic, message, QoS, retain | plus Will properties and Will Delay Interval |
| Error handling | close the connection | send DISCONNECT with a reason code, then close (v5 §4.13) |

Consequence: one internal packet ADT. Version-specific fields are fixed by the codec for the chosen version, so 3.1.1 never encodes properties and 5.0 never emits a 3.1.1 return code.

## 5. Behaviour the engine implements

### 5.1 Connection

- The first packet sent is CONNECT. Send nothing else until CONNACK arrives, except AUTH on 5.0. This is stricter than v3 §3.1.4 pipelining and avoids the conflict with v5 MQTT-3.1.2-30.
- On CONNACK with a non-zero code, close. A non-zero code forces Session Present to 0 (v5 MQTT-3.2.2-6; v3 §3.2.2.3).
- **Session Present = 1 with no persistent local state → close** (v5 MQTT-3.2.2-4; v3 §3.2.2.2).
- Session Present = 0 with local state → discard that state (v5 MQTT-3.2.2-5).
- Session Present = 1 and the session is resumed → resend unacknowledged messages in their original order, with their original packet IDs: PUBLISH with DUP=1 for QoS 1 messages awaiting PUBACK and for QoS 2 messages awaiting PUBREC, and PUBREL for QoS 2 messages awaiting PUBCOMP (v5 MQTT-4.4.0-1; v3 §4.4). No other retransmission, ever.
- Keep-alive: send PINGREQ after keepAlive seconds without sending any packet. A keep-alive value in CONNACK overrides the client's (v5 MQTT-3.1.2-21). Close if PINGRESP does not arrive within a configurable timeout (the specs say "reasonable amount of time", so this is a policy value).
- DISCONNECT from the server with 0x8E (session taken over) → close.

### 5.2 Publishing

- **QoS 0:** send once, DUP=0, no packet ID.
- **QoS 1:** allocate an unused packet ID; the ID is free after PUBACK (v3 §4.3.2; v5 MQTT-2.2.1-2 and §4.3.2).
- **QoS 2 outbound:** PUBLISH, then PUBREC, then PUBREL, then PUBCOMP. **Never resend the PUBLISH after PUBREL has been sent** (v3 §4.3.3 line 1286; v5 §4.3.3). On 5.0, a PUBREC with reason ≥ 0x80 ends the message (v5 §4.3.3).
- **QoS 2 inbound:** a PUBLISH whose ID is already pending gets PUBREC again and is not delivered a second time. PUBREL gets PUBCOMP; the ID is free after PUBCOMP (v3 §4.3.3; v5 §4.3.3).
- DUP is 1 only on redelivery and 0 for QoS 0 (v3 §3.3.1.1; v5 MQTT-3.3.1-1 to -3). It is never copied from an inbound packet.
- **Acknowledgement order:** PUBACK, PUBREC, PUBREL and PUBCOMP go out in the order the matching packets were received (v3 §4.6; v5 §4.6). The engine emits them in that order, the writer is FIFO, and when the delivery queue is full the reader stops reading. Order is therefore preserved, and back-pressure reaches the socket.
- **Receive Maximum (v5 §4.9, §3.3.4):** never have more unacknowledged QoS 1 and QoS 2 PUBLISHes than the server's Receive Maximum. Extra user publishes wait in a queue. Non-PUBLISH packets are never delayed by the quota (v5 MQTT-4.9.0-3). The quota is per connection, not session state.
- **Maximum Packet Size:** a packet larger than the server's maximum is refused locally and the caller gets an error. Nothing is sent.
- **Topic aliases (v5 §3.3.2.3.4):** outbound aliases are limited to the server's Topic Alias Maximum. The mapping is cleared on every new connection (v5 MQTT-3.3.2-8).
- **Message Expiry (v5 §3.3.2.3.3):** send the remaining lifetime. Do not expire a QoS 2 message once its PUBLISH has been sent (v5 MQTT-4.3.3-7).

### 5.3 Subscribing

- Validate filters locally before sending (§4.7, §4.8): `+` and `#` placement; `$share/{name}/{filter}` syntax with a non-empty name that has no `/`, `+` or `#`; no shared subscription with No Local (v5 MQTT-3.8.3-4); Retain Handling values other than 0 to 2 are invalid; reserved option bits must be 0.
- SUBACK is matched by packet ID and returns one result per filter, in order. 3.1.1 codes are 0x00, 0x01, 0x02 and 0x80. Delivery QoS is the minimum of the published QoS and the granted QoS (v3 §3.8.4; v5 MQTT-3.8.4-8).
- Subscription Identifiers (5.0) are assigned by the client and returned on matching PUBLISHes.
- UNSUBACK is matched by packet ID. It always arrives for a valid UNSUBSCRIBE (v3 §3.10.4; v5 MQTT-3.10.4-1).

### 5.4 Receiving

- Inbound topic alias: alias 0, or an alias above our Topic Alias Maximum → DISCONNECT 0x94. An unknown alias with an empty topic name → DISCONNECT 0x82 (v5 §3.3.4).
- Inbound packet larger than our Maximum Packet Size → DISCONNECT 0x95 and close (5.0).
- Payload Format Indicator validation is off by default and controlled by a config value (v5 §3.3.2.3.2).

### 5.5 Errors

- **5.0:** Malformed Packet (0x81) and Protocol Error (0x82) send DISCONNECT with that code, then close. The spec requires this of servers (v5 MQTT-4.13.1-1). The client does it too, and the spec's client rule is SHOULD.
- **3.1.1:** close the connection (v3 §4.8).
- A transient error closes only that connection. A persistent session survives it (v3 §4.8; v5 §4.13).
- After sending DISCONNECT, send nothing else and close (v3 MQTT-3.14.4; v5 MQTT-3.14.4-1, -2).

### 5.6 Limits the code must enforce

| Item | Value | Source |
|---|---|---|
| Packet identifier | 1 to 65535 | v3 §2.3.1; v5 §2.2.1 |
| Remaining Length | 1 to 4 bytes, max 268,435,455 | v3 §2.2.3; v5 §1.5.5 |
| UTF-8 string prefix | 2 bytes, max 65,535 bytes | v3 §1.5.3; v5 §1.5.4 |
| Topic name and filter | at least 1 character, no U+0000, max 65,535 bytes, case-sensitive | v3 §4.7.3; v5 MQTT-4.7.3-1 to -4 |
| ClientId | 1 to 23 bytes from `[0-9A-Za-z]` must be accepted by a server | v3 §3.1.3.1 |
| Subscription Identifier | 1 to 268,435,455 | v5 §3.8.2.1.2 |
| Keep Alive | 0 to 65,535 seconds; 0 disables | v3 §3.1.2.10; v5 §3.1.2.10 |
| Receive Maximum | default 65,535; 0 is a Protocol Error | v5 §3.1.2.11.3 |
| Maximum Packet Size | no limit by default; 0 is a Protocol Error | v5 §3.1.2.11.4 |
| Session Expiry Interval | default 0; `0xFFFFFFFF` means never expires | v5 §3.1.2.11.2 |

## 6. Phased roadmap

Each phase ends with an exit check. Later phases do not start until the earlier exit checks pass.

**Phase 0: Hygiene and decisions**
- Accept or change §2.
- Update the cabal `description` and the `flake.nix` description. Both still say "MQTT 5.0 only".
- Fix the stale `.stylish-haskell.yaml` header, which documents `stylish-haskell --check`. Version 0.15.1.0 does not have that option. The `columns` comment is also stale.
- Start `CHANGELOG.md`.
- Exit: decisions recorded; `nix develop --command cabal build all` works on the new layout.

**Phase 1: Types**
- Packet ADT for all packet types in both versions.
- Validated newtypes: `TopicName`, `TopicFilter`, `SharedFilter`, `ClientId`, `PacketId`, `Payload`. Smart constructors return `Either`.
- `QoS`, `ProtocolVersion`, `Message`, `Properties` (one field per property identifier), reason codes and 3.1.1 return codes.
- Exit: compiles under the existing `-Wall` and `-Wunused-packages` settings. Constructor tests pass.

**Phase 2: Codec**
- Variable Byte Integer, UTF-8 strings (rejecting U+0000 and surrogates), binary data, string pairs.
- Property codecs, table-driven from the property list in v5 §2.2.2.2. Duplicates are a Protocol Error except User Property and Subscription Identifier, which may repeat.
- Encode and decode for every packet in both versions, including the 5.0 short forms (§8).
- Incremental decoder: feed bytes, get `NeedMore`, `Packet`, or an error with the code it maps to.
- Exit: golden vectors from both specs' examples; round-trip property tests; the decoder gives the same result when fed one byte at a time; each malformed case returns the error class the spec names (Malformed or Protocol Error).

**Phase 3: Topics**
- Name and filter validation, matching, `$share` parsing.
- Exit: property tests check matching against a naive reference matcher. Spec examples pass, including `sport/#` matching `sport`, `sport/+` not matching `sport`, and `#`/`+` not matching `$`-topics (v3 §4.7.1–4.7.2; v5 §4.7.1–4.7.2).

**Phase 4: Engine, MQTT 3.1.1**
- Connect, QoS 0 to 2 publish, subscribe, unsubscribe, ping and keep-alive, session handling. 3.1.1 first, because it is smaller and the 5.0 differences then sit on a working base.
- Exit: model-based tests drive random event sequences through `step` and check invariants: packet IDs unique among in-flight messages; no PUBLISH resent after PUBREL; acknowledgements in receive order; DUP rules; no packet sent before CONNACK.

**Phase 5: Runtime client, MQTT 3.1.1**
- Reader, writer and engine threads; command queue; `Transport` record; TCP transport.
- Exit: integration tests against Mosquitto in 3.1.1 mode. Cover connect, QoS 0 to 2 pub/sub, retained messages, Will on abnormal disconnect, keep-alive ping, and session resume after a forced disconnect with `clean_session=false`.

**Phase 6: MQTT 5.0**
- CONNECT and CONNACK properties; reason codes; Clean Start and Session Expiry; Receive Maximum flow control; topic aliases; Message Expiry; Subscription Identifiers; shared subscriptions; request and response information; AUTH through a user callback; server redirection surfaced as a result without automatic follow.
- Exit: integration tests against Mosquitto in 5.0 mode, with the same suite as Phase 5 plus flow control and alias cases.

**Phase 7: TLS and other transports**
- `tls` transport behind a cabal flag, with hostname checking. Chapter 5 (security) is non-normative in both specs, so hostname checking is a library policy choice, not a conformance requirement.
- WebSocket transport (v3 §6, v5 §6) if still wanted.
- Exit: integration test over TLS with a generated certificate.

**Phase 8: Conformance and release**
- Build the traceability table (§7).
- Haddock for every exported item, README examples, CHANGELOG.
- Exit: every client-applicable tag has a test or a documented reason it is not testable. Version 0.1.0.0 is tagged.

## 7. Testing and conformance

- **Unit tests:** codec golden vectors, property tests for the codec, topic matcher and quota arithmetic.
- **Engine model tests:** most of the conformance coverage sits here. These are pure, fast and deterministic, and they run in `cabal test`.
- **Fault injection:** one-byte chunks, truncated frames, oversized packets, and reordered acknowledgements.
- **Integration tests:** run against Mosquitto, which supports both protocol versions. Mosquitto is needed in the dev shell (`mosquitto` in nixpkgs; to verify). Put integration tests in their own test-suite, gated by an environment variable. Keep them out of `nix flake check`, because `checks` builds the package and runs its test suite inside the Nix build.
- **Benchmarks:** encode and decode throughput in `bench/`. Adding `criterion` is optional.
- **Traceability:** a script extracts the Appendix B tags from both specs and normalises them. The spec has inconsistent spellings, for example `MQTT-3-8.3-4` and `MQTT-3.3.1.-1` in 3.1.1, and `MQTT-4.2-1` versus `MQTT-4.2.0-1` in 5.0. The output is `docs/conformance.md`: each client-applicable tag maps to a test, or to a reason it is not testable. The 5.0 Appendix B has about 250 distinct tags.

## 8. Spec ambiguities and chosen behaviour

| Issue | Source | Decision |
|---|---|---|
| PUBACK and related short forms: Remaining Length 2 means success with no properties; 3 means a reason code with no properties | v5 §3.4.2.1, same pattern in §3.5 to §3.7 | Parse both forms. Always emit the full form |
| Malformed topic filter from the user | v5 §3.9.3 defines 0x8F only as "correctly formed but not allowed" | Reject locally before sending. A 0x8F from the server is passed through as a result |
| Table 3-10 marks 0x9A and 0x9B as server-only, but the text has the client using them | v5 §3.14.2.1, §3.3.1.3, §3.3.4 | Accept these codes from either side |
| PUBREL for an unknown packet ID | v5 MQTT-4.3.3-11; v5 §3.6.2.1 | Always answer PUBCOMP. On 5.0 use reason 0x92 (Packet Identifier not found) if Table 2-6 allows it on PUBCOMP. Verify before implementing |
| Session Present = 1 when the client asked for a clean session | v5 MQTT-3.2.2-4; v3 §3.2.2.2 | Close, as in §5.1 |
| Non-minimal Variable Byte Integer on receive | v5 MQTT-1.5.5-1 requires minimal encoding on send. The spec does not say what a receiver does | Treat as Malformed. Strict is the safer default |
| Control characters U+0001 to U+001F, U+007F to U+009F, and non-characters | v3 §1.5.3 says they may cause a close. v5 §1.5.4 and §5.4.9 say a receiver should tolerate them | Tolerate. Add a strict option later |
| Shared subscription `$share/g/#` and `$`-topics | v5 §4.7.2 and §4.8.2 imply `$share` and the group name are ignored for matching. That inference is not stated | Follow the literal reading. Confirm against Mosquitto before writing the test |
| Will publication timing | v3 §3.1.2.5 says MUST publish on close, but SHOULD publish promptly and MAY defer after a server failure | Client-side nothing changes. Server rule, out of scope |
| Session Expiry Interval and Will Delay Interval "need not be atomic" | v5 §3.1.3.2.2, §3.1.2.11.2 | Server rule, out of scope |
| Undefined timeouts for CONNECT, CONNACK and PINGRESP | v3 §3.1.4 and §3.2; v5 §3.1.4 and §3.2.2 | Configurable, with defaults documented |
| Payload Format Indicator validation | v5 §3.3.2.3.2 makes validation optional | Off by default; configurable |

## 9. Known repository issues

- `mqtt-haskell.cabal` and `flake.nix` descriptions say MQTT 5.0 only.
- `src/Network/MQTT.hs` exports nothing. `test/Main.hs` and `bench/Main.hs` are placeholders.
- `.stylish-haskell.yaml`: the header documents `--check`, which 0.15.1.0 does not have. The `columns` comment is stale.
- `CHANGELOG.md` is empty.
- `docs/mqtt-v3.1.1-specification.md`: the working copy differs from the committed version in `c6f349b`. The working copy has the corrected heading promotion (37 sub-section headings added) and preserved table indentation. Commit when ready. `git checkout -- docs/mqtt-v3.1.1-specification.md` restores the committed copy.
- The dev shell, `nix develop --command cabal new-test` and a full `nix build` have not been run on the current layout.

## 10. Out of scope for v1

- Broker or server implementation.
- Automatic reconnect with backoff. Session state already survives a disconnect, so this can be added after Phase 5.
- Automatic following of server redirection.
- Storing pending QoS 0 messages across reconnects. The spec makes this optional for the server, and the client does not need it.
- A publish path that bypasses the engine. Every outbound packet goes through `step`.
