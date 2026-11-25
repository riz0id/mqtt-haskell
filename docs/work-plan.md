# mqtt-haskell work plan

Companion to `docs/implementation-plan.md`. It splits the remaining work into work packages (WPs), gives each one owned files, and orders them into waves for subagents. The decisions in §3 were settled on 2026-11-24, and Wave 0 is starting. Where this file and `implementation-plan.md` disagree, this file wins until the §2 fixes are applied to that plan.

Repo state checked 2026-11-24: 28 library modules, all with explicit export lists. The modules hold types only. `cabal build all` passes. `Network.MQTT`, `Network.MQTT.Topic`, `test/Main.hs` and `bench/Main.hs` are placeholders.

## 1. Status by phase

| Phase | State | What is left |
|---|---|---|
| 0 Hygiene | In progress (Wave 0) | Cabal and flake descriptions still say "MQTT 5.0 only". `.stylish-haskell.yaml` header and `columns` comment are stale. `CHANGELOG.md` is empty. The §2 fixes are not yet applied to `implementation-plan.md` |
| 1 Types | Mostly done | Smart constructors returning `Either` for TopicName, TopicFilter, SharedFilter, ClientId, PacketId. The Payload decision. Named reason-code values if `ReasonCode.hs` has none |
| 2 Codec | Not started | `Codec.hs` holds only `ErrorClass`, `DecodeError` and `DecodeResult`. No encoding or decoding |
| 3 Topics | Not started | `Topic.hs` is empty |
| 4 Engine 3.1.1 | Not started | `Engine.hs` holds state types. `step` does not exist |
| 5 Runtime 3.1.1 | Not started | `Client.hs` holds the `Client` record, `Command` and `Input`. No threads, no public functions |
| 6 Engine 5.0 | Not started | |
| 7 TLS, WebSocket | Not started | |
| 8 Release | Not started | |

## 2. Review of `docs/implementation-plan.md`

These need fixing in the plan. I have not edited it.

1. **Import cycle (§3, lines 34–35).** The plan puts `Command` and `Input` in `Client`. `step` takes `Input` (§3, line 76), so `Engine` must import `Client`. The runtime calls `step`, so `Client` must import `Engine`. Fix: move both types to `Network.MQTT.Engine.Input` (D1).
2. **No Transport module (§3, line 30).** The text says "Only `Client` and `Transport` do IO". No `Transport` module exists. The record lives in `Client.ConnectOptions`. Resolved by D2: `Client` is the only module that does IO. It uses `network` and `tls` for the socket and TLS work.
3. **Status line (line 3) is stale.** It says the repo "still contains the skeleton".
4. **Constructors are exported (§6 Phase 1, line 174).** Phase 1 asks for smart constructors. `TopicName`, `ClientId` and `PacketId` export their constructors with `(..)`. D3 keeps it that way, because hiding constructors is an anti-pattern. The smart constructors are the validated path. The encoder also rejects invalid values, so a caller who builds one directly cannot put it on the wire.
5. **Payload is listed as validated (§6 Phase 1, line 174).** The spec sets no content rule for payloads. Only the Remaining Length cap applies, and the codec enforces it (D4).
6. **Where validation lives (§3, line 54, against §6 Phase 3).** §3 gives "name and filter validation" to `Topic`. Smart constructors need the constructor in the same module as the type. D3 resolves this: validation goes with the types, and `Topic` keeps matching and `$share` parsing.
7. **Phase 2 has no module layout and no error type for encoding.** §5 below fixes the signatures. D5 decides the layout.
8. **Phase 4 exit says "no packet sent before CONNACK".** That is correct for 3.1.1. Phase 6's exit must allow AUTH on 5.0, as §5.1 already says.
9. **No public API.** No signatures are given for connect, publish, subscribe, unsubscribe, receive or disconnect. Phase 5 integration tests need them. §5 proposes them (D6).
10. **Topic matching has no caller in the client.** The client does not route messages. Matching is used only by tests unless it is exported as a public helper. Default: export it. A public re-export also counts as an importer for the one-importer rule.
11. **§9, first bullet on the 3.1.1 spec working copy may be stale.** Git status was clean at session start. Check, then delete the bullet if it is resolved.
12. **One-importer rule: withdrawn (D5).** The rule was an earlier refactor instruction, not a rule for this work. Nothing in this plan depends on it.

## 3. Decisions

Each one has a default, and the plan uses that default if you do not answer. "Blocks" names the WPs the default affects.

| ID | Question | Default in this plan | Blocks |
|---|---|---|---|
| G0 | Accept or change §2 of the implementation plan. Phase 0 cannot close until this is done. | Accepted, with D2, D3 and D5 changed. The §2 fixes still need to be applied to `implementation-plan.md` | All waves |
| D1 | Move `Command` and `Input` from `Client.hs` to a new `Engine/Input.hs`. This removes the cycle. | Move (confirmed) | WP-07, before WP-08 |
| D2 | Transport: a separate module, or part of `Client`? Your answer: reuse mature libraries for TCP and TLS, and keep `Client.hs` otherwise. | Decided. No Transport module. TCP uses `network`. TLS uses `tls`, with `x509-system` for the default trust store. `Client.hs` holds the glue and is the only IO module. Correct §3 to say so | WP-12, WP-21 |
| D3 | Hide the constructors of TopicName, TopicFilter (and SharedFilter), ClientId and PacketId, so that smart constructors are the only way to build them. | Decided: no. Your answer is "never hide constructors. Hiding constructors is an anti-pattern." Constructors stay exported, and smart constructors sit beside them. Validation lives in each type's module, and `Topic.hs` holds matching and `$share` parsing. WP-01 adds smart constructors to `TopicName.hs` and `SubscriptionFilter.hs`, which you wrote. The integrator shows you that diff before it lands | WP-01 |
| D4 | Payload: no validation. | Plain newtype. Remove it from the Phase 1 validated list. Not answered, so the default applies | WP-01 |
| D5 | Codec layout. Your answer: the one-importer rule was a refactor command, not a strict rule, and no longer applies. | Withdrawn. Split `Codec` by layer: `Codec/Error.hs`, `Codec/Primitive.hs`, `Codec/Property.hs`, `Codec/Packet.hs`, with `Codec.hs` as the façade (§8). Each file has one owner at a time | WP-02 to WP-04 |
| D6 | Public API in §5. | Use the sketch in §5. Not answered, so the default applies | WP-12, WP-13 |
| D7 | WebSocket (v3 §6, v5 §6): in v1 or later? §1 says "not in v1". | Confirmed: later. WP-23 is not scheduled | WP-23 |

## 4. Rules for every subagent

Copy this section into every brief.

- **Scope.** Write only the files your WP owns (§8). If you need a change outside them, stop and report it.
- **Git.** Work in your own worktree. Do not commit, push, amend or tag. Return the worktree path and a `git diff` against the base commit. The integrator applies patches.
- **Specs.** Read only the sections your WP cites. Do not load either specification in full. Cite as `v3 §x` or `v5 §x`, and give the `[MQTT-x.y.z-n]` tag for each normative rule.
- **Behaviour.** Where the plan's §8 table covers a case, follow its row and cite it. Anything not covered goes into your report as a question. Do not decide it locally.
- **Style (user conventions).**
  - Explicit export list. Each type gets a `-- * TYPE` heading. Use `TYPE (..)` for data types and newtypes, and a bare name for type synonyms. Commas between entries, none after the last.
  - Body: before each type, a `-- TYPE ----` separator running to exactly column 80.
  - Haddock: `-- ^` on the line below each field or constructor. The record constructor has the type's name. Newtypes use a record projection (`getX`).
  - No `Types.hs`. Define a type in the module it belongs to.
  - Constructors stay exported. Never hide a constructor to force use of a smart constructor (D3).
- **Quality.** `nix develop --command cabal build all` and `nix develop --command cabal test` with no warnings. `stylish-haskell` and `hlint` clean on the files you touch. Dependencies go into the cabal file only through the integrator.
- **Report (250 words or fewer).** Files changed. Commands run, with exact results. Spec tags covered. Deviations from §5. Open questions. Anything that did not run, and why.

## 5. Frozen contracts

Frozen before Wave 1. A change after freezing goes through the integrator.

```haskell
-- WP-01: value types. Constructors stay exported (D3). The smart constructors
-- are the validated path.
mkTopicName    :: Text -> Either TopicNameError TopicName
mkTopicFilter  :: Text -> Either TopicFilterError TopicFilter
mkSharedFilter :: Text -> TopicFilter -> Either SharedFilterError SharedFilter
mkClientId     :: Text -> Either ClientIdError ClientId
mkPacketId     :: Word16 -> Either PacketIdError PacketId

-- WP-02 to WP-04: Network.MQTT.Codec.
encodePacket :: ProtocolVersion -> Packet -> Either EncodeError ByteString
decodePacket :: ProtocolVersion -> ByteString -> DecodeResult
-- EncodeError covers: properties in a 3.1.1 packet; a string or binary field
-- over 65,535 bytes; Remaining Length over 268,435,455; a topic name, filter or
-- client identifier that breaks its WP-01 rule; a packet identifier of 0.
-- decodePacket returns NeedMore for an incomplete packet. Decoded carries the
-- bytes after the packet, so the runtime keeps the rest of the buffer.

-- WP-06: Network.MQTT.Topic.
matches :: TopicFilter -> TopicName -> Bool
parseSubscriptionFilter :: Text -> Either SubscriptionFilterError SubscriptionFilter

-- WP-08 to WP-10: Network.MQTT.Engine and Network.MQTT.Engine.Input.
newEngine :: ProtocolVersion -> Config -> Engine
step :: Config -> Input -> Engine -> (Engine, [Output])

-- WP-12: Network.MQTT.Client (D6). Return types may be refined in WP-12.
-- Names and arguments are frozen.
connect     :: ConnectOptions -> IO (Either ConnectError Client)
publish     :: Client -> Message -> IO Outcome
subscribe   :: Client -> NonEmpty Subscription -> Properties -> IO Outcome
unsubscribe :: Client -> NonEmpty SubscriptionFilter -> Properties -> IO Outcome
receive     :: Client -> IO Message
disconnect  :: Client -> IO ()

-- Already frozen: Transport, ConnectOptions, the Packet ADT, Properties,
-- Output, CloseReason, Config.
```

WP-07 adds a stub for every function above, in the module that owns it (`error "not implemented"`, unused arguments as `_`). Any error or result type a stub needs is defined in the same module as a placeholder. The owning WP replaces the stub. That lets the test-first suites compile before the code exists.

## 6. Work packages

Model is a suggestion. Use the cheaper model for mechanical WPs, and the stronger one for WPs where the spec rules are subtle.

| WP | Scope | Depends on | Owns | Model |
|---|---|---|---|---|
| WP-00 | Hygiene and toolchain. Cabal and flake descriptions; `.stylish-haskell.yaml`; `CHANGELOG.md`. Confirm `mosquitto`, `tasty`, `tasty-quickcheck`, `network`, `tls` and `x509-system` are available in the dev shell. Add the test harness (`test/Main.hs` runs a tasty tree) | G0 | `mqtt-haskell.cabal`, `flake.nix`, `.stylish-haskell.yaml`, `CHANGELOG.md`, `test/Main.hs` | haiku |
| WP-01 | Smart constructors for TopicName, TopicFilter, SharedFilter, ClientId, PacketId. Named reason-code values if missing | G0, D3, D4 | `TopicName.hs`, `SubscriptionFilter.hs`, `ClientId.hs`, `PacketId.hs`, `ReasonCode.hs` | sonnet |
| WP-02 | Codec error types (moved from `Codec.hs`) and primitives: Variable Byte Integer, UTF-8 strings, binary data, string pairs, Remaining Length | G0 | `Codec/Error.hs`, `Codec/Primitive.hs` (new) | sonnet |
| WP-03 | Property codec from the v5 §2.2.2.2 list. Duplicates are a Protocol Error except User Property and Subscription Identifier. Per-packet allowed sets | WP-02 | `Codec/Property.hs` (new) | sonnet |
| WP-04 | Packet codecs, both versions, all 14 types. Encodes full forms and decodes short forms. Fixed-header flag checks. `encodePacket`, `decodePacket`, `EncodeError` | WP-01, WP-03 | `Codec/Error.hs` (EncodeError), `Codec/Packet.hs` (new), `Codec.hs` (façade) | opus |
| WP-05 | Codec tests, written first. Golden vectors from spec examples, round trips, one-byte-at-a-time equivalence, malformed cases classed as Malformed or Protocol Error | §5 frozen | `test/Codec/*` | sonnet |
| WP-06 | Topic matching, `$share` parsing, and a naive reference matcher for property tests | WP-01 | `Topic.hs`, `test/Topic/*` | sonnet |
| WP-07 | Move `Command` and `Input` to `Engine/Input.hs`. Add the §5 stubs in each owning module. Integrator adds the new module to cabal | G0, D1 | `Client.hs`, `Engine/Input.hs` (new). Stub edits only in `Codec.hs`, `Topic.hs`, `TopicName.hs`, `SubscriptionFilter.hs`, `ClientId.hs`, `PacketId.hs`, `Engine.hs` | haiku |
| WP-08 | Engine core 3.1.1: lifecycle, CONNECT and CONNACK, Session Present rules, keep-alive, PINGREQ and PINGRESP, ping timeout | WP-04, WP-07 | `Engine.hs` | opus |
| WP-09 | Engine publish 3.1.1: QoS 0, 1 and 2 in both directions, packet ID allocation, DUP rules, acknowledgement order, `Enqueued` | WP-08 | `Engine.hs` | opus |
| WP-10 | Engine subscribe and unsubscribe 3.1.1, and session resume | WP-09 | `Engine.hs` | opus |
| WP-11 | Model tests, written first. Random event sequences through `step`, checking the invariants in §6 Phase 4 | §5 frozen | `test/Engine/*` | opus |
| WP-12 | Runtime and public API. TCP transport through `network`, reader, writer, engine thread, delivery queue, the §5 functions | WP-10, D6 | `Client.hs` | opus |
| WP-13 | Integration suite 3.1.1 against Mosquitto, gated by an environment variable. Written first from the §5 API, run after WP-12 | §5 frozen | `test/Integration/*`; integrator adds the stanza | sonnet |
| WP-14 | Conformance review of WP-04 and WP-08 to WP-10. Read-only, fresh agent, given the diff and the tag list, not our conclusions | WP-10 | none (report only) | opus |
| WP-15 | 5.0 CONNECT and CONNACK: properties, reason codes, Clean Start and Session Expiry mapping, Request Response Information, server 0x8E close, Assigned Client Identifier | Phase 5 done | `Engine.hs`, `Client/ConnectOptions.hs` | opus |
| WP-16 | 5.0 flow control: Receive Maximum quota and waiting queue; Maximum Packet Size both ways | WP-15 | `Engine.hs` | opus |
| WP-17 | 5.0 topic aliases in both directions, with their error codes | WP-15 | `Engine.hs` | opus |
| WP-18 | 5.0 subscriptions: Subscription Identifiers, shared subscriptions, No Local, Retain Handling, SUBACK reason codes, 0x8F passed through | WP-15 | `Engine.hs` | opus |
| WP-19 | 5.0 Message Expiry; AUTH through `AuthHandler`, including AUTH before CONNACK; server redirection surfaced without following | WP-15 | `Engine.hs`, `Client.hs` | opus |
| WP-20 | 5.0 tests: model tests for quota, aliases and reconnect; integration suite in 5.0 mode | WP-19 | `test/*` | sonnet |
| WP-21 | TLS transport through the `tls` package, behind a cabal flag, with hostname checking. The trust store comes from `x509-system` | WP-12 | `Client.hs` (TLS part), flag via integrator | opus |
| WP-22 | TLS integration test with a generated certificate | WP-21 | `test/Integration/*` | sonnet |
| WP-23 | WebSocket transport. Only if D7 says so | WP-21, D7 | TBD | opus |
| WP-24 | Traceability: extract Appendix B tags from both specs, normalise the spellings (§7), draft `docs/conformance.md`. Written as a `runghc` script so no new toolchain is needed | G0 | `scripts/traceability.hs`, `docs/conformance.md` | sonnet |
| WP-25 | Release: map each client-applicable tag to a test or a reason, haddock on every exported item, README examples, CHANGELOG for 0.1.0.0 | all | `README.md`, `CHANGELOG.md`, `docs/conformance.md`, source haddocks | sonnet |

Notes on specific WPs:

- **WP-00.** Confirm each dependency builds in the dev shell before anything depends on it. If `mosquitto` is missing from nixpkgs, WP-13 and WP-20 wait. Everything else continues.
- **WP-01.** Rules from §5.6: topic names and filters are non-empty, have no U+0000, are at most 65,535 bytes, and have valid wildcard placement. SharedFilter's group is non-empty, with no `/`, `+` or `#`. PacketId is 1 to 65,535. ClientId accepts any UTF-8 up to 65,535 bytes. The 23-byte rule in v3 §3.1.3.1 is a server requirement, so the client type stays permissive and the haddock says so.
- **WP-02.** Reject non-minimal Variable Byte Integers as Malformed (§8). Reject U+0000 in UTF-8 strings. Tolerate control characters (§8). Remaining Length is 1 to 4 bytes, at most 268,435,455.
- **WP-04.** The fixed-header flags are fixed per packet type, and PUBLISH flags carry DUP, QoS and RETAIN. QoS bits 0b11 are malformed. SUBSCRIBE options: reserved bits must be 0 and Retain Handling 3 is invalid (§5.3). In 3.1.1, a packet with properties is an `EncodeError`. The encoder also rejects a topic name, filter, client identifier or packet identifier that breaks its WP-01 rule. Short forms (§8) are decoded only. This is the critical path.
- **WP-05.** Take golden vectors from the spec examples. If a packet has no example, hand-build the vector from the bit layout and say so in the report. The one-byte-at-a-time test asserts `NeedMore` at every prefix, then `Decoded` at the full length.
- **WP-06.** `sport/#` matches `sport`. `sport/+` does not. Wildcards do not match `$`-topics at the first level (v3 §4.7.1–4.7.2; v5 §4.7.1–4.7.2). Follow the literal reading for `$share` (§8).
- **WP-08 to WP-10.** Work in the order of §5.1, §5.2 and §5.3. The Session Present rules and the resend rule come from §5.1. Retransmit only what §5.1 names, and never resend a PUBLISH after PUBREL (§5.2).
- **WP-12.** The reader stops reading when the delivery queue is full. That is how back-pressure reaches the socket (§5.2). Nothing else in the runtime holds protocol state.
- **WP-14.** A fresh reviewer gets the diff, the tag list and this plan's §5 contracts. It does not get the author's reasoning. It reports tags with no test, and behaviour that contradicts §8.
- **WP-15 to WP-19.** These all edit `Engine.hs`, so they run in order. The 5.0 AUTH exception to "no packet before CONNACK" belongs to WP-19.

## 7. Waves

```
G0 ── Wave 0   WP-00, WP-07, WP-24          no shared files, except the cabal file, which the integrator edits
      Wave 1   WP-01, WP-02                 WP-05 and WP-11 start here, test-first
      Wave 2   WP-03, WP-06                 WP-03 after WP-02; WP-06 after WP-01
               WP-13 test-first             after §5 is frozen
      Wave 3   WP-04                        after WP-01 and WP-03
      Wave 4   WP-08 -> WP-09 -> WP-10      serial, all in Engine.hs
      Wave 5   WP-12                        Client.hs; WP-14 review in parallel
      Wave 6   WP-15 -> WP-16 -> WP-17 -> WP-18 -> WP-19   serial, Engine.hs
               WP-21                        Client.hs; no file overlap with Wave 6
      Wave 7   WP-20, WP-22, WP-23 (if D7), WP-25 last
```

Critical path: WP-02, WP-03, WP-04, WP-08, WP-09, WP-10, WP-12, WP-15 through WP-19, WP-20, WP-25. Engine work is serial because it all lands in one file. Test-first WPs keep the other agents busy while that happens.

At most three agents run at once. Each builds the project, so more would contend for CPU and memory on one machine.

## 8. File ownership

| File or area | Owner | Notes |
|---|---|---|
| `mqtt-haskell.cabal`, `flake.nix`, `.stylish-haskell.yaml` | Integrator, after WP-00 | Every dependency and stanza goes through the integrator |
| `CHANGELOG.md`, `README.md` | WP-00 (start), WP-25 | |
| `src/Network/MQTT.hs` | Integrator | Re-exports each public module as it lands (D6) |
| `TopicName.hs`, `SubscriptionFilter.hs` | WP-01 | Your files. WP-01 adds smart constructors only. The integrator shows you the diff before it lands (D3) |
| `ClientId.hs`, `PacketId.hs`, `ReasonCode.hs` | WP-01 | |
| `Topic.hs` | WP-06 | |
| `Codec/Error.hs`, `Codec/Primitive.hs` | WP-02 | New. Error types move here from `Codec.hs`. WP-04 adds `EncodeError` to `Error.hs` |
| `Codec/Property.hs` | WP-03 | New |
| `Codec/Packet.hs`, `Codec.hs` | WP-04 | `Codec.hs` is the façade. It exports `encodePacket`, `decodePacket` and the error types. One owner at a time (D5) |
| `Packet*.hs`, `Property.hs`, `Message.hs`, `Subscription.hs`, `Engine/*` types | Frozen | Changes go through the integrator |
| `Engine/Input.hs` | WP-07 | New |
| `Engine.hs` | WP-08, WP-09, WP-10, then WP-15 to WP-19 | One owner at a time |
| `Client.hs` | WP-07 (move), WP-12 (runtime), WP-19 (redirection), WP-21 (TLS) | |
| `Client/ConnectOptions.hs` | WP-15 (SessionPolicy mapping), WP-21 (TLS options) | |
| `test/**` | Each test WP for its own files. Harness: WP-00 | |
| `bench/**` | Integrator | Benchmarks are optional (§7 of the plan) |
| `scripts/traceability.hs`, `docs/conformance.md` | WP-24, then WP-25 | |

## 9. Integration

1. A wave's WPs run in parallel. Each works in a worktree off the current HEAD (`isolation: "worktree"`).
2. Each agent returns its patch and its report. The integrator applies the patches in the order listed for that wave. After each one, it runs `nix develop --command cabal build all` and `nix develop --command cabal test`. It applies cabal changes that the WPs request. It removes each worktree after its patch lands, because worktrees with changes are kept.
3. The integrator never commits. You commit.
4. A wave gate must pass before the next wave starts: no warnings, and the new tests pass. A test-first WP may stay red only for the tests its report names as belonging to a later WP.
5. Review checkpoints: WP-14 runs after WP-10 and again after WP-19. Each produces a finding list. The integrator decides what to fix.

Gates per phase, from the plan's exit checks:

- **Phase 2 (WP-02 to WP-05).** Golden vectors and round-trip tests pass. One-byte equivalence holds. Each malformed case returns the class the spec names.
- **Phase 3 (WP-06).** Property tests match the reference matcher, and the spec examples pass.
- **Phase 4 (WP-08 to WP-11).** The model tests pass for all five invariants in §6 Phase 4.
- **Phase 5 (WP-12, WP-13).** The integration suite passes against Mosquitto in 3.1.1 mode. The environment variable gate is named by WP-13.
- **Phase 6 (WP-15 to WP-20).** The same integration suite passes in 5.0 mode, plus the flow-control and alias cases.
- **Phase 7 (WP-21, WP-22).** The TLS integration test passes with a generated certificate.
- **Phase 8 (WP-24, WP-25).** Every client-applicable tag has a test or a documented reason. You tag 0.1.0.0.

## 10. Risks

- **Engine.hs is serial.** Test-first WPs and the frozen §5 contracts keep the other agents busy. The critical path stays long.
- **Codec layers.** The split by layer (D5) lets WP-02 and WP-03 touch different files. They still depend on each other's API, so their order stays.
- **Spec ambiguity.** §8 decides behaviour. An agent that meets a case not in §8 reports it. It does not decide it.
- **Style drift.** The §4 block is in every brief. The integrator reads each diff before applying it.
- **Your files.** WP-01 adds smart constructors to `TopicName.hs` and `SubscriptionFilter.hs`. The integrator shows you the diff before it lands.
- **Mosquitto availability.** Checked in WP-00. If it is missing, Phase 5 and Phase 6 integration testing waits. The unit and model tests do not.
