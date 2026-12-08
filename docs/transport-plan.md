# mqtt-haskell transport plan: TLS and WebSocket

Companion to `docs/implementation-plan.md` (Phase 7, §3 and §5) and `docs/work-plan.md` (D2, D7, WP-21 to WP-23). This plan replaces WP-21 to WP-23. Scope: TLS and WebSocket transports, built only from `tls`, `crypton-connection` and `websockets`, plus `network`, which TCP already uses. The engine, the codec and `ConnectOptions` do not change.

Repo state checked 2026-11-26. Library facts come from the downloaded sources of `tls` 2.4.11, `crypton-connection` 0.4.6 and `websockets` 0.13.0.0.

## 1. Summary

- Both transports are adapters that produce the existing byte-level `Transport` record (`ConnectOptions.hs`: `transportSend`, `transportRecv`, `transportClose`). Nothing above `Transport` changes.
- **`connection` is not used.** Its latest release, 0.3.1, pins `tls` below 1.7, and `crypton-connection` requires `tls` 2.3 to 2.5. The two cannot share a build. `crypton-connection` is the maintained fork with the same API, so it replaces `connection`. This deviates from the requested library list, and decision T1 asks you to confirm it.
- Several behaviours are known only from reading source. Wave 0 is a spike (WT-00) that answers the questions in §5 before any adapter is written.
- The gates cannot pass until the existing test suite compiles again (prerequisite P-0, §6).

## 2. What the libraries provide (verified)

| Library | Used for | Verified facts |
|---|---|---|
| `tls` 2.4.11 | TLS settings for power users (`TLS.ClientParams`) | `defaultParamsClient` builds client parameters from the host name. `crypton-connection` requires `tls` ≥2.3 and <2.5 |
| `crypton-connection` 0.4.6 | TLS over an existing socket, as a byte connection | `connectFromSocket` takes a socket. `connectionGet conn n` returns up to *n* bytes as soon as data arrives. At end of input it returns empty once, then throws an EOF error on later calls. `connectionPut`, `connectionClose`. `initConnectionContext` loads the system certificate store. `TLSSettingsSimple` (validation on by default) and `TLSSettings TLS.ClientParams` |
| `websockets` 0.13.0.0 | WebSocket framing and the client upgrade | Exposed: `makeStream` (receive gives `Maybe ByteString`, send takes `Maybe BL.ByteString`), `newClientConnection stream host path opts headers`, `streamToClientConnection`, `createRequest`, `sendBinaryData`, `receiveDataMessage`, `sendClose`. Pings are answered inside `receive`. `finishResponse` checks status 101 and `Sec-WebSocket-Accept`, and its own comment says it does not check the subprotocol. `Http` and `Hybi13` are not exposed, so the request and response heads cannot be encoded or decoded from outside the library |
| `network` (existing) | TCP socket for both transports | Unchanged |

Not used: `wuss` (outside the list, and it opens its own socket), `connection` (see §1), and `x509-system` (the trust store comes from `crypton-connection`, see T2).

## 3. Decisions

Each has a default. Work starts from the defaults unless you change them before Wave 0.

| ID | Question | Default | Blocks |
|---|---|---|---|
| T1 | TLS library: `connection` or `crypton-connection`? | `crypton-connection`. `connection` 0.3.1 pins `tls` <1.7 and cannot coexist with `tls` 2.x | WT-01 |
| T2 | Trust store. D2 named `x509-system` directly | `crypton-connection`'s system store, which comes in through `crypton-x509-system` as a transitive dependency. No direct dependency on `x509-system` | WT-02 |
| T3 | Where the adapters live. D2 keeps glue in `Client.hs` | `Client.hs`, as D2 says. It grows by about 200 lines (683 now). Revisit D2 if it passes about 900 | WT-02, WT-03 |
| T4 | Public TLS type | Re-export `crypton-connection`'s `TLSSettings`. Power users get `TLSSettings ClientParams`, and simple users get `TLSSettingsSimple` | WT-04 |
| T5 | Subprotocol check. `websockets` does not check it | Read the raw 101 response through a sniffing stream and require `Sec-WebSocket-Protocol: mqtt` (MQTT-6.0.0-4). Alternative: accept any subprotocol and lose that check | WT-03 |
| T6 | Cabal flags | Two flags, `tls` and `websocket`, both on by default. Turning one off removes its dependencies | WT-01 |
| T7 | WebSocket timing. D7 says later, and WP-23 is not scheduled | **This plan schedules WebSocket now**, as requested. Confirm, because it changes D7 | WT-03 |
| T8 | TLS context | `initConnectionContext` per connection. Share one context only if SQ-9 shows the cost matters | WT-02 |
| T9 | Handshake timeouts | Arguments to the two constructors, in nanoseconds, with 0 meaning 30 s, as `optionsPingTimeout` does. `ConnectOptions` does not change | WT-02, WT-03 |

## 4. Frozen contracts (propose; freeze before Wave 1)

```haskell
-- WT-02: Network.MQTT.Client (exported from Network.MQTT).
-- Opens the socket with network, then runs the TLS handshake through connectFromSocket.
tlsTransport :: TLSSettings -> Word64 -> HostName -> ServiceName -> IO (Either IOError Transport)

-- WT-03: Network.MQTT.Client. Upgrades an existing byte transport to WebSocket.
websocketOver :: WebSocketOptions -> Transport -> IO (Either IOError Transport)

data WebSocketOptions = WebSocketOptions
  { webSocketHost :: String
    -- ^ Host header value; include ":port" when the port is not the default
  , webSocketPath :: String
    -- ^ request target; the URI has no effect on MQTT (v5 §6)
  , webSocketHeaders :: Headers
    -- ^ extra request headers, such as Authorization; the subprotocol header is added by us
  , webSocketHandshakeTimeout :: Word64
    -- ^ nanoseconds; 0 selects 30 s
  }
```

Rules that apply to both constructors:

- On failure they return `Left` and close anything they opened.
- `transportRecv` returns empty at end of stream. For WebSocket that is a close frame, or end of the lower transport.
- `transportClose` is idempotent. The adapter guards it with an `IORef`, whatever the library does.
- A non-binary WebSocket frame closes the connection and makes `transportRecv` fail (MQTT-6.0.0-1).
- A WebSocket message can hold several or part of one MQTT packet, so the adapter keeps a buffer and never assumes packet boundaries (MQTT-6.0.0-2).

Layering, which is the reason for the `Transport` design:

```haskell
-- wss: WebSocket over TLS over TCP
tlsTransport tls 0 host "443" >>= either (pure . Left) (websocketOver ws)
```

## 5. Spike (WT-00)

Throwaway code in the scratchpad, not merged. Each question gets a pass or fail, and each failure changes a decision or a work package. The findings go into a section of this document.

| ID | Question | Pass criterion | Answers |
|---|---|---|---|
| SQ-1 | Does `TLSSettingsSimple` reject a wrong host name and an untrusted CA? | Both fail the handshake. Test against a local TLS server, and against Mosquitto | WT-02 |
| SQ-2 | Is SNI sent? `settingUseServerName` is marked "Not Implemented Yet" in the source | ClientHello carries the server name, from `defaultParamsClient`, or `TLSSettings ClientParams` is needed | WT-02, T4 |
| SQ-3 | Does `connectFromSocket` take ownership of the socket, and does `connectionClose` close it? | Socket closed after one `connectionClose`, and a second close is harmless | WT-02, T8 |
| SQ-4 | `connectionGet` at peer close: empty once, then EOF, as the source says | Confirmed, including after `connectionClose` | WT-02 |
| SQ-5 | Can one thread read while another writes on the same `crypton-connection` connection? | Both directions work under load with no corruption | WT-02, risk |
| SQ-6 | Does `newClientConnection` send `Sec-WebSocket-Protocol: mqtt` from custom headers, and can the `Headers` literals be built without importing `case-insensitive`? | Server selects `mqtt`; the sniffer sees the selected value | WT-03, T5 |
| SQ-7 | Does a server frame that follows the 101 response in the same read survive? | No bytes lost, so the sniffer and `makeStream` keep the leftover | WT-03 |
| SQ-8 | Does `receiveDataMessage` reassemble fragmented binary messages? Does a text message come back as `TextMessage`? Are pings answered without our code? | All three confirmed | WT-03 |
| SQ-9 | What do `defaultConnectionOptions` limit (frame and message size), and what does `initConnectionContext` cost per call? | Limits are set from the MQTT maximum packet size (256 MiB) before WT-03. The cost decides T8 | WT-03, T8 |
| SQ-10 | Is Mosquitto available with TLS and WebSocket listeners? | Both listeners start in the dev shell | WT-06 |

## 6. Work packages

Models follow the convention in `work-plan.md` §6: `opus` for IO and protocol correctness, `sonnet` for mechanical work.

| WP | Scope | Depends on | Owns | Model |
|---|---|---|---|---|
| WT-00 | Spike, SQ-1 to SQ-10. Findings recorded in §5 | This plan approved | scratchpad only | opus |
| WT-01 | Cabal: `tls ^>=2.4`, `crypton-connection ^>=0.4`, `websockets ^>=0.13`; flags `tls` and `websocket` (T6). No `connection`. `-Wunused-packages` clean | WT-00, T1, T6 | `mqtt-haskell.cabal` (integrator edits) | sonnet |
| WT-02 | TLS adapter: open the socket, `connectFromSocket`, `connectionTransport` (send; receive with EOF mapped to empty, which needs no buffer because `connectionGet` returns up to *n* bytes; idempotent close), handshake timeout | WT-00, WT-05 (tests first) | `Client.hs` (TLS part) | opus |
| WT-03 | WebSocket adapter: sniffing `makeStream`, `newClientConnection`, subprotocol check, binary send, receive buffer, text-frame rejection, close | WT-02, WT-05 | `Client.hs` (WebSocket part) | opus |
| WT-04 | Public API: export `tlsTransport`, `websocketOver`, `WebSocketOptions`, `TLSSettings`, with haddock | WT-02, WT-03 | `Client.hs` export list, `Network.MQTT` | sonnet |
| WT-05 | Unit tests, written first: transports over fake streams. Byte-at-a-time reads; a buffer that holds leftover bytes; end of stream; idempotent close; a text frame closes the connection; the sniffer with the CRLFCRLF split across reads; MQTT packets through random WebSocket frame splits decode identically | §4 frozen | `test/Transport/*` (new) | sonnet |
| WT-06 | Integration, gated by the same environment variable as WP-13. Mosquitto TLS listener with a generated certificate (the certificate script runs `openssl`, which is not a Haskell library). Negative cases: wrong host name, untrusted CA. Mosquitto WebSocket listener, and `wss` | WT-04, SQ-10 | `test/Integration/Transport*` (new), setup script | sonnet |
| WT-07 | Docs: correct `implementation-plan.md` §3 (D2), D7 and WP-21 to WP-23 in `work-plan.md`, CHANGELOG, README example, conformance rows for MQTT-4.2-1 and MQTT-6.0.0-1 to -4 | WT-06 | `docs/*.md`, `CHANGELOG.md`, `README.md` | sonnet |

**Prerequisite P-0.** The existing test suite does not compile. Four modules fail: `test/Codec/Gen.hs`, `test/Engine/Scenario.hs`, `test/Integration/Runtime.hs` and `test/Integration/Suite.hs`. They still use the removed `Properties` record. Those modules must compile before any WT gate can pass. The migration is separate work, and this plan does not contain it.

## 7. Waves

```
Wave 0   WT-00 (spike)                         no repo changes
Wave 1   WT-05 (tests first), WT-01 (cabal)    WT-01 after the spike decisions are recorded
         WT-02                                 after WT-05 is red
Wave 2   WT-03                                 serial after WT-02: both edit Client.hs
Wave 3   WT-04, WT-06, WT-07                   WT-06 needs Mosquitto (SQ-10)
```

Gate after each wave: no warnings with the cabal flags; `hlint` and `stylish-haskell` clean on touched files; WT-05 tests green; existing tests green once P-0 is done; WT-06 green where Mosquitto runs.

## 8. File ownership

- `Client.hs`: WT-02, then WT-03, then WT-04. Serial. Engine and codec files are not touched.
- `mqtt-haskell.cabal`: integrator only (WT-01).
- `test/Transport/*`, `test/Integration/Transport*`: new files, owned by WT-05 and WT-06.
- `docs/implementation-plan.md`, `docs/work-plan.md`, `CHANGELOG.md`, `README.md`: WT-07, applied by the integrator after approval.

## 9. Risks

- **Unverified library behaviour.** Hostname checks, SNI, close idempotence and concurrent reads and writes are not confirmed. WT-00 gates WT-02 and WT-03.
- **Sniffer coupling.** The subprotocol check reads the handshake through our own stream. If `websockets` changes how it reads the handshake, the check breaks. The pin `^>=0.13.0.0` limits that, and WT-06 would catch it.
- **Frame size limits.** The defaults may be below MQTT's 256 MiB maximum packet size. SQ-9 sets them.
- **Client.hs size** (T3). Revisit D2 past about 900 lines.
- **Dependency closure.** `crypton-connection` brings the `crypton-*` packages. Builds get longer, and the cabal flags keep them optional.
- **Test suite (P-0).** Every gate depends on it.
- **Mosquitto availability.** WT-06 waits for it. WT-02 and WT-03 are covered by unit tests without it.

## 10. What does not change

The engine, the codec, `ConnectOptions`, `ConnectError`, the `connect` and `receive` API, and the TCP path, which still uses `network` directly.
