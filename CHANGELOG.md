# Changelog

## Unreleased

### Added

- `Hashable` instances for the property, topic, subscription and core types, and for `ProtocolError`.
- `Semigroup Topic`, and `(</>)` to append a level. Neither checks the 65,535-byte topic limit; the encoder does, when the topic is sent.
- `topicParent`, `topicLast` and `stripTopicPrefix` for topic names, and `childFilter` for topic filters.
- `Semigroup` and `Monoid` for `ReasonString`.
- `connectOptions`, which builds `ConnectOptions` with defaults for the other fields.
- `optionsSessionFailure`, which reports session store failures.
- `ProtocolError`, `protocolErrorReason` and `protocolErrorText` are exported from `Network.MQTT`.
- `PropertyIdentifier` is exported from `Network.MQTT.Property`.
- `Bounded` and `Enum` for `ProtocolError` and `SharedFilterError`.
- `ClosedMalformedPacket`, `ClosedEncodeFailed`, and the `ConnectError` constructors `ConnectEmptyClientId`, `ConnectAuthMethodMissing`, `ConnectVersionChanged`, `ConnectClientIdChanged` and `ConnectStateUnavailable`.
- `Network.MQTT.Topic.TH`, with the `topic` quasi-quoter for topic names with holes. In a pattern, `+name` binds one level and `#name` binds any number of levels, possibly none; in an expression, the same text builds a topic name, `+name` taking a `TopicLevel` and `#name` a list of levels or a `Topic`. A quote has at most one `#`, which may come anywhere in it, so `[topic|#base/session/+sid|]` builds or matches a name under any base. Literal levels are checked when the program compiles.
- `Network.MQTT.Topic.Template`, the template type behind `topic`, with its parser and its matching and filling functions, and `ToTopicLevels` for the values a `#` takes in an expression.
- `propertyIdentifierToWord8` and `word8ToPropertyIdentifier`, the identifier of a property on the wire.
- `Authentication`, a record of the Authentication Method and Authentication Data properties, in `Network.MQTT.Property`.
- `PacketType`, an enumeration of the control packet types, in `Network.MQTT.Packet`.
- `Properties`, the class of the property records, in `Network.MQTT.Codec.Property`, with `propertyFields` and `parseProperties`. A record derives it with `deriving (Properties) via Generically`, which reads the record's fields through its `Generic` instance: a field `propServerReference` holds the property `PropServerReference`.
- `mqtt-haskell-bench`, a criterion benchmark suite for the codec, topics, session snapshots, the engine and the client.
- `PayloadCheck`, `encodeFrameWith` and `encodedLengthWith` in `Network.MQTT.Codec`, which encode with or without the check that a payload marked as UTF-8 is valid UTF-8, and `checkOutboundWith` in `Network.MQTT.Engine.State`.
- `ToJSON` and `FromJSON` instances (from `aeson`) for the property types, the `*Properties` records of each packet, and the `QoS`, `ClientId` and `Topic` fields they use. Records omit fields equal to their default, and decoding validates values through the smart constructors, so a zero `TopicAlias` or `ReceiveMaximum` fails to decode. Authentication Data and Correlation Data are base64 text.

### Changed

- A PUBLISH is built into bytes once, by the writer. Its encoded length is known without them, so validating a packet and measuring it no longer build its bytes. `Network.MQTT.Codec.Encoding` adds `Encoding`, its length and lazy builder, and `encodingToByteString`. `encodeFrame` and `encodeFrameWith` return an `Encoding`; `encodePacket` is unchanged. `fillWriteBuffer` takes an `Encoding`; `putString`, `putBinary`, `putStringPair` and the property encoders return an `Encoding`; `encodeFields` returns one.
- Sending a packet evaluates all of its lazy values in the calling thread, so a bottom in a field that only the bytes read is thrown there rather than in the writer thread.
- The fields of `Engine`, `Timers` and `InFlight` are strict, so the engine no longer keeps an acknowledged publish or per-packet timer updates alive.

- `DecodeError` is `MalformedPacket Text | ProtocolViolation ProtocolError`. `ErrorClass` is removed; use `decodeErrorReason` for the Reason Code.
- `ClosedProtocolError` carries a `ProtocolError`, not a Reason Code and text. `ClosedAuthFailed` carries an `AuthFailure`.
- `decodeSnapshot` returns `Either SnapshotError Snapshot`.
- `ConnectOptions` has a new required field, `optionsSessionFailure`. A connect no longer throws when the session store does.
- `EncodeError`: `PropertiesInV311`, `InvalidProperties`, `PacketIdZero`, `PacketIdQoSMismatch`, `AuthenticationDataWithoutMethod` and `NoLocalOnSharedSubscription` are replaced by `UnsupportedInV311`, `PropertiesTooLong` and `EncodeViolation`.
- `LocalError` loses `EmptyClientId`, `AuthMethodMissing`, `VersionChanged` and `ClientIdChanged`. These are `ConnectError` constructors now, and a reconnect with no state to resume gives `ConnectStateUnavailable`.
- `childTopic` is defined through `(</>)`; its length check is unchanged.
- An exception from a `Transport` that is not an `IOError` is reported with its message.
- Adds a dependency on `hashable`.
- `Network.MQTT.Codec.Property` describes each property once, as a `Property`, and each record by a `Schema`. `PropertyContext`, `Entry`, `parseEntries` and the `…Fields` and `…FromEntries` functions of each record are removed; use `propertyFields` and `parseProperties`.
- `ConnectProperties`, `ConnAckProperties` and `AuthProperties` hold the Authentication Method and Authentication Data in one field, `propAuthentication :: Authentication`. `propAuthenticationMethod` and `propAuthenticationData` are fields of `Authentication`.
- `DecodeResult` is defined in `Network.MQTT.Codec.Packet`. `Network.MQTT` and `Network.MQTT.Codec` still export it; `Network.MQTT.Codec.Error` does not.
- The writer thread encodes each batch into one buffer that it reuses for the whole connection, `Network.MQTT.Client.WriteBuffer`, rather than into new memory for each batch. The bytes given to `transportSend` are valid only until it returns: a transport that keeps them must copy them with `Data.ByteString.copy`. A buffer that a batch grows above 64 KiB (`keptCapacity`) is given up once the batch is written (`trimWriteBuffer`), so a large publish does not hold its memory for the rest of the connection.
- The client checks a payload marked as UTF-8 once for each publish, when the engine accepts it, rather than in every encode of the PUBLISH.
- `engineInFlight` is an `IntMap InFlight` keyed in flight order, and `totalsInUse` maps each packet identifier to its key there. `findInFlight`, `removeFlight` and `adjustFlight` take a packet identifier, so an acknowledgement finds its flow in logarithmic time rather than by a search of every flow in flight.

### Fixed

- A CONNACK with a non-zero return or reason code is encoded with Session Present 0, as the specification requires ([MQTT-3.2.2-4], [MQTT-3.2.2-6]).
