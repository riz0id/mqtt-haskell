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

### Changed

- `DecodeError` is `MalformedPacket Text | ProtocolViolation ProtocolError`. `ErrorClass` is removed; use `decodeErrorReason` for the Reason Code.
- `ClosedProtocolError` carries a `ProtocolError`, not a Reason Code and text. `ClosedAuthFailed` carries an `AuthFailure`.
- `decodeSnapshot` returns `Either SnapshotError Snapshot`.
- `ConnectOptions` has a new required field, `optionsSessionFailure`. A connect no longer throws when the session store does.
- `EncodeError`: `PropertiesInV311`, `InvalidProperties`, `PacketIdZero`, `PacketIdQoSMismatch`, `AuthenticationDataWithoutMethod` and `NoLocalOnSharedSubscription` are replaced by `UnsupportedInV311`, `PropertiesTooLong` and `EncodeViolation`.
- `LocalError` loses `EmptyClientId`, `AuthMethodMissing`, `VersionChanged` and `ClientIdChanged`. These are `ConnectError` constructors now, and a reconnect with no state to resume gives `ConnectStateUnavailable`.
- `childTopic` is defined through `(</>)`; its length check is unchanged.
- An exception from a `Transport` that is not an `IOError` is reported with its message.
- Adds a dependency on `hashable`.

### Fixed

- A CONNACK with a non-zero return or reason code is encoded with Session Present 0, as the specification requires ([MQTT-3.2.2-4], [MQTT-3.2.2-6]).
