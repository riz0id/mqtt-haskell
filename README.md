
# mqtt-haskell

A Haskell implementation of the MQTT 3.1.1 and 5.0 protocols. It provides the
packet codec for both versions, and a client that connects to a broker,
publishes and subscribes at QoS 0, 1 and 2, and receives messages. Session
state can be kept between connections with a `SessionStore`.

## Example

This connects to a broker on `localhost:1883`, subscribes to a topic filter,
publishes one message, and prints the first message the client receives. The
subscription matches the message the client itself publishes.

```haskell
{-# LANGUAGE OverloadedStrings #-}

import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.List.NonEmpty (NonEmpty (..))
import Network.MQTT

main :: IO ()
main = do
  transport <- orFail =<< tcpTransport "localhost" "1883"
  (client, _) <- orFail =<< connect (options transport)

  let filters = Subscription
        { subscriptionFilter = PlainFilter (TopicFilter "sensors/+/temperature"),
          subscriptionOptions =
            SubscribeOptions
              { subOptMaxQoS = AtLeastOnce,
                subOptNoLocal = False,
                subOptRetainAsPublished = False,
                subOptRetainHandling = SendRetainedOnSubscribe
              }
        }
  _ <- orFail =<< subscribe client (filters :| []) def

  _ <- orFail =<< publish client (reading "21.5")

  msg <- receive client
  ByteString.putStr (getPayload (messagePayload msg))

  disconnect client

reading :: Payload -> Message TopicName PublishProperties
reading payload =
  Message
    { messageTopic = "sensors/kitchen/temperature",
      messagePayload = payload,
      messageQoS = AtLeastOnce,
      messageRetain = False,
      messageProperties = def
    }

options :: Transport -> ConnectOptions
options transport =
  ConnectOptions
    { optionsVersion = MQTT50,
      optionsClientId = "readme-example",
      optionsKeepAlive = KeepAlive 60,
      optionsSession = CleanSession,
      optionsWill = Nothing,
      optionsUserName = Nothing,
      optionsPassword = Nothing,
      optionsProperties = def,
      optionsDeliveryCapacity = def,
      optionsPingTimeout = Nothing,
      optionsConnectTimeout = Nothing,
      optionsPayloadFormatCheck = False,
      optionsAuth = Nothing,
      optionsTransport = transport,
      optionsSessionStore = Nothing,
      optionsSessionFailure = \_ -> pure ()
    }

orFail :: Show e => Either e a -> IO a
orFail = either (fail . show) pure
```

# Development

```sh
nix develop
```

## Formatting

```sh
nix shell nixpkgs#stylish-haskell --command sh -c "find src test bench -name '*.hs' -exec stylish-haskell --inplace {} \;"
```

## Linting

```sh
nix shell nixpkgs#hlint --command hlint src test bench
```

## Test

```sh
nix develop --command cabal new-test
```

## Benchmark

```sh
nix develop --command cabal new-bench
```
