
# `mqtt-haskell`

`mqtt-haskell` is a MQTT 5.0 and MQTT 3.1.1 specification compliant MQTT Haskell library.

## Development

```sh
$ nix develop
$ cabal new-build
```

## Test

```sh
$ nix develop
$ cabal new-test
```

## Benchmark

```sh
$ nix develop
$ cabal new-bench
```

## Lint

```sh
$ nix develop
$ hlint src test
```

## Format

```sh
$ nix develop
$ stylish-haskell -i -r src test bench
```
