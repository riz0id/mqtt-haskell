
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
