{ pkgs }:

let
  inherit (pkgs) lib;

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../mqtt-haskell.cabal
      ../README.md
      ../CHANGELOG.md
      ../src
      ../test
      ../bench
    ];
  };
in
final: _prev: {
  mqtt-haskell = pkgs.haskell.lib.doCheck (final.callCabal2nix "mqtt-haskell" src { });
}
