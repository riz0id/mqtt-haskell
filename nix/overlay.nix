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
  # nixpkgs has nanotime 0.3.2, which does not build against this GHC's time.
  nanotime = pkgs.haskell.lib.dontCheck (
    final.callHackageDirect {
      pkg = "nanotime";
      ver = "0.3.3";
      sha256 = "1dd3fgjk0rzwznn7hxhn6mnbl2l17l094l9hs7xxykcl9skslsnw";
    } { }
  );

  mqtt-haskell = pkgs.haskell.lib.doCheck (final.callCabal2nix "mqtt-haskell" src { });
}
