{
  description = "mqtt-haskell: a Haskell library for the MQTT 3.1.1 and 5.0 protocols";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";

  outputs =
    { self, nixpkgs }:
    let
      # Haskell package set pinned to the local GHC (9.12.3).
      hsPkgsFor =
        system:
        nixpkgs.legacyPackages.${system}.haskell.packages.ghc912.extend (
          import ./nix/overlay.nix { pkgs = nixpkgs.legacyPackages.${system}; }
        );
    in
    {
      packages = nixpkgs.lib.genAttrs [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ] (system: {
        default = (hsPkgsFor system).mqtt-haskell;
      });

      # `nix flake check` builds the package, which runs its test suite.
      checks = self.packages;

      devShells = nixpkgs.lib.mapAttrs (system: _: {
        default = (hsPkgsFor system).shellFor {
          packages = p: [ p.mqtt-haskell ];
          # Puts criterion, the benchmark's dependency, in the shell.
          doBenchmark = true;
          nativeBuildInputs = [
            (hsPkgsFor system).cabal-install
            (hsPkgsFor system).haskell-language-server
            # Standalone tools, so they come from the top-level package set.
            nixpkgs.legacyPackages.${system}.hlint
            nixpkgs.legacyPackages.${system}.stylish-haskell
          ];
        };
      }) self.packages;
    };
}
