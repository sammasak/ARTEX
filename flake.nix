{
  description = "ARTEX built from sammasak's fork: package, checks and dev shell";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/23bf3288d87fd6d46b0f2ef6e7050b770839f5d6";

  outputs =
    { self, nixpkgs }:
    let
      inherit (nixpkgs) lib;
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forSystems = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
      version = builtins.substring 0 7 (self.rev or self.dirtyRev or "dirty");
      gateTests = import ./nix/gate-tests.nix;
      build = pkgs: rec {
        ui = pkgs.callPackage ./nix/ui.nix { src = self; inherit version; };
        artex = pkgs.callPackage ./nix/package.nix { src = self; inherit version ui gateTests; };
      };
    in
    {
      packages = forSystems (
        pkgs:
        let
          b = build pkgs;
        in
        {
          inherit (b) artex ui;
          default = b.artex;
        }
      );

      checks = forSystems (
        pkgs:
        lib.filterAttrs (_: lib.isDerivation) (
          pkgs.callPackage ./nix/checks.nix {
            src = self;
            inherit (build pkgs) artex;
          }
        )
      );

      devShells = forSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [
            pkgs.go_1_26
            pkgs.nodejs_22
            pkgs.postgresql
            pkgs.shellcheck
          ];
        };
      });

    };
}
