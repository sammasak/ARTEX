{ pkgs, ... }:
let
  check = name: ''nix build -L --no-link "$DEVENV_ROOT#checks.${pkgs.stdenv.hostPlatform.system}.${name}"'';
in
{
  name = "artex";

  languages.go = {
    enable = true;
    package = pkgs.go_1_26;
  };
  languages.javascript = {
    enable = true;
    package = pkgs.nodejs_22;
  };
  packages = [
    pkgs.postgresql
    pkgs.shellcheck
  ];

  tasks = {
    "go:fmt-check".exec = check "gofmt";
    "go:vet".exec = check "go-vet";
    "web:check".exec = check "web";
    "shell:check".exec = check "shellcheck";
    "artex:gate-tests".exec = check "artex";
  };

  platform.sdlc = {
    enable = true;
    preset = "go";
    requireEvidence = true;
    presets.go = {
      sketch = {
        guards = [
          "go:fmt-check"
          "go:vet"
        ];
        brief = "gofmt-clean and go vet over the whole module.";
      };
      model = {
        after = [ "sketch" ];
        guards = [
          "web:check"
          "shell:check"
        ];
        brief = "Frontend typecheck and script tests, shellcheck.";
      };
      test = {
        after = [ "model" ];
        guards = [ "artex:gate-tests" ];
        brief = "The package build: required gate tests PASS against a sandbox PostgreSQL, no SKIP.";
      };
      review = {
        after = [ "test" ];
        verdict = true;
        brief = "Independent review of the exact head.";
      };
    };
  };

  enterTest = ''
    devenv tasks run sdlc:test
  '';
}
