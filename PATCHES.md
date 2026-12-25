# Patches on homelab

- `main` mirrors upstream BaaRai/ARTEX and never carries a commit of ours.
- `homelab` holds our patches on top of an upstream point.
- Upstream is taken into `homelab` by merge, never by rebase or force-push.
- Each patch is one single-purpose commit, arriving on `homelab` by a PR on this fork.
- Offering a patch upstream is the owner's call.

| Patch | Purpose | Files | Checks | Offered upstream |
|---|---|---|---|---|
| nix-flake | Nix flake (package, UI, checks, dev shell) and a devenv on the devenv-platform `go` preset, so nixos-config builds the package from this branch | new: `flake.nix`, `flake.lock`, `nix/`, `devenv.nix`, `devenv.yaml`, `devenv.lock`, `PATCHES.md`; edited: `.gitignore` (ignore `.devenv/` and `/result`) | `nix flake check -L` (package with the gate tests in `nix/gate-tests.nix` PASS, no SKIP; gofmt; go vet; web typecheck and script tests; shellcheck); `devenv test` | owner's call, not offered |
