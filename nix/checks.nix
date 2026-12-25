{
  runCommand,
  go_1_26,
  shellcheck,
  src,
  artex,
}:
{
  inherit artex;

  gofmt = runCommand "artex-gofmt" { nativeBuildInputs = [ go_1_26 ]; } ''
    cd ${src}
    files=$(find . -name '*.go' -not -path './web/*' -print0 | xargs -0 gofmt -l)
    if [ -n "$files" ]; then
      echo "gofmt required:"
      echo "$files"
      exit 1
    fi
    touch $out
  '';

  go-vet = artex.overrideAttrs {
    pname = "artex-go-vet";
    doCheck = false;
    doInstallCheck = false;
    buildPhase = ''
      runHook preBuild
      go vet ./...
      runHook postBuild
    '';
    installPhase = "touch $out";
  };

  web = artex.ui.overrideAttrs {
    pname = "artex-web-checks";
    buildPhase = ''
      runHook preBuild
      npx tsc --noEmit
      npm run test:polling
      npm run test:replay
      npm run test:upload
      npm run test:i18n
      runHook postBuild
    '';
    installPhase = "touch $out";
  };

  shellcheck = runCommand "artex-shellcheck" { nativeBuildInputs = [ shellcheck ]; } ''
    cd ${src}
    shellcheck -S warning install.sh update.sh start.sh scripts/backup.sh scripts/verify.sh \
      reset-password.sh scripts/extract-changelog-section.sh scripts/test-extract-changelog-section.sh \
      .github/scripts/bot.sh scripts/test-bot-context.sh
    touch $out
  '';
}
