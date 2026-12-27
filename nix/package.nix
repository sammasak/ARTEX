{
  lib,
  buildGoModule,
  go_1_26,
  postgresql,
  postgresqlTestHook,
  src,
  version,
  ui,
  gateTests,
}:
(buildGoModule.override { go = go_1_26; }) {
  pname = "artex";
  inherit version src;
  vendorHash = "sha256-1mbEdfatZY2w6Zaq+B/PYdBeP7kJJUvD9ttb7511eO0=";
  subPackages = [ "cmd/artex" ];
  tags = [ "embedui" ];
  env.CGO_ENABLED = 0;
  ldflags = [
    "-s"
    "-w"
    "-X main.version=${version}"
  ];

  preBuild = ''
    mkdir -p server/webui/dist
    cp -r ${ui}/. server/webui/dist/
  '';

  nativeCheckInputs = [
    postgresql
    postgresqlTestHook
  ];
  postgresqlTestUserOptions = "LOGIN SUPERUSER";
  checkPhase = ''
    runHook preCheck
    export ARTEX_PG_DSN="postgres://test_user@/artex?host=$PGHOST"
    go test -tags embedui -count=1 -v ./guard ./homelabmetrics ./agent ./server ./db \
      -run '^(${lib.concatStringsSep "|" gateTests})$' | tee gate-tests.log
    for t in ${lib.escapeShellArgs gateTests}; do
      grep -q -- "^--- PASS: $t " gate-tests.log
    done
    if grep -q -- "--- SKIP" gate-tests.log; then
      exit 1
    fi
    runHook postCheck
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    $out/bin/artex -help 2>&1 | grep -- -exec-uid > /dev/null
    runHook postInstallCheck
  '';

  passthru = { inherit ui; };

  meta = {
    description = "ARTEX, an LLM-driven penetration-test assistant, built from sammasak's fork";
    homepage = "https://github.com/sammasak/ARTEX";
    license = lib.licenses.agpl3Only;
    mainProgram = "artex";
  };
}
