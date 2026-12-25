{
  buildNpmPackage,
  src,
  version,
}:
buildNpmPackage {
  pname = "artex-ui";
  inherit version;
  src = "${src}/web";
  npmDepsFetcherVersion = 2;
  npmDepsHash = "sha256-SvUIG0gO7WbPIOXeVgnPfnyGIqsBtEZF40/OkVpRjHg=";
  npmBuildScript = "build:static";
  env = {
    NEXT_TELEMETRY_DISABLED = "1";
    HUSKY = "0";
  };
  installPhase = ''
    runHook preInstall
    cp -r out $out
    runHook postInstall
  '';
}
