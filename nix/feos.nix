{
  lib,
  craneLib,
  version,
  buildCli ? false,
  protobuf,
  perl,
  pkg-config,
  stdenv,
  git,
}:

let
  # Source filtering: include Rust sources, proto files, migrations, and .sqlx
  srcFilter =
    path: type:
    let
      baseName = builtins.baseNameOf path;
      relPath = lib.removePrefix (toString ./.. + "/") (toString path);
    in
    # Always include proto definitions (needed by tonic-build)
    (lib.hasPrefix "proto/" relPath)
    ||
      # Include .sqlx offline query cache
      (lib.hasSuffix ".json" baseName && lib.hasInfix ".sqlx" relPath)
    ||
      # Include SQL migrations
      (lib.hasSuffix ".sql" baseName && lib.hasInfix "migrations" relPath)
    ||
      # Include Cargo/Rust source files via crane's default filter
      (craneLib.filterCargoSources path type);

  src = lib.cleanSourceWith {
    src = craneLib.path ./..;
    filter = srcFilter;
  };

  # Common arguments shared between deps-only and final build
  commonArgs = {
    inherit src version;
    pname = if buildCli then "feos-cli" else "feos";
    strictDeps = true;

    # Target musl for static linking (only for feos binary, CLI can be native)
    CARGO_BUILD_TARGET = if buildCli then null else "x86_64-unknown-linux-musl";

    nativeBuildInputs = [
      protobuf # protoc for tonic-build
      perl # for openssl vendored build
      pkg-config
      git # for build.rs git hash
    ];

    # Environment variables
    PROTOC = "${protobuf}/bin/protoc";
    SQLX_OFFLINE = "true";

    # Disable git-version feature in Nix builds (no .git dir)
    # The build.rs handles missing git gracefully
  };

  # Build dependencies only (for caching)
  cargoArtifacts = craneLib.buildDepsOnly (
    commonArgs
    // {
      # Dummy src is used by crane for deps-only builds
      doCheck = false;
    }
  );

in
craneLib.buildPackage (
  commonArgs
  // {
    inherit cargoArtifacts;

    cargoExtraArgs = if buildCli then "--package feos-cli" else "--package feos";

    doCheck = false;

    meta = {
      description =
        if buildCli then
          "CLI client for FeOS init system"
        else
          "Minimal Linux init system for hypervisors and container hosts";
      homepage = "https://github.com/ironcore-dev/FeOS";
      license = lib.licenses.asl20;
      platforms = [ "x86_64-linux" ];
      mainProgram = if buildCli then "feos-cli" else "feos";
    };
  }
)
