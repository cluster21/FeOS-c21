# Build the custom FeOS kernel using NixOS's linuxManualConfig infrastructure.
#
# This reuses all of NixOS's battle-tested kernel build machinery:
# shebang patching, proper module installation, reproducible builds, etc.
#
# Usage from flake.nix:
#   feosKernel = pkgs.callPackage ./nix/kernel.nix {
#     inherit kernelVersion;
#     kernelConfig = ./hack/kernel/config/feos-linux-6.12.63.config;
#   };
#
# The result is a standard NixOS kernel derivation with:
#   $out/bzImage, $out/System.map, modules, etc.
#
# Users can override this with the stock NixOS kernel if they prefer:
#   feosKernel = pkgs.linuxPackages.kernel;

{
  lib,
  fetchurl,
  linuxManualConfig,
  kernelVersion,
  kernelConfig,
}:

let
  majorVersion = lib.versions.major kernelVersion;

  src = fetchurl {
    url = "https://cdn.kernel.org/pub/linux/kernel/v${majorVersion}.x/linux-${kernelVersion}.tar.xz";
    hash = "sha256-lQLF/+S4lDg8l6v8z3RDCoRzLwTuR2ucDYdjWynffbM=";
  };

in
(linuxManualConfig {
  inherit src;
  version = kernelVersion;
  configfile = kernelConfig;

  # FeOS uses a minimal kernel config, so no extra patches needed
  kernelPatches = [ ];

  # Allow reading the config file at eval time for module detection
  allowImportFromDerivation = true;

  extraMeta = {
    description = "Custom Linux kernel for FeOS (${kernelVersion})";
    platforms = [ "x86_64-linux" ];
  };
})
