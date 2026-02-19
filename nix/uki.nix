# Build a Unified Kernel Image (UKI) for FeOS.
#
# A UKI bundles the kernel, initramfs, command line, and os-release into a
# single UEFI-bootable .efi file. This uses systemd's `ukify` tool, which
# is the standard tool for building UKIs.
#
# The resulting image can be:
#   - Booted directly from UEFI firmware
#   - Placed on an EFI System Partition
#   - Optionally signed for Secure Boot

{
  lib,
  runCommand,
  systemdUkify,
  systemd,
  binutils,
  kernel,
  initramfs,
  osRelease,
  cmdline,
}:

runCommand "feos-uki"
  {
    nativeBuildInputs = [
      systemdUkify
      binutils
    ];
  }
  ''
    mkdir -p $out

    ukify build \
      --stub ${systemd}/lib/systemd/boot/efi/linuxx64.efi.stub \
      --linux ${kernel}/bzImage \
      --initrd ${initramfs}/initramfs.zst \
      --cmdline @${cmdline} \
      --os-release @${osRelease} \
      --output $out/feos.efi

    echo "UKI built: $out/feos.efi"
    ls -lh $out/feos.efi
  ''
