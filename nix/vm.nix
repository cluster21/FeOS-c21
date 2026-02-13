# QEMU test VM launcher for FeOS.
#
# Uses direct kernel boot (-kernel + -initrd) to launch FeOS in a VM.
# This avoids needing UEFI firmware for quick testing.
#
# Usage:
#   nix run .#vm                    # launch with defaults
#   nix run .#vm -- --memory 4G     # override memory
#   nix run .#vm -- --kvm           # explicitly enable KVM (auto-detected)
#
# The VM exposes:
#   - Serial console on the terminal (interactive)
#   - gRPC API port forwarded: host:11337 -> guest:1337
#   - SSH-style port forwarding: host:10022 -> guest:22

{
  lib,
  writeShellApplication,
  qemu,
  kernel,
  initramfs,
}:

writeShellApplication {
  name = "feos-vm";

  runtimeInputs = [ qemu ];

  text = ''
    # Defaults
    MEMORY="''${FEOS_VM_MEMORY:-2G}"
    CPUS="''${FEOS_VM_CPUS:-4}"
    KVM_ARGS=""
    EXTRA_ARGS=()

    # Auto-detect KVM support
    if [ -w /dev/kvm ]; then
      KVM_ARGS="-enable-kvm -cpu host"
      echo "KVM acceleration enabled"
    else
      KVM_ARGS="-cpu max"
      echo "WARNING: KVM not available, using software emulation (slow)"
    fi

    # Parse arguments
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --memory)
          MEMORY="$2"
          shift 2
          ;;
        --cpus)
          CPUS="$2"
          shift 2
          ;;
        --kvm)
          KVM_ARGS="-enable-kvm -cpu host"
          shift
          ;;
        --no-kvm)
          KVM_ARGS="-cpu max"
          shift
          ;;
        --uefi)
          # Boot via UEFI firmware instead of direct kernel boot
          # Requires the UKI to be built separately
          echo "UEFI boot mode not yet supported via this launcher."
          echo "Build the UKI with: nix build .#feos-uki"
          exit 1
          ;;
        *)
          EXTRA_ARGS+=("$1")
          shift
          ;;
      esac
    done

    KERNEL="${kernel}/bzImage"
    INITRD="${initramfs}/initramfs.zst"

    echo "Starting FeOS test VM..."
    echo "  Kernel:  $KERNEL"
    echo "  Initrd:  $INITRD"
    echo "  Memory:  $MEMORY"
    echo "  CPUs:    $CPUS"
    echo "  gRPC:    localhost:11337 -> guest:1337"
    echo ""
    echo "Press Ctrl-A X to exit QEMU"
    echo ""

    # shellcheck disable=SC2086
    qemu-system-x86_64 \
      $KVM_ARGS \
      -m "$MEMORY" \
      -smp "$CPUS" \
      -kernel "$KERNEL" \
      -initrd "$INITRD" \
      -append "console=ttyS0 init=/init" \
      -nographic \
      -serial mon:stdio \
      -device virtio-net-pci,netdev=net0 \
      -netdev user,id=net0,hostfwd=tcp::11337-:1337 \
      -device virtio-rng-pci \
      -no-reboot \
      "''${EXTRA_ARGS[@]}"
  '';

  meta = {
    description = "Launch a FeOS test VM with QEMU";
    platforms = [ "x86_64-linux" ];
  };
}
