# Warbler CI runners

All CI and manually dispatched benchmark jobs use `runs-on: warbler-linux-vm`.

Warbler's VM scaler discovers repositories granted to its GitHub App.
Three shared Linux slots scale to zero. Each job gets a fresh NixOS VM
with Docker. Ubuntu 24.04 job containers mount the guest Nix store
read-only for the Actions Node runtime and install their own tools.
See the [Warbler runner guide](https://github.com/codyps/nixos-config/blob/main/hosts/warbler/README.md#github-actions-runners).

The job container runs privileged inside its single-use guest for loop
devices, Btrfs mounts and nested QEMU. QEMU can fall back to software
emulation when nested KVM is unavailable.

The all-features test job also mounts a temporary btrfs filesystem for `TMPDIR`.
Its crash-recovery failpoints need successful deduplication; ext4 accepts the
portable scan but cannot reach the sharing failpoint. All test assertions and
feature coverage are retained.
