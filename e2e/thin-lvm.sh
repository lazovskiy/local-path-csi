#!/usr/bin/env bash
# Runs tests/thin_lvm.rs against a real volume group with a thin pool. The volume group is on a
# loop device inside a privileged container, so the script touches no volume group of the host.
# The container has no udev, the same as the container of the agent.
#
#   e2e/thin-lvm.sh
#
# The container uses the kernel of the host. The kernel needs the thin-provisioning target and
# the snapshot target: LVM also asks for the snapshot target before it makes a snapshot of a thin
# volume. The script loads the modules dm_thin_pool and dm_snapshot when they are not loaded.
# This needs root.
#
# Env: IMAGE (must have the same libc as the build host), CARGO_TARGET_DIR.
set -Eeuo pipefail

cd "$(dirname "$0")/.."
IMAGE="${IMAGE:-docker.io/library/ubuntu:26.04}"

for module in dm_thin_pool dm_snapshot; do
  if ! grep -q "^$module " /proc/modules; then
    sudo modprobe "$module" || { echo "the kernel has no $module module: modprobe $module failed" >&2; exit 1; }
  fi
done

binary="$(cargo test --locked --no-run --test thin_lvm --message-format=json \
  | python3 -I -c 'import json,sys
for line in sys.stdin:
    try: m = json.loads(line)
    except ValueError: continue
    if m.get("reason") == "compiler-artifact" and m.get("executable") and m["target"]["name"] == "thin_lvm":
        print(m["executable"])')"
[ -x "$binary" ] || { echo "test binary was not built" >&2; exit 1; }

docker run --rm --privileged -v "$binary:/thin_lvm:ro" "$IMAGE" bash -Eeuo pipefail -c '
  apt-get -qq update >/dev/null
  apt-get -qq install -y --no-install-recommends lvm2 thin-provisioning-tools xfsprogs e2fsprogs >/dev/null
  # rsync: a volume that changes its filesystem is copied as a tree of files.
  apt-get -qq install -y --no-install-recommends rsync >/dev/null
  group="lpcsi-test-$$-$RANDOM"
  truncate -s 8G /pool.img
  loop="$(losetup -f)"
  # A loop device allocated after the container started has no node in its /dev.
  [ -b "$loop" ] || mknod "$loop" b 7 "${loop#/dev/loop}"
  losetup "$loop" /pool.img
  cleanup() {
    grep " /tmp/local-path-csi-thin/" /proc/self/mountinfo | cut -d" " -f5 | xargs -r umount || true
    lvm vgchange -an "$group" >/dev/null 2>&1 || true
    lvm vgremove -ff "$group" >/dev/null 2>&1 || true
    losetup -d "$loop"
  }
  trap cleanup EXIT
  # What the agent tells every command of LVM, for the commands run here and by the tests:
  # there is no udev in this container either.
  mkdir -p /etc/lvm
  printf "activation {\n udev_sync = 0\n udev_rules = 0\n monitoring = 0\n}\nbackup {\n backup = 0\n archive = 0\n}\n" > /etc/lvm/lvmlocal.conf
  # explain: what LVM and the kernel have of the group, when its preparation failed.
  explain() {
    echo "the preparation of group $group failed" >&2
    lvm lvs -a -o lv_name,lv_attr,lv_size,devices "$group" >&2 || true
    dmsetup info -c -o name,open,attr,major,minor >&2 || true
    dmesg 2>/dev/null | tail -30 >&2 || true
  }
  # Up to three times. In CI lvcreate once failed with "Unable to deactivate pool metadata spare LV",
  # and passed in the six runs after it: why is not known yet, so a failure says what it left.
  prepared=
  for _ in 1 2 3; do
    if lvm vgcreate -qq --metadatasize 16m "$group" "$loop" \
      && lvm lvcreate -vvv --type thin-pool --zero y -L 6G -n pool "$group" >/tmp/lvcreate.log 2>&1; then
      prepared=1
      break
    fi
    grep -Ei "busy|fail|error|unable|remov|deactivat|spare" /tmp/lvcreate.log | tail -80 >&2 || true
    explain
    lvm vgchange -an "$group" >/dev/null 2>&1 || true
    lvm vgremove -ff "$group" >/dev/null 2>&1 || true
    lvm pvremove -ff "$loop" >/dev/null 2>&1 || true
  done
  [ -n "$prepared" ] || exit 1
  echo "kernel $(uname -r), $(lvm version | head -1 | xargs), group $group on $loop"
  LOCAL_PATH_CSI_TEST_GROUP="$group" /thin_lvm --ignored --test-threads=1
'
