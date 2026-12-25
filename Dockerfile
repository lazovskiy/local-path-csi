# syntax=docker/dockerfile:1
# local-path-csi: a static musl binary, together with the programs that it runs and the libraries
# that these programs need:
# - rsync, which copies volumes between the nodes;
# - LVM and the mkfs programs, for pools that are thin pools of LVM.
# Nothing runs under emulation. The toolchain stage is native. It cross-compiles for the target
# platform with zig as the C compiler and linker (cargo-zigbuild), because ring, zstd and jemalloc
# are C code. The programs are installed into a directory from the Alpine packages of the target
# architecture.
#
# Bumping versions: the tags are for readability. The digests and checksums pin the content
# (`crane digest <image>:<tag>`, https://ziglang.org/download/index.json). The Alpine packages
# are the current packages of the release that the image tag names.

# ---- toolchain: Rust + zig + cargo-zigbuild + musl targets ----
# This stage is identical to the toolchain stage of metrics-proxy, so the layers are shared.
FROM --platform=$BUILDPLATFORM docker.io/library/rust:1.100.0-bookworm@sha256:ade39a710ef85f3506cffcfec3e8a24ba090badef1dff2fb798f71d878833fea AS toolchain
ARG ZIG_VERSION=0.17.1
ARG ZIG_SHA256_X86_64=3581863e3cbcfd0fce0efc682ce7e9e93da96668a977791d356a26d2a7e9b17a
ARG ZIG_SHA256_AARCH64=a1546d5646eb184437918d6635ca6b762a0e889eac09cef720ee7a1ed3fe7795
ARG CARGO_ZIGBUILD_VERSION=0.24.1
# Install zig for the architecture of the build machine.
RUN set -eux; \
    arch="$(uname -m)"; \
    case "$arch" in \
      x86_64) sum="$ZIG_SHA256_X86_64" ;; \
      aarch64) sum="$ZIG_SHA256_AARCH64" ;; \
      *) echo "unsupported build architecture $arch" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/zig.tar.xz "https://ziglang.org/download/${ZIG_VERSION}/zig-${arch}-linux-${ZIG_VERSION}.tar.xz"; \
    echo "${sum}  /tmp/zig.tar.xz" | sha256sum -c -; \
    mkdir -p /opt/zig; \
    tar -xJf /tmp/zig.tar.xz -C /opt/zig --strip-components=1; \
    rm /tmp/zig.tar.xz; \
    ln -s /opt/zig/zig /usr/local/bin/zig; \
    zig version
RUN cargo install --locked cargo-zigbuild --version "${CARGO_ZIGBUILD_VERSION}" \
 && rm -rf /usr/local/cargo/registry
RUN rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl

# ---- dependencies ----
# The dependencies are built from the manifests only. After a change of the code, Docker takes
# them from the cache and does not build them again.
FROM toolchain AS deps
# The tests need rsync: they move a volume between two agents with a real rsync.
RUN apt-get update && apt-get install -y --no-install-recommends rsync && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto proto
# Empty targets take the place of the code.
RUN mkdir src tests && echo 'fn main() {}' >src/main.rs && touch src/lib.rs && echo 'fn main() {}' >tests/init.rs
# Empty targets use no dependency, so cargo would report every dependency as unused. The lint is
# switched off for the empty targets only: the original manifest is saved as /Cargo.toml.written
# and is restored together with the code.
RUN cp Cargo.toml /Cargo.toml.written \
 && printf '\n[lints.cargo]\nunused_dependencies = "allow"\n' >>Cargo.toml
# SKIP_TESTS=1 is for CI, where the tests have already passed before the image is built.
ARG SKIP_TESTS=
RUN if [ -z "$SKIP_TESTS" ]; then cargo test --locked --no-run; fi

# ---- the code ----
FROM scratch AS code
COPY src /src/src
COPY tests /src/tests
COPY chart/files/crds /src/chart/files/crds

# ---- tests ----
# The tests run natively on the build platform, because the cross-compiled binaries cannot be
# executed here. Nothing in this stage depends on TARGETARCH, so it runs once for all target
# platforms.
FROM deps AS test
ARG SKIP_TESTS=
COPY --from=code /src /src
# cargo decides what to rebuild by the times of the files. The files of the code are touched, so
# that they are newer than the empty targets, whatever times they were copied with.
RUN cp /Cargo.toml.written Cargo.toml \
 && find src tests -type f -exec touch {} + \
 && if [ -z "$SKIP_TESTS" ]; then cargo test --locked; fi \
 && touch /tested

# ---- build ----
FROM deps AS build
ARG TARGETARCH
# Debug builds (docs/development.md): set CARGO_FEATURES=heap-profiling, and set DEBUG_SYMBOLS=1
# to keep the symbols and the frame pointers that a heap profile needs. Releases leave both
# empty.
ARG CARGO_FEATURES=
ARG DEBUG_SYMBOLS=
RUN set -eux; \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-musl ;; \
      arm64) target=aarch64-unknown-linux-musl ;; \
      *) echo "unsupported target architecture $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    echo "$target" >/target; \
    if [ -n "$DEBUG_SYMBOLS" ]; then \
      export CARGO_PROFILE_RELEASE_STRIP=none CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
        RUSTFLAGS="-C force-frame-pointers=yes -C force-unwind-tables=yes"; \
    fi; \
    cargo zigbuild --locked --release --target "$target" ${CARGO_FEATURES:+--features "$CARGO_FEATURES"}
COPY --from=code /src /src
# This COPY makes the build wait for the tests: the image is not built until they have passed.
COPY --from=test /tested /tested
RUN set -eux; \
    target="$(cat /target)"; \
    cp /Cargo.toml.written Cargo.toml; \
    find src tests -type f -exec touch {} +; \
    if [ -n "$DEBUG_SYMBOLS" ]; then \
      export CARGO_PROFILE_RELEASE_STRIP=none CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
        RUSTFLAGS="-C force-frame-pointers=yes -C force-unwind-tables=yes"; \
    fi; \
    cargo zigbuild --locked --release --target "$target" ${CARGO_FEATURES:+--features "$CARGO_FEATURES"}; \
    for name in local-path-csi; do \
      bin="target/$target/release/$name"; \
      # The final image has no libc and no loader, so a dynamically linked binary would not start.
      if readelf -l "$bin" | grep -q INTERP; then echo "$name: the binary is not static" >&2; exit 1; fi; \
      install -m 0755 "$bin" "/$name"; \
    done; \
    rm -rf target

# ---- the programs of the target architecture, with musl and the libraries they link ----
# rsync copies volumes between the nodes. The other programs are for pools that are thin pools
# of LVM:
# - lvm and dmsetup;
# - thin_check, which LVM runs before it activates a thin pool;
# - thin_delta and thin_dump, which show what a copy of a volume is missing;
# - mkfs.ext4 and mkfs.xfs.
# From xfsprogs-extra the image takes only the configuration files of mkfs.xfs for older
# kernels. The package depends on Python. Its only other useful program, xfs_growfs, is not
# needed, because a filesystem is grown through the kernel.
FROM --platform=$BUILDPLATFORM docker.io/library/alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS programs
ARG TARGETARCH
# --no-scripts: the install scripts of the packages are for the target architecture and cannot
# run here. None of these packages needs its script.
RUN set -eux; \
    case "$TARGETARCH" in \
      amd64) arch=x86_64 ;; \
      arm64) arch=aarch64 ;; \
      *) echo "unsupported target architecture $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    apk add --no-cache --no-scripts --root /rootfs --initdb --arch "$arch" \
      --keys-dir "/usr/share/apk/keys/$arch" --repositories-file /etc/apk/repositories \
      rsync lvm2 device-mapper thin-provisioning-tools e2fsprogs xfsprogs; \
    apk fetch --no-cache --arch "$arch" --keys-dir "/usr/share/apk/keys/$arch" --output /tmp xfsprogs-extra; \
    tar -xzf /tmp/xfsprogs-extra-*.apk -C /rootfs usr/share/xfsprogs/mkfs; \
    for program in usr/bin/rsync sbin/lvm sbin/dmsetup usr/sbin/thin_check usr/sbin/thin_delta usr/sbin/thin_dump \
        sbin/mkfs.ext4 sbin/mkfs.xfs; do \
      test -x "/rootfs/$program"; \
    done; \
    ls /rootfs/usr/share/xfsprogs/mkfs/lts_*.conf >/dev/null

# ---- final: no shell, no package manager ----
FROM scratch
COPY --from=programs /rootfs /
COPY --from=build /local-path-csi /usr/bin/
# The agent finds the programs by their names, through PATH.
ENV PATH=/usr/bin:/sbin:/usr/sbin
USER 65532:65532
ENTRYPOINT ["/usr/bin/local-path-csi"]
