FROM docker.io/library/rust:1.100-trixie AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
        clang libbpf-dev libcap2-bin linux-libc-dev \
    && rm -rf /var/lib/apt/lists/*
# clang's bpf target needs the native linux asm headers on amd64 and arm64.
RUN mkdir -p /bpf-include && ln -s "/usr/include/$(gcc -dumpmachine)/asm" /bpf-include/asm
ENV CPATH=/bpf-include
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY weiche/Cargo.toml ./weiche/
COPY weiche-http ./weiche-http
COPY weiche-gtwapi ./weiche-gtwapi
RUN mkdir -p weiche/src \
    && printf 'fn main() {}\n' > weiche/src/main.rs \
    && cargo build --locked --release -p weiche \
    && cargo clean --release -p weiche \
    && rm -rf weiche/src

COPY weiche/src ./weiche/src
# keep libbpf, the elf loader and their transitive dependencies in the image.
# keep file capabilities off the controller and readiness probe entrypoint.
RUN cargo build --release --locked -p weiche --bin weiche \
    && install -Ds target/release/weiche /rootfs/usr/local/bin/weiche \
    && cp /rootfs/usr/local/bin/weiche /rootfs/usr/local/bin/weiche-bpf \
    && setcap cap_bpf,cap_perfmon=ep /rootfs/usr/local/bin/weiche-bpf \
    && ldd target/release/weiche > /tmp/libs \
    && awk '$2 == "=>" { print $3 } $1 ~ /^\// { print $1 }' /tmp/libs \
       | xargs -I SO install -Dm755 SO /rootfs/SO \
    && mkdir -m 0700 /traffic

FROM scratch
# no_thp stops mimalloc requests. also opt out on hosts with THP set to always.
ENV MIMALLOC_ALLOW_THP=0
COPY --from=builder /rootfs/ /
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder --chown=65532:65532 /traffic/ /var/lib/weiche-traffic/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/weiche"]
