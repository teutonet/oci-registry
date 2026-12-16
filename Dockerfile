FROM docker.io/library/rust:1.100.1-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS builder

WORKDIR /repo

COPY Cargo.toml Cargo.lock /repo/
COPY benches /repo/benches
COPY src /repo/src

RUN \
	RUSTFLAGS='-C target-feature=+crt-static' cargo build --release --locked --target "$(rustc --print host-tuple)" && \
	cp "target/$(rustc --print host-tuple)/release/oci-registry" /oci-registry && \
	strip /oci-registry

FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /oci-registry /usr/local/bin/oci-registry
USER 65532:65532
EXPOSE 8080
ENV \
	SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
	LISTEN=0.0.0.0:8080 \
	RUST_LOG=info,actix-web=debug
ENTRYPOINT ["/usr/local/bin/oci-registry"]
