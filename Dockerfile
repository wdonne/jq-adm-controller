FROM alpine:3.23.3 AS builder
ARG TARGETPLATFORM
COPY target/aarch64-unknown-linux-musl/release/jq-adm-controller /target/aarch64-unknown-linux-musl/release/
COPY target/x86_64-unknown-linux-musl/release/jq-adm-controller /target/x86_64-unknown-linux-musl/release/
RUN if [ "$TARGETPLATFORM" = "linux/arm64" ]; then \
    cp /target/aarch64-unknown-linux-musl/release/jq-adm-controller /jq-adm-controller; \
    elif [ "$TARGETPLATFORM" = "linux/amd64" ]; then \
    cp /target/x86_64-unknown-linux-musl/release/jq-adm-controller /jq-adm-controller; \
    fi
RUN apk add ca-certificates && update-ca-certificates

FROM scratch
USER 11000:11000
COPY --from=builder /jq-adm-controller /app/
COPY --from=builder /etc/ssl/certs /etc/ssl/certs
ENTRYPOINT ["/app/jq-adm-controller"]
