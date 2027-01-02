# BloodSQL Multi-Stage Container Image (P4.4)
# Note: Requires Blood compiler (`blood` >= v0.0.29) in the builder stage.
# Replace `BLOOD_INSTALL_URL` with the official Anomaly Blood release tarball for your target arch.

FROM debian:bookworm-slim AS builder
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates build-essential && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# If building locally with pre-built Linux binary, copy `./bloodsql` directly into the runtime stage,
# or install `blood` in this stage and run: `blood build --release -o /usr/local/bin/bloodsql`
RUN if [ -x ./bloodsql ]; then cp ./bloodsql /usr/local/bin/bloodsql; \
    elif command -v blood >/dev/null 2>&1; then blood build --release -o /usr/local/bin/bloodsql; \
    else echo "Place Linux bloodsql binary in context or install Blood toolchain" >&2 && exit 1; fi

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 10001 bloodsql && mkdir -p /var/lib/bloodsql && chown bloodsql:bloodsql /var/lib/bloodsql
COPY --from=builder /usr/local/bin/bloodsql /usr/local/bin/bloodsql
USER bloodsql
WORKDIR /var/lib/bloodsql

ENV BLOODSQL_BIND=0.0.0.0
EXPOSE 12080 7401 9100
VOLUME ["/var/lib/bloodsql"]

ENTRYPOINT ["/usr/local/bin/bloodsql"]
CMD ["start", "--bind", "0.0.0.0", "--data", "/var/lib/bloodsql", "--blood-port", "12080", "--peer-port", "7401", "--metrics-port", "9100"]
