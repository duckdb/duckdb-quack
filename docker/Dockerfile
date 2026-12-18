FROM alpine:3.25

ARG DUCKDB_VERSION=v2.0.1
ARG DUCKDB_SHA256_AMD64=a4b71ca703c143b1ee198a1d2d4c49778fc6660157098782acb94973a3ebcea1
ARG DUCKDB_SHA256_ARM64=70b9c629688ba8a76e15021b4b9e2ee5687e04d835d2d2f14367ea698bcca913

RUN set -euo pipefail; \
	apk add --no-cache libstdc++; \
	case "$(apk --print-arch)" in \
		x86_64) arch=amd64; sha256=$DUCKDB_SHA256_AMD64 ;; \
		aarch64) arch=arm64; sha256=$DUCKDB_SHA256_ARM64 ;; \
		*) echo "unsupported architecture: $(apk --print-arch)" >&2; exit 1 ;; \
	esac; \
	wget -qO /tmp/duckdb.tar.gz \
		"https://github.com/duckdb/duckdb/releases/download/${DUCKDB_VERSION}/duckdb-cli-linux-${arch}-musl.tar.gz"; \
	echo "${sha256}  /tmp/duckdb.tar.gz" | sha256sum -c -; \
	tar -xzf /tmp/duckdb.tar.gz -C /usr/local/bin duckdb; \
	rm /tmp/duckdb.tar.gz; \
	adduser -D -u 1000 -h /home/duckdb duckdb; \
	install -d -o duckdb -g duckdb /data

COPY quack-server.sh /usr/local/bin/quack-server
RUN chmod 0755 /usr/local/bin/quack-server

USER duckdb
ENV HOME=/home/duckdb
# Installed at build time so the server does not download extensions when it starts.
RUN duckdb -init /dev/null -c "INSTALL quack; LOAD quack;"

WORKDIR /data
ENV QUACK_LISTEN=quack:0.0.0.0:9494 \
	QUACK_ALLOW_OTHER_HOSTNAME=true
EXPOSE 9494
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s \
	CMD port="${QUACK_LISTEN##*:}"; case "$port" in '' | *[!0-9]*) port=9494 ;; esac; \
		nc -w 2 127.0.0.1 "$port" </dev/null || exit 1
ENTRYPOINT ["quack-server"]
