#!/bin/sh
set -eu

cd "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
command -v docker >/dev/null 2>&1 || { printf '%s\n' 'Docker is required.' >&2; exit 1; }
docker compose version >/dev/null
umask 077
created=false
if [ ! -e .env ]; then
    if command -v openssl >/dev/null 2>&1; then
        token=$(openssl rand -hex 32)
    else
        token=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
    fi
    # Never overwrite an existing token when two terminals start at once.
    if (set -C; printf 'FLINK_DEBUG_TOKEN=%s\nHOST_BIND=127.0.0.1\nHOST_PORT=8080\n' "$token" > .env) 2>/dev/null; then
        created=true
    fi
fi
if [ ! -f .env ] || [ -L .env ]; then
    printf '%s\n' '.env must be a regular file, not a symbolic link.' >&2
    exit 1
fi
chmod 600 .env
if ! grep -Eq '^FLINK_DEBUG_TOKEN=.+$' .env; then
    if command -v openssl >/dev/null 2>&1; then
        token=$(openssl rand -hex 32)
    else
        token=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
    fi
    replacement=$(mktemp .env.XXXXXX)
    sed '/^FLINK_DEBUG_TOKEN=/d' .env > "$replacement"
    printf '\nFLINK_DEBUG_TOKEN=%s\n' "$token" >> "$replacement"
    chmod 600 "$replacement"
    mv "$replacement" .env
    created=true
fi
if [ -f app.jar ]; then
    export SERVER_BUILD_CONTEXT=.
    export SERVER_DOCKERFILE=Dockerfile
elif [ -f ../../pom.xml ] && [ -d ../../src ]; then
    set -- ../../target/*-desktop.jar
    if [ "$#" -eq 1 ] && [ -f "$1" ]; then
        # The source checkout may already have a usable fat JAR; copy only this JAR.
        context=$(mktemp -d)
        trap 'rm -rf "$context"' 0 HUP INT TERM
        cp "$1" "$context/app.jar"
        awk '
            /^FROM eclipse-temurin:17-jre-jammy$/ { runtime = 1 }
            runtime && /^COPY --from=build / { print "COPY app.jar /opt/app/app.jar"; next }
            runtime { print }
        ' Dockerfile > "$context/Dockerfile"
        export SERVER_BUILD_CONTEXT="$context"
        export SERVER_DOCKERFILE=Dockerfile
    else
        export SERVER_BUILD_CONTEXT=../..
        export SERVER_DOCKERFILE=deploy/server/Dockerfile
    fi
else
    printf '%s\n' 'Expected a release app.jar or the source checkout.' >&2
    exit 1
fi
docker compose up -d --build --wait --wait-timeout 120
binding=$(docker compose port server 8080 | head -n 1)
case "$binding" in 0.0.0.0:*) binding="localhost:${binding##*:}" ;; esac
printf 'Server ready: http://%s\n' "$binding"
if [ "$created" = true ]; then
    printf 'Access token (saved only in local .env): %s\n' "$token"
else
    printf '%s\n' 'Use the access token in your local .env file.'
fi
printf '%s\n' 'Stop: docker compose down. The named volume is retained; analysis sessions are temporary.'
