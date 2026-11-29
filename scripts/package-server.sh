#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
version=
jar=
output="$root/target/server-release"
while [ "$#" -gt 0 ]; do
    [ "$#" -ge 2 ] || { printf '%s\n' 'Options require values.' >&2; exit 1; }
    case "$1" in
        --version) version=$2 ;;
        --jar) jar=$2 ;;
        --output) output=$2 ;;
        *) printf 'Unknown option: %s\n' "$1" >&2; exit 1 ;;
    esac
    shift 2
done
printf '%s\n' "$version" | grep -Eq '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$' || {
    printf '%s\n' 'Use --version X.Y.Z.' >&2; exit 1;
}
if [ -z "$jar" ]; then
    set -- "$root"/target/*-desktop.jar
    [ "$#" -eq 1 ] && [ -f "$1" ] || { printf '%s\n' 'Supply --jar with the packaged desktop/server fat JAR.' >&2; exit 1; }
    jar=$1
fi
[ -f "$jar" ] && [ ! -L "$jar" ] || { printf '%s\n' 'Expected a regular application JAR.' >&2; exit 1; }
jar=$(CDPATH= cd -- "$(dirname -- "$jar")" && printf '%s/%s' "$(pwd)" "$(basename -- "$jar")")
mkdir -p "$output"
output=$(CDPATH= cd -- "$output" && pwd)
name="flink-debug-tool-server-$version"
[ ! -e "$output/$name.zip" ] || { printf '%s\n' 'The versioned ZIP already exists.' >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf "$work"' 0 HUP INT TERM
bundle="$work/$name"
mkdir -p "$bundle"
cp "$jar" "$bundle/app.jar"
cp "$root/deploy/server/compose.yaml" "$root/deploy/server/start.sh" "$root/deploy/server/.env.example" "$root/deploy/server/README.md" "$root/LICENSE" "$bundle/"
sed -e 's@SERVER_BUILD_CONTEXT:-../..@SERVER_BUILD_CONTEXT:-.@' \
    -e 's@SERVER_DOCKERFILE:-deploy/server/Dockerfile@SERVER_DOCKERFILE:-Dockerfile@' \
    "$root/deploy/server/compose.yaml" > "$bundle/compose.yaml"
# Reuse exactly the runtime stage; the release bundle has no Maven/source dependency.
awk '
    /^FROM eclipse-temurin:17-jre-jammy$/ { runtime = 1 }
    runtime && /^COPY --from=build / { print "COPY app.jar /opt/app/app.jar"; next }
    runtime { print }
' "$root/deploy/server/Dockerfile" > "$bundle/Dockerfile"
grep -q '^COPY app.jar /opt/app/app.jar$' "$bundle/Dockerfile"
if grep -Eq 'maven|--from=build' "$bundle/Dockerfile"; then
    printf '%s\n' 'Release Dockerfile unexpectedly requires the source build.' >&2; exit 1
fi
chmod 755 "$bundle/start.sh"
(cd "$work" && zip -q -r "$output/$name.zip" "$name")
python3 - "$output/$name.zip" <<'PY'
import hashlib
import sys
from pathlib import Path
from zipfile import ZipFile
p = Path(sys.argv[1])
with ZipFile(p) as archive:
    files = {name.split('/', 1)[1] for name in archive.namelist() if not name.endswith('/')}
    assert files == {'app.jar', 'Dockerfile', 'compose.yaml', 'start.sh', '.env.example', 'README.md', 'LICENSE'}
    assert archive.testzip() is None
digest = hashlib.sha256()
with p.open('rb') as source:
    for data in iter(lambda: source.read(1024 * 1024), b''):
        digest.update(data)
(p.parent / 'SHA256SUMS.txt').write_text(digest.hexdigest() + '  ' + p.name + '\n', encoding='ascii')
print('Packaged:', p.name)
print('SHA-256:', digest.hexdigest())
PY
