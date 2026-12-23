#!/bin/sh
# Forms a 3-node BunnyMQ cluster whose links use mutual TLS (cluster_tls) and
# checks it with check.py, then starts a fourth node whose certificate another
# CA signed and checks that it is kept out. Everything runs in containers and
# is removed at the end. BUNNYMQ_IMAGE names an image to test instead of
# building one from this repository.
set -eu
cd "$(dirname "$0")"
if [ -z "${BUNNYMQ_IMAGE:-}" ]; then
    echo "building bunnymq:tls-test from this repository"
    docker build -q -t bunnymq:tls-test ../.. >/dev/null
fi
C="docker compose -p bunnymq-tls-test"
cleanup() { $C --profile rogue --profile check down -v --remove-orphans >/dev/null 2>&1 || true; }
trap 'cleanup; rm -rf certs' EXIT INT TERM
cleanup
rm -rf certs && mkdir certs

# Certificates: a CA and a certificate per node, and a rogue one of another CA.
docker run --rm -v "$PWD/certs:/certs" --entrypoint sh alpine/openssl -c '
set -e
cd /certs
mkca() { openssl req -x509 -newkey rsa:2048 -nodes -keyout $1.key -out $1.pem -subj "/CN=$1" -days 2 >/dev/null 2>&1; }
mknode() { # name ca
    openssl req -newkey rsa:2048 -nodes -keyout $1.key -out $1.csr -subj "/CN=$1" >/dev/null 2>&1
    printf "subjectAltName=DNS:$1\nextendedKeyUsage=serverAuth,clientAuth\n" > $1.ext
    openssl x509 -req -in $1.csr -CA $2.pem -CAkey $2.key -CAcreateserial -out $1.pem -days 2 -extfile $1.ext >/dev/null 2>&1
}
mkca ca; mkca otherca
for n in n1 n2 n3; do mknode $n ca; done
mknode rogue otherca
sed -i "s/DNS:rogue/DNS:n4/" rogue.ext && openssl x509 -req -in rogue.csr -CA otherca.pem -CAkey otherca.key -CAcreateserial -out rogue.pem -days 2 -extfile rogue.ext >/dev/null 2>&1
chmod 644 *
'

$C build -q check >/dev/null 2>&1
$C up -d --wait n1 n2 n3 >/dev/null 2>&1 || { $C logs --no-color --tail 30 n1 n2 n3; exit 1; }
$C --profile rogue up -d n4 >/dev/null 2>&1
if $C --profile check run --rm check; then
    echo "tls: ok"
else
    echo "tls: FAILED"
    $C logs --no-color --tail 20 n1 n4
    exit 1
fi
