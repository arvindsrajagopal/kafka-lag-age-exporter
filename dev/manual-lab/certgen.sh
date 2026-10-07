#!/bin/sh
# Generates the lab's private CA and certificates into /secrets (git-ignored, never committed).
# Idempotent: existing files are kept. ROTATE_METRICS=1 reissues only the exporter's /metrics
# server certificate (for the rotation scenario). Certificate CNs become ACL principals.
set -e
apk add --no-cache openssl >/dev/null
DIR=/secrets
DAYS=30
mkdir -p "$DIR"
cd "$DIR"

if [ ! -f ca.pem ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca-key.pem -out ca.pem -days "$DAYS" \
    -subj "/CN=lag-age-lab-ca" 2>/dev/null
fi

issue() {  # issue <file-name> <common-name> [subjectAltName]
  name=$1 cn=$2 san=$3
  if [ -f "$name.pem" ] && [ "$FORCE" != "$name" ]; then return 0; fi
  if [ -n "$san" ]; then
    openssl req -newkey rsa:2048 -nodes -keyout "$name-key.pem" -out "$name.csr" \
      -subj "/CN=$cn" -addext "subjectAltName=$san" 2>/dev/null
  else
    openssl req -newkey rsa:2048 -nodes -keyout "$name-key.pem" -out "$name.csr" \
      -subj "/CN=$cn" 2>/dev/null
  fi
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days "$DAYS" \
    -copy_extensions copy -out "$name.pem" 2>/dev/null
  cat "$name.pem" "$name-key.pem" > "$name.keystore.pem"
  rm -f "$name.csr"
  echo "issued $name (CN=$cn)"
}

[ "$ROTATE_METRICS" = "1" ] && FORCE=metrics-server

issue broker broker "DNS:broker1,DNS:broker2,DNS:broker3,DNS:localhost"
issue admin admin
issue exporter exporter
issue producer producer
issue consumer consumer
issue metrics-server exporter-metrics "DNS:exporter,DNS:localhost,IP:127.0.0.1"
issue prometheus prometheus

for principal in admin producer consumer; do
  cat > "$principal.properties" <<EOF
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/secrets/ca.pem
ssl.keystore.type=PEM
ssl.keystore.location=/secrets/$principal.keystore.pem
EOF
done

chmod 644 "$DIR"/*
echo "certificates ready in $DIR"
