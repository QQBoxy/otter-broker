#!/bin/sh
set -eu
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
umask 077
openssl req -newkey rsa:2048 -nodes -x509 -days 1 -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost,IP:127.0.0.1 \
  -keyout "$tmp/key.pem" -out "$tmp/cert.pem" >/dev/null 2>&1
export TEST_TLS_KEY="$tmp/key.pem" TEST_TLS_CERT="$tmp/cert.pem"
export NODE_EXTRA_CA_CERTS="$tmp/cert.pem" XDG_CONFIG_HOME="$tmp/config"
export WRANGLER_SEND_METRICS=false
if [ "${1:-}" = topics ]; then
  node test/topic-local.mjs
else
  node --test test/e2e.mjs
fi
