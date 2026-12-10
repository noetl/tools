#!/usr/bin/env bash
# Generate a throwaway test PKI into DIR (default: current directory):
#   ca.pem / ca.key              self-signed test CA (EC P-256)
#   other-ca.pem / other-ca.key  a second, unrelated CA (for "untrusted" checks)
#   server.pem / server.key      server certificate for CN/SAN DNS:localhost,
#                                issued by ca.pem (deliberately no IP SAN)
# Valid for 100 years.  Needs only `openssl`.
set -euo pipefail

dir="${1:-.}"
mkdir -p "$dir"
cd "$dir"

cat > ca.ext <<'EXT'
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
EXT
cat > server.ext <<'EXT'
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost
authorityKeyIdentifier = keyid
EXT

for ca in ca other-ca; do
  openssl ecparam -name prime256v1 -genkey -noout -out "$ca.key"
  openssl req -new -key "$ca.key" -subj "/CN=noetl-tools test $ca" -out "$ca.csr"
  openssl x509 -req -in "$ca.csr" -signkey "$ca.key" -days 36500 -sha256 \
    -extfile ca.ext -set_serial 1 -out "$ca.pem"
done

openssl ecparam -name prime256v1 -genkey -noout -out server.key
openssl req -new -key server.key -subj "/CN=localhost" -out server.csr
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -set_serial 2 \
  -days 36500 -sha256 -extfile server.ext -out server.pem

rm -f ./*.csr ./*.ext
chmod 600 ./*.key
