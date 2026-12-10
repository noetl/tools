#!/usr/bin/env bash
# Generate a throwaway test PKI into DIR (default: current directory):
#   ca.pem / ca.key              self-signed test CA (EC P-256)
#   other-ca.pem / other-ca.key  a second, unrelated CA (for "untrusted" checks)
#   server.pem / server.key      server certificate for CN/SAN DNS:localhost,
#                                issued by ca.pem (deliberately no IP SAN)
#   server-ip.pem / server-ip.key  server certificate for SAN IP:127.0.0.1 only,
#                                issued by ca.pem
# Valid from 2020-01-01 (so a clock running slightly behind still accepts them)
# for about 100 years.  Needs only `openssl`; 3.4 or later honours
# -not_before / -not_after, older versions fall back to "now" + 100 years.
set -euo pipefail

dir="${1:-.}"
mkdir -p "$dir"
cd "$dir"

if openssl x509 -help 2>&1 | grep -q -- '-not_before'; then
  validity=(-not_before 20200101000000Z -not_after 21200101000000Z)
else
  validity=(-days 36500)
fi

cat > ca.ext <<'EXT'
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
EXT
for san in DNS:localhost IP:127.0.0.1; do
  cat > "server-${san%%:*}.ext" <<EXT
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = $san
authorityKeyIdentifier = keyid
EXT
done

for ca in ca other-ca; do
  openssl ecparam -name prime256v1 -genkey -noout -out "$ca.key"
  openssl req -new -key "$ca.key" -subj "/CN=noetl-tools test $ca" -out "$ca.csr"
  openssl x509 -req -in "$ca.csr" -signkey "$ca.key" "${validity[@]}" -sha256 \
    -extfile ca.ext -set_serial 1 -out "$ca.pem"
done

serial=2
for pair in "server localhost DNS" "server-ip 127.0.0.1 IP"; do
  read -r name cn ext <<<"$pair"
  openssl ecparam -name prime256v1 -genkey -noout -out "$name.key"
  openssl req -new -key "$name.key" -subj "/CN=$cn" -out "$name.csr"
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca.key -set_serial "$serial" \
    "${validity[@]}" -sha256 -extfile "server-$ext.ext" -out "$name.pem"
  serial=$((serial + 1))
done

rm -f ./*.csr ./*.ext
chmod 600 ./*.key
