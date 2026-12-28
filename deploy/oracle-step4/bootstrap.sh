#!/bin/sh
set -eu
umask 077
mkdir -p identity secrets
if [ -e controller.env ] || [ -e identity/ca.key ]; then
    echo 'Existing deployment identity; refusing to overwrite' >&2
    exit 1
fi
openssl rand -hex 32 > secrets/bootstrap-password
openssl rand -hex 32 > secrets/app-password
openssl req -new -x509 -newkey ed25519 -nodes -days 365 -subj '/CN=Compute Fabric Step 4 CA' -keyout identity/ca.key -out identity/ca.pem -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl req -new -newkey ed25519 -nodes -subj '/CN=localhost' -keyout identity/server.key -out identity/server.csr
printf '%s\n' 'basicConstraints=critical,CA:FALSE' 'keyUsage=critical,digitalSignature' 'extendedKeyUsage=serverAuth' 'subjectAltName=DNS:localhost,IP:127.0.0.1' > identity/server.ext
openssl x509 -req -in identity/server.csr -CA identity/ca.pem -CAkey identity/ca.key -CAcreateserial -days 90 -extfile identity/server.ext -out identity/server.pem
for owner in step4-sum step4-fault step5-owner; do
    openssl rand -hex 32 > "secrets/$owner-token"
done
{
    printf '['
    separator=''
    for owner in step4-sum step4-fault step5-owner; do
        digest=$(tr -d '\n' < "secrets/$owner-token" | sha256sum | cut -d ' ' -f 1)
        printf '%s{"owner":"%s","subject":"cli","sha256":"%s","scopes":["jobs:submit","jobs:read","devices:read"]}' "$separator" "$owner" "$digest"
        separator=','
    done
    printf ']\n'
} > identity/callers.json
cat > controller.env <<EOF
FABRIC_DATABASE_URL=postgres://fabric:$(cat secrets/app-password)@database:5432/fabric?sslmode=disable
FABRIC_HTTP_ADDR=0.0.0.0:8443
FABRIC_GRPC_ADDR=0.0.0.0:8444
FABRIC_TLS_CERT=/identity/server.pem
FABRIC_TLS_KEY=/identity/server.key
FABRIC_CA_CERT=/identity/ca.pem
FABRIC_CA_KEY=/identity/ca.key
FABRIC_CALLERS_FILE=/identity/callers.json
EOF
# PostgreSQL runs under its own container account. Only these two mounted
# bootstrap secrets require container-readable permissions; the directory is private.
chmod 0444 secrets/bootstrap-password secrets/app-password
# Give the non-root Controller container exclusive access to its signing keys.
cp identity/ca.pem ca.pem
sudo -n chown 10001:10001 identity identity/*
