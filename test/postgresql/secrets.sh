#!/usr/bin/env bash
# Prints the Secrets of the PostgreSQL of the development environment.
# postgresql-auth has the password of the user postgres. postgresql-tls has the
# CA, and the certificate of the server with its key. postgresql-apiserver-tls
# has the CA, and the client certificate of the user apiserver with its key, for
# the certificate authentication. postgresql-uri has the connection string of
# the apiserver, with no password and no TLS parameter.

# The script makes the password, a private CA and the certificates once, in
# test/postgresql/.secrets/, which git ignores. Only the user of the script can
# read them. The next runs use them again, because the volume of PostgreSQL
# keeps the password of the user postgres.
umask 077
set -euo pipefail

dir=$(dirname "$0")/.secrets
namespace=kube-accelerator-health-operator
service=postgresql
database=accelerator_health

mkdir -p "$dir"

if [ ! -s "$dir/password" ]; then
    head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$dir/password"
fi

if [ ! -s "$dir/ca.crt" ] || [ ! -s "$dir/server.crt" ] || [ ! -s "$dir/server.key" ] || [ ! -s "$dir/client.crt" ] ||
    [ ! -s "$dir/client.key" ]; then
    cat > "$dir/openssl.cnf" <<CNF
[req]
distinguished_name = dn
prompt = no

[dn]
CN = $service

[ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign

[server]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:$service, DNS:$service.$namespace, DNS:$service.$namespace.svc, DNS:$service.$namespace.svc.cluster.local, DNS:localhost, IP:127.0.0.1

[client]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = clientAuth
CNF

    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -keyout "$dir/ca.key" -out "$dir/ca.crt" \
        -config "$dir/openssl.cnf" -extensions ca \
        -subj "/CN=kube-accelerator-health-operator PostgreSQL development CA" 2>/dev/null
    openssl req -newkey rsa:2048 -nodes -keyout "$dir/server.key" -out "$dir/server.csr" \
        -config "$dir/openssl.cnf" -subj "/CN=$service" 2>/dev/null
    openssl x509 -req -days 3650 -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
        -out "$dir/server.crt" -extfile "$dir/openssl.cnf" -extensions server 2>/dev/null
    # The common name of the client certificate is the name of the user in PostgreSQL.
    openssl req -newkey rsa:2048 -nodes -keyout "$dir/client.key" -out "$dir/client.csr" \
        -config "$dir/openssl.cnf" -subj "/O=kube-accelerator-health-operator/CN=apiserver" 2>/dev/null
    openssl x509 -req -days 3650 -in "$dir/client.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
        -out "$dir/client.crt" -extfile "$dir/openssl.cnf" -extensions client 2>/dev/null
fi

password=$(cat "$dir/password")

base64file() {
    base64 < "$1" | tr -d '\n'
}

cat <<YAML
apiVersion: v1
kind: Secret
metadata:
  name: postgresql-auth
  namespace: $namespace
stringData:
  password: $password
---
apiVersion: v1
kind: Secret
metadata:
  name: postgresql-tls
  namespace: $namespace
data:
  ca.crt: $(base64file "$dir/ca.crt")
  server.crt: $(base64file "$dir/server.crt")
  server.key: $(base64file "$dir/server.key")
---
apiVersion: v1
kind: Secret
metadata:
  name: postgresql-apiserver-tls
  namespace: $namespace
type: kubernetes.io/tls
data:
  tls.crt: $(base64file "$dir/client.crt")
  tls.key: $(base64file "$dir/client.key")
  ca.crt: $(base64file "$dir/ca.crt")
---
apiVersion: v1
kind: Secret
metadata:
  name: postgresql-uri
  namespace: $namespace
stringData:
  uri: postgres://apiserver@$service.$namespace.svc:5432/$database
YAML
