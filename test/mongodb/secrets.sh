#!/usr/bin/env bash
# Prints the Secrets of the MongoDB of the development environment. mongodb-auth
# has the user root, its password, and the X.509 user of the apiserver.
# mongodb-keyfile has the key file of the replica set. mongodb-tls has the CA,
# and the certificate of the server with its key in one file.
# mongodb-apiserver-tls has the CA, and the client certificate of the apiserver
# with its key, for the X.509 authentication. mongodb-uri has the connection
# string of the apiserver, with TLS and no user.

# The script makes the password, the key file, a private CA and the
# certificates once, in test/mongodb/.secrets/, which git ignores. Only the user
# of the script can read them. The next runs use them again, because the volume
# of MongoDB keeps the users and the key.
umask 077
set -euo pipefail

dir=$(dirname "$0")/.secrets
namespace=kube-accelerator-health-operator
member=mongodb-0.mongodb

mkdir -p "$dir"

if [ ! -s "$dir/password" ]; then
    head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$dir/password"
fi

# A key file has from 6 to 1024 characters of base64.
if [ ! -s "$dir/keyfile" ]; then
    head -c 756 /dev/urandom | base64 | tr -d '\n' > "$dir/keyfile"
fi

# The server certificate is also the client certificate of the member, so it has both usages.
if [ ! -s "$dir/ca.crt" ] || [ ! -s "$dir/server.pem" ] || [ ! -s "$dir/client.crt" ] ||
    [ ! -s "$dir/client.key" ]; then
    cat > "$dir/openssl.cnf" <<CNF
[req]
distinguished_name = dn
prompt = no

[dn]
CN = $member

[ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign

[server]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = DNS:$member, DNS:$member.$namespace.svc, DNS:$member.$namespace.svc.cluster.local, DNS:localhost, IP:127.0.0.1

[client]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = clientAuth
CNF

    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -keyout "$dir/ca.key" -out "$dir/ca.crt" \
        -config "$dir/openssl.cnf" -extensions ca \
        -subj "/CN=kube-accelerator-health-operator MongoDB development CA" 2>/dev/null
    openssl req -newkey rsa:2048 -nodes -keyout "$dir/server.key" -out "$dir/server.csr" \
        -config "$dir/openssl.cnf" -subj "/O=mongodb/CN=$member" 2>/dev/null
    openssl x509 -req -days 3650 -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
        -out "$dir/server.crt" -extfile "$dir/openssl.cnf" -extensions server 2>/dev/null
    cat "$dir/server.crt" "$dir/server.key" > "$dir/server.pem"
    openssl req -newkey rsa:2048 -nodes -keyout "$dir/client.key" -out "$dir/client.csr" \
        -config "$dir/openssl.cnf" -subj "/O=kube-accelerator-health-operator/CN=apiserver" 2>/dev/null
    openssl x509 -req -days 3650 -in "$dir/client.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
        -out "$dir/client.crt" -extfile "$dir/openssl.cnf" -extensions client 2>/dev/null
fi

password=$(cat "$dir/password")
keyfile=$(cat "$dir/keyfile")

# The X.509 user of the apiserver: the subject of its client certificate, in the form of RFC 2253.
x509_user=$(openssl x509 -in "$dir/client.crt" -noout -subject -nameopt RFC2253 | sed 's/^subject= *//')

base64file() {
    base64 < "$1" | tr -d '\n'
}

cat <<YAML
apiVersion: v1
kind: Secret
metadata:
  name: mongodb-auth
  namespace: $namespace
stringData:
  username: root
  password: $password
  apiserver-x509-user: "$x509_user"
---
apiVersion: v1
kind: Secret
metadata:
  name: mongodb-keyfile
  namespace: $namespace
stringData:
  keyfile: $keyfile
---
apiVersion: v1
kind: Secret
metadata:
  name: mongodb-tls
  namespace: $namespace
data:
  ca.crt: $(base64file "$dir/ca.crt")
  server.pem: $(base64file "$dir/server.pem")
---
apiVersion: v1
kind: Secret
metadata:
  name: mongodb-apiserver-tls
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
  name: mongodb-uri
  namespace: $namespace
stringData:
  uri: mongodb://$member:27017/?replicaSet=rs0&tls=true
YAML
