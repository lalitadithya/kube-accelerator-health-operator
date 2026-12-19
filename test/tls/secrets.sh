#!/usr/bin/env bash
# Prints the Secret apiserver-tls of the development environment: the
# certificate of the apiserver, its key, and the CA that signed it. One
# certificate serves each port of the apiserver: the API and the preflight
# webhook on the secure port, and the incident gRPC API. The script makes the CA
# and the certificate once, in test/tls/.secrets/, which git ignores. Only the
# user of the script can read them. It also writes values.yaml there, with the
# values of the chart: the name of the Secret, and the CA as caBundle.
umask 077
set -euo pipefail

dir=$(dirname "$0")/.secrets
namespace=kube-accelerator-health-operator
service=apiserver

mkdir -p "$dir"

if [ ! -s "$dir/ca.crt" ] || [ ! -s "$dir/tls.crt" ] || [ ! -s "$dir/tls.key" ]; then
    cat > "$dir/openssl.cnf" <<CNF
[req]
distinguished_name = dn
prompt = no

[dn]
CN = $service.$namespace.svc

[ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign

[server]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:$service, DNS:$service.$namespace, DNS:$service.$namespace.svc, DNS:$service.$namespace.svc.cluster.local
CNF

    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -keyout "$dir/ca.key" -out "$dir/ca.crt" \
        -config "$dir/openssl.cnf" -extensions ca -subj "/CN=kube-accelerator-health-operator development CA" \
        2>/dev/null
    openssl req -newkey rsa:2048 -nodes -keyout "$dir/tls.key" -out "$dir/tls.csr" -config "$dir/openssl.cnf" \
        2>/dev/null
    openssl x509 -req -days 3650 -in "$dir/tls.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
        -out "$dir/tls.crt" -extfile "$dir/openssl.cnf" -extensions server 2>/dev/null
fi

# The values of the chart, with the CA bundle as a block of YAML.
{
    echo "apiserver:"
    echo "  tls:"
    echo "    secretName: apiserver-tls"
    echo "    caBundle: |"
    sed 's/^/      /' "$dir/ca.crt"
} > "$dir/values.yaml"

base64file() {
    base64 < "$1" | tr -d '\n'
}

cat <<YAML
apiVersion: v1
kind: Secret
metadata:
  name: apiserver-tls
  namespace: $namespace
type: kubernetes.io/tls
data:
  tls.crt: $(base64file "$dir/tls.crt")
  tls.key: $(base64file "$dir/tls.key")
  ca.crt: $(base64file "$dir/ca.crt")
YAML
