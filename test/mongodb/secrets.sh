#!/usr/bin/env bash
# Prints the Secrets of the MongoDB of the development environment. mongodb-auth
# has the user root, its password, and the password of the user apiserver.
# mongodb-keyfile has the key file of the replica set. mongodb-uri has the
# connection string of the apiserver, with the user apiserver. The script makes
# the passwords and the key file once, in test/mongodb/.secrets/, which git
# ignores. Only the user of the script can read them. The next runs use them
# again, because the volume of MongoDB keeps the users and the key.
umask 077
set -euo pipefail

dir=$(dirname "$0")/.secrets
namespace=kube-accelerator-health-operator

mkdir -p "$dir"

for name in password apiserver-password; do
    if [ ! -s "$dir/$name" ]; then
        head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$dir/$name"
    fi
done

# A key file has from 6 to 1024 characters of base64.
if [ ! -s "$dir/keyfile" ]; then
    head -c 756 /dev/urandom | base64 | tr -d '\n' > "$dir/keyfile"
fi

password=$(cat "$dir/password")
apiserver_password=$(cat "$dir/apiserver-password")
keyfile=$(cat "$dir/keyfile")

cat <<YAML
apiVersion: v1
kind: Secret
metadata:
  name: mongodb-auth
  namespace: $namespace
stringData:
  username: root
  password: $password
  apiserver-password: $apiserver_password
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
  name: mongodb-uri
  namespace: $namespace
stringData:
  uri: mongodb://apiserver:$apiserver_password@mongodb-0.mongodb:27017/?replicaSet=rs0&authSource=admin
YAML
