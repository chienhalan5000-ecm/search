#!/bin/sh
# Downloads the Go modules. go-platform is private: $1 is the file with the deploy key that can read it, and only it.
# The Dockerfile and test/run.sh both use this, so the key is needed for this one command and nowhere else.
set -eu
repo=github.com/chienhalan5000-ecm/go-platform
known_hosts=$(cd "$(dirname "$0")" && pwd)/known_hosts
export GOPRIVATE="$repo"
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="url.ssh://git@$repo.insteadOf" GIT_CONFIG_VALUE_0="https://$repo"
export GIT_SSH_COMMAND="ssh -i $1 -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$known_hosts"
exec go mod download
