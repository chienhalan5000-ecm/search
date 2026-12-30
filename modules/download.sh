#!/bin/sh
# Downloads the Go modules. Two of them are private, and a deploy key of GitHub opens one repo only. $1 is the folder with the
# keys, go_platform_key and inbox_key. The host name in the URL of a repo is the name of its key file, so ssh takes that key.
# The Dockerfile and test/run.sh both use this, so the keys are needed for this one command and nowhere else.
set -eu
org=chienhalan5000-ecm
known_hosts=$(cd "$(dirname "$0")" && pwd)/known_hosts
export GOPRIVATE="github.com/$org"
export GIT_CONFIG_COUNT=2
export GIT_CONFIG_KEY_0="url.ssh://git@go_platform_key/$org/go-platform.insteadOf" GIT_CONFIG_VALUE_0="https://github.com/$org/go-platform"
export GIT_CONFIG_KEY_1="url.ssh://git@inbox_key/$org/inbox.insteadOf" GIT_CONFIG_VALUE_1="https://github.com/$org/inbox"
export GIT_SSH_COMMAND="ssh -o HostName=github.com -o HostKeyAlias=github.com -o IdentityFile=$1/%n -o IdentitiesOnly=yes \
  -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$known_hosts"
exec go mod download
