#!/usr/bin/env bash
# Installs the three modules of this project at one version, in new modules outside this checkout,
# and builds and runs programs that use them.
#
#   check.sh <version>
#
# Where Go gets the modules from is up to the caller, by the settings of Go and Git: ci.yml has this
# checkout, and release.yml the public proxy. Either way each module has to be the commit that is
# checked out here. TRIES is how often to ask for a module, with 15 seconds in between.
# EXYRON_REDIS_URL names a Redis for the programs, which leave their keys there.
set -euo pipefail

version=$1
: "${EXYRON_REDIS_URL:?names no Redis}"
root=github.com/DragonUncaged/exyron-go
modules=("$root" "$root/redisstore" "$root/rpc")
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
checkout=$(git -C "$here" rev-parse --show-toplevel)
commit=$(git -C "$here" rev-parse HEAD)
work=$(mktemp -d)
export GOWORK=off GOFLAGS='' GOMODCACHE="$work/cache" # nothing that was downloaded before

fail() {
  echo "::error::$*"
  exit 1
}

# at fails unless the module in the current folder uses $1 at the wanted version, unreplaced.
at() {
  local listed
  listed=$(go list -m "$1")
  echo "listed: $listed"
  [ "$listed" = "$1 $version" ] || fail "wanted $1 $version, and got $listed"
}

go version
go env | grep -E '^(GOPROXY|GONOPROXY|GOSUMDB|GONOSUMDB)='

cd "$work"
for module in "${modules[@]}"; do
  echo "== $module@$version comes from the commit $commit, and is complete"
  for ((try = 1; ; try++)); do
    if go mod download -x -json "$module@$version" > download.json; then break; fi
    cat download.json
    [ "$try" -lt "${TRIES:-1}" ] || fail "$module@$version cannot be fetched"
    sleep 15
  done
  origin=$(jq -c .Origin "$(jq -r .Info download.json)")
  echo "origin: $origin"
  [ "$(jq -r .Hash <<< "$origin")" = "$commit" ] || fail "$module@$version is not the commit $commit"
  folder=$(jq -r .Dir download.json)
  cmp "$checkout/LICENSE" "$folder/LICENSE" || fail "$module@$version lacks the licence"
  if [ "$module" = "$root" ]; then
    cmp "$checkout/spec/LICENSE" "$folder/spec/LICENSE" || fail "$module@$version lacks the licence of spec"
  fi
done

# Each one alone, so that its own go.mod has to name the right version of the main library. With all
# three in one command, Go would take the highest version that any of them names.
for module in "${modules[@]}"; do
  echo "== $module@$version alone"
  mkdir -p "$work/alone/$module"
  cd "$work/alone/$module"
  go mod init example.com/alone
  go get "$module@$version" || fail "$module@$version cannot be installed"
  at "$module"
  at "$root"
done

echo "== All three in one module, with three programs"
mkdir -p "$work/all/readme"
cd "$work/all"
awk '/^```go$/ { on = 1; next } /^```$/ && on { exit } on' "$checkout/README.md" > readme/main.go
cp -R "$here/redisstore" "$here/rpc" .
go mod init example.com/all
go get "${modules[@]/%/@$version}"
go mod tidy
go mod verify
cat go.mod
for module in "${modules[@]}"; do at "$module"; done
mkdir bin
go build -o bin/ ./...

# run fails unless the program $1 prints $2 and nothing else.
run() {
  local printed
  printed=$(timeout 60 "bin/$1") || fail "the program $1 failed"
  echo "$1 printed: $printed"
  [ "$printed" = "$2" ] || fail "the program $1 should print: $2"
}
run readme 'mail to ada@example.com'
run redisstore 'Hello, Ada'
run rpc '"Hello, Ada"'
