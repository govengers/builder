#!/bin/sh
# Gives the kind cluster named $1 a registry of its own with this build's server image and the sandbox's, and
# builds the CLI. For CI's runners, which have Docker: prints the BUILDER_KIND_* variables the suites read,
# for $GITHUB_ENV. Needs IMAGE_LIBRARY and RUNNER_TEMP.
set -eu
cluster="$1"
certificates="$RUNNER_TEMP/registry"
mkdir -p "$certificates"
{
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=kind-registry \
        -addext subjectAltName=DNS:kind-registry,DNS:localhost \
        -keyout "$certificates/tls.key" -out "$certificates/ca.crt"
    chmod 644 "$certificates/tls.key" "$certificates/ca.crt"
    docker run -d --name kind-registry --network kind -p 127.0.0.1:5000:5000 -v "$certificates:/certs:ro" \
        -e REGISTRY_HTTP_TLS_CERTIFICATE=/certs/ca.crt -e REGISTRY_HTTP_TLS_KEY=/certs/tls.key \
        "$IMAGE_LIBRARY/registry:2"
    for node in $(kind get nodes --name "$cluster"); do
        docker exec -i "$node" sh -ec 'mkdir -p /etc/containerd/certs.d/kind-registry:5000 &&
            cat > /etc/containerd/certs.d/kind-registry:5000/hosts.toml' <<'HOSTS'
[host."https://kind-registry:5000"]
  skip_verify = true
HOSTS
        # A pod in a user namespace of its own mounts its /sys and /proc only if the node holds a mount of each
        # that nothing covers; a kind node, itself a container, holds none until they are made.
        docker exec "$node" sh -ec 'mkdir -p /mnt/sys /mnt/proc && mount -t sysfs sysfs /mnt/sys && mount -t proc proc /mnt/proc'
    done
    docker build -f docker/server.Dockerfile --build-arg VERSION=ci -t localhost:5000/builder:ci .
    docker pull "$IMAGE_LIBRARY/alpine:3.22"
    # with a file and a link in its home, which a sandbox's home on the agent's claim has to keep (B178),
    # and a pipe, which it leaves out and says so
    printf 'FROM %s\nRUN mkdir -p /home/builder && echo from-the-image >/home/builder/shipped && ln -s /tmp/linked /home/builder/link && mkfifo /home/builder/pipe\n' \
        "$IMAGE_LIBRARY/alpine:3.22" | docker build -t localhost:5000/sandbox:ci -
    docker push localhost:5000/builder:ci
    docker push localhost:5000/sandbox:ci
    # The suite with standbys rolls a next release over this one: the same tree with one migration more.
    if [ "$cluster" = standbys ]; then
        next="$RUNNER_TEMP/next"
        cp -R . "$next"
        printf -- '-- +goose Up\nSELECT 1;\n' >"$next/internal/database/migrations/99990_next_release.sql"
        docker build -f "$next/docker/server.Dockerfile" --build-arg VERSION=ci-next -t localhost:5000/builder:ci-next "$next"
        docker push localhost:5000/builder:ci-next
    fi
    go build -ldflags=-X=main.version=ci -o "$RUNNER_TEMP/builder" ./cmd/builder
} >&2
echo "BUILDER_KIND_REGISTRY_ADDRESS=$(docker inspect -f '{{.NetworkSettings.Networks.kind.IPAddress}}' kind-registry)"
echo "BUILDER_KIND_REGISTRY_CA=$certificates/ca.crt"
echo "BUILDER_KIND_CLI=$RUNNER_TEMP/builder"
