#!/bin/sh
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
module=github.com/vsinghania/workflow-engine/worker-sdk/go
source=${1:-local}
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' 0
export GOWORK=off

if [ "$source" = local ]; then
    (cd "$root/worker-sdk/go" && go build ./... && go test ./...)
    cmp "$root/LICENSE" "$root/worker-sdk/go/LICENSE"
fi

cd "$consumer"
go mod init example.org/el-capitan-consumer
case "$source" in
    local) go mod edit "-require=$module@v0.0.0" "-replace=$module=$root/worker-sdk/go" ;;
    v*) go get "$module@$source" ;;
    *) printf 'Supply local or a published Go SDK version\n' >&2; exit 2 ;;
esac
cat > main.go <<'GO'
package main

import (
	"log"

	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/stdlib"
)

func main() {
	const endpoint = "http://127.0.0.1:8080"
	const key = "consumer-example"
	if _, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: key}); err != nil {
		log.Fatal(err)
	}
	definition, handler := stdlib.SHA256Registration()
	if _, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint,
		APIKey:     key,
		BrokerURL:  "amqp://127.0.0.1/",
		WorkerID:   "independent-consumer",
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			definition: handler,
		},
	}); err != nil {
		log.Fatal(err)
	}
}
GO
go mod tidy
go run .
