#!/bin/sh
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
module=github.com/vsinghania/el-capitan/sdk/go
source=${1:-local}
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' 0
export GOWORK=off

if [ "$source" = local ]; then
    (cd "$root/sdk/go" && go build ./... && go test ./...)
    cmp "$root/LICENSE" "$root/sdk/go/LICENSE"
fi

cd "$consumer"
go mod init example.org/el-capitan-consumer
case "$source" in
    local) go mod edit "-require=$module@v0.0.0" "-replace=$module=$root/sdk/go" ;;
    v*) go get "$module@$source" ;;
    *) printf 'Supply local or a published Go SDK version\n' >&2; exit 2 ;;
esac
cat > main.go <<'GO'
package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/vsinghania/el-capitan/sdk/go"
	"github.com/vsinghania/el-capitan/sdk/go/stdlib"
)

type prefixHandler struct {
	prefix string
}

func (prefixHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: elcapitan.DefinitionReference{Name: "consumer.prefix", Version: 1}}
}

func (handler prefixHandler) Execute(_ context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	var value string
	if err := json.Unmarshal(task.Input, &value); err != nil {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
	}
	output, err := json.Marshal(handler.prefix + value)
	return elcapitan.Success(output), err
}

func main() {
	const endpoint = "http://127.0.0.1:8080"
	const key = "consumer-example"
	if _, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: endpoint, APIKey: key}); err != nil {
		log.Fatal(err)
	}
	if _, err := elcapitan.NewWorker(elcapitan.WorkerOptions{
		ServiceURL: endpoint,
		APIKey:     key,
		BrokerURL:  "amqp://127.0.0.1/",
		WorkerID:   "independent-consumer",
		Handlers:   []elcapitan.TaskHandler{stdlib.SHA256Handler{}, prefixHandler{prefix: "hello "}},
	}); err != nil {
		log.Fatal(err)
	}
}
GO
go mod tidy
go run .
