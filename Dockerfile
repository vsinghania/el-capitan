FROM public.ecr.aws/docker/library/golang:1.27.5-alpine AS build

WORKDIR /src
ENV CGO_ENABLED=0 GOWORK=off

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/workflow-engine/ ./cmd/workflow-engine/
COPY internal/ ./internal/
RUN go build -mod=readonly -trimpath -o /out/workflow-engine ./cmd/workflow-engine

FROM public.ecr.aws/docker/library/alpine:3.23

RUN apk upgrade --no-cache && apk add --no-cache ca-certificates
COPY --from=build /out/workflow-engine /usr/local/bin/workflow-engine

USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/workflow-engine"]
CMD ["serve"]
