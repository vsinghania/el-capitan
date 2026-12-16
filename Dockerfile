FROM public.ecr.aws/docker/library/golang:1.27.5-alpine AS build

WORKDIR /src
ENV CGO_ENABLED=0 GOWORK=off

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/workflow-engine/ ./cmd/workflow-engine/
COPY internal/ ./internal/
RUN go build -mod=readonly -trimpath -o /out/workflow-engine ./cmd/workflow-engine
COPY LICENSE ./
COPY scripts/collect-go-licenses.sh ./scripts/
RUN sh scripts/collect-go-licenses.sh /out/licenses engine

FROM public.ecr.aws/docker/library/alpine:3.23

ARG VERSION=development
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/vsinghania/workflow-engine" \
      org.opencontainers.image.description="El Capitan durable multi-tenant workflow orchestration engine" \
      org.opencontainers.image.version="$VERSION" \
      org.opencontainers.image.revision="$REVISION" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates
COPY --from=build /out/workflow-engine /usr/local/bin/workflow-engine
COPY --from=build /out/licenses/ /usr/share/licenses/el-capitan/

USER 65534:65534
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/workflow-engine"]
CMD ["serve"]
