# syntax=docker/dockerfile:1
ARG REGISTRY_MIRROR=docker.m.daocloud.io
FROM ${REGISTRY_MIRROR}/library/golang:1.27-alpine AS build

ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY} CGO_ENABLED=0

RUN sed -i 's|dl-cdn.alpinelinux.org|mirrors.tuna.tsinghua.edu.cn|g' /etc/apk/repositories \
    && apk add --no-cache ca-certificates git

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/kimimi-gateway ./cmd/kimi-gateway

FROM ${REGISTRY_MIRROR}/library/alpine:3.21
RUN sed -i 's|dl-cdn.alpinelinux.org|mirrors.tuna.tsinghua.edu.cn|g' /etc/apk/repositories \
    && apk add --no-cache ca-certificates tzdata \
    && addgroup -S kimimi && adduser -S -G kimimi kimimi
USER kimimi
COPY --from=build /out/kimimi-gateway /usr/local/bin/kimimi-gateway
COPY --from=build /src/deploy/config.example.yaml /etc/kimimi-gateway/config.example.yaml
EXPOSE 18800
ENTRYPOINT ["/usr/local/bin/kimimi-gateway", "serve"]
CMD ["--config", "/etc/kimimi-gateway/config.yaml"]
