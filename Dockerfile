FROM golang:1.26-alpine AS build
RUN apk add --no-cache ca-certificates
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/faultgate ./cmd/faultgate

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/faultgate /usr/local/bin/faultgate
WORKDIR /data
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/faultgate"]
CMD ["help"]
