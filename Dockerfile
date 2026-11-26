FROM golang:1.23-alpine AS build
WORKDIR /src
COPY . .
# go mod tidy resolves and checksums every dependency (writes go.sum), then build.
RUN go mod tidy && CGO_ENABLED=0 go build -ldflags "-s -w" -o /out/shortener ./cmd/shortener

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/shortener /shortener
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/shortener"]
