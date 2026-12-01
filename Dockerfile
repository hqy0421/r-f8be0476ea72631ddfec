FROM golang:1.23-bookworm AS build
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/servicefederator ./cmd/servicefederator \
    && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/servicefederator /app/servicefederator
COPY --from=build --chown=nonroot:nonroot /out/data /data
EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["/app/servicefederator"]
CMD ["-listen",":8080","-db","/data/servicefederator.db"]
