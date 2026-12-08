FROM golang:1 AS build
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY} CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN go vet ./... && go test ./... && go build -o /out/client .

FROM scratch
COPY --from=build /out/client /client
ENTRYPOINT ["/client"]
