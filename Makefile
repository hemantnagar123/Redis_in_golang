.PHONY: build test race fuzz bench vet fmt check docker run clean

BIN := bin/redis-go

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BIN) ./cmd/server

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

fuzz:
	go test -run xxx -fuzz FuzzReadCommand -fuzztime 30s ./internal/resp
	go test -run xxx -fuzz FuzzRoundTrip -fuzztime 15s ./internal/resp

vet:
	go vet ./...

fmt:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run gofmt -w ." && exit 1)

check: fmt vet race

# Needs redis-benchmark (apt install redis-tools) and a running server (make run).
bench:
	redis-benchmark -p 6379 -t set,get,incr,lpush,lpop -n 200000 -c 50 -q
	redis-benchmark -p 6379 -t set,get -n 500000 -c 50 -P 16 -q

run: build
	$(BIN) --dir . --ui-addr 127.0.0.1:8080

docker:
	docker build -t redis-go:local .

clean:
	rm -rf bin
