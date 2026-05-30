.PHONY: all build sidecar collector storage example clean deps

all: build

build: sidecar collector storage

deps:
	go mod download

sidecar:
	go build -o bin/sidecar ./sidecar

collector:
	go build -o bin/collector ./collector

storage:
	go build -o bin/storage ./storage

example:
	go build -o bin/business_app ./example

run-storage:
	go run ./storage -config ./configs/config.yaml

run-collector:
	go run ./collector -config ./configs/config.yaml

run-sidecar:
	go run ./sidecar -config ./configs/config.yaml

run-example:
	go run ./example/business_app.go

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

clean:
	rm -rf bin/
	rm -rf logs/
