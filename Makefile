.PHONY: proto server client tidy

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       proto/media.proto

tidy:
	go mod tidy

server:
	go run ./cmd/server

client:
	go run ./cmd/client
