.PHONY: build test vet up down logs loadtest chaos-help proto

build:
	go build ./...

vet:
	go vet ./...

test:
	go test ./...

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		-I proto proto/search.proto
	mv search.pb.go search_grpc.pb.go internal/pb/ 2>/dev/null || true

up:
	docker compose up --build -d

down:
	docker compose down -v

logs:
	docker compose logs -f

loadtest:
	pip install -r loadtest/requirements.txt --break-system-packages
	locust -f loadtest/locustfile.py --host http://localhost:8080

chaos-help:
	python3 chaos/inject.py --help

k8s-apply:
	kubectl apply -k k8s/

k8s-delete:
	kubectl delete -k k8s/
