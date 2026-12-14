gen:
	protoc -I proto/v1/ \
		--go_out=pkg/incident/ --go_opt=paths=source_relative \
		--go-grpc_out=pkg/incident/ --go-grpc_opt=paths=source_relative \
        proto/v1/incident.proto