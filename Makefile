gen:
	protoc -I proto/v1/ \
		--go_out=pkg/incident/ --go_opt=paths=source_relative \
		--go-grpc_out=pkg/incident/ --go-grpc_opt=paths=source_relative \
        proto/v1/incident.proto

# The development environment: a kind cluster with a local registry
# (.ctlptl.yaml), and Tilt (Tiltfile), which builds the image and deploys the
# chart in deploy/. "make dev-env" brings it up, "make dev-env-clean" removes
# it.
.PHONY: dev-env dev-env-clean cluster-create cluster-delete tilt-up tilt-down tilt-ci

dev-env: cluster-create tilt-up ## Create the cluster and start Tilt

dev-env-clean: cluster-delete ## Delete the cluster, with everything Tilt deployed in it

cluster-create: ## Create the cluster and its registry, and switch the kubectl context to the cluster
	ctlptl apply -f .ctlptl.yaml

cluster-delete: ## Delete the cluster. The registry stays, so that other ctlptl clusters can share it
	ctlptl delete cluster kind-accelerator-health

tilt-up: ## Build and deploy, then redeploy on every change (UI at http://localhost:10350)
	tilt up

tilt-down: ## Delete what Tilt deployed
	tilt down

tilt-ci: ## Build and deploy once, and wait until everything is ready
	tilt ci --timeout=10m
