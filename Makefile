# go run with @version builds the pinned release of controller-gen, so a
# controller-gen that is already on PATH, possibly of another version, is never
# used.
CONTROLLER_GEN_VERSION ?= v0.23.0
CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)

# Helm installs the CRDs in the crds folder of the chart before the templates.
CRD_DIR ?= deploy/kube-accelerator-health-operator/crds

.PHONY: gen deepcopy crds

gen: deepcopy crds ## Generate the Go code of proto/v1/incident.proto, and the deepcopy functions and the CRDs of the API types
	protoc -I proto/v1/ \
		--go_out=pkg/incident/ --go_opt=paths=source_relative \
		--go-grpc_out=pkg/incident/ --go-grpc_opt=paths=source_relative \
        proto/v1/incident.proto

deepcopy: ## Generate the deepcopy functions of the API types in apis/
	$(CONTROLLER_GEN) object paths=./apis/...

crds: ## Generate the CRDs of the API types in apis/ into the crds folder of the Helm chart
	$(CONTROLLER_GEN) crd paths=./apis/... output:crd:dir=$(CRD_DIR)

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
