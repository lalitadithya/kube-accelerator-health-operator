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

# The tests run against the Kubernetes API server and etcd of envtest, which
# setup-envtest downloads once. Both are pinned as NVSentinel pins them.
SETUP_ENVTEST_VERSION ?= v0.25.3
ENVTEST_K8S_VERSION ?= 1.37.0
SETUP_ENVTEST ?= go run sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION)

.PHONY: test coverage

test: ## Run the tests against the API server of envtest
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" go test ./...

# The coverage counts each statement of the module that any test runs, so code
# that the tests of another package run counts too. The report leaves out the
# generated code (the deepcopy functions, and the Go code of the proto) and the
# code that only the tests use (pkg/testenv and test/).
MODULE := $(shell go list -m)
COVERAGE_PROFILE ?= coverage.out

coverage: ## Run the tests, and report the coverage of each package and in total; coverage.html shows each line
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" \
		go test ./... -coverpkg=./... -coverprofile=coverage.all.out
	grep -vE 'zz_generated\.deepcopy\.go|\.pb\.go|$(MODULE)/(pkg/testenv|test)/' coverage.all.out > $(COVERAGE_PROFILE)
	@awk -F'[:, ]' -v module="$(MODULE)/" ' \
		NR > 1 { block = $$1 ":" $$2 "," $$3; stmts[block] = $$4; pkg[block] = $$1; if ($$5 > 0) hit[block] = 1 } \
		END { \
			for (b in stmts) { p = pkg[b]; sub(/\/[^\/]*$$/, "", p); sub(module, "", p); \
				total[p] += stmts[b]; all += stmts[b]; if (b in hit) { covered[p] += stmts[b]; done += stmts[b] } } \
			for (p in total) printf "%6.1f%%  %s\n", 100 * covered[p] / total[p], p | "sort -k2"; \
			close("sort -k2"); printf "%6.1f%%  total\n", 100 * done / all }' $(COVERAGE_PROFILE)
	go tool cover -html=$(COVERAGE_PROFILE) -o coverage.html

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
