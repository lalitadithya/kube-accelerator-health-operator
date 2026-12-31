# The versions of the tools are in .versions.yaml. "$(call version,<key>)" gives the value of a key there.
version = $(shell hack/tools.sh version $(1))

# go run with @version builds the pinned controller-gen, never a controller-gen of the PATH.
CONTROLLER_GEN_VERSION ?= $(call version,controller_gen)
CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)

# Helm installs the CRDs of CRD_DIR in each mode. The templates render a CRD of CRD_FILES_DIR when its kind is a custom
# resource.
CRD_DIR ?= deploy/kube-accelerator-health-operator/crds
CRD_FILES_DIR ?= deploy/kube-accelerator-health-operator/files/crds
CRD_FILES := accelerator-health.node.x-k8s.io_incidents.yaml accelerator-health.node.x-k8s.io_incidentreports.yaml

# The kinds of the API that are configuration files, not custom resources: the chart gets no CRD of them.
CONFIG_ONLY_CRDS := accelerator-health.node.x-k8s.io_deviceconfigurations.yaml \
	accelerator-health.node.x-k8s.io_validationtests.yaml accelerator-health.node.x-k8s.io_readinessconfigurations.yaml \
	accelerator-health.node.x-k8s.io_overrideconfigurations.yaml \
	accelerator-health.node.x-k8s.io_postgresqlstatements.yaml

# gen uses the protoc of the PATH, which must have the pinned version, and builds the pinned Go plugins of protoc.
PROTOC_VERSION ?= $(call version,protoc)
PROTOC_GEN_GO_VERSION ?= $(call version,protoc_gen_go)
PROTOC_GEN_GO_GRPC_VERSION ?= $(call version,protoc_gen_go_grpc)

.PHONY: gen deepcopy crds

gen: deepcopy crds ## Generate the Go code of proto/v1/incident.proto, and the deepcopy functions and the CRDs of the API types
	@protoc --version | grep -qx 'libprotoc $(PROTOC_VERSION:v%=%)' || \
		{ echo "gen needs protoc $(PROTOC_VERSION), not $$(protoc --version)"; exit 1; }
	bin=$$(mktemp -d) && \
	GOBIN="$$bin" go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION) && \
	GOBIN="$$bin" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION) && \
	PATH="$$bin:$$PATH" protoc -I proto/v1/ \
		--go_out=pkg/incident/models/ --go_opt=paths=source_relative \
		--go-grpc_out=pkg/incident/models/ --go-grpc_opt=paths=source_relative \
		proto/v1/incident.proto; status=$$?; rm -rf "$$bin"; exit $$status

deepcopy: ## Generate the deepcopy functions of the API types in api/
	$(CONTROLLER_GEN) object paths=./api/...

# controller-gen writes the CRDs into a temporary folder: CRD_FILES go to CRD_FILES_DIR, CONFIG_ONLY_CRDS go to a
# subfolder that the temporary folder removes, and the others go to CRD_DIR.
crds: ## Generate the CRDs of the API types in api/ into the crds and files/crds folders of the Helm chart
	tmp=$$(mktemp -d) && $(CONTROLLER_GEN) crd paths=./api/... output:crd:dir="$$tmp" && \
	mv $(addprefix "$$tmp"/,$(CRD_FILES)) $(CRD_FILES_DIR)/ && mkdir "$$tmp"/config-only && \
	mv $(addprefix "$$tmp"/,$(CONFIG_ONLY_CRDS)) "$$tmp"/config-only/ && \
	cp "$$tmp"/accelerator-health.node.x-k8s.io_*.yaml $(CRD_DIR)/; status=$$?; rm -rf "$$tmp"; exit $$status

# openapi-gen makes the OpenAPI definitions of the API of the apiserver, at the version of k8s.io/kube-openapi in go.mod.
KUBE_OPENAPI_VERSION ?= $(shell go list -m -f '{{.Version}}' k8s.io/kube-openapi)
OPENAPI_GEN ?= go run k8s.io/kube-openapi/cmd/openapi-gen@$(KUBE_OPENAPI_VERSION)

# The version of the API. The server-side apply of the apiserver needs the OpenAPI models of all its types.
API_VERSIONS = $(MODULE)/api/v1alpha1
# The types of apimachinery that the API types use. openapi-gen writes no file into these packages.
OPENAPI_BASE_PKGS := k8s.io/apimachinery/pkg/apis/meta/v1 k8s.io/apimachinery/pkg/runtime \
	k8s.io/apimachinery/pkg/version k8s.io/apimachinery/pkg/api/resource

.PHONY: apiserver-gen openapi

apiserver-gen: deepcopy openapi ## Generate the deepcopy functions and the OpenAPI definitions of the API of the apiserver

# The target fails when the API linter reports a type outside apimachinery and the API, or an IncidentReport type.
openapi: ## Generate the OpenAPI definitions of the API of the apiserver, and the OpenAPI model names of its types
	report=$$(mktemp) && \
	$(OPENAPI_GEN) --go-header-file /dev/null --output-dir pkg/aggregatedapi/generated/openapi \
		--output-pkg $(MODULE)/pkg/aggregatedapi/generated/openapi --output-file zz_generated.openapi.go \
		--output-model-name-file zz_generated.model_name.go --report-filename "$$report" \
		$(addprefix --readonly-pkg ,$(OPENAPI_BASE_PKGS)) $(OPENAPI_BASE_PKGS) $(API_VERSIONS) && \
	! grep -v -e ',k8s.io/apimachinery/' -e ',$(API_VERSIONS),' "$$report" && \
	! grep -E ',$(API_VERSIONS),(IncidentReport|Report)' "$$report"; status=$$?; rm -f "$$report"; \
	exit $$status

# The tests use the API server and the etcd of envtest.
SETUP_ENVTEST_VERSION ?= $(call version,setup_envtest)
ENVTEST_K8S_VERSION ?= $(call version,envtest_kubernetes)
SETUP_ENVTEST ?= go run sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION)

# The MongoDB tests use the replica set of MONGODB_URI, or start and stop containers of MongoDB with this label.
MONGODB_TEST_LABEL := kube-accelerator-health-operator.test=mongodb

# The PostgreSQL tests start and stop containers of PostgreSQL with this label.
POSTGRESQL_TEST_LABEL := kube-accelerator-health-operator.test=postgresql

# The tests of the lock of the groups start and stop containers of Valkey with this label.
VALKEY_TEST_LABEL := kube-accelerator-health-operator.test=valkey

# The tests leave out the Ginkgo labels benchmark and robustness: the targets benchmark and robustness run them.
NO_BENCHMARK := -args -ginkgo.label-filter='!benchmark && !robustness'

# ROBUSTNESS_ROUNDS is the number of rounds of failures of each robustness run. A round takes one or two minutes.
ROBUSTNESS_ROUNDS ?= 1

# ROBUSTNESS_TIMEOUT is the timeout of Ginkgo, and go test gets 10 minutes more. The value 0 turns off both timeouts.
ROBUSTNESS_TIMEOUT ?= 2h
ROBUSTNESS_GO_TIMEOUT = $(if $(filter 0 0s 0m 0h,$(ROBUSTNESS_TIMEOUT)),0,$(ROBUSTNESS_TIMEOUT)10m)

.PHONY: test benchmark robustness coverage mongodb-test-clean postgresql-test-clean valkey-test-clean

test: ## Run the tests against the API server of envtest, and the storage tests against containers of MongoDB, PostgreSQL and Valkey
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" go test ./... $(NO_BENCHMARK)

benchmark: ## Run the benchmarks of the MongoDB and PostgreSQL drivers against their containers, and print the writes per second
	go test -count=1 -v ./pkg/aggregatedapi/storage/mongodb/ ./pkg/aggregatedapi/storage/postgresql/ \
		-args -ginkgo.label-filter=benchmark -ginkgo.v

robustness: ## Run the storage layer on containers of MongoDB, with and without the lock in Valkey, with failures, and check the history of each run
	ROBUSTNESS_ROUNDS=$(ROBUSTNESS_ROUNDS) go test -count=1 -v -timeout $(ROBUSTNESS_GO_TIMEOUT) \
		./pkg/aggregatedapi/storage/robustness/ -args -ginkgo.label-filter=robustness -ginkgo.v \
		-ginkgo.timeout=$(ROBUSTNESS_TIMEOUT)

mongodb-test-clean: ## Remove the containers of MongoDB that a killed test run left, with their volumes, and no other container
	docker ps --all --quiet --filter "label=$(MONGODB_TEST_LABEL)" | xargs --no-run-if-empty docker rm --force --volumes

postgresql-test-clean: ## Remove the containers of PostgreSQL that a killed test run left, with their volumes, and no other container
	docker ps --all --quiet --filter "label=$(POSTGRESQL_TEST_LABEL)" | xargs --no-run-if-empty docker rm --force --volumes

valkey-test-clean: ## Remove the containers of Valkey that a killed test run left, and no other container
	docker ps --all --quiet --filter "label=$(VALKEY_TEST_LABEL)" | xargs --no-run-if-empty docker rm --force --volumes

# The coverage of each statement that a test runs, with no generated code and no code that only the tests use.
MODULE := $(shell go list -m)
COVERAGE_PROFILE ?= coverage.out
TEST_ONLY_PKGS := pkg/testenv|test|pkg/aggregatedapi/storage/mongodb/mongodbtest|pkg/aggregatedapi/storage/postgresql/postgresqltest|pkg/aggregatedapi/storage/grouplock/valkeytest|cmd/apiserver/app/testing

coverage: ## Run the tests, print the coverage of each package and the total, and write coverage.html
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" \
		go test ./... -coverpkg=./... -coverprofile=coverage.all.out $(NO_BENCHMARK)
	grep -vE 'zz_generated\.deepcopy\.go|\.pb\.go|$(MODULE)/($(TEST_ONLY_PKGS))/' coverage.all.out > $(COVERAGE_PROFILE)
	@awk -F'[:, ]' -v module="$(MODULE)/" ' \
		NR > 1 { block = $$1 ":" $$2 "," $$3; stmts[block] = $$4; pkg[block] = $$1; if ($$5 > 0) hit[block] = 1 } \
		END { \
			for (b in stmts) { p = pkg[b]; sub(/\/[^\/]*$$/, "", p); sub(module, "", p); \
				total[p] += stmts[b]; all += stmts[b]; if (b in hit) { covered[p] += stmts[b]; done += stmts[b] } } \
			for (p in total) printf "%6.1f%%  %s\n", 100 * covered[p] / total[p], p | "sort -k2"; \
			close("sort -k2"); printf "%6.1f%%  total\n", 100 * done / all }' $(COVERAGE_PROFILE)
	go tool cover -html=$(COVERAGE_PROFILE) -o coverage.html

# The linters of NVSentinel and the pinned golangci-lint, after go vet, which also checks the end-to-end tests.
GOLANGCI_LINT_VERSION ?= $(call version,golangci_lint)
GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# The pinned go-licenses and yq of the license check of the dependencies.
GO_LICENSES_VERSION ?= $(call version,go_licenses)
GO_LICENSES ?= go run github.com/google/go-licenses/v2@$(GO_LICENSES_VERSION)
YQ_VERSION ?= $(call version,yq)
YQ ?= go run github.com/mikefarah/yq/v4@$(YQ_VERSION)

# The pinned deadcode of the dead-code check.
DEADCODE_VERSION ?= $(call version,deadcode)
DEADCODE ?= go run golang.org/x/tools/cmd/deadcode@$(DEADCODE_VERSION)

# The pinned govulncheck of the vulnerability check.
GOVULNCHECK_VERSION ?= $(call version,govulncheck)
GOVULNCHECK ?= go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

.PHONY: lint lint-fix dependency-licenses-lint dead-code-lint vulncheck

lint: dependency-licenses-lint dead-code-lint ## Run go vet, golangci-lint with the configuration of NVSentinel, the license check and the dead-code check
	go vet ./...
	go vet -tags e2e ./test/e2e/...
	$(GOLANGCI_LINT) run --config .golangci.yml

lint-fix: ## Run golangci-lint, and apply the fixes that it can make itself
	$(GOLANGCI_LINT) run --config .golangci.yml --fix

dependency-licenses-lint: ## Fail on a dependency whose license .dependency-licenses.yaml does not allow
	GO_LICENSES="$(GO_LICENSES)" YQ="$(YQ)" ./hack/check-dependency-licenses.sh

dead-code-lint: ## Fail on a function that no binary and no test reaches, and on unused code, also with the tag e2e
	DEADCODE="$(DEADCODE)" GOLANGCI_LINT="$(GOLANGCI_LINT)" ./hack/check-dead-code.sh

vulncheck: ## Fail on a known vulnerability of the Go code or of its dependencies that the code calls
	$(GOVULNCHECK) ./...

# hack/check-ste.py checks the comments and the docs against the STE rules and the doc rules. check-ste checks the
# files that differ from STE_BASE, and the new files. It is not part of lint or of the CI.
STE_BASE ?= main

.PHONY: check-ste

check-ste: ## Check the comments and the docs of the changed and new files against the STE rules and the doc rules
	python3 hack/check-ste.py --changed $(STE_BASE)

# The development environment: a kind cluster with a local registry (.ctlptl.yaml), and Tilt (Tiltfile).
.PHONY: dev-env dev-env-clean cluster-create cluster-delete tilt-up tilt-down tilt-ci

dev-env: cluster-create tilt-up ## Create the cluster and start Tilt

dev-env-clean: cluster-delete ## Delete the cluster, with all that Tilt deployed in it

cluster-create: ## Create the cluster and its registry, and switch the kubectl context to the cluster
	ctlptl apply -f .ctlptl.yaml

cluster-delete: ## Delete the cluster, but keep the registry for the other ctlptl clusters
	ctlptl delete cluster kind-accelerator-health

tilt-up: ## Build and deploy, and deploy again after each change (the UI is at http://localhost:10350)
	tilt up

tilt-down: ## Delete all that Tilt deployed
	tilt down

tilt-ci: ## Build and deploy once, and wait until all is ready
	tilt ci --timeout=10m

# The end-to-end flows run one at a time against the development cluster, with the KWOK nodes of E2E=1.
# E2E_ENV_TIMEOUT is the time that e2e-env waits until all is ready. E2E_CI=1 deploys the lean environment of the CI,
# with the binaries of e2e-binaries in E2E_BIN_DIR, a folder outside the repository.
E2E_ENV_TIMEOUT ?= 15m
E2E_TIMEOUT ?= 3h
E2E_FLAGS ?=
E2E_CI ?=
E2E_BIN_DIR ?=

.PHONY: e2e-env e2e e2e-binaries

e2e-env: cluster-create ## Create the cluster, and deploy once all that the end-to-end tests need
	E2E=1 E2E_CI=$(E2E_CI) E2E_BIN_DIR=$(E2E_BIN_DIR) tilt ci --timeout=$(E2E_ENV_TIMEOUT)

e2e: ## Run the end-to-end flows (E2E_FLAGS="--ginkgo.focus=<regexp>" runs some of them)
	go test -v -tags e2e -p 1 -count 1 -timeout $(E2E_TIMEOUT) ./test/e2e/... -args --ginkgo.v $(E2E_FLAGS)

e2e-binaries: ## Build into E2E_BIN_DIR the binaries of the images of E2E_CI=1, and the binary of the flows
	@test -n "$(E2E_BIN_DIR)" || { echo "Set E2E_BIN_DIR to a folder outside the repository."; exit 1; }
	CGO_ENABLED=0 go build -o $(E2E_BIN_DIR)/operator/ ./cmd/apiserver ./cmd/controller-manager ./cmd/node-agent
	CGO_ENABLED=0 go build -o $(E2E_BIN_DIR)/health-check-client/ ./test/health-check-client
	go test -tags e2e -c -o $(E2E_BIN_DIR)/flows.test ./test/e2e/flows
