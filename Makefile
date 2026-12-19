# go run with @version builds the pinned release of controller-gen. Thus make
# never uses a controller-gen from the PATH, which can have another version.
CONTROLLER_GEN_VERSION ?= v0.23.0
CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)

# Helm installs the CRDs in the crds folder of the chart before the templates,
# in each mode. The CRDs of the Incidents and of the IncidentReports are only
# for the CRD mode, so they are in CRD_FILES_DIR: templates of the chart render
# them when the mode needs them.
CRD_DIR ?= deploy/kube-accelerator-health-operator/crds
CRD_FILES_DIR ?= deploy/kube-accelerator-health-operator/files/crds
CRD_FILES := accelerator-health.node.x-k8s.io_incidents.yaml accelerator-health.node.x-k8s.io_incidentreports.yaml

.PHONY: gen deepcopy crds

gen: deepcopy crds ## Generate the Go code of proto/v1/incident.proto, and the deepcopy functions and the CRDs of the API types
	protoc -I proto/v1/ \
		--go_out=pkg/incident/ --go_opt=paths=source_relative \
		--go-grpc_out=pkg/incident/ --go-grpc_opt=paths=source_relative \
        proto/v1/incident.proto

deepcopy: ## Generate the deepcopy functions of the API types in api/
	$(CONTROLLER_GEN) object paths=./api/...

# controller-gen writes a CRD for each kind of api/v1alpha1: 8 CRDs. The target
# writes the CRDs into a temporary folder. It moves the CRD_FILES into
# CRD_FILES_DIR, and copies the other CRDs of the group of the pipeline into
# CRD_DIR.
crds: ## Generate the CRDs of the API types in api/ into the crds and files/crds folders of the Helm chart
	tmp=$$(mktemp -d) && $(CONTROLLER_GEN) crd paths=./api/... output:crd:dir="$$tmp" && \
	mv $(addprefix "$$tmp"/,$(CRD_FILES)) $(CRD_FILES_DIR)/ && \
	cp "$$tmp"/accelerator-health.node.x-k8s.io_*.yaml $(CRD_DIR)/; status=$$?; rm -rf "$$tmp"; exit $$status

# In the MongoDB mode, the apiserver serves the Incidents and the
# IncidentReports as an aggregated API server, as the sample-apiserver of
# Kubernetes does. It uses the Go types of their CRDs. "make deepcopy" makes
# their deepcopy functions. The Go types of v1alpha1 are also the internal
# version, so the API has no conversions and no defaults.
# openapi-gen of kube-openapi makes the OpenAPI definitions, as kube_codegen.sh
# of code-generator does. KUBE_OPENAPI_VERSION is the version in go.mod.
KUBE_OPENAPI_VERSION ?= v0.0.0-20260721132016-d427ff9ee9ad
OPENAPI_GEN ?= go run k8s.io/kube-openapi/cmd/openapi-gen@$(KUBE_OPENAPI_VERSION)

# The version of the API. The server-side apply of the apiserver needs the
# OpenAPI models of the Go types that it serves, so openapi-gen reads all the
# types.
API_VERSIONS = $(MODULE)/api/v1alpha1
# The OpenAPI definitions also need the types of apimachinery that the API
# types refer to. openapi-gen writes no file into these packages.
OPENAPI_BASE_PKGS := k8s.io/apimachinery/pkg/apis/meta/v1 k8s.io/apimachinery/pkg/runtime \
	k8s.io/apimachinery/pkg/version k8s.io/apimachinery/pkg/api/resource

.PHONY: apiserver-gen openapi

apiserver-gen: deepcopy openapi ## Generate the deepcopy functions and the OpenAPI definitions of the API of the apiserver

# The API linter of openapi-gen reports known violations of the types of
# apimachinery. The target fails when it reports a type of this repository,
# but for the types of the CRDs: a list of a CRD with no list type is atomic,
# in the CRD and in a server-side apply. The names of the types that only the
# IncidentReports use start with IncidentReport or Report: they have list types.
openapi: ## Generate the OpenAPI definitions of the API of the apiserver, and the OpenAPI model names of its types
	report=$$(mktemp) && \
	$(OPENAPI_GEN) --go-header-file /dev/null --output-dir pkg/apiserver/generated/openapi \
		--output-pkg $(MODULE)/pkg/apiserver/generated/openapi --output-file zz_generated.openapi.go \
		--output-model-name-file zz_generated.model_name.go --report-filename "$$report" \
		$(addprefix --readonly-pkg ,$(OPENAPI_BASE_PKGS)) $(OPENAPI_BASE_PKGS) $(API_VERSIONS) && \
	! grep -v -e ',k8s.io/apimachinery/' -e ',$(API_VERSIONS),' "$$report" && \
	! grep -E ',$(API_VERSIONS),(IncidentReport|Report)' "$$report"; status=$$?; rm -f "$$report"; \
	exit $$status

# The tests use the Kubernetes API server and the etcd of envtest, which
# setup-envtest downloads once. They have the same versions as in NVSentinel.
SETUP_ENVTEST_VERSION ?= v0.25.3
ENVTEST_K8S_VERSION ?= 1.37.0
SETUP_ENVTEST ?= go run sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION)

# The tests that need MongoDB use the replica set of MONGODB_URI: the tests of
# the storage layer, and of the apiserver in the MongoDB mode. Without it,
# each of these suites runs a container of MongoDB with docker, with this
# label, and stops it at its end. The server is under the SSPL, so the chart
# never includes it.
MONGODB_TEST_LABEL := kube-accelerator-health-operator.test=mongodb

# The specs with the Ginkgo label benchmark measure, and check almost nothing.
# The specs with the Ginkgo label robustness run the storage layer on a replica
# set of three containers of MongoDB, and inject failures. A run takes minutes.
# The tests leave out both labels. The targets benchmark and robustness run them.
NO_BENCHMARK := -args -ginkgo.label-filter='!benchmark && !robustness'

# ROBUSTNESS_ROUNDS is the number of the rounds of failures of each robustness
# run. A round takes about a minute. It has a step-down, a paused primary,
# killed change streams, and a restart of a secondary and of the primary. It
# also has a transaction that a dead process leaves.
ROBUSTNESS_ROUNDS ?= 1

# ROBUSTNESS_TIMEOUT is the longest time of the run for Ginkgo. go test gets 10
# minutes more, so Ginkgo stops the run first and removes the containers. A
# duration such as 2h10m can repeat a unit, so the timeout of go test is the
# timeout of Ginkgo with 10m. The value 0 turns off both timeouts.
ROBUSTNESS_TIMEOUT ?= 2h
ROBUSTNESS_GO_TIMEOUT = $(if $(filter 0 0s 0m 0h,$(ROBUSTNESS_TIMEOUT)),0,$(ROBUSTNESS_TIMEOUT)10m)

.PHONY: test benchmark robustness coverage mongodb-test-clean

test: ## Run the tests against the API server of envtest, and the tests that need MongoDB against containers of MongoDB
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" go test ./... $(NO_BENCHMARK)

benchmark: ## Run the benchmark of the MongoDB driver against a container of MongoDB, and print the writes per second
	go test -count=1 -v ./pkg/apiserver/storage/mongodb/ -args -ginkgo.label-filter=benchmark -ginkgo.v

robustness: ## Run the storage layer on three containers of MongoDB with failures, and check the history of each run
	ROBUSTNESS_ROUNDS=$(ROBUSTNESS_ROUNDS) go test -count=1 -v -timeout $(ROBUSTNESS_GO_TIMEOUT) \
		./pkg/apiserver/storage/robustness/ -args -ginkgo.label-filter=robustness -ginkgo.v \
		-ginkgo.timeout=$(ROBUSTNESS_TIMEOUT)

mongodb-test-clean: ## Remove the containers of MongoDB that a killed test run left, with their volumes, and no other container
	docker ps --all --quiet --filter "label=$(MONGODB_TEST_LABEL)" | xargs --no-run-if-empty docker rm --force --volumes

# The coverage counts each statement of the module that any test runs, also
# from the tests of another package. The report does not include the generated
# code: the deepcopy functions and the Go code of the proto. It also does not
# include the code that only the tests use. That code is pkg/testenv, test/,
# the test harness of MongoDB and the test server of the apiserver.
MODULE := $(shell go list -m)
COVERAGE_PROFILE ?= coverage.out
TEST_ONLY_PKGS := pkg/testenv|test|pkg/apiserver/storage/mongodb/mongodbtest|cmd/apiserver/app/testing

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

# The linters are the ones of NVSentinel: its .golangci.yml, which skips the test
# files, and the same pinned golangci-lint. go vet runs first, as in its
# lint-test target, also on the end-to-end tests.
GOLANGCI_LINT_VERSION ?= v2.15.0
GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: lint lint-fix

lint: ## Run go vet and golangci-lint with the configuration of NVSentinel
	go vet ./...
	go vet -tags e2e ./test/e2e/...
	$(GOLANGCI_LINT) run --config .golangci.yml

lint-fix: ## Run golangci-lint, and apply the fixes that it can make itself
	$(GOLANGCI_LINT) run --config .golangci.yml --fix

# The development environment is a kind cluster with a local registry
# (.ctlptl.yaml), and Tilt (Tiltfile). Tilt builds the image and deploys the
# chart in deploy/. "make dev-env" starts the environment, and
# "make dev-env-clean" removes it.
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

# The end-to-end tests in test/e2e run against the cluster of the development
# environment. They port the end-to-end tests of NVSentinel. They need the fake
# nodes of KWOK, which Tilt creates with E2E=1: "make e2e-env" creates the
# cluster and deploys all once. With "make dev-env", start Tilt with
# "E2E=1 make tilt-up". The tests use only the kubeconfig context
# kind-accelerator-health, and the suites run one at a time.
E2E_TIMEOUT ?= 3h
E2E_FLAGS ?=

.PHONY: e2e-env e2e

e2e-env: cluster-create ## Create the cluster, and deploy once all that the end-to-end tests need
	E2E=1 tilt ci --timeout=15m

e2e: ## Run the end-to-end tests against the cluster (E2E_FLAGS="--ginkgo.focus=<regexp>" runs some of them)
	go test -v -tags e2e -p 1 -count 1 -timeout $(E2E_TIMEOUT) ./test/e2e/... -args --ginkgo.v $(E2E_FLAGS)
