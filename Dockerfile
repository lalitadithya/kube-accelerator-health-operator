FROM public.ecr.aws/docker/library/golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS builder
ARG TARGETOS
ARG TARGETARCH
# The version of the product, and the git commit and the date of the build. The linker sets them, so that the start
# line of each log and the flag --version show them. The build never sets the gitVersion of component-base: the generic
# apiserver reads it as its Kubernetes version.
ARG VERSION=dev
ARG GIT_COMMIT=none
ARG BUILD_DATE=unknown

WORKDIR /workspace

COPY go.mod go.mod
COPY go.sum go.sum

RUN go mod download

COPY . .

RUN LDFLAGS="-X github.com/lalitadithya/kube-accelerator-health-operator/pkg/version.version=${VERSION}" && \
    LDFLAGS="${LDFLAGS} -X k8s.io/component-base/version.gitCommit=${GIT_COMMIT}" && \
    LDFLAGS="${LDFLAGS} -X k8s.io/component-base/version.buildDate=${BUILD_DATE}" && \
    CGO_ENABLED=0 go build -ldflags "${LDFLAGS}" -o apiserver ./cmd/apiserver && \
    CGO_ENABLED=0 go build -ldflags "${LDFLAGS}" -o controller-manager ./cmd/controller-manager

FROM gcr.io/distroless/static-debian13
WORKDIR /
COPY --from=builder /workspace/apiserver .
COPY --from=builder /workspace/controller-manager .
USER 65532:65532
