FROM public.ecr.aws/docker/library/golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev

WORKDIR /workspace

COPY go.mod go.mod
COPY go.sum go.sum

RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -o quarantine ./cmd/quarantine
RUN CGO_ENABLED=0 go build -o drainer ./cmd/drainer
RUN CGO_ENABLED=0 go build -o remediation ./cmd/remediation
RUN CGO_ENABLED=0 go build -o revalidation ./cmd/revalidation
RUN CGO_ENABLED=0 go build -o lifecycle ./cmd/lifecycle
RUN CGO_ENABLED=0 go build -o router ./cmd/router
RUN CGO_ENABLED=0 go build -o apiserver ./cmd/apiserver

FROM gcr.io/distroless/static-debian13
WORKDIR /
COPY --from=builder /workspace/quarantine .
COPY --from=builder /workspace/drainer .
COPY --from=builder /workspace/remediation .
COPY --from=builder /workspace/revalidation .
COPY --from=builder /workspace/lifecycle .
COPY --from=builder /workspace/router .
COPY --from=builder /workspace/apiserver .
USER 65532:65532
