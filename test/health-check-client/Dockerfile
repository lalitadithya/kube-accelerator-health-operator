FROM public.ecr.aws/docker/library/golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS builder

WORKDIR /workspace

COPY go.mod go.mod
COPY go.sum go.sum

RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -o health-check-client ./test/health-check-client

FROM gcr.io/distroless/static-debian13
WORKDIR /
COPY --from=builder /workspace/health-check-client .
USER 65532:65532
