# The image of an end-to-end run in the CI: the build context holds the binaries that the runner built with its Go
# cache, so the build compiles nothing. The tag and the digest are the ones of the runtime stage of the Dockerfiles.
FROM gcr.io/distroless/static-debian13:latest@sha256:4c2cd1dee442c9a99924a378c7c126fac8fef14771579ef567c3f2bdd7a5122a
WORKDIR /
COPY . .
USER 65532:65532
