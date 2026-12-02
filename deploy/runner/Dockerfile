# syntax=docker/dockerfile:1
#
# The in-pod runner. Each job's pod runs this image as an init container,
# which copies the static binary into an emptyDir the job container uses.
#
#   docker build -f deploy/runner/Dockerfile -t k8s-gahp-runner .

FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY internal/proto/ ./internal/proto/
COPY cmd/k8s-gahp-runner/ ./cmd/k8s-gahp-runner/
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/k8s-gahp-runner ./cmd/k8s-gahp-runner

FROM scratch
COPY --from=build /out/k8s-gahp-runner /k8s-gahp-runner
ENTRYPOINT ["/k8s-gahp-runner"]
