# The helper image: the Linux hf-container-helper that `hf containers` runs next to the Docker daemon, and
# darwin entries holding only the macOS binary, which the CLI runs natively (Docker never picks them).
# The context holds builds named hf-container-helper-<os>-<arch>: see scripts/helper-image.sh.
FROM gcr.io/distroless/static-debian12@sha256:d75cdd72874d4790092fcb1b058493ecf6bb5bf2b2b897045b00ff01d91843f2 AS linux
FROM scratch AS darwin
FROM ${TARGETOS}
ARG TARGETOS
ARG TARGETARCH
COPY hf-container-helper-${TARGETOS}-${TARGETARCH} /hf-container-helper
ENTRYPOINT ["/hf-container-helper"]
