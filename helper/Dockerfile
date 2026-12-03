# The helper image: the Linux hf-container-helper that `hf container` runs next to the Docker daemon.
# The context holds static (musl) builds named hf-container-helper-<arch>: see scripts/helper-image.sh.
FROM gcr.io/distroless/static-debian12@sha256:d75cdd72874d4790092fcb1b058493ecf6bb5bf2b2b897045b00ff01d91843f2
ARG TARGETARCH
COPY hf-container-helper-${TARGETARCH} /hf-container-helper
ENTRYPOINT ["/hf-container-helper"]
