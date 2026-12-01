# The helper image: the Linux hf-container-helper that `hf container` runs next to the Docker daemon.
# The context holds static (musl) builds named hf-container-helper-<arch>: see scripts/helper-image.sh.
FROM gcr.io/distroless/static-debian12
ARG TARGETARCH
COPY hf-container-helper-${TARGETARCH} /hf-container-helper
ENTRYPOINT ["/hf-container-helper"]
