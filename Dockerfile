# One image holds all six static binaries; each manifest picks one with `command`.
# Build the binaries first: scripts/build.sh
FROM scratch
COPY bin/ /
USER 65532:65532
