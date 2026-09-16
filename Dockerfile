FROM golang:1.24 AS s5cmd-build
RUN CGO_ENABLED=0 go install github.com/peak/s5cmd/v2@v2.3.0

FROM python:3.10-slim AS zarr-sdk
RUN pip install --no-cache-dir --target /opt/archive-zarr-sdk 'boto3==1.43.95'

# Preserve the existing production runtime and all of its installed packages.
FROM brainlife/archive@sha256:2a106edf0d655b51fa26116c3e685449ddcc404d8e710b8f57ae6152007d1c2e
COPY --from=s5cmd-build /go/bin/s5cmd /usr/local/bin/s5cmd
COPY --from=zarr-sdk /opt/archive-zarr-sdk /opt/archive-zarr-sdk
ENV PYTHONUNBUFFERED=1
# Amaretti checks out the service and runs ./archive.py from the task directory.
