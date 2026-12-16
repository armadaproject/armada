# Build the static binary first (run.sh image does this):
#   CGO_ENABLED=0 go build -o benchmarks/pulsar/bin/pulsar-bench ./benchmarks/pulsar
#   docker build -f benchmarks/pulsar/Dockerfile -t pulsar-bench:dev benchmarks/pulsar
FROM scratch
COPY bin/pulsar-bench /pulsar-bench
USER 65532:65532
ENTRYPOINT ["/pulsar-bench"]
