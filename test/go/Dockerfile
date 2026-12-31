# Go for the tests, with dbmate for migrate.sh.
FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50
COPY --from=amacneil/dbmate:2.39.0@sha256:cf738768465232029c7f74bf0512f8e7d3a50e074ee59dcdc36843b5916b46a4 /usr/local/bin/dbmate /usr/local/bin/dbmate
# ssh refuses to run for a user id without a name.
RUN useradd -u 10001 -M -d /tmp test && install -d -o 10001 -g 10001 /go/pkg /go/cache
USER 10001:10001
