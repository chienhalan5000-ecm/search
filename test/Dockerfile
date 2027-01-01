# Go with the race detector, plus the dbmate that the platform runs, so tests apply the real migrations.
FROM amacneil/dbmate:2.39.0@sha256:cf738768465232029c7f74bf0512f8e7d3a50e074ee59dcdc36843b5916b46a4 AS dbmate

FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50
COPY --from=dbmate /usr/local/bin/dbmate /usr/local/bin/dbmate
USER 10001:10001
WORKDIR /src
ENV HOME=/tmp GOPATH=/go GOCACHE=/go/cache GOFLAGS=-buildvcs=false GOTOOLCHAIN=local
