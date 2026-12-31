FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS modules
WORKDIR /src
COPY go.mod go.sum ./
COPY modules ./modules
RUN --mount=type=secret,id=go_platform_key,required=true --mount=type=secret,id=inbox_key,required=true \
  sh modules/download.sh /run/secrets
RUN inbox=$(go list -m -f '{{.Dir}}' github.com/chienhalan5000-ecm/inbox) && mkdir /inbox && \
  cp -r "$inbox/migrate.sh" "$inbox/migrations" /inbox

FROM modules AS build
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /search .

# Runs once before the service starts, as search_migrate. dbmate reads the URL from the environment only, so the shell of
# this image passes the secret file on. The table of the module inbox comes first, from the version in go.mod.
FROM amacneil/dbmate:2.39.0@sha256:cf738768465232029c7f74bf0512f8e7d3a50e074ee59dcdc36843b5916b46a4 AS migrate
COPY --from=modules /inbox /inbox
COPY db/migrations /db/migrations
USER 10001:10001
ENV DBMATE_MIGRATIONS_DIR=/db/migrations DBMATE_NO_DUMP_SCHEMA=true
ENTRYPOINT ["sh", "-ec", "DATABASE_URL=$(cat \"$DATABASE_URL_FILE\"); export DATABASE_URL; sh /inbox/migrate.sh; exec dbmate --migration-lock migrate --strict"]

# Static binary, no shell, no package manager.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /search /usr/local/bin/search
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD ["search", "healthcheck"]
ENTRYPOINT ["search"]
CMD ["api"]
