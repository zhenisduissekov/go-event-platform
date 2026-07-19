# Multi-stage build. SERVICE selects which cmd binary to build
# (api | publisher | worker).
FROM golang:1.25 AS build
WORKDIR /src

# Copy module files first for better layer caching. go.sum may not exist yet
# (no third-party deps in Milestone 1), so it is matched optionally.
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
ARG SERVICE
RUN test -n "$SERVICE" || (echo "SERVICE build-arg is required" && false)
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/app ./cmd/${SERVICE}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
