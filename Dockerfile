# one image for all programs; docker-compose.yml chooses which one a container runs
FROM golang:1.27.2-alpine AS build
WORKDIR /src
# first only these two, so the downloads stay cached until they change
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# no cgo: the final image has no system libraries. -s -w leaves out debug data, which makes the files smaller
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/ ./cmd/...

# no shell, no curl, and not root
FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/ /app/
# the only folder this user may write to; the target keeps its log file here
WORKDIR /home/nonroot
