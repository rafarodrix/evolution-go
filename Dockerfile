FROM golang:1.26.10-alpine AS build

RUN apk update && apk add --no-cache git build-base libjpeg-turbo-dev libwebp-dev

WORKDIR /build

# Copiar apenas arquivos de dependências primeiro para cachear o download
COPY go.mod go.sum ./

# whatsmeow agora vem do proxy oficial (go.mau.fi/whatsmeow, sem replace local) —
# não há mais submódulo whatsmeow-lib para copiar.
RUN go mod download

# Copiar o restante do código
COPY . .

ARG VERSION
ARG REVISION=unknown
RUN CGO_ENABLED=1 go build -ldflags "-X main.version=${VERSION:-$(cat VERSION)} -X main.revision=${REVISION}" -o server ./cmd/evolution-go

FROM alpine:3.19.1 AS final

# poppler-utils provides pdftoppm, used to rasterize PDF page 1 for /send/media document thumbnails
RUN apk update && apk add --no-cache tzdata ffmpeg libjpeg-turbo libwebp poppler-utils

ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/rafarodrix/evolution-go" \
      org.opencontainers.image.revision="${REVISION}"

WORKDIR /app

COPY --from=build /build/server .
COPY --from=build /build/manager/dist ./manager/dist
COPY --from=build /build/VERSION ./VERSION

ENV TZ=America/Sao_Paulo

HEALTHCHECK --interval=30s --timeout=5s --start-period=45s --retries=3 \
    CMD wget -q -T 4 -O /dev/null "http://127.0.0.1:${SERVER_PORT:-4000}/server/ok" || exit 1

ENTRYPOINT ["/app/server"]
