# Multi-stage production build for Chaldea Aurora (SvelteKit adapter-node + chaldea-gateway).
# Cross-compile the static musl Rust gateway and bundle SvelteKit on $BUILDPLATFORM so
# multi-arch builds avoid QEMU arm64 emulation overhead.
FROM --platform=$BUILDPLATFORM tonistiigi/xx AS xx

FROM --platform=$BUILDPLATFORM rust:1-alpine AS gateway-builder
ARG TARGETPLATFORM
WORKDIR /src

COPY --from=xx / /
RUN apk add --no-cache clang lld llvm musl-dev \
 && xx-apk add --no-cache musl-dev gcc

COPY Cargo.toml Cargo.lock ./
COPY crates/chaldea-prism ./crates/chaldea-prism
COPY gateway ./gateway
COPY uplink/Cargo.toml ./uplink/Cargo.toml
RUN mkdir -p uplink/src && printf 'fn main() {}\n' > uplink/src/main.rs

RUN xx-cargo build --release --locked -p chaldea-gateway \
 && mkdir -p /out \
 && cp "target/$(xx-cargo --print-target-triple)/release/chaldea-gateway" /out/chaldea-gateway \
 && xx-verify /out/chaldea-gateway

FROM --platform=$BUILDPLATFORM node:24-alpine AS builder
WORKDIR /app

RUN corepack enable && corepack prepare pnpm@12.26.0 --activate

COPY aurora/package.json aurora/pnpm-lock.yaml aurora/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

COPY aurora/ ./
RUN pnpm build && find build -name '*.map' -delete && pnpm prune --prod

FROM node:24-alpine AS runner
WORKDIR /app

RUN apk add --no-cache tini

ENV NODE_ENV=production
ENV HOST=0.0.0.0
ENV PORT=3000
ENV AURORA_DATA_DIR=/data
ENV CHALDEA_GATEWAY_BIND=0.0.0.0
ENV CHALDEA_GATEWAY_PORT=3001

RUN mkdir -m 700 -p /data && mkdir -p /certs && chown -R node:node /data /certs

COPY --from=gateway-builder --chmod=0755 /out/chaldea-gateway /usr/local/bin/chaldea-gateway
COPY --from=builder --chown=node:node /app/build ./build
COPY --from=builder --chown=node:node /app/server.ts ./server.ts
COPY --from=builder --chown=node:node /app/node_modules ./node_modules
COPY --from=builder --chown=node:node /app/package.json ./package.json

USER node
EXPOSE 3000 3001

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:3000/api/aurora/health >/dev/null || exit 1

ENTRYPOINT ["/sbin/tini", "--"]
CMD ["node", "server.ts"]
