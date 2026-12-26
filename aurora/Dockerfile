# Multi-stage production build for Chaldea Aurora (SvelteKit adapter-node).
# Build pure-JS SvelteKit output natively on $BUILDPLATFORM so multi-arch builds
# never run Vite 8 (Rolldown) / Tailwind Oxide inside QEMU arm64 emulation.
FROM --platform=$BUILDPLATFORM node:24-alpine AS builder
WORKDIR /app

RUN corepack enable && corepack prepare pnpm@12.26.0 --activate

COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

COPY . .
RUN pnpm build && find build -name '*.map' -delete && pnpm prune --prod

FROM node:24-alpine AS runner
WORKDIR /app

ENV NODE_ENV=production
ENV HOST=0.0.0.0
ENV PORT=3000
ENV AURORA_DATA_DIR=/data

RUN mkdir -m 700 -p /data && mkdir -p /certs && chown -R node:node /data /certs

COPY --from=builder --chown=node:node /app/build ./build
COPY --from=builder --chown=node:node /app/node_modules ./node_modules
COPY --from=builder --chown=node:node /app/package.json ./package.json

USER node
EXPOSE 3000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:3000/api/aurora/health >/dev/null || exit 1

CMD ["node", "build"]
