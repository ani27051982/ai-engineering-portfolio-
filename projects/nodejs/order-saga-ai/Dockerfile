# syntax=docker/dockerfile:1
# Multi-stage build: compile TypeScript with dev dependencies, install production dependencies
# separately, and ship only dist/, migrations/ and the production node_modules in the runtime image.
# The base is pinned to an exact Node 22 release (the SQLite store needs 22.16 or later: node:sqlite
# without a flag, and DatabaseSync.isTransaction).
ARG NODE_IMAGE=node:22.16.0-bookworm-slim

FROM ${NODE_IMAGE} AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
COPY scripts ./scripts
RUN npm run build

FROM ${NODE_IMAGE} AS prod-deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund && npm cache clean --force

FROM ${NODE_IMAGE} AS runtime
ENV NODE_ENV=production \
    PORT=3000 \
    DB_PATH=/app/data/orders.db
WORKDIR /app
COPY --from=prod-deps --chown=root:root /app/node_modules ./node_modules
COPY --from=build --chown=root:root /app/dist ./dist
COPY --chown=root:root package.json ./
COPY --chown=root:root migrations ./migrations
# The only writable path: the SQLite file when DATABASE_URL is unset. On Postgres nothing is written
# to disk, so the root filesystem can be read-only (the Kubernetes manifests set that).
RUN mkdir -p /app/data && chown node:node /app/data
USER node

EXPOSE 3000
# Readiness-style check: /health answers 200 only when the database answers.
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["node", "-e", "fetch('http://127.0.0.1:'+(process.env.PORT||3000)+'/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"]

# PROCESS_ROLE picks api, worker or all (the default).
CMD ["node", "dist/src/main.js"]
