# syntax=docker/dockerfile:1
# One image runs every process: the MCP server (default CMD), the audit verifier
# (dist/src/workers/verifier.js), the ticket worker (dist/src/workers/ticketWorker.js) and the
# database CLI (dist/src/db/cli.js migrate | seed-clients | list | revoke).
ARG NODE_IMAGE=node:22.23.5-bookworm-slim

# Build stage: all dependencies, compile TypeScript to dist/
FROM ${NODE_IMAGE} AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
COPY scripts ./scripts
COPY examples ./examples
RUN npm run build

# Production dependencies only
FROM ${NODE_IMAGE} AS prod-deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

# Runtime stage: production dependencies, compiled output, migrations and the demo clients file
FROM ${NODE_IMAGE}
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    CLIENTS_FILE=/app/config/clients.json \
    AUDIT_LOG_FILE=/app/data/audit.jsonl
WORKDIR /app
COPY --from=prod-deps --chown=root:root /app/node_modules ./node_modules
COPY --from=build --chown=root:root /app/dist ./dist
COPY --chown=root:root package.json ./
COPY --chown=root:root migrations ./migrations
COPY --chown=root:root config ./config
# The node image ships a non-root "node" user (uid 1000). The code is owned by root and read-only to
# it; only /app/data (file mode: audit log, tickets, verifier state) is writable.
RUN mkdir -p /app/data && chown node:node /app/data
USER node

EXPOSE 3000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||3000)+'/livez').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

# Mount your own clients file over /app/config/clients.json (file mode) or seed Postgres with
# `node dist/src/db/cli.js seed-clients`, and set ALLOWED_HOSTS to the host names clients use.
CMD ["node", "dist/src/main.js"]
