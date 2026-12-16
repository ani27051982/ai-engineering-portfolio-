# Build stage: compile TypeScript to dist/
FROM node:22-slim AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
COPY scripts ./scripts
COPY examples ./examples
RUN npm run build

# Runtime stage: production dependencies and compiled output only
FROM node:22-slim
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    CLIENTS_FILE=/app/config/clients.json \
    AUDIT_LOG_FILE=/app/data/audit.jsonl
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /app/dist ./dist
COPY config ./config
# The node image ships a non-root "node" user; only the audit directory is writable.
RUN mkdir -p /app/data && chown node:node /app/data
USER node

EXPOSE 3000
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s \
  CMD node -e "fetch('http://127.0.0.1:3000/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

# The same image runs the audit verifier (dist/src/workers/verifier.js) and the ticket worker
# (dist/src/workers/ticketWorker.js); see docker-compose.yml.
# Mount your own clients file over /app/config/clients.json and set ALLOWED_HOSTS to the
# host names clients use, which turns on Host header checking when binding to 0.0.0.0.
CMD ["node", "dist/src/main.js"]
