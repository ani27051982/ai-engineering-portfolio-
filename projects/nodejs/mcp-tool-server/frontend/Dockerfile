# syntax=docker/dockerfile:1.7
# MCP Admin web UI: a static React build served by unprivileged nginx, which also reverse-proxies
# /api/ to the backend so the browser talks to one origin (no CORS).

FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM nginxinc/nginx-unprivileged:1.27-alpine AS runtime
# host:port of the backend API: the compose service and the Kubernetes Service are both
# named mcp-server, which is also in ALLOWED_HOSTS for the /mcp Host header check.
ENV API_UPSTREAM=mcp-server:3000
COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html
# The base image runs as the unprivileged nginx user (uid 101); nothing here needs root.
USER 101
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
