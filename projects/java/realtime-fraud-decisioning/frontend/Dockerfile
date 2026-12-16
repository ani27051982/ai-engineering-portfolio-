# syntax=docker/dockerfile:1
# Fraud Operations: the Angular build served by unprivileged nginx, which also proxies /api/ to the fraud API.
#
#   docker build -t realtime-fraud-decisioning-ui:local frontend
#   docker run --rm -p 4200:8080 -e API_UPSTREAM=http://host.docker.internal:8080 realtime-fraud-decisioning-ui:local

FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM nginxinc/nginx-unprivileged:1.27-alpine
# Base URL of the fraud API; rendered into the nginx config at start. Only this variable is substituted.
ENV API_UPSTREAM=http://api:8080 \
    NGINX_ENVSUBST_FILTER=^API_UPSTREAM$
COPY nginx/security-headers.conf /etc/nginx/snippets/security-headers.conf
COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist/fraud-operations/browser /usr/share/nginx/html
# The base image already runs as the unprivileged nginx user (uid 101); stated here for clarity.
USER 101
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
