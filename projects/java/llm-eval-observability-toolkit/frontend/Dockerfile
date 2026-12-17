# syntax=docker/dockerfile:1.7
# LLM observability console: a static React build served by unprivileged nginx, which also
# proxies /api/ to the llmobs Java service so the browser talks to one origin.
#
#   docker build -t llm-eval-observability-toolkit-java-ui:local frontend
#
# Author: Animesh Kumar Dubey

FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM nginxinc/nginx-unprivileged:1.27-alpine AS runtime
# host:port of the API: the compose service name by default, llmobs-api:8080 in Kubernetes.
ENV API_UPSTREAM=api:8080
COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html
# The base image already runs as the unprivileged nginx user (uid 101).
USER 101
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
