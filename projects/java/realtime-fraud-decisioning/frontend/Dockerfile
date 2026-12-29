# syntax=docker/dockerfile:1
# Fraud Operations: the Angular build served by unprivileged nginx. The sign-in gateway in front sends /api to the
# fraud API, so the browser talks to one origin (no CORS).
#
# Author: Animesh Kumar Dubey

FROM node:22-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM nginxinc/nginx-unprivileged:1.27-alpine
COPY nginx/security-headers.conf /etc/nginx/snippets/security-headers.conf
COPY nginx/default.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist/fraud-operations/browser /usr/share/nginx/html
# The base image already runs as the unprivileged nginx user (uid 101); stated here for clarity.
USER 101
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
