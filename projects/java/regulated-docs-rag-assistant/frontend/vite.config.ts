/// <reference types="vitest/config" />

/**
 * Vite config: React, Tailwind, the /api dev proxy to the Spring Boot service and the Vitest setup.
 *
 * @author Animesh Kumar Dubey
 */
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// In development the browser talks to Vite only; /api/* goes to the Java service
// (`make run` in the project root listens on :8080) with the prefix stripped, so no CORS is
// needed. In the container nginx does the same (nginx/default.conf.template).
const apiTarget = process.env.API_PROXY_TARGET ?? 'http://localhost:8080';

const proxy = {
  '/api': {
    target: apiTarget,
    changeOrigin: true,
    rewrite: (path: string) => path.replace(/^\/api/, ''),
  },
};

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: { port: 5173, proxy },
  preview: { port: 4173, proxy },
  build: { sourcemap: true },
  test: {
    environment: 'jsdom',
    setupFiles: ['./src/test/setup.ts'],
    css: false,
    restoreMocks: true,
  },
});
