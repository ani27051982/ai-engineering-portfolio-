/// <reference types="vitest/config" />

// Author: Animesh Kumar Dubey

import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// In development the browser talks to Vite only; /api/* is forwarded to the FastAPI service
// (`make run` in the project root listens on :8000), so no CORS is needed. In the container
// the same /api/ prefix is proxied by nginx (nginx/default.conf.template).
const apiTarget = process.env.API_PROXY_TARGET ?? 'http://localhost:8000';

const proxy = {
  '/api': {
    target: apiTarget,
    changeOrigin: true,
    rewrite: (path: string) => path.replace(/^\/api/, ''),
  },
};

export default defineConfig({
  plugins: [react(), tailwindcss()],
  // `npm run dev` and `npm run preview` (the production build) proxy the same way.
  server: { port: 5173, proxy },
  preview: { port: 4173, proxy },
  build: {
    sourcemap: true,
  },
  test: {
    environment: 'jsdom',
    setupFiles: ['./src/test/setup.ts'],
    css: false,
    restoreMocks: true,
    // user-event typing is slow on shared CI runners, more so with coverage on
    testTimeout: 20000,
    coverage: {
      provider: 'v8',
      include: ['src/**/*.{ts,tsx}'],
      // main.tsx only mounts <App /> into the page; test helpers are not product code.
      exclude: ['src/main.tsx', 'src/test/**', 'src/**/*.test.{ts,tsx}'],
      reporter: ['text', 'lcov'],
    },
  },
});
