/// <reference types="vitest/config" />

// Author: Animesh Kumar Dubey

import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// The browser only ever talks to /api on its own origin. In development Vite forwards
// /api/* to the backend (`npm run dev` in the project root listens on :3000); in the
// container nginx does the same (nginx/default.conf.template). No CORS anywhere.
const apiTarget = process.env.API_PROXY_TARGET ?? 'http://127.0.0.1:3000';

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: apiTarget,
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ''),
      },
    },
  },
  build: {
    sourcemap: true,
  },
  test: {
    // Line coverage of the UI code: CI fails below 90% and publishes the badge. The test support in
    // src/test and the entry point that only mounts the app are not product code.
    coverage: {
      provider: 'v8',
      include: ['src/**/*.{ts,tsx}'],
      exclude: ['src/test/**', 'src/**/*.test.{ts,tsx}', 'src/main.tsx', 'src/**/*.d.ts'],
      reporter: ['text', 'text-summary', 'lcov'],
    },
    environment: 'jsdom',
    setupFiles: ['./src/test/setup.ts'],
    css: false,
    restoreMocks: true,
    unstubGlobals: true,
  },
});
