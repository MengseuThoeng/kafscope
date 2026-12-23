import { fileURLToPath } from 'node:url'
import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: { alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) } },
  server: { proxy: { '/api': 'http://127.0.0.1:8080' } },
  // One bundle, about 170 kB gzipped, that browsers keep after the first visit.
  build: { chunkSizeWarningLimit: 700 },
  test: { testTimeout: 20_000, environment: 'jsdom', setupFiles: './src/test-setup.ts' },
})
