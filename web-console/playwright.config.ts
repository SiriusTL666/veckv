import { defineConfig } from '@playwright/test'

const baseURL = 'http://127.0.0.1:3105'
export default defineConfig({
  testDir: './tests',
  testMatch: '**/*.spec.ts',
  timeout: 30_000,
  use: {
    baseURL,
    channel: process.env.PW_CHANNEL || undefined,
    viewport: { width: 1366, height: 768 },
    locale: 'zh-CN',
    reducedMotion: 'reduce',
    screenshot: 'only-on-failure',
  },
  webServer: {
    command: 'npm run dev -- --host 127.0.0.1 --port 3105',
    env: { VITE_DATA_SOURCE: 'mock', VITE_GATEWAY_URL: 'http://localhost:8080', VITE_CHAOS_URL: 'http://localhost:8090' },
    url: baseURL + '/health',
    reuseExistingServer: false,
  },
})
