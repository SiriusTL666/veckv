import { defineConfig, type Plugin } from 'vite'
import react from '@vitejs/plugin-react'

const health: Plugin = {
  name: 'web-console-health',
  configureServer(server) {
    server.middlewares.use('/health', (_req, res) => {
      res.setHeader('Content-Type', 'application/json')
      res.end(JSON.stringify({ status: 'ok', node_id: 'web-console', role: 'web' }))
    })
  },
}

export default defineConfig({
  plugins: [react(), health],
  server: { port: 3000, strictPort: true },
  build: {
    rollupOptions: {
      output: {
        manualChunks: { react: ['react', 'react-dom'], chart: ['echarts/core', 'echarts/charts', 'echarts/components', 'echarts/renderers'] },
      },
    },
  },
})
