import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  base: '/_ui/',
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/_ui/api': 'http://127.0.0.1:9200',
      '/_cat': 'http://127.0.0.1:9200',
      '/_cluster': 'http://127.0.0.1:9200',
      '/_search': 'http://127.0.0.1:9200',
      '/_bulk': 'http://127.0.0.1:9200',
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    sourcemap: false,
  },
});
