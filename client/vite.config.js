import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      // Forward API calls to the existing Express server (default :8080)
      '/tweet': 'http://localhost:8080',
      '/health': 'http://localhost:8080'
    }
  }
});

