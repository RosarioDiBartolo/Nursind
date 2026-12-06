import { defineConfig } from 'vite';

export default defineConfig({
    build: { rollupOptions: { input: { legacy: 'index.html', inspector: 'inspector.html' } } },
    css: {
        postcss: {
            plugins: []
        }
    },
    server: {
        host: '127.0.0.1',
        proxy: {
            '/api': 'http://127.0.0.1:8765'
        }
    }
});