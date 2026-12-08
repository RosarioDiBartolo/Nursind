import { defineConfig } from 'vite';
import tailwindcss from '@tailwindcss/vite';

export default defineConfig({
    plugins: [tailwindcss()],
    build: { rollupOptions: { input: { legacy: 'index.html', inspector: 'inspector.html' } } },
    // Keep Vite from discovering unrelated PostCSS configs above this project.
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