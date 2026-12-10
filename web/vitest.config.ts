import { defineConfig } from 'vitest/config';
import babel from '@rolldown/plugin-babel';
import react, { reactCompilerPreset } from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';
import { playwright } from '@vitest/browser-playwright';
import { storybookTest } from '@storybook/addon-vitest/vitest-plugin';
import path from 'path';

const dirname = import.meta.dirname;

// Package scripts raise VITEST_CHROMIUM_GC_DISK_THRESHOLD_GB so Vitest's
// Linux workaround collects Chromium garbage after each file. Playwright
// stores shared memory in /tmp, which consumes RAM when /tmp is a tmpfs.

export default defineConfig({
  resolve: {
    alias: {
      '@': path.resolve(dirname, './src'),
    },
  },
  test: {
    // Bound jsdom workers even on machines with many CPU cores.
    maxWorkers: 4,
    globals: true,
    fakeTimers: {
      toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'setImmediate', 'clearImmediate', 'Date'],
    },
    coverage: {
      provider: 'v8',
      include: ['src/**/*.{ts,tsx}'],
      exclude: ['src/api/**', 'src/routeTree.gen.ts', 'src/**/*.{test,stories}.{ts,tsx}', 'src/**/*.d.ts'],
    },
    projects: [
      {
        // Unit tests in jsdom.
        extends: true,
        // Tests run what ships: compiled by React Compiler, as vite.config.ts builds.
        plugins: [react(), babel({ presets: [reactCompilerPreset()] })],
        test: {
          name: 'unit',
          environment: 'jsdom',
          include: ['src/**/*.test.{ts,tsx}'],
          setupFiles: ['./vitest.setup.ts'],
        },
      },
      {
        // Every story is a test: it must render and pass its play function in
        // headless Chromium.
        extends: true,
        // storybookTest does not load vite.config.ts, so stories get React
        // Compiler here, like the unit project and the builds.
        plugins: [
          tailwindcss(),
          react(),
          babel({ presets: [reactCompilerPreset()] }),
          storybookTest({
            configDir: path.join(dirname, '.storybook'),
            storybookScript: 'pnpm storybook',
            tags: { exclude: ['test-exclude'] },
          }),
        ],
        optimizeDeps: {
          include: [
            'react',
            'react-dom',
            'react-dom/client',
            'react/jsx-dev-runtime',
            'react/jsx-runtime',
            '@heroicons/react/24/solid',
            '@tanstack/react-query',
            '@tanstack/react-router',
            'clsx',
            'zod',
            'zod/mini',
            '@storybook/addon-docs',
            '@storybook/addon-docs/blocks',
            'msw-storybook-addon',
            'storybook/test',
            'storybook/viewport',
          ],
        },
        test: {
          name: 'storybook',
          maxWorkers: 2,
          // Finish the jsdom project before opening Chromium pages.
          sequence: { groupOrder: 1 },
          setupFiles: ['./.storybook/vitest-setup.ts'],
          browser: {
            enabled: true,
            headless: true,
            instances: [{ browser: 'chromium', provider: playwright() }],
          },
        },
      },
    ],
  },
});
