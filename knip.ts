// Knip runs from the workspace root so the graph spans every package. Its Vite,
// Vitest and Storybook plugins find main.tsx, the test setup and the stories on
// their own.
export default {
  // Tailwind 4 and its plugins are imported from CSS: reduce the stylesheet to
  // its imports so knip sees those dependencies.
  compilers: {
    css: (text: string): string =>
      [...text.matchAll(/@(?:import|plugin)\s+(['"][^'"]+['"])/g)].map(m => `import ${m[1]};`).join('\n'),
  },
  // CI runs package scripts as `pnpm --dir web <script>`, which knip reads as
  // bare binaries; every name here is a script in web/package.json, except
  // `playwright`, web's dependency reached through `pnpm --dir web exec`.
  ignoreBinaries: ['build', 'lint', 'typecheck', 'build-storybook', 'playwright'],
  workspaces: {
    web: {
      entry: ['src/routes/**/*.tsx'],
      project: ['src/**/*.{ts,tsx,css,mdx}'],
      // Generated from api/openapi.yaml; it exports every operation and type
      // whether or not the app uses it.
      ignore: ['src/api/**'],
    },
  },
};
