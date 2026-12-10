# web

The operator UI for clickhouse-movoor: Vite, React 19 with React Compiler,
TypeScript, Tailwind CSS 4, TanStack Router (file routes) and Query, a hey-api
client with Zod (mini) schemas, Vitest, and Storybook with MSW. The Go binary
embeds the build output (`embed.go`, `web/dist`).

## Commands

Run `pnpm install` at the repo root first (one workspace, one lockfile), then
run these from `web/` (or as `pnpm --dir web <script>` from the root). Story
tests need Chromium's headless shell once:
`pnpm exec playwright install --only-shell chromium`.

```bash
pnpm dev             # Vite on :5173; /api proxies to localhost:8080 (BACKEND=http://host:port overrides)
pnpm lint            # eslint, prettier included; any warning fails
pnpm typecheck       # tsc -b over the app, tests and config
pnpm test            # unit tests (jsdom) and every story in Chromium
pnpm test:unit       # jsdom only; pnpm test:storybook for stories only
pnpm test:coverage   # unit tests with a v8 coverage report
pnpm storybook       # :6006; pnpm build-storybook for a static build
pnpm build           # tsc -b, then vite build into dist/
pnpm format          # prettier over web/; pnpm format:check to verify
pnpm generate:api    # regenerate src/api from ../api/openapi.yaml
```

From the repo root, `pnpm knip` finds unused files, exports and dependencies,
and `pnpm lint:api` lints the OpenAPI spec.

## Structure

- `src/routes/`: file routes. `__root.tsx` holds the shell (query client,
  `ThemeProvider`, header) and the error component; `index.tsx` renders the
  cluster explorer. A route sets `head` and renders a page, nothing more.
- `src/routeTree.gen.ts` is written by the router's Vite plugin; never edit
  it. After adding, renaming or removing a route, run `pnpm exec vite build`
  (or `pnpm dev`) to regenerate it: `tsc`, and so `pnpm build`, fails until
  then.
- `src/pages/<section>/<Name>Page.tsx`, with page-only components in
  `src/pages/<section>/components/<Name>/` and hooks in
  `src/pages/<section>/hooks/`. Only a component used by more than one page
  moves to `src/components/<Category>/<Name>/` (`Feedback`, `Layout`,
  `Overlays`).
- A component lives in its own directory: `<Name>.tsx`, `<Name>.stories.tsx`,
  a test where it has logic, and an `index.ts` that exports what other modules
  import.
- `src/contexts/`, `src/providers/` and `src/hooks/` hold the theme context,
  its provider and `useTheme`.
- `src/utils/`: modules without React (`api-config.ts` configures the generated
  client, `format.ts` formats values and errors).
- Import through `@/`.
- Test-only files (tests, stories) are excluded from `tsconfig.app.json` and
  type-checked by `tsconfig.test.json`; config files by `tsconfig.node.json`.

## Data

- `api/openapi.yaml` is the source of truth. `src/api/` (client, types, Zod
  schemas, TanStack Query options) is generated from it by `pnpm
generate:api`: never edit it; commit it.
- Read server data with `useQuery(<op>Options(...))` and write with
  `useMutation(<op>Mutation())` from `@/api/@tanstack/react-query.gen`; types
  come from `@/api/types.gen`. Never `fetch` in a component or an effect.
- A mutation without its own error UI fails into a toast (the root query
  client's `MutationCache`); one that shows its error sets
  `meta: { errorHandled: true }`.

## Styling

Colours use the semantic tokens in `src/index.css`. The custom ESLint rules in
`eslint-rules/` reject hard-coded colours and primitive scales; see
`.claude/rules/theming.md`.

## Rules

- Fix lint findings rather than suppressing them. A suppression covers one
  line, names the rule and says why:
  `// eslint-disable-next-line <rule> -- why`. Unused ones fail lint.
- React Compiler memoizes components and hooks in the build, the tests and
  Storybook; the `react-hooks` lint rules keep code it can compile. Use
  `useMemo`/`memo` only for expensive work or a stable context value.

## Topic rules

`.claude/rules/` holds the rules for each kind of file. Claude Code loads them
for matching paths; other agents read the matching file before editing.

- `loading-states.md`: async data in pages and components
- `seo.md`: route head meta
- `storybook.md`: stories
- `theming.md`: colour tokens and the dark theme
