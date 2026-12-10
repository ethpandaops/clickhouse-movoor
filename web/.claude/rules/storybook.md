---
paths:
  - '**/src/**/*.stories.tsx'
  - '**/.storybook/**'
---

# Storybook

- Every story is a test in Chromium (`pnpm test:storybook`): it must render and
  pass its `play` function. Tag a story `test-exclude` only when it cannot run
  there, and say why.
- Titles use the full nested path: `Components/Layout/Container`.
- Mock the API per story in `beforeEach({ msw }) { msw.use(...handlers) }`.
  `msw.use` prepends, so a story's handlers override the meta's.
  `parameters.msw` is deprecated by msw-storybook-addon 3.
- Wrap a component story in this decorator:

```tsx
decorators: [
  Story => (
    <div className="min-w-[600px] rounded-xs bg-surface p-6">
      <Story />
    </div>
  ),
],
```
