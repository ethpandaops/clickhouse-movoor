---
paths:
  - '**/src/routes/**/*.tsx'
---

# Head meta

- Base meta tags live in `src/routes/__root.tsx`; a route overrides or extends
  them with `head: () => ({ meta: [...] })`.
- Only literals and `import.meta.env.VITE_*` (defined in `vite.config.ts`) go
  in `head`, never runtime variables.
- Every route sets its own `title` and `description`.
