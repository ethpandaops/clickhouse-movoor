---
paths:
  - '**/src/**/*.tsx'
  - '**/src/**/*.ts'
  - '**/src/index.css'
---

# Theming

Two-tier colour architecture defined in `src/index.css`:

- **Tier 1:** primitive scales (neutral) with 50-950 shades.
- **Tier 2:** semantic tokens that reference tier 1.

## Semantic tokens

- Brand: `primary`, `secondary`, `accent`
- UI: `background`, `surface`, `foreground`, `muted`, `border`
- State: `success`, `warning`, `danger`

## Usage

Always use semantic tokens, never primitive scales (`bg-neutral-500`) or
literal colours. The custom ESLint rules in `eslint-rules/`
(`movoor/no-hardcoded-colors`, `movoor/no-primitive-color-scales`) reject both.

```tsx
<div className="border-border bg-primary text-foreground" />
<button className="text-muted hover:bg-accent" />
```

## Modifying the theme

Edit the semantic mappings in `src/index.css` under `@layer base` (`:root` for
light, `html.dark` for dark). `ThemeProvider` toggles the `dark` class on
`<html>`.
