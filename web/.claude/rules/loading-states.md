---
paths:
  - '**/src/pages/**/*.tsx'
  - '**/src/components/**/*.tsx'
---

# Loading states

- Render loading, error and settled states for every asynchronous read, and
  empty where that can happen. Stories cover each one.
- A significant data fetch gets a page-specific skeleton, `<PageName>Skeleton`
  or `<ComponentName>Skeleton`, beside the page's other components in
  `src/pages/<section>/components/` (see `ClusterExplorerSkeleton`). Match its
  layout to the real content.
- Only use a skeleton for significant data fetches.
