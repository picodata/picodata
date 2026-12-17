## fix/webui

- The tiers/replicasets/instances table adapts to the screen width: the
  hardcoded 1440px minimum is gone, columns are rebalanced so cells are no
  longer truncated, long captions shrink to an ellipsis with a tooltip, and
  the content scrolls horizontally instead of being clipped ([!3699]).
