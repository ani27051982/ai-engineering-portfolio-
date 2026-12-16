# Feature flag operations
<!-- fault_type=general; owner=platform -->

## Owning flags
Every flag belongs to one service and is named <service>.<feature>. Turning off an experiment flag
is always safe and immediate. Turning on a protective flag such as request coalescing is safe.

## Limits
Automation may change one flag at a time and records the previous value so that it can be
reverted.
