# Object lifecycle rules

Lifecycle rules move or delete objects automatically. A rule matches objects by prefix or by tag.

## Storage classes

Objects can move from the standard class to the infrequent class after 30 days at the earliest, and to the archive class after 90 days at the earliest. Reading an archived object requires a restore that takes up to 12 hours.

## Expiration

A rule can delete objects a number of days after creation. With versioning enabled, a rule can also delete noncurrent versions after a set number of days.
