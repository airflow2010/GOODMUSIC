# Manual genre decisions

Every manual rating saves the genre the reviewer approved in
`ratings.<rating_key>.genre_override`, even when it matches the current
AI classification. Accepting the suggestion is an explicit decision.

Preserve this value and its precedence over the video's `genre` during
reclassification, migrations, and cleanup. Only a new manual decision by
that reviewer should change their approved genre. In code reviews and
refactors, treat matching values as intentional and never propose omitting them.

In the all-videos table, highlight a reviewer's approved genre only when
it differs from the current AI classification. Ignore case and surrounding
whitespace when comparing the two values.
