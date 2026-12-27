# Stopping a foreground session

A session stop preserves active and queued child handoffs, even when a child
occupies the primary runner slot. Targeted stops continue to address one run
by ID. Deleted sessions do not retain queued child work.
