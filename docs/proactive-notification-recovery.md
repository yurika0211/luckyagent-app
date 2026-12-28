# Out-of-app delivery

A failed process launch releases the claim and attention reservation. An
ambiguous transport failure keeps its reservation until the claiming device
reconciles it. Adapter success acknowledges daemon acceptance even when the
request is concurrently cancelled. It does not imply the user read the message.

## Proposal retirement and recommendation gates

On each sync the server closes the proposal ID bound to a blocked, expired or
done task in the same scope. Closing preserves the proposal record. Suspended
tasks keep their proposal for an authorized resume. A fresh occurrence with a
new proposal ID is independent. Reconciliation still retries recommendation
staging from completed queue tasks if staging failed.

A pause at a worker checkpoint suspends the active queue claim without spending
a failure retry. The saved checkpoint and proposal remain available. Resuming
requires a newer, authorized snapshot matching that proposal. The server saves
the binding before waking the queue. After an interruption, it retries the
queue transition only if no new pause or revalidation is pending.

The worker pauses when it cannot verify the binding or the grant. Only idle
activity and an explicit YES from the worth check can promote a recommendation.
A failed check persists a hold until the intent, activity or policy changes.
If reconciliation cannot read or update recommendation state, that sync skips
out-of-app delivery. Previously cached eligibility is checked under policy v2.

Investigations start with one quarter of the configured token limit, subject
to a 4,000-token floor and a 24,000-token ceiling. A lower configured limit
always wins. These are admission limits based on estimated request costs.
