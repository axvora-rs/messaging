# Messaging repository instructions

- Preserve tenant isolation across queues, messages, jobs, retries, and persistence.
- Keep outbox/inbox operations idempotent and transactional; retries and queues must be bounded.
- Keep provider features opt-in and compile each backend independently and in combination.
- Never introduce unsafe code or log credentials and message payload secrets.
