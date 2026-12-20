# Known test issues

- `.env` is tracked and contains demo credentials/placeholder secret key. Replace it for any non-local deployment.
- Bot detection is case-sensitive; uppercase `[BOT]` is not detected.
- Docker course tests are environment-dependent and require the running Compose stack.
- Live end-to-end counts can differ because the fixture and live fallback inputs are not interchangeable.
