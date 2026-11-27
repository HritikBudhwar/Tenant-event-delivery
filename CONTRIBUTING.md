# Contributing

## Development setup

Requirements:

- Node.js 22 or newer
- Docker with Docker Compose, or Postgres 15+

```bash
npm ci
docker compose up --build
```

## Testing

Run the unit and integration test suite with a Postgres database:

```bash
TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/relay_test npm test
```

Use `npm run test:unit` for fast unit tests and `npm run test:integration` for the integration suite.

## Pull requests

- Keep changes focused and describe the behavior being changed.
- Add or update tests for bug fixes and new behavior.
- Run the relevant test command before submitting.
- Use Conventional Commit prefixes such as `feat`, `fix`, `docs`, `test`, or `chore`.
