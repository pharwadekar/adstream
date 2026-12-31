# Contributing

## Workflow

1. Start from an issue that belongs to a milestone.
2. Branch from `main` as `type/issue-short-name`, for example
   `feat/12-replay-checkpoint`.
3. Keep pull requests small and focused on one change.
4. Link the issue and any requirement IDs from
   [docs/requirements.md](docs/requirements.md).
5. Rebase-merge once checks pass, so individual commits stay on `main`.

## Checks

```sh
uv run ruff check . && uv run ruff format --check . && uv run mypy
uv run pytest                                                # unit tests
uv run pytest -m "integration or not integration" --cov      # all tests, needs Docker
```

Integration tests start their own Kafka on port 19092 and remove it afterwards.
They do not touch the development services.

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org/): `feat`, `fix`,
`docs`, `test`, `refactor`, `perf`, `build`, `ci` or `chore`. Each commit should
leave the project in a working state.

## Rules

- Never commit dataset files, trained weights or secrets.
- Test fixtures must be synthetic.
- Report only measured results, together with the hardware and configuration.
- Record significant design decisions in `docs/adr/`.
