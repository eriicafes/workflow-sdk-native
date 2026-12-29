# World Remote upstream

A World served over [world-remote](world-remote.md) works with the Workflow
SDK today through `@eriicafes/workflow-world-remote`:

```sh
export WORKFLOW_TARGET_WORLD=@eriicafes/workflow-world-remote
export WORKFLOW_REMOTE_URL=http://localhost:8080/v1/workflow
export WORKFLOW_REMOTE_TOKEN=... # when the server requires one
npx workflow web
```

One change in the Workflow SDK would make it work as a built-in World does.

## A URL as the target World

`WORKFLOW_TARGET_WORLD` (and the CLI's `--backend`) could take an `http:` or
`https:` URL and load `@eriicafes/workflow-world-remote` for it, so
`WORKFLOW_TARGET_WORLD=http://localhost:8080/v1/workflow` is enough. The
token stays in `WORKFLOW_REMOTE_TOKEN`, out of the URL.
