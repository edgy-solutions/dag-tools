# Airbyte

Set `AIRBYTE_HOST` to a running Airbyte server, set the destination credentials named in
`dagster_home/components/airbyte/component.yaml`, then:

```
dagster dev -w dagster_home/workspace.yaml
```

The component file shows every field.
