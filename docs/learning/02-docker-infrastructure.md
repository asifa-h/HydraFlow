# Docker and Compose

A container is a process with an isolated filesystem and network context. A named volume survives container replacement.

Compose resolves service dependencies. DNS inside the dedicated network maps kafka to the broker; the Windows host uses a different advertised listener.

## Follow the implementation

Read docker-compose.yml and compose.streaming.yml. scripts/start.ps1 validates the published port, waits for broker readiness and creates topics. Resource limits bound the laptop profile.

## Run an experiment

```powershell
docker compose --profile '*' ps
```

Compare the published API port with the private database listener.

## Debugging and recovery

Read service logs before retrying. A healthy dependency can still contain zero rows.

## Interview, exercise and assessment

Which data survives container recreation? Named volumes and bind-mounted spools, subject to the host's own durability. Stop the project with its savepoint script and verify persistent rows on resume. To check your answer, identify the input, durable output and failure boundary using a concrete project record. Use the chapter number in LEARNING_ROADMAP.md to place this exercise in the sequence.

[Official reference](https://docs.docker.com/compose/)

## Prove project isolation

scripts/rehearse.ps1 creates a separate clone. HYDRA_PROJECT selects a Compose name, while the five port variables choose loopback bindings. Generated credentials, file mounts and named volumes are independent. The default project uses a single Docker host. Check the health of Kafka and Flink before looking for a serving row.

**Independent exercise**

Write a PowerShell test that reads only the network names, volume names and host IPs from the in-memory Compose model. Reject a fixed shared volume name or a wildcard host binding. Test it against two temporary JSON objects. Why would changing only the published port leave state shared?
