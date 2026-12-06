# Limit scripts to a dedicated HydraFlow Compose project, including clean-start rehearsals.
$projectName = if ($env:HYDRA_PROJECT) { $env:HYDRA_PROJECT } else { 'hydraflow' }
if ($projectName -notmatch '^hydraflow(-[a-z0-9]+)?$') { throw 'HYDRA_PROJECT must be hydraflow or hydraflow-<suffix>' }
$env:COMPOSE_PROJECT_NAME=$projectName
