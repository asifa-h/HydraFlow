param([ValidateSet('topics','describe','groups','lag','read','reset-preview','reset')][string]$Action='topics',
    [string]$Topic='hydro.water-level.raw',[string]$Group='hydraflow-archive-v1',[int]$Partition=0,[long]$Offset=0)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
if ($Topic -notmatch '^hydro\.[a-z0-9.-]+$' -or $Group -notmatch '^hydraflow-[a-zA-Z0-9.-]+$' -or $Partition -lt 0 -or $Offset -lt 0) { throw 'Invalid HydraFlow topic, group or position' }
$server=@('--bootstrap-server','kafka:9092')
switch ($Action) {
    topics { $tool='kafka-topics.sh'; $options=@('--list') }
    describe { $tool='kafka-topics.sh'; $options=@('--describe','--topic',$Topic) }
    groups { $tool='kafka-consumer-groups.sh'; $options=@('--list') }
    lag { $tool='kafka-consumer-groups.sh'; $options=@('--describe','--group',$Group) }
    read { $tool='kafka-console-consumer.sh'; $options=@('--topic',$Topic,'--partition',$Partition,'--offset',$Offset,'--max-messages',1,'--timeout-ms',10000) }
    default {
        $tool='kafka-consumer-groups.sh'
        $options=@('--group',$Group,'--topic',"${Topic}:$Partition",'--reset-offsets','--to-offset',$Offset)
        if ($Action -eq 'reset') {
            $response=Read-Host "Reposition inactive group $Group, $Topic partition $Partition to $Offset. Enter RESET $Group"
            if ($response -cne "RESET $Group") { throw 'Reset cancelled' }
            $options+='--execute'
        } else { $options+='--dry-run' }
    }
}
docker compose --profile '*' exec -T kafka "/opt/kafka/bin/$tool" @server @options
if ($LASTEXITCODE) { throw "Kafka $Action failed" }
