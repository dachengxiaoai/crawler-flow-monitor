# Zero-dependency PowerShell helper for Crawler Flow Monitor (fail-open).
# Usage:
#   . .\crawler_flow.ps1
#   Send-CrawlerFlowReport -TaskId "ps-sync-01" -Name "win_archive_sync" -Processed 200 -Success 200 -Expected 500 -Description "Windows 定时归档同步脚本"

$script:MonitorBaseUrl = if ($env:MONITOR_SERVER_URL) { $env:MONITOR_SERVER_URL.TrimEnd("/") } else { "http://127.0.0.1:8765" }

function Send-CrawlerFlowReport {
    param(
        [Parameter(Mandatory=$true)][string]$TaskId,
        [Parameter(Mandatory=$true)][string]$Name,
        [int]$Processed = 0,
        [int]$Success = 0,
        [int]$Failed = 0,
        [int]$Expected = 0,
        [string]$Category = "batch_script",
        [string]$Status = "running",
        [string]$Cursor = "init",
        [string]$Description = "",
        [string]$Dataset = "default_dataset",
        [string]$ModelName = "PowerShell-Runtime"
    )
    $payload = @{
        task_id = $TaskId
        name = $Name
        category = $Category
        status = $Status
        pid = $PID
        cwd = (Get-Location).Path
        processed_records = $Processed
        success_records = $Success
        failed_records = $Failed
        total_expected = $Expected
        current_cursor = $Cursor
        description = $Description
        dataset_name = $Dataset
        model_name = $ModelName
    } | ConvertTo-Json -Compress
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($payload)
        Invoke-RestMethod -Uri "$script:MonitorBaseUrl/api/v1/tasks/report" -Method Post -ContentType "application/json; charset=utf-8" -Body $bytes -TimeoutSec 2 | Out-Null
    } catch {
        # Fail-open: never break caller script
    }
}
