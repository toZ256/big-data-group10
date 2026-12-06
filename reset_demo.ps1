param(
    [switch]$Force
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ParquetDir = Join-Path $RootDir "data\parquet"
$CheckpointDir = Join-Path $RootDir "data\checkpoint"

Write-Host "=== Reset Demo PaySim1 Real-Time Fraud Detection ===" -ForegroundColor Cyan
Write-Host "Folder yang akan dibersihkan:"
Write-Host "  - $ParquetDir"
Write-Host "  - $CheckpointDir"
Write-Host "(Dataset mentah di data\raw tidak akan dihapus)" -ForegroundColor DarkGray

if (-not $Force) {
    $confirm = Read-Host "Lanjutkan membersihkan data output dan checkpoint? (y/N)"
    if ($confirm -notin @("y", "Y", "yes", "YES")) {
        Write-Host "Dibatalkan." -ForegroundColor Yellow
        exit 0
    }
}

foreach ($dir in @($ParquetDir, $CheckpointDir)) {
    if (Test-Path $dir) {
        Get-ChildItem -Path $dir -Force | Where-Object { $_.Name -ne ".gitkeep" } | Remove-Item -Recurse -Force
        Write-Host "[OK] Dibersihkan: $dir" -ForegroundColor Green
    } else {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
        Write-Host "[OK] Dibuat ulang: $dir" -ForegroundColor Green
    }
}

Write-Host "`nSelesai! Pastikan container Spark di-restart jika sedang berjalan agar membaca offset/checkpoint bersih:" -ForegroundColor Cyan
Write-Host "  docker compose restart spark" -ForegroundColor White
