# PowerShell script to start all services on Windows with visible log windows

Write-Host "Starting all services..." -ForegroundColor Green

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$projectRoot = [System.IO.Path]::GetFullPath((Join-Path $scriptDir ".."))

function Start-ServiceWindow {
    param(
        [string]$ServiceName,
        [string]$Command
    )

    Write-Host "  → $ServiceName" -ForegroundColor Yellow

    $psCommand = @(
        "-NoExit",
        "-Command",
        "cd `"$projectRoot`"; Write-Host '[$ServiceName] running...' -ForegroundColor Cyan; $Command"
    )

    Start-Process powershell -ArgumentList $psCommand -WorkingDirectory $projectRoot -WindowStyle Normal
}

Write-Host "Starting producer services..." -ForegroundColor Yellow
Start-ServiceWindow -ServiceName "User Service" -Command "go run cmd/user-service/main.go"
Start-ServiceWindow -ServiceName "Order Service" -Command "go run cmd/order-service/main.go"
Start-ServiceWindow -ServiceName "Payment Producer" -Command "go run cmd/payment-producer/main.go"

Write-Host "Starting consumer services..." -ForegroundColor Yellow
Start-ServiceWindow -ServiceName "Inventory Service" -Command "go run cmd/inventory-service/main.go"
Start-ServiceWindow -ServiceName "Payment Consumer" -Command "go run cmd/payment-consumer/main.go"
Start-ServiceWindow -ServiceName "Notification Service" -Command "go run cmd/notification-service/main.go"

Write-Host "Starting API service..." -ForegroundColor Yellow
Start-ServiceWindow -ServiceName "API Service" -Command "go run cmd/api-service/main.go"

Write-Host ""
Write-Host "All services started!" -ForegroundColor Green
Write-Host "Each service now runs in its own PowerShell window. Close a window to stop that service." -ForegroundColor Cyan

