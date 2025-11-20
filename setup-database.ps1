# PowerShell script to create the database
# Run this after Docker containers are up

$server = "localhost"
$port = "1433"
$username = "sa"
$password = "YourStrong@Passw0rd"
$database = "eventdb"

Write-Host "Creating database $database..." -ForegroundColor Yellow

# Try using sqlcmd if available
$sqlcmd = Get-Command sqlcmd -ErrorAction SilentlyContinue

if ($sqlcmd) {
    $query = "IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = '$database') CREATE DATABASE $database"
    & sqlcmd -S "$server,$port" -U $username -P $password -Q $query
    Write-Host "Database created successfully!" -ForegroundColor Green
} else {
    Write-Host "sqlcmd not found. Please create the database manually:" -ForegroundColor Yellow
    Write-Host "1. Connect to SQL Server: Server=$server,$port; User=$username; Password=$password" -ForegroundColor Cyan
    Write-Host "2. Run: CREATE DATABASE $database" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "Or install sqlcmd from: https://learn.microsoft.com/en-us/sql/tools/sqlcmd/sqlcmd-utility" -ForegroundColor Yellow
}

