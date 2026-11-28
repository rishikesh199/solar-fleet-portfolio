# cleanup.ps1 - Safe AWS resource cleanup script for Windows PowerShell
param(
    [string]$Environment = "dev"
)

$ErrorActionPreference = "Stop"

Write-Host "WARNING: This will destroy AWS resources in the '$Environment' environment." -ForegroundColor Yellow
$confirm = Read-Host "Are you sure you want to proceed? (y/N)"

if ($confirm -ne 'y' -and $confirm -ne 'Y') {
    Write-Host "Cleanup aborted." -ForegroundColor Green
    exit 0
}

Write-Host "Proceeding with Terraform destroy (interactive approval required)..." -ForegroundColor Cyan
Push-Location infra/terraform
try {
    terraform destroy -var="environment=$Environment"
} finally {
    Pop-Location
}

Write-Host "Terraform destroy complete." -ForegroundColor Green

Write-Host "Checking for retained S3 buckets..." -ForegroundColor Cyan
try {
    $buckets = aws s3api list-buckets --query "Buckets[?contains(Name, 'solar-fleet-data-$Environment')].Name" --output text
    if ($buckets -and $buckets -ne "None") {
        $bucketList = ($buckets -split "\s+") | Where-Object { $_ }
        foreach ($bucket in $bucketList) {
            $confirmBucket = Read-Host "Do you want to empty and delete retained bucket $bucket? (y/N)"
            if ($confirmBucket -eq 'y' -or $confirmBucket -eq 'Y') {
                Write-Host "Emptying $bucket..."
                aws s3 rm "s3://$bucket" --recursive
                Write-Host "Deleting $bucket..."
                aws s3api delete-bucket --bucket $bucket
            } else {
                Write-Host "Skipping bucket $bucket."
            }
        }
    }
} catch {
    Write-Warning "Could not list or empty S3 buckets via AWS CLI: $_"
}

Write-Host "Cleanup finished successfully." -ForegroundColor Green
