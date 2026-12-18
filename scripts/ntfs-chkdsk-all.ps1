#Requires -Version 7
# Record chkdsk's verdict on a batch of NTFS images with scripts/ntfs-chkdsk.ps1.
#
# Usage (elevated PowerShell 7):
#   pwsh -File scripts/ntfs-chkdsk-all.ps1 [-Dir <dir>] [-Filter 'fs.ntfs.bad-*.img','ours-*.img']
#
# Each image is only read: chkdsk runs on a throwaway copy attached read-only. Writes
# `<id>.chkdsk.txt` beside each image, its row in verdicts.tsv, and everything printed to
# chkdsk-all.log. The images come from scripts/ntfs-damage.py; see docs/ntfs_fsck_plan.md.

[CmdletBinding()]
param(
    [string] $Dir = (Join-Path $PSScriptRoot '..\regression-tests\scratch\ntfs-fixtures'),
    [string[]] $Filter = @('fs.ntfs.bad-*.img', 'fs.ntfs.odd-*.img', 'ours-*.img')
)

$ErrorActionPreference = 'Stop'
$who = [Security.Principal.WindowsPrincipal] [Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $who.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Write-Error 'Run this from an elevated PowerShell 7 prompt: attaching a VHD needs it.'
    exit 2
}
$Dir = (Resolve-Path $Dir).Path
$chkdsk = Join-Path $PSScriptRoot 'ntfs-chkdsk.ps1'
# `pwsh -File` hands `-Filter a,b` over as one string.
$Filter = @($Filter | ForEach-Object { $_ -split ',' })

Start-Transcript -Path (Join-Path $Dir 'chkdsk-all.log') -UseMinimalHeader | Out-Null
try {
    $images = @($Filter | ForEach-Object { Get-ChildItem -Path $Dir -Filter $_ } | Sort-Object Name -Unique)
    if (-not $images) { throw "no image in $Dir matches $($Filter -join ', ')" }
    Write-Host "$($images.Count) images, four at a time"
    $results = $images | ForEach-Object -ThrottleLimit 4 -Parallel {
        $id = $_.BaseName
        $log = Join-Path $using:Dir "$id.chkdsk.txt"
        $line = & pwsh -NoProfile -File $using:chkdsk -Image $_.FullName -Log $log | Select-Object -Last 1
        [pscustomobject]@{ Id = $id; Verdict = ($line -replace '^RESULT: ', ''); Code = $LASTEXITCODE }
    } | Sort-Object Id
    $results | ForEach-Object { Write-Host ('  {0,-36} {1}' -f $_.Id, $_.Verdict) }

    $file = Join-Path $Dir 'verdicts.tsv'
    $rows = [ordered]@{}
    if (Test-Path $file) {
        Get-Content $file | Select-Object -Skip 1 | Where-Object { $_ } | ForEach-Object { $rows[($_ -split "`t")[0]] = $_ }
    }
    foreach ($r in $results) { $rows[$r.Id] = @($r.Id, 'record', $r.Verdict, $r.Code) -join "`t" }
    Set-Content -Path $file -Value (@("id`texpect`tchkdsk`texit") + @($rows.Values)) -Encoding utf8
    Write-Host "Done: $file"
} catch {
    Write-Host "FAILED: $($_.Exception.Message)`n$($_.ScriptStackTrace)"
    throw
} finally {
    Stop-Transcript | Out-Null
}
