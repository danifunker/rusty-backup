#Requires -Version 7
# Windows chkdsk as an NTFS oracle for a disk or volume image. Read-only: the
# image itself is never attached.
#
# Usage (elevated):
#   pwsh -File scripts/ntfs-chkdsk.ps1 -Image vol.img [-Log out.txt] [-ReadWrite]
#
# The image is copied into a temporary fixed VHD. A bare volume (NTFS boot
# sector at byte 0) gets a 1 MiB MBR in front so Windows sees a partition. The
# VHD is attached read-only, so NTFS self-healing cannot repair anything on
# mount before chkdsk looks, and chkdsk (no /f) runs against the volume's GUID
# path, so no drive letter is needed. -ReadWrite attaches the copy writable;
# use it only if read-only chkdsk refuses the volume.
#
# Exit codes: 0 chkdsk found no problems, 1 it found problems, 2 the harness
# could not run it (not elevated, no volume, unexpected output). chkdsk's
# output is matched in English. The last line is always "RESULT: clean",
# "RESULT: problems" or "RESULT: error <why>".
#
# See docs/ntfs_fsck_plan.md.

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)] [string] $Image,
    [string] $Log,
    [switch] $ReadWrite
)

$ErrorActionPreference = 'Stop'

function Write-Result([int] $code, [string] $line, [string] $body) {
    if ($Log) { Set-Content -Path $Log -Value ($body + "`n" + $line) -Encoding utf8 }
    Write-Output $line
    exit $code
}

function Test-Admin {
    $id = [Security.Principal.WindowsIdentity]::GetCurrent()
    return ([Security.Principal.WindowsPrincipal] $id).IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator)
}

# A 512-byte fixed-VHD footer ("conectix", disk type 2) for a raw disk of $size bytes.
function New-VhdFooter([long] $size) {
    $f = New-Object byte[] 512
    $put = {
        param([int] $off, [byte[]] $bytes)
        [Array]::Copy($bytes, 0, $f, $off, $bytes.Length)
    }
    $be32 = { param([uint32] $v) $b = [BitConverter]::GetBytes($v); [Array]::Reverse($b); , $b }
    $be64 = { param([uint64] $v) $b = [BitConverter]::GetBytes($v); [Array]::Reverse($b); , $b }
    & $put 0 ([Text.Encoding]::ASCII.GetBytes('conectix'))
    & $put 8 (& $be32 2)                       # features: reserved bit
    & $put 12 (& $be32 0x00010000)             # format version 1.0
    & $put 16 (& $be64 ([uint64]::MaxValue))   # data offset: none (fixed)
    & $put 28 ([Text.Encoding]::ASCII.GetBytes('rbck'))
    & $put 32 (& $be32 0x00010000)
    & $put 36 ([Text.Encoding]::ASCII.GetBytes('Wi2k'))
    & $put 40 (& $be64 ([uint64] $size))
    & $put 48 (& $be64 ([uint64] $size))
    # CHS per the VHD spec's algorithm; Windows only needs it to be consistent.
    $total = [Math]::Min([long]($size / 512), [long](65535 * 16 * 255))
    if ($total -ge 65535 * 16 * 63) {
        $spt = 255; $heads = 16; $cth = [long][Math]::Floor($total / $spt)
    } else {
        $spt = 17; $cth = [long][Math]::Floor($total / $spt)
        $heads = [Math]::Max(4, [long][Math]::Floor(($cth + 1023) / 1024))
        if ($cth -ge $heads * 1024 -or $heads -gt 16) { $spt = 31; $heads = 16; $cth = [long][Math]::Floor($total / $spt) }
        if ($cth -ge $heads * 1024) { $spt = 63; $heads = 16; $cth = [long][Math]::Floor($total / $spt) }
    }
    $cyl = [uint16][Math]::Min(65535, [Math]::Floor($cth / $heads))
    $f[56] = [byte]($cyl -shr 8); $f[57] = [byte]($cyl -band 0xFF)
    $f[58] = [byte]$heads; $f[59] = [byte]$spt
    & $put 60 (& $be32 2)                      # disk type: fixed
    $g = [Guid]::NewGuid().ToByteArray()
    & $put 68 $g
    # Ones' complement of the byte sum; 512 bytes cannot overflow 32 bits.
    $sum = [uint32]0
    foreach ($b in $f) { $sum += $b }
    & $put 64 (& $be32 ([uint32]([uint32]::MaxValue - $sum)))
    return , $f
}

# Copy $src into $vhd, an MBR in front when $src is a bare NTFS volume, then the footer.
function New-WrappedVhd([string] $src, [string] $vhd) {
    $in = [IO.File]::OpenRead($src)
    $out = [IO.File]::Create($vhd)
    try {
        $boot = New-Object byte[] 512
        [void]$in.Read($boot, 0, 512)
        $bare = [Text.Encoding]::ASCII.GetString($boot, 3, 8) -eq 'NTFS    '
        $in.Position = 0
        $written = [long]0
        if ($bare) {
            $head = New-Object byte[] (1MB)
            $sectors = [uint32][Math]::Floor($in.Length / 512)
            [Array]::Copy([BitConverter]::GetBytes([uint32](Get-Random)), 0, $head, 440, 4)
            $entry = [byte[]](0x00, 0xFE, 0xFF, 0xFF, 0x07, 0xFE, 0xFF, 0xFF)
            [Array]::Copy($entry, 0, $head, 446, 8)
            [Array]::Copy([BitConverter]::GetBytes([uint32]2048), 0, $head, 454, 4)
            [Array]::Copy([BitConverter]::GetBytes($sectors), 0, $head, 458, 4)
            $head[510] = 0x55; $head[511] = 0xAA
            $out.Write($head, 0, $head.Length)
            $written += $head.Length
        }
        $in.CopyTo($out, 1MB)
        $written += $in.Length
        $pad = (512 - ($written % 512)) % 512
        if ($pad) { $out.Write((New-Object byte[] $pad), 0, $pad); $written += $pad }
        $footer = New-VhdFooter $written
        $out.Write($footer, 0, 512)
        return $bare
    } finally {
        $in.Dispose(); $out.Dispose()
    }
}

# The NTFS volume path on an attached VHD, waiting for Windows to mount it.
function Get-VolumePath([string] $vhd) {
    for ($i = 0; $i -lt 40; $i++) {
        $disk = Get-DiskImage -ImagePath $vhd | Get-Disk -ErrorAction SilentlyContinue
        if ($disk) {
            $parts = @(Get-Partition -DiskNumber $disk.Number -ErrorAction SilentlyContinue)
            foreach ($p in $parts) {
                $v = $p | Get-Volume -ErrorAction SilentlyContinue
                if ($v -and $v.Path) { return $v.Path.TrimEnd('\') }
            }
        }
        Start-Sleep -Milliseconds 250
    }
    return $null
}

function Invoke-Chkdsk([string] $vhd, [bool] $readOnly) {
    $access = if ($readOnly) { 'ReadOnly' } else { 'ReadWrite' }
    Mount-DiskImage -ImagePath $vhd -Access $access -NoDriveLetter | Out-Null
    try {
        $vol = Get-VolumePath $vhd
        if (-not $vol) { return @{ Code = -1; Text = 'no volume appeared on the attached VHD' } }
        $text = (& chkdsk.exe $vol 2>&1 | Out-String)
        return @{ Code = $LASTEXITCODE; Text = $text }
    } finally {
        Dismount-DiskImage -ImagePath $vhd | Out-Null
    }
}

if (-not (Test-Path -LiteralPath $Image)) { Write-Result 2 "RESULT: error no such image: $Image" '' }
if (-not (Test-Admin)) { Write-Result 2 'RESULT: error not elevated (attaching a VHD needs an administrator prompt)' '' }

$work = Join-Path ([IO.Path]::GetTempPath()) ("rb-chkdsk-{0}-{1}" -f $PID, (Get-Random))
New-Item -ItemType Directory -Path $work | Out-Null
$vhd = Join-Path $work 'disk.vhd'
try {
    $bare = New-WrappedVhd (Resolve-Path -LiteralPath $Image).Path $vhd
    $note = if ($bare) { 'bare volume, MBR added' } else { 'whole disk' }
    $r = Invoke-Chkdsk $vhd (-not $ReadWrite)
    $mode = if ($ReadWrite) { 'read-write' } else { 'read-only' }
    if (-not $ReadWrite -and $r.Text -match 'write protected') {
        # Some builds refuse chkdsk on a read-only volume; the VHD is a throwaway copy.
        $r = Invoke-Chkdsk $vhd $false
        $mode = 'read-write (read-only refused)'
    }
    $body = "image: $Image ($note), attached $mode`n" + $r.Text
    if ($r.Code -lt 0) { Write-Result 2 "RESULT: error $($r.Text)" $body }
    Write-Output $body
    $scanned = $r.Text -match 'Windows has (scanned|checked) the file system'
    if ($r.Code -eq 0 -and $r.Text -match 'found no problems') { Write-Result 0 'RESULT: clean' $body }
    if ($scanned -or $r.Text -match '(?i)found (problems|errors)|errors found|corrupt|creating default security descriptor|is missing|is incorrect|cannot continue in read-only mode') { Write-Result 1 'RESULT: problems' $body }
    Write-Result 2 "RESULT: error chkdsk exit $($r.Code) with unrecognised output" $body
} catch {
    Write-Result 2 "RESULT: error $($_.Exception.Message)" ''
} finally {
    Remove-Item -LiteralPath $work -Recurse -Force -ErrorAction SilentlyContinue
}
