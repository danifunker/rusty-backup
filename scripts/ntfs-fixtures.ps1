#Requires -Version 7
# Build the Windows-written NTFS fixtures for fsck work (docs/ntfs_fsck_plan.md,
# sets A and B), each with Windows' own chkdsk verdict.
#
# Usage (elevated PowerShell 7):
#   pwsh -File scripts/ntfs-fixtures.ps1 [-OutDir <dir>] [-Only win11-basic,win11-dirty] [-Compress]
# -Only rebuilds the named fixtures and keeps the other rows in verdicts.tsv.
#
# Each fixture is a fixed VHD made by diskpart (MBR, one NTFS partition; diskpart puts it at 64 KiB),
# filled through a folder mount (no drive letter), detached, and saved as a raw
# whole-disk image `<id>.img` (open it as `<id>.img@1`). The "unclean" states are
# instead a raw read of the attached disk while it is mounted and a write is open, so
# `$LogFile` is left as a crash would leave it; `win11-unclean-flushed` flushes the volume first.
# scripts/ntfs-chkdsk.ps1 then records chkdsk's verdict in `<id>.chkdsk.txt` and `verdicts.tsv`.
#
# -Compress writes `<id>.img.zst` with Python's zstandard module, and
# `catalogue-rows.tsv` carries rows in fixture-map.tsv's shape for the corpus.
# Output lands in regression-tests/scratch/ntfs-fixtures by default (gitignored),
# with the run's console output in run.log there.

[CmdletBinding()]
param(
    [string] $OutDir = (Join-Path $PSScriptRoot '..\regression-tests\scratch\ntfs-fixtures'),
    [string[]] $Only,
    [switch] $Compress
)

$ErrorActionPreference = 'Stop'
$Chkdsk = Join-Path $PSScriptRoot 'ntfs-chkdsk.ps1'

$who = [Security.Principal.WindowsIdentity]::GetCurrent()
if (-not ([Security.Principal.WindowsPrincipal] $who).IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Write-Error 'Run this from an elevated PowerShell 7 prompt: diskpart and VHD attach need it.'
    exit 2
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$OutDir = (Resolve-Path $OutDir).Path
$Work = Join-Path $OutDir 'work'
# Everything the run prints, errors included, also lands in run.log for reading afterwards.
Start-Transcript -Path (Join-Path $OutDir 'run.log') -UseMinimalHeader | Out-Null
New-Item -ItemType Directory -Force -Path $Work | Out-Null

# ---- helpers ---------------------------------------------------------------

function Invoke-Diskpart([string[]] $lines) {
    $script = Join-Path $Work 'diskpart.txt'
    Set-Content -Path $script -Value $lines -Encoding ascii
    $out = & diskpart.exe /s $script 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) { throw "diskpart failed:`n$out" }
}

# A step that fails would leave a fixture that does not test what its name says, so stop.
function Invoke-Fsutil([string[]] $argv) {
    $out = & fsutil.exe @argv 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) { throw "fsutil $($argv -join ' ') failed: $out" }
    $out
}

# Volume-wide fsutil verbs refuse a folder mount, so lend the volume a drive letter for $body.
function Invoke-OnVolume([string] $m, [scriptblock] $body) {
    $part = Get-Partition | Where-Object { $_.AccessPaths -contains "$m\" }
    if (-not $part) { throw "no partition is mounted at $m" }
    $part | Add-PartitionAccessPath -AssignDriveLetter
    $part = Get-Partition -DiskNumber $part.DiskNumber -PartitionNumber $part.PartitionNumber
    if (-not $part.DriveLetter) { throw "Windows gave the volume at $m no drive letter" }
    $vol = "$($part.DriveLetter):"
    try { & $body $vol } finally { $part | Remove-PartitionAccessPath -AccessPath "$vol\" }
}

# Deterministic bytes, so a rebuilt fixture differs only where Windows varies.
function Write-Bytes([string] $path, [int] $count, [int] $seed) {
    $buf = New-Object byte[] $count
    (New-Object Random $seed).NextBytes($buf)
    [IO.File]::WriteAllBytes($path, $buf)
}

function Write-Text([string] $path, [int] $repeat) {
    $line = 'The quick brown fox jumps over the lazy dog. 0123456789 rusty-backup ntfs fixture.'
    [IO.File]::WriteAllText($path, (($line + "`r`n") * $repeat))
}

function New-Dir([string] $path) { New-Item -ItemType Directory -Force -Path $path | Out-Null }

function Get-Sha256([string] $path) { (Get-FileHash -Algorithm SHA256 -LiteralPath $path).Hash.ToLower() }

# ---- populators ------------------------------------------------------------

function Add-Basic([string] $m) {
    New-Dir "$m\Docs\Sub"; New-Dir "$m\Empty Folder"
    Write-Text "$m\readme.txt" 3
    Write-Bytes "$m\data.bin" 307200 1
    Write-Text "$m\Docs\notes.txt" 200
    Write-Bytes "$m\Docs\Sub\deep.bin" 65536 2
    [IO.File]::Create("$m\empty.txt").Dispose()
}

function Add-AttrList([string] $m) {
    Add-Basic $m
    New-Dir "$m\links"
    Write-Bytes "$m\links\target.bin" 10240 3
    # 300 $FILE_NAME attributes cannot fit one 1 KiB record.
    for ($i = 0; $i -lt 300; $i++) {
        New-Item -ItemType HardLink -Path ("$m\links\hard-link-number-{0:D3}-to-target.bin" -f $i) -Target "$m\links\target.bin" | Out-Null
    }
    # Interleaved flushed appends leave two files with ~1500 runs each.
    New-Dir "$m\frag"
    $a = [IO.FileStream]::new("$m\frag\frag-a.bin", 'Create', 'Write', 'Read', 4096, [IO.FileOptions]::WriteThrough)
    $b = [IO.FileStream]::new("$m\frag\frag-b.bin", 'Create', 'Write', 'Read', 4096, [IO.FileOptions]::WriteThrough)
    try {
        $chunk = New-Object byte[] 8192
        $rng = New-Object Random 4
        for ($i = 0; $i -lt 1500; $i++) {
            $rng.NextBytes($chunk); $a.Write($chunk, 0, $chunk.Length); $a.Flush($true)
            $rng.NextBytes($chunk); $b.Write($chunk, 0, $chunk.Length); $b.Flush($true)
        }
    } finally { $a.Dispose(); $b.Dispose() }
}

function Add-MftFrag([string] $m) {
    # Fill the volume with 64 KiB files, free every other one, then grow $MFT into the holes.
    New-Dir "$m\fill"; New-Dir "$m\many"
    $chunk = New-Object byte[] 65536
    (New-Object Random 5).NextBytes($chunk)
    $n = 0
    while ($true) {
        try { [IO.File]::WriteAllBytes(("$m\fill\f{0:D5}.bin" -f $n), $chunk); $n++ } catch { break }
    }
    for ($i = 0; $i -lt $n; $i += 2) { Remove-Item -LiteralPath ("$m\fill\f{0:D5}.bin" -f $i) }
    for ($i = 0; $i -lt 40000; $i++) {
        try { [IO.File]::Create(("$m\many\e{0:D5}" -f $i)).Dispose() } catch { break }
    }
    Write-Host "  mftfrag: $n fill files, $([Math]::Ceiling($n / 2)) holes"
}

function Add-Features([string] $m) {
    Invoke-OnVolume $m {
        param($vol)
        Invoke-Fsutil @('8dot3name', 'set', $vol, '0') | Out-Null
        Invoke-Fsutil @('quota', 'track', $vol) | Out-Null
        Invoke-Fsutil @('usn', 'createjournal', 'm=4194304', 'a=1048576', $vol) | Out-Null
    }
    Add-Basic $m

    New-Dir "$m\compressed"
    for ($i = 0; $i -lt 5; $i++) { Write-Text "$m\compressed\text-$i.txt" 3000 }
    Write-Bytes "$m\compressed\random.bin" 131072 6
    & compact.exe /c /s:"$m\compressed" /i /q | Out-Null

    $sp = "$m\sparse.bin"
    [IO.File]::Create($sp).Dispose()
    Invoke-Fsutil @('sparse', 'setflag', $sp) | Out-Null
    $fs = [IO.FileStream]::new($sp, 'Open', 'Write')
    try {
        $blk = New-Object byte[] 4096
        (New-Object Random 7).NextBytes($blk)
        $fs.SetLength(64MB)
        foreach ($off in 0, 32MB, (64MB - 4096)) { $fs.Position = $off; $fs.Write($blk, 0, 4096) }
    } finally { $fs.Dispose() }

    New-Dir "$m\dir1"
    Write-Text "$m\dir1\a.txt" 2
    Set-Content -LiteralPath "$m\dir1\a.txt" -Stream 'small' -Value 'alternate stream'
    $big = New-Object byte[] 102400
    (New-Object Random 8).NextBytes($big)
    Set-Content -LiteralPath "$m\dir1\a.txt" -Stream 'big' -Value $big -AsByteStream
    New-Item -ItemType Junction -Path "$m\junction" -Target "$m\dir1" | Out-Null
    New-Item -ItemType SymbolicLink -Path "$m\symlink.txt" -Target "$m\dir1\a.txt" | Out-Null
    foreach ($i in 1..3) { New-Item -ItemType HardLink -Path "$m\dir1\link$i.txt" -Target "$m\dir1\a.txt" | Out-Null }
    Invoke-Fsutil @('objectid', 'create', "$m\dir1\a.txt") | Out-Null

    # Non-ASCII names built from code points so this file stays ASCII.
    $u1 = 'Unicode-' + [string]::new([char[]](0x00DC, 0x00F1, 0x00EF, 0x00E7, 0x00F8, 0x0064, 0x00E9)) + '.txt'
    $u2 = [string]::new([char[]](0x540D, 0x524D, 0x30D5, 0x30A1, 0x30A4, 0x30EB)) + '.txt'
    Write-Text "$m\dir1\$u1" 1
    Write-Text "$m\dir1\$u2" 1
    Write-Text ("$m\dir1\" + ('long-name-' * 20) + 'end.txt') 1
    Write-Text "$m\dir1\Mixed Case And Spaces.Long Extension" 1
    Write-Bytes "$m\dir1\non-resident-1mb.bin" 1048576 9

    $deep = "$m\deep"
    foreach ($i in 1..12) { $deep = "$deep\level$i" }
    New-Dir $deep
    Write-Text "$deep\bottom.txt" 1
}

function Add-BigDir([string] $m) {
    Add-Basic $m
    New-Dir "$m\bigdir"
    for ($i = 0; $i -lt 8000; $i++) {
        [IO.File]::Create(("$m\bigdir\entry-{0:D5}-with-some-padding-in-the-name.txt" -f $i)).Dispose()
    }
}

function Set-Dirty([string] $m) {
    Invoke-OnVolume $m {
        param($vol)
        Invoke-Fsutil @('dirty', 'set', $vol) | Out-Null
        if ((Invoke-Fsutil @('dirty', 'query', $vol)) -notmatch 'is Dirty') { throw "$vol did not stay dirty" }
    }
}

# ---- the set ---------------------------------------------------------------

$Fixtures = @(
    @{ Id = 'win11-basic';         Mb = 64;  Unit = '4096'; Fill = { param($m) Add-Basic $m };     Expect = 'clean';  Notes = 'Windows 11 format + a small tree, 4 KiB clusters.' }
    @{ Id = 'win11-c512';          Mb = 64;  Unit = '512';  Fill = { param($m) Add-Basic $m };     Expect = 'clean';  Notes = 'As basic with 512 B clusters.' }
    @{ Id = 'win11-c64k';          Mb = 256; Unit = '64K';  Fill = { param($m) Add-Basic $m };     Expect = 'clean';  Notes = 'As basic with 64 KiB clusters.' }
    @{ Id = 'win11-attrlist';      Mb = 128; Unit = '4096'; Fill = { param($m) Add-AttrList $m };  Expect = 'clean';  Notes = 'A file with 300 hard links and two ~1500-run files: $ATTRIBUTE_LIST.' }
    @{ Id = 'win11-mftfrag';       Mb = 160; Unit = '4096'; Fill = { param($m) Add-MftFrag $m };   Expect = 'clean';  Notes = '$MFT grown into 64 KiB holes (best effort at an $MFT attribute list).' }
    @{ Id = 'win11-features';      Mb = 128; Unit = '4096'; Fill = { param($m) Add-Features $m };  Expect = 'clean';  Notes = 'Compressed, sparse, ADS, junction, symlink, hard links, object id, $UsnJrnl, quota, 8.3 and Unicode names.' }
    @{ Id = 'win11-bigdir';        Mb = 128; Unit = '4096'; Fill = { param($m) Add-BigDir $m };    Expect = 'clean';  Notes = '8000 entries in one directory: a multi-level $I30 B-tree.' }
    @{ Id = 'win11-dirty';         Mb = 64;  Unit = '4096'; Fill = { param($m) Add-Basic $m; Set-Dirty $m }; Expect = 'record'; Notes = 'VolumeDirty set, then a clean detach: $LogFile clean.' }
    @{ Id = 'win11-unclean';       Mb = 64;  Unit = '4096'; Fill = { param($m) Add-Basic $m };     Expect = 'record'; Snapshot = $true; Notes = 'Raw disk read mid-write: $LogFile not clean.' }
    @{ Id = 'win11-dirty-unclean'; Mb = 64;  Unit = '4096'; Fill = { param($m) Add-Basic $m; Set-Dirty $m }; Expect = 'record'; Snapshot = $true; Notes = 'VolumeDirty set and $LogFile not clean.' }
    @{ Id = 'win11-unclean-flushed'; Mb = 64; Unit = '4096'; Fill = { param($m) Add-Basic $m };   Expect = 'record'; Snapshot = $true; Flush = $true; Notes = 'Volume cache flushed, then a flushed write and a raw read while mounted: final metadata, $LogFile not clean.' }
)

# Read the attached disk raw while it is still mounted and a write is open, as a crash would leave it.
# With $flush the volume cache goes to disk first, so only the log separates the image from a clean one.
function Save-Snapshot([string] $vhd, [string] $mnt, [string] $img, [bool] $flush) {
    New-Dir "$mnt\churn"
    $buf = New-Object byte[] 20000
    for ($i = 0; $i -lt 40; $i++) {
        [IO.File]::WriteAllBytes("$mnt\churn\w$i.bin", $buf)
        if ($i -ge 5) { Remove-Item -LiteralPath "$mnt\churn\w$($i - 5).bin" }
    }
    if ($flush) { Invoke-OnVolume $mnt { param($vol) Write-VolumeCache -DriveLetter $vol.TrimEnd(':') } }
    $open = [IO.File]::Open("$mnt\churn\open.bin", 'Create', 'Write', 'ReadWrite')
    try {
        $open.Write($buf, 0, $buf.Length)
        if ($flush) { $open.Flush($true) }
        $disk = Get-DiskImage -ImagePath $vhd | Get-Disk
        $in = [IO.FileStream]::new("\\.\PhysicalDrive$($disk.Number)", 'Open', 'Read', 'ReadWrite', 1MB)
        $out = [IO.File]::Create($img)
        try {
            $chunk = New-Object byte[] (1MB)
            for ($left = [long]$disk.Size; $left -gt 0; $left -= $got) {
                $got = $in.Read($chunk, 0, [int][Math]::Min($chunk.Length, $left))
                if ($got -le 0) { throw "short read on PhysicalDrive$($disk.Number)" }
                $out.Write($chunk, 0, $got)
            }
        } finally { $in.Dispose(); $out.Dispose() }
    } finally { $open.Dispose() }
}

# A stopped run can leave its VHD attached and files in the mount folder; diskpart then refuses the mount.
function Clear-Leftovers([string] $vhd, [string] $mnt) {
    Get-Partition | Where-Object { $_.AccessPaths -contains "$mnt\" } |
        ForEach-Object { $_ | Remove-PartitionAccessPath -AccessPath "$mnt\" }
    if (Test-Path $vhd) {
        if ((Get-DiskImage -ImagePath $vhd).Attached) { Dismount-DiskImage -ImagePath $vhd | Out-Null }
        Remove-Item -LiteralPath $vhd -Force
    }
    if (Test-Path $mnt) { Remove-Item -LiteralPath $mnt -Recurse -Force }
}

function New-Fixture($fx) {
    $fid = "fs.ntfs.$($fx.Id).hd"
    $vhd = Join-Path $Work "$($fx.Id).vhd"
    $mnt = Join-Path $Work "mnt-$($fx.Id)"
    $img = Join-Path $OutDir "$fid.img"
    Write-Host "== $fid"
    Clear-Leftovers $vhd $mnt
    if (Test-Path $img) { Remove-Item -LiteralPath $img -Force }
    New-Dir $mnt

    try {
        Invoke-Diskpart @(
            "create vdisk file=`"$vhd`" maximum=$($fx.Mb) type=fixed",
            "select vdisk file=`"$vhd`"",
            'attach vdisk',
            'convert mbr',
            'create partition primary',
            "format fs=ntfs quick unit=$($fx.Unit) label=RBNTFS",
            "assign mount=`"$mnt`""
        )
        & $fx.Fill $mnt
        if ($fx.Snapshot) { Save-Snapshot $vhd $mnt $img ([bool]$fx.Flush) }
    } finally {
        if ((Test-Path $vhd) -and (Get-DiskImage -ImagePath $vhd).Attached) { Dismount-DiskImage -ImagePath $vhd | Out-Null }
    }
    if (-not $fx.Snapshot) {
        Move-Item -LiteralPath $vhd -Destination $img
        $fs = [IO.File]::Open($img, 'Open', 'ReadWrite')
        try { $fs.SetLength($fs.Length - 512) } finally { $fs.Dispose() }
    }
    Remove-Item -LiteralPath $vhd, $mnt -Force -Recurse -ErrorAction SilentlyContinue

    $log = Join-Path $OutDir "$fid.chkdsk.txt"
    $res = (& pwsh -NoProfile -File $Chkdsk -Image $img -Log $log | Select-Object -Last 1)
    $code = $LASTEXITCODE
    Write-Host "  chkdsk: $res"
    if ($fx.Expect -eq 'clean' -and $code -ne 0) { Write-Warning "$fid was expected to check clean" }

    $row = [ordered]@{ id = $fid; relpath = "$fid.img"; bytes = (Get-Item $img).Length; sha256 = (Get-Sha256 $img); inner = '' }
    if ($Compress) {
        $zst = "$img.zst"
        $py = 'import sys,zstandard;c=zstandard.ZstdCompressor(level=19);i=open(sys.argv[1],"rb");o=open(sys.argv[2],"wb");c.copy_stream(i,o);o.close()'
        & python -I -c $py $img $zst
        if ($LASTEXITCODE -ne 0) { throw 'zstd compression failed (pip install zstandard)' }
        $row.inner = $row.sha256
        $row.relpath = "$fid.img.zst"; $row.bytes = (Get-Item $zst).Length; $row.sha256 = (Get-Sha256 $zst)
    }
    $notes = "$($fx.Notes) chkdsk: $($res -replace '^RESULT: ', ''). Whole disk, NTFS at @1."
    $cat = @($row.id, $row.relpath, $row.bytes, $row.sha256, $row.inner, 'generated-win11', 'no', 'synthetic', $notes) -join "`t"
    return @{ Verdict = (@($fid, $fx.Expect, ($res -replace '^RESULT: ', ''), $code) -join "`t"); Row = $cat }
}

# `pwsh -File` hands `-Only a,b` over as one string.
$Only = @($Only | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
$unknown = $Only | Where-Object { $_ -notin $Fixtures.Id }
if ($unknown) { Write-Error "no fixture named $($unknown -join ', ')"; exit 2 }
$selected = if ($Only) { $Fixtures | Where-Object { $Only -contains $_.Id } } else { $Fixtures }

# Rows from earlier runs are kept, so -Only rebuilds a few fixtures without losing the rest.
$VerdictFile = Join-Path $OutDir 'verdicts.tsv'
$RowFile = Join-Path $OutDir 'catalogue-rows.tsv'
function Read-Rows([string] $path, [int] $skip) {
    $map = [ordered]@{}
    if (Test-Path $path) {
        Get-Content $path | Select-Object -Skip $skip | Where-Object { $_ } | ForEach-Object { $map[($_ -split "`t")[0]] = $_ }
    }
    $map
}
$verdicts = Read-Rows $VerdictFile 1
$rows = Read-Rows $RowFile 0
try {
    foreach ($fx in $selected) {
        $r = New-Fixture $fx
        $id = "fs.ntfs.$($fx.Id).hd"
        $verdicts[$id] = $r.Verdict
        $rows[$id] = $r.Row
        Set-Content -Path $VerdictFile -Value (@("id`texpect`tchkdsk`texit") + @($verdicts.Values)) -Encoding utf8
        Set-Content -Path $RowFile -Value @($rows.Values) -Encoding utf8
    }
    Remove-Item -LiteralPath $Work -Recurse -Force -ErrorAction SilentlyContinue
    Write-Host "Done: $OutDir"
    Get-Content $VerdictFile | ForEach-Object { Write-Host "  $_" }
} catch {
    Write-Host "FAILED: $($_.Exception.Message)`n$($_.ScriptStackTrace)"
    throw
} finally {
    Stop-Transcript | Out-Null
}
