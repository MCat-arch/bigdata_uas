param(
  [Parameter(Mandatory=$true)][string]$ShotId,
  [Parameter(Mandatory=$true)][string]$OutFile,
  [Parameter(Mandatory=$true)][string]$BashScript,
  [int]$WaitSec = 6
)

Add-Type -AssemblyName System.Windows.Forms, System.Drawing
Add-Type @"
using System;
using System.Runtime.InteropServices;
public class W {
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr hWnd);
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr hWnd, int nCmdShow);
  [StructLayout(LayoutKind.Sequential)] public struct RECT { public int Left, Top, Right, Bottom; }
  [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr hWnd, out RECT r);
  [DllImport("user32.dll")] public static extern bool PrintWindow(IntPtr hWnd, IntPtr hdc, uint flags);
  [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr hWnd);
}
"@

$runner = Join-Path $env:TEMP ("shot_" + $ShotId + ".ps1")
$content = @"
`$Host.UI.RawUI.WindowTitle='$ShotId'
mode con cols=120 lines=38 | Out-Null
wsl.exe -d Ubuntu-24.04 -u root -- bash -lc "cd /mnt/d/nyc-property-xgboost && bash $BashScript 2>&1"
Write-Host ''
Write-Host '[$ShotId selesai]' -ForegroundColor Green
Start-Sleep -Seconds 600
"@
[System.IO.File]::WriteAllText($runner, $content, (New-Object System.Text.UTF8Encoding $true))

$proc = Start-Process powershell.exe -ArgumentList @('-NoLogo','-NoExit','-File', $runner) -PassThru -WindowStyle Maximized

for ($i = 0; $i -lt 40; $i++) {
  Start-Sleep -Milliseconds 500
  $proc.Refresh()
  if ($proc.MainWindowHandle -ne [IntPtr]::Zero) { break }
}

$h = $proc.MainWindowHandle
[W]::ShowWindow($h, 3) | Out-Null
[W]::SetForegroundWindow($h) | Out-Null
Start-Sleep -Seconds $WaitSec

$r = New-Object W+RECT
[W]::GetWindowRect($h, [ref]$r) | Out-Null
$w = $r.Right - $r.Left
$ht = $r.Bottom - $r.Top
$bmp = New-Object System.Drawing.Bitmap $w, $ht
$g = [System.Drawing.Graphics]::FromImage($bmp)
$hdc = $g.GetHdc()
$ok = [W]::PrintWindow($h, $hdc, 2)
$g.ReleaseHdc($hdc)
$g.Dispose()
$dir = Split-Path -Parent $OutFile
if (-not (Test-Path $dir)) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
$bmp.Save($OutFile, [System.Drawing.Imaging.ImageFormat]::Png)
$bmp.Dispose()

Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
"captured $ShotId -> $OutFile ($w x $ht) printwindow=$ok"
