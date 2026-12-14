param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$AppArgs
)
$root = Split-Path -Parent $PSScriptRoot
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$cp = "$(Join-Path $root 'out');$(Join-Path $root 'lib\*')"
& java "-Dfile.encoding=UTF-8" -cp $cp com.ktpm.pubsub.consumer.ThoiKhoaBieuApp @AppArgs
