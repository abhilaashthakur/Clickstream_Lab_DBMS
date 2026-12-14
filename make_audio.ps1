# Creates the narration audio (audio\slide-01.wav ... audio\step-08.wav) from narration.txt
# using the speech engine built into Windows. Works offline; nothing is installed.
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Speech

$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$out  = Join-Path $here 'audio'
New-Item -ItemType Directory -Force -Path $out | Out-Null

$text   = Get-Content -Path (Join-Path $here 'narration.txt') -Encoding UTF8 -Raw
$blocks = [regex]::Matches($text, '(?ms)^=== ([\w-]+)[ \t]*\r?\n(.*?)(?=^=== |\z)')

$synth  = New-Object System.Speech.Synthesis.SpeechSynthesizer
$voices = @($synth.GetInstalledVoices() | Where-Object { $_.Enabled -and $_.VoiceInfo.Culture.Name -like 'en*' })
if ($voices.Count -gt 0) {
    $pick = @($voices | Where-Object { $_.VoiceInfo.Name -match 'Zira' })
    if ($pick.Count -eq 0) { $pick = $voices }
    $synth.SelectVoice($pick[0].VoiceInfo.Name)
}
$voiceName = $synth.Voice.Name
$synth.Rate   = 0
$synth.Volume = 100
$format = New-Object System.Speech.AudioFormat.SpeechAudioFormatInfo(22050,
          [System.Speech.AudioFormat.AudioBitsPerSample]::Sixteen,
          [System.Speech.AudioFormat.AudioChannel]::Mono)

Write-Host "Voice: $voiceName"
$count = 0
foreach ($b in $blocks) {
    $name  = $b.Groups[1].Value
    $lines = $b.Groups[2].Value -split "`r?`n" | Where-Object { $_ -notmatch '^\s*#' }
    $body  = (($lines -join ' ') -replace '\s+', ' ').Trim()
    if (-not $body) { continue }
    $file = Join-Path $out "$name.wav"
    $synth.SetOutputToWaveFile($file, $format)
    $synth.Speak($body)
    $synth.SetOutputToNull()
    $count++
    Write-Host "  saved audio\$name.wav"
}
$synth.Dispose()
Write-Host "Done: $count audio files created with the voice '$voiceName'."
