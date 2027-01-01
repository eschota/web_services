param([switch]$CodeOnly)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$release = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
& node node_modules/vite/bin/vite.js build
if ($LASTEXITCODE -ne 0) { throw "Build failed" }
$archive = ".work/release-$release.tar"
$paths = @('dist', 'package.json', 'package-lock.json','server','server.mjs','deploy')
if ($CodeOnly) { $paths = @('dist/index.html','dist/assets','dist/transfer.html','dist/motion','package.json','package-lock.json','server','server.mjs','deploy') }
& tar.exe -cf $archive @paths
if ($LASTEXITCODE -ne 0) { throw "Packaging failed" }
& ssh autorig-vps 'sudo install -d -m 755 /srv/autorig/scene /srv/autorig/scene/releases && sudo install -d -o debian -g debian -m 750 /srv/autorig/scene/stage'
if ($LASTEXITCODE -ne 0) { throw "Staging failed" }
& scp -q $archive "autorig-vps:/srv/autorig/scene/stage/$release.tar"
if ($LASTEXITCODE -ne 0) { throw "Transfer failed" }
& ssh autorig-vps "cd /srv/autorig/scene/stage && tar xf $release.tar deploy/promote.sh && sudo bash deploy/promote.sh $release"
if ($LASTEXITCODE -ne 0) { throw "Promotion failed" }
& curl.exe -fsSL https://www.autorig.online/scene/api/version


