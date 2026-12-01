# release.ps1
# 用法：在项目根目录执行 .\release.ps1

$ErrorActionPreference = "Stop"

$configFile = "Cargo.toml"

# 1. 从 Cargo.toml 读取 name / version
$lines = Get-Content $configFile
$name = ($lines | Where-Object { $_ -match '^\s*name\s*=' } | Select-Object -First 1) -replace '.*=\s*', '' -replace '"', ''
$version = ($lines | Where-Object { $_ -match '^\s*version\s*=' } | Select-Object -First 1) -replace '.*=\s*', '' -replace '"', ''

if (-not $name) { $name = "aella" }

# 2. 生成 Windows 平台标识，例如 windows10-x86_64
$osInfo = $null
try {
    $os = Get-CimInstance Win32_OperatingSystem
    $caption = $os.Caption.ToLower()
    $arch = $os.OSArchitecture

    if ($caption -match "windows 11") {
        $osName = "windows11"
    } elseif ($caption -match "windows 10") {
        $osName = "windows10"
    } elseif ($caption -match "windows server") {
        $osName = "windowsserver"
    } else {
        $osName = "windows"
    }

    if ($arch -match "64") {
        $arch = "x86_64"
    } else {
        $arch = "x86"
    }

    $osInfo = "${osName}-${arch}"
} catch {
    $osInfo = "windows-unknown"
}

$releaseDir = "${name}-ora-${version}-${osInfo}"

Write-Host $releaseDir

# 3. 创建目录
New-Item -ItemType Directory -Force "$releaseDir\bin" | Out-Null
New-Item -ItemType Directory -Force "$releaseDir\var" | Out-Null
New-Item -ItemType Directory -Force "$releaseDir\conf" | Out-Null
New-Item -ItemType Directory -Force "$releaseDir\logs" | Out-Null
New-Item -ItemType Directory -Force "$releaseDir\data" | Out-Null
New-Item -ItemType Directory -Force "$releaseDir\dbs" | Out-Null

# 4. 构建
cargo build --release

# 5. 复制产物
Copy-Item "target\release\aella.exe" "$releaseDir\bin\"
Copy-Item "scripts\win\uninstall.bat" "$releaseDir\bin\"
Copy-Item "scripts\win\install.bat" "$releaseDir\bin\"
Copy-Item "scripts\win\startup.bat" "$releaseDir\bin\"
Copy-Item "scripts\win\check.bat" "$releaseDir\bin\"
Copy-Item "aella4ora.toml" "$releaseDir\conf\aella.toml"
Copy-Item "release_log4rs4ora.toml" "$releaseDir\conf\log4rs.toml"
Copy-Item "oracle_common\README.md" "$releaseDir\"
Copy-Item "LICENSE" "$releaseDir\"

# 6. 打包 tar.gz
tar -czf "${releaseDir}.tar.gz" $releaseDir

Write-Host "release completed. release_dir=$releaseDir, release_file=${releaseDir}.tar.gz"