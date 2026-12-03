# >> WRITTEN BY OUR TEAM. The original repo only explains macOS setup.
# >> Spark is a Java program; PySpark is the Python remote control for it.
# >> So on Windows we must tell it: where Java is, which Python to use, where to
# >> put temp files, how much memory, and where winutils is (needed to write).
# Windows environment for local PySpark. Dot-source it in each new terminal:
#   . .\scripts\setup_env.ps1
# Sets variables for this terminal session only. Nothing is changed system-wide.

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython  = Join-Path $ProjectRoot ".venv\Scripts\python.exe"

# Java: PySpark 4 needs Java 17 or 21 (not 22+).
if (-not $env:JAVA_HOME) {
    $jdk = Get-ChildItem "C:\Program Files\Eclipse Adoptium" -Directory -Filter "jdk-*" -ErrorAction SilentlyContinue |
           Sort-Object Name -Descending | Select-Object -First 1
    if ($jdk) { $env:JAVA_HOME = $jdk.FullName }
}
$env:JAVA_HOME = $env:JAVA_HOME.TrimEnd('\')

# Make Spark workers use the venv Python (avoids "Python worker failed to connect back").
$env:PYSPARK_PYTHON        = $VenvPython
$env:PYSPARK_DRIVER_PYTHON = $VenvPython

# Spark temp files: keep them out of the user profile path, which contains a space.
$env:SPARK_LOCAL_DIRS = "C:\sparktmp"
New-Item -ItemType Directory -Force $env:SPARK_LOCAL_DIRS | Out-Null

# Laptop-sized defaults without editing src/: 4 GB driver, 8 shuffle partitions.
$env:PYSPARK_SUBMIT_ARGS = "--driver-memory 4g --conf spark.sql.shuffle.partitions=8 --conf spark.sql.session.timeZone=UTC pyspark-shell"

# Hadoop native helpers (winutils.exe + hadoop.dll), needed to WRITE files on Windows.
if (Test-Path "C:\hadoop\bin\winutils.exe") {
    $env:HADOOP_HOME = "C:\hadoop"
    if ($env:PATH -notlike "*C:\hadoop\bin*") { $env:PATH = "C:\hadoop\bin;$env:PATH" }
} else {
    Write-Warning "C:\hadoop\bin\winutils.exe not found. Spark reads will work, but writing Parquet may fail on Windows."
}

# >> Antivirus HTTPS scanning (e.g. Avast) breaks downloads in `requests` with
# >> CERTIFICATE_VERIFY_FAILED. If scripts\make_ca_bundle.py has been run, use its
# >> bundle (certifi + Windows-trusted roots). Certificate checks stay ON.
$CaBundle = Join-Path $ProjectRoot ".certs\ca-bundle.pem"
if (Test-Path $CaBundle) { $env:REQUESTS_CA_BUNDLE = $CaBundle }

Write-Host "JAVA_HOME      = $env:JAVA_HOME"
Write-Host "PYSPARK_PYTHON = $env:PYSPARK_PYTHON"
Write-Host "HADOOP_HOME    = $env:HADOOP_HOME"
