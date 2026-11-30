param(
    [string] $Sorties = (Join-Path $PSScriptRoot '..\sorties'),
    [string] $Master = 'local[4]'
)

$ErrorActionPreference = 'Stop'
if (-not $env:JAVA_HOME) { throw 'Définissez JAVA_HOME sur le dossier du JDK 17.' }
$javac = Join-Path $env:JAVA_HOME 'bin\javac.exe'
if (-not (Test-Path -LiteralPath $javac)) { throw 'javac.exe est requis dans le JDK 17.' }
$python = (Get-Command python -ErrorAction Stop).Source
$jars = & $python -B -c "from pathlib import Path; import pyspark; print(Path(pyspark.__file__).parent / 'jars' / '*')"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$projet = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
New-Item -ItemType Directory -Force $Sorties | Out-Null
$sortiesAbsolues = (Resolve-Path $Sorties).Path
$travail = Join-Path $sortiesAbsolues ('.spark-' + [guid]::NewGuid().ToString('N'))
$classes = Join-Path $travail 'classes'
$temporaire = Join-Path $travail 'tmp'
New-Item -ItemType Directory -Force $classes,$temporaire | Out-Null
& $javac -encoding UTF-8 -cp $jars -d $classes (Join-Path $PSScriptRoot 'WorkspaceFileSystem.java')
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$env:PYSPARK_PYTHON = $python
$env:PYTHONIOENCODING = 'utf-8'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:SPARK_LOCAL_DIRS = $temporaire
$env:TEMP = $temporaire
$env:TMP = $temporaire
$env:PYSPARK_SUBMIT_ARGS = "--driver-memory 3g --driver-class-path `"$classes`" --conf spark.hadoop.fs.file.impl=sii.local.WorkspaceFileSystem pyspark-shell"
& $python -B (Join-Path $projet 'recette.py') --sorties $sortiesAbsolues --master $Master
exit $LASTEXITCODE
