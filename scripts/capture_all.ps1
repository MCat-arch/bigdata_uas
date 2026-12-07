param([string[]]$Shots)

$root = Split-Path -Parent $PSScriptRoot
$map = @{
  'S03' = @('screenshots\01_environment\S03_pip_check.png', 16)
  'S04' = @('screenshots\03_spark\S04_spark_session.png', 25)
  'S05' = @('screenshots\03_spark\S05_sparkxgb_minifit.png', 55)
  'S06' = @('screenshots\02_input_validation\S06_input_schema.png', 30)
  'S07' = @('screenshots\02_input_validation\S07_missing_duplicates_split.png', 35)
  'S08' = @('screenshots\03_spark\S08_preprocessing_features.png', 40)
  'S09' = @('screenshots\04_training\S09_candidates_validation.png', 8)
  'S10' = @('screenshots\04_training\S10_final_training.png', 8)
  'S11' = @('screenshots\05_evaluation\S11_test_metrics.png', 12)
  'S12' = @('screenshots\05_evaluation\S12_model_predictions_saved.png', 45)
  'S13' = @('screenshots\06_experiments\S13_zip_comparison.png', 10)
  'S14' = @('screenshots\06_experiments\S14_runtime.png', 8)
  'S15' = @('screenshots\06_experiments\S15_final_outputs.png', 8)
  'S16' = @('screenshots\07_two_stage\S16_two_stage_validation.png', 12)
  'S17' = @('screenshots\07_two_stage\S17_two_stage_test.png', 10)
  'S18' = @('screenshots\07_two_stage\S18_model_comparison.png', 10)
}

foreach ($id in (($Shots -join ',') -split ',')) {
  $id = $id.Trim()
  if (-not $id) { continue }
  $entry = $map[$id]
  $out = Join-Path $root $entry[0]
  & (Join-Path $PSScriptRoot 'capture_window.ps1') -ShotId $id -OutFile $out `
    -BashScript ("scripts/shots/" + $id + ".sh") -WaitSec $entry[1]
}


