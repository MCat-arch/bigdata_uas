"""Bangun notebook viewer per tahap (menampilkan output aktual dari results/).

Notebook ini hanya membaca artefak hasil eksekusi src/ (tidak menjalankan Spark),
sehingga ringan dibuka di editor mana pun. Pipeline kanonik tetap src/*.py.

Dijalankan: python scripts/make_notebooks.py
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NB_DIR = ROOT / "notebooks"


def md(text: str) -> dict:
    return {"cell_type": "markdown", "metadata": {}, "source": text.splitlines(keepends=True)}


def code(text: str) -> dict:
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": text.splitlines(keepends=True),
    }


def notebook(title: str, cells: list) -> dict:
    return {
        "cells": [md(f"# {title}\n\nNotebook ini menampilkan output aktual dari eksekusi "
                     "pipeline di `src/`. Untuk menjalankan ulang, pakai perintah pada "
                     "README; notebook tidak menjalankan Spark.\n")] + cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3.12"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def write(name: str, nb: dict) -> None:
    (NB_DIR / name).write_text(json.dumps(nb, indent=1, ensure_ascii=False), encoding="utf-8")
    print("written:", NB_DIR / name)


SETUP = "import json, sys\nfrom pathlib import Path\nROOT = Path('..').resolve()\nprint('project root:', ROOT)\n"


def main() -> None:
    NB_DIR.mkdir(parents=True, exist_ok=True)

    write("01_environment_and_data_validation.ipynb", notebook("01 - Environment dan Validasi Data", [
        md("Dijalankan dengan:\n\n```\npython src/environment_report.py\npython src/validate_input.py\n```\n"),
        code(SETUP + "env = json.loads((ROOT/'results/reports/environment_report.json').read_text())\nenv"),
        code("val = json.loads((ROOT/'results/reports/input_validation.json').read_text())\n"
             "print('status:', val['status'])\nprint('shape:', val['shape'])\n"
             "print('split:', val['split_distribution'])\nprint('missing:', val['missing_values'])\n"
             "print('duplicates:', val['duplicates'])\nprint('family_type:', val['family_type'])\n"
             "print('problems:', val['problems'])\nprint('warnings:', val['warnings'])"),
    ]))

    write("02_preprocessing_and_split.ipynb", notebook("02 - Preprocessing dan Split", [
        md("Dijalankan dengan: `python src/preprocessing.py`\n"),
        code(SETUP + "prep = json.loads((ROOT/'results/reports/preprocessing_report.json').read_text())\n"
             "print('counts:', prep['counts'])\nprint('vector size:', prep['vector_size'])\n"
             "print('median imputation:', prep['median_imputation_values'])\n"
             "print('borough labels:', prep['borough_labels'])\n"
             "print('assembler inputs:', prep['assembler_inputs'])"),
        md("Prinsip: pipeline di-fit hanya pada train-core; validation dan test hanya ditransform."),
    ]))

    write("03_hyperparameter_candidates.ipynb", notebook("03 - Kandidat dan Tuning", [
        md("Dijalankan dengan:\n\n```\npython src/train_xgboost.py --mode candidate-screening\npython src/train_xgboost.py --mode tune\n```\n"),
        code(SETUP + "import pandas as pd\ncand = pd.read_csv(ROOT/'data/output/experiment_results/candidate_screening.csv')\n"
             "cand[['candidate','fit_seconds','val_mae','val_rmse','val_r2','train_mae','gap_mae']]"),
        code("tr = pd.read_csv(ROOT/'data/output/experiment_results/random_search_trials.csv')\n"
             "tr.sort_values('val_mae')[['trial','val_mae','val_rmse','val_r2','params_json']].head(5)"),
    ]))

    write("04_final_training_and_test_evaluation.ipynb", notebook("04 - Final Training dan Evaluasi Test", [
        md("Dijalankan dengan:\n\n```\npython src/train_xgboost.py --mode final\npython src/evaluate.py --mode reports\n```\n"),
        code(SETUP + "final = json.loads((ROOT/'results/reports/final_params.json').read_text())\n"
             "print('params:', final['params'])\nprint('train rows:', final['train_rows'], '| test rows:', final['test_rows'])\n"
             "print('test metrics:', final['test_metrics'])"),
        code("m = json.loads((ROOT/'data/output/metrics/final_test_metrics.json').read_text())\n"
             "print('per borough:')\nfor k, v in m['per_borough'].items():\n    print(f\"  {k:<14} n={v['n']:>4} MAE={v['mae']:>12,.0f}\")\n"
             "print('reload check rows:', m['reload_check']['rows'])"),
        code("from IPython.display import Image, display\nfor f in ['actual_vs_predicted.png','residual_distribution.png','error_by_borough.png']:\n"
             "    display(Image(filename=str(ROOT/'results/figures'/f)))"),
    ]))

    write("05_experiment_zip_index.ipynb", notebook("05 - Eksperimen ZIP Price Index", [
        md("Dijalankan dengan: `python src/run_zip_experiment.py`\n"),
        code(SETUP + "import pandas as pd\npd.read_csv(ROOT/'data/output/experiment_results/zip_index_comparison.csv')"),
        code("audit = json.loads((ROOT/'data/output/experiment_results/zip_index_audit.json').read_text())\naudit"),
        code("from IPython.display import Image, display\ndisplay(Image(filename=str(ROOT/'results/figures/zip_index_metrics.png')))"),
    ]))

    write("06_experiment_dataset_size.ipynb", notebook("06 - Eksperimen Ukuran Dataset dan Runtime", [
        md("Dijalankan dengan: `python src/run_size_experiment.py`\n"),
        code(SETUP + "import pandas as pd\npd.read_csv(ROOT/'data/output/experiment_results/dataset_size_runtime_summary.csv')"),
        code("from IPython.display import Image, display\nfor f in ['dataset_size_runtime.png','dataset_size_metrics.png']:\n"
             "    display(Image(filename=str(ROOT/'results/figures'/f)))"),
    ]))


if __name__ == "__main__":
    main()
