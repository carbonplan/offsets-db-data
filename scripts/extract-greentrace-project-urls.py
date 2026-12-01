"""
Turn the spreadsheet of ACR and ART project URLs into the lookup the transform reads.

Greentrace's project pages use an internal key, not the project ID, so the URLs can't be built from
the ID. The spreadsheet is kept in Google Drive. Download it as .xlsx, then run:

    pixi run python scripts/extract-greentrace-project-urls.py <spreadsheet.xlsx>

It reads the sheets ACR and ART (columns 'Project ID' and 'Project URL'), removes the zero padding
from the IDs as the transform does, and writes offsets_db_data/configs/greentrace-project-urls.json
sorted by ID, so a refresh shows only what changed.
"""

import argparse
import json
from pathlib import Path

import pandas as pd

from offsets_db_data.apx import strip_project_id_padding  # noqa: F401
from offsets_db_data.common import GREENTRACE_PROJECT_URLS_UPATH

SHEETS = {
    'ACR': r'https://greentrace\.ice\.com/acr/projects/registry/ACR_REGISTRY/project/P[0-9A-Z]+',
    'ART': r'https://greentrace\.ice\.com/art/projects/registry/ART_REGISTRY/project/P[0-9A-Z]+',
}
COLUMNS = {'Project ID': 'project_id', 'Project URL': 'project_url'}


def read_sheet(path: Path, sheet: str, url_pattern: str) -> pd.DataFrame:
    df = pd.read_excel(path, sheet_name=sheet, dtype=str)
    if missing := set(COLUMNS) - set(df.columns):
        raise ValueError(f'sheet {sheet}: missing columns {sorted(missing)}')
    df = df[list(COLUMNS)].rename(columns=COLUMNS).dropna(how='all')
    df = df.apply(lambda column: column.str.strip())

    problems = {
        f'IDs that are not {sheet} followed by digits': ~df['project_id'].str.fullmatch(
            rf'{sheet}\d+', na=False
        ),
        'URLs that are not Greentrace project pages': ~df['project_url'].str.fullmatch(
            url_pattern, na=False
        ),
        'IDs listed more than once': df['project_id'].duplicated(keep=False),
    }
    for problem, rows in problems.items():
        if rows.any():
            raise ValueError(f'sheet {sheet}: {problem}:\n{df[rows].to_string(index=False)}')

    return df.strip_project_id_padding()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0].strip())
    parser.add_argument('spreadsheet', type=Path, help='the spreadsheet downloaded as .xlsx')
    parser.add_argument('--output', type=Path, default=Path(GREENTRACE_PROJECT_URLS_UPATH))
    args = parser.parse_args()

    urls = {}
    for sheet, url_pattern in SHEETS.items():
        df = read_sheet(args.spreadsheet, sheet, url_pattern)
        urls |= zip(df['project_id'], df['project_url'])
        print(f'{sheet}: {len(df)} projects')

    ordered = dict(sorted(urls.items(), key=lambda item: (item[0][:3], int(item[0][3:]))))
    args.output.write_text(json.dumps(ordered, indent=2) + '\n')
    print(f'Wrote {len(ordered)} project URLs to {args.output}')


if __name__ == '__main__':
    main()
