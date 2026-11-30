"""Unit tests for APX registry transformation functions.

Covers: american-carbon-registry (ACR), art-trees (ART),
        climate-action-reserve (CAR).
All tests use real sample data loaded from tests/data/ via conftest fixtures.
"""

import json
import re
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from offsets_db_data.apx import (
    add_project_url,
    determine_transaction_type,
    harmonize_greentrace_status,
    process_apx_credits,
    process_apx_projects,
    strip_project_id_padding,
)
from offsets_db_data.common import GREENTRACE_PROJECT_URLS_UPATH
from offsets_db_data.models import credit_without_id_schema, project_schema

# ── determine_transaction_type ─────────────────────────────────────────────────

DOWNLOAD_TYPE_MAP = {
    'issuances': 'issuance',
    'retirements': 'retirement',
    'cancellations': 'cancellation',
}


def test_determine_transaction_type(
    subtests, raw_acr_issuances, raw_acr_retirements, raw_acr_cancellations
):
    cases = [
        (raw_acr_issuances, 'issuances'),
        (raw_acr_retirements, 'retirements'),
        (raw_acr_cancellations, 'cancellations'),
    ]
    for df, download_type in cases:
        with subtests.test(download_type=download_type):
            result = determine_transaction_type(df.copy(), download_type=download_type)
            assert 'transaction_type' in result.columns
            assert (result['transaction_type'] == DOWNLOAD_TYPE_MAP[download_type]).all()


# ── harmonize_greentrace_status ────────────────────────────────────────────────


def test_greentrace_status_comes_from_both_status_columns(subtests):
    cases = {
        'voluntary_listing': ('Active', 'Listed', 'listed'),
        'compliance_listing': ('Active', 'Listed - Active ARB Project', 'active'),
        'end_state_with_empty_listing': ('Completed', np.nan, 'completed'),
        'placeholder': ('Active', 'Listed - Active ECY Project', 'unknown'),
        'pair_not_in_the_table': ('Suspended', np.nan, 'unknown'),
    }
    raw = pd.DataFrame(
        [(status, listing) for status, listing, _ in cases.values()],
        columns=['Project Status', 'Project Listing Status'],
    )
    result = harmonize_greentrace_status(raw)
    for (case, (*_, expected)), actual in zip(cases.items(), result['status']):
        with subtests.test(case=case):
            assert actual == expected


def test_greentrace_project_files_get_a_status_for_each_registry(
    subtests,
    raw_acr_projects,
    raw_acr_issuances,
    raw_acr_retirements,
    raw_art_projects,
    raw_art_issuances,
    raw_art_retirements,
):
    cases = {
        'american-carbon-registry': (
            raw_acr_projects,
            {'issuances': raw_acr_issuances, 'retirements': raw_acr_retirements},
            {'completed': 45, 'listed': 2, 'registered': 1, 'unknown': 2},
        ),
        'art-trees': (
            raw_art_projects,
            {'issuances': raw_art_issuances, 'retirements': raw_art_retirements},
            {'listed': 25, 'registered': 3},
        ),
    }
    for registry, (raw, reports, expected) in cases.items():
        with subtests.test(registry=registry):
            credits = pd.concat(
                process_apx_credits(report, download_type=download_type, registry_name=registry)
                for download_type, report in reports.items()
            )
            result = process_apx_projects(raw, credits=credits, registry_name=registry)
            assert result['status'].value_counts().to_dict() == expected


# ── add_project_url ────────────────────────────────────────────────────────────


GREENTRACE = 'https://greentrace.ice.com'


def test_add_project_url_looks_up_greentrace_and_builds_car(subtests):
    cases = [
        (
            'american-carbon-registry',
            {
                'ACR937': f'{GREENTRACE}/acr/projects/registry/ACR_REGISTRY/project/P2323C9VN425',
                'ACR99999': None,
            },
        ),
        (
            'art-trees',
            {
                'ART101': f'{GREENTRACE}/art/projects/registry/ART_REGISTRY/project/P2423CAAHX25',
                'ART99999': None,
            },
        ),
        (
            'climate-action-reserve',
            {'CAR1234': 'https://thereserve2.apx.com/mymodule/reg/prjView.asp?id1=1234'},
        ),
    ]
    for registry, expected in cases:
        with subtests.test(registry=registry):
            df = pd.DataFrame({'project_id': list(expected)})
            result = add_project_url(df, registry_name=registry)
            urls = result['project_url'].astype(object).where(result['project_url'].notna(), None)
            assert dict(zip(result['project_id'], urls)) == expected


def test_greentrace_project_urls_have_unpadded_ids_and_greentrace_pages():
    urls = json.loads(GREENTRACE_PROJECT_URLS_UPATH.read_text())
    bad = {
        project_id: url
        for project_id, url in urls.items()
        if not re.fullmatch(r'(ACR|ART)[1-9]\d*', project_id)
        or not re.fullmatch(
            rf'{GREENTRACE}/{project_id[:3].lower()}/projects/registry/'
            rf'{project_id[:3]}_REGISTRY/project/P[0-9A-Z]+',
            url,
        )
    }
    assert urls
    assert bad == {}, 'regenerate with scripts/extract-greentrace-project-urls.py'


def test_add_project_url_invalid_registry(raw_acr_projects):
    df = raw_acr_projects.rename(columns={'Project Id': 'project_id'})
    with pytest.raises(ValueError, match='Unknown registry name'):
        add_project_url(df, registry_name='unknown-registry')


# ── process_apx_credits ────────────────────────────────────────────────────────


def test_process_apx_credits(
    subtests,
    raw_acr_issuances,
    raw_acr_retirements,
    raw_acr_cancellations,
    raw_art_issuances,
    raw_art_retirements,
    raw_art_cancellations,
    raw_car_issuances,
    raw_car_retirements,
    raw_car_cancellations,
):
    cases = [
        ('american-carbon-registry', 'ACR', 'issuances', raw_acr_issuances),
        ('american-carbon-registry', 'ACR', 'retirements', raw_acr_retirements),
        ('american-carbon-registry', 'ACR', 'cancellations', raw_acr_cancellations),
        ('art-trees', 'ART', 'issuances', raw_art_issuances),
        ('art-trees', 'ART', 'retirements', raw_art_retirements),
        ('art-trees', 'ART', 'cancellations', raw_art_cancellations),
        ('climate-action-reserve', 'CAR', 'issuances', raw_car_issuances),
        ('climate-action-reserve', 'CAR', 'retirements', raw_car_retirements),
        ('climate-action-reserve', 'CAR', 'cancellations', raw_car_cancellations),
    ]
    for registry, prefix, download_type, raw_df in cases:
        with subtests.test(registry=registry, download_type=download_type):
            result = process_apx_credits(
                raw_df,
                download_type=download_type,
                registry_name=registry,
                harmonize_beneficiary_info=False,
            )
            credit_without_id_schema.validate(result)
            assert result['project_id'].str.startswith(prefix).all()
            assert (result['transaction_type'] == DOWNLOAD_TYPE_MAP[download_type]).all()
            assert (result['quantity'] >= 0).all()
            assert pd.api.types.is_datetime64_any_dtype(result['transaction_date'])


GREENTRACE_RETIREMENT_COLUMNS = {
    'retirement_account': 'Credit Holder',
    'retirement_beneficiary': 'Retired On Behalf Of',
    'retirement_note': 'Purpose of Retirement',
    'retirement_reason': 'Retirement Reason',
}


def test_greentrace_retirement_columns_fill_offsetsdb_columns(
    subtests, raw_acr_retirements, raw_art_retirements
):
    for registry, raw in [
        ('american-carbon-registry', raw_acr_retirements),
        ('art-trees', raw_art_retirements),
    ]:
        with subtests.test(registry=registry):
            result = process_apx_credits(raw, download_type='retirements', registry_name=registry)
            expected = raw[list(GREENTRACE_RETIREMENT_COLUMNS.values())].set_axis(
                list(GREENTRACE_RETIREMENT_COLUMNS), axis=1
            )
            pd.testing.assert_frame_equal(
                result[list(GREENTRACE_RETIREMENT_COLUMNS)].reset_index(drop=True),
                expected.reset_index(drop=True),
                check_dtype=False,
            )


def test_greentrace_issuances_count_the_buffer_pool_as_the_apx_pipeline_did(
    subtests, raw_acr_issuances, raw_art_issuances
):
    for registry, raw, quantity in [
        ('american-carbon-registry', raw_acr_issuances, 'Total Credits Issued'),
        ('art-trees', raw_art_issuances, 'Total Credits Issued to Project Developer'),
    ]:
        with subtests.test(registry=registry):
            result = process_apx_credits(raw, download_type='issuances', registry_name=registry)
            assert result['quantity'].sum() == raw[quantity].sum(), (
                f'{registry} issuances should be counted from {quantity!r}'
            )


def test_strip_project_id_padding_removes_only_leading_zeros(subtests):
    cases = {
        'three_digits': ('ACR0731', 'ACR731'),
        'two_digits': ('ACR0049', 'ACR49'),
        'art': ('ART0102', 'ART102'),
        'four_digits_unpadded': ('ACR1129', 'ACR1129'),
        'zeros_inside_the_number': ('ACR1001', 'ACR1001'),
        'car_unpadded': ('CAR1234', 'CAR1234'),
    }
    raw_ids = [raw for raw, _ in cases.values()]
    result = strip_project_id_padding(pd.DataFrame({'project_id': raw_ids}))
    for (case, (_, expected)), actual in zip(cases.items(), result['project_id']):
        with subtests.test(case=case):
            assert actual == expected


def test_greentrace_timestamps_keep_their_utc_day(subtests, raw_acr_retirements):
    cases = {
        'midnight': ('2026-04-08T00:00:00Z', '2026-04-08'),
        'early_morning_utc': ('2026-04-08T02:00:00Z', '2026-04-08'),
        'late_evening_utc': ('2026-04-13T23:59:59Z', '2026-04-13'),
        'new_years_eve': ('2025-12-31T23:30:00Z', '2025-12-31'),
    }
    raw = raw_acr_retirements.head(len(cases)).assign(
        **{'Status Effective (GMT)': [timestamp for timestamp, _ in cases.values()]}
    )
    result = process_apx_credits(
        raw, download_type='retirements', registry_name='american-carbon-registry'
    )
    days = result['transaction_date'].dt.strftime('%Y-%m-%d')
    for (case, (_, expected)), actual in zip(cases.items(), days):
        with subtests.test(case=case):
            assert actual == expected


def test_a_repeated_row_counts_once_only_when_it_has_serial_numbers(
    subtests, raw_acr_cancellations, raw_car_issuances
):
    cases = {
        'greentrace_cancellation': (
            'american-carbon-registry',
            'cancellations',
            raw_acr_cancellations,
            'Quantity of Credits',
            1,
        ),
        'apx_issuance_without_serial_numbers': (
            'climate-action-reserve',
            'issuances',
            raw_car_issuances,
            'Total Offset Credits Issued',
            2,
        ),
    }
    for case, (registry, download_type, raw, quantity, times_counted) in cases.items():
        with subtests.test(case=case):
            repeated = pd.concat([raw, raw.head(1)], ignore_index=True)
            result = process_apx_credits(
                repeated, download_type=download_type, registry_name=registry
            )
            expected = raw[quantity].sum() + (times_counted - 1) * raw[quantity].iloc[0]
            assert result['quantity'].sum() == expected


def test_greentrace_art_files_give_unpadded_project_ids_that_join(
    raw_art_projects, raw_art_issuances, raw_art_retirements, raw_art_cancellations
):
    credits = pd.concat(
        process_apx_credits(raw, download_type=download_type, registry_name='art-trees')
        for raw, download_type in [
            (raw_art_issuances, 'issuances'),
            (raw_art_retirements, 'retirements'),
            (raw_art_cancellations, 'cancellations'),
        ]
    )
    projects = process_apx_projects(raw_art_projects, credits=credits, registry_name='art-trees')

    assert not projects['project_id'].str.match(r'[A-Z]+0').any()
    assert set(credits['project_id']) <= set(projects['project_id'])
    assert projects['project_url'].notna().all()


# ── process_apx_projects ───────────────────────────────────────────────────────


def test_process_apx_projects(
    subtests,
    raw_acr_projects,
    raw_acr_issuances,
    raw_acr_retirements,
    raw_acr_cancellations,
    raw_art_projects,
    raw_art_issuances,
    raw_art_retirements,
    raw_art_cancellations,
    raw_car_projects,
    raw_car_issuances,
    raw_car_retirements,
    raw_car_cancellations,
):
    registries = [
        (
            'american-carbon-registry',
            'ACR',
            raw_acr_projects,
            [raw_acr_issuances, raw_acr_retirements, raw_acr_cancellations],
        ),
        (
            'art-trees',
            'ART',
            raw_art_projects,
            [raw_art_issuances, raw_art_retirements, raw_art_cancellations],
        ),
        (
            'climate-action-reserve',
            'CAR',
            raw_car_projects,
            [raw_car_issuances, raw_car_retirements, raw_car_cancellations],
        ),
    ]
    for registry, prefix, raw_projects, credit_dfs in registries:
        with subtests.test(registry=registry):
            download_types = ['issuances', 'retirements', 'cancellations']
            credits = pd.concat(
                [
                    process_apx_credits(
                        df,
                        download_type=dt,
                        registry_name=registry,
                        harmonize_beneficiary_info=False,
                    )
                    for df, dt in zip(credit_dfs, download_types)
                ]
            )
            result = process_apx_projects(raw_projects, credits=credits, registry_name=registry)
            project_schema.validate(result)
            assert result['project_id'].str.startswith(prefix).all()
            assert (result['registry'] == registry).all()
            assert result['project_url'].str.startswith('https://').all()


@patch('offsets_db_data.apx.harmonize_beneficiary_data')
def test_process_apx_credits_harmonize_beneficiary(mock_harmonize, raw_acr_retirements):
    """harmonize_beneficiary_info=True invokes harmonize_beneficiary_data."""
    mock_harmonize.side_effect = lambda df, **_: df
    process_apx_credits(
        raw_acr_retirements,
        download_type='retirements',
        registry_name='american-carbon-registry',
        harmonize_beneficiary_info=True,
    )
    mock_harmonize.assert_called_once()


def test_process_apx_credits_with_arb(subtests, raw_acr_issuances, arb):
    """process_apx_credits with non-empty arb triggers the merge_with_arb branch."""
    acr_arb = arb[arb['project_id'].str.startswith('ACR')]
    result = process_apx_credits(
        raw_acr_issuances,
        download_type='issuances',
        registry_name='american-carbon-registry',
        harmonize_beneficiary_info=False,
        arb=acr_arb,
    )
    credit_without_id_schema.validate(result)
    with subtests.test('schema_valid'):
        assert set(result.columns) == set(credit_without_id_schema.columns.keys())
    with subtests.test('non_negative_quantities'):
        assert (result['quantity'] >= 0).all()
