"""Check actual exported HW3 scope rather than guessing config semantics."""
import csv
import json
from collections import Counter
from pathlib import Path

from reference import load_reference
from domain import skill_stacks
import ast


def check(folder, run_id=None):
    folder = Path(folder)
    config = json.loads((folder/'analysis_config.json').read_text(encoding='utf-8'))
    counts, _, expected_n = load_reference(folder)
    actual = Counter()
    regions = Counter()
    with (folder/'selected_vacancies.csv').open(encoding='utf-8-sig',newline='') as f:
        for row in csv.DictReader(f):
            regions[row['area']] += 1
            actual.update(skill_stacks(ast.literal_eval(row['skills'])))
    assert actual == counts and sum(regions.values()) == expected_n
    configured = config['regions']
    inside = sum(regions[r] for r in configured)
    result = {
        'validated_against_run_id': run_id,
        'export_rows': expected_n,
        'distinct_areas': len(regions),
        'configured_regions': configured,
        'regional_counts': {region: regions[region] for region in configured},
        'rows_in_configured_regions': inside,
        'rows_outside_configured_regions': sum(n for r, n in regions.items() if r not in configured),
        'all_exported_stack_counts_match': True,
        'config_min_salary_n': config['min_salary_n'],
        'hw6_initial_threshold': 30,
        'hw6_new_threshold': 10,
        'variant_scope': 'All mobile-platform developer vacancies; regional analysis is a separate HW3 stage.',
        'regional_analysis_scope': 'The three configured cities are retained for the separate regional comparison; they are not used to filter global skill-stack counts.',
        'interpretation': ('The HW3 task specifies variant filtering first and a separate regional-analysis stage. '
                           'The supplied selected_vacancies.csv contains the full 3,713-row variant export, '
                           'and every stack count matches that full export. Of those rows, 2,454 are in the '
                           'three selected cities and 1,259 are elsewhere. Applying the city list to the '
                           'global HW3/HW6 stack comparison would change its population and break the supplied reference.')
    }
    if run_id is not None:
        result['evidence_run_id'] = run_id
    return result

if __name__ == '__main__':
    print(json.dumps(check(Path(__file__).parent/'hw3_reference'),ensure_ascii=False,indent=2))
