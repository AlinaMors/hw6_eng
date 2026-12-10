"""Read and validate both Gold snapshots, plus Bronze and Silver inventories."""
import argparse
import json
from pathlib import Path


def inspect(run_directory):
    from pyiceberg.catalog import load_catalog
    lake = Path(run_directory).absolute() / 'lake'
    if not (lake / 'catalog.db').is_file():
        raise FileNotFoundError(lake / 'catalog.db')
    cat = load_catalog('local', type='sql', uri=f'sqlite:///{(lake/"catalog.db").as_posix()}', warehouse=(lake/'warehouse').as_uri())
    bronze = cat.load_table('bronze.vacancies')
    silver = cat.load_table('silver.vacancies')
    gold = cat.load_table('gold.skill_stacks')
    print('Bronze rows:', bronze.scan().count(), 'Silver rows:', silver.scan().count())
    print('Silver partitions:', silver.inspect.partitions().to_pylist())
    old_id = gold.metadata.refs['hw3'].snapshot_id
    old = {tuple(r['skills']): r for r in gold.scan(snapshot_id=old_id).to_arrow().to_pylist()}
    new = {tuple(r['skills']): r for r in gold.scan().to_arrow().to_pylist()}
    print('hw3:', old_id, 'current:', gold.current_snapshot().snapshot_id)
    print(json.dumps([{'id':s.snapshot_id,'parent':s.parent_snapshot_id,'timestamp_ms':s.timestamp_ms} for s in gold.snapshots()], indent=2))
    assert old_id != gold.current_snapshot().snapshot_id and old.keys() == new.keys()
    for key, a in old.items():
        b = new[key]
        assert a['threshold'] == 30 and b['threshold'] == 10
        for field in ('vacancy_count', 'salary_n', 'salary_hw3_n'):
            assert a[field] == b[field]
        for count, median in [('salary_n','median_net_rub'), ('salary_hw3_n','median_hw3_rub')]:
            assert (a[median] is not None) == (a[count] >= 30)
            assert (b[median] is not None) == (b[count] >= 10)
            assert a[median] is None or a[median] == b[median]
    for k in (1,2,3):
        a = [r for r in old.values() if r['k']==k]; b = [r for r in new.values() if r['k']==k]
        print(k,'stacks:',len(a),len(b),'medians:',sum(r['median_net_rub'] is not None for r in a),sum(r['median_net_rub'] is not None for r in b))
        for r in sorted(b,key=lambda r:(-r['vacancy_count'],r['skills']))[:10]:
            print(r['skills'],r['vacancy_count'],r['salary_n'],r['median_net_rub'])
    print('Iceberg restore verification: OK')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('run_directory')
    inspect(p.parse_args().run_directory)
