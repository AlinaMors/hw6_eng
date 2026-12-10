"""ДЗ: локальный Iceberg + PySpark, вариант 9."""
import argparse
import csv
import hashlib
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("PYICEBERG_MAX_WORKERS", "2")
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import IdentityTransform
from pyspark.sql import SparkSession, functions as F

from reference import PATTERN, ROLE, load_reference, median
from rates import load_rates
from skill_normalization import normalized_skills, python_strip, skill_token_diagnostics
from domain import ranked_top10

# Use an absolute path without resolving symlinks. This lets Docker runs keep
# stable ``/project/...`` table locations when the project directory is mounted.
ROOT = Path(__file__).absolute().parent


def dump(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding='utf-8')


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def csv_out(path, rows):
    if not rows:
        return
    with Path(path).open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader()
        for row in rows:
            w.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, list) else v for k,v in row.items()})


def export_scan(table, target, snapshot_id=None):
    """Spark получает только данные, прочитанные через каталог/снапшот Iceberg."""
    target.mkdir(parents=True, exist_ok=True)
    scan = table.scan(snapshot_id=snapshot_id)
    for i, batch in enumerate(scan.to_arrow_batch_reader()):
        pq.write_table(pa.Table.from_batches([batch]), target / f'part-{i:06}.parquet')
    if not list(target.glob('*.parquet')):
        pq.write_table(scan.to_arrow(), target / 'empty.parquet')


def bronze_load(catalog, source):
    csv.field_size_limit(100_000_000)
    with source.open(encoding='utf-8-sig', newline='') as f:
        reader = csv.DictReader(f)
        schema = pa.schema([(name, pa.string()) for name in reader.fieldnames])
        table = catalog.create_table('bronze.vacancies', schema=schema,
                                     properties={'write.format.default': 'parquet'})
        batch = []
        total = 0
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                raise ValueError(f'Некорректная CSV-запись {reader.line_num}')
            batch.append(row)
            if len(batch) == 5000:
                table.append(pa.Table.from_pylist(batch, schema=schema))
                total += len(batch); batch.clear()
        if batch:
            table.append(pa.Table.from_pylist(batch, schema=schema)); total += len(batch)
    return table, total


def segment():
    return (F.col('role') == ROLE) & F.lower(F.col('name')).rlike(PATTERN)


def silver_frame(raw, spark, out, rub_only):
    selected = raw.filter(segment()).withColumn('vid', F.concat_ws(':', 'source', 'vacancy_id'))
    selected = selected.withColumn('published_at', F.expr('try_cast(published_at as date)')) \
        .withColumn('snapshot_date', F.expr('try_cast(snapshot_date as date)')) \
        .withColumn('salary_from_num', F.expr('try_cast(salary_from as double)')) \
        .withColumn('salary_to_num', F.expr('try_cast(salary_to as double)')) \
        .withColumn('gross_bool', F.expr('try_cast(gross as boolean)'))
    for field in ('vacancy_id', 'employer_id', 'employer_inn', 'employer_ogrn'):
        # Идентификаторы оставляем строками: это ключи, а не измерения.
        selected = selected.withColumn(field, python_strip(F.col(field)))
    # Считаем дефекты исходной строки до нормализации, чтобы очистка не скрывала их.
    for metric, expression in skill_token_diagnostics(F.col('key_skills')).items():
        selected = selected.withColumn(f'_{metric}', expression)
    selected = selected.withColumn('skills', normalized_skills(F.col('key_skills')))
    selected = selected.withColumn('publication_month', F.date_format('published_at', 'yyyy-MM'))
    lo, hi = F.col('salary_from_num'), F.col('salary_to_num')
    # Finite guard also rejects +/-Infinity; NaN alone is not sufficient for Spark doubles.
    finite_lo = lo.isNull() | ((~F.isnan(lo)) & (F.abs(lo) <= F.lit(1.0e307)))
    finite_hi = hi.isNull() | ((~F.isnan(hi)) & (F.abs(hi) <= F.lit(1.0e307)))
    valid_bounds = (finite_lo & finite_hi &
                    (lo.isNull() | (lo > 0)) & (hi.isNull() | (hi > 0)) &
                    (lo.isNull() | hi.isNull() | (lo <= hi)) & (lo.isNotNull() | hi.isNotNull()))
    # Проверка 1: не теряем вакансии без зарплаты; ошибочные вилки не участвуют в медиане.
    salary_entered = (python_strip(F.col('salary_from')) != '') | (python_strip(F.col('salary_to')) != '')
    parse_ok = ((python_strip(F.col('salary_from')) == '') | lo.isNotNull()) & ((python_strip(F.col('salary_to')) == '') | hi.isNotNull())
    midpoint = F.when(lo.isNotNull() & hi.isNotNull(), (lo+hi)/2).otherwise(F.coalesce(lo,hi))
    selected = selected.withColumn('salary_bounds_ok', F.coalesce(valid_bounds & parse_ok, F.lit(False))) \
        .withColumn('salary_amount', F.when(F.col('salary_bounds_ok'), midpoint))
    # ДЗ3: исходная методика сохраняется для независимой сверки, без нового диапазона.
    selected = selected.withColumn('salary_hw3', F.when((F.col('currency')=='RUR') & (F.col('gross')=='false') & F.col('salary_bounds_ok'), midpoint))
    keys = [(r.currency, r.published_at) for r in selected.filter(F.col('salary_amount').isNotNull() & (F.col('currency')!='RUR') & (F.col('currency')!='') & F.col('published_at').isNotNull()).select('currency','published_at').distinct().collect()]
    rates = [] if rub_only else load_rates(keys, ROOT / 'cbr_rates.csv')
    rate_df = spark.createDataFrame(rates, 'currency string, published_at date, fx_rate double')
    selected = selected.join(F.broadcast(rate_df), ['currency','published_at'], 'left') \
        .withColumn('fx_rate', F.when(F.col('currency')=='RUR', F.lit(1.0)).otherwise(F.col('fx_rate')))
    # Оценка НДФЛ за 2023–2024: годовой доход = 12 одинаковых месячных окладов,
    # 13% до 5 млн руб. и 15% выше. Вычеты и другие доходы неизвестны.
    rub = F.col('salary_amount') * F.col('fx_rate')
    annual = rub * 12
    tax = F.least(annual, F.lit(5_000_000.0))*0.13 + F.greatest(annual-5_000_000.0, F.lit(0.0))*0.15
    selected = selected.withColumn('salary_rub_before_tax', rub) \
        .withColumn('salary_net_unchecked', F.when(F.col('gross_bool') == True, rub-tax/12).when(F.col('gross_bool') == False, rub))
    # Проверка 2: отсекаем неправдоподобные суммы (только из зарплатной статистики).
    selected = selected.withColumn('salary_net_rub', F.when(F.col('salary_net_unchecked').between(10000, 2000000), F.col('salary_net_unchecked')))
    # Проверка 3: ключ и название нужны для идентификации записи.
    required = F.lit(True)
    for name in ('source','vacancy_id','name','area'):
        required = required & F.col(name).isNotNull() & (python_strip(F.col(name))!='')
    # Проверка 4: отсутствие/ошибка даты и будущая дата ломают месячные партиции.
    date_ok = F.col('published_at').isNotNull() & (F.col('published_at')<=F.current_date())
    # Проверка 5: итоговый массив навыков должен быть уникальным и каноническим.
    skills_ok = (F.col('skills').isNotNull() &
                 (F.size('skills') == F.size(F.array_distinct('skills'))))
    skills_ok = skills_ok & F.forall(
        F.col('skills'), lambda item: (item != '') & (item == F.lower(python_strip(item)))
    )
    # Проверка 6: без валюты и признака gross нельзя корректно получить сумму на руки.
    metadata_ok = F.col('gross_bool').isNotNull() & F.col('fx_rate').isNotNull()
    checks = {}
    # Counts rows without stable identity or required fields before they can be aggregated.
    checks['missing_required'] = ~required
    # Counts invalid, missing, or future dates that cannot define a valid month partition.
    checks['invalid_publication_date'] = ~date_ok
    # Counts skill arrays that still contain blanks, duplicates, or non-canonical tokens.
    checks['invalid_skills'] = ~skills_ok
    # Counts entered salary ranges that fail numeric, positive, finite, or ordering rules.
    checks['invalid_salary_bounds'] = salary_entered & ~F.col('salary_bounds_ok')
    # Counts converted salaries outside the allowed interval; these rows remain for frequency counts.
    checks['salary_outside_range'] = F.col('salary_net_unchecked').isNotNull() & F.col('salary_net_rub').isNull()
    # Counts salaries lacking currency conversion or the gross/net flag needed for a net estimate.
    checks['salary_missing_currency_or_gross'] = F.col('salary_amount').isNotNull() & ~metadata_ok
    selected = selected.cache()
    stats = selected.agg(F.count('*').alias('selected'), *[F.sum(F.when(expr,1).otherwise(0)).alias(name) for name,expr in checks.items()],
                         *[F.sum(F.col(f'_{name}')).alias(name) for name in skill_token_diagnostics(F.col('key_skills'))],
                         F.sum(F.when((F.col('_source_empty_skill_tokens') > 0) |
                                      (F.col('_source_duplicate_skill_tokens') > 0) |
                                      (F.col('_source_noncanonical_skill_tokens') > 0), 1).otherwise(0)).alias('source_rows_with_skill_anomalies'),
                         F.sum(F.when(F.size('skills') == 0, 1).otherwise(0)).alias('selected_without_skills'),
                         F.count('salary_hw3').alias('salary_hw3_n'), F.count('salary_net_rub').alias('salary_net_n'),
                         F.sum(F.when(F.size('skills')>0,1).otherwise(0)).alias('with_skills')).first().asDict()
    # Проверка 7: повторяющиеся ключи означают, что одну вакансию могли посчитать дважды.
    stats['duplicate_ids'] = selected.groupBy('vid').count().filter('count > 1').count()
    stats['quality_checks_executed'] = list(checks) + ['duplicate_ids']
    stats['quality_aggregation_rows'] = stats['selected']
    dump(out/'quality.json', stats)
    if any(stats[k] for k in ('missing_required','invalid_publication_date','invalid_skills','duplicate_ids')):
        raise ValueError('Критическая ошибка качества; см. quality.json')
    return selected.drop('salary_from','salary_to','gross','key_skills') \
        .withColumnRenamed('salary_from_num','salary_from').withColumnRenamed('salary_to_num','salary_to').withColumnRenamed('gross_bool','gross'), stats


def to_arrow(df, target):
    df.write.mode('overwrite').parquet(str(target))
    return pq.read_table(target)


def gold_aggregates(silver):
    # posexplode с индексами исключает перестановки и повторное использование навыка.
    base = silver.select('vid','skills','salary_hw3','salary_net_rub')
    one = base.select('*', F.posexplode('skills').alias('i','a'))
    two = one.select('*', F.posexplode('skills').alias('j','b')).filter('i < j')
    three = two.select('*', F.posexplode('skills').alias('l','c')).filter('j < l')
    def stack(df, fields):
        return df.select('vid','salary_hw3','salary_net_rub', F.lit(len(fields)).alias('k'), F.array(*fields).alias('skills'))
    stacks = stack(one,['a']).unionByName(stack(two,['a','b'])).unionByName(stack(three,['a','b','c']))
    return stacks.groupBy('k','skills').agg(F.count('*').alias('vacancy_count'), F.count('salary_net_rub').alias('salary_n'),
        F.median('salary_net_rub').alias('median_raw'), F.count('salary_hw3').alias('salary_hw3_n'), F.median('salary_hw3').alias('median_hw3_raw'))


def version(agg, threshold):
    return agg.select('k','skills','vacancy_count','salary_n', F.when(F.col('salary_n')>=threshold,F.col('median_raw')).alias('median_net_rub'),
                      'salary_hw3_n', F.when(F.col('salary_hw3_n')>=threshold,F.col('median_hw3_raw')).alias('median_hw3_rub'), F.lit(threshold).alias('threshold'))


def verify_gold(table, out):
    expected, salaries, _ = load_reference(ROOT/'hw3_reference')
    old_snapshot = table.metadata.refs['hw3'].snapshot_id
    old_rows = table.scan(snapshot_id=old_snapshot).to_arrow().to_pylist()
    new_rows = table.scan().to_arrow().to_pylist()
    old = {tuple(r['skills']): r for r in old_rows}; new = {tuple(r['skills']): r for r in new_rows}
    result = []
    for k in (1,2,3):
        keys = {s for s in old.keys() | new.keys() | expected.keys() if len(s)==k}
        # Spark ranks its own Iceberg snapshot first; homework results are only compared afterward.
        spark_rows = [dict(skills=list(s), vacancy_count=old[s]['vacancy_count']) for s in old if len(s)==k]
        hw3_rows = [dict(skills=list(s), vacancy_count=expected[s]) for s in expected if len(s)==k]
        spark_top_rows = ranked_top10(spark_rows)
        hw3_top_rows = ranked_top10(hw3_rows)
        spark_top = [tuple(r['skills']) for r in spark_top_rows]
        hw3_top = [tuple(r['skills']) for r in hw3_top_rows]
        spark_rank = {s: rank for rank,s in enumerate(spark_top,1)}
        hw3_rank = {s: rank for rank,s in enumerate(hw3_top,1)}
        top10_ordered_equal = spark_top == hw3_top
        top10_rank_errors = abs(len(spark_top) - len(hw3_top))
        top10_frequency_errors = 0
        top10_salary_errors = 0
        top10_comparison = []
        for rank, (spark_stack, hw3_stack) in enumerate(zip(spark_top, hw3_top), 1):
            same_rank = spark_stack == hw3_stack
            top10_rank_errors += not same_rank
            if same_rank:
                spark_row = old[spark_stack]
                hw3_count = expected[hw3_stack]
                hw3_salary_n = len(salaries.get(hw3_stack, []))
                hw3_median = median(salaries.get(hw3_stack, []), 30)
                frequency_error = spark_row['vacancy_count'] != hw3_count
                salary_error = (spark_row['salary_hw3_n'] != hw3_salary_n or
                                spark_row['median_hw3_rub'] != hw3_median)
            else:
                spark_row = old[spark_stack]
                hw3_count = expected.get(hw3_stack)
                hw3_salary_n = len(salaries.get(hw3_stack, []))
                hw3_median = median(salaries.get(hw3_stack, []), 30)
                frequency_error = True
                salary_error = True
            top10_frequency_errors += frequency_error
            top10_salary_errors += salary_error
            top10_comparison.append(dict(rank=rank, spark_skills=list(spark_stack), hw3_skills=list(hw3_stack),
                                         spark_frequency=spark_row['vacancy_count'], hw3_frequency=hw3_count,
                                         spark_hw3_salary_n=spark_row['salary_hw3_n'], hw3_salary_n=hw3_salary_n,
                                         spark_hw3_median=spark_row['median_hw3_rub'], hw3_median=hw3_median,
                                         rank_match=same_rank, frequency_match=not frequency_error,
                                         salary_match=not salary_error))
        ref_errors = []
        for s in keys:
            r = old.get(s, {})
            if r.get('vacancy_count') != expected.get(s) or r.get('salary_hw3_n') != len(salaries.get(s,[])) or r.get('median_hw3_rub') != median(salaries.get(s,[]),30):
                ref_errors.append(list(s))
        changes = [s for s in keys if s in old and s in new and old[s]['median_net_rub'] is None and new[s]['median_net_rub'] is not None]
        invariant_errors = 0
        for s in keys:
            a,b = old.get(s),new.get(s)
            if a is None or b is None or any(a[c]!=b[c] for c in ('vacancy_count','salary_n','salary_hw3_n')) or (a['median_net_rub'] is not None and a['median_net_rub']!=b['median_net_rub']) or (b['median_net_rub'] is not None)!=(b['salary_n']>=10) or (a['median_net_rub'] is not None)!=(a['salary_n']>=30):
                invariant_errors += 1
        top_rows = [dict(spark_rank=spark_rank[s], hw3_rank=hw3_rank.get(s), skills=list(s),
                         hw3_count=expected.get(s), spark_count=old.get(s,{}).get('vacancy_count'),
                         hw3_salary_n=len(salaries.get(s,[])), hw3_median30=median(salaries.get(s,[]),30),
                         spark_hw3_median30=old.get(s,{}).get('median_hw3_rub'), net_salary_n=old.get(s,{}).get('salary_n'),
                         net_median30=old.get(s,{}).get('median_net_rub'), net_median10=new.get(s,{}).get('median_net_rub')) for s in spark_top]
        csv_out(out/f'top10_{k}.csv', top_rows)
        csv_out(out/f'new_medians_{k}.csv', [new[s] for s in sorted(changes)])
        result.append(dict(k=k, unique=len(keys), hw3_errors=len(ref_errors), error_examples=ref_errors[:10],
                           invariant_errors=invariant_errors, median30=sum(old[s]['median_net_rub'] is not None for s in keys if s in old),
                           median10=sum(new[s]['median_net_rub'] is not None for s in keys if s in new), newly_visible=len(changes),
                           spark_top10=[list(s) for s in spark_top], hw3_top10=[list(s) for s in hw3_top],
                           top10_equal=top10_ordered_equal and not top10_rank_errors and not top10_frequency_errors and not top10_salary_errors,
                           top10_ordered_equal=top10_ordered_equal, top10_rank_errors=top10_rank_errors,
                           top10_frequency_errors=top10_frequency_errors, top10_salary_errors=top10_salary_errors,
                           top10_comparison=top10_comparison,
                           top10_boundary_tie=(spark_top_rows[-1]['vacancy_count'] ==
                                               next((r['vacancy_count'] for r in sorted(spark_rows,
                                                    key=lambda row:(-row['vacancy_count'], tuple(row['skills'])))[10:11]), None)
                                               if len(spark_rows) > 10 else False),
                           spark_only_top10=[list(s) for s in spark_top if s not in hw3_rank],
                           hw3_only_top10=[list(s) for s in hw3_top if s not in spark_rank]))
    history = [dict(snapshot_id=s.snapshot_id, parent_id=s.parent_snapshot_id,
                    timestamp=datetime.fromtimestamp(s.timestamp_ms/1000,timezone.utc).isoformat(), operation=str(s.summary.operation) if s.summary else None) for s in table.snapshots()]
    dump(out/'snapshots.json', dict(tag='hw3', old_snapshot_id=old_snapshot, current_snapshot_id=table.current_snapshot().snapshot_id, history=history))
    dump(out/'comparison.json', result)
    print(json.dumps(history, ensure_ascii=False, indent=2))
    assert old.keys()==new.keys() and old_snapshot!=table.current_snapshot().snapshot_id
    assert all(r['hw3_errors']==r['invariant_errors']==0 and r['top10_equal'] and
               r['top10_rank_errors']==r['top10_frequency_errors']==r['top10_salary_errors']==0
               for r in result), 'Сверка не пройдена: см. comparison.json'
    return result


def main():
    parser = argparse.ArgumentParser()
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument('--csv')
    inputs.add_argument('--bronze-run', help='Restored run directory; read original Bronze snapshot through PyIceberg')
    parser.add_argument('--driver-memory', default='2g')
    parser.add_argument('--threads', type=int, default=2)
    parser.add_argument('--rub-only', action='store_true', help='Диагностика без ЦБ: исключает иностранные валюты, не полный вариант')
    parser.add_argument('--skip-ml', action='store_true')
    parser.add_argument('--no-archive', action='store_true')
    args = parser.parse_args()
    source = Path(args.csv).resolve() if args.csv else None
    if source is not None and not source.is_file():
        raise FileNotFoundError(source)
    previous = Path(args.bronze_run).absolute() if args.bronze_run else None
    if previous is not None and not (previous/'lake'/'catalog.db').is_file():
        raise FileNotFoundError(previous/'lake'/'catalog.db')
    work = ROOT/'runs'/datetime.now().strftime('%Y%m%d-%H%M%S-%f'); work.mkdir(parents=True)
    out = work/'results'; out.mkdir(); stage = work/'stage'; stage.mkdir()
    lake = work/'lake'; lake.mkdir(); warehouse = lake/'warehouse'; warehouse.mkdir()
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', f'--driver-memory {args.driver_memory} pyspark-shell')
    catalog = load_catalog('local', type='sql', uri=f'sqlite:///{(lake/"catalog.db").as_posix()}', warehouse=warehouse.as_uri())
    for ns in ('bronze','silver','gold'): catalog.create_namespace(ns)
    status = dict(complete=False, source=source.name if source else 'restored Iceberg Bronze',
                  source_sha256=sha256_file(source) if source else None, run_id=work.name,
                  run_directory=work.relative_to(ROOT).as_posix(), rub_only=args.rub_only, skip_ml=args.skip_ml)
    dump(out/'status.json',status)
    spark = None
    ml_completed = False
    try:
        if source is not None:
            print('Bronze: CSV -> Iceberg')
            bronze, total = bronze_load(catalog, source)
        else:
            print('Bronze: restored Iceberg snapshot -> new Iceberg table')
            old_lake = previous/'lake'
            old_catalog = load_catalog('local', type='sql', uri=f'sqlite:///{(old_lake/"catalog.db").as_posix()}', warehouse=(old_lake/'warehouse').as_uri())
            original = old_catalog.load_table('bronze.vacancies')
            original_id = original.current_snapshot().snapshot_id
            scan = original.scan(snapshot_id=original_id)
            reader = scan.to_arrow_batch_reader()
            bronze = catalog.create_table('bronze.vacancies', schema=reader.schema, properties={'write.format.default': 'parquet'})
            total = 0
            for batch in reader:
                if batch.num_rows:
                    bronze.append(pa.Table.from_batches([batch])); total += batch.num_rows
            status.update(source_bronze_run=previous.name, source_bronze_snapshot=original_id, source_bronze_rows=total)
            if (previous/'restored_archive.json').is_file():
                status['source_archive_sha256'] = json.loads((previous/'restored_archive.json').read_text(encoding='utf-8'))['archive_sha256']
            dump(out/'status.json',status)
            assert total == scan.count(), 'Incomplete Bronze clone'
        export_scan(bronze, stage/'bronze')
        spark = SparkSession.builder.master(f'local[{args.threads}]').appName('HW6 Mobile Iceberg').config('spark.sql.shuffle.partitions','12').config('spark.sql.session.timeZone','UTC').config('spark.ui.enabled','false').getOrCreate()
        spark.sparkContext.setLogLevel('WARN')
        raw = spark.read.parquet(str(stage/'bronze'))
        actual = raw.count(); assert actual==total
        dump(out/'bronze.json',dict(rows=total, all_strings=all(t=='string' for _,t in raw.dtypes), columns=raw.columns, snapshot_id=bronze.current_snapshot().snapshot_id))
        assert all(t=='string' for _,t in raw.dtypes)
        print('Silver: PySpark -> Iceberg')
        clean, quality = silver_frame(raw,spark,out,args.rub_only)
        clean_arrow = to_arrow(clean,stage/'silver_write')
        silver = catalog.create_table('silver.vacancies',schema=clean_arrow.schema)
        with silver.update_spec() as spec:
            spec.add_field('publication_month', IdentityTransform(), 'publication_month')
        silver.append(clean_arrow)
        clean.unpersist()
        dump(out/'silver_partitions.json',silver.inspect.partitions().to_pylist())
        export_scan(silver,stage/'silver_read')
        clean_read = spark.read.parquet(str(stage/'silver_read'))
        assert clean_read.count()==quality['selected']
        print('Gold: точные медианы, пороги 30 и 10')
        agg = gold_aggregates(clean_read).cache()
        old_arrow = to_arrow(version(agg,30),stage/'gold30')
        gold = catalog.create_table('gold.skill_stacks',schema=old_arrow.schema)
        gold.append(old_arrow)
        gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id,'hw3').commit()
        gold = catalog.load_table('gold.skill_stacks')
        new_arrow = to_arrow(version(agg,10),stage/'gold10')
        gold.overwrite(new_arrow)
        gold = catalog.load_table('gold.skill_stacks')
        verify_gold(gold,out)
        from check_hw3_scope import check as check_hw3_scope
        dump(out/'hw3_scope_check.json', check_hw3_scope(ROOT/'hw3_reference', run_id=work.name))
        agg.unpersist()
        if not args.skip_ml:
            print('Spark ML: обучение и проверка по месяцам')
            from ml_bonus import train_model
            train_model(raw,out,run_id=work.name)
            required_ml = ('ml_training.log','ml_metrics.json','ml_confusion_matrix.json','ml_artifacts.json',
                           'ml_preprocessing','ml_model','ml_predictions')
            missing_ml = [name for name in required_ml if not (out/name).exists()]
            from verify_ml import verify_saved_ml
            if not missing_ml:
                verify_saved_ml(spark, out)
            if missing_ml:
                raise RuntimeError(f'Не сохранены обязательные артефакты Spark ML: {missing_ml}')
            ml_completed = True
        spark.stop(); spark=None
        shutil.rmtree(stage)
        if not args.no_archive:
            # SQLite и metadata содержат абсолютные пути: внутри Docker /project стабилен.
            archive = shutil.make_archive(str(work/'iceberg_tables'),'zip',root_dir=work,base_dir='lake')
            status['archive']=Path(archive).relative_to(ROOT).as_posix()
            status['archive_bytes']=Path(archive).stat().st_size
            status['archive_sha256']=sha256_file(archive)
        status.update(complete=True, full_variant=not(args.rub_only or args.skip_ml or args.no_archive),
                      ml_training_completed=ml_completed, rows=total, selected=quality['selected'])
        dump(out/'status.json',status)
        print('Готово:',work)
    except Exception as exc:
        status['error']=repr(exc); dump(out/'status.json',status); raise
    finally:
        if spark is not None: spark.stop()


if __name__=='__main__':
    main()
