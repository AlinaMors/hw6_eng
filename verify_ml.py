"""Verify saved ML evidence by reading it back; never synthesize metrics."""
import argparse
import hashlib
import json
import math
from pathlib import Path


def verify_saved_ml(spark, out):
    from pyspark.ml import PipelineModel
    from pyspark.ml.classification import LogisticRegressionModel
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F
    out = Path(out)
    m = json.loads((out/'ml_metrics.json').read_text(encoding='utf-8'))
    manifest = json.loads((out/'ml_artifacts.json').read_text(encoding='utf-8'))
    events = [json.loads(line) for line in (out/'ml_training.log').read_text(encoding='utf-8').splitlines()]
    names = [e['event'] for e in events]
    assert manifest['run_id'] == m['run_id'] and m['training_completed']
    assert names.index('classifier_fit_started') < names.index('classifier_fit_completed') < names.index('artifacts_saved')
    assert m['test_months'] == ['2024-08','2024-09'] and m['overlapping_ids'] == 0
    assert m['feature_source_columns'] == ['description']
    assert m['objective_history'] and all(math.isfinite(x) for x in m['objective_history'])
    for directory in manifest['directories']:
        base = out / directory['directory']
        for entry in directory['files']:
            path = base / entry['path']
            with path.open('rb') as f:
                assert hashlib.file_digest(f,'sha256').hexdigest() == entry['sha256'], path
    pipeline = PipelineModel.load(str(out/'ml_preprocessing'))
    model = LogisticRegressionModel.load(str(out/'ml_model'))
    assert pipeline.stages[0].getInputCol() == 'description'
    assert model.uid == m['model_uid']
    df = spark.read.parquet(str(out/'ml_predictions')).cache()
    try:
        assert df.count() == m['test_rows']
        assert df.filter(F.col('probability_positive').isNull() | F.isnan('probability_positive') | ~F.col('probability_positive').between(0,1) | ~F.col('label').isin(0,1) | ~F.col('prediction').isin(0,1)).count() == 0
        assert sorted(r.month for r in df.select('month').distinct().collect()) == m['test_months']
        counts = {(int(r.label),int(r.prediction)):r['count'] for r in df.groupBy('label','prediction').count().collect()}
        tn,fp,fn,tp = [counts.get(key,0) for key in [(0,0),(0,1),(1,0),(1,1)]]
        assert [tn,fp,fn,tp] == [m[k] for k in ['tn','fp','fn','tp']]
        precision = tp/(tp+fp) if tp+fp else 0.0
        recall = tp/(tp+fn) if tp+fn else 0.0
        metrics = {'accuracy':(tn+tp)/(tn+fp+fn+tp),'precision':precision,'recall':recall,'f1':2*precision*recall/(precision+recall) if precision+recall else 0.0}
        for name,metric in [('area_under_roc','areaUnderROC'),('area_under_pr','areaUnderPR')]:
            metrics[name] = BinaryClassificationEvaluator(rawPredictionCol='probability_positive',metricName=metric,numBins=0).evaluate(df)
        for k,v in metrics.items():
            assert math.isclose(v,m[k],abs_tol=1e-10,rel_tol=1e-10), (k,v,m[k])
        result = {'run_id':m['run_id'],'verified':True,'prediction_rows':m['test_rows'],'confusion_matrix':[[tn,fp],[fn,tp]],'metrics_recomputed_from_saved_predictions':metrics,'model_reload':True,'preprocessing_reload':True}
        (out/'ml_verification.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
        return result
    finally:
        df.unpersist()


if __name__ == '__main__':
    from pyspark.sql import SparkSession
    p = argparse.ArgumentParser(); p.add_argument('results'); args = p.parse_args()
    spark = SparkSession.builder.master('local[1]').appName('Verify saved ML').getOrCreate()
    try: print(json.dumps(verify_saved_ml(spark,args.results),indent=2))
    finally: spark.stop()
