"""Spark ML extension: time-based classification from vacancy descriptions."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import RegexTokenizer, HashingTF
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from reference import PATTERN, ROLE


EXPECTED_TEST_MONTHS = ["2024-08", "2024-09"]


def _event(log_path: Path, event: str, **fields) -> None:
    """Append a timestamped JSON-lines record and mirror it to console output."""
    record = {"timestamp_utc": datetime.now(timezone.utc).isoformat(), "event": event, **fields}
    line = json.dumps(record, ensure_ascii=False, sort_keys=True, default=str)
    with log_path.open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")
        stream.flush()
    print("[Spark ML] " + line, flush=True)


def _directory_manifest(path: Path) -> dict:
    files = []
    for file in sorted(p for p in path.rglob("*") if p.is_file()):
        digest = hashlib.sha256()
        with file.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        files.append({"path": file.relative_to(path).as_posix(), "bytes": file.stat().st_size,
                      "sha256": digest.hexdigest()})
    return {"directory": path.name, "files": files, "file_count": len(files),
            "bytes": sum(item["bytes"] for item in files)}


def train_model(raw, out, *, run_id: str | None = None):
    """Fit, evaluate, log and save an actual Spark ML run.

    Only ``description`` enters the Pipeline. Role/title are used to create the
    target label and are deliberately excluded from feature transformation.
    """
    from run import dump

    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    log_path = out / "ml_training.log"
    log_path.unlink(missing_ok=True)
    persisted = []
    _event(log_path, "training_started", run_id=run_id)
    try:
        label = ((F.col("role") == ROLE) & F.lower(F.col("name")).rlike(PATTERN))
        data = raw.select(
            F.when((F.trim(F.col("source")) != "") & (F.trim(F.col("vacancy_id")) != ""), F.concat_ws(":", F.trim(F.col("source")), F.trim(F.col("vacancy_id")))).alias("vid"),
            F.date_format(F.expr("try_cast(published_at as date)"), "yyyy-MM").alias("month"),
            F.coalesce(F.col("description"), F.lit("")).alias("description"),
            F.when(label, 1.0).otherwise(0.0).alias("label"),
        )
        invalid_months = data.filter(F.col("month").isNull()).count()
        invalid_ids = data.filter(F.col("vid").isNull() | (F.trim("vid") == "")).count()
        if invalid_months:
            raise ValueError(f"Некорректная дата в исходном слое для ML: {invalid_months}")
        if invalid_ids:
            raise ValueError(f"Не удалось сформировать ID вакансий для ML: {invalid_ids}")

        months = [row.month for row in data.select("month").distinct().orderBy("month").collect()]
        if len(months) < 3:
            raise ValueError("Недостаточно месяцев для временного разделения")
        train_months, test_months = months[:-2], months[-2:]
        if test_months != EXPECTED_TEST_MONTHS:
            raise ValueError(f"Ожидался тест на августе и сентябре 2024 года, получено: {test_months}")
        train = data.filter(F.col("month").isin(train_months))
        test = data.filter(F.col("month").isin(test_months))
        train_count, test_count = train.count(), test.count()
        overlap = train.select("vid").distinct().join(test.select("vid").distinct(), "vid", "inner").count()
        if overlap:
            raise ValueError(f"Вакансии одновременно в train/test: {overlap}")
        _event(log_path, "temporal_split_ready", spark_version=raw.sparkSession.version,
               available_months=months, train_months=train_months, test_months=test_months,
               train_rows=train_count, test_rows=test_count, overlapping_ids=overlap,
               feature_source_columns=["description"])

        tokenizer = RegexTokenizer(inputCol="description", outputCol="tokens",
                                   pattern=r"[^\p{L}\p{N}]+", minTokenLength=2, toLowercase=True)
        hashing = HashingTF(inputCol="tokens", outputCol="features", numFeatures=16384, binary=True)
        pipeline = Pipeline(stages=[tokenizer, hashing])
        # Fit preprocessing on the training descriptions only; labels and dates
        # are not even present in the DataFrame passed to Pipeline.fit().
        preprocessing = pipeline.fit(train.select("description"))
        _event(log_path, "preprocessing_fitted", pipeline_stages=["RegexTokenizer", "HashingTF"],
               input_col="description", hashing_features=16384, binary_term_frequency=True)

        def features(frame):
            transformed = preprocessing.transform(frame).select("vid", "month", "label", "features")
            result = transformed.persist(StorageLevel.DISK_ONLY)
            persisted.append(result)
            return result

        train_features = features(train)
        test_features = features(test)
        class_counts = {int(row.label): int(row["count"])
                        for row in train_features.groupBy("label").count().collect()}
        if set(class_counts) != {0, 1}:
            raise ValueError(f"В обучении должны присутствовать оба класса: {class_counts}")
        class_weights = {label_value: sum(class_counts.values()) / (2 * count)
                         for label_value, count in class_counts.items()}
        weighted_train = train_features.withColumn(
            "weight", F.when(F.col("label") == 1, class_weights[1]).otherwise(class_weights[0]))
        _event(log_path, "classifier_fit_started", classifier="LogisticRegression",
               max_iter=15, reg_param=0.1, class_counts=class_counts, class_weights=class_weights)

        model = LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight",
                                   maxIter=15, regParam=0.1, standardization=True).fit(weighted_train)
        objective_history = None
        iterations = None
        try:
            summary = model.summary
            objective_history = [float(value) for value in summary.objectiveHistory]
            iterations = int(summary.totalIterations)
        except Exception as error:
            _event(log_path, "optimizer_summary_unavailable", error=repr(error))
        _event(log_path, "classifier_fit_completed", model_uid=model.uid, iterations=iterations,
               objective_history=objective_history)

        predictions = model.transform(test_features).persist(StorageLevel.DISK_ONLY)
        persisted.append(predictions)
        confusion = {(int(row.label), int(row.prediction)): int(row["count"])
                     for row in predictions.groupBy("label", "prediction").count().collect()}
        tn, fp, fn, tp = [confusion.get(pair, 0) for pair in ((0, 0), (0, 1), (1, 0), (1, 1))]
        test_rows = tn + fp + fn + tp
        if test_rows != test_count:
            raise AssertionError(f"Число предсказаний {test_rows} не совпало с тестом {test_count}")
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        scores = predictions.withColumn("probability_positive", vector_to_array("probability")[1])
        roc_auc = BinaryClassificationEvaluator(rawPredictionCol="probability_positive", metricName="areaUnderROC", numBins=0).evaluate(scores)
        pr_auc = BinaryClassificationEvaluator(rawPredictionCol="probability_positive", metricName="areaUnderPR", numBins=0).evaluate(scores)
        metrics = dict(
            run_id=run_id,
            training_completed=True,
            months=months,
            train_months=train_months,
            test_months=test_months,
            train_rows=train_count,
            train_positive=class_counts[1],
            train_negative=class_counts[0],
            test_rows=test_rows,
            test_positive=fn + tp,
            test_negative=tn + fp,
            overlapping_ids=overlap,
            feature_source_columns=["description"],
            tokenizer="RegexTokenizer",
            hashing_tf=dict(num_features=16384, binary=True),
            classifier="LogisticRegression with class weights",
            model_uid=model.uid,
            iterations=iterations,
            objective_history=objective_history,
            tn=tn, fp=fp, fn=fn, tp=tp,
            confusion_matrix=[[tn, fp], [fn, tp]],
            precision=precision,
            recall=recall,
            f1=f1,
            accuracy=(tp + tn) / test_rows if test_rows else 0.0,
            majority_accuracy=max(tn + fp, fn + tp) / test_rows if test_rows else 0.0,
            area_under_roc=roc_auc,
            area_under_pr=pr_auc,
        )
        dump(out / "ml_metrics.json", metrics)
        dump(out / "ml_confusion_matrix.json", {
            "labels": ["other", "mobile_development"],
            "rows_are_actual_classes": True,
            "columns_are_predicted_classes": True,
            "matrix": [[tn, fp], [fn, tp]],
            "tn": tn, "fp": fp, "fn": fn, "tp": tp,
        })

        preprocessing_path = out / "ml_preprocessing"
        model_path = out / "ml_model"
        predictions_path = out / "ml_predictions"
        preprocessing.write().overwrite().save(str(preprocessing_path))
        model.write().overwrite().save(str(model_path))
        # Persist the positive-class score as well as the hard label so AUC
        # metrics can be independently recomputed from saved predictions.
        (scores
         .select("vid", "month", "label", "probability_positive", "prediction")
         .write.mode("overwrite").parquet(str(predictions_path)))
        artifacts = {
            "run_id": run_id,
            "training_completed": True,
            "prediction_rows": test_rows,
            "feature_source_columns": ["description"],
            "directories": [_directory_manifest(path) for path in
                            (preprocessing_path, model_path, predictions_path)],
            "logs": {"path": log_path.name, "bytes": log_path.stat().st_size},
        }
        dump(out / "ml_artifacts.json", artifacts)
        _event(log_path, "metrics_computed", accuracy=metrics["accuracy"], precision=precision,
               recall=recall, f1=f1, roc_auc=roc_auc, pr_auc=pr_auc,
               confusion_matrix=metrics["confusion_matrix"])
        _event(log_path, "artifacts_saved", directories=["ml_preprocessing", "ml_model", "ml_predictions"],
               prediction_rows=test_rows)
        # Rebuild the manifest after the final log records have been written.
        artifacts["logs"]["bytes"] = log_path.stat().st_size
        dump(out / "ml_artifacts.json", artifacts)
        return metrics
    except Exception as error:
        _event(log_path, "training_failed", error=repr(error))
        raise
    finally:
        for frame in reversed(persisted):
            frame.unpersist()

