"""Construction des pipelines MLlib à partir des seules variables autorisées R3.3."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler

from machine_learning.features.build_features import NUMERIC_FEATURES, CATEGORICAL_FEATURES


def build_pipeline(algorithm, quick=False, seed=42, max_depth=None, num_trees=None, max_iter=None):
    """Chaque appel construit des estimateurs neufs ; fit doit recevoir uniquement train."""
    algorithm = algorithm.lower()
    if algorithm not in ("logistic_regression", "random_forest", "gbt"):
        raise ValueError(f"Algorithme inconnu : {algorithm}")
    depth = max_depth if max_depth is not None else (2 if quick else 4)
    trees = num_trees if num_trees is not None else (3 if quick else 12)
    iterations = max_iter if max_iter is not None else (3 if quick else (30 if algorithm == "logistic_regression" else 8))
    if depth < 1 or trees < 1 or iterations < 1:
        raise ValueError("Les hyperparamètres doivent être strictement positifs")
    imputed = [f"_imputed_{name}" for name in NUMERIC_FEATURES]
    indexed = [f"_indexed_{name}" for name in CATEGORICAL_FEATURES]
    encoded = [f"_encoded_{name}" for name in CATEGORICAL_FEATURES]
    stages = [
        Imputer(inputCols=NUMERIC_FEATURES, outputCols=imputed, strategy="mean"),
        StringIndexer(inputCols=CATEGORICAL_FEATURES, outputCols=indexed, handleInvalid="keep", stringOrderType="alphabetAsc"),
        OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep", dropLast=False),
        VectorAssembler(inputCols=imputed + encoded, outputCol="_assembled_features", handleInvalid="error"),
    ]
    if algorithm == "logistic_regression":
        stages.append(StandardScaler(inputCol="_assembled_features", outputCol="features", withMean=False, withStd=True))
        classifier = LogisticRegression(featuresCol="features", labelCol="label", maxIter=iterations,
                                        regParam=0.01, elasticNetParam=0.0, standardization=False)
    else:
        # Une copie explicite du vecteur évite toute normalisation des arbres.
        stages[-1] = VectorAssembler(inputCols=imputed + encoded, outputCol="features", handleInvalid="error")
        if algorithm == "random_forest":
            classifier = RandomForestClassifier(featuresCol="features", labelCol="label", seed=seed,
                                                maxDepth=depth, numTrees=trees, maxBins=64)
        else:
            classifier = GBTClassifier(featuresCol="features", labelCol="label", seed=seed,
                                       maxDepth=depth, maxIter=iterations, maxBins=64)
    return Pipeline(stages=stages + [classifier])
