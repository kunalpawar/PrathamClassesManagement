from __future__ import annotations

import random
from typing import Any, Callable, Dict, Optional

import numpy as np
import pandas as pd

try:
    from pyspark.sql import SparkSession
except ImportError:  # type: ignore
    SparkSession = None  # type: ignore


class GeneticTransformation:
    """A simple genetic-inspired transformation for DataFrame rows."""

    def __init__(
        self,
        selectors: Optional[Dict[str, Callable[[Any], float]]] = None,
        mutation_rate: float = 0.2,
        population_size: int = 6,
        generations: int = 4,
    ) -> None:
        self.selectors = selectors or {}
        self.mutation_rate = mutation_rate
        self.population_size = population_size
        self.generations = generations

    def _score(self, row: pd.Series) -> float:
        score = 0.0
        for column, fn in self.selectors.items():
            if column in row and pd.notna(row[column]):
                score += fn(row[column])
        return score

    def _mutate(self, row: pd.Series) -> pd.Series:
        mutated = row.copy()
        for col in row.index:
            value = row[col]
            if isinstance(value, (int, float)) and random.random() < self.mutation_rate:
                delta = float(np.random.normal(scale=max(abs(value), 1.0) * 0.1))
                mutated[col] = value + delta
        return mutated

    def _crossover(self, parent_a: pd.Series, parent_b: pd.Series) -> pd.Series:
        child = parent_a.copy()
        for col in parent_a.index:
            if random.random() < 0.5:
                child[col] = parent_b[col]
        return child

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df

        population = [row for _, row in df.iterrows()]
        if len(population) < 2:
            return df

        for generation in range(self.generations):
            scored = sorted(population, key=self._score, reverse=True)
            survivors = scored[: max(2, int(len(scored) / 2))]
            children = []
            while len(children) + len(survivors) < self.population_size:
                parents = random.sample(survivors, 2)
                offspring = self._crossover(parents[0], parents[1])
                children.append(self._mutate(offspring))
            population = survivors + children

        best = sorted(population, key=self._score, reverse=True)
        transformed = pd.DataFrame(best[: len(df)]).reset_index(drop=True)
        return transformed


def inject_transformation(
    spark: "SparkSession",
    source_table: str,
    target_table: str,
    selectors: Optional[Dict[str, Callable[[Any], float]]] = None,
    mutation_rate: float = 0.2,
    population_size: int = 6,
    generations: int = 4,
) -> None:
    """Read a Spark table, apply the genetic transformation, and write the result as a new table."""
    if SparkSession is None:
        raise ImportError("pyspark is required to inject the transformation in Databricks.")

    df = spark.table(source_table).toPandas()
    transformer = GeneticTransformation(
        selectors=selectors,
        mutation_rate=mutation_rate,
        population_size=population_size,
        generations=generations,
    )
    transformed_df = transformer.transform(df)

    spark.createDataFrame(transformed_df).write.mode("overwrite").saveAsTable(target_table)
