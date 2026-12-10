from hashlib import md5

import pandas as pd


def model(dbt, session) -> pd.DataFrame:
    dbt.config(materialized="table")

    weaknesses = dbt.ref("stg_weakness").df()
    weaknesses["abstraction"] = (
        weaknesses["abstraction"].astype("string").fillna("Unknown")
    )

    summary = (
        weaknesses.groupby("abstraction", as_index=False)
        .agg(weakness_count=("id", "nunique"))
        .sort_values("abstraction")
        .reset_index(drop=True)
    )
    summary["weakness_count"] = summary["weakness_count"].astype("int64")
    summary["abstraction_pk"] = (
        summary["abstraction"]
        .map(
            lambda value: md5(value.encode("utf-8"), usedforsecurity=False).hexdigest()
        )
        .astype("string")
    )
    return summary
