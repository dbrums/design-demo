from hashlib import md5

import pandas as pd


def model(dbt, session) -> pd.DataFrame:
    dimensions = ["activity_date", "zone", "testing_window"]
    activities = dbt.ref("rpt_activities").select(*dimensions, "score").df()
    summary = activities.groupby(dimensions, as_index=False).agg(
        activity_count=("score", "size"),
        average_score=("score", "mean"),
    )
    summary["activity_score_summary_pk"] = [
        md5(
            f"{day:%Y-%m-%d}|{zone}|{window}".encode(), usedforsecurity=False
        ).hexdigest()
        for day, zone, window in summary[dimensions].itertuples(index=False, name=None)
    ]
    return summary
