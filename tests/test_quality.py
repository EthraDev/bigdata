import pandas as pd
from flows.quality import validate_df


def test_validate_df_types_and_constraints():
    df = pd.DataFrame(
        {
            "id": [1, 2, 3, "x"],
            "amount": [10.0, -5.0, 0.0, 2.5],
            "flag": ["true", "false", "yes", "no"],
        }
    )

    schema = {"id": "integer", "amount": "float", "flag": "boolean"}
    constraints = [{"column": "amount", "operator": ">", "value": 0, "message": "amount_positive"}]

    valid, invalid = validate_df(df, schema, constraints=constraints, dedup_keys=["id"])

    # Row 0 valid, row1 amount negative -> invalid; row2 amount 0 -> invalid; row3 id type error -> invalid
    assert len(valid) == 1
    assert len(invalid) == 3
    reasons = invalid["dq_reasons"].astype(str).tolist()
    assert any("amount_positive" in r for r in reasons)
    assert any("type_error:id->integer" in r for r in reasons)
