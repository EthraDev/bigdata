from pathlib import Path
import pandas as pd


def validate_dataframe(
    df,
    schema,
    constraints=None,
    dedup_keys=None
):
    """
    Sépare un DataFrame en données valides et invalides.
    Les lignes invalides contiennent une colonne 'dq_reason'.
    """

    df = df.copy()
    reasons = [""] * len(df)

    # 1. Vérification des types
    for col, expected_type in schema.items():

        if col not in df.columns:
            for i in range(len(reasons)):
                reasons[i] += f"missing_column:{col};"
            continue

        for i, value in df[col].items():

            if pd.isna(value):
                continue

            try:
                if expected_type == "integer":
                    int(value)

                elif expected_type == "float":
                    float(value)

                elif expected_type == "datetime":
                    pd.to_datetime(value)

                elif expected_type == "boolean":
                    if str(value).lower() not in [
                        "true", "false", "1", "0", "yes", "no", "y", "n"
                    ]:
                        raise ValueError

            except Exception:
                reasons[i] += f"type_error:{col}->{expected_type};"

    if constraints:
        for rule in constraints:
            col = rule["column"]
            op = rule["operator"]
            val = rule.get("value")
            msg = rule.get("message", f"constraint:{col}{op}{val}")

            for i, row in df.iterrows():
                try:
                    if op == "not_null" and pd.isna(row[col]):
                        reasons[i] += f"{msg};"

                    elif op == ">" and not row[col] > val:
                        reasons[i] += f"{msg};"

                    elif op == ">=" and not row[col] >= val:
                        reasons[i] += f"{msg};"

                    elif op == "<" and not row[col] < val:
                        reasons[i] += f"{msg};"

                    elif op == "<=" and not row[col] <= val:
                        reasons[i] += f"{msg};"

                    elif op == "==" and not row[col] == val:
                        reasons[i] += f"{msg};"

                    elif op == "in" and row[col] not in val:
                        reasons[i] += f"{msg};"

                except Exception:
                    reasons[i] += f"{msg};"

    if dedup_keys:
        duplicated = df.duplicated(subset=dedup_keys, keep="first")
        for i in df.index[duplicated]:
            reasons[i] += f"duplicate_on:{','.join(dedup_keys)};"

    df["dq_reason"] = reasons

    valid_df = df[df["dq_reason"] == ""].drop(columns="dq_reason")
    invalid_df = df[df["dq_reason"] != ""]

    return valid_df, invalid_df


def validate_csv(
    csv_path,
    schema,
    constraints=None,
    dedup_keys=None,
    output_dir="data/quality"
):
    """
    Valide un CSV et écrit deux fichiers :
    - *_valid.csv
    - *_invalid.csv
    """

    csv_path = Path(csv_path)
    df = pd.read_csv(csv_path)

    valid_df, invalid_df = validate_dataframe(
        df,
        schema,
        constraints=constraints,
        dedup_keys=dedup_keys
    )

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    valid_path = output_dir / f"{csv_path.stem}_valid.csv"
    invalid_path = output_dir / f"{csv_path.stem}_invalid.csv"

    valid_df.to_csv(valid_path, index=False)
    invalid_df.to_csv(invalid_path, index=False)

    return {
        "valid": str(valid_path),
        "invalid": str(invalid_path)
    }
