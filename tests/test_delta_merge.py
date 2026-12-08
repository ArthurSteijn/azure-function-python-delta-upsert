import polars as pl
from deltalake import DeltaTable, write_deltalake


def _read_csv(path):
    return pl.read_csv(
        path,
        has_header=True,
        separator="|",
        quote_char='"',
        infer_schema_length=10000,
        ignore_errors=True,
    )


def test_local_delta_upsert_updates_and_inserts(tmp_path):
    initial = tmp_path / "initial.csv"
    initial.write_text('CustomerID|Name\n1|"Ada"\n2|"Bea"\n', encoding="utf-8")
    target = tmp_path / "customers"

    write_deltalake(target, _read_csv(initial), mode="error")

    incoming = tmp_path / "incoming.csv"
    incoming.write_text(
        'CustomerID|Name\n1|"Ada Lovelace"\n3|"Cam"\n',
        encoding="utf-8",
    )
    source_df = _read_csv(incoming)
    primarykeys = ["CustomerID"]
    predicate = " AND ".join([f"s.{key}= t.{key}" for key in primarykeys])

    dt = DeltaTable(target)
    result = (
        dt.merge(
            source=source_df,
            predicate=predicate,
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )

    merged = pl.read_delta(target).sort("CustomerID")

    assert result["num_target_rows_updated"] == 1
    assert result["num_target_rows_inserted"] == 1
    assert merged["CustomerID"].to_list() == [1, 2, 3]
    assert merged["Name"].to_list() == ["Ada Lovelace", "Bea", "Cam"]
