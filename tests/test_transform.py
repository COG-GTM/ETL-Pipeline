import pandas as pd

from src.transform import identify_and_remove_duplicated_data


def _df():
    return pd.DataFrame({"vin": ["A", "A", "B"], "price": [1, 1, 2]})


def test_removes_duplicates_and_returns_new_frame():
    df = _df()
    result = identify_and_remove_duplicated_data(df)
    assert result is not df
    assert list(result["vin"]) == ["A", "B"]
    assert len(df) == 3


def test_inplace_modifies_original():
    df = _df()
    result = identify_and_remove_duplicated_data(df, inplace=True)
    assert result is df
    assert len(df) == 2


def test_subset_considers_only_given_columns():
    df = pd.DataFrame({"vin": ["A", "A"], "price": [1, 2]})
    result = identify_and_remove_duplicated_data(df, subset=["vin"])
    assert len(result) == 1
    assert result.iloc[0]["price"] == 1


def test_no_duplicates_returns_copy(capsys):
    df = pd.DataFrame({"vin": ["A", "B"]})
    result = identify_and_remove_duplicated_data(df)
    assert result is not df
    assert result.equals(df)
    assert "No duplicate rows found" in capsys.readouterr().out


def test_no_duplicates_inplace_returns_same_object():
    df = pd.DataFrame({"vin": ["A", "B"]})
    assert identify_and_remove_duplicated_data(df, inplace=True) is df
