from pandas import DataFrame
def get_sample_dataframe() -> DataFrame:
    data = {
        'A': [1, 2, 3],
        'B': ['x', 'y', 'z']
    }
    return DataFrame(data)