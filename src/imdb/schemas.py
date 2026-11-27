"""Explicit schemas of the 7 IMDb tables.

RAW_SCHEMAS read every column as a string, so that the profiling step can
tell the IMDb null marker (\\N) apart from empty strings. TYPED_COLUMNS give
the target type of each column after cleaning; ARRAY_COLUMNS are the comma
separated lists that are split into arrays.
"""

from pyspark.sql.types import StringType, StructField, StructType

TABLE_COLUMNS = {
    "title.basics": ["tconst", "titleType", "primaryTitle", "originalTitle",
                     "isAdult", "startYear", "endYear", "runtimeMinutes",
                     "genres"],
    "title.akas": ["titleId", "ordering", "title", "region", "language",
                   "types", "attributes", "isOriginalTitle"],
    "title.crew": ["tconst", "directors", "writers"],
    "title.episode": ["tconst", "parentTconst", "seasonNumber",
                      "episodeNumber"],
    "title.principals": ["tconst", "ordering", "nconst", "category", "job",
                         "characters"],
    "title.ratings": ["tconst", "averageRating", "numVotes"],
    "name.basics": ["nconst", "primaryName", "birthYear", "deathYear",
                    "primaryProfession", "knownForTitles"],
}

RAW_SCHEMAS = {
    table: StructType([StructField(c, StringType(), True) for c in columns])
    for table, columns in TABLE_COLUMNS.items()
}

TYPED_COLUMNS = {
    "title.basics": {"isAdult": "int", "startYear": "int", "endYear": "int",
                     "runtimeMinutes": "int"},
    "title.akas": {"ordering": "int", "isOriginalTitle": "int"},
    "title.crew": {},
    "title.episode": {"seasonNumber": "int", "episodeNumber": "int"},
    "title.principals": {"ordering": "int"},
    "title.ratings": {"averageRating": "double", "numVotes": "int"},
    "name.basics": {"birthYear": "int", "deathYear": "int"},
}

ARRAY_COLUMNS = {
    "title.basics": ["genres"],
    "title.akas": ["types", "attributes"],
    "title.crew": ["directors", "writers"],
    "title.episode": [],
    "title.principals": [],
    "title.ratings": [],
    "name.basics": ["primaryProfession", "knownForTitles"],
}

PRIMARY_KEYS = {
    "title.basics": ["tconst"],
    "title.akas": ["titleId", "ordering"],
    "title.crew": ["tconst"],
    "title.episode": ["tconst"],
    "title.principals": ["tconst", "ordering"],
    "title.ratings": ["tconst"],
    "name.basics": ["nconst"],
}


def table_name(table):
    return table.replace(".", "_")
