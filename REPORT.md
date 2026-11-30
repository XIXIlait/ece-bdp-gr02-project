# IMDb Big Data Project - Report

ECE Big Data Processing, fall 2026 (Adaltas) - group gr-02.


## 1. Data preparation

### 1.1 Percentage of null, missing or empty values per column

<!-- results:prep_null_profile -->

| Table | Column | Null % | Empty % | Missing % |
|---|---|---|---|---|
| name.basics | birthYear | 95.67 | 0 | 95.67 |
| name.basics | deathYear | 98.32 | 0 | 98.32 |
| name.basics | knownForTitles | 12.13 | 0 | 12.13 |
| name.basics | nconst | 0 | 0 | 0 |
| name.basics | primaryName | 0 | 0 | 0 |
| name.basics | primaryProfession | 20.38 | 0 | 20.38 |
| title.akas | attributes | 99.48 | 0 | 99.48 |
| title.akas | isOriginalTitle | 0 | 0 | 0 |
| title.akas | language | 32.52 | 0 | 32.52 |
| title.akas | ordering | 0 | 0 | 0 |
| title.akas | region | 21.5 | 0 | 21.5 |
| title.akas | title | 0 | 0 | 0 |
| title.akas | titleId | 0 | 0 | 0 |
| title.akas | types | 66.86 | 0 | 66.86 |
| title.basics | endYear | 98.73 | 0 | 98.73 |
| title.basics | genres | 4.22 | 0 | 4.22 |
| title.basics | isAdult | 0 | 0 | 0 |
| title.basics | originalTitle | 0 | 0 | 0 |
| title.basics | primaryTitle | 0 | 0 | 0 |
| title.basics | runtimeMinutes | 62.13 | 0 | 62.13 |
| title.basics | startYear | 11.45 | 0 | 11.45 |
| title.basics | tconst | 0 | 0 | 0 |
| title.basics | titleType | 0 | 0 | 0 |
| title.crew | directors | 44.77 | 0 | 44.77 |
| title.crew | tconst | 0 | 0 | 0 |
| title.crew | writers | 49.71 | 0 | 49.71 |
| title.episode | episodeNumber | 21.25 | 0 | 21.25 |
| title.episode | parentTconst | 0 | 0 | 0 |
| title.episode | seasonNumber | 21.25 | 0 | 21.25 |
| title.episode | tconst | 0 | 0 | 0 |
| title.principals | category | 0 | 0 | 0 |
| title.principals | characters | 51.27 | 0 | 51.27 |
| title.principals | job | 80.65 | 0 | 80.65 |
| title.principals | nconst | 0 | 0 | 0 |
| title.principals | ordering | 0 | 0 | 0 |
| title.principals | tconst | 0 | 0 | 0 |
| title.ratings | averageRating | 0 | 0 | 0 |
| title.ratings | numVotes | 0 | 0 | 0 |
| title.ratings | tconst | 0 | 0 | 0 |

<!-- /results -->

### 1.2 Five columns with the highest percentage of missing values

<!-- results:prep_top5_null_columns -->

| Table | Column | Null values | Missing % |
|---|---|---|---|
| title.akas | attributes | 60,358,029 | 99.48 |
| title.basics | endYear | 12,842,073 | 98.73 |
| name.basics | deathYear | 15,581,936 | 98.32 |
| name.basics | birthYear | 15,161,099 | 95.67 |
| title.principals | job | 83,084,971 | 80.65 |

<!-- /results -->

### 1.3 Other data quality issues and how they are handled

<!-- results:prep_quality_issues -->

| Table | Check | Rows | Handling |
|---|---|---|---|
| name.basics | death year before birth year | 28 | both years set to null (we cannot know which one is wrong) |
| name.basics | age at death above 120 years | 2 | both years set to null |
| name.basics | birth year before 1000 | 34 | birth year set to null |
| title.basics | runtime of 0 minutes or less | 4 | runtime set to null |
| title.basics | runtime above 24 hours | 212 | kept (some experimental films are that long), flagged |
| title.basics | start year after 2026 (announced) | 7,268 | kept (announced titles), excluded by the year filters |
| title.episode | season or episode number of 0 or less | 7,147 | number set to null |
| title.episode | parentTconst not found in title.basics | 7 | row removed |
| title.akas | titleId not found in title.basics | 11 | row removed |
| title.principals | tconst not found in title.basics | 30 | row removed |
| title.principals | nconst not found in name.basics | 7,709 | row removed |
| title.crew | directors id not found in name.basics | 452 | id removed from the list |
| title.crew | writers id not found in name.basics | 1,190 | id removed from the list |
| name.basics | knownForTitles id not found in title.basics | 16 | id removed from the list |
| title.principals | person credited on a title released before birth | 3,100 | kept, flagged (archive footage or wrong year) |
| title.principals | person credited more than 10 years after death | 234,589 | kept, flagged (archive footage, posthumous releases) |

Checks with no problem found: non numeric value in isAdult (title.basics); non numeric value in startYear (title.basics); non numeric value in endYear (title.basics); non numeric value in runtimeMinutes (title.basics); duplicate primary key (tconst) (title.basics); non numeric value in ordering (title.akas); non numeric value in isOriginalTitle (title.akas); duplicate primary key (titleId, ordering) (title.akas); duplicate primary key (tconst) (title.crew); non numeric value in seasonNumber (title.episode); non numeric value in episodeNumber (title.episode); duplicate primary key (tconst) (title.episode); non numeric value in ordering (title.principals); duplicate primary key (tconst, ordering) (title.principals); non numeric value in averageRating (title.ratings); non numeric value in numVotes (title.ratings); duplicate primary key (tconst) (title.ratings); non numeric value in birthYear (name.basics); non numeric value in deathYear (name.basics); duplicate primary key (nconst) (name.basics); birth year after 2026 (name.basics); death year after 2026 (name.basics); end year before start year (title.basics); isAdult different from 0 and 1 (title.basics); more than 3 genres (title.basics); average rating outside [1, 10] (title.ratings); number of votes of 0 or less (title.ratings); episode that is its own parent (title.episode); tconst not found in title.basics (title.ratings); tconst not found in title.basics (title.crew); tconst not found in title.basics (title.episode).

<!-- /results -->

Rows before and after cleaning:

<!-- results:prep_clean_row_counts -->

| Table | Rows before | Rows after | Rows removed |
|---|---|---|---|
| title.basics | 13,007,323 | 13,007,323 | 0 |
| name.basics | 15,848,059 | 15,848,059 | 0 |
| title.ratings | 1,737,066 | 1,737,066 | 0 |
| title.crew | 13,007,323 | 13,007,323 | 0 |
| title.episode | 10,072,139 | 10,072,132 | 7 |
| title.akas | 60,675,948 | 60,675,937 | 11 |
| title.principals | 103,023,594 | 103,015,855 | 7,739 |

<!-- /results -->

### 1.4 Methodological explanation

Methodological Explanation : To ensure high-quality data for analysis, we implemented a multi-stage preparation pipeline. We chose to load TSV files with explicit schemas into Parquet format to optimize subsequent Spark processing by reducing I/O overhead. A critical methodological choice was our handling of missing data: we distinguished between system nulls and empty strings to separate data absence from intentional omissions. We applied a tiered cleaning strategy: records with logical impossibilities were nullified, while others  were kept to maintain the dataset's scope. We specifically chose to retain credits for individuals who were deceased at the time of production to preserve historical accuracy.

Alternatives and Trade-offs : We considered a stricter approach of dropping all rows containing anomalies or using imputation for missing values. However, we rejected these because dropping records would have resulted in significant data loss . By choosing to nullify specific fields instead of deleting entire rows, we prioritized data completeness while ensuring the dataset remains clean for analysis.

## 2. Data exploration

Dataset used by the questions:

<!-- results:explo_summary -->

| Metric | Value |
|---|---|
| Feature-length movies | 491,079 |
| Rated feature-length movies | 322,667 |
| Q1: movies with an unusual length | 24,254 |
| Q4: directors found | 167 |
| Q5: series found | 487 |
| Q6: source of the original language | wikidata |
| Q6: actors successful in 2+ languages | 1,067 |
| Q6: actors successful in 3+ languages | 137 |
| Q6: successful movies | 7,064 |
| Q6: successful movies with a known language | 6,081 |
| Q7: actors with 20+ years and 15+ movies | 10,623 |
| Q7: actors with an early peak | 4,216 |
| Q8: multi-talented people | 128,656 |
| Q8: people with both multi-role and single-role movies | 55,436 |

<!-- /results -->

### 2.1 Feature-length movies whose length is notably different from their genre

Per genre:

<!-- results:explo_q1_runtime_by_genre -->

| Genre | Films | Median (min) | Lower bound | Upper bound | Longer | Shorter | Outliers % |
|---|---|---|---|---|---|---|---|
| Drama | 197,179 | 93 | 42 | 146 | 7,726 | 28 | 3.93 |
| Documentary | 116,593 | 74 | 7.5 | 139.5 | 2,083 | 0 | 1.79 |
| Comedy | 96,886 | 91 | 52 | 132 | 4,647 | 2,642 | 7.52 |
| Romance | 42,554 | 95 | 47.5 | 147.5 | 2,012 | 186 | 5.17 |
| Action | 40,532 | 94 | 43 | 155 | 1,896 | 8 | 4.7 |
| Crime | 34,745 | 92 | 50 | 138 | 1,773 | 339 | 6.08 |
| Thriller | 34,220 | 93 | 55 | 135 | 1,741 | 798 | 7.42 |
| Horror | 30,859 | 88 | 53.5 | 121.5 | 1,334 | 1,117 | 7.94 |
| Adventure | 24,128 | 90 | 46 | 134 | 1,323 | 158 | 6.14 |
| Mystery | 16,523 | 92 | 45 | 141 | 495 | 4 | 3.02 |
| Biography | 16,153 | 88 | 16.5 | 156.5 | 325 | 0 | 2.01 |
| Family | 16,003 | 90 | 39.5 | 139.5 | 893 | 0 | 5.58 |
| Music | 14,036 | 87 | 20 | 148 | 387 | 0 | 2.76 |
| History | 13,674 | 90 | 18 | 162 | 420 | 0 | 3.07 |
| Fantasy | 12,763 | 91 | 44 | 140 | 517 | 4 | 4.08 |
| Sci-Fi | 9,851 | 90 | 47.5 | 131.5 | 416 | 174 | 5.99 |
| Musical | 8,525 | 94 | 38.5 | 154.5 | 489 | 0 | 5.74 |
| Animation | 8,389 | 81 | 30.5 | 130.5 | 225 | 0 | 2.68 |
| War | 8,056 | 92 | 42.5 | 142.5 | 358 | 1 | 4.46 |
| Sport | 6,841 | 90 | 27.5 | 143.5 | 184 | 0 | 2.69 |
| Western | 6,387 | 70 | 7.5 | 139.5 | 134 | 0 | 2.1 |
| Adult | 6,128 | 77 | 37.5 | 113.5 | 352 | 0 | 5.74 |
| News | 1,409 | 75 | 18 | 130 | 28 | 0 | 1.99 |
| Film-Noir | 879 | 82 | 41 | 121 | 3 | 0 | 0.34 |
| Reality-TV | 299 | 90 | 16 | 144 | 13 | 0 | 4.35 |
| Talk-Show | 109 | 82 | -27 | 205 | 0 | 0 | 0 |

<!-- /results -->

Most extreme movies:

<!-- results:explo_q1_most_extreme_outliers -->

| Movie | Year | Genre | Runtime (min) | Genre mean (min) | z-score |
|---|---|---|---|---|---|
| Logistics | 2012 | Documentary | 51,420 | 78 | 230.23 |
| Ambiancé | 2020 | Documentary | 43,200 | 78 | 193.37 |
| London EC1 | 2015 | Comedy | 5,460 | 93.1 | 187 |
| Hunger! | 2015 | Drama | 6,000 | 96.1 | 159.56 |
| Matrjoschka | 2006 | Drama | 5,700 | 96.1 | 151.46 |
| London EC1 | 2015 | Drama | 5,460 | 96.1 | 144.97 |
| Carnets Filmés (Liste Complète) | 2019 | Documentary | 28,643 | 78 | 128.09 |
| London EC1 | 2015 | Mystery | 5,460 | 94.4 | 106.67 |
| The Cure for Insomnia | 1987 | Music | 5,220 | 88.4 | 89.09 |
| A 2nd generation film | 2013 | Drama | 3,077 | 96.1 | 80.56 |

_First 10 of 30 rows. Full table: [results/explo_q1_most_extreme_outliers.csv](results/explo_q1_most_extreme_outliers.csv)._

<!-- /results -->

### 2.2 Top three most popular genres per year (1980-2025)

<!-- results:explo_q2_top3_genres_pivot -->

| Year | 1st | 2nd | 3rd |
|---|---|---|---|
| 1980 | Drama | Adventure | Horror |
| 1981 | Adventure | Drama | Horror |
| 1982 | Drama | Sci-Fi | Action |
| 1983 | Drama | Action | Adventure |
| 1984 | Action | Drama | Adventure |
| 1985 | Comedy | Adventure | Drama |
| 1986 | Drama | Adventure | Comedy |
| 1987 | Drama | Comedy | Action |
| 1988 | Drama | Comedy | Action |
| 1989 | Comedy | Drama | Adventure |
| 1990 | Drama | Comedy | Crime |
| 1991 | Drama | Crime | Comedy |
| 1992 | Drama | Comedy | Crime |
| 1993 | Drama | Comedy | Crime |
| 1994 | Drama | Crime | Comedy |
| 1995 | Drama | Crime | Comedy |
| 1996 | Drama | Comedy | Crime |
| 1997 | Drama | Action | Comedy |
| 1998 | Drama | Comedy | Crime |
| 1999 | Drama | Comedy | Crime |
| 2000 | Drama | Comedy | Adventure |
| 2001 | Drama | Comedy | Adventure |
| 2002 | Drama | Adventure | Action |
| 2003 | Drama | Action | Comedy |
| 2004 | Drama | Action | Comedy |
| 2005 | Drama | Comedy | Action |
| 2006 | Drama | Comedy | Thriller |
| 2007 | Drama | Comedy | Action |
| 2008 | Drama | Action | Comedy |
| 2009 | Drama | Comedy | Action |
| 2010 | Drama | Action | Adventure |
| 2011 | Drama | Action | Comedy |
| 2012 | Drama | Action | Comedy |
| 2013 | Drama | Action | Comedy |
| 2014 | Drama | Action | Adventure |
| 2015 | Drama | Action | Adventure |
| 2016 | Drama | Action | Adventure |
| 2017 | Drama | Action | Comedy |
| 2018 | Drama | Action | Adventure |
| 2019 | Drama | Action | Comedy |
| 2020 | Drama | Comedy | Action |
| 2021 | Drama | Action | Adventure |
| 2022 | Drama | Action | Comedy |
| 2023 | Drama | Action | Comedy |
| 2024 | Drama | Action | Comedy |
| 2025 | Drama | Action | Comedy |

<!-- /results -->

How often each genre is in the top three:

<!-- results:explo_q2_genre_frequency_in_top3 -->

| Genre | Years in top 3 | Years first |
|---|---|---|
| Drama | 46 | 42 |
| Comedy | 34 | 2 |
| Action | 29 | 1 |
| Adventure | 16 | 1 |
| Crime | 9 | 0 |
| Horror | 2 | 0 |
| Thriller | 1 | 0 |
| Sci-Fi | 1 | 0 |

<!-- /results -->

### 2.3 Top three genres compared with the other genres

Overall (average over the years):

<!-- results:explo_q3_top3_vs_rest_overall -->

| Group | Genres | Share of votes % | Share of films % | Votes per film | Weighted rating |
|---|---|---|---|---|---|
| top3 | 3.0 | 44.7 | 43.6 | 8,182 | 7.1 |
| rest | 20.3 | 55.3 | 56.4 | 8,164 | 6.97 |

<!-- /results -->

By decade:

<!-- results:explo_q3_top3_vs_rest_by_decade -->

| Decade | Group | Share of votes % | Share of films % | Weighted rating |
|---|---|---|---|---|
| 1980 | top3 | 45.9 | 43.6 | 7.33 |
| 1980 | rest | 54.1 | 56.5 | 7.08 |
| 1990 | top3 | 47.2 | 50.3 | 7.37 |
| 1990 | rest | 52.8 | 49.7 | 7.16 |
| 2000 | top3 | 42 | 46 | 7.05 |
| 2000 | rest | 58 | 54 | 7.02 |
| 2010 | top3 | 44.1 | 36.9 | 6.94 |
| 2010 | rest | 55.9 | 63.1 | 6.87 |
| 2020 | top3 | 44.1 | 39.7 | 6.62 |
| 2020 | rest | 55.9 | 60.3 | 6.52 |

<!-- /results -->

The year-by-year table is in `results/explo_q3_top3_vs_rest_by_year.csv`.

### 2.4 Directors with exactly one movie rated 8.0 or more and other movies averaging 6.0 or less

<!-- results:explo_q4_one_hit_directors -->

| Director | Movie >= 8.0 | Year | Rating | Votes | Other movies | Their average |
|---|---|---|---|---|---|---|
| James McTeigue | V for Vendetta | 2005 | 8.1 | 1,262,978 | 4 | 5.98 |
| Richard Marquand | Star Wars: Episode VI - Return of the Jedi | 1983 | 8.3 | 1,230,769 | 6 | 5.98 |
| M. Night Shyamalan | The Sixth Sense | 1999 | 8.2 | 1,179,975 | 15 | 5.87 |
| Richard Kelly | Donnie Darko | 2001 | 8 | 926,371 | 3 | 5.43 |
| Robert Rodriguez | Sin City | 2005 | 8 | 826,058 | 23 | 5.9 |
| Frank Miller | Sin City | 2005 | 8 | 826,058 | 2 | 5.65 |
| Martin Campbell | Casino Royale | 2006 | 8 | 761,294 | 20 | 5.63 |
| John G. Avildsen | Rocky | 1976 | 8.1 | 709,808 | 21 | 5.78 |
| Curtis Hanson | L.A. Confidential | 1997 | 8.2 | 667,400 | 15 | 6 |
| Tate Taylor | The Help | 2011 | 8.1 | 535,531 | 6 | 5.88 |
| Kirk Wise | Beauty and the Beast | 1991 | 8 | 511,900 | 3 | 5.43 |
| Garth Davis | Lion | 2016 | 8 | 270,601 | 2 | 5.65 |
| Andrew Lau | Infernal Affairs | 2002 | 8 | 140,050 | 43 | 5.72 |
| Vincent Paronnaud | Persepolis | 2007 | 8 | 107,598 | 4 | 5.83 |
| Billy Bob Thornton | Sling Blade | 1996 | 8 | 105,329 | 3 | 5.93 |

_First 15 of 167 rows. Full table: [results/explo_q4_one_hit_directors.csv](results/explo_q4_one_hit_directors.csv)._

<!-- /results -->

### 2.5 Series whose worst episode is in the last season and best episode in the first two seasons

<!-- results:explo_q5_series_best_early_worst_last -->

| Series | Start | Seasons | Best ep. season | Best rating | Worst ep. season | Worst rating |
|---|---|---|---|---|---|---|
| House of Cards | 2013 | 6 | 2 | 9.5 | 6 | 2.5 |
| Narcos | 2015 | 3 | 2 | 9.4 | 3 | 7.8 |
| The Flash | 2014 | 9 | 1 | 9.6 | 9 | 3.8 |
| You | 2018 | 5 | 2 | 9.1 | 5 | 5.3 |
| 13 Reasons Why | 2017 | 4 | 1 | 9.2 | 4 | 5.1 |
| The Umbrella Academy | 2019 | 4 | 2 | 8.9 | 4 | 4.8 |
| True Blood | 2008 | 7 | 2 | 8.8 | 7 | 5.4 |
| Heroes | 2006 | 4 | 1 | 8.9 | 4 | 6.8 |
| Jessica Jones | 2015 | 3 | 1 | 9 | 3 | 7.1 |
| Demon Slayer: Kimetsu no Yaiba | 2019 | 4 | 2 | 9.8 | 4 | 7.1 |
| One Punch Man | 2015 | 3 | 1 | 9.5 | 3 | 1.6 |
| 24 | 2001 | 8 | 1 | 9.3 | 8 | 7.6 |
| Silicon Valley | 2014 | 6 | 1 | 9.3 | 6 | 7.3 |
| Chuck | 2007 | 5 | 2 | 9.5 | 5 | 7.4 |
| Lie to Me | 2009 | 3 | 1 | 8.8 | 3 | 7 |

_First 15 of 487 rows. Full table: [results/explo_q5_series_best_early_worst_last.csv](results/explo_q5_series_best_early_worst_last.csv)._

<!-- /results -->

### 2.6 Actors and actresses successful in several languages

Two languages or more:

<!-- results:explo_q6_actors_2plus_languages -->

| Actor / actress | Languages | Language codes | Successful movies |
|---|---|---|---|
| Bruno Ganz | 5 | Swiss German, de, el, en, it | 7 |
| Prakash Raj | 4 | hi, kn, ta, te | 38 |
| Mohanlal | 4 | hi, ml, ta, te | 23 |
| Jackie Chan | 4 | Cantonese, Mandarin, Yue Chinese, en | 18 |
| Tabu | 4 | en, hi, ml, ta | 13 |
| Amrish Puri | 4 | en, hi, ml, ta | 12 |
| Ashish Vidyarthi | 4 | hi, ml, ta, te | 11 |
| Kishore Kumar G. | 4 | kn, ml, ta, te | 10 |
| Yun-Fat Chow | 4 | Cantonese, Mandarin, Putonghua, en | 10 |
| Gong Li | 4 | Cantonese, Mandarin, Putonghua, zh | 10 |
| Tinnu Anand | 4 | hi, ml, ta, te | 8 |
| Franco Nero | 4 | de, en, es, it | 7 |
| Atul Kulkarni | 4 | hi, kn, ta, te | 7 |
| Jayaram | 4 | kn, ml, ta, te | 6 |
| Leslie Cheung | 4 | Cantonese, Putonghua, en, zh | 6 |

_First 15 of 50 rows. Full table: [results/explo_q6_actors_2plus_languages.csv](results/explo_q6_actors_2plus_languages.csv)._

<!-- /results -->

Three languages or more:

<!-- results:explo_q6_actors_3plus_languages -->

| Actor / actress | Languages | Language codes | Successful movies |
|---|---|---|---|
| Bruno Ganz | 5 | Swiss German, de, el, en, it | 7 |
| Prakash Raj | 4 | hi, kn, ta, te | 38 |
| Mohanlal | 4 | hi, ml, ta, te | 23 |
| Jackie Chan | 4 | Cantonese, Mandarin, Yue Chinese, en | 18 |
| Tabu | 4 | en, hi, ml, ta | 13 |
| Amrish Puri | 4 | en, hi, ml, ta | 12 |
| Ashish Vidyarthi | 4 | hi, ml, ta, te | 11 |
| Kishore Kumar G. | 4 | kn, ml, ta, te | 10 |
| Yun-Fat Chow | 4 | Cantonese, Mandarin, Putonghua, en | 10 |
| Gong Li | 4 | Cantonese, Mandarin, Putonghua, zh | 10 |
| Tinnu Anand | 4 | hi, ml, ta, te | 8 |
| Franco Nero | 4 | de, en, es, it | 7 |
| Atul Kulkarni | 4 | hi, kn, ta, te | 7 |
| Jayaram | 4 | kn, ml, ta, te | 6 |
| Leslie Cheung | 4 | Cantonese, Putonghua, en, zh | 6 |

_First 15 of 137 rows. Full table: [results/explo_q6_actors_3plus_languages.csv](results/explo_q6_actors_3plus_languages.csv)._

<!-- /results -->

Agreement between the two ways of finding the original language (IMDb akas heuristic vs Wikidata):

<!-- results:explo_q6_language_methods_agreement -->

| Movies with both methods | Same language % |
|---|---|
| 38,264 | 77.6 |

<!-- /results -->

### 2.7 Actors and actresses whose movies peaked early in their career

<!-- results:explo_q7_early_peak_actors -->

| Actor / actress | First | Last | Movies | Best rated movie | Year | 1st half avg | 2nd half avg |
|---|---|---|---|---|---|---|---|
| Veronica Lake | 1941 | 1970 | 20 | Sullivan's Travels | 1941 | 6.42 | 2.5 |
| Mahesh Anand | 1988 | 2019 | 33 | Abhimanyu | 1991 | 5.47 | 1.9 |
| Robert Woods | 1966 | 2016 | 22 | My Name Is Pecos | 1966 | 5.12 | 1.7 |
| Artur Rolén | 1918 | 1967 | 20 | The Outlaw and His Wife | 1918 | 7.2 | 3.85 |
| Aleksey Batalov | 1954 | 2007 | 16 | The Cranes Are Flying | 1957 | 7.35 | 4.05 |
| Ken Maynard | 1931 | 1970 | 19 | Harmony Trail | 1944 | 5.97 | 2.7 |
| Norman Wisdom | 1953 | 2002 | 18 | A Stitch in Time | 1963 | 6.31 | 3.2 |
| Saroja Devi B. | 1958 | 2023 | 16 | Babruvahana | 1977 | 7.98 | 5.07 |
| Tuncay Akça | 1975 | 2018 | 19 | The Chaos Class Failed the Class | 1975 | 6.73 | 3.9 |
| Coşkun Göğen | 1975 | 2022 | 23 | Arkadasim | 1982 | 5.46 | 2.67 |
| Akbar Abdi | 1987 | 2023 | 40 | Mother | 1990 | 6.46 | 3.69 |
| Reza Naji | 1997 | 2025 | 18 | Children of Heaven | 1997 | 7.28 | 4.52 |
| Caroline Munro | 1972 | 2020 | 19 | The Spy Who Loved Me | 1977 | 5.58 | 2.83 |
| Ari Lehman | 1978 | 2026 | 17 | Manny's Orphans | 1978 | 6.4 | 3.66 |
| Dev Anand | 1951 | 2003 | 42 | Guide | 1965 | 7.11 | 4.43 |

_First 15 of 50 rows. Full table: [results/explo_q7_early_peak_actors.csv](results/explo_q7_early_peak_actors.csv)._

<!-- /results -->

### 2.8 Multi-talented film professionals

Role combinations:

<!-- results:explo_q8_multi_talented_combinations -->

| Roles over the career | People |
|---|---|
| director + writer | 74,029 |
| actor + director + writer | 26,856 |
| actor + writer | 21,719 |
| actor + director | 6,052 |

<!-- /results -->

Rating of the films where a person has several roles vs a single role:

<!-- results:explo_q8_multi_vs_single_role -->

| Metric | Value |
|---|---|
| People with both kinds of movies | 55,436 |
| Average rating, several roles | 6.03 |
| Average rating, one role | 5.98 |
| % of people better with several roles | 50.6 |

<!-- /results -->

<!-- results:explo_q8_rating_by_role_combination -->

| Roles in the same movie | Person-movie pairs | Average rating | Average votes |
|---|---|---|---|
| single role | 468,216 | 5.94 | 10,076 |
| director + writer | 178,541 | 6.15 | 3,778 |
| actor + director + writer | 23,347 | 5.95 | 1,922 |
| actor + writer | 22,334 | 5.87 | 4,031 |
| actor + director | 6,833 | 5.91 | 2,869 |

<!-- /results -->

Most frequent multi-role professionals (films with 10,000 votes or more):

<!-- results:explo_q8_top_multi_talented -->

| Person | Movies with several roles | Average rating (several roles) | Average rating (one role) |
|---|---|---|---|
| Woody Allen | 54 | 6.89 | 5.95 |
| Clint Eastwood | 26 | 6.89 | 6.84 |
| Sylvester Stallone | 21 | 6.49 | 5.55 |
| Ethan Coen | 21 | 7.13 | 6.19 |
| Joel Coen | 20 | 7.31 | 6.3 |
| Adam Sandler | 18 | 5.52 | 6.2 |
| Billy Wilder | 17 | 7.69 | 6.61 |
| Luc Besson | 17 | 6.63 | 6 |
| Akira Kurosawa | 17 | 8.04 | 7.06 |
| Roman Polanski | 17 | 7.21 | 6.22 |
| Robert Rodriguez | 16 | 5.93 | 5.69 |
| Ingmar Bergman | 16 | 7.87 | 6.53 |
| Werner Herzog | 16 | 7.26 | 6.42 |
| Richard Linklater | 16 | 7.16 | 6.61 |
| Oliver Stone | 15 | 7.03 | 6.33 |

_First 15 of 30 rows. Full table: [results/explo_q8_top_multi_talented.csv](results/explo_q8_top_multi_talented.csv)._

<!-- /results -->

### 2.9 Methodological explanation

Methodological Explanation Our exploration phase aimed to identify patterns in popularity, career trajectories, and creative roles using a consistent set of definitions.

Q1 (Outliers): We used the Interquartile Range (IQR) method per genre rather than a global standard deviation. This was chosen because movie ratings vary significantly by genre; a global threshold would fail to identify genre-specific anomalies. We found 24,254 anomalous films using this method.
Q2 (Popularity): Popularity was measured by the total sum of votes per genre/year. We chose votes over average ratings because a high average with very few votes can skew results; votes provide a more reliable proxy for public reach. Drama led this metric for 42 years.
Q3 (Concentration): We compared the top 3 titles against the rest of the dataset. This highlights the "winner-take-all" nature of the industry, where the top 3 films accounted for 44.7% of all votes.
Q4 (One-hit Wonders): We identified directors with exactly one film  8.0 and at least two others 6.0. This helps distinguish between consistent quality and "lucky" outliers.

Q5 (Series Quality): We analyzed series with 3 seasons, identifying cases where the worst episode appeared in the final season while the best was in the first two. This reveals "quality decay" in long-running productions.
Q6 (Language): Since IMDb lacks a reliable "original language" field, we used Wikidata. We excluded multi-language films to ensure a cleaner comparison of primary cultural origins, achieving 77.6% agreement with IMDb's internal methods.
Q7 (Career Peaks): We looked for careers 20 years where the peak occurred in the first half. This helps identify "early-career" successes versus late-career renaissances.
Q8 (Multi-role Comparison): We compared individuals against their own historical data (multi-role vs. mono-role) rather than a global average. This isolates the effect of a person's own versatility on their average rating.

## 3. Data enrichment

Selection (top 10 films per genre and year, 1980-2025, and up to 6 candidate principals per film, of which 3 are kept):

<!-- results:enrichment_selection -->

| Metric | Value |
|---|---|
| Film / genre / year rows | 9,090 |
| Unique films | 6,160 |
| (genre, year) groups | 979 |
| Candidate principals (film, person) | 36,934 |
| Unique candidate people | 22,227 |

<!-- /results -->

Result of the collection:

<!-- results:enrichment_summary -->

| Metric | Value |
|---|---|
| Film / genre / year rows | 9,090 |
| Unique films | 6,160 |
| Films with a synopsis | 5,831 |
| Principals kept (film, person) | 18,479 |
| Unique people kept | 10,522 |
| People with a biography | 8,954 |

<!-- /results -->

Films by status:

<!-- results:enrichment_films_status -->

| Status | Films |
|---|---|
| ok | 5,352 |
| no_plot_section_lead_used | 479 |
| no_english_wikipedia_article | 217 |
| no_wikidata_item | 112 |

<!-- /results -->

Wikipedia section used as synopsis:

<!-- results:enrichment_synopsis_sections -->

| Wikipedia section | Films | Average words |
|---|---|---|
| Plot | 4,858 | 558 |
| lead | 479 | 95 |
| Synopsis | 351 | 288 |
| Summary | 54 | 258 |
| Premise | 48 | 74 |
| Plot summary | 32 | 363 |
| Plot synopsis | 4 | 425 |
| Story | 3 | 630 |
| Storyline | 2 | 243 |

<!-- /results -->

People by status:

<!-- results:enrichment_people_status -->

| Status | People |
|---|---|
| ok | 8,954 |
| no_wikidata_item | 1,083 |
| no_english_wikipedia_article | 484 |
| wikipedia_page_missing | 1 |

<!-- /results -->

Number of biographies found per film:

<!-- results:enrichment_biographies_per_film -->

| Biographies found | Films |
|---|---|
| 0 | 203 |
| 1 | 306 |
| 2 | 392 |
| 3 | 5,259 |

<!-- /results -->

Samples (the full enriched tables are in `data/enrichment/films_enriched` and `data/enrichment/people_enriched`):

<!-- results:enrichment_sample_films -->

| Movie | Year | Genre | Rank | Source | Synopsis (start) |
|---|---|---|---|---|---|
| Demon Slayer: Kimetsu No Yaiba Infinity Castle | 2025 | Action | 1 | [link](https://en.wikipedia.org/wiki/Demon_Slayer:_Kimetsu_no_Yaiba_%E2%80%93_The_Movie:_Infinity_Castle) | After recovering from Kagaya Ubuyashiki's trap and subduing Tamayo, Muzan Kibutsuji retreats into his dimensional stronghold, the Infinity Castle, and traps the... |
| Chainsaw Man - The Movie: Reze Arc | 2025 | Action | 2 | [link](https://en.wikipedia.org/wiki/Chainsaw_Man_%E2%80%93_The_Movie:_Reze_Arc) | Following Katana Man's defeat, Public Safety division leader Makima assigns the fanatical Shark Fiend Beam as temporary partner to the devil hunter Denji (Chain... |
| Dhurandhar | 2025 | Action | 3 | [link](https://en.wikipedia.org/wiki/Dhurandhar) | On 30 December 1999, Minister of External Affairs Devavrat Kapoor and Ajay Sanyal, Director of the Intelligence Bureau negotiate with terrorist Zahoor Mistry to... |
| Kantara: A Legend - Chapter 1 | 2025 | Action | 4 | [link](https://en.wikipedia.org/wiki/Kantara:_Chapter_1) | Set during the reign of the Kadamba dynasty in ancient coastal Karnataka, the story explores the mythical origins of the sacred traditions and divine guardians ... |
| Ne Zha 2 | 2025 | Action | 5 | [link](https://en.wikipedia.org/wiki/Ne_Zha_2) | After Ne Zha and Ao Bing are struck by godly lightning together, their bodies are destroyed. To prevent their souls from dying, Master Taiyi Zhenren exhausts hi... |
| How to Train Your Dragon | 2025 | Action | 6 | [link](https://en.wikipedia.org/wiki/How_to_Train_Your_Dragon_(2025_film)) | Dragons frequently attack the Viking village of Berk, stealing livestock and endangering villagers. Hiccup Horrendous Haddock III, the 16-year-old outcast son o... |
| Baahubali: The Epic | 2025 | Action | 7 | [link](https://en.wikipedia.org/wiki/Baahubali:_The_Epic) | In the beginning, injured Rajmata Sivagami Devi flees to the Amburi Village with a baby. She successfully kills the two armed soldiers sent to kill her, but dro... |
| Lokah Chapter One: Chandra | 2025 | Action | 9 | [link](https://en.wikipedia.org/wiki/Lokah_Chapter_1:_Chandra) | In a war-torn city, Chandra fights a female assassin sent by Ishtar and escapes from a ruined building. In the present, Chandra is summoned from Sweden to Banga... |

_First 8 of 15 rows. Full table: [results/enrichment_sample_films.csv](results/enrichment_sample_films.csv)._

<!-- /results -->

<!-- results:enrichment_sample_people -->

| Person | Role | Source | Biography (start) |
|---|---|---|---|
| 'Country' Winston Marshall | self | [link](https://en.wikipedia.org/wiki/Winston_Marshall) | Winston Aubrey Aladar Marshall (born 20 December 1987) is an English podcaster, and musician. He is the former banjoist and lead guitarist of the folk rock band... |
| 'University' Jeevan | actor | [link](https://en.wikipedia.org/wiki/Jeevan_(Tamil_actor)) | Jeevan (born Vijayabaskar Rangaraj) is an Indian actor in the Tamil film industry. He first appeared in the film University (2002). However, this was followed b... |
| 'Weird Al' Yankovic | actor | [link](https://en.wikipedia.org/wiki/%22Weird_Al%22_Yankovic) | Alfred Matthew "Weird Al" Yankovic (born October 23, 1959) is an American musician. Yankovic is known for writing and performing comedy songs that often parody ... |
| 9m88 | actress | [link](https://en.wikipedia.org/wiki/9m88) | Joanne Tang Yu-chi (Chinese: 湯毓綺; pinyin: Tāng Yùqǐ; born November 20, 1990), better known by her stage name 9m88, is a Taiwanese singer, songwriter, and actres... |
| A-Trak | self | [link](https://en.wikipedia.org/wiki/A-Trak) | Alain Macklovitch (born March 30, 1982), known professionally as A-Trak, is a Canadian DJ, record producer, and record executive. He came to prominence in 1997 ... |
| A.B. Quintanilla | self | [link](https://en.wikipedia.org/wiki/A.B._Quintanilla) | Abraham Isaac "A.B." Quintanilla III (born December 13, 1963) is an American record producer, songwriter, and musician. Dubbed the "King of Cumbia" for his infl... |
| A.J. Cook | actress | [link](https://en.wikipedia.org/wiki/A._J._Cook) | Andrea Joy Cook (born July 22, 1978) is a Canadian actress. She is best known for her role as Supervisory Special Agent Jennifer "JJ" Jareau on the CBS crime dr... |
| A.T.M. Shamsuzzaman | actor | [link](https://en.wikipedia.org/wiki/A._T._M._Shamsuzzaman) | Abu Taher Mohammad Shamsuzzaman (Bengali: আবু তাহের মোহাম্মদ শামসুজ্জ়ামান; 10 September 1941 – 20 February 2021) was a Bangladeshi film and television actor, d... |

_First 8 of 15 rows. Full table: [results/enrichment_sample_people.csv](results/enrichment_sample_people.csv)._

<!-- /results -->

### 3.1 Methodological explanation

Methodological Explanation For data enrichment, we prioritized human-written content from Wikipedia via Wikidata. We used a weighted rating formula to select the top 10 films per genre/year. This method was chosen because it balances the raw score with the number of votes, preventing low-vote outliers from dominating the selection. We used Wikidata as an intermediary to fetch English Wikipedia articles, which avoids the homonym issues common when searching by title alone. To ensure "politeness" and reliability, we implemented a scraper with an identifiable User-Agent, a 0.2s delay between requests, and a retry mechanism with exponential backoff. The process is generalized via batch processing and a cache to ensure it can scale to the entire database.

Alternatives and Trade-offs: We considered scraping HTML directly or using the TMDb API. We chose the Wikidata/Wikipedia route because it provides higher-quality, human-curated summaries and biographies. The trade-off is a slower collection speed compared to a direct API, but the resulting data (95% success rate for summaries) is much more descriptive for our needs.

## 4. Streaming data processing

Streaming metrics of the test run:

<!-- results:streaming_metrics -->

| Metric | Value |
|---|---|
| Micro-batches | 123 |
| Rows read from Kafka | 1,602 |
| Average input rows / second | 1.31 |
| Average processed rows / second | 17.96 |
| Average micro-batch duration (ms) | 727 |
| Edits received | 1,602 |
| Edits matching the IMDb data | 29 |
| Watermark | 10 minutes |
| Window | 5 minutes |

<!-- /results -->

Matched edits by match type:

<!-- results:streaming_matches_by_type -->

| Match type | Kind | Matched edits | IMDb films / people |
|---|---|---|---|
| exact | film | 4 | 4 |
| exact | person | 6 | 5 |
| name | film | 16 | 15 |
| name | person | 10 | 9 |

<!-- /results -->

Most edited matched pages:

<!-- results:streaming_top_matched_pages -->

| Wikipedia page | Kind | Match type | Edits |
|---|---|---|---|
| 1917 | film | name | 2 |
| Asim Azhar | person | name | 2 |
| John Hargreaves (actor) | person | exact | 2 |
| A Christmas Carol (1984 film) | film | name | 1 |
| Alexander Skarsgård | person | name | 1 |
| Bill Noble | person | name | 1 |
| Carly Rae Jepsen | person | name | 1 |
| Donnie Dunagan | person | name | 1 |
| Frank Finlay | person | name | 1 |
| Frank Finlay | person | exact | 1 |
| Hiroki Yasumoto | person | name | 1 |
| Hiroki Yasumoto | person | exact | 1 |
| Isle of Dogs (film) | film | exact | 1 |
| Isle of Dogs (film) | film | name | 1 |
| Jade | film | name | 1 |

_First 15 of 25 rows. Full table: [results/streaming_top_matched_pages.csv](results/streaming_top_matched_pages.csv)._

<!-- /results -->

Matched edits per 5-minute window:

<!-- results:streaming_matches_per_window -->

| Window start (UTC) | Match type | Matched edits |
|---|---|---|
| 2026-11-28 11:05:00 | exact | 1 |
| 2026-11-28 11:05:00 | name | 3 |
| 2026-11-28 11:10:00 | exact | 2 |
| 2026-11-28 11:10:00 | name | 8 |
| 2026-11-28 11:15:00 | exact | 4 |
| 2026-11-28 11:15:00 | name | 9 |
| 2026-11-28 11:20:00 | exact | 3 |
| 2026-11-28 11:20:00 | name | 6 |

<!-- /results -->

All English Wikipedia article edits per 5-minute window: final count, matched edits, and whether the streaming aggregation had already finalised the window (watermark of 10 minutes) when the run stopped:

<!-- results:streaming_all_edits_per_window -->

| Window start (UTC) | Edits received | Matched edits | Matched % | Finalised by the watermark |
|---|---|---|---|---|
| 2026-11-28 11:00:00 | 5 | 0 | 0 | True |
| 2026-11-28 11:05:00 | 368 | 3 | 0.82 | True |
| 2026-11-28 11:10:00 | 415 | 8 | 1.93 | False |
| 2026-11-28 11:15:00 | 420 | 10 | 2.38 | False |
| 2026-11-28 11:20:00 | 394 | 8 | 2.03 | False |

<!-- /results -->

Delay between the edit (event time) and its arrival in Kafka:

<!-- results:streaming_delays -->

| Metric | Value |
|---|---|
| Matched edits | 36 |
| Median delay (s) | 3 |
| 95th percentile delay (s) | 13 |
| Maximum delay (s) | 14 |

<!-- /results -->

Sample of matched edits:

<!-- results:streaming_matches_sample -->

| Event time (UTC) | Wikipedia page | Kind | Match type | Bot | Size change | Delay (s) |
|---|---|---|---|---|---|---|
| 2026-11-28 11:05:31 | The Beatles | person | exact | False | 19 | 13 |
| 2026-11-28 11:05:31 | The Beatles | person | name | False | 19 | 13 |
| 2026-11-28 11:09:12 | Asim Azhar | person | name | False | 235 | 4 |
| 2026-11-28 11:09:17 | 1917 | film | name | False | -67 | 4 |
| 2026-11-28 11:10:48 | Frank Finlay | person | exact | False | -19 | 3 |
| 2026-11-28 11:10:48 | Frank Finlay | person | name | False | -19 | 3 |
| 2026-11-28 11:10:58 | The Transformers: The Movie | film | exact | False | 9 | 3 |
| 2026-11-28 11:10:58 | The Transformers: The Movie | film | name | False | 9 | 3 |
| 2026-11-28 11:11:22 | We Bury the Dead | film | name | False | -161 | 2 |
| 2026-11-28 11:11:23 | The Runaways | film | name | False | -8 | 3 |

_First 10 of 25 rows. Full table: [results/streaming_matches_sample.csv](results/streaming_matches_sample.csv)._

<!-- /results -->

### 4.1 Methodological explanation

Methodological Explanation We designed a Spark Structured Streaming job to ingest Wikipedia recentchange events via Kafka. The methodology involves a dual-matching strategy: 1) Exact matches against titles found during the enrichment phase, and 2) Name-based matches for high-vote films (10,000 votes). For name matches, we implemented a "parenthesis rule" to filter out false positives like "Salt (rapper)" being confused with the movie Salt. We opted for a join with a static reference table (122,639 keys) rather than querying a live database for every event to minimize latency and maximize throughput.

Alternatives and Trade-offs: A purely "exact match" system would have been faster and safer but would have missed many relevant updates (low recall). Our hybrid approach accepts a slight risk of lower precision to significantly increase the number of captured relevant events.
### 4.2 Late arriving data

Methodological Explanation To handle late-arriving data, we grouped events by their actual event time (the timestamp of the Wikipedia edit) rather than the processing time. We implemented a 10-minute watermark (withWatermark("event_time", "10 minutes")) with 5-minute windows in append mode. This ensures that a window is only finalized and its state released once the watermark has passed. The 10-minute threshold was chosen as a safety margin to account for potential network lags or Kafka partitions delays, as our measured median latency was only 3 seconds.

Alternatives and Trade-offs: We could have used a shorter watermark (1 minute), but this would risk dropping valid data during minor network spikes. Conversely, a much longer watermark (1 hour) would increase memory usage as the system would need to keep more window states open simultaneously. The append mode was chosen over complete to ensure the system can handle continuous streams without needing to re-process the entire history.

## 5. Open question

Question: Do recurring director/actor duos make better films? Interest: This question explores the impact of artistic synergy and professional trust on film quality, seeking to understand if "creative chemistry" translates into higher ratings. Data Used: We joined title.basics, title.ratings, title.crew, and title.principals to identify duos who worked together on at least 3 long-form movies.

Conclusions: Our analysis shows that films made by recurring duos perform better in 67.4% of cases. The average rating for duo films was 6.57 compared to 6.36 for non-duo films. We observed a significant "synergy effect" in the 1980s (an increase of +0.40 in median rating), which appears to have diminished by the 2020s. Notable examples of successful long-term partnerships include Kurosawa/Mifune (16 films) and Ford/Wayne (14 films).

Methodological Explanation: To isolate the effect of the "duo" itself, we compared each director's duo films against their own other films (at least 2 others). This controls for the "good director" bias, where a talented director would score highly regardless of their partner.

Alternatives and Trade-offs: We considered comparing all films globally, but that would have conflated director talent with duo synergy. We also considered weighting by votes, but to keep the analysis focused on quality, we relied on the weighted rating. A limitation of this study is that correlation does not imply causality; a director might only re-hire an actor because their previous collaboration was a commercial success.
Results:

<!-- results:open_question_counts -->

| Metric | Value |
|---|---|
| feature_films | 49,561 |
| Recurring director / actor pairs | 2,304 |
| Directors compared | 950 |

<!-- /results -->

<!-- results:open_question_summary -->

| Metric | Value |
|---|---|
| Directors compared | 950 |
| Average rating, partnership movies | 6.57 |
| Average rating, other movies | 6.36 |
| Average difference | 0.21 |
| Median difference | 0.18 |
| % of directors better with their partner | 67.4 |

<!-- /results -->

Distribution of the difference (partnership films minus other films) per director:

<!-- results:open_question_difference_distribution -->

| Difference (partnership - other) | Directors |
|---|---|
| a) -1 or less | 26 |
| b) -1 to -0.25 | 139 |
| c) -0.25 to +0.25 | 364 |
| d) +0.25 to +1 | 351 |
| e) +1 or more | 70 |

<!-- /results -->

By decade:

<!-- results:open_question_by_decade -->

| Decade | Partnership movies | Other movies | Difference |
|---|---|---|---|
| 1930 | 6.91 | 6.86 | 0.04 |
| 1940 | 6.89 | 6.82 | 0.07 |
| 1950 | 6.9 | 6.75 | 0.14 |
| 1960 | 6.84 | 6.57 | 0.27 |
| 1970 | 6.84 | 6.52 | 0.32 |
| 1980 | 6.72 | 6.33 | 0.4 |
| 1990 | 6.82 | 6.49 | 0.33 |
| 2000 | 6.67 | 6.36 | 0.31 |
| 2010 | 6.23 | 6.13 | 0.11 |
| 2020 | 6.02 | 6.02 | 0 |

<!-- /results -->

Most frequent partnerships:

<!-- results:open_question_top_pairs -->

| Director | Actor | Movies together | From | To | Average rating together | Director's other movies |
|---|---|---|---|---|---|---|
| Kartal Tibet | Kemal Sunal | 26 | 1976 | 1990 | 6.9 | 3.97 |
| Gerald Thomas | Kenneth Williams | 23 | 1958 | 1978 | 6.11 |  |
| Gerald Thomas | Sidney James | 21 | 1960 | 1974 | 6.27 |  |
| Akira Kurosawa | Toshirō Mifune | 16 | 1948 | 1965 | 7.81 | 7.47 |
| David Dhawan | Govinda | 16 | 1990 | 2009 | 6 | 5.53 |
| Priyadarshan | Mohanlal | 15 | 1985 | 2021 | 7.51 | 6.93 |
| John Ford | John Wayne | 14 | 1939 | 1963 | 7.25 | 6.69 |
| Erik Balling | Morten Grunwald | 14 | 1967 | 1981 | 6.94 | 6.75 |
| Erik Balling | Poul Bundgaard | 14 | 1967 | 1981 | 6.94 | 6.75 |
| Erik Balling | Ove Sprogøe | 13 | 1968 | 1981 | 6.93 | 6.75 |
| Terence Fisher | Peter Cushing | 13 | 1957 | 1974 | 6.48 | 6.28 |
| Gerald Thomas | Charles Hawtrey | 13 | 1958 | 1972 | 6.25 |  |
| Neri Parenti | Paolo Villaggio | 13 | 1980 | 1996 | 5.98 |  |
| Jean Girault | Louis de Funès | 12 | 1963 | 1982 | 6.6 |  |
| Rohit Shetty | Ajay Devgn | 12 | 2003 | 2024 | 5.77 | 5.7 |

_First 15 of 30 rows. Full table: [results/open_question_top_pairs.csv](results/open_question_top_pairs.csv)._

<!-- /results -->

