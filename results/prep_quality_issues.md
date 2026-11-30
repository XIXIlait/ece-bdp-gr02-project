| check                                            | table            |   count |      rows |    pct | handling                                                   |
|:-------------------------------------------------|:-----------------|--------:|----------:|-------:|:-----------------------------------------------------------|
| non numeric value in isAdult                     | title.basics     |       0 |  13007323 | 0      | value set to null                                          |
| non numeric value in startYear                   | title.basics     |       0 |  13007323 | 0      | value set to null                                          |
| non numeric value in endYear                     | title.basics     |       0 |  13007323 | 0      | value set to null                                          |
| non numeric value in runtimeMinutes              | title.basics     |       0 |  13007323 | 0      | value set to null                                          |
| duplicate primary key (tconst)                   | title.basics     |       0 |  13007323 | 0      | duplicates removed (first row kept)                        |
| non numeric value in ordering                    | title.akas       |       0 |  60675948 | 0      | value set to null                                          |
| non numeric value in isOriginalTitle             | title.akas       |       0 |  60675948 | 0      | value set to null                                          |
| duplicate primary key (titleId, ordering)        | title.akas       |       0 |  60675948 | 0      | duplicates removed (first row kept)                        |
| duplicate primary key (tconst)                   | title.crew       |       0 |  13007323 | 0      | duplicates removed (first row kept)                        |
| non numeric value in seasonNumber                | title.episode    |       0 |  10072139 | 0      | value set to null                                          |
| non numeric value in episodeNumber               | title.episode    |       0 |  10072139 | 0      | value set to null                                          |
| duplicate primary key (tconst)                   | title.episode    |       0 |  10072139 | 0      | duplicates removed (first row kept)                        |
| non numeric value in ordering                    | title.principals |       0 | 103023594 | 0      | value set to null                                          |
| duplicate primary key (tconst, ordering)         | title.principals |       0 | 103023594 | 0      | duplicates removed (first row kept)                        |
| non numeric value in averageRating               | title.ratings    |       0 |   1737066 | 0      | value set to null                                          |
| non numeric value in numVotes                    | title.ratings    |       0 |   1737066 | 0      | value set to null                                          |
| duplicate primary key (tconst)                   | title.ratings    |       0 |   1737066 | 0      | duplicates removed (first row kept)                        |
| non numeric value in birthYear                   | name.basics      |       0 |  15848059 | 0      | value set to null                                          |
| non numeric value in deathYear                   | name.basics      |       0 |  15848059 | 0      | value set to null                                          |
| duplicate primary key (nconst)                   | name.basics      |       0 |  15848059 | 0      | duplicates removed (first row kept)                        |
| death year before birth year                     | name.basics      |      28 |  15848059 | 0.0002 | both years set to null (we cannot know which one is wrong) |
| birth year after 2026                            | name.basics      |       0 |  15848059 | 0      | birth year set to null                                     |
| death year after 2026                            | name.basics      |       0 |  15848059 | 0      | death year set to null                                     |
| age at death above 120 years                     | name.basics      |       2 |  15848059 | 0      | both years set to null                                     |
| birth year before 1000                           | name.basics      |      34 |  15848059 | 0.0002 | birth year set to null                                     |
| end year before start year                       | title.basics     |       0 |  13007323 | 0      | end year set to null                                       |
| runtime of 0 minutes or less                     | title.basics     |       4 |  13007323 | 0      | runtime set to null                                        |
| runtime above 24 hours                           | title.basics     |     212 |  13007323 | 0.0016 | kept (some experimental films are that long), flagged      |
| isAdult different from 0 and 1                   | title.basics     |       0 |  13007323 | 0      | value set to null                                          |
| more than 3 genres                               | title.basics     |       0 |  13007323 | 0      | kept                                                       |
| start year after 2026 (announced)                | title.basics     |    7268 |  13007323 | 0.0559 | kept (announced titles), excluded by the year filters      |
| average rating outside [1, 10]                   | title.ratings    |       0 |   1737066 | 0      | row removed                                                |
| number of votes of 0 or less                     | title.ratings    |       0 |   1737066 | 0      | row removed                                                |
| episode that is its own parent                   | title.episode    |       0 |  10072139 | 0      | row removed                                                |
| season or episode number of 0 or less            | title.episode    |    7147 |  10072139 | 0.071  | number set to null                                         |
| tconst not found in title.basics                 | title.ratings    |       0 |   1737066 | 0      | row removed                                                |
| tconst not found in title.basics                 | title.crew       |       0 |  13007323 | 0      | row removed                                                |
| tconst not found in title.basics                 | title.episode    |       0 |  10072139 | 0      | row removed                                                |
| parentTconst not found in title.basics           | title.episode    |       7 |  10072139 | 0.0001 | row removed                                                |
| titleId not found in title.basics                | title.akas       |      11 |  60675948 | 0      | row removed                                                |
| tconst not found in title.basics                 | title.principals |      30 | 103023594 | 0      | row removed                                                |
| nconst not found in name.basics                  | title.principals |    7709 | 103023594 | 0.0075 | row removed                                                |
| directors id not found in name.basics            | title.crew       |     452 |  13007323 | 0.0035 | id removed from the list                                   |
| writers id not found in name.basics              | title.crew       |    1190 |  13007323 | 0.0091 | id removed from the list                                   |
| knownForTitles id not found in title.basics      | name.basics      |      16 |  15848059 | 0.0001 | id removed from the list                                   |
| person credited on a title released before birth | title.principals |    3100 | 103023594 | 0.003  | kept, flagged (archive footage or wrong year)              |
| person credited more than 10 years after death   | title.principals |  234589 | 103023594 | 0.2277 | kept, flagged (archive footage, posthumous releases)       |
