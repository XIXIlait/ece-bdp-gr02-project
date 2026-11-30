"""Refresh the generated result tables inside REPORT.md.

Only the blocks between <!-- results:NAME --> and <!-- /results --> are
replaced. The content comes from results/NAME.csv (or results/NAME.json)
and is shown through a VIEW: selected columns with readable headers, a
maximum number of rows, shortened long texts and formatted numbers. The
complete tables stay in results/. Everything else in REPORT.md, in
particular the text written by the group, is left untouched.

Usage: python3 scripts/update_report.py
"""

import csv
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "REPORT.md"
RESULTS = ROOT / "results"
YEAR = re.compile(r"year|start|decade|title|name|series|genre|page", re.I)
BLOCK = re.compile(r"(<!-- results:([\w.-]+) -->\n)(.*?)(<!-- /results -->)",
                   re.S)

VIEWS = {
    "prep_null_profile": {
        "cols": [("table", "Table"), ("column", "Column"),
                 ("null_pct", "Null %"), ("empty_pct", "Empty %"),
                 ("missing_pct", "Missing %")]},
    "prep_top5_null_columns": {
        "cols": [("table", "Table"), ("column", "Column"),
                 ("null_count", "Null values"), ("missing_pct", "Missing %")]},
    "prep_quality_issues": {
        "cols": [("table", "Table"), ("check", "Check"),
                 ("count", "Rows"), ("handling", "Handling")],
        "where": lambda r: r["count"] != "0",
        "after": "Checks with no problem found: {zero}."},
    "prep_clean_row_counts": {
        "cols": [("table", "Table"), ("rows_before", "Rows before"),
                 ("rows_after", "Rows after"),
                 ("rows_removed", "Rows removed")]},
    "explo_q1_runtime_by_genre": {
        "cols": [("genre", "Genre"), ("films", "Films"),
                 ("median", "Median (min)"), ("low_bound", "Lower bound"),
                 ("high_bound", "Upper bound"), ("longer", "Longer"),
                 ("shorter", "Shorter"), ("outlier_pct", "Outliers %")]},
    "explo_q1_most_extreme_outliers": {
        "cols": [("primaryTitle", "Movie"), ("startYear", "Year"),
                 ("genre", "Genre"), ("runtimeMinutes", "Runtime (min)"),
                 ("mean_min", "Genre mean (min)"), ("z_score", "z-score")],
        "rows": 10},
    "explo_q2_top3_genres_pivot": {
        "cols": [("startYear", "Year"), ("first", "1st"),
                 ("second", "2nd"), ("third", "3rd")]},
    "explo_q2_genre_frequency_in_top3": {
        "cols": [("genre", "Genre"), ("years_in_top3", "Years in top 3"),
                 ("years_first", "Years first")]},
    "explo_q3_top3_vs_rest_overall": {
        "cols": [("group", "Group"), ("avg_genres", "Genres"),
                 ("avg_vote_share_pct", "Share of votes %"),
                 ("avg_film_share_pct", "Share of films %"),
                 ("avg_votes_per_film", "Votes per film"),
                 ("avg_weighted_rating", "Weighted rating")]},
    "explo_q3_top3_vs_rest_by_decade": {
        "cols": [("decade", "Decade"), ("group", "Group"),
                 ("avg_vote_share_pct", "Share of votes %"),
                 ("avg_film_share_pct", "Share of films %"),
                 ("avg_weighted_rating", "Weighted rating")]},
    "explo_q4_one_hit_directors": {
        "cols": [("primaryName", "Director"), ("hit_title", "Movie >= 8.0"),
                 ("hit_year", "Year"), ("hit_rating", "Rating"),
                 ("hit_votes", "Votes"), ("other_films", "Other movies"),
                 ("other_avg_rating", "Their average")],
        "rows": 15},
    "explo_q5_series_best_early_worst_last": {
        "cols": [("series", "Series"), ("series_start", "Start"),
                 ("last_season", "Seasons"),
                 ("best_season", "Best ep. season"),
                 ("best_rating", "Best rating"),
                 ("worst_season", "Worst ep. season"),
                 ("worst_rating", "Worst rating")],
        "rows": 15},
    "explo_q6_actors_2plus_languages": {
        "cols": [("primaryName", "Actor / actress"),
                 ("languages", "Languages"),
                 ("language_list", "Language codes"),
                 ("successful_films", "Successful movies")],
        "rows": 15},
    "explo_q6_actors_3plus_languages": {
        "cols": [("primaryName", "Actor / actress"),
                 ("languages", "Languages"),
                 ("language_list", "Language codes"),
                 ("successful_films", "Successful movies")],
        "rows": 15},
    "explo_q6_language_methods_agreement": {
        "cols": [("films_with_both", "Movies with both methods"),
                 ("agreement_pct", "Same language %")]},
    "explo_q7_early_peak_actors": {
        "cols": [("primaryName", "Actor / actress"),
                 ("first_year", "First"), ("last_year", "Last"),
                 ("movies", "Movies"), ("peak_title", "Best rated movie"),
                 ("peak_year", "Year"), ("first_half", "1st half avg"),
                 ("second_half", "2nd half avg")],
        "rows": 15},
    "explo_q8_multi_talented_combinations": {
        "cols": [("combination", "Roles over the career"),
                 ("count", "People")]},
    "explo_q8_multi_vs_single_role": {"transpose": True, "labels": {
        "people": "People with both kinds of movies",
        "avg_rating_multi_role_films": "Average rating, several roles",
        "avg_rating_single_role_films": "Average rating, one role",
        "pct_people_better_in_multi_role":
            "% of people better with several roles"}},
    "explo_q8_rating_by_role_combination": {
        "cols": [("film_roles", "Roles in the same movie"),
                 ("person_film_pairs", "Person-movie pairs"),
                 ("avg_rating", "Average rating"),
                 ("avg_votes", "Average votes")]},
    "explo_q8_top_multi_talented": {
        "cols": [("primaryName", "Person"),
                 ("multi_role_films", "Movies with several roles"),
                 ("avg_rating_multi", "Average rating (several roles)"),
                 ("avg_rating_single", "Average rating (one role)")],
        "rows": 15},
    "enrichment_films_status": {
        "cols": [("status", "Status"), ("count", "Films")]},
    "enrichment_people_status": {
        "cols": [("status", "Status"), ("count", "People")]},
    "enrichment_synopsis_sections": {
        "cols": [("synopsis_section", "Wikipedia section"),
                 ("films", "Films"), ("avg_words", "Average words")]},
    "enrichment_biographies_per_film": {
        "cols": [("bios", "Biographies found"), ("count", "Films")]},
    "enrichment_sample_films": {
        "cols": [("primaryTitle", "Movie"), ("startYear", "Year"),
                 ("genre", "Genre"), ("rank", "Rank"),
                 ("source_url", "Source"),
                 ("synopsis_start", "Synopsis (start)")],
        "rows": 8, "cut": 90, "links": ["source_url"]},
    "enrichment_sample_people": {
        "cols": [("primaryName", "Person"), ("category", "Role"),
                 ("source_url", "Source"),
                 ("biography_start", "Biography (start)")],
        "rows": 8, "cut": 90, "links": ["source_url"]},
    "streaming_matches_by_type": {
        "cols": [("match_type", "Match type"), ("kind", "Kind"),
                 ("edits", "Matched edits"),
                 ("imdb_entities", "IMDb films / people")]},
    "streaming_top_matched_pages": {
        "cols": [("title", "Wikipedia page"), ("kind", "Kind"),
                 ("match_type", "Match type"), ("edits", "Edits")],
        "rows": 15},
    "streaming_matches_per_window": {
        "cols": [("window_start", "Window start (UTC)"),
                 ("match_type", "Match type"),
                 ("matched_edits", "Matched edits")]},
    "streaming_all_edits_per_window": {
        "cols": [("window_start", "Window start (UTC)"),
                 ("edits", "Edits received"),
                 ("matched_edits", "Matched edits"),
                 ("matched_pct", "Matched %"),
                 ("finalised_by_watermark", "Finalised by the watermark")]},
    "streaming_delays": {"transpose": True, "labels": {
        "matches": "Matched edits",
        "delay_p50_s": "Median delay (s)",
        "delay_p95_s": "95th percentile delay (s)",
        "delay_max_s": "Maximum delay (s)"}},
    "streaming_matches_sample": {
        "cols": [("event_time", "Event time (UTC)"),
                 ("title", "Wikipedia page"), ("kind", "Kind"),
                 ("match_type", "Match type"), ("bot", "Bot"),
                 ("size_diff", "Size change"),
                 ("delay_seconds", "Delay (s)")],
        "rows": 10},
    "open_question_summary": {"transpose": True, "labels": {
        "directors": "Directors compared",
        "avg_rating_partnership": "Average rating, partnership movies",
        "avg_rating_other_films": "Average rating, other movies",
        "avg_difference": "Average difference",
        "median_difference": "Median difference",
        "pct_directors_better_with_partner":
            "% of directors better with their partner"}},
    "open_question_difference_distribution": {
        "cols": [("difference_bin", "Difference (partnership - other)"),
                 ("count", "Directors")]},
    "open_question_by_decade": {
        "cols": [("decade", "Decade"),
                 ("partnership_avg_rating", "Partnership movies"),
                 ("other_avg_rating", "Other movies"),
                 ("difference", "Difference")]},
    "open_question_top_pairs": {
        "cols": [("director_name", "Director"), ("actor_name", "Actor"),
                 ("films_together", "Movies together"),
                 ("first_year", "From"), ("last_year", "To"),
                 ("avg_rating", "Average rating together"),
                 ("director_other_avg", "Director's other movies")],
        "rows": 15},
}

JSON_LABELS = {
    "feature_movies": "Feature-length movies",
    "rated_feature_movies": "Rated feature-length movies",
    "q1_outlier_movies": "Q1: movies with an unusual length",
    "q4_directors": "Q4: directors found",
    "q5_series": "Q5: series found",
    "q6.language_source": "Q6: source of the original language",
    "q6.actors_2plus_languages": "Q6: actors successful in 2+ languages",
    "q6.actors_3plus_languages": "Q6: actors successful in 3+ languages",
    "q6.successful_movies": "Q6: successful movies",
    "q6.successful_movies_with_language":
        "Q6: successful movies with a known language",
    "q7.actors_20y_15movies": "Q7: actors with 20+ years and 15+ movies",
    "q7.early_peak_actors": "Q7: actors with an early peak",
    "q8.multi_talented_people": "Q8: multi-talented people",
    "q8.people_with_both_multi_and_single_role_films":
        "Q8: people with both multi-role and single-role movies",
    "film_genre_year_rows": "Film / genre / year rows",
    "unique_films": "Unique films",
    "genre_year_groups": "(genre, year) groups",
    "candidate_principal_rows": "Candidate principals (film, person)",
    "unique_candidate_people": "Unique candidate people",
    "film_rows": "Film / genre / year rows",
    "films_with_synopsis": "Films with a synopsis",
    "people_rows": "Principals kept (film, person)",
    "unique_people": "Unique people kept",
    "people_with_biography": "People with a biography",
    "micro_batches": "Micro-batches",
    "input_rows": "Rows read from Kafka",
    "avg_input_rows_per_second": "Average input rows / second",
    "avg_processed_rows_per_second": "Average processed rows / second",
    "avg_trigger_execution_ms": "Average micro-batch duration (ms)",
    "edits_received": "Edits received",
    "distinct_matched_edits": "Edits matching the IMDb data",
    "watermark": "Watermark",
    "window": "Window",
    "recurring_pairs": "Recurring director / actor pairs",
    "directors_compared": "Directors compared",
}


def number(value):
    if value in ("", None):
        return ""
    try:
        if re.fullmatch(r"-?\d+", value):
            return f"{int(value):,}"
        if re.fullmatch(r"-?\d+\.\d+", value):
            f = float(value)
            if f.is_integer() and abs(f) >= 1000:
                return f"{int(f):,}"
            return f"{f:,.2f}".rstrip("0").rstrip(".")
    except ValueError:
        pass
    return value


def cell(value, cut=None, link=False):
    value = (value or "").replace("|", "/").replace("\n", " ")
    if link and value:
        return f"[link]({value})"
    if cut and len(value) > cut:
        value = value[:cut].rstrip() + "..."
    return number(value)


def table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |",
             "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(lines) + "\n"


def render_csv(name, view):
    with (RESULTS / f"{name}.csv").open(encoding="utf-8") as f:
        data = list(csv.DictReader(f))
    if view.get("transpose"):
        row = data[0]
        return table(["Metric", "Value"],
                     [[label, number(row[key])]
                      for key, label in view["labels"].items()])
    kept = [r for r in data if view.get("where", lambda r: True)(r)]
    shown = kept[:view["rows"]] if view.get("rows") else kept
    rows = [[r[c] if YEAR.search(c) else
             cell(r[c], view.get("cut"), c in view.get("links", []))
             for c, _ in view["cols"]] for r in shown]
    out = table([label for _, label in view["cols"]], rows)
    if len(kept) > len(shown):
        out += (f"\n_First {len(shown)} of {len(kept):,} rows. "
                f"Full table: [results/{name}.csv](results/{name}.csv)._\n")
    if view.get("after"):
        zero = [f"{r['check']} ({r['table']})" for r in data
                if r["count"] == "0"]
        out += "\n" + view["after"].format(zero="; ".join(zero)) + "\n"
    return out


def flatten(data, prefix=""):
    for key, value in data.items():
        if isinstance(value, dict):
            yield from flatten(value, f"{prefix}{key}.")
        else:
            yield f"{prefix}{key}", value


def render_json(name):
    data = json.loads((RESULTS / f"{name}.json").read_text(encoding="utf-8"))
    rows = [[JSON_LABELS.get(k, k), number(str(v))]
            for k, v in flatten(data) if k != "feature_movies_with_language"]
    return table(["Metric", "Value"], rows)


def render(name):
    if name in VIEWS and (RESULTS / f"{name}.csv").exists():
        return render_csv(name, VIEWS[name])
    if (RESULTS / f"{name}.json").exists():
        return render_json(name)
    if (RESULTS / f"{name}.md").exists():
        return (RESULTS / f"{name}.md").read_text(encoding="utf-8")
    return f"_Result `{name}` not generated yet._\n"


def main():
    text = REPORT.read_text(encoding="utf-8")
    count = 0

    def replace(match):
        nonlocal count
        count += 1
        return match.group(1) + "\n" + render(match.group(2)) + "\n" \
            + match.group(4)

    REPORT.write_text(BLOCK.sub(replace, text), encoding="utf-8")
    print(f"{count} result blocks refreshed in {REPORT.name}")


if __name__ == "__main__":
    main()
