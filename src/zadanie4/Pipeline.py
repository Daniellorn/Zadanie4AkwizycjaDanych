import json
import os
import apache_beam as beam
from apache_beam.io import fileio

INPUT_PATTERN = os.path.join(os.path.abspath("Dane/SEAA2018-rev-rec-dataset/"), "*.json")
OUTPUT_PREFIX = "output/code_reviews_stats"
TOP_N = 10

PUBLIC_DOMAINS = {
    "gmail.com",
    "googlemail.com",
    "yahoo.com",
    "hotmail.com",
    "outlook.com",
    "live.com",
    "live.fr",
    "icloud.com",
    "gmx.de",
    "gmx.net",
    "web.de",
    "t-online.de",
    "protonmail.com",
    "mail.ru",
    "qq.com",
}


def format_person(person):
    if not isinstance(person, dict):
        return None
    name = (person.get("name") or "").strip()
    email = (person.get("email") or "").strip().lower()
    account_id = str(person.get("accountId") or "").strip()
    label = name or email or account_id
    if not label:
        return None
    return f"{label} <{email}>" if email else label


def parse_project_file(readable_file):
    project = os.path.splitext(os.path.basename(readable_file.metadata.path))[0]
    for review in json.loads(readable_file.read_utf8()):
        if isinstance(review, dict):
            yield (project, review)


def extract_reviewers(element):
    project, review = element
    reviewers = {
        label
        for rev in (review.get("reviewers") or [])
        if (label := format_person(rev))
    }
    for reviewer in reviewers:
        yield (project, reviewer)


def extract_owner(element):
    project, review = element
    owner = format_person(review.get("owner"))
    if owner:
        yield (project, owner)


def extract_files(element):
    project, review = element
    subproject = (review.get("subProject") or "").strip() or "(brak)"
    paths = {
        item["location"].strip()
        for item in (review.get("filePaths") or [])
        if isinstance(item, dict) and item.get("location")
    }
    for path in paths:
        yield (project, subproject, path)


def extract_reviewer_domains(element):
    project, review = element
    for rev in (review.get("reviewers") or []):
        if not isinstance(rev, dict):
            continue
        email = (rev.get("email") or "").strip().lower()
        if "@" not in email:
            continue
        domain = email.rsplit("@", 1)[1]
        if not domain or "." not in domain or domain in PUBLIC_DOMAINS:
            continue
        name = (rev.get("name") or "").strip() or email
        yield ((project, domain, email), name)


def format_project_stats(element):
    project, data = element

    top_reviewers = data["top_reviewers"][0] if data["top_reviewers"] else []
    top_owners = data["top_owners"][0] if data["top_owners"] else []

    files_per_subproject = [
        {
            "subproject": subproject,
            "top_files": [{"file": path, "changes": count} for count, path in files],
        }
        for subproject, files in sorted(data["top_files_per_subproject"], key=lambda x: x[0])
    ]

    organizations = [
        {
            "domain": domain,
            "count": len(members),
            "reviewers": members,
        }
        for domain, members in sorted(
            data["reviewer_organizations"],
            key=lambda x: (-len(x[1]), x[0]),
        )
    ]

    result = {
        "project": project,
        "top_reviewers": [
            {"reviewer": reviewer, "reviews": count} for count, reviewer in top_reviewers
        ],
        "top_owners": [
            {"owner": owner, "changes": count} for count, owner in top_owners
        ],
        "top_files_per_subproject": files_per_subproject,
        "reviewer_organizations": organizations,
    }
    return json.dumps(result, ensure_ascii=False)


def run_pipeline(input_pattern: str = INPUT_PATTERN, output_prefix: str = OUTPUT_PREFIX):
    output_dir = os.path.dirname(output_prefix)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with beam.Pipeline() as p:
        reviews = (
            p
            | "Znajdujemy pliki" >> fileio.MatchFiles(input_pattern)
            | "Czytamy dane" >> fileio.ReadMatches()
            | "Parsujemy JSON per projekt. Wyjście: (project, review)" >> beam.FlatMap(parse_project_file)
        )

        top_reviewers = (
            reviews
            | "Wyciagamy recenzentow" >> beam.FlatMap(extract_reviewers)
            | "Liczymy recenzentow. Wyjście: ((project, reviewer), count)" >> beam.combiners.Count.PerElement()
            | "Klucz projekt dla recenzentow. Wyjście: (project, (count, reviewer))" >> beam.Map(lambda kv: (kv[0][0], (kv[1], kv[0][1])))
            | "Top recenzenci" >> beam.combiners.Top.LargestPerKey(TOP_N)
        )

        top_owners = (
            reviews
            | "Wyciagamy autorow zmian" >> beam.FlatMap(extract_owner)
            | "Liczymy autorow zmian" >> beam.combiners.Count.PerElement()
            | "Klucz projekt dla autorow. Wyjście: (project, (count, owner))" >> beam.Map(lambda kv: (kv[0][0], (kv[1], kv[0][1])))
            | "Top autorzy" >> beam.combiners.Top.LargestPerKey(TOP_N)
        )

        top_files = (
            reviews
            | "Wyciagamy pliki per podprojekt. Wyjście: (project, subproject, path)" >> beam.FlatMap(extract_files)
            | "Liczymy zmiany plikow" >> beam.combiners.Count.PerElement()
            | "Klucz ((projekt, podprojekt), (count, path))" >> beam.Map(
                lambda kv: ((kv[0][0], kv[0][1]), (kv[1], kv[0][2]))
            )
            | "Top pliki per podprojekt" >> beam.combiners.Top.LargestPerKey(TOP_N)
            | "Klucz projekt dla plikow. Wyjście (project, (subproject, top_files))" >> beam.Map(lambda kv: (kv[0][0], (kv[0][1], kv[1])))
        )

        organizations = (
            reviews
            | "Wyciagamy domeny email recenzentow. Wyjście: ((project, domain, email), name)" >> beam.FlatMap(extract_reviewer_domains)
            | "Deduplikujemy recenzentow po emailu" >> beam.CombinePerKey(min)
            | "Klucz ((projekt, domena), (imię nazwisko <email>)" >> beam.Map(
                lambda kv: ((kv[0][0], kv[0][1]), f"{kv[1]} <{kv[0][2]}>")
            )
            | "Grupujemy recenzentow po domenie" >> beam.GroupByKey()
            | "Filtrujemy grupy min 2 osoby" >> beam.Filter(lambda kv: len(kv[1]) >= 2)
            | "Klucz projekt dla organizacji. Wyjście (project, (domain, members))" >> beam.Map(
                lambda kv: (kv[0][0], (kv[0][1], sorted(kv[1])))
            )
        )

        (
            {
                "top_reviewers": top_reviewers,
                "top_owners": top_owners,
                "top_files_per_subproject": top_files,
                "reviewer_organizations": organizations,
            }
            | "Laczymy wyniki per projekt" >> beam.CoGroupByKey()
            | "FormatJSON" >> beam.Map(format_project_stats)
            | "WriteOutput" >> beam.io.WriteToText(
                output_prefix,
                file_name_suffix=".jsonl",
                num_shards=1,
                shard_name_template="",
            )
        )
