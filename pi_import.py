#!/usr/bin/env python3
"""
Philosopher's Index (EBSCO) Import Pipeline

Imports book review metadata from PI CSV exports into the PhilReviews database.
Designed to be resumable — state is tracked in a pi_staging SQLite table.

Stages:
  --ingest   Load CSVs into staging table (dedup by accession number)
  --match    Match staging rows against existing DB reviews
  --resolve  Resolve DOIs via Crossref and insert new reviews
  --classify Run subfield classification on new entries

Usage:
  python pi_import.py --ingest /path/to/*.csv
  python pi_import.py --match
  python pi_import.py --resolve
  python pi_import.py --classify
"""

import argparse
import csv
import difflib
import glob
import os
import re
import unicodedata
import sqlite3
import sys
import time
from datetime import datetime

import requests
from dotenv import load_dotenv

load_dotenv()

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reviews.db")

# ---------------------------------------------------------------------------
# Journal name normalization: PI name → DB publication_source name
# Only entries where the names differ need to be listed.
# Exact matches (e.g. "Analysis" → "Analysis") are handled automatically.
# ---------------------------------------------------------------------------

PI_JOURNAL_MAP = {
    # 1995-2002 exports (added 2026-12-23), matched to our names by ISSN
    # its name until 1994; the journal files every volume as Philosophy in Review
    "Canadian Philosophical Reviews": "Philosophy in Review",
    'Foro Interno: Anuario de Teoría Política': 'Foro Interno',
    'Instantes y Azares Escrituras nietzscheanas': 'Instantes y Azares: Escrituras Nietzscheanas',
    'SATS: Nordic Journal of Philosophy(Subtitle changed to Northern European Journal of Philosophy)': 'SATS - Northern European Journal of Philosophy',
    'Carmina Philosophiae: Journal of the International Boethius Society': 'Carmina Philosophiae',
    'Cognitio: Revista de Filosofia': 'Cognitio - Revista de Filosofia',
    'Enfoques: Revista de la Universidad Adventista del Plata': 'Enfoques (15146006)',
    'Florida Philosophical Review: The Journal of the Florida Philosophical Association': 'Florida Philosophical Review',
    'Sztuka i Filozofia/Art and Philosophy': 'Art & Philosophy / Sztuka i Filozofia',
    'Heythrop Journal: A Bimonthly Review of Philosophy and Theology': 'The Heythrop Journal',
    'Philosophy East and West: A Quarterly of Comparative Philosophy': 'Philosophy East and West',
    'Minds and Machines: Journal for Artificial Intelligence, Philosophy, and Cognitive Science': 'Minds and Machines',
    'Ethics and Medicine: An International Journal of Bioethics': 'Ethics & Medicine: An International Journal of Bioethics',
    'The Transactions of the Charles S Peirce Society: A Quarterly Journal in American Philosophy': 'Transactions of the Charles S. Peirce Society',
    'Asian Philosophy: An International Journal of the Philosophical Traditions of the East': 'Asian Philosophy',
    'Paideia: Revista de Filosofía y Didáctica Filosófica': 'Paideía',
    'Méthexis: Revista Internacional de Filosofia Antigua (International Journal for Ancient Philosophy)': 'Methexis',
    'The Hastings Center Report': 'Hastings Center Report',
    'Thémata Revista de Filosofía': 'Thémata: Revista de Filosofía',
    'Utilitas: A Journal of Utilitarian Studies': 'Utilitas',
    'Tijdschrift voor Filosofie: Leuven Journal of Philosophy': 'Tijdschrift voor Filosofie',
    'Zygon: Journal of Religion and Science': 'Zygon: Journal of Religion & Science',
    'Magyar Filozófiai Szemle': 'Hungarian Philosophical Review / Magyar Filozofiai Szemle',
    'Daimon: Revista de Filosofía': 'Daimon',
    'Hypatia: A Journal of Feminist Philosophy': 'Hypatia',
    'Argumentos de Razón Técnica: Revista española de Ciencia, Tecnología y Sociedad, y Filosofía de la Tecnología (A Spanish Journal on Science, Technology and Society, and Philosophy of Technology)': 'Argumentos de Razan Tecnica',
    'Studia Philosophica: Jahrbuch der Schweizerischen Philosophischen Gesellschaft': 'Studia Philosophica',
    'Phronesis: A Journal for Ancient Philosophy': 'Phronesis',
    'Clio: A Journal of Literature, History, and the Philosophy of History': 'Clio (0884-2043)',
    'Vivarium: A Journal for Medieval and Early-Modern Philosophy and Intellectual Life': 'Vivarium',
    'Russell: The Journal of the Bertrand Russell Studies': 'Russell: The Journal of Bertrand Russell Studies',
    'Contrastes: Revista Internacional de Filosofía': 'Contrastes: Revista Internacional de Filosofia',
    'History and Theory: Studies in the Philosophy of History': 'History & Theory',
    'Brentano Studien: Internationales Jahrbuch der Franz Brentano Forschung': 'Brentano Studien',
    'Iyyun: The Jerusalem Philosophical Quarterly': 'Iyyun: The Jerusalem Philosophical Quarterly / עיון: רבעון פילוסופי',
    'Laguna Revista de Filosofía': 'Laguna: Revista de Filosofía',
    'Manuscrito: Revista Internacional de Filosofia': 'Manuscrito',
    'Philosophia Reformata: International Philosophical Journal of Christianity, Science, and Society': 'Philosophia Reformata',
    'Diotima: Review of Philosophical Research': 'Diotima: Revue de Recherche Philosophique',
    'Philo: A Journal of Philosophy': 'Philo',
    'Praxis Filosofica': 'Praxis Filosófica',
    'Ratio: An International Journal of Analytic Philosophy': 'Ratio',
    'Logos Anales del Seminario de Metafísica': 'Logos: Anales del Seminario de Metafísica (1575-6866)',
    'Pensamiento: Revista de Investigación e Información Filosofíca': 'Pensamiento',
    'Social Theory and Practice: An International and Interdisciplinary Journal of Social Philosophy': 'Social Theory and Practice',
    'LOGOS Revista de Filosofía': 'Logos: Revista de Filosofía',
    'Theoria: A Swedish Journal of Philosophy': 'Theoria',
    'Prilozi za Istrazivanje Hrvatske Filozofske Bastine': 'Prilozi za Istraživanje Hrvatske Filozofske Baštine',
    'Analytica': 'Analytica: Revista de Filosofia',
    'Trans/Form/Ação Revista de Filosofia da UNESP': 'Trans/Form/Ação',
    'Bigaku: The Japanese Journal of Aesthetics': 'BIGAKU: The Japanese Journal of Aesthetics in Western Language',
    'Ratio Juris: An International Journal of Jurisprudence and Philosophy of Law': 'Ratio Juris',
    'Journal of Religion': 'The Journal of Religion',
    'Sartre Studies International: An Interdisciplinary Journal of Existentialism and Contemporary Culture': 'Sartre Studies International',
    'South Pacific Journal of Philosophy and Culture': 'South Pacific Journal of Philosophy & Culture',
    'American Philosophical Association Newsletters: Feminism and Philosophy': 'APA Newsletters',
    # Subtitle stripping
    "Acta Analytica: International Periodical for Philosophy in the Analytical Tradition": "Acta Analytica",
    "Constellations: An International Journal of Critical and Democratic Theory": "Constellations",
    "Dao: A Journal of Comparative Philosophy": "Dao",
    "Dialectica: International Journal of Philosophy of Knowledge": "Dialectica",
    "Environmental Ethics: An Interdisciplinary Journal Dedicated to the Philosophical Aspects of Environmental Problems": "Environmental Ethics",
    "Environmental Philosophy: The Journal of the International Association for Environmental Philosophy": "Environmental Philosophy",
    "Erkenntnis: An International Journal of Analytic Philosophy": "Erkenntnis",
    "Ethical Perspectives: Journal of the European Ethics Network": "Ethical Perspectives",
    "Faith and Philosophy: Journal of the Society of Christian Philosophers": "Faith and Philosophy",
    "Filosofia Theoretica: Journal of African Philosophy, Culture and Religions": "Filosofia Theoretica",
    "Grazer Philosophische Studien: Internationale Zeitschrift für Analytische Philosophie": "Grazer Philosophische Studien",
    "Human Studies: A Journal for Philosophy and the Social Sciences": "Human Studies",
    "Inquiry: An Interdisciplinary Journal of Philosophy": "Inquiry",
    "Journal of Medical Ethics: The Journal of the Institute of Medical Ethics": "Journal of Medical Ethics",
    "Journal of Speculative Philosophy: A Quarterly Journal of History, Criticism, and Imagination": "The Journal of Speculative Philosophy",
    "Jurisprudence: An International Journal of Legal and Political Thought": "Jurisprudence",
    "Medicine, Health Care and Philosophy: A European Journal": "Medicine, Health Care and Philosophy",
    "Metascience: An International Review Journal for the History, Philosophy and Social Studies of Science": "Metascience",
    "Political Theory: An International Journal of Political Philosophy": "Political Theory",
    "Reason Papers: A Journal of Interdisciplinary Normative Studies": "Reason Papers",
    "Religious Studies: An International Journal for the Philosophy of Religion": "Religious Studies",
    "Sophia: International Journal for Philosophy of Religion, Metaphysical Theology and Ethics": "Sophia",
    "Studia Leibnitiana: Zeitschrift fuer Geschichte der Philosophie und der Wissenschaften": "Studia Leibnitiana",
    "Studia Logica: An International Journal for Symbolic Logic": "Studia Logica",
    "Synthese: An International Journal for Epistemology, Methodology and Philosophy of Science": "Synthese",
    "The Review of Metaphysics: A Philosophical Quarterly": "The Review of Metaphysics",
    "Theoretical Medicine and Bioethics: Philosophy of Medical Research and Practice": "Theoretical Medicine and Bioethics",
    "Topoi: An International Review of Philosophy": "Topoi",
    "Philosophy: The Journal of the Royal Institute of Philosophy": "Philosophy",
    # Subtitled names first seen in the November 2026 export
    "Mind: A Quarterly Review of Philosophy": "Mind",
    "Ethics: An International Journal of Social, Political, and Legal Philosophy": "Ethics",
    "Journal of Moral Philosophy: An International Journal of Moral, Political and Legal Philosophy": "Journal of Moral Philosophy",
    "Kant-Studien: Philosophische Zeitschrift der Kant-Gesellschaft": "Kant-Studien",
    "Medicina y ética: Revista internacional de bioética, deontología y ética médica": "Medicina y Ética",
    "Journal for General Philosophy of Science (Zeitschrift für allgemeine Wissenschaftstheorie)": "Journal for General Philosophy of Science",
    "Ethical Theory and Moral Practice: An International Forum": "Ethical Theory and Moral Practice",
    "European Journal for Philosophy of Religion: Journal of the Central European Society for Philosophy of Religion": "European Journal for Philosophy of Religion / Verein zur Forderung der Fachzeitschrift",
    "The Journal of Moral Education": "Journal of Moral Education",
    "Polis: The Journal of the Society for the Study of Greek Political Thought": "Polis: The Journal of the Society for Greek Political Thought",
    "Espíritu: Cuadernos del Instituto Filosófico de Balmesiana": "Espíritu",
    "Alpha Omega: Rivista di Filosofia e Teologia dell'Ateneo Pontificio Regina Apostolorum": "Alpha Omega",
    "Quién Revista de filosofía personalista": "Quién. Revista de filosofía Personalista",
    "Medicina e Morale: Rivista internazionale di Bioetica": "Medicina e Morale",
    "Law and Philosophy: An International Journal for Jurisprudence and Legal Philosophy": "Law and Philosophy",
    "Comprendre: Revista Catalana de Filosofia": "Comprendre: Revista Catalana de Filosofía",
    "Tábano Revista de filosofía": "Tábano",
    "Ethics and Behavior": "Ethics & Behavior",
    "Method: Journal of Lonergan Studies (New Series)": "Method: Journal of Lonergan Studies",
    "Journal of East-West Thought": "Journal of East-West Thought (JET)",
    "Elenchos: Rivista di studi sul pensiero antico": "Elenchos: Rivista di Studi sul Pensiero Antico",

    # & vs "and"
    "American Journal of Theology and Philosophy": "American Journal of Theology & Philosophy",
    "Arabic Sciences & Philosophy": "Arabic Sciences and Philosophy",
    "Biology & Philosophy": "Biology and Philosophy",
    "Business and Professional Ethics Journal": "Business & Professional Ethics Journal",
    "Critical Review of International Social & Political Philosophy": "Critical Review of International Social and Political Philosophy",
    "Economics & Philosophy": "Economics and Philosophy",
    "Educational Philosophy & Theory": "Educational Philosophy and Theory",
    "Ethical Theory & Moral Practice": "Ethical Theory and Moral Practice",
    "History & Philosophy of Logic": "History and Philosophy of Logic",
    "History of Philosophy & Logical Analysis": "History of Philosophy and Logical Analysis",
    "Law & Philosophy": "Law and Philosophy",
    "Mind and Language": "Mind & Language",
    "Minds & Machines": "Minds and Machines",
    "Philosophy & Phenomenological Research": "Philosophy and Phenomenological Research",
    "Philosophy East & West: A Quarterly of Comparative Philosophy": "Philosophy East and West",
    "Philosophy and Rhetoric": "Philosophy & Rhetoric",
    "Philosophy and Social Criticism": "Philosophy & Social Criticism",
    "Science & Engineering Ethics": "Science and Engineering Ethics",
    "Social Theory & Practice": "Social Theory and Practice",
    "Studies in Philosophy & Education": "Studies in Philosophy and Education",

    # "The" prefix differences
    "British Journal for the Philosophy of Science": "The British Journal for the Philosophy of Science",
    "British Journal of Aesthetics": "The British Journal of Aesthetics",
    "Heythrop Journal": "The Heythrop Journal",
    "Journal of Aesthetics & Art Criticism": "The Journal of Aesthetics and Art Criticism",
    "Journal of Ethics": "The Journal of Ethics",
    "Journal of Philosophy": "The Journal of Philosophy",
    "Journal of Religious Ethics": "The Journal of Religious Ethics",
    "Philosophical Forum": "The Philosophical Forum",
    "Philosophical Quarterly": "The Philosophical Quarterly",
    "Thomist: A Speculative Quarterly Review": "The Thomist: A Speculative Quarterly Review",

    # Parenthetical/ISSN removal
    "Mind (0026-4423)": "Mind",

    # Subtitle + prefix combos
    "Canadian Journal of Law and Jurisprudence: An International Journal of Legal Thought": "The Canadian Journal of Law and Jurisprudence",
    "Dialogue: Canadian Philosophical Review": "Dialogue",
    "HOPOS: The International Society for the History of Philosophy of Science": "HOPOS: The Journal of the International Society for the History of Philosophy of Science",
    "Iyyun: Journal of Philosophy": "Iyyun: The Jerusalem Philosophical Quarterly / עיון: רבעון פילוסופי",

    # Philosophia variants — map the Israel-based quarterly (most reviews); others stay as-is
    "Philosophia: Philosophical Quarterly of Israel": "Philosophia",

    # Theoria — the social/political theory one matches our DB
    "Theoria: A Journal of Social and Political Theory": "Theoria",

    # Res Publica — the legal/social philosophy one matches our DB
    "Res Publica: A Journal of Legal and Social Philosophy": "Res Publica",

    # WRONG MATCHES to exclude — these are different journals:
    # "Inquiry: Critical Thinking across the Disciplines" is NOT our "Inquiry"
    # "Journal of Philosophy: A Cross-Disciplinary Inquiry" is NOT "The Journal of Philosophy"
    # "Philosophical Review (1015-8995)" is NOT "The Philosophical Review"
    # "philoSOPHIA: A Journal of Continental Feminism" is NOT "Philosophia"
    # "Dialogue: Journal of Phi Sigma Tau" is NOT our "Dialogue" (Canadian Phil Review)
    # These are handled by NOT including them in the map, so they stay as-is.

    # Erkenntnis alternate subtitle
    "Erkenntnis: An International Journal of Scientific Philosophy": "Erkenntnis",
}

# Journals from PI that are definitely NOT the same as our DB journals
# even though normalization would make them look alike.
PI_JOURNAL_EXCLUDE_MAP = {
    "Inquiry: Critical Thinking across the Disciplines",
    "Journal of Philosophy: A Cross-Disciplinary Inquiry",
    "Philosophical Review (1015-8995)",
    "philoSOPHIA: A Journal of Continental Feminism",
    "Dialogue: Journal of Phi Sigma Tau",
    "Philosophia: Anuario de Filosofía",
    "Philosophia: International Journal of Philosophy",
    "Philosophia: Yearbook of the Research Center for Greek Philosophy at the Academy of Athens",
    "Theoria: A Swedish Journal of Philosophy",
    "Theoria: Revista de Teoria, Historia y Fundamentos de la Ciencia",
    "Res Publica: Revista de Historia de las Ideas Políticas",
}


def get_conn():
    return sqlite3.connect(DB_PATH)


def normalize_journal(raw_name: str) -> str:
    """Map a PI journal name to its DB equivalent, or return as-is."""
    name = raw_name.strip()
    if name in PI_JOURNAL_MAP:
        return PI_JOURNAL_MAP[name]
    return name


def normalize_title_for_match(title: str) -> str:
    """Normalize a book title for fuzzy matching."""
    t = title.lower().strip()
    # Remove common subtitle separators and everything after
    # (but keep it for storage — only strip for matching)
    t = re.sub(r'<[^>]+>', '', t)  # strip HTML tags
    t = re.sub(r'[^a-z0-9 ]', '', t)
    t = re.sub(r'\s+', ' ', t).strip()
    return t


def parse_contributors(contributors: str):
    """
    Parse PI contributors field into book author(s) and reviewer.

    Format: "BookAuthor1, First ; [BookAuthor2, First ;] Reviewer, First"
    Last entry = reviewer, all others = book author(s).
    Single entry = book author only (reviewer unknown).

    Returns: (book_author_first, book_author_last, reviewer_first, reviewer_last)
    """
    if not contributors or not contributors.strip():
        return ('', '', '', '')

    parts = [p.strip() for p in contributors.split(' ; ')]

    if len(parts) == 1:
        # Single contributor = book author, no reviewer
        first, last = _parse_name(parts[0])
        return (first, last, '', '')

    # Last entry = reviewer
    reviewer_first, reviewer_last = _parse_name(parts[-1])

    # First entry = primary book author (we only store one in the DB)
    author_first, author_last = _parse_name(parts[0])

    return (author_first, author_last, reviewer_first, reviewer_last)


def _parse_name(name_str: str):
    """Parse 'Last, First' into (first, last). Handle edge cases."""
    name_str = name_str.strip()
    if not name_str:
        return ('', '')

    if ',' in name_str:
        parts = name_str.split(',', 1)
        last = parts[0].strip()
        first = parts[1].strip() if len(parts) > 1 else ''
        return (first, last)

    # No comma — might be a single name or "First Last"
    words = name_str.split()
    if len(words) == 1:
        return ('', words[0])
    # Assume last word is the last name
    return (' '.join(words[:-1]), words[-1])


def parse_date(date_str: str) -> str:
    """Parse YYYYMMDD → YYYY-MM-DD."""
    date_str = date_str.strip()
    if len(date_str) == 8 and date_str.isdigit():
        return f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}"
    if len(date_str) == 6 and date_str.isdigit():
        return f"{date_str[:4]}-{date_str[4:6]}-01"
    if len(date_str) == 4 and date_str.isdigit():
        return f"{date_str}-01-01"
    return date_str


def parse_pages(page_str: str) -> str:
    """Clean page number string."""
    return page_str.strip() if page_str else ''


# ---------------------------------------------------------------------------
# Staging table management
# ---------------------------------------------------------------------------

_STAGING_SCHEMA = """
CREATE TABLE IF NOT EXISTS pi_staging (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    an TEXT UNIQUE,
    book_title TEXT,
    book_author_first TEXT,
    book_author_last TEXT,
    reviewer_first TEXT,
    reviewer_last TEXT,
    journal_name TEXT,
    journal_name_raw TEXT,
    issn TEXT,
    isbn TEXT,
    pub_date TEXT,
    volume TEXT,
    issue TEXT,
    page_start TEXT,
    page_end TEXT,
    publisher TEXT,
    plink TEXT,
    status TEXT DEFAULT 'pending',
    match_id INTEGER,
    doi_resolved TEXT,
    review_url_resolved TEXT
);
CREATE INDEX IF NOT EXISTS idx_pi_status ON pi_staging(status);
CREATE INDEX IF NOT EXISTS idx_pi_journal ON pi_staging(journal_name);
CREATE INDEX IF NOT EXISTS idx_pi_review_url ON pi_staging(review_url_resolved);
"""


def init_staging(conn):
    """Create the pi_staging table if it doesn't exist."""
    conn.executescript(_STAGING_SCHEMA)


# ---------------------------------------------------------------------------
# Stage 1: Ingest
# ---------------------------------------------------------------------------

def stage_ingest(csv_paths: list[str]):
    """Load PI CSV files into the staging table."""
    conn = get_conn()
    init_staging(conn)

    # Count existing staging rows
    existing = conn.execute("SELECT COUNT(*) FROM pi_staging").fetchone()[0]
    print(f"Existing staging rows: {existing}")

    total_read = 0
    total_inserted = 0
    total_skipped = 0

    for csv_path in csv_paths:
        if not os.path.exists(csv_path):
            print(f"  SKIP: {csv_path} not found")
            continue

        print(f"  Loading {os.path.basename(csv_path)}...")
        rows_in_file = 0
        inserted_from_file = 0

        with open(csv_path, encoding='utf-8-sig') as f:
            reader = csv.DictReader(f)
            if not reader.fieldnames or 'an' not in reader.fieldnames:
                print(f"    SKIP: missing 'an' column")
                continue

            batch = []
            for row in reader:
                rows_in_file += 1
                an = row.get('an', '').strip()
                if not an:
                    continue

                title = row.get('title', '').strip()
                if not title:
                    continue

                contributors = row.get('contributors', '').strip()
                author_first, author_last, rev_first, rev_last = parse_contributors(contributors)

                raw_journal = row.get('source', '').strip()
                journal = normalize_journal(raw_journal)
                pub_date = parse_date(row.get('publicationDate', ''))
                issn = row.get('issns', '').strip()
                isbn = row.get('isbns', '').strip()
                volume = row.get('volume', '').strip()
                issue = row.get('issue', '').strip()
                page_start = parse_pages(row.get('pageStart', ''))
                page_end = parse_pages(row.get('pageEnd', ''))
                publisher = row.get('publisher', '').strip()
                plink = row.get('plink', '').strip()

                batch.append((
                    an, title, author_first, author_last,
                    rev_first, rev_last, journal, raw_journal,
                    issn, isbn, pub_date, volume, issue,
                    page_start, page_end, publisher, plink,
                ))

                if len(batch) >= 1000:
                    ins = _insert_staging_batch(conn, batch)
                    inserted_from_file += ins
                    batch = []

            if batch:
                ins = _insert_staging_batch(conn, batch)
                inserted_from_file += ins

        total_read += rows_in_file
        total_inserted += inserted_from_file
        skipped = rows_in_file - inserted_from_file
        total_skipped += skipped
        print(f"    {rows_in_file} rows read, {inserted_from_file} inserted, {skipped} skipped (dupes)")

    conn.commit()
    conn.close()

    final_count = _count_staging()
    print(f"\nIngest complete: {total_read} rows read, {total_inserted} new, {total_skipped} skipped")
    print(f"Total staging rows: {final_count}")

    # Print status breakdown
    _print_status_counts()


def _insert_staging_batch(conn, batch):
    """Insert a batch of rows, ignoring duplicate ANs. Returns count inserted."""
    cursor = conn.executemany(
        """INSERT OR IGNORE INTO pi_staging
           (an, book_title, book_author_first, book_author_last,
            reviewer_first, reviewer_last, journal_name, journal_name_raw,
            issn, isbn, pub_date, volume, issue,
            page_start, page_end, publisher, plink)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        batch,
    )
    return cursor.rowcount


def _count_staging():
    conn = get_conn()
    count = conn.execute("SELECT COUNT(*) FROM pi_staging").fetchone()[0]
    conn.close()
    return count


def _print_status_counts():
    conn = get_conn()
    rows = conn.execute(
        "SELECT status, COUNT(*) FROM pi_staging GROUP BY status ORDER BY status"
    ).fetchall()
    conn.close()
    print("Status breakdown:")
    for status, count in rows:
        print(f"  {status}: {count}")


# ---------------------------------------------------------------------------
# Stage 2: Match
# ---------------------------------------------------------------------------

def stage_match():
    """Match staging rows against existing reviews in the DB."""
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    init_staging(conn)

    pending = conn.execute(
        "SELECT * FROM pi_staging WHERE status = 'pending'"
    ).fetchall()
    print(f"Pending rows to match: {len(pending)}")

    if not pending:
        print("Nothing to match.")
        return

    # Build an index of existing reviews by normalized journal name
    # for faster lookups
    reviews = conn.execute(
        "SELECT id, book_title, book_author_first_name, book_author_last_name, "
        "reviewer_first_name, reviewer_last_name, publication_source, publication_date "
        "FROM reviews"
    ).fetchall()

    review_index = _index_reviews(reviews)
    print(f"Indexed {len(reviews)} existing reviews across {len(review_index)} journals")

    matched = 0
    unmatched = 0
    corrections = 0
    batch_size = 500
    decisions = []

    for i, row in enumerate(pending):
        row = dict(row)
        # A distinct journal that shares a normalized name with one of ours:
        # never matched, always imported as new.
        if row['journal_name_raw'] in PI_JOURNAL_EXCLUDE_MAP:
            decisions.append((row, None, False))
            continue

        found, unsigned = _find_match(row, _candidates(review_index, row))
        decisions.append((row, found, unsigned))

    # A held review with no reviewer can be one import record's review, not
    # several: when reviewers disagree over it, none of them is dropped.
    claims = {}
    for row, found, unsigned in decisions:
        if found and unsigned:
            claims.setdefault(found['id'], set()).add(_fold_name(row['reviewer_last']))
    contested = {rid for rid, who in claims.items() if len(who) > 1}

    for i, (row, found, unsigned) in enumerate(decisions):
        if found and not (unsigned and found['id'] in contested):
            matched += 1
            conn.execute(
                "UPDATE pi_staging SET status = 'matched', match_id = ? WHERE id = ?",
                (found['id'], row['id'])
            )
            corrections += _apply_corrections(conn, row, found)
        else:
            unmatched += 1
            conn.execute(
                "UPDATE pi_staging SET status = 'unmatched' WHERE id = ?",
                (row['id'],)
            )

        if (i + 1) % batch_size == 0:
            conn.commit()
            print(f"  Processed {i + 1}/{len(decisions)} ({matched} matched, {unmatched} unmatched, {corrections} names filled)...")

    conn.commit()
    conn.close()

    print(f"\nMatch complete: {matched} matched, {unmatched} unmatched, {corrections} held rows had a blank name filled")
    _print_status_counts()


_SURNAME_PARTICLES = frozenset(
    'de la le du di da del della dos das los las van von der den ten ter zu the '
    'jr sr ii iii sj op osb ofm csc rsm'.split())


def _surname_words(name):
    # anything that is not a letter separates words, including the Unicode
    # hyphen Crossref deposits in 'King\u2010Farlow'; accents are dropped
    n = ''.join(ch if ch.isalpha() else '' if unicodedata.combining(ch) else ' '
                for ch in unicodedata.normalize('NFKD', name or ''))
    return {w for w in n.encode('ascii', 'ignore').decode().lower().split() if w}


def _name_words(first, last):
    n = unicodedata.normalize('NFKD', f"{first or ''} {last or ''}").encode('ascii', 'ignore').decode()
    return [w for w in re.split(r'[^a-z]+', n.lower()) if w]


def _initials_fit(initials, words):
    """'jmv' is Joseph Michael Vertin, and Joseph Vertin; not John Mavrodes."""
    full = ''.join(w[0] for w in words)
    short, long_ = sorted((initials, full), key=len)
    if not short or short[0] != long_[0] or short[-1] != long_[-1]:
        return False
    rest = iter(long_)
    return all(ch in rest for ch in short)


def _same_reviewer(last_a, first_a, last_b, first_b):
    """Two non-blank surnames belong to one person: equal once accents, case
    and spacing are folded; one a fuller form of the other ('Rowland' /
    'Cosker-Rowland', 'Lienhard' / 'Lienhard, S.J.'); or a letter or two apart
    with the same first initial ('Hittinger' / 'Hitiinger'). Whole words only:
    Chan is not Chang, Gan is not Madigan. A name given as initials alone
    ('J. M. V.') is whoever those initials fit."""
    na, nb = _name_words(first_a, last_a), _name_words(first_b, last_b)
    bare_a, bare_b = (len(n) >= 2 and all(len(w) == 1 for w in n) for n in (na, nb))
    if bare_a != bare_b:
        return _initials_fit(''.join(na if bare_a else nb), nb if bare_a else na)
    a, b = _fold_name(last_a), _fold_name(last_b)
    if a == b:
        return True
    wa, wb = _surname_words(last_a), _surname_words(last_b)
    if (wa <= wb or wb <= wa) and any(len(w) >= 3 for w in (wa & wb) - _SURNAME_PARTICLES):
        return True
    ia, ib = _fold_name(first_a)[:1], _fold_name(first_b)[:1]
    return (min(len(a), len(b)) >= 6 and ia and ia == ib
            and difflib.SequenceMatcher(None, a, b).ratio() >= 0.8)


def _index_reviews(reviews):
    """Held reviews by journal (lowercased), then by year (None if undated)."""
    index = {}
    for r in reviews:
        r = dict(r)
        by_year = index.setdefault((r['publication_source'] or '').lower(), {})
        by_year.setdefault(_year(r['publication_date']), []).append(r)
    return index


def _candidates(index, row):
    """Held reviews in the record's journal near enough in date to be it:
    _find_match allows two years, and an undated row is always a candidate.
    Comparing every record with a whole journal's run took minutes."""
    by_year = index.get((row['journal_name'] or '').lower(), {})
    year = _year(row['pub_date'])
    if year is None:
        return [r for rows in by_year.values() for r in rows]
    return [r for y in (None, *range(year - 2, year + 3)) for r in by_year.get(y, ())]


def _year(date):
    m = re.match(r'\d{4}', date or '')
    return int(m.group()) if m else None


def _find_match(row, candidates):
    """The held review this import record is, or None. Second value: True when
    that row has no reviewer and the record would supply one.

    Same journal (the caller's candidates), the same work by _titles_agree,
    and nothing that says it is another review of it: a different reviewer,
    or a date too far off. Journal and title alone used to be enough, with a
    title counted as matching when it sat anywhere inside the other, so a held
    row called "Ethics" took in every import record with the word in its
    title (2026-11-29)."""
    title = normalize_title_for_match(row['book_title'] or '')
    year = _year(row['pub_date'])
    best, best_rank = None, None
    for cand in candidates:
        cand_title = normalize_title_for_match(cand['book_title'] or '')
        if not _titles_agree(title, cand_title):
            continue
        cand_year = _year(cand['publication_date'])
        gap = abs(year - cand_year) if year and cand_year else None
        signed = bool(_fold_name(row['reviewer_last']) and _fold_name(cand['reviewer_last_name']))
        if signed:
            if not _same_reviewer(row['reviewer_last'], row['reviewer_first'],
                                  cand['reviewer_last_name'], cand['reviewer_first_name']):
                continue
            # the index dates by cover year, a publisher by release
            if gap is not None and gap > 2:
                continue
        elif gap is None or gap > 1:
            # no reviewer to compare: the date has to carry it
            continue
        rank = (signed, title == cand_title, -(gap or 0))
        if best_rank is None or rank > best_rank:
            best, best_rank = cand, rank
    unsigned = bool(best and not _fold_name(best['reviewer_last_name'])
                    and _fold_name(row['reviewer_last']))
    return best, unsigned


def _apply_corrections(conn, pi_row, db_row) -> int:
    """Fill names the held row lacks. Returns 1 if anything was filled.

    A name already held is never replaced. This used to prefer the import's
    reviewer and book author outright: on a wrong match that rewrote the held
    review into a different one, and on a right one it swapped a good name
    for the import's spelling of it (2026-11-29). Titles, entry_type and
    symposium_group are not touched either."""
    updates = {}
    for last_col, first_col, pi_last, pi_first in (
            ('reviewer_last_name', 'reviewer_first_name', 'reviewer_last', 'reviewer_first'),
            ('book_author_last_name', 'book_author_first_name', 'book_author_last', 'book_author_first')):
        new_last = (pi_row[pi_last] or '').strip()
        new_first = (pi_row[pi_first] or '').strip()
        have_last = (db_row[last_col] or '').strip()
        have_first = (db_row[first_col] or '').strip()
        if not new_last:
            continue
        if not have_last:
            updates[last_col], updates[first_col] = new_last, new_first
        elif not have_first and new_first and _fold_name(have_last) == _fold_name(new_last):
            updates[first_col] = new_first

    if updates:
        set_clause = ', '.join(f"{k} = ?" for k in updates)
        conn.execute(f"UPDATE reviews SET {set_clause} WHERE id = ?",
                     list(updates.values()) + [db_row['id']])
    return 1 if updates else 0


# ---------------------------------------------------------------------------
# Stage 3: Resolve & Insert
# ---------------------------------------------------------------------------

def stage_resolve(dry_run=False):
    """Resolve DOIs via Crossref and insert unmatched entries as new reviews."""
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    init_staging(conn)

    unmatched = conn.execute(
        "SELECT * FROM pi_staging WHERE status = 'unmatched' ORDER BY id"
    ).fetchall()
    print(f"Unmatched rows to resolve: {len(unmatched)}")

    if not unmatched:
        print("Nothing to resolve.")
        return

    crossref_email = os.getenv('CROSSREF_EMAIL', 'user@example.com')
    session = requests.Session()
    session.headers.update({
        'User-Agent': f'PhilReviews/2.0 (mailto:{crossref_email})',
    })

    inserted = 0
    resolved_dois = 0
    skipped_dupe = 0
    failed_resolve = 0
    total = len(unmatched)

    for i, row in enumerate(unmatched):
        row = dict(row)

        # Try Crossref DOI resolution
        doi = None
        review_url = None

        if not dry_run:
            doi = _resolve_doi_crossref(
                session, crossref_email,
                row['book_title'], row['issn'],
                row['volume'], row['issue'], row['page_start'],
                row['journal_name'], row['reviewer_last'],
            )

        # A DOI held by a different reviewer's row belongs to that piece (a
        # sibling review, a reply, another journal's review of the same book),
        # not to this one: keep the review and fall back to its plink.
        holder = _doi_holder(conn, doi, row['reviewer_last']) if doi else None
        if holder == 'other':
            doi = None

        if doi:
            resolved_dois += 1
            review_url = f"https://doi.org/{doi}"
            if holder == 'same':
                # Already in DB — mark as matched (we missed it in stage 2)
                skipped_dupe += 1
                conn.execute(
                    "UPDATE pi_staging SET status = 'matched', doi_resolved = ? WHERE id = ?",
                    (doi, row['id'])
                )
                if (i + 1) % 500 == 0:
                    conn.commit()
                    _print_resolve_progress(i + 1, total, inserted, resolved_dois, skipped_dupe)
                continue
        else:
            # Use EBSCO plink as fallback URL
            review_url = row['plink'] or ''
            if review_url:
                # Check if this plink already exists
                existing = conn.execute(
                    "SELECT 1 FROM reviews WHERE review_link = ? LIMIT 1", (review_url,)
                ).fetchone()
                if existing:
                    skipped_dupe += 1
                    conn.execute(
                        "UPDATE pi_staging SET status = 'matched' WHERE id = ?",
                        (row['id'],)
                    )
                    if (i + 1) % 500 == 0:
                        conn.commit()
                        _print_resolve_progress(i + 1, total, inserted, resolved_dois, skipped_dupe)
                    continue

        # Never resurrect something deliberately removed from the index
        if (doi and conn.execute("SELECT 1 FROM excluded_dois WHERE lower(doi) = lower(?)",
                                 (doi,)).fetchone()) or \
           (review_url and conn.execute("SELECT 1 FROM excluded_links WHERE review_link = ?",
                                        (review_url,)).fetchone()):
            conn.execute("UPDATE pi_staging SET status = 'excluded', doi_resolved = ? WHERE id = ?",
                         (doi or '', row['id']))
            continue

        if dry_run:
            conn.execute(
                "UPDATE pi_staging SET status = 'dry_run' WHERE id = ?",
                (row['id'],)
            )
            continue

        # Insert into reviews table
        pub_date = row['pub_date'] or ''
        # Normalize to YYYY-MM-DD or just YYYY
        if len(pub_date) >= 10:
            pub_date = pub_date[:10]

        conn.execute(
            """INSERT OR IGNORE INTO reviews
               (book_title, book_author_first_name, book_author_last_name,
                reviewer_first_name, reviewer_last_name,
                publication_source, publication_date, review_link,
                doi, entry_type, reviewed)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'review', 1)""",
            (
                row['book_title'],
                row['book_author_first'],
                row['book_author_last'],
                row['reviewer_first'],
                row['reviewer_last'],
                row['journal_name'],
                pub_date,
                review_url,
                doi or '',
            )
        )
        inserted += 1

        # Update staging row
        conn.execute(
            "UPDATE pi_staging SET status = 'inserted', doi_resolved = ?, review_url_resolved = ? WHERE id = ?",
            (doi or '', review_url or '', row['id'])
        )

        # Checkpoint every 500 entries
        if (i + 1) % 500 == 0:
            conn.commit()
            _print_resolve_progress(i + 1, total, inserted, resolved_dois, skipped_dupe)

        # Rate limit: ~10 req/sec for Crossref
        if doi is not None or (i + 1) % 10 == 0:
            time.sleep(0.1)

    conn.commit()
    conn.close()

    print(f"\nResolve complete:")
    print(f"  {inserted} new reviews inserted")
    print(f"  {resolved_dois} DOIs resolved via Crossref")
    print(f"  {skipped_dupe} duplicates skipped (already in DB)")
    print(f"  {total - inserted - skipped_dupe} unresolved (inserted with plink)")
    _print_status_counts()


def _print_resolve_progress(i, total, inserted, resolved, skipped):
    pct = i / total * 100
    print(f"  [{i}/{total} ({pct:.1f}%)] inserted={inserted} doi_resolved={resolved} skipped_dupe={skipped}")


def _fold_name(s):
    s = unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode()
    return re.sub(r'[^a-z]', '', s.lower())


def _journal_key(name):
    n = unicodedata.normalize('NFKD', name or '').encode('ascii', 'ignore').decode()
    n = re.sub(r'<[^>]+>', '', n).lower().replace('&', 'and')
    n = re.sub(r'^the\s+', '', n.strip())
    return re.sub(r'[^a-z0-9]', '', n)


def _first_page(page):
    m = re.match(r'\s*([A-Za-z]?\d+)', page or '')
    return m.group(1).lower() if m else ''


_TITLE_STOPWORDS = frozenset(
    'a an the of and or in on to for from by with at as its his her their is are '
    'de la le les du des et der die das und von zur zum el los las y del di e il'.split())


def _titles_agree(a, b):
    """Normalized titles are the same work: equal, same first 40 characters,
    or one inside the other when the shorter is substantial (a one-word title
    sits inside far too many longer ones)."""
    if not a or not b:
        return False
    if a == b:
        return True
    if a[:40] == b[:40] and len(a) >= 10:
        return True
    short, long_ = sorted((a, b), key=len)
    if short in long_ and (len(short.split()) >= 3 or len(short) * 2 >= len(long_)):
        return True
    # Reworded titles: most of the content words in common. Function words
    # don't count ('The Concept of Probability' is not 'The Concept of Justice').
    aw, bw = set(a.split()) - _TITLE_STOPWORDS, set(b.split()) - _TITLE_STOPWORDS
    shared = len(aw & bw)
    return shared >= 3 and shared / max(len(aw), len(bw)) >= 0.7


def _pick_crossref_match(items, title, volume='', page_start='', reviewer_last='',
                         journal_name='', issn_filtered=True):
    """Choose the Crossref record that is this review, or None.

    A matching title is never enough: the same title is carried by the book
    itself, by other journals' reviews of it, and by replies and sibling
    reviews in the same issue. The record must be a journal article, must not
    contradict the volume, first page or reviewer we know, and must agree
    with at least one of them."""
    title_norm = normalize_title_for_match(title or '')
    want_journal = _journal_key(journal_name)
    want_page = _first_page(str(page_start or ''))
    want_vol = str(volume or '').strip()
    want_rev = _fold_name(reviewer_last)
    best, best_score = None, 0
    for item in items or []:
        if item.get('type') and item['type'] != 'journal-article':
            continue
        if not _titles_agree(title_norm, normalize_title_for_match((item.get('title') or [''])[0] or '')):
            continue
        if not issn_filtered:
            containers = {_journal_key(c) for c in (item.get('container-title') or [])}
            if not want_journal or want_journal not in containers:
                continue
        score = 0
        item_vol = str(item.get('volume') or '').strip()
        if want_vol and item_vol:
            if want_vol != item_vol:
                continue
            score += 1
        item_page = _first_page(item.get('page') or '')
        if want_page and item_page:
            if want_page != item_page:
                continue
            score += 2
        families = {_fold_name(a.get('family')) for a in (item.get('author') or [])} - {''}
        if want_rev and families:
            if want_rev not in families:
                continue
            score += 2
        if score > best_score:
            best, best_score = item.get('DOI'), score
    return best


def _doi_holder(conn, doi, reviewer_last):
    """Who holds this DOI in the index: None (nobody), 'same' (this review, or
    we can't tell), or 'other' (a row by a different reviewer)."""
    rows = conn.execute("SELECT reviewer_last_name FROM reviews WHERE doi = ?", (doi,)).fetchall()
    if not rows:
        return None
    want = _fold_name(reviewer_last)
    for r in rows:
        have = _fold_name(r[0])
        if not want or not have or want == have:
            return 'same'
    return 'other'


def _resolve_doi_crossref(session, email, title, issn, volume, issue, page_start, journal_name,
                          reviewer_last=''):
    """
    Try to find a DOI for this review via Crossref API.
    Returns DOI string or None.
    """
    if not title:
        return None

    params = {
        'query.bibliographic': title,
        'rows': 5,
        'mailto': email,
    }
    issn_filtered = False
    if issn:
        # Use first ISSN if multiple
        first_issn = issn.split(';')[0].strip().split(',')[0].strip()
        if first_issn:
            params['filter'] = f'issn:{first_issn}'
            issn_filtered = True

    try:
        resp = session.get(
            'https://api.crossref.org/works',
            params=params,
            timeout=30,
        )
        if resp.status_code == 429:
            # Rate limited — wait and skip
            time.sleep(5)
            return None
        resp.raise_for_status()
        data = resp.json()
        items = data.get('message', {}).get('items', [])
    except Exception:
        return None

    return _pick_crossref_match(items, title, volume, page_start, reviewer_last,
                                journal_name, issn_filtered)


# ---------------------------------------------------------------------------
# Stage 4: Classify
# ---------------------------------------------------------------------------

def stage_classify():
    """Run subfield classification on newly inserted entries."""
    try:
        from classify_subfields import classify_new_reviews
        print("Running subfield classification on new entries...")
        classify_new_reviews()
        print("Classification complete.")
    except ImportError:
        print("ERROR: classify_subfields.py not found. Skipping classification.")
    except Exception as e:
        print(f"ERROR during classification: {e}")


# ---------------------------------------------------------------------------
# Verification helpers
# ---------------------------------------------------------------------------

def verify_ingest():
    """Print verification stats after ingest."""
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    init_staging(conn)

    total = conn.execute("SELECT COUNT(*) FROM pi_staging").fetchone()[0]
    print(f"\n=== Ingest Verification ===")
    print(f"Total staging rows: {total}")

    # Journal distribution (top 20)
    journals = conn.execute(
        "SELECT journal_name, COUNT(*) as cnt FROM pi_staging "
        "GROUP BY journal_name ORDER BY cnt DESC LIMIT 20"
    ).fetchall()
    print(f"\nTop 20 journals:")
    for j in journals:
        print(f"  {j['cnt']:>5}  {j['journal_name']}")

    # Date range
    dates = conn.execute(
        "SELECT MIN(pub_date), MAX(pub_date) FROM pi_staging WHERE pub_date != ''"
    ).fetchone()
    print(f"\nDate range: {dates[0]} to {dates[1]}")

    # Missing fields
    no_author = conn.execute(
        "SELECT COUNT(*) FROM pi_staging WHERE book_author_last = '' OR book_author_last IS NULL"
    ).fetchone()[0]
    no_reviewer = conn.execute(
        "SELECT COUNT(*) FROM pi_staging WHERE reviewer_last = '' OR reviewer_last IS NULL"
    ).fetchone()[0]
    print(f"Missing book author: {no_author}")
    print(f"Missing reviewer: {no_reviewer}")

    # Spot check 10 entries
    samples = conn.execute(
        "SELECT an, book_title, book_author_first, book_author_last, "
        "reviewer_first, reviewer_last, journal_name, pub_date "
        "FROM pi_staging ORDER BY RANDOM() LIMIT 10"
    ).fetchall()
    print(f"\nSpot check (10 random entries):")
    for s in samples:
        print(f"  [{s['an']}] \"{s['book_title'][:60]}\"")
        print(f"    Author: {s['book_author_first']} {s['book_author_last']} | "
              f"Reviewer: {s['reviewer_first']} {s['reviewer_last']}")
        print(f"    Journal: {s['journal_name']} | Date: {s['pub_date']}")

    conn.close()


def verify_match():
    """Print verification stats after matching."""
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    init_staging(conn)

    print(f"\n=== Match Verification ===")
    _print_status_counts()

    # Sample matched entries
    matched = conn.execute(
        "SELECT s.book_title as pi_title, s.journal_name as pi_journal, "
        "r.book_title as db_title, r.publication_source as db_journal "
        "FROM pi_staging s JOIN reviews r ON s.match_id = r.id "
        "WHERE s.status = 'matched' ORDER BY RANDOM() LIMIT 10"
    ).fetchall()

    if matched:
        print(f"\nSample matches (10 random):")
        for m in matched:
            print(f"  PI:  \"{m['pi_title'][:60]}\" ({m['pi_journal']})")
            print(f"  DB:  \"{m['db_title'][:60]}\" ({m['db_journal']})")
            print()

    conn.close()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Philosopher's Index Import Pipeline")
    parser.add_argument('--ingest', nargs='*', metavar='CSV',
                        help='Ingest CSV files into staging table')
    parser.add_argument('--match', action='store_true',
                        help='Match staging rows against existing reviews')
    parser.add_argument('--resolve', action='store_true',
                        help='Resolve DOIs and insert new reviews')
    parser.add_argument('--classify', action='store_true',
                        help='Run subfield classification on new entries')
    parser.add_argument('--verify', choices=['ingest', 'match'],
                        help='Run verification checks')
    parser.add_argument('--status', action='store_true',
                        help='Print staging table status counts')
    parser.add_argument('--dry-run', action='store_true',
                        help='Resolve stage: find DOIs but do not insert')

    args = parser.parse_args()

    if args.status:
        _print_status_counts()
        return

    if args.verify:
        if args.verify == 'ingest':
            verify_ingest()
        elif args.verify == 'match':
            verify_match()
        return

    ran_something = False

    if args.ingest is not None:
        csv_paths = args.ingest
        if not csv_paths:
            # Default: find PI CSV files in Downloads
            csv_paths = _find_pi_csvs()
        if not csv_paths:
            print("No CSV files specified or found. Use: --ingest file1.csv file2.csv ...")
            return
        print(f"=== Stage 1: Ingest ({len(csv_paths)} files) ===")
        stage_ingest(csv_paths)
        ran_something = True

    if args.match:
        print(f"\n=== Stage 2: Match ===")
        stage_match()
        ran_something = True

    if args.resolve:
        print(f"\n=== Stage 3: Resolve & Insert ===")
        stage_resolve(dry_run=args.dry_run)
        ran_something = True

    if args.classify:
        print(f"\n=== Stage 4: Classify ===")
        stage_classify()
        ran_something = True

    if not ran_something:
        parser.print_help()


def _find_pi_csvs():
    """Auto-detect PI CSV files in Downloads folder."""
    downloads = os.path.expanduser("~/Downloads")
    candidates = []
    for f in glob.glob(os.path.join(downloads, "*.csv")):
        try:
            with open(f, encoding='utf-8-sig') as fh:
                reader = csv.DictReader(fh)
                if reader.fieldnames and 'an' in reader.fieldnames and 'shortDBName' in reader.fieldnames:
                    candidates.append(f)
        except Exception:
            pass
    if candidates:
        print(f"Auto-detected {len(candidates)} PI CSV files in {downloads}")
    return sorted(candidates)


if __name__ == '__main__':
    main()
