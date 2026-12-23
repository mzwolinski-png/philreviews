# PhilReviews search and book pages

## Rollout

1. Keep a current backup of the publishing catalog. Apply the full patch in the PhilReview checkout and include the new scripts, tests and this file in the commit. The web app, local indexer and weekly alert sender work together.
2. For local checks, set DB_PATH and SUBSCRIBERS_DB_PATH to absolute paths for disposable copies. Run `python3 -m unittest discover -s tests` against a populated catalog. Run `node tests/search_client.js` for the JavaScript checks. Clear both overrides before publication.
3. Deploy the web app using the usual Fly process, then run the existing catalog sync from the updated checkout or let the scheduled sync run. The sync rebuilds the book index, applies the narrowly scoped Rawls correction, adds indexes, and validates the snapshot. The subscriber database needs no migration. Restart any long-running local editorial app with the new code.
4. Verify the release ID and review count through /health. Select *Ethics, Place and Environment* and inspect the journal names. Try clearing every journal, using Back, then sharing page 2 with 100 results per page. Check the book page for *Ethics and the Limits of Philosophy*. On the review queue, decide whether Erik Angner’s article belongs in the index.

## Catalog and matching decisions

- Empty selections return zero rows. Absent filters include all rows. A journal ID is derived from the full journal name. A renamed source needs a new link. Old comma-separated links prefer a complete known name. Ambiguous old links cannot always reproduce the original selection.
- Reviews include blank types and review essays. Restricted includes Paywalled and Subscription. Recently added uses the review creation timestamp, with the row ID breaking ties. Issue dates remain the default.
- Book keys keep the whole title, the last word of the surname (so “de Sousa” and “Sousa” stay one book) and non-Latin scripts. When an old group splits, the surviving exact key keeps its URL, or the largest subgroup does. Other groups receive new URLs. Merged URLs redirect to the surviving page. A single-review page remains outside the sitemap and carries noindex.
- New book alerts follow the selected book URL through redirects. Existing title-only alerts keep their previous matching rules because the original selection is unknown. The UI identifies the title-only fallback when a row has no indexed book. A split cannot identify which subgroup a historic alert intended.
- The rebuild corrects the given name for *A Theory of Justice* only for DOI 10.1111/j.1755-2567.2004.tb00977.x with the exact author “Revisiting Rawls” and no previous editorial hold. It records that wording in an open hold and retains the article. See [Erik Angner’s publication list](https://www.erikangner.com/uploads/3/1/4/0/31409063/angnercv-web.pdf#page=2).
- Run `python3 -m scripts.audit_attributions` after the rebuild to print a CSV of possible given-name conflicts. It never edits records. A book byline may itself be incorrect. Differences can also reflect alternate spellings, initials, transliterations or coauthors. Full-name agreement is a heuristic, not proof of identity.
