/* PhilReviews — async API client with server-side search */
(function () {
  "use strict";

  let allJournals = [];
  let sourceRows = null;
  let journalIds = new Map();
  let timer, checkboxTimer, editing = false;
  let selectedJournals = new Set();
  let allSubfields = [];
  let selectedSubfields = new Set();
  let allLanguages = [];
  let selectedLanguages = new Set();
  let totalReviews = 0;
  let state = { page: 1, perPage: 25, sortKey: "date", sortDir: "desc", expandedId: null };
  // False until the reader picks an order; until then a search shows the best
  // match first and everything else the newest first.
  let sortChosen = false;
  const openBooks = new Set();
  let currentController = null;

  const SUBFIELD_NAMES = {
    "ethics": "Ethics & Moral Philosophy",
    "applied-ethics": "Applied & Professional Ethics",
    "political": "Political & Social Philosophy",
    "legal": "Philosophy of Law",
    "epistemology": "Epistemology & Philosophy of Mind",
    "metaphysics": "Metaphysics & Logic",
    "science": "Philosophy of Science",
    "aesthetics": "Aesthetics & Philosophy of Art",
    "religion": "Philosophy of Religion & Theology",
    "history": "History of Philosophy",
    "ancient": "Ancient & Medieval Philosophy",
    "modern": "Early Modern Philosophy",
    "continental": "Continental & Phenomenological",
    "feminist": "Feminist Philosophy",
    "non-western": "Non-Western & Comparative",
  };

  const LANGUAGE_NAMES = {
    en: "English", de: "German", fr: "French", es: "Spanish", it: "Italian",
    nl: "Dutch", pt: "Portuguese", pl: "Polish", hr: "Croatian", cs: "Czech",
    sk: "Slovak", ro: "Romanian", tr: "Turkish", lt: "Lithuanian", sr: "Serbian",
    sl: "Slovenian", hu: "Hungarian", ca: "Catalan", bg: "Bulgarian",
    ru: "Russian", eu: "Basque", und: "Not identified",
  };
  const languageName = (code) => LANGUAGE_NAMES[code] || code;

  const esc = (s) => {
    if (!s) return "";
    const d = document.createElement("div");
    d.textContent = s;
    return d.innerHTML.replace(/"/g, "&quot;");
  };
  const stripThe = (s) => s && (s.startsWith("The ") || s.startsWith("the ")) ? s.slice(4) : s;
  const nameLink = (type, value) => {
    if (!value) return "";
    const display = type === "journal" ? stripThe(value) : value;
    return '<a class="name-link" tabindex="0" role="link" data-type="' + type + '" data-value="' + esc(value) + '">' + esc(display) + "</a>";
  };

  const $ = (id) => document.getElementById(id);
  let els;

  /* ---------- Init ---------- */
  document.addEventListener("DOMContentLoaded", async () => {
    els = {
      globalSearch: $("global-search"),
      titleFilter: $("filter-title"),
      authorFilter: $("filter-author"),
      reviewerFilter: $("filter-reviewer"),
      yearFrom: $("filter-year-from"),
      yearTo: $("filter-year-to"),
      accessFilter: $("filter-access"),
      typeReview: $("filter-type-review"),
      typeSymposium: $("filter-type-symposium"),
      clearBtn: $("clear-filters"),
      advancedToggle: $("advanced-toggle"),
      advancedPanel: $("advanced-panel"),
      resultCount: $("result-count"),
      perPageSelect: $("per-page"),
      tbody: $("review-tbody"),
      pagination: $("pagination"),
      loading: $("loading"),
      resultsMessage: $("results-message"),
      journalBtn: $("journal-select-btn"),
      journalDropdown: $("journal-dropdown"),
      journalList: $("journal-list"),
      journalFilter: $("journal-filter"),
      journalSelectAll: $("journal-select-all"),
      journalSelectNone: $("journal-select-none"),
      subfieldBtn: $("subfield-select-btn"),
      subfieldDropdown: $("subfield-dropdown"),
      subfieldList: $("subfield-list"),
      subfieldSelectAll: $("subfield-select-all"),
      subfieldSelectNone: $("subfield-select-none"),
      languageBtn: $("language-select-btn"),
      languageDropdown: $("language-dropdown"),
      languageList: $("language-list"),
      languageSelectAll: $("language-select-all"),
      languageSelectNone: $("language-select-none"),
      sortSelect: $("sort-by"),
      filterIndicator: $("filter-indicator"),
      sourcesGrid: $("sources-grid"),
      sourceTotal: $("source-total"),
      shareBtn: $("share-search"),
      groupBooks: $("group-books"),
      filtersToggle: $("filters-toggle"),
      sourcePanel: $("source-panel"),
      sourceQuery: $("source-query"),
      results: $("results"),
    };

    if (await fetchMetadata() === false) return; // Leave the GET form and server rows usable.
    document.body.classList.add("enhanced");

    $("search-form").addEventListener("submit", (event) => {
      event.preventDefault();
      clearTimeout(timer);
      state.page = 1;
      syncToUrl();
      fetchAndRender(true);
    });
    document.querySelectorAll('a[href="#results"]').forEach(link => {
      link.addEventListener("click", event => {
        event.preventDefault();
        focusResults();
      });
    });
    els.groupBooks.addEventListener("change", () => {
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });
    els.filtersToggle.addEventListener("click", () => {
      const show = $("filter-panel").classList.toggle("open");
      els.filtersToggle.setAttribute("aria-expanded", String(show));
    });
    document.addEventListener("keydown", event => {
      if (event.key !== "Escape") return;
      for (const [panel, button] of [[els.journalDropdown, els.journalBtn],
            [els.subfieldDropdown, els.subfieldBtn], [els.languageDropdown, els.languageBtn]]) {
        if (panel.classList.contains("open")) {
          panel.classList.remove("open");
          button.setAttribute("aria-expanded", "false");
          button.focus();
          return;
        }
      }
      if (!els.sourcePanel.hidden) showSources(false);
      else if ($("filter-panel").classList.contains("open") && els.filtersToggle.offsetWidth) {
        $("filter-panel").classList.remove("open");
        els.filtersToggle.setAttribute("aria-expanded", "false");
        els.filtersToggle.focus();
      }
    });

    els.advancedToggle.addEventListener("click", () => {
      const open = els.advancedPanel.classList.toggle("open");
      els.advancedToggle.setAttribute("aria-expanded", String(open));
      els.advancedToggle.textContent = open ? "Hide Advanced Search" : "Advanced Search";
    });

    els.clearBtn.addEventListener("click", () => {
      clearFilters();
      syncToUrl();
      fetchAndRender();
    });
    els.shareBtn.addEventListener("click", () => {
      const url = window.location.href;
      navigator.clipboard.writeText(url).then(() => {
        els.shareBtn.textContent = "Link Copied!";
        els.shareBtn.classList.add("copied");
        setTimeout(() => {
          els.shareBtn.textContent = "Share This Search";
          els.shareBtn.classList.remove("copied");
        }, 2000);
      });
    });
    els.perPageSelect.addEventListener("change", () => {
      state.perPage = parseInt(els.perPageSelect.value, 10);
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });

    els.sortSelect.addEventListener("change", () => {
      [state.sortKey, state.sortDir] = els.sortSelect.value.split("-");
      sortChosen = true;
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });

    const debounced = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        state.page = 1;
        syncToUrl(editing);
        editing = true;
        fetchAndRender();
      }, 300);
    };
    [els.globalSearch, els.titleFilter, els.authorFilter, els.reviewerFilter].forEach(
      (el) => el.addEventListener("input", debounced)
    );

    [els.yearFrom, els.yearTo, els.accessFilter].forEach(
      (el) => el.addEventListener("change", () => { state.page = 1; syncToUrl(); fetchAndRender(); })
    );
    [els.typeReview, els.typeSymposium].forEach(
      (el) => el.addEventListener("change", () => { state.page = 1; syncToUrl(); fetchAndRender(); })
    );

    els.subfieldBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const open = els.subfieldDropdown.classList.toggle("open");
      els.subfieldBtn.setAttribute("aria-expanded", open ? "true" : "false");
    });
    els.subfieldSelectAll.addEventListener("click", () => {
      selectedSubfields = new Set(allSubfields);
      syncSubfieldCheckboxes();
      updateSubfieldBtnLabel();
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });
    els.subfieldSelectNone.addEventListener("click", () => {
      selectedSubfields.clear();
      syncSubfieldCheckboxes();
      updateSubfieldBtnLabel();
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });

    els.languageBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const open = els.languageDropdown.classList.toggle("open");
      els.languageBtn.setAttribute("aria-expanded", open ? "true" : "false");
    });
    els.languageSelectAll.addEventListener("click", () => {
      selectedLanguages = new Set(allLanguages);
      syncLanguages();
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });
    els.languageSelectNone.addEventListener("click", () => {
      selectedLanguages.clear();
      syncLanguages();
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });

    els.journalBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const open = els.journalDropdown.classList.toggle("open");
      els.journalBtn.setAttribute("aria-expanded", open ? "true" : "false");
      if (open && els.journalFilter) els.journalFilter.focus();
    });
    document.addEventListener("click", (e) => {
      if (!els.journalDropdown.contains(e.target) && e.target !== els.journalBtn
          && !els.subfieldDropdown.contains(e.target) && e.target !== els.subfieldBtn
          && !els.languageDropdown.contains(e.target) && e.target !== els.languageBtn) {
        els.languageDropdown.classList.remove("open");
        els.languageBtn.setAttribute("aria-expanded", "false");
        els.journalDropdown.classList.remove("open");
        els.subfieldDropdown.classList.remove("open");
        els.journalBtn.setAttribute("aria-expanded", "false");
        els.subfieldBtn.setAttribute("aria-expanded", "false");
      }
    });
    // Typeahead filter inside the journal dropdown (live-filters the checkboxes)
    if (els.journalFilter) {
      els.journalFilter.addEventListener("input", () => {
        const q = els.journalFilter.value.trim().toLowerCase();
        els.journalList.querySelectorAll(".journal-option").forEach((label) => {
          label.style.display = label.textContent.toLowerCase().includes(q) ? "" : "none";
        });
      });
      els.journalFilter.addEventListener("click", (e) => e.stopPropagation());
    }
    els.journalSelectAll.addEventListener("click", () => {
      selectedJournals = new Set(allJournals);
      syncCheckboxes();
      updateJournalBtnLabel();
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });
    els.journalSelectNone.addEventListener("click", () => {
      selectedJournals.clear();
      syncCheckboxes();
      updateJournalBtnLabel();
      state.page = 1;
      syncToUrl();
      fetchAndRender();
    });

    document.querySelectorAll("th[data-sort]").forEach((th) => {
      const sortBy = () => {
        const key = th.dataset.sort;
        if (state.sortKey === key) {
          state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
        } else {
          state.sortKey = key;
          state.sortDir = key === "date" ? "desc" : "asc";
        }
        sortChosen = true;
        state.page = 1;
        syncToUrl();
        fetchAndRender();
      };
      const sortButton = th.querySelector("button");
      sortButton.disabled = false;
      sortButton.addEventListener("click", sortBy);
    });

    $("sources-toggle").addEventListener("click", () => showSources(els.sourcePanel.hidden));
    els.sourceQuery.addEventListener("input", filterSources);

    const recentBtn = $("browse-recent");
    if (recentBtn) {
      recentBtn.addEventListener("click", () => {
        clearFilters();
        state.sortKey = "date";
        state.sortDir = "desc";
        state.page = 1;
        syncToUrl();
        showSources(false, false);
        fetchAndRender(true);
      });
    }

    window.addEventListener("popstate", () => {
      readFromUrl();
      fetchAndRender();
    });

    readFromUrl();
    if (!reuseInitialPage()) await fetchAndRender();
    // The filters and rows above it have just changed the page's height.
    if (window.location.hash === "#subscribe") {
      $("subscribe").scrollIntoView({ behavior: "instant" });
    }
  });

  function reuseInitialPage() {
    const initial = $("initial-page");
    if (initial && ["", "#subscribe", "#results"].includes(window.location.hash)) {
      try {
        const data = JSON.parse(initial.textContent);
        if (data.page === 1 && data.per_page === state.perPage && Array.isArray(data.reviews)) {
          totalReviews = data.total;
          updateFilterIndicator();
          settleSort();
          renderResults(data);
          return true;
        }
      } catch (e) {
        // Older or truncated HTML can still use the normal API.
      }
    }
    return false;
  }

  function focusResults() {
    els.results.focus({ preventScroll: true });
    els.results.scrollIntoView({ block: "start" });
  }

  function filterSources() {
    const q = els.sourceQuery.value.trim().toLocaleLowerCase();
    let count = 0;
    els.sourcesGrid.querySelectorAll(".source-card").forEach(btn => {
      btn.hidden = !btn.dataset.journal.toLocaleLowerCase().includes(q);
      if (!btn.hidden) count += 1;
    });
    $("source-empty").hidden = count !== 0;
  }

  function buildSourceGrid() {
    let sourcesHtml = "";
    sourceRows.forEach((j) => {
      sourcesHtml += '<button class="source-card" data-journal="' + esc(j.name) + '">' +
        '<span class="source-name">' + esc(stripThe(j.name)) + '</span>' +
        '<span class="source-count">' + j.count.toLocaleString() + '</span></button>';
    });
    els.sourcesGrid.innerHTML = sourcesHtml;

    els.sourcesGrid.querySelectorAll(".source-card").forEach((btn) => {
      btn.addEventListener("click", () => {
        clearFilters();
        selectedJournals = new Set([btn.dataset.journal]);
        syncCheckboxes();
        updateJournalBtnLabel();
        state.sortKey = "date";
        state.sortDir = "desc";
        state.page = 1;
        syncToUrl();
        showSources(false, false);
        fetchAndRender(true);
      });
    });
    sourceRows = null;
  }

  function showSources(show, moveFocus = true) {
    if (show && sourceRows) buildSourceGrid();
    const button = $("sources-toggle");
    els.sourcePanel.hidden = !show;
    button.setAttribute("aria-expanded", String(show));
    button.querySelector(".toggle-icon").classList.toggle("open", show);
    if (moveFocus) (show ? els.sourceQuery : button).focus();
  }

  /* ---------- API calls ---------- */
  async function fetchMetadata() {
    try {
      const resp = await fetch("/api/metadata?v=search2");
      if (!resp.ok) throw new Error("Metadata unavailable");
      const data = await resp.json();
      totalReviews = data.total;

      // Populate journal dropdown
      const sortKey = s => s.replace(/^The /i, '');
      const sorted = data.journals.slice().sort((a, b) => sortKey(a.name).localeCompare(sortKey(b.name)));
      allJournals = sorted.map(j => j.name);
      journalIds = new Map(sorted.map(j => [j.name, j.id]));
      selectedJournals = new Set(allJournals);

      let journalHtml = "";
      sorted.forEach((j) => {
        journalHtml += '<label class="journal-option"><input type="checkbox" value="' +
          esc(j.name) + '" checked> ' + esc(stripThe(j.name)) + '</label>';
      });
      els.journalList.innerHTML = journalHtml;

      const debouncedCheckbox = () => {
        clearTimeout(checkboxTimer);
        checkboxTimer = setTimeout(() => { state.page = 1; syncToUrl(); fetchAndRender(); }, 200);
      };

      els.journalList.querySelectorAll("input").forEach((cb) => {
        cb.addEventListener("change", () => {
          if (cb.checked) selectedJournals.add(cb.value);
          else selectedJournals.delete(cb.value);
          updateJournalBtnLabel();
          debouncedCheckbox();
        });
      });

      // Populate subfield dropdown
      const subfieldsSorted = Object.keys(SUBFIELD_NAMES).sort(
        (a, b) => SUBFIELD_NAMES[a].localeCompare(SUBFIELD_NAMES[b])
      );
      allSubfields = subfieldsSorted;
      selectedSubfields = new Set(allSubfields);

      let subfieldHtml = "";
      subfieldsSorted.forEach((code) => {
        subfieldHtml += '<label class="journal-option"><input type="checkbox" value="' +
          code + '" checked> ' + esc(SUBFIELD_NAMES[code]) + '</label>';
      });
      els.subfieldList.innerHTML = subfieldHtml;

      els.subfieldList.querySelectorAll("input").forEach((cb) => {
        cb.addEventListener("change", () => {
          if (cb.checked) selectedSubfields.add(cb.value);
          else selectedSubfields.delete(cb.value);
          updateSubfieldBtnLabel();
          debouncedCheckbox();
        });
      });

      // Populate language dropdown, largest first, "Not identified" last
      const langs = (data.languages || []).slice().sort(
        (a, b) => (a.code === "und") - (b.code === "und") || b.count - a.count
      );
      allLanguages = langs.map((l) => l.code);
      selectedLanguages = new Set(allLanguages);
      els.languageList.innerHTML = langs.map((l) =>
        '<label class="journal-option"><input type="checkbox" value="' + esc(l.code) + '" checked> ' +
        esc(languageName(l.code)) + ' <span class="option-count">' + l.count.toLocaleString() + "</span></label>"
      ).join("");
      els.languageList.querySelectorAll("input").forEach((cb) => {
        cb.addEventListener("change", () => {
          if (cb.checked) selectedLanguages.add(cb.value);
          else selectedLanguages.delete(cb.value);
          updateLanguageBtnLabel();
          debouncedCheckbox();
        });
      });

      sourceRows = data.journals;
      els.sourceTotal.textContent = "(" + data.journals.length + " journals and other sources)";
    } catch (e) {
      console.error("Failed to fetch metadata:", e);
      return false;
    }
  }

  async function fetchAndRender(moveFocus = false) {
    if (currentController) currentController.abort();
    currentController = new AbortController();

    els.loading.style.display = "block";
    updateFilterIndicator();
    settleSort();

    const params = filterParams();
    params.set("sort", state.sortKey);
    params.set("sort_dir", state.sortDir);
    params.set("page", state.page);
    params.set("per_page", state.perPage);

    try {
      const query = params.toString();
      const signal = currentController.signal;
      const resp = query.length > 3500
        ? await fetch("/api/reviews", { method: "POST", body: params, signal })
        : await fetch("/api/reviews?" + query, { signal });
      if (!resp.ok) throw new Error("Search failed: " + resp.status);
      const data = await resp.json();
      if (signal.aborted) return;
      if (state.page !== data.page) {
        state.page = data.page;
        syncToUrl(true);
      }
      els.loading.style.display = "none";
      openBooks.clear();
      state.expandedId = null;
      renderResults(data);
      if (moveFocus) focusResults();
    } catch (e) {
      if (e.name === "AbortError") return;
      console.error("Failed to fetch reviews:", e);
      els.loading.style.display = "none";
      els.tbody.innerHTML = "";
      els.resultCount.textContent = "";
      els.pagination.innerHTML = "";
      if (els.resultsMessage) {
        els.resultsMessage.textContent = "Something went wrong loading reviews. Please try again.";
        els.resultsMessage.hidden = false;
      }
    }
  }

  /* ---------- Journal multi-select helpers ---------- */
  function syncCheckboxes() {
    els.journalList.querySelectorAll("input").forEach((cb) => {
      cb.checked = selectedJournals.has(cb.value);
    });
  }

  function updateJournalBtnLabel() {
    if (selectedJournals.size === 0) {
      els.journalBtn.textContent = "No journals selected";
    } else if (selectedJournals.size === allJournals.length) {
      els.journalBtn.textContent = "All Journals";
    } else if (selectedJournals.size === 1) {
      els.journalBtn.textContent = stripThe(Array.from(selectedJournals)[0]);
    } else if (selectedJournals.size <= 2) {
      els.journalBtn.textContent = Array.from(selectedJournals).map(stripThe).join(", ");
    } else {
      const first = stripThe(Array.from(selectedJournals)[0]);
      els.journalBtn.textContent = first + " +" + (selectedJournals.size - 1) + " more";
    }
  }

  /* ---------- Subfield multi-select helpers ---------- */
  function syncSubfieldCheckboxes() {
    els.subfieldList.querySelectorAll("input").forEach((cb) => {
      cb.checked = selectedSubfields.has(cb.value);
    });
  }

  function updateSubfieldBtnLabel() {
    if (selectedSubfields.size === 0) {
      els.subfieldBtn.textContent = "No subfields selected";
    } else if (selectedSubfields.size === allSubfields.length) {
      els.subfieldBtn.textContent = "All Subfields";
    } else if (selectedSubfields.size === 1) {
      const code = Array.from(selectedSubfields)[0];
      els.subfieldBtn.textContent = SUBFIELD_NAMES[code] || code;
    } else if (selectedSubfields.size === 2) {
      els.subfieldBtn.textContent = Array.from(selectedSubfields).map(c => SUBFIELD_NAMES[c] || c).join(", ");
    } else {
      const first = Array.from(selectedSubfields)[0];
      els.subfieldBtn.textContent = (SUBFIELD_NAMES[first] || first) + " +" + (selectedSubfields.size - 1) + " more";
    }
  }

  /* ---------- Language multi-select helpers ---------- */
  function syncLanguages() {
    els.languageList.querySelectorAll("input").forEach((cb) => {
      cb.checked = selectedLanguages.has(cb.value);
    });
    updateLanguageBtnLabel();
  }

  function updateLanguageBtnLabel() {
    const chosen = Array.from(selectedLanguages).map(languageName);
    if (chosen.length === 0) els.languageBtn.textContent = "No languages selected";
    else if (chosen.length === allLanguages.length) els.languageBtn.textContent = "All Languages";
    else if (chosen.length <= 2) els.languageBtn.textContent = chosen.join(", ");
    else els.languageBtn.textContent = chosen[0] + " +" + (chosen.length - 1) + " more";
  }

  /* ---------- Sort ---------- */
  // "Best match" only means something when there are words to match.
  function settleSort() {
    const searching = els.globalSearch.value.trim() !== "";
    if (!searching && state.sortKey === "relevance") sortChosen = false;
    if (!sortChosen) {
      state.sortKey = searching ? "relevance" : "date";
      state.sortDir = "desc";
    }
    els.sortSelect.querySelector('option[value="relevance-desc"]').disabled = !searching;
    // A column header can pick an order the menu doesn't list (title, Z to A)
    els.sortSelect.value = state.sortKey + "-" + state.sortDir;
    if (els.sortSelect.selectedIndex < 0) els.sortSelect.value = "";
  }

  /* ---------- URL persistence ---------- */
  function filterParams() {
    const params = new URLSearchParams();
    const g = els.globalSearch.value.trim();
    if (g) params.set("q", g);
    const ft = els.titleFilter.value.trim();
    if (ft) params.set("title", ft);
    const fa = els.authorFilter.value.trim();
    if (fa) params.set("author", fa);
    const fr = els.reviewerFilter.value.trim();
    if (fr) params.set("reviewer", fr);

    // Use the shorter side of the selection. A missing filter means all.
    if (!selectedJournals.size && allJournals.length) params.set("j", "-");
    else if (selectedJournals.size < allJournals.length) {
      const omit = selectedJournals.size > allJournals.length / 2;
      for (const name of allJournals) {
        if (selectedJournals.has(name) !== omit) params.append(omit ? "omit" : "j", journalIds.get(name));
      }
    }
    if (selectedSubfields.size < allSubfields.length)
      params.set("subfield", Array.from(selectedSubfields).join(",") || "-");
    if (selectedLanguages.size < allLanguages.length)
      params.set("language", Array.from(selectedLanguages).join(",") || "-");

    const y1 = els.yearFrom.value;
    if (y1) params.set("year_from", y1);
    const y2 = els.yearTo.value;
    if (y2) params.set("year_to", y2);

    const ac = els.accessFilter.value;
    if (ac) params.set("access", ac);
    const showReviews = els.typeReview.checked;
    const showSymposia = els.typeSymposium.checked;
    if (showReviews && !showSymposia) params.set("type", "review");
    else if (showSymposia && !showReviews) params.set("type", "symposium");
    else if (!showReviews && !showSymposia) params.set("type", "-");
    if (els.groupBooks.checked) params.set("group", "book");
    return params;
  }

  function syncToUrl(replace = false) {
    editing = false;
    settleSort();
    const params = filterParams();
    if (sortChosen) params.set("sort", state.sortKey + "-" + state.sortDir);
    if (state.page > 1) params.set("page", state.page);
    if (state.perPage !== 25) params.set("per_page", state.perPage);
    const hash = params.toString();
    if (hash === window.location.hash.slice(1)) return;
    const url = window.location.pathname + (hash ? "#" + hash : "");
    if (replace) history.replaceState(null, "", url);
    else history.pushState(null, "", url);
  }

  function legacyJournals(value) {
    if (journalIds.has(value)) return [value];
    // Same longest complete match as db.legacy_journals.
    const parts = value.split(",");
    const width = allJournals.reduce((n, name) => Math.max(n, name.split(",").length), 1);
    const next = new Map([[parts.length, null]]);
    for (let i = parts.length - 1; i >= 0; --i) {
      for (let j = Math.min(i + width, parts.length); j > i; --j) {
        if (next.has(j) && journalIds.has(parts.slice(i, j).join(","))) {
          next.set(i, j);
          break;
        }
      }
    }
    const names = [];
    for (let i = 0; next.get(i); i = next.get(i)) names.push(parts.slice(i, next.get(i)).join(","));
    return names;
  }

  function readFromUrl() {
    clearFilters();
    const params = new URLSearchParams(window.location.hash.slice(1));
    const advanced = ["title", "author", "reviewer", "type", "access"].some(k => params.has(k));
    els.advancedPanel.classList.toggle("open", advanced);
    els.advancedToggle.setAttribute("aria-expanded", String(advanced));
    els.groupBooks.checked = params.get("group") === "book";
    els.advancedToggle.textContent = advanced ? "Hide Advanced Search" : "Advanced Search";

    if (params.has("q")) els.globalSearch.value = params.get("q");
    if (params.has("title")) els.titleFilter.value = params.get("title");
    if (params.has("author")) els.authorFilter.value = params.get("author");
    if (params.has("reviewer")) els.reviewerFilter.value = params.get("reviewer");

    if (params.has("subfield")) {
      const codes = params.get("subfield").split(",");
      selectedSubfields = new Set(codes.filter((c) => allSubfields.includes(c)));
      syncSubfieldCheckboxes();
      updateSubfieldBtnLabel();
    }

    if (params.has("j") || params.has("omit") || params.has("journals")) {
      const omit = params.has("omit");
      const ids = new Set(params.getAll(omit ? "omit" : "j"));
      if (ids.size) {
        const matches = allJournals.filter(n => ids.has(journalIds.get(n)));
        selectedJournals = new Set(matches.length !== ids.size || (omit && params.has("j")) ? []
          : omit ? allJournals.filter(n => !ids.has(journalIds.get(n))) : matches);
      } else {
        selectedJournals = new Set(legacyJournals(params.get("journals")));
      }
      syncCheckboxes();
      updateJournalBtnLabel();
    }

    if (params.has("language")) {
      const codes = params.get("language").split(",");
      selectedLanguages = new Set(codes.filter((c) => allLanguages.includes(c)));
      syncLanguages();
    }

    if (params.has("year")) {
      const parts = params.get("year").split("-");
      if (parts[0]) els.yearFrom.value = parts[0];
      if (parts[1]) els.yearTo.value = parts[1];
    }

    if (params.has("year_from")) els.yearFrom.value = params.get("year_from");
    if (params.has("year_to")) els.yearTo.value = params.get("year_to");
    if (params.has("access")) els.accessFilter.value = params.get("access");
    if (params.has("type")) {
      const tp = params.get("type");
      els.typeReview.checked = (tp === "review");
      els.typeSymposium.checked = (tp === "symposium");
    }

    if (params.has("sort")) {
      const sp = params.get("sort").split("-");
      if (sp.length === 2 && ["date","relevance","added","author","reviewer","title","journal"].includes(sp[0]) && ["asc","desc"].includes(sp[1])) {
        state.sortKey = sp[0];
        state.sortDir = sp[1];
        sortChosen = true;
      }
    }

    if (params.has("page")) {
      state.page = Math.max(1, parseInt(params.get("page"), 10) || 1);
    }

    if (["25", "50", "100"].includes(params.get("per_page"))) {
      state.perPage = parseInt(params.get("per_page"), 10) || 25;
      els.perPageSelect.value = state.perPage;
    }
  }

  /* ---------- Filter indicator ---------- */
  function updateFilterIndicator() {
    const active = [];
    if (els.globalSearch.value.trim()) active.push("search");
    if (els.titleFilter.value.trim()) active.push("title");
    if (els.authorFilter.value.trim()) active.push("author");
    if (els.reviewerFilter.value.trim()) active.push("reviewer");
    if (selectedSubfields.size < allSubfields.length) active.push("subfield");
    if (selectedJournals.size < allJournals.length) active.push("journals");
    if (selectedLanguages.size < allLanguages.length) active.push("language");
    if (els.yearFrom.value || els.yearTo.value) active.push("year");
    if (els.accessFilter.value) active.push("access");
    if (!els.typeReview.checked || !els.typeSymposium.checked) active.push("type");

    const secondary = active.filter(name => name !== "search").length;
    els.filtersToggle.textContent = "Filters (" + secondary + ")";
    if (active.length > 0) {
      els.filterIndicator.textContent = active.length + " filter" + (active.length > 1 ? "s" : "") + " active";
      els.shareBtn.style.display = "";
    } else {
      els.filterIndicator.textContent = "";
      els.shareBtn.style.display = els.groupBooks.checked || sortChosen || state.page > 1 || state.perPage !== 25 ? "" : "none";
    }
  }

  /* ---------- Render ---------- */
  function renderResults(data) {
    const total = data.total;
    const reviews = data.reviews;
    const totalPages = data.total_pages;

    const grouped = data.review_total !== undefined;
    if (grouped) {
      els.resultCount.textContent = total.toLocaleString() + (total === 1 ? " book" : " books") +
        " · " + data.review_total.toLocaleString() + (data.review_total === 1 ? " matching review" : " matching reviews") +
        (totalPages > 1 ? " · Page " + data.page + " of " + totalPages.toLocaleString() : "");
    } else if (total < totalReviews) {
      els.resultCount.textContent = "Page " + data.page + " of " + totalPages.toLocaleString() +
        " \u2014 " + total.toLocaleString() + " results";
    } else {
      els.resultCount.textContent = total.toLocaleString() + " entries";
    }

    document.querySelectorAll("th[data-sort]").forEach((th) => {
      th.classList.remove("sort-asc", "sort-desc");
      if (th.dataset.sort === state.sortKey) {
        th.classList.add(state.sortDir === "asc" ? "sort-asc" : "sort-desc");
        th.setAttribute("aria-sort", state.sortDir === "asc" ? "ascending" : "descending");
      } else {
        th.setAttribute("aria-sort", "none");
      }
    });

    // Empty state
    if (els.resultsMessage) {
      if (total === 0) {
        els.resultsMessage.textContent = "No reviews match your search. Try broadening your filters or clearing them.";
        els.resultsMessage.hidden = false;
      } else {
        els.resultsMessage.hidden = true;
      }
    }

    function reviewRow(r) {
      let html = "";
      const expanded = state.expandedId === r.id;
      html += '<tr class="review-row' + (expanded ? " expanded" : "") + '" data-id="' + r.id + '">';
      html += "<td>";
      if (r.link) {
        html += '<a class="title-link" href="' + esc(r.link) + '" target="_blank" rel="noopener">' + esc(r.title) + "</a>";
      } else if (r.work_slug) {
        html += '<a class="title-link" href="/book/' + encodeURIComponent(r.work_slug) + '">' + esc(r.title) + '</a>';
      } else {
        html += esc(r.title);
      }
      if (r.book_slug && !grouped) {
        html += ' <a class="book-count" href="/book/' + encodeURIComponent(r.book_slug) +
          '" title="All reviews of this book">' + r.book_reviews + " reviews</a>";
      }
      html += ' <button type="button" class="info-btn" aria-expanded="' + expanded +
        '" aria-label="' + (expanded ? "Less" : "Info") + ' for ' + esc(r.title) + '">' +
        (expanded ? "Less" : "Info") + "</button>";
      html += "</td>";
      html += "<td>" + nameLink("author", r.author) + "</td>";
      html += '<td class="reviewer"><span class="mobile-only">Reviewed by </span>' +
        (nameLink("reviewer", r.reviewer) || "—") + "</td>";
      html += "<td>" + nameLink("journal", r.journal) + "</td>";
      html += '<td class="date"><span>' + esc(r.date_label) + '</span><span class="mobile-only access-note">' +
        esc(r.access || "Access unknown") + "</span></td>";
      html += "</tr>";
      if (expanded) {
        html += '<tr class="detail-row"><td colspan="5"><div class="detail-content">';
        if (r.summary) html += '<p class="summary">' + esc(r.summary) + "</p>";
        if (r.citation) {
          html += '<p class="citation"><em>' + esc(r.journal) + "</em>, " + esc(r.citation) + "</p>";
        }
        if (r.subfield) {
          html += '<span class="subfield-badge subfield-' + r.subfield + '">' + esc(SUBFIELD_NAMES[r.subfield] || r.subfield) + '</span> ';
        }
        if (r.subfield2) {
          html += '<span class="subfield-badge subfield-' + r.subfield2 + '">' + esc(SUBFIELD_NAMES[r.subfield2] || r.subfield2) + '</span> ';
        }
        if (r.type === "symposium") {
          html += '<span class="access-badge badge-symposium">Symposium</span> ';
        }
        if (r.access) {
          const cls = r.access.toLowerCase() === "open" ? "badge-open" : "badge-restricted";
          html += '<span class="access-badge ' + cls + '">' + esc(r.access) + "</span> ";
        }
        if (r.link) {
          const readLabel = r.link_search ? "Search for this review"
            : (r.type === "symposium" ? "Read Contribution" : "Read Review");
          html += '<a class="read-link" href="' + esc(r.link) + '" target="_blank" rel="noopener">' + readLabel + ' &rarr;</a> ';
        }
        if (r.work_slug) html += '<a class="read-link" href="/book/' + encodeURIComponent(r.work_slug) + '">Book details &amp; reviews &rarr;</a> ';
        else if (r.title) html += '<a class="read-link find-book-link" tabindex="0" role="link" data-title="' + esc(r.title) + '">Search by title &rarr;</a> ';
        if (r.title) html += '<a class="read-link follow-link" data-slug="' + esc(r.work_slug) + '" tabindex="0" role="link" data-title="' + esc(r.title) + '" data-author="' + esc(r.author || '') + '">&#128276; Alert me about new reviews</a>';
        if (r.type === "symposium" && r.peers && r.peers.length > 0) {
          html += '<div class="symposium-peers"><strong>Other contributions:</strong><ul>';
          r.peers.forEach(function(p) {
            html += "<li>" + esc(p.reviewer);
            if (p.title && p.title !== r.title) html += ' &mdash; &ldquo;' + esc(p.title) + '&rdquo;';
            if (p.link) html += ' <a href="' + esc(p.link) + '" target="_blank" rel="noopener">Read &rarr;</a>';
            html += "</li>";
          });
          html += "</ul></div>";
        }
        html += "</div></td></tr>";
      }
      return html;
    }

    if (grouped) {
      // Page boundaries come from the server. Preserve the first hit's rank
      // and keep unkeyed entries separate even if their titles coincide.
      const groups = new Map();
      for (const row of reviews) {
        const key = row.work_slug || row.id;
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(row);
      }
      let html = "";
      for (const rows of groups.values()) {
        const first = rows[0];
        const open = openBooks.has(first.id);
        const title = first.work_slug ?
          '<a class="title-link" href="/book/' + encodeURIComponent(first.work_slug) + '">' +
          esc(first.title) + '</a>' : esc(first.title);
        const count = rows.length.toLocaleString() + (rows.length === 1 ? " review" : " reviews");
        html += '<tr class="book-group"><td colspan="5"><div class="book-line"><div>' + title +
          (first.author ? '<span class="group-author">' + esc(first.author) + '</span>' : "") +
          '</div><button type="button" class="group-toggle" data-group="' + first.id +
          '" aria-expanded="' + open + '" aria-label="' + (open ? "Hide " : "Show ") + count +
          ' for ' + esc(first.title) + '">' + count + '</button></div></td></tr>';
        if (open) html += rows.map(reviewRow).join("");
      }
      els.tbody.innerHTML = html;
    } else {
      els.tbody.innerHTML = reviews.map(reviewRow).join("");
    }
    els.tbody.querySelectorAll(".group-toggle").forEach(button => {
      button.addEventListener("click", () => {
        const id = Number(button.dataset.group);
        if (openBooks.has(id)) openBooks.delete(id);
        else openBooks.add(id);
        renderResults(data);
        els.tbody.querySelector('[data-group="' + id + '"]').focus({ preventScroll: true });
      });
    });

    els.tbody.querySelectorAll(".review-row").forEach((tr) => {
      tr.addEventListener("click", (e) => {
        // Don't expand when clicking external links or name-links
        if (e.target.closest("a")) return;
        const id = parseInt(tr.dataset.id, 10);
        const opening = state.expandedId !== id;
        state.expandedId = opening ? id : null;
        renderResults(data);
        els.tbody.querySelector('[data-id="' + id + '"] .info-btn').focus({ preventScroll: true });
        if (opening && typeof goatcounter !== "undefined" && goatcounter.count) {
          const label = tr.querySelector("td").textContent.replace(/\s*Info\s*$/, "").trim() || "unknown";
          goatcounter.count({ path: "info-" + label, event: true });
        }
      });
    });

    const onActivate = (a, fn) => {
      a.addEventListener("click", fn);
      a.addEventListener("keydown", (e) => {
        if (e.key === "Enter" || e.key === " ") { e.preventDefault(); fn(e); }
      });
    };

    els.tbody.querySelectorAll(".find-book-link").forEach((a) => {
      onActivate(a, (e) => {
        e.stopPropagation();
        const title = a.dataset.title;
        clearFilters();
        els.titleFilter.value = title;
        if (!els.advancedPanel.classList.contains("open")) {
          els.advancedPanel.classList.add("open");
          els.advancedToggle.textContent = "Hide Advanced Search";
        }
        state.sortKey = "date";
        state.sortDir = "desc";
        state.page = 1;
        state.expandedId = null;
        syncToUrl();
        fetchAndRender();
      });
    });

    els.tbody.querySelectorAll(".follow-link").forEach((a) => {
      onActivate(a, (e) => {
        e.stopPropagation();
        const holder = a.parentNode;
        const existing = holder.querySelector(".follow-form");
        if (existing) { existing.remove(); return; }
        const title = a.dataset.title;
        const author = a.dataset.author;
        const openedAt = Date.now();
        const div = document.createElement("div");
        div.className = "follow-form";
        let opts = '<label><input type="radio" name="ftype" value="book" checked> New reviews of <em>' + esc(title) + "</em>" +
          (a.dataset.slug ? (author ? " by " + esc(author) : "") : " (title match only)") + "</label>";
        if (author) opts += '<label><input type="radio" name="ftype" value="author"> Any new review of a book by ' + esc(author) + "</label>";
        div.innerHTML =
          '<p class="follow-blurb">Get an email when we index new reviews. ' +
          (author ? "(Authors: this is the easiest way to hear about reviews of your own books.)" : "") + "</p>" +
          opts +
          '<label for="follow-email">Email address</label>' +
          '<div class="follow-row"><input id="follow-email" type="email" autocomplete="email" placeholder="you@example.edu" required> ' +
          '<button type="button">Alert me</button></div>' +
          '<div class="hp-field" aria-hidden="true"><label>Website' +
          '<input type="text" class="hp" tabindex="-1" autocomplete="off"></label></div>' +
          '<p class="follow-msg" role="status" style="display:none;"></p>';
        div.addEventListener("click", (ev) => ev.stopPropagation());
        holder.appendChild(div);
        const btn = div.querySelector("button");
        const doSubmit = () => {
          const email = div.querySelector("input[type=email]").value.trim();
          const ftype = div.querySelector("input[name=ftype]:checked").value;
          const value = ftype === "book" ? title : author;
          const msg = div.querySelector(".follow-msg");
          if (!email) { msg.textContent = "Please enter your email address."; msg.style.display = "block"; return; }
          const fd = new FormData();
          fd.append("email", email); fd.append("type", ftype); fd.append("value", value);
          if (ftype === "book" && a.dataset.slug) fd.append("book_slug", a.dataset.slug);
          const hp = div.querySelector(".hp");
          fd.append("website", hp ? hp.value : "");
          fd.append("ts", String(openedAt));
          btn.disabled = true;
          fetch("/follow", { method: "POST", body: fd })
            .then((r) => r.json())
            .then((j) => {
              msg.textContent = j.message || j.error || "Something went wrong.";
              msg.style.display = "block";
              if (j.ok) { div.querySelector(".follow-row").style.display = "none"; }
              else { btn.disabled = false; }
              if (j.ok && typeof goatcounter !== "undefined" && goatcounter.count) {
                goatcounter.count({ path: "follow-" + ftype, event: true });
              }
            })
            .catch(() => { msg.textContent = "Network error — please try again."; msg.style.display = "block"; btn.disabled = false; });
        };
        btn.addEventListener("click", doSubmit);
        div.querySelector("input[type=email]").addEventListener("keydown", (ev) => {
          if (ev.key === "Enter") { ev.preventDefault(); doSubmit(); }
        });
      });
    });

    els.tbody.querySelectorAll(".name-link").forEach((a) => {
      onActivate(a, (e) => {
        e.stopPropagation();
        const type = a.dataset.type;
        const value = a.dataset.value || a.textContent;
        if (type === "journal") {
          selectedJournals = new Set([value]);
          syncCheckboxes();
          updateJournalBtnLabel();
        } else if (type === "author") {
          els.authorFilter.value = value;
          if (!els.advancedPanel.classList.contains("open")) {
            els.advancedPanel.classList.add("open");
            els.advancedToggle.setAttribute("aria-expanded", "true");
            els.advancedToggle.textContent = "Hide Advanced Search";
          }
        } else if (type === "reviewer") {
          els.reviewerFilter.value = value;
          if (!els.advancedPanel.classList.contains("open")) {
            els.advancedPanel.classList.add("open");
            els.advancedToggle.setAttribute("aria-expanded", "true");
            els.advancedToggle.textContent = "Hide Advanced Search";
          }
        }
        state.page = 1;
        state.expandedId = null;
        syncToUrl();
        fetchAndRender();
      });
    });

    els.tbody.querySelectorAll(".read-link").forEach((a) => {
      a.addEventListener("click", () => {
        if (typeof goatcounter !== "undefined" && goatcounter.count) {
          const label = a.closest(".detail-row").previousElementSibling.querySelector("td").textContent || "unknown";
          goatcounter.count({ path: "click-" + label, event: true });
        }
      });
    });

    state.page = data.page;
    renderPagination(totalPages);
  }

  function renderPagination(totalPages) {
    if (totalPages <= 1) { els.pagination.innerHTML = ""; return; }

    const pages = [];
    const p = state.page;
    pages.push(1);
    if (p > 3) pages.push("...");
    for (let i = Math.max(2, p - 1); i <= Math.min(totalPages - 1, p + 1); i++) pages.push(i);
    if (p < totalPages - 2) pages.push("...");
    if (totalPages > 1) pages.push(totalPages);

    let html = '<button class="page-btn" data-p="' + (p - 1) + '"' + (p === 1 ? " disabled" : "") + '>&laquo;</button>';
    pages.forEach((pg) => {
      if (pg === "...") {
        html += '<span class="page-ellipsis">&hellip;</span>';
      } else {
        html += '<button class="page-btn' + (pg === p ? " active" : "") + '" data-p="' + pg + '">' + pg + "</button>";
      }
    });
    html += '<button class="page-btn" data-p="' + (p + 1) + '"' + (p === totalPages ? " disabled" : "") + '>&raquo;</button>';

    els.pagination.innerHTML = html;
    els.pagination.querySelectorAll(".page-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const np = parseInt(btn.dataset.p, 10);
        if (np >= 1 && np <= totalPages) {
          state.page = np;
          syncToUrl();
          fetchAndRender(true);
        }
      });
    });
  }

  /* ---------- Clear ---------- */
  function clearFilters() {
    clearTimeout(timer);
    clearTimeout(checkboxTimer);
    editing = false;
    els.groupBooks.checked = false;
    state.perPage = 25;
    els.perPageSelect.value = "25";
    if (els.journalFilter) {
      els.journalFilter.value = "";
      els.journalList.querySelectorAll(".journal-option").forEach(label => { label.style.display = ""; });
    }
    els.globalSearch.value = "";
    els.titleFilter.value = "";
    els.authorFilter.value = "";
    els.reviewerFilter.value = "";
    els.yearFrom.value = "";
    els.yearTo.value = "";
    els.accessFilter.value = "";
    els.typeReview.checked = true;
    els.typeSymposium.checked = true;
    selectedSubfields = new Set(allSubfields);
    syncSubfieldCheckboxes();
    updateSubfieldBtnLabel();
    selectedJournals = new Set(allJournals);
    syncCheckboxes();
    updateJournalBtnLabel();
    selectedLanguages = new Set(allLanguages);
    syncLanguages();
    sortChosen = false;
    state.page = 1;
    state.expandedId = null;
  }
})();
