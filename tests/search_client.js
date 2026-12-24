// Run with node tests/search_client.js. Exercise the shipped event handlers
// with a minimal DOM, a synthetic journal catalog and no network requests.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const journals = Array.from({length: 500}, (_, i) => ({
  name: ["Mind", "Ethics", "Ethics, Place and Environment"][i] || "Journal " + i,
  id: String(i).padStart(20, "0"), count: 1
}));
const listeners = {};
const fields = {};
const requests = [];
const changes = [];
const location = {pathname: "/", hash: "#journals=Ethics%2C+Place+and+Environment&page=2&per_page=100&type=review&year=1980-2000"};
function element() {
  return {
    style: {}, value: "", setAttribute() {}, focus() {}, classList: {toggle() {}, remove() {}, add() {}},
    querySelectorAll: () => [], querySelector: () => ({classList: {toggle() {}}}),
    addEventListener(name, fn) { this[name] = fn; },
    set textContent(value) { this.innerHTML = String(value); },
    get textContent() { return this.innerHTML; }
  };
}
function record(method, url) {
  changes.push(method);
  location.hash = url.slice(1);
}
const context = {
  URLSearchParams, AbortController, clearTimeout, setTimeout, console,
  document: {
    body: element(),
    addEventListener(name, fn) { listeners[name] = fn; },
    getElementById(id) { return fields[id] ||= element(); },
    querySelectorAll: () => [], createElement: element
  },
  window: {location, addEventListener(name, fn) { listeners[name] = fn; }},
  history: {
    pushState: (_, unused, url) => record("push", url),
    replaceState: (_, unused, url) => record("replace", url)
  },
  async fetch(url, opts) {
    if (url.startsWith("/api/metadata")) {
      return {ok: true, json: () => ({journals, total: 500, languages: [{code: "en", count: 500}]})};
    }
    const params = opts.body || new URLSearchParams(url.split("?")[1]);
    requests.push({url, params, method: opts.method || "GET"});
    return {ok: true, json: () => ({page: Number(params.get("page")), total: 500, total_pages: 5, reviews: []})};
  }
};
vm.runInNewContext(fs.readFileSync(path.join(__dirname, "../static/app.js"), "utf8"), context);
const last = () => requests.at(-1).params;
function restore(hash) {
  location.hash = hash;
  listeners.popstate();
}
async function run() {
  await listeners.DOMContentLoaded();
  assert.deepEqual(last().getAll("j"), [journals[2].id]);
  assert.equal(last().get("year_to"), "2000");
  assert.equal(last().get("page"), "2");
  assert.equal(last().get("per_page"), "100");
  fields["filter-type-review"].checked = false;
  fields["filter-type-review"].change();
  assert.equal(last().get("type"), "-");
  assert.match(location.hash, /per_page=100/);
  assert.equal(changes.at(-1), "push");
  fields["journal-select-none"].click();
  assert.equal(last().get("j"), "-");
  const empty = location.hash;
  restore("");
  assert.equal(last().get("per_page"), "25");
  assert.equal(last().has("type"), false);
  assert.equal(last().has("year_from"), false);
  assert.equal(last().has("j"), false);
  restore(empty);
  assert.equal(fields["journal-select-btn"].textContent, "No journals selected");
  assert.equal(last().get("type"), "-");
  fields["group-books"].checked = true;
  fields["group-books"].change();
  assert.equal(last().get("group"), "book");
  assert.match(location.hash, /group=book/);
  restore("");
  assert.equal(fields["group-books"].checked, false);
  restore("#group=book");
  assert.equal(fields["group-books"].checked, true);
  restore("#omit=" + journals[0].id + "&sort=added-desc");
  assert.deepEqual(last().getAll("omit"), [journals[0].id]);
  assert.equal(last().get("sort"), "added");
  assert.ok(requests.at(-1).url.length < 120);
  restore("#" + journals.slice(0, 225).map(j => "j=" + j.id).join("&"));
  assert.equal(requests.at(-1).method, "POST");
  assert.equal(last().getAll("j").length, 225);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(fields.loading.style.display, "none");
  // A plain visit should reuse the server page and build Sources only on open.
  location.hash = "";
  requests.length = 0;
  fields["initial-page"] = {textContent: JSON.stringify({
    reviews: [], page: 1, total: 500, per_page: 25, total_pages: 20
  })};
  fields["source-panel"].hidden = true;
  await listeners.DOMContentLoaded();
  assert.equal(requests.length, 0);
  assert.equal(fields["sources-grid"].innerHTML, undefined);
  fields["sources-toggle"].click();
  assert.match(fields["sources-grid"].innerHTML, /Ethics, Place and Environment/);
  fields["sources-toggle"].click();
  fields["sources-toggle"].click();
  assert.equal(fields["source-panel"].hidden, false);
  location.hash = "#q=Rawls";
  await listeners.DOMContentLoaded();
  assert.equal(last().get("q"), "Rawls");
  fields["initial-page"].textContent = "truncated";
  location.hash = "";
  await listeners.DOMContentLoaded();
  assert.equal(requests.length, 2);
  // Dynamic titles, expanded actions and symposium peers use the same
  // classification as the server. Internal navigation stays unmarked.
  const tbody = fields["review-tbody"];
  const row = {...element(), dataset: {id: "1"}};
  const find = {...element(), dataset: {title: "Private"}};
  tbody.querySelectorAll = selector => {
    if (selector === ".review-row") return [row];
    if (selector === ".find-book-link") return [find];
    return [];
  };
  tbody.querySelector = element;
  fields["initial-page"].textContent = JSON.stringify({
    page: 1, total: 3, per_page: 25, total_pages: 1,
    reviews: [
      {id: 1, type: "symposium", title: "Panel", link: "https://example.org/panel",
       peers: [{type: "symposium", link: "https://example.org/peer"},
               {type: "symposium", link: "https://example.org/find", link_search: true}]},
      {id: 2, type: "review", title: "Book", link: "https://example.org/review"},
      {id: 3, type: "review", title: "Other", work_slug: "other"}
    ]
  });
  await listeners.DOMContentLoaded();
  assert.match(tbody.innerHTML, /review" data-pr-link="review"/);
  assert.match(tbody.innerHTML, /href="\/book\/other">/);
  row.click({target: {closest: () => null}});
  assert.equal(tbody.innerHTML.match(/data-pr-link="symposium"/g).length, 3);
  assert.match(tbody.innerHTML, /find" data-pr-link="lookup"/);
  let titleSearches = 0;
  context.window.philClicks = {titleSearch: () => titleSearches++};
  fields["advanced-panel"].classList.contains = () => true;
  find.keydown({key: "Enter", preventDefault() {}, stopPropagation() {}});
  assert.equal(titleSearches, 1);
  console.log("Search client checks passed");
}
run().catch(error => { console.error(error); process.exitCode = 1; });
