// Run with node tests/clicks.js. No network or analytics service involved.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const events = [];
const hooks = {};
const location = new URL("https://philreviews.org/book/private?q=private#secret");
const window = {};
const document = {
  title: "Private title",
  currentScript: {dataset: {source: "book"}},
  addEventListener(name, fn) { assert.ok(!hooks[name]); hooks[name] = fn; },
  createElement() {
    return {
      set textContent(text) { this.innerHTML = text; },
      addEventListener() {}, querySelector() { return this; }
    };
  }
};
for (const file of ["clicks.js", "follow.js"]) {
  vm.runInNewContext(fs.readFileSync(path.join(__dirname, "../static", file), "utf8"),
                     {document, window, location});
}
function activate(kind, url, type = "click", button = 0, defaultPrevented = false) {
  const link = new URL(url, location);
  link.dataset = {prLink: kind};
  const target = {closest(selector) { return selector === "a[href]" ? link : null; }};
  hooks[type]({target, type, button, defaultPrevented});
}
const external = "https://example.org/review?token=private";
activate("review", external); // tracker still loading
window.goatcounter = {count: event => events.push({...event})};
activate("review", external);
activate("review", external, "auxclick", 1);
activate("review", external, "auxclick", 2);
activate("review", external, "click", 1);
activate("review", external, "click", 0, true);
activate("symposium", external);
activate("lookup", "https://www.google.com/search?q=private");
activate(undefined, "#reviews");
activate(undefined, "/book/another#group");
activate(undefined, external);
activate("unknown", external);
activate("review", "/confirm/private");
activate("review", "mailto:private@example.com");
hooks.click({target: {closest: () => null}, type: "click", button: 0});
let form;
const holder = {
  querySelector: () => form,
  appendChild(div) { form = div; form.remove = () => { form = null; }; }
};
assert.equal(window.toggleFollowForm(holder, {title: "private"}), true);
assert.equal(window.toggleFollowForm(holder, {title: "private"}), false);
assert.deepEqual(events, [
  "review-outbound-book", "review-outbound-book", "symposium-outbound-book",
  "review-lookup-book", "book-details-book", "alert-open-book"
].map(path => ({path, title: path, referrer: "", event: true, no_session: true})));
window.goatcounter.count = () => { throw Error("blocked"); };
activate("review", external);
console.log("Click event checks passed");
