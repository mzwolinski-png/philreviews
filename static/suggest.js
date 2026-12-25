/* The correction and add-a-review forms: shows the questions that fit, sends the answers. */
(function () {
  "use strict";
  const form = document.getElementById("suggest-form");
  if (!form) return;
  const openedAt = Date.now();
  const entry = form.elements.entry;
  const message = document.getElementById("suggest-message");
  const kind = () => (form.querySelector("[name=kind]:checked") || form.querySelector("[name=kind][type=hidden]") || {}).value || "";

  function field(name) { return form.elements[name]; }
  function fill(name, value) {
    const el = field(name);
    if (el) { el.value = value || ""; el.dataset.was = el.value; }
  }

  // Each block names the answers it belongs to: data-kinds, and data-target "book" or "entry".
  function show() {
    const chosen = kind();
    const target = entry && entry.value ? "entry" : "book";
    form.querySelectorAll("[data-kinds]").forEach((block) => {
      const fits = block.dataset.kinds.split(" ").includes(chosen) &&
        (!block.dataset.target || block.dataset.target === target);
      block.hidden = !fits;
      block.querySelectorAll("input, select, textarea").forEach((el) => { el.disabled = !fits; });
    });
    const which = document.getElementById("which-review");
    if (which) which.hidden = target === "entry" || !form.querySelector("[data-needs=entry] input:checked");
  }

  function choose() {
    const o = entry.selectedOptions[0];
    if (o && o.value) {
      fill("reviewer_first_name", o.dataset.first);
      fill("reviewer_last_name", o.dataset.last);
      fill("publication_date", o.dataset.date);
    }
    show();
  }

  if (entry) { entry.addEventListener("change", choose); choose(); }
  form.querySelectorAll("[data-was]").forEach((el) => { el.dataset.was = el.value; });
  form.addEventListener("change", (ev) => { if (ev.target.name === "kind") show(); });
  show();

  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    const data = new FormData();
    data.append("kind", kind());
    form.querySelectorAll("input:not([type=radio]), select, textarea, [name=relation]:checked").forEach((el) => {
      if (el.disabled || el.name === "kind" || !el.name) return;
      // Boxes filled in for the reader count only once changed.
      if ("was" in el.dataset && el.value.trim() === el.dataset.was.trim()) return;
      data.append(el.name, el.value);
    });
    data.append("ts", String(openedAt));
    const button = form.querySelector("button");
    button.disabled = true;
    message.textContent = "Sending…";
    fetch("/suggest", { method: "POST", body: data })
      .then((r) => r.json())
      .then((j) => {
        message.textContent = j.message || j.error || "Something went wrong. Please try again.";
        if (!j.ok) { button.disabled = false; return; }
        if (j.known) {
          const a = document.createElement("a");
          a.href = j.known;
          a.textContent = "See it here";
          message.append(" ", a, ".");
          button.disabled = false;
          return;
        }
        form.querySelectorAll("fieldset, .field, button").forEach((el) => { el.hidden = true; });
        document.getElementById("suggest-back").hidden = false;
        message.focus();
        if (window.goatcounter && window.goatcounter.count) window.goatcounter.count({ path: "suggest-" + data.get("kind"), event: true });
      })
      .catch(() => { message.textContent = "We couldn’t send that. Please check your connection and try again."; button.disabled = false; });
  });
})();
