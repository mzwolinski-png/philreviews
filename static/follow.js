/* "Alert me about new reviews", on search results and book pages. */
(function () {
  "use strict";

  function esc(s) {
    const d = document.createElement("div");
    d.textContent = s || "";
    return d.innerHTML.replace(/"/g, "&quot;");
  }

  // "Matt Zwolinski and John Tomasi" is two people to follow. If any part does
  // not look like a full name, keep the byline whole.
  function authors(byline) {
    const parts = byline.split(/,?\s+(?:and|&)\s+|,\s+(?!(?:Jr|Sr|II|III|IV)\b|[A-Z]\.)/).map(s => s.trim()).filter(Boolean);
    return parts.length > 1 && parts.every(p => /\S\s+\S/.test(p)) ? parts : [byline];
  }

  window.toggleFollowForm = function (holder, data) {
    const existing = holder.querySelector(".follow-form");
    if (existing) { existing.remove(); return false; }
    const title = data.title;
    const author = data.author || "";
    const names = author ? authors(author) : [];
    const openedAt = Date.now();
    const div = document.createElement("div");
    div.className = "follow-form";
    let opts = '<label><input type="radio" name="ftype" value="book" checked> New reviews of <em>' + esc(title) + "</em>" +
      (data.slug ? (author ? " by " + esc(author) : "") : " (title match only)") + "</label>";
    names.forEach((name, i) => {
      opts += '<label><input type="radio" name="ftype" value="' + i + '"> Any new review of a book by ' + esc(name) + "</label>";
    });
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
    const input = div.querySelector("input[type=email]");
    const msg = div.querySelector(".follow-msg");
    const say = (text) => { msg.textContent = text; msg.style.display = "block"; };
    const submit = () => {
      const email = input.value.trim();
      const pick = div.querySelector("input[name=ftype]:checked").value;
      const type = pick === "book" ? "book" : "author";
      if (!email) { say("Please enter your email address."); return; }
      const fd = new FormData();
      fd.append("email", email);
      fd.append("type", type);
      fd.append("value", type === "book" ? title : names[Number(pick)]);
      if (type === "book" && data.slug) fd.append("book_slug", data.slug);
      fd.append("website", div.querySelector(".hp").value);
      fd.append("ts", String(openedAt));
      btn.disabled = true;
      fetch("/follow", { method: "POST", body: fd })
        .then((r) => r.json())
        .then((j) => {
          say(j.message || j.error || "Something went wrong.");
          if (j.ok) div.querySelector(".follow-row").style.display = "none";
          else btn.disabled = false;
          if (j.ok && typeof goatcounter !== "undefined" && goatcounter.count) {
            goatcounter.count({ path: "follow-" + type, event: true });
          }
        })
        .catch(() => { say("Network error — please try again."); btn.disabled = false; });
    };
    btn.addEventListener("click", submit);
    input.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") { ev.preventDefault(); submit(); }
    });
    if (window.philClicks) window.philClicks.alertOpened();
    return true;
  };
})();
